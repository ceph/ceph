// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <algorithm>
#include <deque>
#include <ranges>
#include <string_view>
#include <type_traits>
#include <vector>
#include <seastar/core/reactor.hh>
#include <seastar/core/sharded.hh>
#include "common/config.h"
#include "common/config_obs.h"
#include "common/config_obs_mgr.h"
#include "common/errno.h"
#include "include/ceph_assert.h"
#include "crimson/common/config_key.h"

namespace ceph {
class Formatter;
}

namespace ceph::global {
int g_conf_set_val(const std::string& key, const std::string& s);
int g_conf_rm_val(const std::string& key);
}

namespace crimson::common {

// a facade for managing config. each shard has its own copy of ConfigProxy.
//
// In seastar-osd, there could be multiple instances of @c ConfigValues in a
// single process, as we are using a variant of read-copy-update mechinary to
// update the settings at runtime.
class ConfigProxy : public seastar::peering_sharded_service<ConfigProxy>
{
  using LocalConfigValues = seastar::lw_shared_ptr<ConfigValues>;
  seastar::foreign_ptr<LocalConfigValues> values;

  md_config_t* remote_config = nullptr;
  std::unique_ptr<md_config_t> local_config;

  // A copy of *values that this shard owns, at the same address for the
  // life of the shard, see get_local_values(). Updated whenever values is.
  ConfigValues local_values;

  using ConfigObserver = ceph::md_config_obs_impl<ConfigProxy>;
  ObserverMgr<ConfigObserver> obs_mgr;

  // The effective values of the options that were read by a hashed key
  // (see conf_key_t), indexed by that hash. Filled on first use, and
  // emptied whenever this shard's 'values' is replaced.
  //
  // An open-addressing table, its size a power of two: a hit is one masked
  // index and, nearly always, one probe. The values live in a deque, so
  // that a reference to one stays valid while the table grows.
  struct cached_val_t {
    std::string_view name;
    Option::value_t value;
  };
  struct cache_slot_t {
    uint64_t hash = 0;
    cached_val_t* val = nullptr;   // null: the slot is free
  };
  static constexpr std::size_t val_cache_initial_slots = 64;
  mutable std::vector<cache_slot_t> val_cache_slots =
    std::vector<cache_slot_t>(val_cache_initial_slots);
  mutable std::deque<cached_val_t> val_cache_store;

  void invalidate_cache() noexcept {
    if (val_cache_store.empty()) {
      return;
    }
    std::ranges::fill(val_cache_slots, cache_slot_t{});
    val_cache_store.clear();
  }

  // the slot holding 'hash', or the free one where it should go
  cache_slot_t& find_cache_slot(uint64_t hash) const noexcept {
    const std::size_t mask = val_cache_slots.size() - 1;
    for (std::size_t i = hash & mask; ; i = (i + 1) & mask) {
      auto& slot = val_cache_slots[i];
      if (slot.hash == hash || !slot.val) {
        return slot;
      }
    }
  }

  cached_val_t& cache_value(conf_key_t key, Option::value_t&& value) const {
    // at most half full, so that probe sequences stay short (and end)
    if ((val_cache_store.size() + 1) * 2 > val_cache_slots.size()) {
      std::vector<cache_slot_t> old(val_cache_slots.size() * 2);
      old.swap(val_cache_slots);
      for (const auto& slot : old) {
        if (slot.val) {
          find_cache_slot(slot.hash) = slot;
        }
      }
    }
    auto& val = val_cache_store.emplace_back(key.name, std::move(value));
    find_cache_slot(key.hash) = cache_slot_t{key.hash, &val};
    return val;
  }

  const md_config_t& get_config() const {
    return remote_config ? *remote_config : * local_config;
  }
  md_config_t& get_config() {
    return remote_config ? *remote_config : * local_config;
  }

  // apply changes to all shards
  // @param func a functor which accepts @c "ConfigValues&"
  template<typename Func>
  auto do_change(Func&& func) {
    using T = std::invoke_result_t<Func, ConfigValues&>;
    return container().invoke_on(values.get_owner_shard(),
                                 [func = std::move(func)](ConfigProxy& owner) {
      // apply the changes to a copy of the values
      auto new_values = seastar::make_lw_shared(*owner.values);
      new_values->changed.clear();

      // always apply the new settings synchronously on the owner shard, to
      // avoid racings with other do_change() calls in parallel.
      auto apply_and_propagate = [&owner, new_values]() {
        ObserverMgr<ConfigObserver>::rev_obs_map rev_obs;
        owner.values.reset(new_values);
        owner.local_values = *owner.values;
        owner.invalidate_cache();
        std::map<std::string, bool> changes_present;
        for (const auto& change : owner.values->changed) {
          std::string dummy;
          changes_present[change] = owner.get_val(change, &dummy);
        }
        owner.obs_mgr.for_each_change(changes_present,
                                      [&rev_obs](auto obs,
                                                 const std::string &key) {
                                        rev_obs[obs].insert(key);
                                      }, nullptr);
        for (auto& [obs, keys] : rev_obs) {
          (*obs)->handle_conf_change(owner, keys);
        }

        return seastar::parallel_for_each(std::views::iota(1u, seastar::this_smp_shard_count()),
                                          [&owner, new_values] (auto cpu) {
          return owner.container().invoke_on(cpu,
            [foreign_values = seastar::make_foreign(new_values)](ConfigProxy& proxy) mutable {
              proxy.values.reset();
              proxy.values = std::move(foreign_values);
              proxy.local_values = *proxy.values;
              proxy.invalidate_cache();

              std::map<std::string, bool> changes_present;
              for (const auto& change : proxy.values->changed) {
                std::string dummy;
                changes_present[change] = proxy.get_val(change, &dummy);
              }

              ObserverMgr<ConfigObserver>::rev_obs_map rev_obs;
              proxy.obs_mgr.for_each_change(changes_present,
                [&rev_obs](auto obs, const std::string& key) {
                  rev_obs[obs].insert(key);
                }, nullptr);
              for (auto& [obs, keys] : rev_obs) {
                (*obs)->handle_conf_change(proxy, keys);
              }
            });
          }).finally([new_values] {
            new_values->changed.clear();
          });
      };

      // Construct the functor result directly so T need not be
      // default-constructible or assignable.
      if constexpr (std::is_void_v<T>) {
        func(*new_values);
        return apply_and_propagate();
      } else {
        auto result = func(*new_values);
        return apply_and_propagate().then(
          [result = std::move(result)]() mutable {
            return std::move(result);
          });
      }
    });
  }
public:
  ConfigProxy(const EntityName& name, std::string_view cluster);
  const ConfigValues* operator->() const noexcept {
    return values.get();
  }
  const ConfigValues get_config_values() {
     return *values.get();
  }
  // The values of this shard, at an address that stays valid for the life
  // of the shard. A config change replaces the object behind operator->()
  // and frees the old one, so code that keeps a reference across a wait
  // (cls methods run in a seastar::thread and wait for reads) must use this.
  // A change that lands during the wait updates these values in place.
  const ConfigValues& get_local_values() const noexcept {
    return local_values;
  }
  ConfigValues* operator->() noexcept {
    return values.get();
  }

  void get_config_bl(uint64_t have_version,
		     ceph::buffer::list *bl,
		     uint64_t *got_version) {
    get_config().get_config_bl(get_config_values(), have_version,
                               bl, got_version);
  }
  void get_defaults_bl(ceph::buffer::list *bl) {
    get_config().get_defaults_bl(get_config_values(), bl);
  }
  seastar::future<> start();
  // required by sharded<>
  seastar::future<> stop() {
    return seastar::make_ready_future<>();
  }
  void add_observer(ConfigObserver* obs) {
    obs_mgr.add_observer(obs);
  }
  void remove_observer(ConfigObserver* obs) {
    obs_mgr.remove_observer(obs);
  }
  seastar::future<> rm_val(const std::string& key) {
    ceph::global::g_conf_rm_val(key);
    return do_change([key, this](ConfigValues& values) {
      auto ret = get_config().rm_val(values, key);
      if (ret < 0) {
        throw std::invalid_argument(cpp_strerror(ret));
      }
    });
  }
  seastar::future<> set_val(const std::string& key,
			    const std::string& val) {
    ceph::global::g_conf_set_val(key, val);
    return do_change([key, val, this](ConfigValues& values) {
      std::stringstream err;
      auto ret = get_config().set_val(values, obs_mgr, key, val, &err);
      if (ret < 0) {
	throw std::invalid_argument(err.str());
      }
    });
  }
  int get_val(std::string_view key, std::string *val) const {
    return get_config().get_val(*values, key, val);
  }
  template<typename T>
  const T get_val(std::string_view key) const {
    return get_config().template get_val<T>(*values, key);
  }
  /**
   * The value of an option named by a hashed key, e.g.
   * get_val<uint64_t>("osd_max_pgls"_ckey).
   *
   * Much cheaper than the by-name flavour, as the effective value is taken
   * from this shard's cache. The first read of an option after a
   * configuration change takes the by-name path, and refills the cache.
   *
   * The reference is valid until the next configuration change: do not
   * hold on to it across a point where the reactor may run something else.
   *
   * As with the by-name flavour, std::bad_variant_access is thrown for an
   * unknown option, or one that is not of type T.
   */
  template<typename T>
  const T& get_val(conf_key_t key) const {
    const auto& slot = find_cache_slot(key.hash);
    if (!slot.val) [[unlikely]] {
      return std::get<T>(
        cache_value(
          key,
          Option::value_t{
            std::in_place_type<T>,
            get_config().template get_val<T>(*values, key.name)}).value);
    }
    // two option names with the same hash?
    ceph_assert(slot.val->name.data() == key.name.data() ||
                slot.val->name == key.name);
    return std::get<T>(slot.val->value);
  }

  int get_all_sections(std::vector<std::string>& sections) const {
    return get_config().get_all_sections(sections);
  }

  int get_val_from_conf_file(const std::vector<std::string>& sections,
			     const std::string& key, std::string& out,
			     bool expand_meta) const {
    return get_config().get_val_from_conf_file(*values, sections, key,
					       out, expand_meta);
  }

  unsigned get_osd_pool_default_min_size(uint8_t size) const {
    return get_config().get_osd_pool_default_min_size(*values, size);
  }
  uint64_t get_osd_pool_default_total_size() const {
    return get_config().get_osd_pool_default_total_size(*values);
  }

  seastar::future<>
  set_mon_vals(const std::map<std::string,std::string,std::less<>>& kv) {
    return do_change([kv, this](ConfigValues& values) {
      get_config().set_mon_vals(nullptr, values, obs_mgr, kv, nullptr);
    });
  }

  seastar::future<> inject_args(const std::string& s) {
    return do_change([s, this](ConfigValues& values) {
      std::stringstream err;
      if (get_config().injectargs(values, obs_mgr, s, &err)) {
        throw std::invalid_argument(err.str());
      }
    });
  }
  void show_config(ceph::Formatter* f) const;

  seastar::future<std::vector<std::string>>
  parse_argv(std::vector<std::string> args) {
    // Take args by value so the lambda can safely be invoked on another shard
    return do_change([args = std::move(args), this](ConfigValues& values) {
      auto argv_view = args | std::views::transform(&std::string::c_str);
      std::vector<const char*> argv(argv_view.begin(), argv_view.end());
      get_config().parse_argv(values, obs_mgr, argv, CONF_CMDLINE);
      return std::vector<std::string>(argv.begin(), argv.end());
    });
  }

  seastar::future<> parse_env() {
    return do_change([this](ConfigValues& values) {
      get_config().parse_env(CEPH_ENTITY_TYPE_OSD,
			     values,
			     obs_mgr);
    });
  }

  seastar::future<> parse_config_files(const std::string& conf_files);

  using ShardedConfig = seastar::sharded<ConfigProxy>;

private:
  static ShardedConfig sharded_conf;
  friend ConfigProxy& local_conf();
  friend ShardedConfig& sharded_conf();
};

inline ConfigProxy& local_conf() {
  return ConfigProxy::sharded_conf.local();
}

inline ConfigProxy::ShardedConfig& sharded_conf() {
  return ConfigProxy::sharded_conf;
}

template<typename T>
const T get_conf(std::string_view key) {
  return local_conf().template get_val<T>(key);
}

/// the cheap flavour: get_conf<T>("option_name"_ckey).
/// See ConfigProxy::get_val(conf_key_t) for the lifetime of the reference.
template<typename T>
const T& get_conf(conf_key_t key) {
  return local_conf().template get_val<T>(key);
}

}
