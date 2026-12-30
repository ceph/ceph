#include <chrono>
#include <string>
#include <numeric>
#include <unordered_map>
#include <vector>
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/smp.hh>
#include "common/ceph_argparse.h"
#include "common/config_obs.h"
#include "common/options.h"
#include "crimson/common/config_key.h"
#include "crimson/common/config_proxy.h"
#include "test/crimson/ctest_utils.h"

using namespace std::literals;
using namespace crimson::common::literals;
using Config = crimson::common::ConfigProxy;
const std::string test_uint_option = "osd_max_pgls";
const uint64_t INVALID_VALUE = (uint64_t)(-1);
const uint64_t EXPECTED_VALUE = 42;

class ConfigObs : public ceph::md_config_obs_impl<Config> {
  uint64_t last_change = INVALID_VALUE;
  uint64_t num_changes = 0;

  std::vector<std::string> get_tracked_keys() const noexcept override {
    return { test_uint_option };
  }
  void handle_conf_change(const Config& conf,
                          const std::set <std::string> &changes) override{
    if (changes.count(test_uint_option)) {
      last_change = conf.get_val<uint64_t>(test_uint_option);
      num_changes += 1;
    }
  }
public:
  ConfigObs() {
    crimson::common::local_conf().add_observer(this);
  }

  uint64_t get_last_change() const { return last_change; }
  uint64_t get_num_changes() const { return num_changes; }
  seastar::future<> stop() {
    crimson::common::local_conf().remove_observer(this);
    return seastar::make_ready_future<>();
  }
};

seastar::sharded<ConfigObs> sharded_cobs;

static seastar::future<> test_config()
{
  return crimson::common::sharded_conf().start(EntityName{}, "ceph"sv).then([] {
    std::vector<const char*> args;
    std::string cluster;
    std::string conf_file_list;
    auto init_params = ceph_argparse_early_args(args,
                                                CEPH_ENTITY_TYPE_CLIENT,
                                                &cluster,
                                                &conf_file_list);
    auto& conf = crimson::common::local_conf();
    conf->name = init_params.name;
    conf->cluster = cluster;
    return conf.parse_config_files(conf_file_list);
  }).then([] {
    return crimson::common::sharded_conf().invoke_on(0, &Config::start);
  }).then([] {
    return sharded_cobs.start();
  }).then([] {
    auto& conf = crimson::common::local_conf();
    return conf.set_val(test_uint_option, std::to_string(EXPECTED_VALUE));
  }).then([] {
    return crimson::common::sharded_conf().invoke_on_all([](Config& config) {
      if (config.get_val<uint64_t>(test_uint_option) != EXPECTED_VALUE) {
        throw std::runtime_error("configurations don't match");
      }
      if (sharded_cobs.local().get_last_change() != EXPECTED_VALUE) {
        throw std::runtime_error("last applied changes don't match the latest config");
      }
      if (sharded_cobs.local().get_num_changes() != 1) {
        throw std::runtime_error("num changes don't match actual changes");
      }
    });
  }).finally([] {
    return sharded_cobs.stop();
  }).finally([] {
    return crimson::common::sharded_conf().stop();
  });
}

// Regression for cross-shard parse_argv lifetime: args are taken by value and
// moved into the do_change closure so the owning shard can safely use them
// after the caller returns. Also verifies unrecognized leftovers are returned.
static seastar::future<> test_parse_argv()
{
  return crimson::common::sharded_conf().start(EntityName{}, "ceph"sv).then([] {
    return crimson::common::sharded_conf().invoke_on(0, &Config::start);
  }).then([] {
    if (seastar::this_smp_shard_count() < 2) {
      throw std::runtime_error("test_parse_argv requires --smp >= 2");
    }
    // Owner shard is 0; invoke from a non-owner shard to exercise invoke_on.
    return crimson::common::sharded_conf().invoke_on(1, [](Config& conf) {
      std::vector<std::string> args{
        "--osd_max_pgls", std::to_string(EXPECTED_VALUE),
        "--not-a-real-ceph-flag", "xyz",
      };
      return conf.parse_argv(std::move(args)).then(
        [](std::vector<std::string> leftovers) {
          if (leftovers.size() != 2 ||
              leftovers[0] != "--not-a-real-ceph-flag" ||
              leftovers[1] != "xyz") {
            throw std::runtime_error("unexpected leftover argv from parse_argv");
          }
        });
    });
  }).then([] {
    return crimson::common::sharded_conf().invoke_on_all([](Config& config) {
      if (config.get_val<uint64_t>(test_uint_option) != EXPECTED_VALUE) {
        throw std::runtime_error("parse_argv setting not applied on all shards");
      }
    });
  }).finally([] {
    return crimson::common::sharded_conf().stop();
  });
}

// all the names in the schema must hash to distinct values, as a hashed key
// is the whole identity of an option in ConfigProxy's cache.
static void test_hash_uniqueness()
{
  std::unordered_map<uint64_t, std::string_view> seen;
  for (const auto& opt : ceph_options) {
    const auto [it, inserted] =
      seen.emplace(crimson::common::conf_name_hash(opt.name), opt.name);
    if (!inserted && it->second != opt.name) {
      throw std::runtime_error(
        fmt::format("config options '{}' and '{}' have the same hash",
                    it->second, opt.name));
    }
  }
  if (seen.size() < 1000) {
    throw std::runtime_error("suspiciously few options in the schema");
  }
  // the literal and the run-time hash must agree
  constexpr auto key = "osd_max_pgls"_ckey;
  static_assert(key.hash == crimson::common::conf_name_hash("osd_max_pgls"));
  static_assert(key.name == "osd_max_pgls");
  static_assert("osd_max_pgls"_ckey.hash != "osd_max_pglt"_ckey.hash);
}

// reads by a hashed key must return what reads by name do
static void verify_hashed_matches_by_name(const Config& config)
{
  // a bool, an integer, and a string. The string one has meta variables
  // to expand.
  if (config.get_val<bool>("osd_skip_data_digest"_ckey) !=
      config.get_val<bool>("osd_skip_data_digest")) {
    throw std::runtime_error("hashed bool option doesn't match");
  }
  if (config.get_val<uint64_t>("osd_max_pgls"_ckey) !=
      config.get_val<uint64_t>("osd_max_pgls")) {
    throw std::runtime_error("hashed uint option doesn't match");
  }
  if (config.get_val<std::string>("osd_data"_ckey) !=
      config.get_val<std::string>("osd_data")) {
    throw std::runtime_error("hashed string option doesn't match");
  }
  if (config.get_val<std::string>("osd_data"_ckey).find('$') !=
      std::string::npos) {
    throw std::runtime_error("hashed string option was not expanded");
  }
}

static seastar::future<> test_hashed_keys()
{
  test_hash_uniqueness();
  return crimson::common::sharded_conf().start(EntityName{}, "ceph"sv).then([] {
    return crimson::common::sharded_conf().invoke_on(0, &Config::start);
  }).then([] {
    return crimson::common::sharded_conf().invoke_on_all([](Config& config) {
      // twice: the first round fills the cache, the second is served by it
      verify_hashed_matches_by_name(config);
      verify_hashed_matches_by_name(config);
      // the free function flavour
      if (crimson::common::get_conf<uint64_t>("osd_max_pgls"_ckey) !=
          crimson::common::get_conf<uint64_t>("osd_max_pgls")) {
        throw std::runtime_error("get_conf() flavours don't match");
      }
      if (config.get_val<uint64_t>("osd_max_pgls"_ckey) == EXPECTED_VALUE ||
          config.get_val<bool>("osd_skip_data_digest"_ckey)) {
        throw std::runtime_error("unexpected defaults");
      }
      // an unknown option, or the wrong type: as when reading by name
      try {
        config.get_val<uint64_t>("no_such_option_at_all"_ckey);
        throw std::runtime_error("an unknown option was accepted");
      } catch (const std::bad_variant_access&) {
      }
      try {
        config.get_val<bool>("osd_max_pgls"_ckey);
        throw std::runtime_error("a wrongly typed read was accepted");
      } catch (const std::bad_variant_access&) {
      }
    });
  }).then([] {
    // every shard now holds the old values in its cache. Change them, from
    // a shard that is not the owner.
    return crimson::common::sharded_conf().invoke_on(
      seastar::this_smp_shard_count() - 1, [](Config& config) {
      return config.set_val(test_uint_option, std::to_string(EXPECTED_VALUE)
      ).then([&config] {
        return config.set_val("osd_skip_data_digest", "true");
      }).then([&config] {
        return config.set_val("osd_data", "/somewhere/$cluster-else");
      });
    });
  }).then([] {
    return crimson::common::sharded_conf().invoke_on_all([](Config& config) {
      if (config.get_val<uint64_t>("osd_max_pgls"_ckey) != EXPECTED_VALUE) {
        throw std::runtime_error("stale hashed uint option");
      }
      if (!config.get_val<bool>("osd_skip_data_digest"_ckey)) {
        throw std::runtime_error("stale hashed bool option");
      }
      if (config.get_val<std::string>("osd_data"_ckey) !=
          "/somewhere/ceph-else") {
        throw std::runtime_error("stale hashed string option");
      }
      verify_hashed_matches_by_name(config);
    });
  }).then([] {
    return crimson::common::local_conf().rm_val("osd_skip_data_digest");
  }).then([] {
    return crimson::common::sharded_conf().invoke_on_all([](Config& config) {
      if (config.get_val<bool>("osd_skip_data_digest"_ckey)) {
        throw std::runtime_error("stale hashed bool option after rm_val");
      }
    });
  }).finally([] {
    return crimson::common::sharded_conf().stop();
  });
}

// A cls method keeps the reference from cls_get_config_values() across a
// wait. The values it refers to must stay at the same address and get every
// change, legacy members included, made from any shard.
static seastar::future<> test_local_values()
{
  const std::string bool_option =
    "rgw_bucket_index_transaction_instrumentation";
  auto& sharded = crimson::common::sharded_conf();
  co_await sharded.start(EntityName{}, "ceph"sv);
  std::exception_ptr ep;
  try {
    co_await sharded.invoke_on(0, &Config::start);
    if (seastar::this_smp_shard_count() < 2) {
      throw std::runtime_error("test_local_values requires --smp >= 2");
    }
    const auto addrs = co_await sharded.map([](Config& config) {
      return &config.get_local_values();
    });
    auto check = [&sharded, addrs](bool expected) {
      return sharded.invoke_on_all([addrs, expected](Config& config) {
        const auto& values = config.get_local_values();
        if (&values != addrs[seastar::this_shard_id()]) {
          throw std::runtime_error("local values moved");
        }
        if (values.rgw_bucket_index_transaction_instrumentation != expected ||
            config->rgw_bucket_index_transaction_instrumentation != expected) {
          throw std::runtime_error("local values don't match the config");
        }
      });
    };
    co_await check(false);
    // from a shard that does not own the values
    co_await sharded.invoke_on(1, [&bool_option](Config& config) {
      return config.set_val(bool_option, "true");
    });
    co_await check(true);
    co_await crimson::common::local_conf().set_val(bool_option, "false");
    co_await check(false);
  } catch (...) {
    ep = std::current_exception();
  }
  co_await sharded.stop();
  if (ep) {
    std::rethrow_exception(ep);
  }
}

int main(int argc, char** argv)
{
  seastar::app_template app{get_smp_opts_from_ctest()};
  return app.run(argc, argv, [&] {
    return test_config().then([] {
      return test_parse_argv();
    }).then([] {
      return test_hashed_keys();
    }).then([] {
      return test_local_values();
    }).then([] {
      std::cout << "All tests succeeded" << std::endl;
    }).handle_exception([] (auto eptr) {
      std::cout << "Test failure" << std::endl;
      return seastar::make_exception_future<>(eptr);
    });
  });
}


/*
 * Local Variables:
 * compile-command: "make -j4 \
 * -C ../../../build \
 * unittest_seastar_config"
 * End:
 */
