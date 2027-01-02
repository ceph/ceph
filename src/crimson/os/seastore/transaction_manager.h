// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <optional>
#include <vector>
#include <utility>
#include <functional>

#include <boost/intrusive_ptr.hpp>
#include <boost/iterator/counting_iterator.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/util/defer.hh>

#include "include/ceph_assert.h"
#include "include/buffer.h"

#include "crimson/common/coroutine.h"

#include "crimson/osd/exceptions.h"

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/logical_bucket.h"
#include "crimson/os/seastore/root_meta.h"
#include "crimson/os/seastore/lba_manager.h"
#include "crimson/os/seastore/backref_manager.h"
#include "crimson/os/seastore/journal.h"
#include "crimson/os/seastore/extent_placement_manager.h"
#include "crimson/os/seastore/device.h"

class transaction_manager_test_t;
class object_data_handler_test_t;

namespace crimson::os::seastore {
class Journal;

template <typename F>
auto repeat_eagain(F &&f) {
  return seastar::do_with(
    std::forward<F>(f),
    [](auto &f)
  {
    return crimson::repeat([&f] {
      return std::invoke(f
      ).safe_then([] {
        return seastar::stop_iteration::yes;
      }).handle_error(
        [](const crimson::ct_error::eagain &e) {
          return seastar::stop_iteration::no;
        },
        crimson::ct_error::pass_further_all{}
      );
    });
  });
}

/**
 * run_writer_once
 *
 * A writer holds the writer gate and can't be interrupted, so eagain
 * reaching it is a bug, not a reason to retry.
 */
template <typename F>
auto run_writer_once(F &&f) {
  return std::invoke(std::forward<F>(f)).handle_error(
    crimson::ct_error::eagain::assert_failure("eagain in a writer"),
    crimson::ct_error::pass_further_all{});
}

/**
 * TransactionManager
 *
 * Abstraction hiding reading and writing to persistence.
 * Exposes transaction based interface with read isolation.
 */
class TransactionManager : public ExtentCallbackInterface {
public:
  TransactionManager(
    JournalRef journal,
    CacheRef cache,
    LBAManagerRef lba_manager,
    ExtentPlacementManagerRef &&epm,
    BackrefManagerRef&& backref_manager,
    shard_stats_t& shard_stats);

  /// Writes initial metadata to disk
  using mkfs_ertr = base_ertr::extend<
    crimson::ct_error::enospc>;
  mkfs_ertr::future<> mkfs();

  /// Reads initial metadata from disk
  using mount_ertr = base_ertr::extend<
    crimson::ct_error::enospc>;
  mount_ertr::future<> mount();

  /// Closes transaction_manager
  using close_ertr = base_ertr;
  close_ertr::future<> close();

  device_stats_t get_device_stats(
      bool report_detail, double seconds) const {
    writer_stats_t journal_stats = journal->get_writer_stats();
    return epm->get_device_stats(journal_stats, report_detail, seconds);
  }

  cache_stats_t get_cache_stats(bool report_detail, double seconds) const {
    return cache->get_stats(report_detail, seconds);
  }

  /**
   * relocate_logical_extent
   *
   * Make a new logical extent to update its laddr. The caller is
   * responsible to update the corresponding lba mapping.
   */
  base_iertr::future<LogicalChildNodeRef> relocate_logical_extent(
    Transaction &t,
    LBAMapping mapping,
    laddr_t new_laddr);

  base_iertr::future<LogicalChildNodeRef> relocate_shadow_extent(
    Transaction &t,
    LBAMapping mapping);

  /**
   * get_pin
   *
   * Get the logical pin at offset
   */
  using get_pin_iertr = base_iertr::extend<
    crimson::ct_error::enoent>;
  using get_pin_ret = get_pin_iertr::future<LBAMapping>;
  get_pin_ret get_pin(
    Transaction &t,
    laddr_t offset) {
    LOG_PREFIX(TransactionManager::get_pin);
    SUBDEBUGT(seastore_tm, "{} ...", t, offset);
    auto cursor = co_await lba_manager->get_cursor(t, offset, false);
    auto pin = co_await resolve_cursor_to_mapping(t, std::move(cursor));
    SUBDEBUGT(seastore_tm, "got {}", t, pin);
    co_return pin;
  }

  /**
   * get_containing_pin
   *
   * Get the logical pin containing laddr
   */
  get_pin_ret get_containing_pin(
    Transaction &t,
    laddr_t laddr) {
    LOG_PREFIX(TransactionManager::get_containing_pin);
    SUBDEBUGT(seastore_tm, "{} ...", t, laddr);
    auto cursor = co_await lba_manager->get_cursor(t, laddr, true);
    auto pin = co_await resolve_cursor_to_mapping(t, std::move(cursor));
    SUBDEBUGT(seastore_tm, "got {}", t, pin);
    co_return pin;
  }

  get_pin_ret get_pin(Transaction &t, LogicalChildNode &extent) {
    LOG_PREFIX(TransactionManager::get_pin);
    SUBDEBUGT(seastore_tm, "{} ...", t, extent);
    auto cursor = co_await lba_manager->get_cursor(t, extent);
    ceph_assert(cursor->is_direct());
    auto ret = LBAMapping::create_direct(std::move(cursor));
    SUBDEBUGT(seastore_tm, "got {}", t, ret);
    co_return ret;
  }

  /**
   * get_pins
   *
   * Get logical pins overlapping offset~length
   */
  using get_pins_iertr = base_iertr;
  using get_pins_ret = get_pins_iertr::future<lba_mapping_list_t>;
  get_pins_ret get_pins(
    Transaction &t,
    laddr_t offset,
    extent_len_t length) {
    LOG_PREFIX(TransactionManager::get_pins);
    SUBDEBUGT(seastore_tm, "{}~0x{:x} ...", t, offset, length);
    auto cursors = co_await lba_manager->get_cursors(t, offset, length);
    std::list<LBAMapping> ret;
    for (auto &cursor: cursors) {
      ret.emplace_back(co_await resolve_cursor_to_mapping(t, cursor));
    }
    SUBDEBUGT(seastore_tm, "got {} pins", t, ret.size());
    co_return ret;
  }

  base_iertr::future<LBAMapping> lower_bound_pin(
    Transaction &t,
    laddr_t laddr) {
    auto cursor = co_await lba_manager->lower_bound(t, laddr);
    co_return co_await resolve_cursor_to_mapping(t, cursor);
  }

  /**
   * maybe_indirect_extent_t
   *
   * Contains necessary information in case the extent is loaded from an
   * indirect pin.
   */
  struct indirect_info_t {
    extent_len_t intermediate_offset = 0;
    extent_len_t length = 0;
  };
  template <typename T>
  struct maybe_indirect_extent_t {
    TCachedExtentRef<T> extent;
    std::optional<indirect_info_t> maybe_indirect_info;
    bool is_clone = false;

    bool is_indirect() const {
      return maybe_indirect_info.has_value();
    }

    ceph::bufferlist get_bl() const {
      if (is_indirect()) {
        return do_get_indirect_range(0, maybe_indirect_info->length);
      } else {
        assert(extent->is_fully_loaded());
        bufferlist bl;
        bl.append(extent->get_bptr());
        return bl;
      }
    }

    ceph::bufferlist get_range(
        extent_len_t offset, extent_len_t length) const {
      if (is_indirect()) {
        return do_get_indirect_range(offset, length);
      } else {
        return extent->get_range(offset, length);
      }
    }
  private:
    ceph::bufferlist do_get_indirect_range(
        extent_len_t offset, extent_len_t length) const {
      assert(is_indirect());
      assert(maybe_indirect_info->intermediate_offset + offset + length <=
             extent->get_length());
      assert(offset + length <= maybe_indirect_info->length);
      return extent->get_range(
          maybe_indirect_info->intermediate_offset + offset,
          length);
    }
  };

  void update_hit_ratio(Transaction& t, device_id_t id) {
    if (epm->is_cold_device(id)) {
      t.write_hit_cold++;
    } else {
      t.write_hit_hot++;
    }
  }

  void update_read_ratio(Transaction& t, device_id_t id) {
    if (epm->is_cold_device(id)) {
      t.read_hit_cold++;
    } else {
      t.read_hit_hot++;
    }
  }

  void submit_read_ratio(Transaction& t) {
    if (cache) {
      cache->update_read_ratio(t);
    }
  }

  template <typename T>
  using lextent_init_func_t = std::function<void (T&)>;
  using read_extent_iertr = get_pin_iertr;
  template <typename T>
  using read_extent_ret =
    read_extent_iertr::future<maybe_indirect_extent_t<T>>;
  /**
   * read_indexed_extent
   *
   * Read extent of type T at laddr from the cache's laddr index, skipping the
   * LBA walk. Returns null if it isn't indexed or t can't use it.
   */
  template <typename T>
  read_extent_iertr::future<TCachedExtentRef<T>> read_indexed_extent(
    Transaction &t,
    laddr_t laddr,
    lextent_init_func_t<T> &maybe_init) {
    // laddr_index_lookup returns the extent already viewable by t
    // (same as read_pin() for a linked child)
    auto ext = co_await cache->laddr_index_lookup(t, T::TYPE, laddr);
    if (!ext) {
      co_return TCachedExtentRef<T>();
    }
    auto extent = ext->template cast<T>();
    // An absent retire-by-paddr placeholder is indexed before its content is
    // loaded; load any missing range before the user sees it.
    if (!extent->is_fully_loaded()) {
      auto length = extent->get_length();
      extent = co_await cache->read_extent_maybe_partial(
        t, std::move(extent), 0, length);
    }
    if (!extent->is_seen_by_users()) {
      maybe_init(*extent);
      extent->set_seen_by_users();
    }
#ifndef NDEBUG
    // the LBA walk must reach the same extent
    auto pin = co_await get_pin(t, laddr);
    auto walked = co_await read_pin<T>(t, std::move(pin));
    assert(!walked.is_indirect());
    assert(walked.extent == extent);
#endif
    co_return extent;
  }

  /**
   * read_extent
   *
   * Read extent of type T at offset~length
   */
  template <typename T>
  read_extent_ret<T> read_extent(
    Transaction &t,
    laddr_t offset,
    extent_len_t length,
    lextent_init_func_t<T> maybe_init = [](T&) {}) {
    LOG_PREFIX(TransactionManager::read_extent);
    SUBDEBUGT(seastore_tm, "{}~0x{:x} {} ...",
              t, offset, length, T::TYPE);
    cache->account_laddr_lookup(t, T::TYPE);
    auto indexed = co_await read_indexed_extent<T>(
      t, offset, maybe_init);
    if (indexed) {
      co_return maybe_indirect_extent_t<T>{
        std::move(indexed), std::nullopt, false};
    }
    auto pin = co_await get_pin(t, offset);
    if (length != pin.get_length() || !pin.get_val().is_real_location()) {
      SUBERRORT(seastore_tm, "{}~0x{:x} {} got wrong pin {}",
		t, offset, length, T::TYPE, pin);
      ceph_abort_msg("Impossible");
    }
    auto ret = co_await this->read_pin<T>(
      t, std::move(pin), std::move(maybe_init));
    // Index the extent by its own (direct) laddr. A read through an
    // indirect mapping (a clone's omap tree) can mark the direct extent as
    // an omap root, so it must be linked too.
    cache->laddr_index_insert(ret.extent->get_laddr(), ret.extent);
    co_return ret;
  }

  /**
   * read_extent
   *
   * Read extent of type T at offset
   */
  template <typename T>
  read_extent_ret<T> read_extent(
    Transaction &t,
    laddr_t offset,
    lextent_init_func_t<T> maybe_init = [](T&) {}) {
    LOG_PREFIX(TransactionManager::read_extent);
    SUBDEBUGT(seastore_tm, "{} {} ...",
              t, offset, T::TYPE);
    cache->account_laddr_lookup(t, T::TYPE);
    auto indexed = co_await read_indexed_extent<T>(
      t, offset, maybe_init);
    if (indexed) {
      co_return maybe_indirect_extent_t<T>{
        std::move(indexed), std::nullopt, false};
    }
    auto pin = co_await get_pin(t, offset);
    if (!pin.get_val().is_real_location()) {
      SUBERRORT(seastore_tm, "{} {} got wrong pin {}",
		t, offset, T::TYPE, pin);
      ceph_abort_msg("Impossible");
    }
    auto ret = co_await this->read_pin<T>(
      t, std::move(pin), std::move(maybe_init));
    // Index the extent by its own (direct) laddr. A read through an
    // indirect mapping (a clone's omap tree) can mark the direct extent as
    // an omap root, so it must be linked too.
    cache->laddr_index_insert(ret.extent->get_laddr(), ret.extent);
    co_return ret;
  }

  template <typename T>
  struct read_pin_t {
    LBAMapping mapping;
    const extent_len_t partial_off = 0;
    const extent_len_t partial_len = 0;
    read_pin_t(
      LBAMapping mapping,
      extent_len_t partial_off,
      extent_len_t partial_len)
    : mapping(std::move(mapping)),
      partial_off(partial_off),
      partial_len(partial_len) {}
    maybe_indirect_extent_t<T> get_result() const {
      bool is_clone = mapping.is_clone();
      std::optional<indirect_info_t> maybe_indirect_info;
      if (mapping.is_indirect()) {
	auto intermediate_offset = mapping.get_intermediate_offset();
	maybe_indirect_info = indirect_info_t{
	  intermediate_offset, mapping.get_length()};
      }
      return maybe_indirect_extent_t<T>{
	extent, std::move(maybe_indirect_info), is_clone};
    }
  private:
    TCachedExtentRef<T> extent;
    std::function<void (T &)> on_read;

    inline extent_len_t maybe_get_direct_partial_off() const {
      extent_len_t direct_partial_off = partial_off;
      if (mapping.is_indirect()) {
	auto intermediate_offset = mapping.get_intermediate_offset();
	direct_partial_off = intermediate_offset + partial_off;
      }
      return direct_partial_off;
    }
    Cache::read_extent_t<T> get_read_extent_param(bool full_extent) const {
      return Cache::read_extent_t<T>{
	extent,
	full_extent ? 0 : maybe_get_direct_partial_off(),
	full_extent ? extent->get_length() : partial_len};
    }
    void read_succeeded() {
      if (on_read) {
	on_read(*extent);
      }
    }
    friend class TransactionManager;
  };
  template <typename T, typename U>
  requires std::is_base_of_v<read_pin_t<T>, U>
  base_iertr::future<> read_pins(
    Transaction &t,
    std::vector<U> &pins,
    lextent_init_func_t<T> maybe_init = [](T&) {})
  {
    LOG_PREFIX(TransactionManager::read_pins);
    static_assert(is_logical_type(T::TYPE));
    co_await trans_intr::parallel_for_each(
      pins,
      seastar::coroutine::lambda(
	[this, &t, FNAME, maybe_init=std::move(maybe_init)](auto &pin)
	-> get_child_iertr::future<> {
	assert(is_aligned(pin.partial_off, get_block_size()));
	assert(is_aligned(pin.partial_len, get_block_size()));
	// must be user-oriented required by maybe_init
	assert(is_user_transaction(t.get_src()) ||
	  t.get_src() == Transaction::src_t::TRIM_LOG);
	if (pin.mapping.is_zero_reserved()) {
	  co_return;
	}

	pin.mapping = co_await pin.mapping.refresh();
	if (pin.mapping.is_indirect()) {
	  pin.mapping = co_await complete_mapping(t, std::move(pin.mapping));
	}
	SUBTRACET(seastore_tm, "{} {}~{}",
	  t, pin.mapping, pin.partial_off, pin.partial_len);
	auto ret = get_extent_if_linked(t, *(pin.mapping.direct_cursor));
	if (ret.has_child() == 1) {
	  auto extent = co_await ret.template get_child_fut_as<T>();
	  pin.extent = std::move(extent);
	  pin.on_read = [maybe_init=std::move(maybe_init)](auto &extent) {
	    if (!extent.is_seen_by_users()) {
	      maybe_init(extent);
	      extent.set_seen_by_users();
	    }
	  };
	  co_return;
	} else {
	  pin.extent = cache->prepare_absent_extent<T>(
	    t,
	    pin.mapping.get_val(),
	    pin.mapping.get_intermediate_length(),
	    pin.maybe_get_direct_partial_off(),
	    pin.partial_len,
	    [laddr=pin.mapping.get_intermediate_base(),
	     maybe_init=std::move(maybe_init),
	     child_pos=std::move(ret.get_child_pos())]
	    (T &extent) mutable {
	      assert(extent.is_logical());
	      assert(!extent.has_laddr());
	      assert(!extent.has_been_invalidated());
	      child_pos.link_child(&extent);
	      extent.set_laddr(laddr);
	      maybe_init(extent);
	      extent.set_seen_by_users();
	    });
	  co_return;
	}
      })
    );
    std::vector<Cache::read_extent_t<T>> extents;
    for (auto &pin : pins) {
      if (pin.mapping.is_zero_reserved()) {
	continue;
      }
      extents.emplace_back(pin.get_read_extent_param(
	full_extent_integrity_check));
    }
    co_await cache->read_extents_maybe_partial(t, std::move(extents));
    for (auto &pin : pins) {
      pin.read_succeeded();
    }
  }

  template <typename T>
  base_iertr::future<maybe_indirect_extent_t<T>> read_pin(
    Transaction &t,
    LBAMapping pin,
    extent_len_t partial_off,
    extent_len_t partial_len,
    lextent_init_func_t<T> maybe_init = [](T&) {})
  {
    LOG_PREFIX(TransactionManager::read_pin);
    static_assert(is_logical_type(T::TYPE));
    assert(is_aligned(partial_off, get_block_size()));
    assert(is_aligned(partial_len, get_block_size()));
    // must be user-oriented required by maybe_init
    assert(is_user_transaction(t.get_src()) ||
      t.get_src() == Transaction::src_t::TRIM_LOG);

    co_await pin.co_refresh();

    if (pin.is_indirect()) {
      pin = co_await complete_mapping(t, std::move(pin));
    }

    // for an indirect pin, the intermediate offset is applied internally below.
    // A caller passing an intermediate/direct offset here would double-apply it.
    assert(partial_off + partial_len <= pin.get_length());

    extent_len_t direct_partial_off = partial_off;
    bool is_clone = pin.is_clone();
    std::optional<indirect_info_t> maybe_indirect_info;
    if (pin.is_indirect()) {
      auto intermediate_offset = pin.get_intermediate_offset();
      direct_partial_off = intermediate_offset + partial_off;
      maybe_indirect_info = indirect_info_t{
        intermediate_offset, pin.get_length()};
    }

    SUBDEBUGT(seastore_tm, "{} {} 0x{:x}~0x{:x} direct_off=0x{:x} ...",
              t, T::TYPE, pin, partial_off, partial_len, direct_partial_off);


    // checking the lba child must be atomic with creating
    // and linking the absent child
    auto ret = get_extent_if_linked(t, *(pin.direct_cursor));
    TCachedExtentRef<T> extent;
    if (ret.has_child()) {
      extent = co_await ret.template get_child_fut_as<T>();
      extent = co_await cache->read_extent_maybe_partial(
	t, std::move(extent), direct_partial_off, partial_len);
      if (!extent->is_seen_by_users()) {
	maybe_init(*extent);
	extent->set_seen_by_users();
      }
    } else {
      extent = co_await this->pin_to_extent<T>(
	t, std::move(pin), std::move(ret.get_child_pos()),
	direct_partial_off, partial_len,
	std::move(maybe_init));
    }
    if (maybe_indirect_info.has_value()) {
      SUBDEBUGT(seastore_tm, "got indirect +0x{:x}~0x{:x} is_clone={} {}",
		t, maybe_indirect_info->intermediate_offset,
		maybe_indirect_info->length, is_clone, *extent);
    } else {
      SUBDEBUGT(seastore_tm, "got direct is_clone={} {}",
		t, is_clone, *extent);
    }
    co_return maybe_indirect_extent_t<T>{extent, maybe_indirect_info, is_clone};
  }

  template <typename T>
  base_iertr::future<maybe_indirect_extent_t<T>> read_pin(
    Transaction &t,
    LBAMapping pin,
    lextent_init_func_t<T> maybe_init = [](T&) {})
  {
    auto len = pin.get_length();
    return read_pin<T>(
      t, std::move(pin), 0, len,
      std::move(maybe_init));
  }

  /// Obtain mutable copy of extent
  LogicalChildNodeRef get_mutable_extent(Transaction &t, LogicalChildNodeRef ref) {
    return cache->duplicate_for_write(t, ref)->cast<LogicalChildNode>();
  }

  using ref_iertr = LBAManager::ref_iertr;
  using ref_ret = ref_iertr::future<extent_ref_count_t>;

  /** 
   * remove
   *
   * Remove the extent and the corresponding lba mapping,
   * users must make sure that lba mapping's refcount > 1
   */
  ref_ret remove(
    Transaction &t,
    LogicalChildNodeRef ref);

  ref_ret remove(
    Transaction &t,
    laddr_t offset);

  ref_iertr::future<LBAMapping> remove(
    Transaction &t,
    LBAMapping mapping);

  /// remove refcount for list of offset
  using refs_ret = ref_iertr::future<std::vector<unsigned>>;
  refs_ret remove(
    Transaction &t,
    std::vector<laddr_t> offsets);

  /**
   * wait_background_for_alloc
   *
   * A writer holding the writer gate can't wait for background work to free
   * space, that work needs the gate: abort instead of hanging the shard.
   * The usage reserved before taking the gate should make this unreachable.
   * Transactions without the gate (tests, tools) keep waiting.
   */
  auto wait_background_for_alloc(Transaction &t) {
    if (writer_gate.is_held_by(t)) {
      LOG_PREFIX(TransactionManager::wait_background_for_alloc);
      SUBERRORT(seastore_tm,
                "allocation failed while holding the writer gate", t);
      ceph_abort_msg("allocation failed while holding the writer gate");
    }
    epm->maybe_wake_background();
    return trans_intr::make_interruptible(epm->wait_background());
  }

  /**
   * alloc_non_data_extent
   *
   * Allocates a new block of type T with the minimum lba range of size len
   * greater than laddr_hint.
   */
  using alloc_extent_ertr = base_ertr::extend<
    crimson::ct_error::enospc>;
  using alloc_extent_iertr = base_iertr::extend<
    crimson::ct_error::enospc>;
  template <typename T>
  using alloc_extent_ret = alloc_extent_iertr::future<TCachedExtentRef<T>>;
  template <typename T>
  alloc_extent_ret<T> alloc_non_data_extent(
    Transaction &t,
    laddr_hint_t laddr_hint,
    extent_len_t len,
    placement_hint_t placement_hint = placement_hint_t::HOT) {
    static_assert(is_logical_metadata_type(T::TYPE));
    LOG_PREFIX(TransactionManager::alloc_non_data_extent);
    SUBDEBUGT(seastore_tm, "{} hint {}~0x{:x} phint={} ...",
              t, T::TYPE, laddr_hint, len, placement_hint);
    TCachedExtentRef<T> ext;
    while (!ext) {
      try {
        ext = cache->alloc_new_non_data_extent<T>(
          t, len, {placement_hint, INIT_GENERATION});
      } catch(crimson::ct_error::eagain&) {}
      if (!ext) {
        co_await wait_background_for_alloc(t);
      }
    }
    // user must initialize the logical extent themselves.
    assert(is_user_transaction(t.get_src()) ||
      t.get_src() == Transaction::src_t::TRIM_LOG);
    ext->set_seen_by_users();
    co_await lba_manager->alloc_extent(
      t,
      laddr_hint,
      *ext,
      EXTENT_DEFAULT_REF_COUNT);
    SUBDEBUGT(seastore_tm, "allocated {}", t, *ext);
    co_return ext;
  }

  /**
   * alloc_data_extents
   *
   * Allocates a new block of type T with the minimum lba range of size len
   * greater than laddr_hint.
   */
  using alloc_extents_iertr = alloc_extent_iertr;
  template <typename T>
  using alloc_extents_ret = alloc_extents_iertr::future<
    std::vector<TCachedExtentRef<T>>>;
  template <typename T>
  alloc_extents_ret<T> alloc_data_extents(
    Transaction &t,
    laddr_hint_t laddr_hint,
    extent_len_t len,
    std::optional<LBAMapping> pos = std::nullopt,
    placement_hint_t placement_hint = placement_hint_t::HOT) {
    static_assert(is_data_type(T::TYPE));
    LOG_PREFIX(TransactionManager::alloc_data_extents);
    SUBDEBUGT(seastore_tm, "{} hint {}~0x{:x} phint={} ...",
              t, T::TYPE, laddr_hint, len, placement_hint);
    std::vector<TCachedExtentRef<T>> exts;
    while (exts.empty()) {
      try {
        exts = cache->alloc_new_data_extents<T>(
          t, len,
          {
            placement_hint, INIT_GENERATION, false, P_ADDR_NULL,
            epm->get_write_policy(T::TYPE, len)
          });
      } catch (crimson::ct_error::eagain&) {}
      if (exts.empty()) {
        co_await wait_background_for_alloc(t);
      }
    }
    // user must initialize the logical extent themselves
    assert(is_user_transaction(t.get_src()));
    for (auto& ext : exts) {
      ext->set_seen_by_users();
    }
    if (pos) {
      // laddr_hint is determined
      assert(laddr_hint.condition == laddr_conflict_condition_t::all_at_never);
      auto off = laddr_hint.addr;
      for (auto &extent : exts) {
	extent->set_laddr(off);
	off = (off + extent->get_length()).checked_to_laddr();
      }
    }
    if (pos) {
      auto npos = co_await pos->refresh();
      co_await lba_manager->alloc_extents(
	t,
	npos.get_effective_cursor_ref(),
	std::vector<LogicalChildNodeRef>(
	  exts.begin(), exts.end()));
    } else {
      co_await lba_manager->alloc_extents(
	t,
	laddr_hint,
	std::vector<LogicalChildNodeRef>(
	  exts.begin(), exts.end()),
	EXTENT_DEFAULT_REF_COUNT);
    }
    auto &front = exts.front();
    if (front->get_write_policy() != write_policy_t::WRITE_THROUGH &&
        front->get_rewrite_generation() <= epm->get_max_hot_gen()) {
      auto prefix = front->get_laddr().get_object_prefix();
      t.touch_laddr_prefix(prefix);
      if (auto pool = prefix.get_pool();
          unlikely(hobject_t::is_temp_pool(pool))) {
        prefix.set_pool(hobject_t::get_logical_pool(pool));
        t.touch_laddr_prefix(prefix);
      }
    }
    for (auto &ext : exts) {
      SUBDEBUGT(seastore_tm, "allocated {}", t, *ext);
    }
    co_return exts;
  }

  using replace_data_extent_iertr = base_iertr;
  template <typename T>
  using replace_data_extent_ret =
    replace_data_extent_iertr::future<TCachedExtentRef<T>>;

  /**
   * replace_data_extent
   *
   * Atomically replaces an exact-match, direct, unshared, non-pending,
   * non-shadowed data mapping in place in its LBA leaf node, avoiding
   * separate LBA remove + insert operations and leaf memmoves.
   */
  template <typename T>
  replace_data_extent_ret<T> replace_data_extent(
    Transaction &t,
    LBAMapping mapping,
    const bufferlist &bl,
    placement_hint_t placement_hint = placement_hint_t::HOT) {
    static_assert(is_data_type(T::TYPE));
    LOG_PREFIX(TransactionManager::replace_data_extent);
    assert(mapping.is_real());
    assert(!mapping.is_pending());
    assert(!mapping.is_clone());
    assert(!mapping.has_shadow_val());
    assert(mapping.get_length() == bl.length());
    const laddr_t laddr = mapping.get_key();
    const extent_len_t len = mapping.get_length();
    const paddr_t prev_addr = mapping.get_val();
    SUBDEBUGT(seastore_tm, "{} {}~0x{:x} prev_paddr={} ...",
              t, T::TYPE, laddr, len, prev_addr);

    if (prev_addr.is_absolute()) {
      update_hit_ratio(t, prev_addr.get_device_id());
    }

    auto maybe_mapped_extent = get_extent_if_linked(t, *(mapping.direct_cursor));
    if (maybe_mapped_extent.has_child()) {
      auto old_ext = co_await maybe_mapped_extent.get_child_fut_as<
        LogicalChildNode>();
      ceph_assert(old_ext);
      cache->retire_extent(t, old_ext);
    } else {
      auto &child_pos = maybe_mapped_extent.get_child_pos();
      std::ignore = cache->retire_absent_extent_addr_by_type(
        t,
        laddr,
        prev_addr,
        len,
        mapping.get_extent_type(),
        [&child_pos, laddr](auto &extent) mutable {
          auto lextent = extent.template cast<LogicalChildNode>();
          assert(extent.is_logical());
          assert(!lextent->has_laddr());
          assert(!extent.has_been_invalidated());
          child_pos.link_child(lextent.get());
          lextent->set_laddr(laddr);
        });
    }

    std::vector<TCachedExtentRef<T>> exts;
    while (exts.empty()) {
      try {
        ExtentPlacementManager::alloc_option_t opt{
          placement_hint, INIT_GENERATION, false, P_ADDR_NULL,
          epm->get_write_policy(T::TYPE, len)};
        exts = cache->alloc_new_data_extents<T>(t, len, opt);
      } catch (crimson::ct_error::eagain&) {}
      if (exts.empty()) {
        epm->maybe_wake_background();
        co_await trans_intr::make_interruptible(epm->wait_background());
      }
    }
    ceph_assert(exts.size() == 1);
    auto new_ext = std::move(exts.front());
    assert(is_user_transaction(t.get_src()));
    new_ext->set_seen_by_users();
    new_ext->set_laddr(laddr);
    auto iter = bl.cbegin();
    iter.copy(len, new_ext->get_bptr().c_str());

    co_await mapping.direct_cursor->refresh();
    assert(mapping.direct_cursor->get_paddr() == prev_addr);
    co_await lba_manager->update_mapping(
      t,
      mapping.direct_cursor,
      len,
      prev_addr,
      *new_ext);

    if (new_ext->get_write_policy() != write_policy_t::WRITE_THROUGH &&
        new_ext->get_rewrite_generation() <= epm->get_max_hot_gen()) {
      auto prefix = new_ext->get_laddr().get_object_prefix();
      t.touch_laddr_prefix(prefix);
      if (auto pool = prefix.get_pool();
          unlikely(hobject_t::is_temp_pool(pool))) {
        prefix.set_pool(hobject_t::get_logical_pool(pool));
        t.touch_laddr_prefix(prefix);
      }
    }
    SUBDEBUGT(seastore_tm, "replaced with {}", t, *new_ext);
    co_return new_ext;
  }

  template <typename T>
  get_pin_iertr::future<TCachedExtentRef<T>>
  get_mutable_extent_by_laddr(
      Transaction &t,
      laddr_t laddr,
      extent_len_t len) {
    LOG_PREFIX(TransactionManager::get_mutable_extent_by_laddr);
    SUBDEBUGT(seastore_tm, "{}~0x{:x} ...", t, laddr, len);
    return get_pin(t, laddr
    ).si_then([this, &t, len](auto pin) {
      ceph_assert(pin.is_data_stable() && !pin.is_zero_reserved());
      ceph_assert(!pin.is_clone());
      ceph_assert(pin.get_length() == len);
      return this->read_pin<T>(t, std::move(pin));
    }).si_then([this, &t, FNAME](auto maybe_indirect_extent) {
      assert(!maybe_indirect_extent.is_indirect());
      assert(!maybe_indirect_extent.is_clone);
      auto ext = get_mutable_extent(
          t, maybe_indirect_extent.extent)->template cast<T>();
      SUBDEBUGT(seastore_tm, "got mutable {}", t, *ext);
      return read_extent_iertr::make_ready_future<TCachedExtentRef<T>>(
	std::move(ext));
    });
  }

  using reserve_extent_iertr = alloc_extent_iertr;
  using reserve_extent_ret = reserve_extent_iertr::future<LBAMapping>;
  reserve_extent_ret reserve_region(
    Transaction &t,
    laddr_hint_t hint,
    extent_len_t len,
    extent_types_t type) {
    LOG_PREFIX(TransactionManager::reserve_region);
    SUBDEBUGT(seastore_tm, "hint {}~0x{:x} {} ...", t, hint, len, type);
    auto pin = co_await lba_manager->reserve_region(
      t,
      hint,
      len,
      type
    );
    SUBDEBUGT(seastore_tm, "reserved {}", t, *pin);
    co_return LBAMapping::create_direct(std::move(pin));
  }

  reserve_extent_ret reserve_region(
    Transaction &t,
    LBAMapping pos,
    laddr_t hint,
    extent_len_t len,
    extent_types_t type) {
    LOG_PREFIX(TransactionManager::reserve_region);
    SUBDEBUGT(seastore_tm, "hint {}~0x{:x} {} ...", t, hint, len, type);
    pos = co_await pos.refresh();
    auto pin = co_await lba_manager->reserve_region(
      t,
      pos.get_effective_cursor_ref(),
      hint,
      len,
      type
    );
    co_return LBAMapping::create_direct(std::move(pin));
  }

  /*
   * clone_mapping
   *
   * create an indirect lba mapping pointing to the direct
   * lba mapping whose key is intermediate_key. Resort to btree_lba_manager.h
   * for the definition of "indirect lba mapping" and "direct lba mapping".
   * Note that the cloned extent must be stable
   */
  struct clone_pin_ret {
    LBAMapping cloned_mapping;
    LBAMapping orig_mapping;
  };
  using clone_extent_iertr = base_iertr;
  using clone_extent_ret = clone_extent_iertr::future<clone_pin_ret>;
  clone_extent_ret clone_pin(
    Transaction &t,
    LBAMapping pos,
    LBAMapping mapping,
    laddr_t hint,
    extent_len_t offset,
    extent_len_t len,
    bool updateref) {
    LOG_PREFIX(TransactionManager::clone_pin);
    SUBDEBUGT(seastore_tm, "{} clone to hint {} ... pos={}, updateref={}",
      t, mapping, hint, pos, updateref);
    pos = co_await pos.refresh();
    mapping = co_await complete_mapping(t, mapping);
    laddr_t inter_key = mapping.is_indirect() ?
      mapping.get_intermediate_key() :
      mapping.get_key();
    inter_key = (inter_key + offset).checked_to_laddr();
    auto ret = co_await lba_manager->clone_mapping(
      t,
      pos.get_effective_cursor_ref(),
      std::move(mapping.direct_cursor),
      hint,
      inter_key,
      len,
      updateref
    );
    SUBDEBUGT(seastore_tm, "cloned as {}", t, *ret.cloned_mapping);
    if (mapping.indirect_cursor) {
      co_await mapping.indirect_cursor->refresh();
    }
    co_return clone_pin_ret{
      LBAMapping::create_indirect(ret.orig_mapping, ret.cloned_mapping),
      LBAMapping(ret.orig_mapping, std::move(mapping.indirect_cursor))
    };
  }

  struct clone_range_ret_t {
    bool shared_direct_mapping = false;
    LBAMapping next_mapping;
  };
  // clone the mappings in range base~len, returns true if there exists
  // direct mappings that are cloned.
  using clone_iertr = base_iertr;
  using clone_ret = clone_iertr::future<clone_range_ret_t>;
  clone_ret clone_range(
    Transaction &t,
    laddr_t src_base,
    laddr_t dst_base,
    extent_len_t offset,
    extent_len_t len,
    LBAMapping pos,
    LBAMapping mapping,
    bool updateref);

  /**
   * copy_extent_range
   *
   * Copy clone_len bytes of mapping, starting at clone_offset, into a new
   * direct mapping at dst_laddr. Used when clone_range cannot share the
   * source extent, because an indirect mapping can only name another
   * snapshot of the same object. Returns the mapping after the copy.
   */
  clone_iertr::future<LBAMapping> copy_extent_range(
    Transaction &t,
    LBAMapping mapping,
    LBAMapping pos,
    laddr_t dst_laddr,
    extent_len_t clone_offset,
    extent_len_t clone_len);

  using move_region_iertr = base_iertr;
  using move_region_ret = move_region_iertr::future<>;
  move_region_ret move_region(
    Transaction &t,
    LBAMapping src,
    LBAMapping dst,
    laddr_t dst_prefix,
    bool move_indirect);

  /**
   * alloc_and_copy_non_data_extent
   *
   * Used by move_region() to relocate a single-extent metadata mapping
   * (OMAP_LEAF/OMAP_INNER) by content rather than by paddr.
   */
  template <typename T>
  move_region_iertr::future<> alloc_and_copy_non_data_extent(
    Transaction &t,
    laddr_t dst_key,
    extent_len_t length,
    T &src_extent) {
    auto extent = co_await alloc_non_data_extent<T>(
      t, laddr_hint_t::create_as_fixed(dst_key), length
    ).handle_error_interruptible(
      move_region_iertr::pass_further(),
      crimson::ct_error::assert_all("invalid error"));
    extent->rewrite(t, src_extent, 0, true);
    extent->set_laddr(dst_key);
  }

  /**
   * alloc_and_copy_data_extents
   *
   * Same as alloc_and_copy_non_data_extent(), for OBJECT_DATA_BLOCK,
   * which may span multiple destination extents.
   */
  move_region_iertr::future<> alloc_and_copy_data_extents(
    Transaction &t,
    laddr_t dst_key,
    extent_len_t length,
    LBAMapping &dst,
    ceph::bufferlist bl);

  /* alloc_extents
   *
   * allocates more than one new blocks of type T.
   */
   template<class T>
   alloc_extents_iertr::future<std::vector<TCachedExtentRef<T>>>
   alloc_extents(
     Transaction &t,
     laddr_hint_t hint,
     extent_len_t len,
     int num) {
     LOG_PREFIX(TransactionManager::alloc_extents);
     SUBDEBUGT(seastore_tm, "hint {}~({} * 0x{:x}) ...",
               t, hint, num, len);
     return seastar::do_with(std::vector<TCachedExtentRef<T>>(),
       [this, &t, hint, len, num, FNAME](auto &extents) {
       return trans_intr::do_for_each(
                       boost::make_counting_iterator(0),
                       boost::make_counting_iterator(num),
         [this, &t, len, hint, &extents] (auto i) {
         return alloc_non_data_extent<T>(t, hint, len).si_then(
           [&extents](auto &&node) {
           extents.push_back(node);
         });
       }).si_then([&extents, &t, FNAME] {
         SUBDEBUGT(seastore_tm, "allocated {} extents", t, extents.size());
         return alloc_extents_iertr::make_ready_future
                <std::vector<TCachedExtentRef<T>>>(std::move(extents));
       });
     });
  }

  // non-trivial method, should only be used in DEBUG build
  bool is_prefix_cached(laddr_t prefix) {
    if (!logical_bucket) {
      return true;
    }
    return logical_bucket->is_cached(prefix);
  }

  void update_logical_bucket_for_read(laddr_t prefix) {
    if (logical_bucket) {
      logical_bucket->move_to_top(prefix.get_object_prefix());
    }
  }

  bool is_cold_device(device_id_t id) const {
    return epm->is_cold_device(id);
  }

  /**
   * submit_transaction
   *
   * Atomically submits transaction to persistence
   *
   * reserved: usage already reserved through reserve_writer_usage(). The
   * submit then never waits for space (see writer_gate_t).
   */
  using submit_transaction_iertr = base_iertr;
  submit_transaction_iertr::future<> submit_transaction(
    Transaction &,
    const io_usage_t *reserved = nullptr);

  /**
   * reserve_writer_usage
   *
   * Reserves the space a writer will consume, before it takes the writer
   * gate. May wait for background work, so it must not be called while
   * holding the gate. Reservations are serialized.
   */
  seastar::future<> reserve_writer_usage(io_usage_t usage) {
    auto units = co_await seastar::get_units(reserve_lock, 1);
    co_await epm->reserve_projected_usage(usage);
  }

  void release_writer_usage(const io_usage_t &usage) {
    epm->release_projected_usage(usage);
  }

  /**
   * flush
   *
   * Block until all outstanding IOs on handle are committed.
   * Note, flush() machinery must go through the same pipeline
   * stages and locks as submit_transaction.
   */
  seastar::future<> flush(OrderingHandle &handle);

  /*
   * ExtentCallbackInterface
   */

  shard_stats_t& get_shard_stats() {
    return shard_stats;
  }

  writer_gate_t& get_writer_gate() final {
    return writer_gate;
  }

  /// weak transaction should be type READ
  TransactionRef create_transaction(
      Transaction::src_t src,
      const char* name,
      cache_hint_t cache_hint = CACHE_HINT_TOUCH,
      bool is_weak=false) final {
    return cache->create_transaction(src, name, cache_hint, is_weak);
  }

  using ExtentCallbackInterface::submit_transaction_direct_ret;
  submit_transaction_direct_ret submit_transaction_direct(
    Transaction &t,
    std::optional<journal_seq_t> seq_to_trim = std::nullopt) final;

  using ExtentCallbackInterface::get_next_dirty_extents_ret;
  get_next_dirty_extents_ret get_next_dirty_extents(
    Transaction &t,
    journal_seq_t seq,
    size_t max_bytes) final;
  
  std::optional<std::pair<lognode_deltas_t, size_t>> get_pending_lognode_delta_by_oid(
    ghobject_t oid, transaction_id_t trans_id, bool force = false) {
    return cache->get_pending_lognode_delta_by_oid(oid, trans_id, force);
  }

  using ExtentCallbackInterface::get_next_dirty_log_node_by_oid_ret;
  get_next_dirty_log_node_by_oid_ret get_next_dirty_log_node_by_oid(
    journal_seq_t seq) final;

  bool has_pending_lognode_deltas() final {
    return cache->has_pending_lognode_deltas();
  }

  std::optional<size_t> pending_lognode_delta_size(ghobject_t oid) {
    return cache->pending_lognode_delta_size(oid); 
  }

  void delete_lognode_delta(ghobject_t oid) {
    return cache->delete_lognode_delta(oid); 
  }

  bool has_unflushed_lognode_deltas(ghobject_t oid) const {
    return cache->has_unflushed_lognode_deltas(oid);
  }

  using ExtentCallbackInterface::rewrite_extent_ret;
  rewrite_extent_ret rewrite_extent(
    Transaction &t,
    CachedExtentRef extent,
    rewrite_gen_t target_generation,
    sea_time_point modify_time) final;

  using ExtentCallbackInterface::rewrite_extents_ret;
  rewrite_extents_ret rewrite_extents(
    Transaction &t,
    std::vector<CachedExtentRef> &extents,
    rewrite_gen_t target_generation,
    placement_hint_t hint,
    sea_time_point modify_time) final;

  using ExtentCallbackInterface::promote_extent_ret;
  promote_extent_ret promote_extent(
    Transaction &t,
    CachedExtentRef extent) final;

  promote_extent_ret promote_extents_from_disk(
    Transaction &t,
    paddr_t paddr) final;

  using ExtentCallbackInterface::demote_region_res_t;
  using ExtentCallbackInterface::demote_region_ret;
  demote_region_ret demote_region(
    Transaction &t,
    laddr_t start,
    std::size_t max_proceed_size) final;

  maybe_remove_shadow_ret maybe_remove_shadow(
    Transaction &t,
    CachedExtent &e) {
    if (!e.is_logical()) {
      co_return;
    }
    auto &extent = static_cast<LogicalChildNode&>(e);
    auto cursor = co_await lba_manager->get_cursor(t, extent
    ).handle_error_interruptible(
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::enoent::assert_failure("unexpected enoent")
    );
    if (cursor->has_shadow_paddr()) {
      if (auto shadow = extent.get_shadow(); shadow) {
        cache->retire_extent(t, shadow);
      } else {
        auto laddr = cursor->get_laddr();
        std::ignore = cache->retire_absent_extent_addr_by_type(
          t, laddr,
          cursor->get_shadow_paddr(),
          cursor->get_length(),
          cursor->get_extent_type(),
          [&extent, laddr](auto &ext) {
            auto lextent = ext.template cast<LogicalChildNode>();
            assert(ext.is_logical());
            assert(!lextent->has_laddr());
            assert(!ext.has_been_invalidated());
            lextent->set_laddr(laddr);
            ext.set_shadow_extent(true);
            extent.set_shadow(lextent);
          }
        );
      }
    }
  }

  using ExtentCallbackInterface::get_extents_if_live_ret;
  get_extents_if_live_ret get_extents_if_live(
    Transaction &t,
    extent_types_t type,
    paddr_t paddr,
    laddr_t laddr,
    extent_len_t len) final;

  /**
   * read_root_meta
   *
   * Read root block meta entry for key.
   */
  using read_root_meta_iertr = base_iertr;
  using read_root_meta_bare = std::optional<std::string>;
  using read_root_meta_ret = read_root_meta_iertr::future<
    read_root_meta_bare>;
  read_root_meta_ret read_root_meta(
    Transaction &t,
    const std::string &key) {
    return cache->get_root(
      t
    ).si_then([&t, this](auto root) {
      return read_extent<RootMetaBlock>(t, root->root.meta);
    }).si_then([key, &t](auto maybe_indirect_extent) {
      LOG_PREFIX(TransactionManager::read_root_meta);
      assert(!maybe_indirect_extent.is_indirect());
      assert(!maybe_indirect_extent.is_clone);
      auto& mblock = maybe_indirect_extent.extent;
      auto meta = mblock->get_meta();
      auto iter = meta.find(key);
      if (iter == meta.end()) {
        SUBDEBUGT(seastore_tm, "{} -> nullopt", t, key);
	return seastar::make_ready_future<read_root_meta_bare>(std::nullopt);
      } else {
        SUBDEBUGT(seastore_tm, "{} -> {}", t, key, iter->second);
	return seastar::make_ready_future<read_root_meta_bare>(iter->second);
      }
    }).handle_error_interruptible(
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::assert_all("unexpected error!")
    );
  }

  /**
   * init_root_meta
   *
   * create the root meta block
   */
  using init_root_meta_iertr = base_iertr;
  using init_root_meta_ret = init_root_meta_iertr::future<>;
  init_root_meta_ret init_root_meta(Transaction &t) {
    return alloc_non_data_extent<RootMetaBlock>(
      t, laddr_hint_t::create_as_fixed(L_ADDR_MIN), RootMetaBlock::SIZE
    ).si_then([this, &t](auto meta) {
      meta->set_meta(RootMetaBlock::meta_t{});
      return cache->get_root(t
      ).si_then([this, &t, meta](auto root) {
	auto mroot = cache->duplicate_for_write(
	  t, root)->template cast<RootBlock>();
	mroot->root.meta = meta->get_laddr();
	return seastar::now();
      });
    }).handle_error_interruptible(
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::assert_all("unexpected error!")
    );
  }

  /**
   * update_root_meta
   *
   * Update root block meta entry for key to value.
   */
  using update_root_meta_iertr = base_iertr;
  using update_root_meta_ret = update_root_meta_iertr::future<>;
  update_root_meta_ret update_root_meta(
    Transaction& t,
    const std::string& key,
    const std::string& value) {
    LOG_PREFIX(TransactionManager::update_root_meta);
    SUBDEBUGT(seastore_tm, "seastore_tm, {} -> {} ...", t, key, value);
    return cache->get_root(
      t
    ).si_then([this, &t](RootBlockRef root) {
      return read_extent<RootMetaBlock>(t, root->root.meta);
    }).si_then([this, key, value, &t](auto maybe_indirect_extent) {
      assert(!maybe_indirect_extent.is_indirect());
      assert(!maybe_indirect_extent.is_clone);
      auto& mblock = maybe_indirect_extent.extent;
      mblock = get_mutable_extent(t, mblock
	)->template cast<RootMetaBlock>();

      auto meta = mblock->get_meta();
      meta[key] = value;

      mblock->set_meta(meta);
      return seastar::now();
    }).handle_error_interruptible(
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::assert_all("unexpected error!")
    );
  }

  /**
   * read_meta_onode_root
   *
   * Get the meta collection's onode-tree root logical address.
   */
  using read_meta_onode_root_iertr = base_iertr;
  using read_meta_onode_root_ret = read_meta_onode_root_iertr::future<laddr_t>;
  read_meta_onode_root_ret read_meta_onode_root(Transaction &t) {
    return cache->get_root(t).si_then([&t](auto croot) {
      LOG_PREFIX(TransactionManager::read_meta_onode_root);
      laddr_t ret = croot->get_root().meta_onode_root;
      SUBTRACET(seastore_tm, "{}", t, ret);
      return ret;
    });
  }

  /**
   * write_meta_onode_root
   *
   * Write the meta collection's onode-tree root logical address, must be
   * called after read.
   */
  void write_meta_onode_root(Transaction &t, laddr_t addr) {
    LOG_PREFIX(TransactionManager::write_meta_onode_root);
    SUBDEBUGT(seastore_tm, "{}", t, addr);
    auto croot = cache->get_root_fast(t);
    croot = cache->duplicate_for_write(t, croot)->cast<RootBlock>();
    croot->get_root().meta_onode_root = addr;
  }

  /**
   * read_collection_root
   *
   * Get collection root addr
   */
  using read_collection_root_iertr = base_iertr;
  using read_collection_root_ret = read_collection_root_iertr::future<
    coll_root_t>;
  read_collection_root_ret read_collection_root(Transaction &t) {
    return cache->get_root(t).si_then([&t](auto croot) {
      LOG_PREFIX(TransactionManager::read_collection_root);
      auto ret = croot->get_root().collection_root.get();
      SUBTRACET(seastore_tm, "{}~0x{:x}",
                t, ret.get_location(), ret.get_size());
      return ret;
    });
  }

  /**
   * write_collection_root
   *
   * Update collection root addr
   */
  void write_collection_root(Transaction &t, coll_root_t cmroot) {
    LOG_PREFIX(TransactionManager::write_collection_root);
    SUBDEBUGT(seastore_tm, "{}~0x{:x}",
              t, cmroot.get_location(), cmroot.get_size());
    auto croot = cache->get_root_fast(t);
    croot = cache->duplicate_for_write(t, croot)->cast<RootBlock>();
    croot->get_root().collection_root.update(cmroot);
  }

  extent_len_t get_block_size() const {
    return epm->get_block_size();
  }

  store_statfs_t store_stat() const {
    return epm->get_stat();
  }

  bool is_storage_full() const {
    return epm->is_storage_full();
  }

  ExtentTransViewRetriever& get_etvr() {
    return *cache;
  }

  using remap_entry_t = LBAManager::remap_entry_t;
  using remap_mappings_iertr = base_iertr;
  using remap_mappings_ret = remap_mappings_iertr::future<
    std::vector<LBAMapping>>;
  template <typename T, std::size_t N>
  remap_mappings_ret remap_mappings(
    Transaction &t,
    LBAMapping mapping,
    std::array<TransactionManager::remap_entry_t, N> remaps)
  {
    LOG_PREFIX(TransactionManager::remap_mappings);
    if (!mapping.is_indirect() && mapping.is_zero_reserved()) {
      SUBDEBUGT(seastore_tm, "zero reserved, mapping {}, {} remaps",
		t, mapping, remaps);
      ceph_assert(!mapping.has_shadow_val());
      //TODO: drop this assert
      assert(mapping.get_extent_type() == extent_types_t::OBJECT_DATA_BLOCK);
      auto type = mapping.get_extent_type();
      std::vector<LBAMapping> ret;
      auto orig_laddr = mapping.get_key();
      auto pos = co_await remove(
	t, std::move(mapping)
      ).handle_error_interruptible(
	remap_mappings_iertr::pass_further{},
	crimson::ct_error::assert_all("unexpected error")
      );
      for (auto &remap : remaps) {
	auto laddr = (orig_laddr + remap.offset).checked_to_laddr();
	auto new_mapping = co_await this->reserve_region(
	  t,
	  std::move(pos),
	  laddr,
	  remap.len,
          type
	).handle_error_interruptible(
	  remap_mappings_iertr::pass_further{},
	  crimson::ct_error::assert_all("unexpected error")
	);
	ret.emplace_back(new_mapping);
	pos = co_await new_mapping.next();
      }
      co_return ret;
    } else {
      SUBDEBUGT(
	seastore_tm,
	"not zero reserved, calling remap_pin, mapping {}, {} remaps",
	t, mapping, remaps);
      co_return co_await remap_pin<T, N>(
	t, std::move(mapping), std::move(remaps));
    }
  }

  /*
   * punch_hole_in_mapping
   *
   * punch an lba hole inside a single mapping, this requires laddr~len
   * is within the mapping.
   *
   * Return: the position for later inserts, e.g. the mapping next to
   * 	     the hole
   */
  using punch_mappings_iertr = base_iertr;
  using punch_mappings_ret = punch_mappings_iertr::future<LBAMapping>;
  template <typename T>
  punch_mappings_ret punch_hole_in_mapping(
    Transaction &t,
    laddr_t laddr,
    objaddr_t aligned_len,
    LBAMapping mapping)
  {
    LOG_PREFIX(TransactionManager::punch_hole_in_mapping);
    SUBDEBUGT(seastore_tm, "{}~{} {}", t, laddr, aligned_len, mapping);
    assert(!mapping.is_pending());
    assert(laddr >= mapping.get_key() &&
	laddr + aligned_len <= mapping.get_key() + mapping.get_length());
    if (laddr > mapping.get_key()) {
      if (laddr + aligned_len < mapping.get_key() + mapping.get_length()) {
	auto offset1 = laddr.template get_byte_distance<
	  extent_len_t>(mapping.get_key());
	auto offset2 = (laddr + aligned_len).template get_byte_distance<
	  extent_len_t>(mapping.get_key());
	auto len2 = mapping.get_length() - offset2;
	return remap_mappings<T, 2>(
	  t,
	  std::move(mapping),
	  std::array{
	    remap_entry_t{0, offset1},
	    remap_entry_t{offset2, len2}}
	).si_then([](auto ret) {
	  assert(ret.size() == 2);
	  return std::move(ret.back());
	});
      } else {
	return cut_mapping<T>(t, laddr, std::move(mapping), true
	).si_then([](auto mapping) {
	  return mapping.next();
	});
      }
    } else if (laddr + aligned_len < mapping.get_key() + mapping.get_length()) {
      return cut_mapping<T>(
	t, (laddr + aligned_len).checked_to_laddr(), std::move(mapping), false);
    } else {
      if (mapping.is_linked_direct() && mapping.get_val().is_absolute()) {
	update_hit_ratio(t, mapping.get_val().get_device_id());
      }
      return remove(t, std::move(mapping)
      ).handle_error_interruptible(
	punch_mappings_iertr::pass_further{},
	crimson::ct_error::assert_all("impossible")
      );
    }
  }

  /*
   * cut_mapping
   *
   * remove the left/right part of the mapping
   *
   * Return: the remaining part of the mapping
   */
  using cut_mapping_iertr = punch_mappings_ret;
  using cut_mapping_ret = punch_mappings_ret;
  template <typename T>
  cut_mapping_ret cut_mapping(
    Transaction &t,
    laddr_t pivot,
    LBAMapping mapping,
    bool keep_left)
  {
    LOG_PREFIX(TransactionManager::cut_mapping);
    SUBDEBUGT(seastore_tm, "{} {} {}",
      t, pivot, mapping, keep_left ? "LEFT" : "RIGHT");
    assert(mapping.is_indirect() || mapping.is_data_stable());
    assert(pivot > mapping.get_key() &&
      pivot < mapping.get_key() + mapping.get_length());
    auto offset = keep_left
      ? 0
      : pivot.template get_byte_distance<extent_len_t>(mapping.get_key());
    auto len = keep_left
      ? pivot.template get_byte_distance<
	extent_len_t>(mapping.get_key())
      : pivot.template get_byte_distance<
	extent_len_t>(mapping.get_key() + mapping.get_length());
    return remap_mappings<T, 1>(
      t,
      std::move(mapping),
      std::array{remap_entry_t{offset, len}}
    ).si_then([] (auto ret) {
      assert(ret.size() == 1);
      return std::move(ret.back());
    });
  }

  struct remove_mappings_param_t {
    bool cascade_remove_on_indirect = true;
    bool skip_direct_mapping = false;
  };
  /*
   * remove_mappings_in_range
   *
   * remove the mappings that are completely inside the range start~unaligned_len
   *
   * Return: the mapping next to the right boundary of the range
   */
  punch_mappings_ret remove_mappings_in_range(
    Transaction &t,
    laddr_t start,
    objaddr_t unaligned_len,
    LBAMapping first_mapping,
    remove_mappings_param_t params);

  bool support_logical_bucket() const {
    return epm->has_cold_tier() && logical_bucket != nullptr;
  }

  ~TransactionManager();

private:
  friend class Transaction;

  CacheRef cache;
  LBAManagerRef lba_manager;
  JournalRef journal;
  ExtentPlacementManagerRef epm;
  BackrefManagerRef backref_manager;

  WritePipeline write_pipeline;
  LogicalBucket *logical_bucket;

  bool full_extent_integrity_check = true;

  shard_stats_t& shard_stats;

  writer_gate_t writer_gate;
  seastar::semaphore reserve_lock{1};
  bool warned_ungated_commit = false;
  bool warned_overcommit = false;

  bool can_drop_backref() const {
    return cache->can_drop_backref();
  }

  // use memory addresses as the key for comparing extents,
  // this makes sure that mutexes of extents are always
  // acquired in the same order, avoiding dead locks.
  struct mem_addr_cmp_t {
    bool operator()(const CachedExtentRef &lhs,
                    const CachedExtentRef &rhs) const {
      return lhs.get() < rhs.get();
    }
  };


  using resolve_cursor_to_mapping_iertr = base_iertr;
  resolve_cursor_to_mapping_iertr::future<LBAMapping>
  resolve_cursor_to_mapping(
    Transaction &t,
    LBACursorRef cursor);

  using complete_mapping_iertr = base_iertr;
  using complete_mapping_ret = complete_mapping_iertr::future<LBAMapping>;
  complete_mapping_ret complete_mapping(
    Transaction &t,
    LBAMapping mapping) {
    if (mapping.is_complete()) {
      co_return co_await mapping.refresh();
    } else {
      ceph_assert(mapping.indirect_cursor);
      co_return co_await resolve_cursor_to_mapping(
	t,
	std::move(mapping.indirect_cursor));
    }
  }

  using LBALeafNode = lba::LBALeafNode;
  get_child_ret_t<LBALeafNode, LogicalChildNode> get_extent_if_linked(
    Transaction &t,
    LBACursor &cursor)
  {
    ceph_assert(cursor.is_viewable());
    ceph_assert(cursor.ctx.trans.get_trans_id()
		== t.get_trans_id());
    assert(!cursor.is_end());
    assert(cursor.get_pos() != BTREENODE_POS_NULL);
    ceph_assert(t.get_trans_id() == cursor.ctx.trans.get_trans_id());
    auto p = cursor.parent->cast<LBALeafNode>();
    auto v = p->template get_child<LogicalChildNode>(
      t, cursor.ctx.cache, cursor.get_pos(), cursor.key);
    if (v.has_child()) {
      return v.get_child_fut_as<LogicalChildNode>(
      ).si_then([&t](auto lext) {
        if (auto shadow = lext->get_shadow();\
            shadow && shadow->is_stable()) {
          std::ignore = t.maybe_add_to_read_set(shadow);
        }
        return lext;
      });
    }
    return v;
  }

  base_iertr::future<LogicalChildNodeRef> read_cursor_by_type(
    Transaction &t,
    LBACursorRef cursor,
    extent_types_t type)
  {
    assert(cursor->is_direct());
    // Note: pin might be a clone
    auto v = get_extent_if_linked(t, *cursor);
    // checking the lba child must be atomic with creating
    // and linking the absent child
    if (v.has_child()) {
      auto extent = co_await v.get_child_fut_as<LogicalChildNode>();
      auto len = extent->get_length();
      auto ext = co_await cache->read_extent_maybe_partial(
	t, std::move(extent), 0, len);
      ceph_assert(ext->get_type() == type);
      co_return ext;
    } else {
      auto extent = co_await cursor_to_extent_by_type(
	t, cursor, v.get_child_pos(), type);
      co_return extent;
    }
  }

  /**
   * remap_pin
   *
   * Remap original extent to new extents.
   * Return the pins of new extent.
   */
  using remap_pin_iertr = base_iertr;
  using remap_pin_ret = remap_pin_iertr::future<std::vector<LBAMapping>>;
  template <typename T, std::size_t N>
  remap_pin_ret remap_pin(
    Transaction &t,
    LBAMapping pin,
    std::array<remap_entry_t, N> remaps) {
    static_assert(std::is_base_of_v<LogicalChildNode, T>);
    // data extents don't need maybe_init yet, currently,
    static_assert(is_data_type(T::TYPE));
    // must be user-oriented required by (the potential) maybe_init
    assert(is_user_transaction(t.get_src()));
    assert(pin.is_indirect() || !pin.is_zero_reserved());

    LOG_PREFIX(TransactionManager::remap_pin);
#ifndef NDEBUG
    std::sort(remaps.begin(), remaps.end(),
      [](remap_entry_t x, remap_entry_t y) {
        return x.offset < y.offset;
    });
    auto original_len = pin.get_length();
    extent_len_t total_remap_len = 0;
    extent_len_t last_offset = 0;
    extent_len_t last_len = 0;

    for (auto &remap : remaps) {
      auto remap_offset = remap.offset;
      auto remap_len = remap.len;
      assert(remap_len > 0);
      total_remap_len += remap.len;
      assert(remap_offset >= (last_offset + last_len));
      last_offset = remap_offset;
      last_len = remap_len;
    }
    if (remaps.size() == 1) {
      assert(total_remap_len < original_len);
    } else {
      assert(total_remap_len <= original_len);
    }
#endif

    co_await pin.co_refresh();
    if (pin.is_indirect()) {
      SUBDEBUGT(seastore_tm, "{} into {} remaps ...",
        t, pin, remaps.size());
      pin = co_await complete_mapping(t, std::move(pin));
    } else {
      laddr_t original_laddr = pin.get_key();
      extent_len_t original_len = pin.get_length();
      paddr_t original_paddr = pin.get_val();
      SUBDEBUGT(seastore_tm, "{}~0x{:x} {} into {} remaps ... {}",
        t, original_laddr, original_len, original_paddr, remaps.size(), pin);
      ceph_assert(!pin.is_clone());

      TCachedExtentRef<T> extent;
      if (full_extent_integrity_check) {
        SUBTRACET(seastore_tm, "{} reading pin...", t, pin);
        // read the entire extent from disk (See: pin_to_extent)
        auto maybe_indirect_extent = co_await read_pin<T>(t, pin);
        assert(!maybe_indirect_extent.is_indirect());
        assert(!maybe_indirect_extent.is_clone);
        extent = maybe_indirect_extent.extent;
      } else {
	auto ret = get_extent_if_linked(t, *(pin.direct_cursor));
        if (ret.has_child()) {
          SUBTRACET(seastore_tm, "getting linked child...", t);
          extent = co_await ret.template get_child_fut_as<T>();
          if (!extent->is_seen_by_users()) {
            // Note, no maybe_init available for data extents
            extent->set_seen_by_users();
          }
        } else {
          SUBTRACET(seastore_tm, "retire extent place holder...", t);
          auto &child_pos = ret.get_child_pos();
          auto laddr = pin.get_key();
          auto ext = cache->retire_absent_extent_addr_by_type(
            t, laddr, pin.get_val(), original_len, pin.get_extent_type(),
            [&child_pos, laddr](auto &extent) mutable {
              auto lextent = extent.template cast<LogicalChildNode>();
              assert(extent.is_logical());
              assert(!lextent->has_laddr());
              assert(!extent.has_been_invalidated());
              child_pos.link_child(lextent.get());
              lextent->set_laddr(laddr);
            }
          )->template cast<LogicalChildNode>();
          if (pin.has_shadow_val()) {
            cache->retire_absent_extent_addr_by_type(
              t, pin.get_key(), pin.get_shadow_val(),
              original_len, pin.get_extent_type(),
              [laddr, ext](auto &extent) {
                auto lextent = extent.template cast<LogicalChildNode>();
                assert(extent.is_logical());
                assert(!lextent->has_laddr());
                assert(!extent.has_been_invalidated());
                lextent->set_laddr(laddr);
                extent.set_shadow_extent(true);
                ext->set_shadow(lextent);
              }
            );
          }

        }
      }

      if (full_extent_integrity_check) {
        ceph_assert(extent && extent->is_fully_loaded());
        // CRC_NULL shouldn't be possible when full extent
        // integrity checks are enabled.
        assert(extent->calc_crc32c() != CRC_NULL);
      }

      std::optional<ceph::bufferptr> original_bptr;
      // TODO: preserve the bufferspace if partially loaded
      if (extent && extent->is_fully_loaded()) {
        SUBDEBUGT(seastore_tm, "extent fully loaded...", t);
        ceph_assert(extent->is_data_stable());
        ceph_assert(extent->get_length() >= original_len);
        ceph_assert(extent->get_paddr() == pin.get_val());
        original_bptr = extent->get_bptr();
      }
      if (extent) {
        SUBTRACET(seastore_tm, "retire extent...", t);
        assert(extent->is_seen_by_users());
        cache->retire_extent(t, extent);
        if (pin.has_shadow_val()) {
          if (auto shadow = extent->get_shadow()) {
            cache->retire_extent(t, shadow);
          } else {
            auto laddr = pin.get_key();
            cache->retire_absent_extent_addr_by_type(
              t, laddr, pin.get_shadow_val(),
              original_len, pin.get_extent_type(),
              [laddr, extent](auto &ext) {
                auto lextent = ext.template cast<LogicalChildNode>();
                assert(ext.is_logical());
                assert(!lextent->has_laddr());
                assert(!ext.has_been_invalidated());
                lextent->set_laddr(laddr);
                ext.set_shadow_extent(true);
                extent->set_shadow(lextent);
              }
            );
          }
        }
      }
      for (auto &remap : remaps) {
        auto remap_offset = remap.offset;
        auto remap_len = remap.len;
        auto remap_laddr = (original_laddr + remap_offset).checked_to_laddr();
        auto remap_paddr = pin.get_val().add_offset(remap_offset);
        auto shadow_paddr = P_ADDR_NULL;
        if (pin.has_shadow_val()) {
          assert(pin.get_shadow_val() != P_ADDR_NULL);
          shadow_paddr = pin.get_shadow_val().add_offset(remap_offset);
        }
        SUBDEBUGT(seastore_tm, "remap direct pin into {}~0x{:x} {} ...",
                  t, remap_laddr, remap_len, remap_paddr);
        ceph_assert(remap_len < original_len);
        ceph_assert(remap_offset + remap_len <= original_len);
        ceph_assert(remap_len != 0);
        ceph_assert(remap_offset % cache->get_block_size() == 0);
        ceph_assert(remap_len % cache->get_block_size() == 0);
        auto remapped_extent = cache->alloc_remapped_extent<T>(
          t,
          remap_laddr,
          remap_paddr,
          remap_offset,
          remap_len,
          original_bptr);
        if (shadow_paddr != P_ADDR_NULL) {
          SUBTRACET(seastore_tm, "remap shadow {}", t, shadow_paddr);
          auto cold_ext = cache->alloc_remapped_extent<T>(
            t,
            remap_laddr,
            shadow_paddr,
            remap_offset,
            remap_len,
            std::nullopt);
          cold_ext->set_shadow_extent(true);
          auto &lremapped = static_cast<
            LogicalChildNode&>(*remapped_extent);
          auto lcold_ext = cold_ext->template cast<LogicalChildNode>();
          lremapped.set_shadow(lcold_ext);
        }
        // user must initialize the logical extent themselves.
        remapped_extent->set_seen_by_users();
        remap.extent = remapped_extent.get();
      }
    }

    auto cursors = co_await lba_manager->remap_mappings(
      t,
      pin.get_effective_cursor_ref(),
      std::vector<remap_entry_t>(remaps.begin(), remaps.end())
    ).handle_error_interruptible(
      remap_pin_iertr::pass_further{},
      crimson::ct_error::assert_all(
	"TransactionManager::remap_pin hit invalid error"
      )
    );

    std::vector<LBAMapping> ret;
    if (pin.is_indirect()) {
      co_await pin.direct_cursor->refresh();
      for (auto &cursor : cursors) {
	ret.push_back(
	  LBAMapping::create_indirect(
	    pin.direct_cursor,
	    cursor));
      }
    } else {
      for (auto &cursor : cursors) {
	ret.push_back(
	  LBAMapping::create_direct(
	    cursor));
      }
    }
    if (remaps.size() > 1 && pin.is_indirect()) {
      assert(pin.direct_cursor->is_viewable());
      co_await lba_manager->update_mapping_refcount(
	t, pin.direct_cursor, 1);
    }
    co_await trans_intr::parallel_for_each(
      ret,
      [](auto &remapped_mapping) {
	return remapped_mapping.refresh(
	).si_then([&remapped_mapping](auto mapping) {
	  remapped_mapping = std::move(mapping);
	});
      });
    SUBDEBUGT(seastore_tm, "remapped {} pins", t, ret.size());
    co_return ret;
  }

  ref_iertr::future<LBAMapping> _remove(
    Transaction &t,
    LBAMapping mapping);

  ref_iertr::future<LBAMapping>
  _remove_indirect_mapping_only(
    Transaction &t,
    LBAMapping mapping);

  rewrite_extent_iertr::future<std::vector<CachedExtentRef>>
  rewrite_logical_extent(
    Transaction& t,
    LogicalChildNodeRef extent,
    paddr_t hint);

  submit_transaction_direct_ret do_submit_transaction(
    Transaction &t,
    ExtentPlacementManager::dispatch_result_t dispatch_result,
    std::optional<journal_seq_t> seq_to_trim = std::nullopt);

  using update_lba_mappings_ret = LBAManager::update_mappings_ret;
  update_lba_mappings_ret update_lba_mappings(
    Transaction &t,
    std::vector<CachedExtentRef> &pre_allocated_extents);

  /**
   * pin_to_extent
   *
   * Get extent mapped at pin.
   * partially load buffer from direct_partial_off~partial_len if not present.
   */
  using pin_to_extent_iertr = base_iertr;
  template <typename T>
  using pin_to_extent_ret = pin_to_extent_iertr::future<
    TCachedExtentRef<T>>;
  template <typename T>
  pin_to_extent_ret<T> pin_to_extent(
    Transaction &t,
    LBAMapping pin,
    child_pos_t<LBALeafNode> child_pos,
    extent_len_t direct_partial_off,
    extent_len_t partial_len,
    lextent_init_func_t<T> &&maybe_init) {
    LOG_PREFIX(TransactionManager::pin_to_extent);
    SUBDEBUGT(seastore_tm, "getting absent extent from pin {}, 0x{:x}~0x{:x} ...",
              t, pin, direct_partial_off, partial_len);
    static_assert(is_logical_type(T::TYPE));
    // must be user-oriented required by maybe_init
    assert(is_user_transaction(t.get_src()) ||
      t.get_src() == Transaction::src_t::TRIM_LOG);
    assert(pin.is_viewable());
    auto direct_length = pin.get_intermediate_length();
    if (full_extent_integrity_check) {
      direct_partial_off = 0;
      partial_len = direct_length;
    }

    // are we reading the entire extent?
    bool is_full_extent = (direct_partial_off == 0 &&
                           partial_len == direct_length);
    SUBDEBUGT(seastore_tm, "getting absent extent from pin {}, 0x{:x}~0x{:x} full extent: {}...",
              t, pin, direct_partial_off, partial_len, is_full_extent);

    auto ref = co_await cache->get_absent_extent<T>(
      t,
      pin.get_val(),
      direct_length,
      direct_partial_off,
      partial_len,
      // extent_init_func
      seastar::coroutine::lambda(
        [laddr=pin.get_intermediate_base(),
        maybe_init=std::move(maybe_init),
        child_pos=std::move(child_pos)] (T &extent) mutable {
          assert(extent.is_logical());
          assert(!extent.has_laddr());
          assert(!extent.has_been_invalidated());
          child_pos.link_child(&extent);
          extent.set_laddr(laddr);
          maybe_init(extent);
          extent.set_seen_by_users();
      }),
      pin.get_checksum()
    );

    SUBDEBUGT(seastore_tm, "got extent -- {} fully_loaded: {}",
              t, *ref, ref->is_fully_loaded());

    co_return std::move(ref);
  }

  /**
   * cursor_to_extent_by_type
   *
   * Get extent mapped at cursor.
   */
  using cursor_to_extent_by_type_ret = pin_to_extent_iertr::future<
    LogicalChildNodeRef>;
  cursor_to_extent_by_type_ret cursor_to_extent_by_type(
      Transaction &t,
      LBACursorRef cursor,
      child_pos_t<LBALeafNode> child_pos,
      extent_types_t type)
  {
    LOG_PREFIX(TransactionManager::cursor_to_extent_by_type);
    SUBTRACET(seastore_tm, "getting absent extent from cursor {} type {} ...",
              t, *cursor, type);
    assert(is_logical_type(type));
    assert(is_background_transaction(t.get_src()));
    ceph_assert(cursor->is_direct());
    laddr_t direct_key = cursor->get_laddr();
    extent_len_t direct_length = cursor->get_length();
    auto ref = co_await cache->get_absent_extent_by_type(
      t,
      type,
      cursor->get_paddr(),
      direct_key,
      direct_length,
      // extent_init_func
      seastar::coroutine::lambda(
      [direct_key, child_pos=std::move(child_pos)]
      (CachedExtent &extent) mutable {
        assert(extent.is_logical());
        auto &lextent = static_cast<LogicalChildNode&>(extent);
        assert(!lextent.has_laddr());
        assert(!lextent.has_been_invalidated());
        child_pos.link_child(&lextent);
        lextent.set_laddr(direct_key);
        // No change to extent::seen_by_user because this path is only
        // for background cleaning.
      }
    ),
    cursor->get_checksum());
    SUBDEBUGT(seastore_tm, "got extent -- {} fully_loaded: {}",
              t, *ref, ref->is_fully_loaded());
    assert(ref->is_fully_loaded());
    co_return ref->template cast<LogicalChildNode>();
  }

  bool get_checksum_needed(paddr_t paddr) {
    if (paddr.is_record_relative()) {
      return journal->is_checksum_needed();
    }
    return epm->get_checksum_needed(paddr);
  }

  friend class ::transaction_manager_test_t;
  friend class ::object_data_handler_test_t;
public:
  // Testing interfaces
  auto get_epm() {
    return epm.get();
  }

  auto get_lba_manager() {
    return lba_manager.get();
  }

  auto get_backref_manager() {
    return backref_manager.get();
  }

  auto get_cache() {
    return cache.get();
  }
  auto get_journal() {
    return journal.get();
  }
};
using TransactionManagerRef = std::unique_ptr<TransactionManager>;

TransactionManagerRef make_transaction_manager(
    Device *primary_device,
    const std::vector<Device*> &cache_devices,
    const std::vector<Device*> &data_devices,
    shard_stats_t& shard_stats,
    store_index_t store_index,
    bool is_test);
}
