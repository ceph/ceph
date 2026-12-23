// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <algorithm>
#include <set>

#include "include/denc.h"
#include "include/intarith.h"

#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/journal.h"
#include "crimson/os/seastore/journal/circular_bounded_journal.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/random_block_manager/rbm_device.h"
#include "crimson/os/seastore/object_data_handler.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h"
#include "crimson/os/seastore/omap_manager/log/log_node.h"

/*
 * TransactionManager logs
 *
 * levels:
 * - INFO: major initiation, closing operations
 * - DEBUG: major extent related operations, INFO details
 * - TRACE: DEBUG details
 * - seastore_t logs
 */
SET_SUBSYS(seastore_tm);

namespace crimson::os::seastore {

TransactionManager::TransactionManager(
  JournalRef _journal,
  CacheRef _cache,
  LBAManagerRef _lba_manager,
  ExtentPlacementManagerRef &&_epm,
  BackrefManagerRef&& _backref_manager,
  shard_stats_t& _shard_stats)
  : cache(std::move(_cache)),
    lba_manager(std::move(_lba_manager)),
    journal(std::move(_journal)),
    epm(std::move(_epm)),
    backref_manager(std::move(_backref_manager)),
    logical_bucket(nullptr),
    full_extent_integrity_check(
      crimson::common::get_conf<bool>(
        "seastore_full_integrity_check")),
    shard_stats(_shard_stats)
{
  epm->set_extent_callback(this);
  journal->set_write_pipeline(&write_pipeline);
  if (epm->has_cold_tier()) {
    logical_bucket = epm->get_logical_bucket();
    assert(support_logical_bucket());
  }
}

TransactionManager::mkfs_ertr::future<> TransactionManager::mkfs()
{
  LOG_PREFIX(TransactionManager::mkfs);
  INFO("...");
  return epm->mount(
  ).safe_then([this] {
    return journal->open_for_mkfs();
  }).safe_then([this](auto start_seq) {
    journal->get_trimmer().update_journal_tails(start_seq, start_seq);
    journal->get_trimmer().set_journal_head(start_seq);
    return epm->open_for_write();
  }).safe_then([this, FNAME]() {
    ++(shard_stats.io_num);
    ++(shard_stats.pending_io_num);
    // For submit_transaction_direct()
    ++(shard_stats.processing_inlock_io_num);
    ++(shard_stats.repeat_io_num);

    return with_transaction_intr(
      Transaction::src_t::MUTATE,
      "mkfs_tm",
      CACHE_HINT_TOUCH,
      [this, FNAME](auto& t)
    {
      cache->init();
      return cache->mkfs(t
      ).si_then([this, &t] {
        return lba_manager->mkfs(t);
      }).si_then([this, &t] {
        return backref_manager->mkfs(t);
      }).si_then([this, &t] {
        return init_root_meta(t);
      }).si_then([this, FNAME, &t] {
        INFOT("submitting mkfs transaction", t);
        return submit_transaction_direct(t);
      });
    }).handle_error(
      crimson::ct_error::eagain::handle([] {
        ceph_assert(0 == "eagain impossible");
        return mkfs_ertr::now();
      }),
      mkfs_ertr::pass_further{}
    ).finally([this] {
      assert(shard_stats.pending_io_num);
      --(shard_stats.pending_io_num);
      // XXX: it's wrong to assume no failure,
      // but failure leads to fatal error
      --(shard_stats.processing_postlock_io_num);
    });
  }).safe_then([this] {
    return close();
  }).safe_then([FNAME] {
    INFO("done");
  });
}

TransactionManager::mount_ertr::future<>
TransactionManager::mount()
{
  LOG_PREFIX(TransactionManager::mount);
  INFO("...");
  cache->init();
  return epm->mount(
  ).safe_then([this] {
    return journal->replay(
      [this](
	const auto &offsets,
	const auto &e,
	const journal_seq_t &dirty_tail,
	const journal_seq_t &alloc_tail,
	sea_time_point modify_time)
      {
	auto start_seq = offsets.write_result.start_seq;
	return cache->replay_delta(
	  start_seq,
	  offsets.record_block_base,
	  e,
	  dirty_tail,
	  alloc_tail,
	  modify_time);
      });
  }).safe_then([this] {
    return journal->open_for_mount();
  }).safe_then([this](auto start_seq) {
    journal->get_trimmer().set_journal_head(start_seq);
    return with_transaction_weak(
      "mount",
      CACHE_HINT_TOUCH,
      [this](auto &t)
    {
      return cache->init_cached_extents(t, [this](auto &t, auto &e) {
        if (is_backref_node(e->get_type())) {
          return backref_manager->init_cached_extent(t, e);
        } else {
          return lba_manager->init_cached_extent(t, e);
        }
      }).si_then([this, &t] {
        epm->start_scan_space();
        if (can_drop_backref()) {
          return lba_manager->scan_mapped_space(
            t,
            [this](
              paddr_t paddr,
              extent_len_t len,
              extent_types_t type,
              laddr_t laddr) {
            assert(paddr.is_absolute());
            cache->update_tree_extents_num(type, 1);
            epm->mark_space_used(paddr, len);
            if (support_logical_bucket() &&
                !epm->is_cold_device(paddr.get_device_id())) {
              logical_bucket->move_to_top(laddr.get_object_prefix());
            }
          });
        } else {
          return backref_manager->scan_mapped_space(
            t,
            [this](
              paddr_t paddr,
              paddr_t backref_key,
              extent_len_t len,
              extent_types_t type,
              laddr_t laddr) {
            assert(paddr.is_absolute());
            if (is_backref_node(type)) {
              assert(laddr == L_ADDR_NULL);
              assert(backref_key.is_absolute() || backref_key == P_ADDR_MIN);
              backref_manager->cache_new_backref_extent(
                paddr, backref_key, type);
              cache->update_tree_extents_num(type, 1);
              epm->mark_space_used(paddr, len);
            } else if (laddr == L_ADDR_NULL) {
              assert(backref_key == P_ADDR_NULL);
              cache->update_tree_extents_num(type, -1);
              epm->mark_space_free(paddr, len);
            } else {
              assert(backref_key == P_ADDR_NULL);
              cache->update_tree_extents_num(type, 1);
              epm->mark_space_used(paddr, len);
              if (support_logical_bucket() &&
                !epm->is_cold_device(paddr.get_device_id())) {
                logical_bucket->move_to_top(laddr.get_object_prefix());
              }
            }
          });
        }
      });
    });
  }).safe_then([this] {
    return epm->open_for_write();
  }).safe_then([FNAME, this] {
    // start_background() may run a background cycle right away (e.g.
    // trim_dirty rewriting replayed dirty extents, retiring their absent
    // shadow copies): the cache must be out of its boot mode by then.
    cache->boot_done();
    epm->start_background();
    INFO("done");
  }).handle_error(
    mount_ertr::pass_further{},
    crimson::ct_error::assert_all("unhandled error")
  );
}

TransactionManager::close_ertr::future<>
TransactionManager::close() {
  LOG_PREFIX(TransactionManager::close);
  INFO("...");
  return epm->stop_background(
  ).then([this] {
    return cache->close();
  }).safe_then([this] {
    cache->dump_contents();
    return journal->close();
  }).safe_then([this] {
    return epm->close();
  }).safe_then([FNAME] {
    INFO("done");
    return seastar::now();
  });
}

TransactionManager::ref_ret TransactionManager::remove(
  Transaction &t,
  LogicalChildNodeRef ref)
{
  LOG_PREFIX(TransactionManager::remove);
  DEBUGT("{} ...", t, *ref);
  auto cursor = co_await lba_manager->get_cursor(t, *ref);
  assert(cursor->is_direct());
  extent_ref_count_t refcount = cursor->get_refcount();
  auto laddr = cursor->get_laddr();
  auto length = cursor->get_length();
  paddr_t shadow_addr = P_ADDR_NULL;
  if (cursor->has_shadow_paddr()) {
    shadow_addr = cursor->get_shadow_paddr();
  }
  assert(refcount > 0);
  --refcount;
  co_await lba_manager->update_mapping_refcount(
    t, std::move(cursor), -1);
  if (refcount == 0) {
    LogicalChildNodeRef shadow;
    if (ref->is_mutation_pending()) {
      auto &prior = static_cast<LogicalChildNode&>(*ref->get_prior_instance());
      shadow = prior.get_shadow();
    } else {
      shadow = ref->get_shadow();
    }
    cache->retire_extent(t, ref);
    if (shadow_addr != P_ADDR_NULL) {
      if (shadow) {
        cache->retire_extent(t, shadow);
      } else {
        auto laddr = ref->get_laddr();
        cache->retire_absent_extent_addr_by_type(
          t, laddr, shadow_addr, length, ref->get_type(),
          [ref, laddr](auto &extent) {
            auto lextent = extent.template cast<LogicalChildNode>();
            assert(extent.is_logical());
            assert(!lextent->has_laddr());
            assert(!extent.has_been_invalidated());
            lextent->set_laddr(laddr);
            extent.set_shadow_extent(true);
            ref->set_shadow(lextent);
          });
      }
    }
  }
  DEBUGT("removed {}~0x{:x} refcount={} -- {}",
	 t, laddr, length,
	 refcount, *ref);
  co_return refcount;
}

TransactionManager::ref_ret TransactionManager::remove(
  Transaction &t,
  laddr_t offset)
{
  LOG_PREFIX(TransactionManager::remove);
  DEBUGT("{} ...", t, offset);
  auto cursor = co_await lba_manager->get_cursor(t, offset);
  auto refcount = cursor->get_refcount();
  ceph_assert(refcount > 0);
  auto mapping = co_await resolve_cursor_to_mapping(t, std::move(cursor));
  mapping = co_await _remove(t, std::move(mapping));
  co_return refcount - 1;
}

TransactionManager::ref_iertr::future<LBAMapping>
TransactionManager::remove(
  Transaction &t,
  LBAMapping mapping)
{
  mapping = co_await mapping.refresh();
  mapping = co_await _remove(t, std::move(mapping));
  co_return mapping;
}

TransactionManager::ref_iertr::future<LBAMapping>
TransactionManager::_remove_indirect_mapping_only(
  Transaction &t,
  LBAMapping mapping)
{
  assert(mapping.is_indirect());
  auto ret_cursor = co_await lba_manager->update_mapping_refcount(
    t, std::move(mapping.indirect_cursor), -1
  );
  co_return co_await resolve_cursor_to_mapping(
    t,
    ret_cursor);
}

TransactionManager::ref_iertr::future<LBAMapping>
TransactionManager::_remove(
  Transaction &t,
  LBAMapping mapping)
{
  LOG_PREFIX(TransactionManager::_remove);
  DEBUGT("{}", t, mapping);
  mapping = co_await complete_mapping(t, mapping);

  if (!mapping.is_zero_reserved() &&
      mapping.direct_cursor->get_refcount() == 1) {
    auto maybe_mapped_extent = get_extent_if_linked(t, *(mapping.direct_cursor));
    if (maybe_mapped_extent.has_child()) {
      DEBUGT("waiting for child fut for {}", t, mapping);
      auto extent = co_await maybe_mapped_extent.get_child_fut_as<
	LogicalChildNode
	>();
      ceph_assert(extent);
      LogicalChildNodeRef shadow;
      if (extent->is_mutation_pending()) {
        auto &prior = static_cast<LogicalChildNode&>(
          *extent->get_prior_instance());
        shadow = prior.get_shadow();
      } else {
        shadow = extent->get_shadow();
      }
      cache->retire_extent(t, extent);
      if (mapping.has_shadow_val()) {
        if (shadow) {
          cache->retire_extent(t, shadow);
        } else {
          auto laddr = mapping.get_intermediate_base();
          std::ignore = cache->retire_absent_extent_addr_by_type(
            t, laddr,
            mapping.get_shadow_val(),
            mapping.get_intermediate_length(),
            mapping.get_extent_type(),
            [extent, laddr](auto &ext) {
              auto lextent = ext.template cast<LogicalChildNode>();
              assert(ext.is_logical());
              assert(!lextent->has_laddr());
              assert(!ext.has_been_invalidated());
              lextent->set_laddr(laddr);
              ext.set_shadow_extent(true);
              extent->set_shadow(lextent);
            });
        }
      }
    } else {
      auto &child_pos = maybe_mapped_extent.get_child_pos();
      auto laddr = mapping.get_intermediate_base();
      auto ext = cache->retire_absent_extent_addr_by_type(
	t, laddr,
	mapping.get_val(),
	mapping.get_intermediate_length(),
        mapping.get_extent_type(),
        [&child_pos, laddr](auto &extent) mutable {
          auto lextent = extent.template cast<LogicalChildNode>();
          assert(extent.is_logical());
          assert(!lextent->has_laddr());
          assert(!extent.has_been_invalidated());
          child_pos.link_child(lextent.get());
          lextent->set_laddr(laddr);
        }
      )->template cast<LogicalChildNode>();
      if (mapping.has_shadow_val()) {
        std::ignore = cache->retire_absent_extent_addr_by_type(
          t, mapping.get_intermediate_base(),
          mapping.get_shadow_val(),
          mapping.get_intermediate_length(),
          mapping.get_extent_type(),
          [laddr, ext](auto &extent) {
            auto lextent = extent.template cast<LogicalChildNode>();
            assert(extent.is_logical());
            assert(!lextent->has_laddr());
            assert(!extent.has_been_invalidated());
            lextent->set_laddr(laddr);
            extent.set_shadow_extent(true);
            ext->set_shadow(lextent);
          });
      }
    }
  }

  LBACursorRef indirect_cursor;
  if (mapping.is_indirect()) {
    DEBUGT("removing indirect mapping {}~0x{:x} refcount={} -- offset={}",
	   t,
	   mapping.indirect_cursor->get_intermediate_key(),
	   mapping.indirect_cursor->get_length(),
	   mapping.indirect_cursor->get_refcount(),
	   mapping.indirect_cursor->get_laddr());
    ceph_assert(mapping.indirect_cursor->get_refcount() == 1);
    indirect_cursor = co_await lba_manager->update_mapping_refcount(
      t, mapping.indirect_cursor, -1);
    co_await mapping.direct_cursor->refresh();
    if (unlikely(indirect_cursor->get_key() ==
          mapping.direct_cursor->get_key())) {
      // indirect_cursor points to the same mapping as direct_cursor,
      // no need to keep it
      indirect_cursor.reset();
    }
  }

  DEBUGT("removing direct mapping {}~0x{:x} refcount={} -- offset={}",
	 t,
	 mapping.direct_cursor->get_paddr(),
	 mapping.direct_cursor->get_length(),
	 mapping.direct_cursor->get_refcount(),
	 mapping.direct_cursor->get_laddr());

  ceph_assert(mapping.direct_cursor->get_refcount() >= 1);

  LBACursorRef direct_cursor = co_await lba_manager->update_mapping_refcount(
    t, mapping.direct_cursor, -1);

  if (indirect_cursor) {
    co_await indirect_cursor->refresh();
  }

  auto ret = co_await resolve_cursor_to_mapping(
    t,
    indirect_cursor ? std::move(indirect_cursor) : std::move(direct_cursor)
  );
  DEBUGT("returning {}", t, ret);
  ceph_assert(ret.is_viewable());
  co_return ret;
}

using resolve_cursor_to_mapping_iertr = base_iertr;
resolve_cursor_to_mapping_iertr::future<LBAMapping>
TransactionManager::resolve_cursor_to_mapping(
  Transaction &t,
  LBACursorRef cursor)
{
  LOG_PREFIX(TransactionManager::resolve_cursor_to_mapping);
  co_await cursor->refresh();
  if (cursor->is_end() || !cursor->is_indirect()) {
    auto ret = co_await LBAMapping::create_direct(cursor).refresh();
    DEBUGT("{} -> {}", t, *cursor, ret);
    co_return ret;
  }

  assert(cursor->get_refcount() == EXTENT_DEFAULT_REF_COUNT);
  assert(cursor->get_checksum() == 0);

  auto direct_cursors = co_await lba_manager->get_cursors(
    t,
    cursor->get_intermediate_key(),
    cursor->get_length()
  );

  ceph_assert(direct_cursors.size() == 1);
  auto& direct_cursor = direct_cursors.front();
  [[maybe_unused]] auto intermediate_key = cursor->get_intermediate_key();
  assert(!direct_cursor->is_indirect());
  assert(direct_cursor->get_laddr() <= intermediate_key);
  assert(direct_cursor->get_laddr() + direct_cursor->get_length()
	 >= intermediate_key + cursor->get_length());
  auto ret = co_await LBAMapping::create_indirect(
    std::move(direct_cursor),
    cursor).refresh();
  DEBUGT("{} -> {}", t, *cursor, ret);
  co_return ret;
}

TransactionManager::refs_ret TransactionManager::remove(
  Transaction &t,
  std::vector<laddr_t> offsets)
{
  LOG_PREFIX(TransactionManager::remove);
  DEBUGT("{} offsets ...", t, offsets.size());
  return seastar::do_with(std::move(offsets), std::vector<unsigned>(),
    [this, &t, FNAME](auto &&offsets, auto &refcnts) {
    return trans_intr::do_for_each(offsets.begin(), offsets.end(),
      [this, &t, &refcnts](auto &laddr) {
      return this->remove(t, laddr
      ).si_then([&refcnts](auto ref) {
        refcnts.push_back(ref);
        return ref_iertr::now();
      });
    }).si_then([&refcnts, &t, FNAME] {
      DEBUGT("removed {} offsets", t, refcnts.size());
      return ref_iertr::make_ready_future<std::vector<unsigned>>(std::move(refcnts));
    });
  });
}

base_iertr::future<LogicalChildNodeRef>
TransactionManager::relocate_logical_extent(
  Transaction &t, LBAMapping mapping, laddr_t new_laddr)
{
  LOG_PREFIX(TransactionManager::relocate_logical_extent);
  SUBDEBUGT(seastore_tm, "relocate {}", t, mapping);
  assert(!mapping.is_indirect());
  assert(!mapping.is_zero_reserved());
  assert(mapping.is_viewable());
  auto v = get_extent_if_linked(t, *(mapping.direct_cursor));
  if (!v.has_child()) {
    auto &child_pos = v.get_child_pos();
    auto laddr = mapping.get_key();
    auto extent = cache->retire_absent_extent_addr_by_type(
      t,
      laddr,
      mapping.get_val(),
      mapping.get_length(),
      mapping.get_extent_type(),
      [laddr, &child_pos](auto &extent) {
        auto lextent = extent.template cast<LogicalChildNode>();
        assert(extent.is_logical());
        assert(!lextent->has_laddr());
        assert(!extent.has_been_invalidated());
        child_pos.link_child(lextent.get());
        lextent->set_laddr(laddr);
      }
    )->cast<LogicalChildNode>();
    if (mapping.has_shadow_val()) {
      std::ignore = cache->retire_absent_extent_addr_by_type(
        t, laddr,
        mapping.get_shadow_val(),
        mapping.get_intermediate_length(),
        mapping.get_extent_type(),
        [extent, laddr](auto &ext) {
          auto lextent = ext.template cast<LogicalChildNode>();
          assert(ext.is_logical());
          assert(!lextent->has_laddr());
          assert(!ext.has_been_invalidated());
          lextent->set_laddr(laddr);
          ext.set_shadow_extent(true);
          extent->set_shadow(lextent);
        });
    }
  } else {
    auto extent = co_await v.get_child_fut_as<LogicalChildNode>();

    if (extent->is_stable_clean()) {
      cache->retire_extent(t, extent);
      if (mapping.has_shadow_val()) {
        if (auto shadow = extent->get_shadow()) {
          cache->retire_extent(t, shadow);
        } else {
          auto laddr = mapping.get_key();
          std::ignore = cache->retire_absent_extent_addr_by_type(
            t, laddr,
            mapping.get_shadow_val(),
            mapping.get_intermediate_length(),
            mapping.get_extent_type(),
            [extent, laddr](auto &ext) {
              auto lextent = ext.template cast<LogicalChildNode>();
              assert(ext.is_logical());
              assert(!lextent->has_laddr());
              assert(!ext.has_been_invalidated());
              lextent->set_laddr(laddr);
              ext.set_shadow_extent(true);
              extent->set_shadow(lextent);
            });
        }
      }
    } else {
      // A stable-dirty extent may hold un-flushed deltas, and the delta of
      // a mutation-pending extent is for the laddr of its prior instance --
      // callers must relocate both via move_region()'s alloc-and-copy path
      // instead. The other pending extents belong to this transaction
      // alone, so it is enough to change their laddr.
      assert(extent->is_initial_pending() ||
             extent->is_exist_clean() ||
             extent->is_exist_mutation_pending());
      t.drop_omap_root(extent->get_laddr());
      extent->set_laddr(new_laddr);
      extent->on_moved_in_place(t);
      if (mapping.has_shadow_val()) {
        assert(extent->get_shadow());
        extent->get_shadow()->set_laddr(new_laddr);
      }
      co_return extent;
    }
  }
  auto remapped_extent = cache->alloc_remapped_extent_by_type(
    t, mapping.get_extent_type(), new_laddr,
    mapping.get_val(), 0, mapping.get_length(), std::nullopt
  )->cast<LogicalChildNode>();
  if (mapping.has_shadow_val()) {
    auto remapped_shadow = cache->alloc_remapped_extent_by_type(
      t, mapping.get_extent_type(), new_laddr,
      mapping.get_shadow_val(), 0, mapping.get_length(), std::nullopt
    )->cast<LogicalChildNode>();
    remapped_shadow->set_shadow_extent(true);
    remapped_extent->set_shadow(remapped_shadow);
  }
  co_return remapped_extent;
}

base_iertr::future<LogicalChildNodeRef>
TransactionManager::relocate_shadow_extent(
  Transaction &t, LBAMapping mapping)
{
  LOG_PREFIX(TransactionManager::relocate_shadow_extent);
  SUBDEBUGT(seastore_tm, "relocate {}", t, mapping);
  assert(mapping.has_shadow_val());
  assert(!mapping.is_zero_reserved());
  assert(mapping.is_viewable());
  assert(!mapping.is_indirect());
  assert(t.get_src() == transaction_type_t::DEMOTE);
  auto v = get_extent_if_linked(t, *mapping.direct_cursor);
  LogicalChildNodeRef extent;
  auto laddr = mapping.get_intermediate_base();
  LogicalChildNodeRef shadow;
  if (!v.has_child()) {
    auto &child_pos = v.get_child_pos();
    extent = cache->retire_absent_extent_addr_by_type(
      t,
      laddr,
      mapping.get_val(),
      mapping.get_length(),
      mapping.get_extent_type(),
      [laddr, &child_pos](auto &extent) {
        auto lextent = extent.template cast<LogicalChildNode>();
        assert(extent.is_logical());
        assert(!lextent->has_laddr());
        assert(!extent.has_been_invalidated());
        child_pos.link_child(lextent.get());
        lextent->set_laddr(laddr);
      }
    )->template cast<LogicalChildNode>();
  } else {
    extent = co_await std::move(v.get_child_fut());
    ceph_assert(extent->is_stable());
    if (extent->is_stable_dirty()) {
      // the extent is dirty, skip it.
      DEBUGT("skipping dirty extent: {}", t, *extent);
      co_return LogicalChildNodeRef();
    }
    shadow = extent->get_shadow();
    cache->retire_extent(t, extent);
  }
  if (shadow) {
    cache->retire_extent(t, shadow);
  } else {
    auto shadow_paddr = mapping.get_shadow_val();
    std::ignore = cache->retire_absent_extent_addr_by_type(
      t, laddr, shadow_paddr, mapping.get_length(), mapping.get_extent_type(),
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
  auto nextent =  cache->alloc_remapped_extent_by_type(
    t, mapping.get_extent_type(), laddr,
    mapping.get_shadow_val(), 0, mapping.get_length(), std::nullopt
  )->cast<LogicalChildNode>();
  nextent->set_prior_instance(extent);
  nextent->set_last_committed_crc(extent->get_last_committed_crc());
  co_return nextent;
}

TransactionManager::submit_transaction_iertr::future<>
TransactionManager::submit_transaction(
  Transaction &t)
{
  LOG_PREFIX(TransactionManager::submit_transaction);
  SUBDEBUGT(seastore_t, "start, entering reserve_projected_usage", t);
  auto reserve_start = std::chrono::steady_clock::now();
  co_await trans_intr::make_interruptible(
    t.get_handle().enter(write_pipeline.reserve_projected_usage)
  );

  auto dispatch_result = epm->dispatch_delayed_extents(t);
  auto projected_usage = dispatch_result.usage;
  SUBTRACET(seastore_t, "waiting for projected_usage: {}", t, projected_usage);
  co_await trans_intr::make_interruptible(
    epm->reserve_projected_usage(
      projected_usage
    )
  );
  t.get_phase_durations().reserve +=
    std::chrono::steady_clock::now() - reserve_start;
  auto release_usage = seastar::defer([this, FNAME, projected_usage, &t] {
    SUBTRACET(seastore_t, "releasing projected_usage: {}", t, projected_usage);
    epm->release_projected_usage(projected_usage);
  });

  co_await do_submit_transaction(t, std::move(dispatch_result));
}

TransactionManager::submit_transaction_direct_ret
TransactionManager::submit_transaction_direct(
  Transaction &tref,
  std::optional<journal_seq_t> trim_alloc_to)
{
  return do_submit_transaction(
    tref,
    epm->dispatch_delayed_extents(tref),
    trim_alloc_to);
}

TransactionManager::update_lba_mappings_ret
TransactionManager::update_lba_mappings(
  Transaction &t,
  std::vector<CachedExtentRef> &pre_allocated_extents)
{
  LOG_PREFIX(TransactionManager::update_lba_mappings);
  SUBTRACET(seastore_t, "update extent lba mappings", t);
  return seastar::do_with(
    std::list<LogicalChildNodeRef>(),
    std::list<CachedExtentRef>(),
    [this, &t, &pre_allocated_extents](auto &lextents, auto &pextents) {
    auto chksum_func = [&lextents, &pextents, this](auto &extent) {
      if (!extent->is_valid() ||
          !extent->is_fully_loaded() ||
          // EXIST_MUTATION_PENDING extents' crc will be calculated when
          // preparing records
          extent->is_exist_mutation_pending()) {
        return;
      }
      if (extent->is_logical()) {
        assert(is_logical_type(extent->get_type()));
        // last_committed_crc should have been set if the extents are purely
        // rewritten and not supposed to be modified, like in TRIM_DIRTY and
        // CLEANER trnasactions, because the crc of the original extent may
        // be reused.
        // also see rewrite_logical_extent()
	if (!extent->get_last_committed_crc() && !extent->is_damaged()) {
	  if (get_checksum_needed(extent->get_paddr())) {
	    extent->set_last_committed_crc(extent->calc_crc32c());
	  } else {
	    extent->set_last_committed_crc(CRC_NULL);
	  }
	}
#ifndef NDEBUG
	if (extent->is_damaged()) {
	  // keeps the checksum that it should have
	} else if (get_checksum_needed(extent->get_paddr())) {
	  assert(extent->get_last_committed_crc() == extent->calc_crc32c());
	} else {
	  assert(extent->get_last_committed_crc() == CRC_NULL);
	}
#endif
        lextents.emplace_back(extent->template cast<LogicalChildNode>());
      } else {
        assert(is_physical_type(extent->get_type()));
        pextents.emplace_back(extent);
      }
    };

    // For delayed-ool fresh logical extents, update lba-leaf crc and paddr.
    // For other fresh logical extents, update lba-leaf crc.
    t.for_each_finalized_fresh_block(chksum_func);
    // For existing-clean logical extents, update lba-leaf crc.
    t.for_each_existing_block(chksum_func);
    // For pre-allocated fresh logical extents, update lba-leaf crc.
    // For inplace-rewrite dirty logical extents, update lba-leaf crc.
    std::for_each(
      pre_allocated_extents.begin(),
      pre_allocated_extents.end(),
      chksum_func);

    return lba_manager->update_mappings(
      t, lextents
    ).si_then([&pextents, this] {
      for (auto &extent : pextents) {
        assert(!extent->is_logical() && extent->is_valid());
        // for non-logical extents, we update its last_committed_crc
        // and in-extent checksum fields
        // For pre-allocated fresh physical extents, update in-extent crc.
	checksum_t crc;
	if (get_checksum_needed(extent->get_paddr())) {
	  crc = extent->calc_crc32c();
	} else {
	  crc = CRC_NULL;
	}
	extent->set_last_committed_crc(crc);
	extent->update_in_extent_chksum_field(crc);
      }
    });
  });
}

seastar::future<TransactionManager::mutated_extents_locker>
TransactionManager::lock_mutated_nodes(
  Transaction &t)
{
  mutated_extents_set_t mutated_extents;
  LOG_PREFIX(TransactionManager::lock_mutated_nodes);
  t.for_each_mutated_extent(
    [&mutated_extents](auto &extent) {
      if (!is_root_type(extent.get_type())) {
        std::ignore = mutated_extents.emplace(&extent);
      }
  });
  if (unlikely(mutated_extents.empty())) {
    co_return mutated_extents_locker();
  }
  std::vector<std::unique_lock<seastar::shared_mutex>> unique_locks;
  std::vector<std::shared_lock<seastar::shared_mutex>> shared_locks;
  if (auto &e = *mutated_extents.begin();
      should_use_no_conflict_publish(t, e->get_type())) {
    for (auto &ext : mutated_extents) {
      assert(should_use_no_conflict_publish(t, ext->get_type()));
      TRACET("locking {}", t, *ext);
      auto lock = co_await seastar::get_unique_lock(ext->commit_lock);
      unique_locks.emplace_back(std::move(lock));
    }
  } else {
    for (auto &ext : mutated_extents) {
      assert(!should_use_no_conflict_publish(t, ext->get_type()));
      TRACET("shared locking {}", t, *ext);
      auto lock = co_await seastar::get_shared_lock(ext->commit_lock);
      shared_locks.emplace_back(std::move(lock));
    }
  }
  co_return mutated_extents_locker(
    std::move(mutated_extents), std::move(unique_locks), std::move(shared_locks));
}

TransactionManager::submit_transaction_direct_ret
TransactionManager::do_submit_transaction(
  Transaction &tref,
  ExtentPlacementManager::dispatch_result_t dispatch_result,
  std::optional<journal_seq_t> trim_alloc_to)
{
  LOG_PREFIX(TransactionManager::do_submit_transaction);
  SUBDEBUGT(seastore_t, "start, entering ool_writes", tref);
  co_await trans_intr::make_interruptible(
    tref.get_handle().enter(write_pipeline.ool_writes_and_lba_updates)
  );

  SUBTRACET(seastore_t, "write delayed ool extents", tref);
  auto ool_start = std::chrono::steady_clock::now();
  co_await epm->write_delayed_ool_extents(
    tref, dispatch_result.alloc_map
  );
  tref.get_phase_durations().ool_write +=
    std::chrono::steady_clock::now() - ool_start;

  auto allocated_extents = tref.get_valid_pre_alloc_list();
  auto lba_start = std::chrono::steady_clock::now();
  co_await update_lba_mappings(tref, allocated_extents);
  tref.get_phase_durations().lba_update +=
    std::chrono::steady_clock::now() - lba_start;

  // TODO: For now, we lock mutated extents after delayed ool writes
  // and lba mappings updating, this is ok because:
  // 1. at present, only lba/backref nodes might be modified by
  //    no_conflict trans;
  // 2. only ool lba/backref extents' persistence needs to be sync'd
  //
  // In the future, when no_conflict transactions may also modify
  // logical extents, we should add something like "lock_logical_mutated_extents"
  // and invoke it before writing ool extents.
  auto locker = co_await trans_intr::make_interruptible(
    lock_mutated_nodes(tref));

  auto num_extents = allocated_extents.size();
  SUBTRACET(seastore_t, "process {} allocated extents", tref, num_extents);
  ool_start = std::chrono::steady_clock::now();
  co_await epm->write_preallocated_ool_extents(tref, allocated_extents);
  tref.get_phase_durations().ool_write +=
    std::chrono::steady_clock::now() - ool_start;

  SUBTRACET(seastore_t, "entering prepare", tref);
  auto prepare_enter_start = std::chrono::steady_clock::now();
  co_await trans_intr::make_interruptible(
    tref.get_handle().enter(write_pipeline.prepare)
  );

  // For conflicting transactions, we can release the lock
  // now. Because other transactions accessing the same
  // extents as the current one would be invalidated later
  // in Cache::prepare_record()
  locker.release_shared_lock();

  tref.get_phase_durations().prepare_enter +=
    std::chrono::steady_clock::now() - prepare_enter_start;

  if (trim_alloc_to && *trim_alloc_to != JOURNAL_SEQ_NULL) {
    SUBTRACET(seastore_t, "trim backref_bufs to {}", tref, *trim_alloc_to);
    cache->trim_backref_bufs(*trim_alloc_to);
  }

  auto prepare_record_start = std::chrono::steady_clock::now();
  auto record = cache->prepare_record(
    tref,
    journal->get_trimmer().get_journal_head(),
    journal->get_trimmer().get_dirty_tail());
  tref.get_phase_durations().prepare_record +=
    std::chrono::steady_clock::now() - prepare_record_start;

  if (tref.get_src() == Transaction::src_t::MUTATE) {
    --(shard_stats.processing_inlock_io_num);
    ++(shard_stats.processing_postlock_io_num);
  }

  SUBTRACET(seastore_t, "submitting record", tref);
  auto journal_start = std::chrono::steady_clock::now();
  co_await journal->submit_record(
    std::move(record),
    tref.get_handle(),
    tref.get_src(),
    [&locker, this, FNAME, &tref](record_locator_t submit_result) {
    SUBDEBUGT(seastore_t, "committed with {}", tref, submit_result);
    auto start_seq = submit_result.write_result.start_seq;
    journal->get_trimmer().set_journal_head(start_seq);
    cache->complete_commit(
      tref,
      submit_result.record_block_base,
      start_seq);
    locker.release_lock();
    journal->get_trimmer().update_journal_tails(
      cache->get_oldest_dirty_from().value_or(start_seq),
      cache->get_oldest_backref_dirty_from().value_or(start_seq));
    if (support_logical_bucket()) {
      for (auto &prefix : tref.get_touched_laddr_prefix()) {
	logical_bucket->move_to_top(prefix.get_object_prefix());
      }
    }
    }).handle_error(
      submit_transaction_iertr::pass_further{},
      crimson::ct_error::assert_all("Hit error submitting to journal")
    );
  tref.get_phase_durations().journal +=
    std::chrono::steady_clock::now() - journal_start;

  co_await trans_intr::make_interruptible(
    tref.get_handle().complete()
  );
}

seastar::future<> TransactionManager::flush(OrderingHandle &handle)
{
  LOG_PREFIX(TransactionManager::flush);
  SUBDEBUG(seastore_t, "H{} start", (void*)&handle);
  return handle.enter(write_pipeline.reserve_projected_usage
  ).then([this, &handle] {
    return handle.enter(write_pipeline.ool_writes_and_lba_updates);
  }).then([this, &handle] {
    return handle.enter(write_pipeline.prepare);
  }).then([this, &handle] {
    return journal->flush(handle);
  }).then([FNAME, &handle] {
    SUBDEBUG(seastore_t, "H{} completed", (void*)&handle);
  });
}

TransactionManager::get_next_dirty_extents_ret
TransactionManager::get_next_dirty_extents(
  Transaction &t,
  journal_seq_t seq,
  size_t max_bytes)
{
  LOG_PREFIX(TransactionManager::get_next_dirty_extents);
  DEBUGT("max_bytes=0x{:x}B, seq={}", t, max_bytes, seq);
  return cache->get_next_dirty_extents(t, seq, max_bytes);
}

TransactionManager::rewrite_extent_iertr::future<
  std::vector<CachedExtentRef>>
TransactionManager::rewrite_logical_extent(
  Transaction& t,
  LogicalChildNodeRef extent,
  paddr_t paddr_hint)
{
  LOG_PREFIX(TransactionManager::rewrite_logical_extent);
  if (extent->has_been_invalidated()) {
    ERRORT("extent has been invalidated -- {}", t, *extent);
    ceph_abort();
  }

  bool is_tracked =
    support_logical_bucket() &&
    // lextent is from hot tier
    !epm->is_cold_device(extent->get_paddr().get_device_id()) &&
    // lextent is cached by non volatile cache
    logical_bucket->is_cached(
      extent->get_laddr().get_object_prefix());

  if (get_extent_category(extent->get_type()) == data_category_t::METADATA) {
    assert(extent->is_fully_loaded());
    cache->retire_extent(t, extent);
    LogicalChildNodeRef nextent;
    while (!nextent) {
      try {
        nextent = cache->alloc_new_non_data_extent_by_type(
          t,
          extent->get_type(),
          extent->get_length(),
          extent->get_user_hint(),
          // get target rewrite generation
          extent->get_rewrite_generation(),
          paddr_hint,
          is_tracked)->cast<LogicalChildNode>();
      } catch (crimson::ct_error::eagain&) {}
      if (!nextent) {
        epm->maybe_wake_background();
        co_await trans_intr::make_interruptible(epm->wait_background());
      }
    }
    assert(nextent->get_write_policy() != write_policy_t::WRITE_THROUGH);
    nextent->rewrite(t, *extent, 0, false);

    DEBUGT("rewriting meta -- {} to {}", t, *extent, *nextent);

#ifndef NDEBUG
    if (get_checksum_needed(extent->get_paddr())) {
      assert(extent->get_last_committed_crc() == extent->calc_crc32c());
    } else {
      assert(extent->get_last_committed_crc() == CRC_NULL);
    }
#endif
    nextent->set_last_committed_crc(extent->get_last_committed_crc());
    /* This update_mapping is, strictly speaking, unnecessary for delayed_alloc
     * extents since we're going to do it again once we either do the ool write
     * or allocate a relative inline addr.  TODO: refactor AsyncCleaner to
     * avoid this complication. */
    auto cursor = co_await lba_manager->get_cursor(
      t, *extent
    ).handle_error_interruptible(
      rewrite_extent_iertr::pass_further{},
      crimson::ct_error::assert_all("unexpected enoent")
    );
    co_await lba_manager->update_mapping(
      t,
      std::move(cursor),
      *extent,
      *nextent
    );
    co_return std::vector<CachedExtentRef>{nextent};
  } else {
    assert(get_extent_category(extent->get_type()) == data_category_t::DATA);

    auto length = extent->get_length();
    checksum_t pin_crc = CRC_NULL;
    if (!extent->is_fully_loaded()) {
      auto cursor = co_await lba_manager->get_cursor(
	t, *extent
      ).handle_error_interruptible(
	rewrite_extent_iertr::pass_further{},
	crimson::ct_error::assert_all("unexpected enoent")
      );
      pin_crc = cursor->get_checksum();
    }
    // waits for the io of an extent that is being loaded, too
    extent = co_await cache->read_extent_maybe_partial(
      t, std::move(extent), 0, length, pin_crc);
    if (extent->is_unreadable()) {
      co_await rewrite_extent_iertr::future<>(
	crimson::ct_error::input_output_error::make());
    }
    assert(extent->is_fully_loaded());
    cache->retire_extent(t, extent);
    std::vector<CachedExtentRef> extents;
    while (extents.empty()) {
      try {
        extents = cache->alloc_new_data_extents_by_type(
          t,
          extent->get_type(),
          extent->get_length(),
          {
            extent->get_user_hint(),
            // get target rewrite generation
            extent->get_rewrite_generation(),
            is_tracked,
            paddr_hint,
            // WRITH_THROUGH is only effective for client io, so
            // always set the write policy to WRITE_BACK here
            write_policy_t::WRITE_BACK
          });
      } catch (crimson::ct_error::eagain&) {}
      if (extents.empty()) {
        epm->maybe_wake_background();
        co_await trans_intr::make_interruptible(epm->wait_background());
      }
    }
    extent_len_t off = 0;
    auto left = extent->get_length();
    extent_ref_count_t refcount = 0;
    // if rewriting a logical range resolves to multiple extents,
    // the LBA update likely involves insertions/splits (structural
    // btree changes), which the no-conflict publish-to-prior path
    // does not currently cover safely. Fall back to optimistic
    // conflict handling. a batch transaction rewrites many extents,
    // and any structural rewrite taints them all.
    t.force_rewrite_conflict |= (extents.size() > 1);
    for (auto &_nextent : extents) {
      auto nextent = _nextent->template cast<LogicalChildNode>();
      assert(nextent->get_write_policy() != write_policy_t::WRITE_THROUGH);
      bool first_extent = (off == 0);
      ceph_assert(left >= nextent->get_length());
      // the checksum of the extent isn't the one of its pieces, leave them
      // to update_lba_mappings()
      nextent->rewrite(t, *extent, off, extents.size() > 1);
      DEBUGT("rewriting data -- {} to {}", t, *extent, *nextent);

      /* This update_mapping is, strictly speaking, unnecessary for delayed_alloc
       * extents since we're going to do it again once we either do the ool write
       * or allocate a relative inline addr.  TODO: refactor AsyncCleaner to
       * avoid this complication. */
      if (first_extent) {
	assert(off == 0);
	auto cursor = co_await lba_manager->get_cursor(
	  t, *extent
	).handle_error_interruptible(
	  rewrite_extent_iertr::pass_further{},
	  crimson::ct_error::assert_all("unexpected enoent")
	);
	refcount = co_await lba_manager->update_mapping(
	  t,
	  std::move(cursor),
	  *extent,
	  *nextent
	).handle_error_interruptible(
	  rewrite_extent_iertr::pass_further{},
	  crimson::ct_error::assert_all("unexpected enoent")
	);
      } else {
	ceph_assert(refcount != 0);
	auto cursor = co_await lba_manager->alloc_extent(
	  t,
          laddr_hint_t::create_as_fixed(
            (extent->get_laddr() + off).checked_to_laddr()),
	  *nextent,
	  refcount
	);
	ceph_assert(cursor->get_laddr() == extent->get_laddr() + off);
	ceph_assert(cursor->get_paddr() == nextent->get_paddr());
      }
      off += nextent->get_length();
      left -= nextent->get_length();
    }
    co_return std::move(extents);
  }
}

TransactionManager::rewrite_extent_ret TransactionManager::rewrite_extent(
  Transaction &t,
  CachedExtentRef extent,
  rewrite_gen_t target_generation,
  sea_time_point modify_time)
{
  LOG_PREFIX(TransactionManager::rewrite_extent);

  {
    auto updated = cache->update_extent_from_transaction(t, extent);
    if (!updated) {
      DEBUGT("target={} {} already retired, skipping -- {}", t,
             rewrite_gen_printer_t{target_generation},
             sea_time_point_printer_t{modify_time},
             *extent);
      return rewrite_extent_iertr::now();
    }

    extent = updated;
    DEBUGT("target={} {} -- {} ...", t,
           rewrite_gen_printer_t{target_generation},
           sea_time_point_printer_t{modify_time},
           *extent);
  }

  assert(extent->is_valid() && !extent->is_initial_pending());
  if (extent->has_mutation() || extent->is_stable_dirty()) {
    assert(extent->get_version() > 0);
    if (is_root_type(extent->get_type())) {
      // pass
    } else if (extent->get_version() == 1 && extent->has_mutation()) {
      t.get_rewrite_stats().account_n_dirty();
    } else {
      // extent->get_version() > 1 or DIRTY
      t.get_rewrite_stats().account_dirty(extent->get_version());
    }
    if (extent->is_stable_dirty()
        && epm->can_inplace_rewrite(t, extent)) {
      t.add_inplace_rewrite_extent(extent);
      extent->set_inplace_rewrite_generation();
      DEBUGT("rewritten as inplace rewrite -- {}", t, *extent);
      return rewrite_extent_iertr::now();
    }
    extent->set_target_rewrite_generation(INIT_GENERATION);
  } else {
    assert(!is_root_type(extent->get_type()));
    extent->set_target_rewrite_generation(target_generation);
    ceph_assert(modify_time != NULL_TIME);
    extent->set_modify_time(modify_time);
    assert(extent->get_version() == 0);
    t.get_rewrite_stats().account_n_dirty();
  }

  if (is_root_type(extent->get_type())) {
    cache->duplicate_for_write(t, extent);
    DEBUGT("rewritten root {}", t, *extent);
    return rewrite_extent_iertr::now();
  }

  auto fut = rewrite_extent_iertr::now();
  if (extent->is_logical()) {
    assert(is_logical_type(extent->get_type()));
    fut = rewrite_logical_extent(
      t, extent->cast<LogicalChildNode>(), P_ADDR_NULL
    ).discard_result();
  } else if (is_backref_node(extent->get_type())) {
    fut = backref_manager->rewrite_extent(t, extent);
  } else {
    assert(is_lba_node(extent->get_type()));
    fut = lba_manager->rewrite_extent(t, extent);
  }
  return fut.si_then([FNAME, &t] {
    DEBUGT("rewritten", t);
  });
}

TransactionManager::move_region_iertr::future<>
TransactionManager::alloc_and_copy_data_extents(
  Transaction &t,
  laddr_t dst_key,
  extent_len_t length,
  LBAMapping &dst,
  ceph::bufferlist bl,
  LogicalChildNodeRef src_extent)
{
  auto extents = co_await alloc_data_extents<ObjectDataBlock>(
    t, laddr_hint_t::create_as_fixed(dst_key), length, dst
  ).handle_error_interruptible(
    move_region_iertr::pass_further(),
    crimson::ct_error::assert_all("invalid error"));
  auto iter = bl.begin();
  extent_len_t off = 0;
  for (auto &extent : extents) {
    auto &ext = *extent;
    assert(off + ext.get_length() <= length);
    iter.copy(ext.get_length(), ext.get_bptr().c_str());
    off += ext.get_length();
    if (src_extent->is_damaged()) {
      ext.copy_damage(*src_extent);
    }
  }
}

TransactionManager::move_region_ret
TransactionManager::move_region(
  Transaction &t,
  LBAMapping src,
  LBAMapping dst,
  laddr_t dst_prefix,
  bool move_indirect)
{
  LOG_PREFIX(TransactionManager::move_region);
  DEBUGT("src: {}, dst: {}, prefix: {}", t, src, dst, dst_prefix);
  auto src_prefix = src.get_key().get_metadata_prefix();
  assert(dst.get_key().get_metadata_prefix() != dst_prefix);
  auto calc_dst_key = [&src, dst_prefix] {
    auto key = src.get_key();
    auto offset = key.get_byte_distance<loffset_t>(key.get_metadata_prefix());
    return (dst_prefix + offset).checked_to_laddr();
  };

  assert(src.is_viewable());
  assert(dst.is_viewable());
  // move mapping from src to dst
  while (src.get_key().get_metadata_prefix() == src_prefix) {
    if (src.is_indirect()) {
      if (move_indirect) {
        auto ret = co_await lba_manager->move_indirect_mapping(
          t,
          src.get_effective_cursor_ref(),
          calc_dst_key(),
          dst.get_effective_cursor_ref());
        src = co_await resolve_cursor_to_mapping(t, std::move(ret.src));
        dst = co_await resolve_cursor_to_mapping(t, std::move(ret.dest));
      } else {
        auto this_dst_key = calc_dst_key();
        switch (src.get_extent_type()) {
        case extent_types_t::OBJECT_DATA_BLOCK:
          {
            auto maybe_indirect_extent =
              co_await read_pin_maybe_damaged<ObjectDataBlock>(
                t, src, 0, src.get_length());
            if (!can_copy(*maybe_indirect_extent.extent)) {
              co_await move_region_iertr::future<>(
                crimson::ct_error::input_output_error::make());
            }
            ceph::bufferlist bl;
            if (maybe_indirect_extent.extent->is_unreadable()) {
              bl.append_zero(src.get_length());
            } else {
              bl = maybe_indirect_extent.get_bl();
            }
            co_await alloc_and_copy_data_extents(
              t, this_dst_key, src.get_length(), dst, std::move(bl),
              maybe_indirect_extent.extent);
            // alloc_and_copy_data_extents() above inserted a new mapping
            src = co_await src.refresh();
          }
          break;
        default:
          ceph_abort("only object data has indirect mappings");
          break;
        }
        auto cursor = co_await lba_manager->update_mapping_refcount(
          t, src.indirect_cursor, -1
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        // Mirror _remove: decrement the target direct's refcount too,
        // undoing the increment that clone_mapping did when creating this indirect.
        co_await src.direct_cursor->refresh();
        co_await _remove(t, LBAMapping::create_direct(std::move(src.direct_cursor))
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        src = co_await resolve_cursor_to_mapping(t, std::move(cursor));
        // dst can alias src's own entry (just erased above via the
        // update_mapping_refcount() call) whenever src and dst are the
        // only two related mappings in the tree.
        auto fresh_dst = co_await get_pin(t, this_dst_key
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        dst = co_await fresh_dst.next();
      }
    } else if (!src.is_zero_reserved()) {
      // A loaded, stable-dirty extent may hold un-flushed deltas, and an
      // extent mutated earlier in this transaction has a delta that is not
      // even in the journal yet -- copy the current content into a fresh
      // extent rather than relocate paddr.
      auto v = get_extent_if_linked(t, *(src.direct_cursor));
      LogicalChildNodeRef loaded_extent;
      if (v.has_child()) {
        loaded_extent = co_await v.get_child_fut_as<LogicalChildNode>();
      }
      if (loaded_extent &&
          (loaded_extent->is_stable_dirty() ||
           loaded_extent->is_mutation_pending())) {
        using namespace crimson::os::seastore::omap_manager;
        using namespace crimson::os::seastore::log_manager;
        auto this_dst_key = calc_dst_key();
        auto category = get_extent_category(src.get_extent_type());
        if (!loaded_extent->is_fully_loaded()) {
          ceph_assert(category == data_category_t::DATA);
          auto data_ext = co_await cache->read_extent_maybe_partial(
            t, loaded_extent->cast<ObjectDataBlock>(), 0,
            loaded_extent->get_length());
          loaded_extent = data_ext->cast<LogicalChildNode>();
        }
        switch (src.get_extent_type()) {
        case extent_types_t::OBJECT_DATA_BLOCK:
          {
            ceph::bufferlist bl;
            bl.append(loaded_extent->get_bptr());
            co_await alloc_and_copy_data_extents(
              t, this_dst_key, src.get_length(), dst, bl, loaded_extent);
          }
          break;
        case extent_types_t::OMAP_LEAF:
          co_await alloc_and_copy_non_data_extent<OMapLeafNode>(
            t, this_dst_key, src.get_length(),
            *loaded_extent->cast<OMapLeafNode>());
          break;
        case extent_types_t::OMAP_INNER:
          co_await alloc_and_copy_non_data_extent<OMapInnerNode>(
            t, this_dst_key, src.get_length(),
            *loaded_extent->cast<OMapInnerNode>());
          break;
        case extent_types_t::LOG_NODE:
          co_await alloc_and_copy_non_data_extent<LogNode>(
            t, this_dst_key, src.get_length(),
            *loaded_extent->cast<LogNode>());
          break;
        default:
          ceph_abort("unexpected extent type");
          break;
        }
        src = co_await src.refresh();
        src = co_await remove(t, std::move(src)
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        auto fresh_dst = co_await get_pin(t, this_dst_key
        ).handle_error_interruptible(
          move_region_iertr::pass_further(),
          crimson::ct_error::assert_all("invalid error"));
        dst = co_await fresh_dst.next();
      } else {
        auto laddr = calc_dst_key();
        auto extent = co_await relocate_logical_extent(t, src, laddr);
        assert(extent->get_laddr() == laddr);
        auto ret = co_await lba_manager->move_direct_mapping(
          t, src.get_effective_cursor_ref(),
          laddr, dst.get_effective_cursor_ref(), *extent);
        src = co_await resolve_cursor_to_mapping(t, std::move(ret.src));
        dst = co_await resolve_cursor_to_mapping(t, std::move(ret.dest));
      }
    } else { // src is direct mapping
      auto len = src.get_length();
      auto dst_key = calc_dst_key();
      auto type = src.get_extent_type();
      dst = co_await dst.refresh();
      auto insert = co_await reserve_region(
        t, std::move(dst), dst_key, len, type
      ).handle_error_interruptible(
        move_region_iertr::pass_further(),
        crimson::ct_error::assert_all("invalid error"));
      src = co_await src.refresh();
      auto cursor = co_await lba_manager->update_mapping_refcount(
        t, src.get_effective_cursor_ref(), -1
      ).handle_error_interruptible(
        move_region_iertr::pass_further(),
        crimson::ct_error::assert_all("invalid error"));
      src = co_await resolve_cursor_to_mapping(t, std::move(cursor));
      dst = co_await insert.next();
    }
    assert(src.is_viewable());
    assert(dst.is_viewable());
  }
  co_return;
}

TransactionManager::promote_extent_ret
TransactionManager::promote_extent(
  Transaction &t,
  CachedExtentRef extent)
{
  LOG_PREFIX(TransactionManager::promote_extent);
  assert(epm->is_cold_device(extent->get_paddr().get_device_id()));
  DEBUGT("promote extent: {}", t, *extent);
  ceph_assert(extent->is_logical());

  std::vector<LogicalChildNodeRef> promoted_extents;
  auto orig_ext = extent->cast<LogicalChildNode>();
  // fill extent if it's not fully loaded
  if (!extent->is_fully_loaded()) {
    ceph_assert(extent->get_type() == extent_types_t::OBJECT_DATA_BLOCK);
    auto cursor = co_await lba_manager->get_cursor(
      t, *orig_ext
    ).handle_error_interruptible(
      promote_extent_iertr::pass_further(),
      crimson::ct_error::assert_all("invalid error"));
    extent = co_await cache->read_extent_maybe_partial(
      t, extent->cast<ObjectDataBlock>(), 0, extent->get_length(),
      cursor->get_checksum());
  }
  if (extent->is_damaged()) {
    WARNT("not promoting a damaged extent -- {}", t, *extent);
    co_return;
  }

  cache->retire_extent(t, extent);

  if (get_extent_category(extent->get_type()) == data_category_t::DATA) {
    std::vector<CachedExtentRef> promoted_raw_extents;
    while (promoted_raw_extents.empty()) {
      try {
        promoted_raw_extents = cache->alloc_new_data_extents_by_type(
          t,
          orig_ext->get_type(),
          orig_ext->get_length(),
          {
            placement_hint_t::HOT,
            INIT_GENERATION,
            true,
            P_ADDR_NULL,
            write_policy_t::WRITE_BACK
          });
      } catch (crimson::ct_error::eagain&) {}
      if (promoted_raw_extents.empty()) {
        epm->maybe_wake_background();
        co_await trans_intr::make_interruptible(epm->wait_background());
      }
    }
    t.touch_laddr_prefix(orig_ext->get_laddr().get_object_prefix());

    promoted_extents.reserve(promoted_raw_extents.size());

    extent_len_t offset = 0;
    auto orig_laddr = orig_ext->get_laddr();
    auto orig_paddr = orig_ext->get_paddr();
    auto orig_length = orig_ext->get_length();
    t.force_rewrite_conflict |= (promoted_raw_extents.size() > 1);
    for (auto &extent : promoted_raw_extents) {
      auto slice_laddr = (orig_laddr + offset).checked_to_laddr();
      auto slice_length = extent->get_length();
      extent->rewrite(t, *orig_ext, offset, false);
      if (extent->get_paddr().is_absolute()) {
        assert(!cache->is_on_cold_tier(extent->get_paddr()));
      }

      auto lext = extent->cast<LogicalChildNode>();
      lext->set_laddr(slice_laddr);
      //TODO: this memory copy should be saved
      orig_ext->get_bptr().copy_out(
        offset, slice_length, lext->get_bptr().c_str());
      lext->set_last_committed_crc(lext->calc_crc32c());

      promoted_extents.push_back(lext);

      auto remapped_cold_extent = cache->alloc_remapped_extent_by_type(
        t,
        orig_ext->get_type(),
        slice_laddr,
        orig_paddr.add_offset(offset),
        offset,
        slice_length,
        std::nullopt);
      remapped_cold_extent->set_shadow_extent(true);
      auto lremapped = remapped_cold_extent->template cast<LogicalChildNode>();
      lext->set_shadow(lremapped);

      offset += slice_length;
    }
    ceph_assert(offset == orig_length);
  } else {
    CachedExtentRef promoted_extent;
    while (!promoted_extent) {
      try {
        promoted_extent = cache->alloc_new_non_data_extent_by_type(
          t,
          orig_ext->get_type(),
          orig_ext->get_length(),
          placement_hint_t::HOT,
          INIT_GENERATION,
          P_ADDR_NULL,
          true);
      } catch (crimson::ct_error::eagain&) {}
      if (!promoted_extent) {
        epm->maybe_wake_background();
        co_await trans_intr::make_interruptible(epm->wait_background());
      }
    }
    auto lext = promoted_extent->cast<LogicalChildNode>();
    lext->set_laddr(orig_ext->get_laddr());
    lext->rewrite(t, *orig_ext, 0, false);
    if (lext->get_paddr().is_absolute()) {
      assert(!cache->is_on_cold_tier(lext->get_paddr()));
    }
    t.touch_laddr_prefix(orig_ext->get_laddr().get_object_prefix());
    //TODO: this memory copy should be saved
    orig_ext->get_bptr().copy_out(
      0,
      orig_ext->get_length(),
      lext->get_bptr().c_str());
    promoted_extents.push_back(lext);
    auto remapped_cold_extent = cache->alloc_remapped_extent_by_type(
      t,
      orig_ext->get_type(),
      orig_ext->get_laddr(),
      orig_ext->get_paddr(),
      0,
      orig_ext->get_length(),
      std::nullopt);
    remapped_cold_extent->set_shadow_extent(true);
    auto lremapped = remapped_cold_extent->template cast<LogicalChildNode>();
    lext->set_shadow(lremapped);
  }

  auto cursor = co_await lba_manager->get_cursor(
    t, *orig_ext
  ).handle_error_interruptible(
    promote_extent_iertr::pass_further(),
    crimson::ct_error::assert_all("invalid error"));
  auto mapping = co_await resolve_cursor_to_mapping(t, std::move(cursor));
  assert(!mapping.is_indirect());
  co_return co_await lba_manager->promote_extent(
    t, *mapping.direct_cursor, std::move(promoted_extents));
}

TransactionManager::promote_extent_ret
TransactionManager::promote_extents_from_disk(
  Transaction &t,
  paddr_t paddr)
{
  using scan_device_func_t = BackrefManager::scan_device_func_t;
  std::size_t size = 0;
  scan_device_func_t func = [this, &t, &size](
    paddr_t paddr, extent_len_t length, extent_types_t type, laddr_t laddr)
      -> base_iertr::future<seastar::stop_iteration> {
    if (type != extent_types_t::OBJECT_DATA_BLOCK) {
      co_return seastar::stop_iteration::no;
    }
    auto cursor = co_await lba_manager->get_cursor(t, laddr
      ).handle_error_interruptible(
        crimson::ct_error::enoent::handle([](auto e) {
          // Another no_conflict transaction should have removed
          // the mapping between the backref retrieval and the
          // lba search, ignore it.
          return seastar::make_ready_future<LBACursorRef>();
        }),
        crimson::ct_error::pass_further_all{}
      );
    if (!cursor || cursor->is_end() ||
        !cursor->is_direct() ||
        !cursor->get_paddr().is_absolute() ||
        !cache->is_on_cold_tier(cursor->get_paddr())) {
      // the mapping has been modified and the extent is
      // either removed or already on the hot tier, skip it.
      co_return seastar::stop_iteration::no;
    }
    assert(!cursor->has_shadow_paddr());
    auto extent = co_await read_cursor_by_type(t, std::move(cursor), type);
    if (extent->is_stable_dirty()) {
      // dirty extents shouldn't be promoted as is in
      // the real world
      co_return seastar::stop_iteration::no;
    }
    auto &pinboard = *cache->get_extent_pinboard();
    pinboard.remove(*extent);
    extent->set_pin_state(extent_pin_state_t::Promoting);
    co_await promote_extent(t, extent);
    size += length;
    if (size >= crimson::common::get_conf<
        Option::size_t>("seastore_lbc_promote_size")) {
      co_return seastar::stop_iteration::yes;
    } else {
      co_return seastar::stop_iteration::no;
    }
  };
  co_await backref_manager->scan_device(t, paddr, func);
}

TransactionManager::rewrite_extents_ret TransactionManager::rewrite_extents(
  Transaction &t,
  std::vector<CachedExtentRef> &extents,
  rewrite_gen_t target_generation,
  placement_hint_t hint,
  sea_time_point modify_time)
{
  LOG_PREFIX(TransactionManager::rewrite_extents);
  return seastar::do_with(
    P_ADDR_NULL,
    L_ADDR_NULL,
    [this, &t, target_generation, modify_time, &extents, FNAME, hint]
    (auto &paddr_hint, auto &next_laddr) {
    return trans_intr::do_for_each(
      extents,
      [this, &t, target_generation, modify_time, FNAME,
      &paddr_hint, &next_laddr, hint](auto &extent) {
      {
        auto updated = cache->update_extent_from_transaction(t, extent);
        if (!updated) {
          DEBUGT("extent is already retired, skipping -- {}", t, *extent);
          return rewrite_extent_iertr::now();
        }
        extent = updated;
      }
      // the extent may be concurrently being loaded/written by another
      // transaction, wait for that IO to complete before rewriting it
      // to avoid racing with it
      return trans_intr::make_interruptible(
        extent->wait_io()
      ).then_interruptible(
        [this, &t, target_generation, modify_time, FNAME,
        &paddr_hint, &next_laddr, hint, &extent]() mutable
        -> rewrite_extent_iertr::future<> {
      assert(extent->is_valid() && !extent->is_initial_pending());
      if (extent->is_stable_dirty()) {
        if (epm->can_inplace_rewrite(t, extent)) {
          DEBUGT("delta overwriting extent -- {}", t, *extent);
          t.add_inplace_rewrite_extent(extent);
          extent->set_inplace_rewrite_generation();
          return rewrite_extent_iertr::now();
        }
	if (extent->get_version() == 1 && extent->has_mutation()) {
	  t.get_rewrite_stats().account_n_dirty();
	} else {
	  // extent->get_version() > 1 or DIRTY
	  t.get_rewrite_stats().account_dirty(extent->get_version());
	}
        extent->set_target_rewrite_generation(INIT_GENERATION);
      } else {
        extent->set_target_rewrite_generation(target_generation, hint);
        ceph_assert(modify_time != NULL_TIME);
        extent->set_modify_time(modify_time);
      }

      if (is_backref_node(extent->get_type())) {
        DEBUGT("rewriting backref extent -- {}", t, *extent);
        return backref_manager->rewrite_extent(t, extent);
      }

      if (extent->get_type() == extent_types_t::ROOT) {
        DEBUGT("rewriting root extent -- {}", t, *extent);
        cache->duplicate_for_write(t, extent);
        return rewrite_extent_iertr::now();
      }

      if (extent->is_logical()) {
        auto ext = extent->template cast<LogicalChildNode>();
        if (next_laddr != ext->get_laddr()) {
          paddr_hint = P_ADDR_NULL;
        }
        next_laddr = (ext->get_laddr() + ext->get_length()).checked_to_laddr();
        return rewrite_logical_extent(t, ext, paddr_hint
        ).si_then([&paddr_hint](auto nlextents) {
          for (auto &nlextent : nlextents) {
            paddr_hint = nlextent->get_paddr() + nlextent->get_length();
          }
        });
      } else {
        DEBUGT("rewriting physical extent -- {}", t, *extent);
        return lba_manager->rewrite_extent(t, extent);
      }
      });
    });
  });
}
TransactionManager::demote_region_ret
TransactionManager::demote_region(
  Transaction &t,
  laddr_t start,
  std::size_t max_proceed_size,
  demote_kind_t kind)
{
  LOG_PREFIX(TransactionManager::demote_region);
  auto prefix = start.get_object_prefix();
  DEBUGT("start demote {}", t, prefix);
  auto cursor = co_await lba_manager->upper_bound_right(
    t, start
  ).handle_error_interruptible(
    crimson::ct_error::enoent::handle([](auto) {
      // It's possible that there has been no lba mappings left
      // when demoting a region, for example, a temp recovering
      // object may have been renamed, which makes the lba mappings
      // in its own region moved.
      return seastar::make_ready_future<LBACursorRef>();
    }),
    demote_region_iertr::pass_further{},
    crimson::ct_error::assert_all("unexpected enoent"));
  demote_region_res_t ret;
  if (!cursor) {
    ret.complete = true;
    co_return ret;
  }
  auto it = co_await resolve_cursor_to_mapping(t, std::move(cursor));
  std::vector<CachedExtentRef> extents;
  while (ret.get_total_size() < max_proceed_size) {
    if (it.is_end() || it.get_key().get_object_prefix() != prefix) {
      ret.complete = (ret.skipped_size == 0);
      break;
    }
    if (it.is_indirect()) {
      it = co_await it.next();
      continue;
    }
    if (it.has_shadow_val()) {
      if (kind == demote_kind_t::EVICT) {
        DEBUGT("leave shadow to another transaction {}", t, it);
        ret.skipped_size += it.get_length();
        it = co_await it.next();
        continue;
      }
      DEBUGT("demote shadow {}", t, it);
      auto extent = co_await relocate_shadow_extent(t, it);
      if (!extent) {
        DEBUGT("{} can't be demoted", t, it);
        it = co_await it.next();
        continue;
      }
      kind = demote_kind_t::DEMOTE;
      ret.demoted_size += extent->get_length();
      auto cursor = co_await lba_manager->demote_extent(
        t, *it.direct_cursor, *extent);
      auto nit = co_await resolve_cursor_to_mapping(t, std::move(cursor));
      it = co_await nit.next();
    } else if (!it.is_indirect() && !it.is_zero_reserved() &&
      !epm->is_cold_device(it.get_val().get_device_id())) {
      if (kind == demote_kind_t::DEMOTE) {
        DEBUGT("leave hot to another transaction {}", t, it);
        ret.skipped_size += it.get_length();
        it = co_await it.next();
        continue;
      }
      DEBUGT("demote hot {}", t, it);
      kind = demote_kind_t::EVICT;
      auto extent = co_await read_cursor_by_type(
        t, it.direct_cursor, it.get_extent_type());
      ret.evicted_size += extent->get_length();
      extents.push_back(extent);
      it = co_await it.next();
    } else {
      DEBUGT("skip {}", t, it);
      it = co_await it.next();
    }
  }

  co_await rewrite_extents(
    t, extents, epm->get_max_hot_gen() + 1,
    placement_hint_t::COLD,
    seastar::lowres_system_clock::now());

  co_return ret;
}

TransactionManager::get_extents_if_live_ret
TransactionManager::get_extents_if_live(
  Transaction &t,
  extent_types_t type,
  paddr_t paddr,
  laddr_t laddr,
  extent_len_t len)
{
  LOG_PREFIX(TransactionManager::get_extents_if_live);
  DEBUGT("{} {}~0x{:x} {} ...", t, type, laddr, len, paddr);

  // This only works with segments to check if alive,
  // as parallel transactions may split the extent at the same time.
  ceph_assert(paddr.is_absolute_segmented());

  auto extent = co_await cache->get_extent_if_cached(t, paddr, len, type);
  std::list<CachedExtentRef> res;
  if (extent) {
    DEBUGT("{} {}~0x{:x} {} is cached and alive -- {}",
	   t, type, laddr, len, paddr, *extent);
    assert(extent->get_length() == len);
    res.emplace_back(std::move(extent));
  } else if (is_logical_type(type)) {
    auto pin_list = co_await lba_manager->get_cursors(
      t,
      laddr,
      len
    );
    // The caller got the backref before the lba leaf was read. In between, a
    // transaction may have moved the extent, or a part of it, to another
    // laddr. The new backrefs are visible as soon as the new lba mappings are.
    // If there is one more move later, this transaction conflicts.
    std::set<laddr_t> searched{laddr};
    while (true) {
      laddr_t moved_laddr = L_ADDR_NULL;
      extent_len_t moved_len = 0;
      const auto entries = backref_manager->get_cached_backref_entries_in_range(
	paddr, paddr.add_offset(len));
      for (auto it = entries.begin(); it != entries.end(); ++it) {
	auto next = std::next(it);
	if (next != entries.end() && next->paddr == it->paddr) {
	  // only the last entry of a paddr is up to date
	  continue;
	}
	if (it->laddr != L_ADDR_NULL &&
	    !searched.contains(it->laddr) &&
	    std::ranges::none_of(pin_list, [&it](auto &pin) {
	      return pin->is_direct() && pin->get_paddr() == it->paddr;
	    })) {
	  DEBUGT("{}~0x{:x} was moved to {}", t, it->paddr, it->len, it->laddr);
	  moved_laddr = it->laddr;
	  moved_len = it->len;
	  break;
	}
      }
      if (moved_laddr == L_ADDR_NULL) {
	break;
      }
      searched.insert(moved_laddr);
      auto moved_pins = co_await lba_manager->get_cursors(
	t, moved_laddr, moved_len);
      pin_list.splice(pin_list.end(), moved_pins);
    }
    auto paddr_seg_id = paddr.as_seg_paddr().get_segment_id();
    for (auto &pin : pin_list) {
      if (!pin->is_direct()) {
	// A clone took the place of the extent, e.g. to undo a write. Its
	// data is an extent of another laddr, with a backref of its own.
	DEBUGT("got indirect pin, skipping -- {}", t, *pin);
	continue;
      }
      DEBUGT("got pin, try read in parallel ... -- {}", t, *pin);
      auto pin_paddr = pin->get_paddr();
      if (!pin_paddr.is_absolute_segmented()) {
	continue;
      }
      auto &pin_seg_paddr = pin_paddr.as_seg_paddr();
      auto pin_paddr_seg_id = pin_seg_paddr.get_segment_id();
      // auto pin_len = pin->get_length();
      if (pin_paddr_seg_id != paddr_seg_id) {
	continue;
      }

      // pin may be out of the range paddr~len, consider the following scene:
      // 1. Trans.A writes the final record of Segment S, in which it overwrite
      //    another extent E in the same segment S;
      // 2. Before Trans.A "complete_commit", Trans.B tries to rewrite new
      //    records and roll the segments, which closes Segment S;
      // 3. Before Trans.A "complete_commit", a new cleaner Transaction C tries
      //    to clean the segment;
      //
      // In this scenario, C might see a part of extent E's laddr space mapped
      // to another location within the same segment S.
      //
      // FIXME: this assert should be re-enabled once we have space reclaiming
      //        recognize committed segments: https://tracker.ceph.com/issues/66941
      // ceph_assert(pin_seg_paddr >= paddr &&
      //             pin_seg_paddr.add_offset(pin_len) <= paddr.add_offset(len));
      auto ret = co_await read_cursor_by_type(t, std::move(pin), type);
      res.emplace_back(std::move(ret));
    }
    DEBUGT("{} {}~0x{:x} {} is alive as {} extents",
	   t, type, laddr, len, paddr, res.size());
  } else {
    auto ext = co_await lba_manager->get_physical_extent_if_live(
      t,
      type,
      paddr,
      laddr,
      len
    );
    if (ext) {
      DEBUGT("{} {}~0x{:x} {} is absent and alive as physical extent -- {}",
	     t, type, laddr, len, paddr, *ext);
      res.emplace_back(std::move(ext));
    } else {
      DEBUGT("{} {}~0x{:x} {} is not alive as physical extent",
	     t, type, laddr, len, paddr);
    }
  }
  co_return res;
}

TransactionManager::~TransactionManager() {}

TransactionManagerRef make_transaction_manager(
    Device *primary_device,
    const std::vector<Device*> &cache_devices,
    const std::vector<Device*> &data_devices,
    shard_stats_t& shard_stats,
    store_index_t store_index,
    bool is_test)
{
  LOG_PREFIX(make_transaction_manager);
  rewrite_gen_t hot_tier_generations = crimson::common::get_conf<uint64_t>(
    "seastore_cache_device_generations");
  rewrite_gen_t cold_tier_generations = crimson::common::get_conf<uint64_t>(
    "seastore_data_device_generations");
  auto epm = std::make_unique<ExtentPlacementManager>(
    hot_tier_generations, cold_tier_generations, store_index);
  auto cache = std::make_unique<Cache>(*epm, store_index);
  auto lba_manager = lba::create_lba_manager(*cache, store_index);
  auto sms = std::make_unique<SegmentManagerGroup>();
  auto rbs = std::make_unique<RBMDeviceGroup>();
  auto backref_manager = create_backref_manager(*cache);
  SegmentManagerGroupRef cache_sms = nullptr;
  RBMDeviceGroupRef cache_rbs = nullptr;
  std::vector<SegmentProvider*> segment_providers_by_id{DEVICE_ID_MAX, nullptr};
  backend_type_t data_backend_type = backend_type_t::NONE;
  segment_off_t segment_size = 0;
  for (auto &device : data_devices) {
    auto d_backend_type = device->get_backend_type();
    if (data_backend_type == backend_type_t::NONE) {
      data_backend_type = d_backend_type;
    }
    ceph_assert(data_backend_type == d_backend_type);
    INFO("data device backend: {}", d_backend_type);

    if (d_backend_type == backend_type_t::SEGMENTED) {
      auto sm = static_cast<SegmentManager*>(device);
      if (segment_size == 0) {
        segment_size = sm->get_segment_size();
      }
      ceph_assert(segment_size == sm->get_segment_size());
      sms->add_segment_manager(sm);
    } else {
      assert(d_backend_type != backend_type_t::NONE);
      auto rbm = std::make_unique<BlockRBManager>(
        static_cast<RBMDevice*>(device), "", is_test);
      rbs->add_rb_manager(std::move(rbm));
    }
  }

  backend_type_t cache_backend_type = backend_type_t::NONE;
  segment_size = 0;
  for (auto &dev : cache_devices) {
    auto dtype = dev->get_device_type();
    ceph_assert(dtype == device_type_t::SSD ||
                dtype == device_type_t::EPHEMERAL_MAIN);
    auto c_backend_type = dev->get_backend_type();
    if (cache_backend_type == backend_type_t::NONE) {
      cache_backend_type = c_backend_type;
    }
    ceph_assert(cache_backend_type == c_backend_type);
    if (c_backend_type == backend_type_t::SEGMENTED) {
      if (!cache_sms) {
        cache_sms = std::make_unique<SegmentManagerGroup>();
      }
      INFO("add {} to cache segment backend", device_id_printer_t{dev->get_device_id()});
      auto sm = static_cast<SegmentManager*>(dev);
      if (segment_size == 0) {
        segment_size = sm->get_segment_size();
      }
      ceph_assert(segment_size == sm->get_segment_size());
      cache_sms->add_segment_manager(sm);
    } else {
      assert(c_backend_type != backend_type_t::NONE);
      auto rbm = std::make_unique<BlockRBManager>(
      static_cast<RBMDevice*>(dev), "", is_test);
      if (!cache_rbs) {
        cache_rbs = std::make_unique<RBMDeviceGroup>();
      }
      INFO("add {} to cache rbm backend", device_id_printer_t{dev->get_device_id()});
      cache_rbs->add_rb_manager(std::move(rbm));
    }
  }

  auto journal_backend_type =
    (cache_backend_type == backend_type_t::NONE)
      ? data_backend_type : cache_backend_type;
  device_off_t roll_size;
  device_off_t roll_start;
  if (journal_backend_type == backend_type_t::SEGMENTED) {
    if (!cache_devices.empty()) {
      roll_size = static_cast<SegmentManager*>(
        cache_devices.front())->get_segment_size();
    } else {
      roll_size = static_cast<SegmentManager*>(
        data_devices.front())->get_segment_size();
    }
    roll_start = 0;
  } else {
    random_block_device::RBMDevice* rbm_dev = nullptr;
    if (!cache_devices.empty()) {
      rbm_dev = static_cast<random_block_device::RBMDevice*>(
        cache_devices.front());
    } else {
      rbm_dev = static_cast<random_block_device::RBMDevice*>(
        data_devices.front());
    }

    roll_size = rbm_dev->get_journal_size() - rbm_dev->get_block_size();
    // see CircularBoundedJournal::get_records_start()
    roll_start = rbm_dev->get_shard_journal_start() + rbm_dev->get_block_size();
    ceph_assert_always(roll_size <= DEVICE_OFF_MAX);
    ceph_assert_always((std::size_t)roll_size + roll_start <=
                       rbm_dev->get_available_size());
    ceph_assert(roll_size % rbm_dev->get_block_size() == 0);
    ceph_assert(roll_start % rbm_dev->get_block_size() == 0);
  }

  bool cleaner_is_detailed;
  SegmentCleaner::config_t cleaner_config;
  JournalTrimmerImpl::config_t trimmer_config;
  if (is_test) {
    cleaner_is_detailed = true;
    cleaner_config = SegmentCleaner::config_t::get_test();
    trimmer_config = JournalTrimmerImpl::config_t::get_test(
        roll_size, journal_backend_type);
  } else {
    cleaner_is_detailed = false;
    cleaner_config = SegmentCleaner::config_t::get_default();
    trimmer_config = JournalTrimmerImpl::config_t::get_default(
        roll_size, journal_backend_type);
  }

  bool pure_rbm_backend =
    (cache_backend_type == backend_type_t::RANDOM_BLOCK ||
     cache_backend_type == backend_type_t::NONE) &&
    (data_backend_type == backend_type_t::RANDOM_BLOCK);
  auto journal_trimmer = JournalTrimmerImpl::create(
      store_index,
      *backref_manager, trimmer_config,
      journal_backend_type, roll_start, roll_size,
      !pure_rbm_backend
        || crimson::common::get_conf<bool>(
            "seastore_lbc_test_stress")
    );

  AsyncCleanerRef cleaner;
  JournalRef journal;

  AsyncCleanerRef cache_cleaner = nullptr;

  if (data_backend_type == backend_type_t::SEGMENTED) {
    ceph_assert(sms);
    cleaner = SegmentCleaner::create(
      store_index,
      cleaner_config,
      std::move(sms),
      *backref_manager,
      epm->get_ool_segment_seq_allocator(),
      ((cache_backend_type == backend_type_t::NONE)
        ? hot_tier_generations - 1
        : hot_tier_generations + cold_tier_generations - 1),
      cleaner_is_detailed,
      !cache_devices.empty() /*if we have cache devices, data devices are
                               considered cold*/);
    auto segment_cleaner = static_cast<SegmentCleaner*>(cleaner.get());
    for (auto id : segment_cleaner->get_device_ids()) {
      segment_providers_by_id[id] =
        static_cast<SegmentProvider*>(segment_cleaner);
    }
    if (cache_backend_type == backend_type_t::NONE) {
      segment_cleaner->set_journal_trimmer(*journal_trimmer);
      journal = journal::make_segmented(
        store_index,
        *segment_cleaner,
        *journal_trimmer,
        cache_backend_type == backend_type_t::RANDOM_BLOCK);
    }
  } else {
    ceph_assert(rbs);
    cleaner = RBMCleaner::create(
      store_index,
      std::move(rbs),
      *backref_manager,
      *lba_manager,
      cleaner_is_detailed,
      !cache_devices.empty() /*if we have cache devices, data devices are
                               considered cold*/);
    if (cache_backend_type == backend_type_t::NONE) {
      journal = journal::make_circularbounded(
        store_index,
        *journal_trimmer,
        static_cast<random_block_device::RBMDevice*>(primary_device),
        "");
    }
  }

  if (cache_sms) {
    assert(!cache_rbs);
    auto segment_cleaner = SegmentCleaner::create(
      store_index,
      cleaner_config,
      std::move(cache_sms),
      *backref_manager,
      epm->get_ool_segment_seq_allocator(),
      hot_tier_generations - 1,
      cleaner_is_detailed,
      false);
    for (auto id : segment_cleaner->get_device_ids()) {
      segment_providers_by_id[id] =
        static_cast<SegmentProvider*>(segment_cleaner.get());
    }
    segment_cleaner->set_journal_trimmer(*journal_trimmer);
    journal = journal::make_segmented(
      store_index,
      *segment_cleaner,
      *journal_trimmer,
      data_backend_type == backend_type_t::RANDOM_BLOCK);
    cache_cleaner = std::move(segment_cleaner);
  } else if (cache_rbs) {
    cache_cleaner = RBMCleaner::create(
      store_index,
      std::move(cache_rbs),
      *backref_manager,
      *lba_manager,
      cleaner_is_detailed,
      false);
    journal = journal::make_circularbounded(
      store_index,
      *journal_trimmer,
      static_cast<random_block_device::RBMDevice*>(primary_device),
      "");
  }

  cache->set_segment_providers(std::move(segment_providers_by_id));

  if (cache_backend_type != backend_type_t::NONE) {
    epm->init(std::move(journal_trimmer),
              std::move(cache_cleaner),
              std::move(cleaner),
              cache->get_extent_pinboard());
  } else {
    epm->init(std::move(journal_trimmer),
              std::move(cleaner),
              nullptr,
              cache->get_extent_pinboard());
  }
  epm->set_primary_device(primary_device);

  INFO("main backend type: {}, cold tier: {}",
    epm->get_main_backend_type(), (bool)cache_cleaner);
  return std::make_unique<TransactionManager>(
    std::move(journal),
    std::move(cache),
    std::move(lba_manager),
    std::move(epm),
    std::move(backref_manager),
    shard_stats);
}

TransactionManager::clone_iertr::future<LBAMapping>
TransactionManager::copy_extent_range(
  Transaction &t,
  LBAMapping mapping,
  LBAMapping pos,
  laddr_t dst_laddr,
  extent_len_t clone_offset,
  extent_len_t clone_len)
{
  LOG_PREFIX(TransactionManager::copy_extent_range);
  ceph_assert(mapping.get_extent_type() ==
              extent_types_t::OBJECT_DATA_BLOCK);
  ceph_assert(clone_offset + clone_len <= mapping.get_length());
  SUBDEBUGT(seastore_tm,
    "copy {} 0x{:x}~0x{:x} -> {}",
    t, mapping, clone_offset, clone_len, dst_laddr);
  auto read = co_await read_pin_maybe_damaged<ObjectDataBlock>(
    t, mapping, clone_offset, clone_len);
  if (!can_copy(*read.extent)) {
    co_await clone_iertr::future<>(
      crimson::ct_error::input_output_error::make());
  }
  ceph::bufferlist bl;
  if (read.extent->is_unreadable()) {
    bl.append_zero(clone_len);
  } else {
    bl = read.get_range(clone_offset, clone_len);
  }
  ceph_assert(bl.length() == clone_len);
  auto exts = co_await alloc_data_extents<ObjectDataBlock>(
    t,
    laddr_hint_t::create_as_fixed(dst_laddr, get_block_size()),
    clone_len,
    std::move(pos)
  ).handle_error_interruptible(
    clone_iertr::pass_further{},
    crimson::ct_error::enospc::assert_failure(
      "unexpected enospc during cross-object clone_range")
  );
  auto iter = bl.cbegin();
  extent_len_t copied = 0;
  for (auto &extent : exts) {
    ceph_assert(extent->get_laddr() ==
                (dst_laddr + copied).checked_to_laddr());
    iter.copy(extent->get_length(), extent->get_bptr().c_str());
    copied += extent->get_length();
    if (read.extent->is_damaged()) {
      extent->copy_damage(*read.extent);
    }
  }
  ceph_assert(copied == clone_len);
  auto last = co_await get_pin(t, *exts.back()
  ).handle_error_interruptible(
    clone_iertr::pass_further{},
    crimson::ct_error::enoent::assert_failure(
      "cloned extent missing")
  );
  co_return co_await last.next();
}

TransactionManager::clone_ret TransactionManager::clone_range(
  Transaction &t,
  laddr_t src_base,
  laddr_t dst_base,
  extent_len_t offset,
  extent_len_t len,
  LBAMapping pos,
  LBAMapping mapping,
  bool updateref)
{
  LOG_PREFIX(TransactionManager::clone_range);
  co_await pos.co_refresh();
  mapping = co_await mapping.refresh();
  SUBDEBUGT(seastore_tm,
    "src_base={}, dst_base={}, {}~{}, mapping={}, pos={}, updateref={}",
    t, src_base, dst_base, offset, len, mapping, pos, updateref);
  auto left = len;
  bool shared_direct = false;
  auto cloned_to = offset;
  while (left != 0) {
    auto src_offset = src_base.template get_byte_distance<
      extent_len_t>(mapping.get_key());
    ceph_assert(cloned_to >= src_offset);
    extent_len_t clone_offset = cloned_to - src_offset;
    extent_len_t clone_len = mapping.get_length() - clone_offset;
    clone_len = std::min(clone_len, left);
    left -= clone_len;
    auto dst_laddr = (dst_base + cloned_to).checked_to_laddr();
    if (!mapping.is_indirect() && mapping.get_val().is_zero()) {
      auto r = co_await reserve_region(
        t,
        std::move(pos),
        dst_laddr,
        clone_len,
        mapping.get_extent_type()
      ).handle_error_interruptible(
        clone_iertr::pass_further{},
        crimson::ct_error::assert_all("unexpected error")
      );
      assert(dst_laddr == r.get_key());
      cloned_to += clone_len;
      pos = co_await r.next();
      mapping = co_await mapping.next();
      continue;
    }
    // An indirect mapping records only a local_clone_id. Rebuilding its
    // source laddr (pladdr_t::build_laddr) keeps the destination's object
    // id, so it can point at another snapshot or generation of the same
    // object and at nothing else. For two objects without a common object
    // prefix the rebuilt key falls outside the source extent
    // (get_intermediate_offset asserts). Copy the bytes into a direct
    // mapping instead of sharing.
    if (mapping.get_key().get_object_prefix() !=
        dst_laddr.get_object_prefix()) {
      pos = co_await copy_extent_range(
        t, mapping, std::move(pos), dst_laddr, clone_offset, clone_len);
      cloned_to += clone_len;
      mapping = co_await mapping.next();
      continue;
    }
    if (mapping.is_real()) {
      shared_direct = true;
    }
    auto ret = co_await clone_pin(
      t, std::move(pos), std::move(mapping),
      (dst_base + cloned_to).checked_to_laddr(),
      clone_offset, clone_len, updateref);
    cloned_to += clone_len;
    pos = co_await ret.cloned_mapping.next();
    mapping = co_await ret.orig_mapping.next();
  }
  co_return clone_range_ret_t{shared_direct, std::move(pos)};
}

TransactionManager::punch_mappings_ret TransactionManager::remove_mappings_in_range(
  Transaction &t,
  laddr_t start,
  objaddr_t unaligned_len,
  LBAMapping first_mapping,
  remove_mappings_param_t params)
{
  LOG_PREFIX(TransactionManager::remove_mappings_in_range);
  auto mapping = co_await first_mapping.refresh();
  SUBDEBUGT(seastore_tm, "{}~{}, first_mapping: {}",
    t, start, unaligned_len, mapping);
  while (!mapping.is_end()) {
    assert(mapping.get_key() >= start);
    auto mapping_end = (mapping.get_key() + mapping.get_length()
      ).checked_to_laddr();
    if (mapping_end > start + unaligned_len) {
      break;
    }
    if (params.skip_direct_mapping && mapping.is_real()) {
      mapping = co_await mapping.next();
      continue;
    }
    if (params.cascade_remove_on_indirect ||
 mapping.is_zero_reserved()) {
      mapping = co_await remove(t, std::move(mapping)
      ).handle_error_interruptible(
 punch_mappings_iertr::pass_further{},
 crimson::ct_error::assert_all(
   "remove_mappings_in_range hit invalid error"
 )
      );
    } else {
      mapping = co_await _remove_indirect_mapping_only(
 t, std::move(mapping)
      ).handle_error_interruptible(
 punch_mappings_iertr::pass_further{},
 crimson::ct_error::assert_all(
   "remove_mappings_in_range hit invalid error"
 )
      );
    }
  }
  co_return mapping;
}

}
