// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <chrono>
#include <boost/container/small_vector.hpp>
#include <seastar/core/sleep.hh>

#include "crimson/os/seastore/extent_placement_manager.h"

#include "crimson/common/errorator-utils.h"
#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_epm);

namespace crimson::os::seastore {

SegmentedOolWriter::SegmentedOolWriter(
  store_index_t store_index,
  data_category_t category,
  rewrite_gen_t gen,
  SegmentProvider& sp,
  SegmentSeqAllocator &ssa,
  TokenBucket &bucket)
  : store_index(store_index),
    segment_allocator(nullptr, category, gen, sp, ssa),
    record_submitter(crimson::common::get_conf<uint64_t>(
                       "seastore_journal_iodepth_limit"),
                     crimson::common::get_conf<uint64_t>(
                       "seastore_journal_batch_capacity"),
                     crimson::common::get_conf<Option::size_t>(
                       "seastore_journal_batch_flush_size"),
                     crimson::common::get_conf<double>(
                       "seastore_journal_batch_preferred_fullness"),
                     segment_allocator),
    token_bucket(bucket)
{
}

SegmentedOolWriter::alloc_write_ertr::future<>
SegmentedOolWriter::write_record(
  Transaction& t,
  record_t&& record,
  ool_logical_extents_vec_t&& extents,
  bool with_atomic_roll_segment)
{
  LOG_PREFIX(SegmentedOolWriter::write_record);
  assert(extents.size());
  assert(extents.size() == record.extents.size());
  assert(!record.deltas.size());

  // account transactional ool writes before write()
  auto& stats = t.get_ool_write_stats();
  stats.extents.num += extents.size();
  stats.extents.bytes += record.size.dlength;
  stats.md_bytes += record.size.get_raw_mdlength();
  stats.num_records += 1;

  auto ret = record_submitter.submit(
    std::move(record),
    with_atomic_roll_segment);
  DEBUGT("{} start at {} with {} extents ...",
         t, segment_allocator.get_name(),
         ret.record_base_regardless_md,
         extents.size());
  paddr_t extent_addr = ret.record_base_regardless_md.offset;
  for (auto& extent : extents) {
    TRACET("{} extent will be written at {} -- {}",
           t, segment_allocator.get_name(),
           extent_addr, *extent);
    t.update_delayed_ool_extent_addr(extent, extent_addr);
    extent_addr = extent_addr.as_seg_paddr().add_offset(
        extent->get_length());
  }
  return std::move(ret.future
  ).safe_then([this, FNAME, &t,
               record_base=ret.record_base_regardless_md
              ](record_locator_t ret) {
    TRACET("{} finish {}=={}",
           t, segment_allocator.get_name(), ret, record_base);
    // ool won't write metadata, so the paddrs must be equal
    assert(ret.record_block_base == record_base.offset);
  });
}

SegmentedOolWriter::alloc_write_iertr::future<>
SegmentedOolWriter::do_write(
  Transaction& t,
  ool_extents_vec_base_t& extents,
  std::size_t extent_idx)
{
  LOG_PREFIX(SegmentedOolWriter::do_write);
  ceph_assert_always(extent_idx < extents.size());
  if (!record_submitter.is_available()) {
    DEBUGT("{} extents={} wait ...",
           t, segment_allocator.get_name(),
           extents.size() - extent_idx);
    return trans_intr::make_interruptible(
      record_submitter.wait_available()
    ).si_then([this, &t, &extents, extent_idx] {
      return do_write(t, extents, extent_idx);
    });
  }
  record_t record(record_type_t::OOL, t.get_src());
  ool_logical_extents_vec_t pending_extents;
  // pre-size both vectors to avoid regrowth (and extent_t move/destruct
  // overhead) while assembling the record
  record.extents.reserve(extents.size() - extent_idx);
  pending_extents.reserve(extents.size() - extent_idx);
  auto commit_time = seastar::lowres_system_clock::now();

  for (; extent_idx < extents.size(); ++extent_idx) {
    auto& ext = extents[extent_idx];
    assert(ext->is_logical());
    auto extent = ext->template cast<LogicalCachedExtent>();
    record_size_t wouldbe_rsize = record.size;
    wouldbe_rsize.account_extent(extent->get_bptr().length());
    using action_t = journal::RecordSubmitter::action_t;
    action_t action = record_submitter.check_action(wouldbe_rsize);
    if (action == action_t::ROLL) {
      auto num_extents = pending_extents.size();
      DEBUGT("{} extents={} submit {} extents and roll, unavailable ...",
             t, segment_allocator.get_name(),
             extents.size() - extent_idx, num_extents);
      auto fut_write = alloc_write_ertr::now();
      if (num_extents > 0) {
        assert(record_submitter.check_action(record.size) !=
               action_t::ROLL);
        fut_write = write_record(
            t, std::move(record), std::move(pending_extents),
            true/* with_atomic_roll_segment */);
      }
      return trans_intr::make_interruptible(
        record_submitter.roll_segment(
        ).safe_then([fut_write=std::move(fut_write)]() mutable {
          return std::move(fut_write);
        })
      ).si_then([this, &t, &extents, extent_idx] {
        return do_write(t, extents, extent_idx);
      });
    }

    TRACET("{} extents={} add extent to record -- {}",
           t, segment_allocator.get_name(),
           extents.size() - extent_idx, *extent);
    ceph::bufferlist bl;
    extent->prepare_write();
    bl.append(extent->get_bptr());
    assert(bl.length() == extent->get_length());
    auto modify_time = extent->get_modify_time();
    if (modify_time == NULL_TIME) {
      modify_time = commit_time;
    }
    record.push_back(
      extent_t{
        extent->get_type(),
        extent->get_laddr(),
        std::move(bl)},
      modify_time);
    pending_extents.push_back(extent);

    assert(record_submitter.check_action(record.size) == action);
    if (action == action_t::SUBMIT_FULL) {
      DEBUGT("{} extents={} submit {} extents ...",
             t, segment_allocator.get_name(),
             extents.size() - extent_idx, pending_extents.size());
      return trans_intr::make_interruptible(
        write_record(t, std::move(record), std::move(pending_extents))
      ).si_then([this, &t, &extents, next_idx = extent_idx + 1] {
        if (next_idx < extents.size()) {
          return do_write(t, extents, next_idx);
        } else {
          return alloc_write_iertr::now();
        }
      });
    }
    // SUBMIT_NOT_FULL: evaluate the next extent
  }

  auto num_extents = pending_extents.size();
  DEBUGT("{} submit the rest {} extents ...",
         t, segment_allocator.get_name(),
         num_extents);
  assert(num_extents > 0);
  return trans_intr::make_interruptible(
    write_record(t, std::move(record), std::move(pending_extents)));
}

SegmentedOolWriter::alloc_write_iertr::future<>
SegmentedOolWriter::alloc_write_ool_extents(
  Transaction& t,
  ool_extents_vec_base_t& extents)
{
  if (extents.empty()) {
    co_return;
  }
  co_await seastar::with_gate(
    write_guard,
    [this, &t, &extents] -> alloc_write_iertr::future<> {
    uint64_t size = 0;
    for (auto &e : extents) {
      size += e->get_length();
    }
    try {
      co_await trans_intr::make_interruptible(
        token_bucket.get(size));
      co_await do_write(t, extents);
    } catch (...) {
      token_bucket.release(size);
      throw;
    }
  });
}

void ExtentPlacementManager::init(
    JournalTrimmerImplRef &&trimmer,
    AsyncCleanerRef &&cleaner,
    AsyncCleanerRef &&cold_cleaner,
    ExtentPinboard *pinboard)
{
  LOG_PREFIX(ExtentPlacementManager::init);
  writer_refs.clear();
  dynamic_max_rewrite_generation = hot_tier_generations - 1;
  if (cold_cleaner) {
    dynamic_max_rewrite_generation = hot_tier_generations + cold_tier_generations - 1;
  }
  DEBUG("dynamic_max_rewrite_generation: {}, "
        "hot_tier_generations{} , cold_tier_generations {}",
        dynamic_max_rewrite_generation, hot_tier_generations,
        cold_tier_generations);
  ceph_assert(dynamic_max_rewrite_generation > MIN_REWRITE_GENERATION);

  auto cache_bw_limit = crimson::common::get_conf<
    Option::size_t>("seastore_cache_device_bw_throttle");
  auto data_bw_limit = crimson::common::get_conf<
    Option::size_t>("seastore_data_device_bw_throttle");

  if (cold_cleaner) {
    token_buckets.emplace_back(std::make_unique<TokenBucket>(cache_bw_limit));
    token_buckets.back()->start();
    token_buckets.emplace_back(std::make_unique<TokenBucket>(data_bw_limit));
    token_buckets.back()->start();
  } else {
    token_buckets.emplace_back(std::make_unique<TokenBucket>(data_bw_limit));
    token_buckets.back()->start();
  }

  if (trimmer->get_backend_type() == backend_type_t::SEGMENTED) {
    DEBUG("initiating SegmentCleaner");
    auto segment_cleaner = dynamic_cast<SegmentCleaner*>(cleaner.get());
    ceph_assert(segment_cleaner != nullptr);
    auto num_writers = generation_to_writer(dynamic_max_rewrite_generation + 1);
    DEBUG("num_writers {}", num_writers);

    // DATA
    data_writers_by_gen.resize(num_writers, nullptr);
    for (rewrite_gen_t gen = OOL_GENERATION; gen < hot_tier_generations; ++gen) {
      writer_refs.emplace_back(std::make_unique<SegmentedOolWriter>(store_index,
	    data_category_t::DATA, gen, *segment_cleaner,
            *ool_segment_seq_allocator, *token_buckets.back()));
      data_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
    }

    // METADATA
    md_writers_by_gen.resize(num_writers, {});
    for (rewrite_gen_t gen = OOL_GENERATION; gen < hot_tier_generations; ++gen) {
      writer_refs.emplace_back(std::make_unique<SegmentedOolWriter>(store_index,
	    data_category_t::METADATA, gen, *segment_cleaner,
            *ool_segment_seq_allocator, *token_buckets.back()));
      md_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
    }

    for (auto *device : segment_cleaner->get_segment_manager_group()
				       ->get_segment_managers()) {
      add_device(device);
    }
  } else {
    DEBUG("initiating RBMCleaner cleaner");
    assert(trimmer->get_backend_type() == backend_type_t::RANDOM_BLOCK);
    auto rb_cleaner = dynamic_cast<RBMCleaner*>(cleaner.get());
    ceph_assert(rb_cleaner != nullptr);
    auto num_writers = generation_to_writer(dynamic_max_rewrite_generation + 1);
    DEBUG("num_writers {}", num_writers);
    data_writers_by_gen.resize(num_writers, nullptr);
    md_writers_by_gen.resize(num_writers, {});
    writer_refs.emplace_back(std::make_unique<RandomBlockOolWriter>(
	    rb_cleaner, *token_buckets.back()));
    // TODO: implement eviction in RBCleaner and introduce further writers
    data_writers_by_gen[generation_to_writer(OOL_GENERATION)] = writer_refs.back().get();
    md_writers_by_gen[generation_to_writer(OOL_GENERATION)] = writer_refs.back().get();
    for (auto *rb : rb_cleaner->get_rb_group()->get_rb_managers()) {
      add_device(rb->get_device());
    }
    for (rewrite_gen_t gen = OOL_GENERATION; gen < hot_tier_generations; ++gen) {
      data_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
    }
    for (rewrite_gen_t gen = OOL_GENERATION; gen < hot_tier_generations; ++gen) {
      md_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
    }
  }

  if (cold_cleaner) {
    if (cold_cleaner->get_backend_type() == backend_type_t::SEGMENTED) {
      auto cold_segment_cleaner = static_cast<SegmentCleaner*>(cold_cleaner.get());
      for (rewrite_gen_t gen = hot_tier_generations; gen <= dynamic_max_rewrite_generation; ++gen) {
        writer_refs.emplace_back(std::make_unique<SegmentedOolWriter>(store_index,
              data_category_t::DATA, gen, *cold_segment_cleaner,
              *ool_segment_seq_allocator, *token_buckets.back()));
        data_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
      }
      for (rewrite_gen_t gen = hot_tier_generations; gen <= dynamic_max_rewrite_generation; ++gen) {
        writer_refs.emplace_back(std::make_unique<SegmentedOolWriter>(store_index,
              data_category_t::METADATA, gen, *cold_segment_cleaner,
              *ool_segment_seq_allocator, *token_buckets.back()));
        md_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
      }
      for (auto *device : cold_segment_cleaner->get_segment_manager_group()
                                              ->get_segment_managers()) {
        add_device(device);
      }
    } else {
      ceph_assert(cold_cleaner->get_backend_type() == backend_type_t::RANDOM_BLOCK);
      auto rb_cleaner = static_cast<RBMCleaner*>(cold_cleaner.get());
      ceph_assert(rb_cleaner);
      writer_refs.emplace_back(std::make_unique<RandomBlockOolWriter>(rb_cleaner, *token_buckets.back()));
      for (rewrite_gen_t gen = hot_tier_generations; gen <= dynamic_max_rewrite_generation; ++gen) {
        data_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
      }
      for (rewrite_gen_t gen = hot_tier_generations; gen <= dynamic_max_rewrite_generation; ++gen) {
        md_writers_by_gen[generation_to_writer(gen)] = writer_refs.back().get();
      }
      for (auto *rb : rb_cleaner->get_rb_group()->get_rb_managers()) {
        add_device(rb->get_device());
      }
     }
   }

  for (std::size_t i = 0; i < writer_refs.size(); ++i) {
    writer_refs[i]->set_writer_id(static_cast<uint8_t>(i));
  }

  auto cold_cleaner_ = cold_cleaner.get();
  background_process.init(std::move(trimmer),
                          std::move(cleaner),
                          std::move(cold_cleaner),
                          hot_tier_generations,
                          pinboard);
  ceph_assert(get_main_backend_type() != backend_type_t::NONE);
  if (cold_cleaner_) {
    ceph_assert(background_process.has_cold_tier());
  } else {
    ceph_assert(!background_process.has_cold_tier());
  }
}

void ExtentPlacementManager::set_primary_device(Device *device)
{
  ceph_assert(primary_device == nullptr);
  primary_device = device;
  ceph_assert(devices_by_id[device->get_device_id()] == device);
}

device_stats_t
ExtentPlacementManager::get_device_stats(
  const writer_stats_t &journal_stats,
  bool report_detail,
  double seconds) const
{
  LOG_PREFIX(ExtentPlacementManager::get_device_stats);

  /*
   * RecordSubmitter::get_stats() isn't reentrant.
   * And refer to EPM::init() for the writers.
   */

  writer_stats_t main_stats = journal_stats;
  std::vector<writer_stats_t> main_writer_stats;
  using enum data_category_t;
  if (get_main_backend_type() == backend_type_t::SEGMENTED) {
    // 0. oolmdat
    main_writer_stats.emplace_back(
        get_writer(METADATA, OOL_GENERATION)->get_stats());
    main_stats.add(main_writer_stats.back());
    // 1. ooldata
    main_writer_stats.emplace_back(
        get_writer(DATA, OOL_GENERATION)->get_stats());
    main_stats.add(main_writer_stats.back());
    // 2. mainmdat
    main_writer_stats.emplace_back();
    for (rewrite_gen_t gen = MIN_REWRITE_GENERATION; gen < hot_tier_generations; ++gen) {
      const auto &writer = get_writer(METADATA, gen);
      ceph_assert(writer->get_type() == backend_type_t::SEGMENTED);
      main_writer_stats.back().add(writer->get_stats());
    }
    main_stats.add(main_writer_stats.back());
    // 3. maindata
    main_writer_stats.emplace_back();
    for (rewrite_gen_t gen = MIN_REWRITE_GENERATION; gen < hot_tier_generations; ++gen) {
      const auto &writer = get_writer(DATA, gen);
      ceph_assert(writer->get_type() == backend_type_t::SEGMENTED);
      main_writer_stats.back().add(writer->get_stats());
    }
    main_stats.add(main_writer_stats.back());
  } else { // RBM
    ceph_assert(get_main_backend_type() == backend_type_t::RANDOM_BLOCK);
    // In RBM, md_writer and data_wrtier share a single writer, so we only register
    // md_writer's writer here.
    main_writer_stats.emplace_back(
        get_writer(METADATA, OOL_GENERATION)->get_stats());
    main_stats.add(main_writer_stats.back());
  }

  writer_stats_t cold_stats = {};
  std::vector<writer_stats_t> cold_writer_stats;
  bool has_cold_tier = background_process.has_cold_tier();
  if (has_cold_tier) {
    // 0. coldmdat
    cold_writer_stats.emplace_back();
    for (rewrite_gen_t gen = hot_tier_generations;
        gen <= dynamic_max_rewrite_generation;
        ++gen) {
      const auto &writer = get_writer(METADATA, gen);
      ceph_assert(writer->get_type() == backend_type_t::SEGMENTED);
      cold_writer_stats.back().add(writer->get_stats());
    }
    cold_stats.add(cold_writer_stats.back());
    // 1. colddata
    cold_writer_stats.emplace_back();
    for (rewrite_gen_t gen = hot_tier_generations;
        gen <= dynamic_max_rewrite_generation;
        ++gen) {
      const auto &writer = get_writer(DATA, gen);
      ceph_assert(writer->get_type() == backend_type_t::SEGMENTED);
      cold_writer_stats.back().add(writer->get_stats());
    }
    cold_stats.add(cold_writer_stats.back());
  }

  if (report_detail && seconds != 0) {
    std::ostringstream oss;
    auto report_writer_stats = [seconds, &oss](
        const char* name,
        const writer_stats_t& stats) {
      oss << "\n" << name << ": " << writer_stats_printer_t{seconds, stats};
    };
    report_writer_stats("tier-main", main_stats);
    report_writer_stats("  inline", journal_stats);
    if (get_main_backend_type() == backend_type_t::SEGMENTED) {
      report_writer_stats("  oolmdat", main_writer_stats[0]);
      report_writer_stats("  ooldata", main_writer_stats[1]);
      report_writer_stats("  mainmdat", main_writer_stats[2]);
      report_writer_stats("  maindata", main_writer_stats[3]);
    } else { // RBM
      report_writer_stats("  ool", main_writer_stats[0]);
    }
    if (has_cold_tier) {
      report_writer_stats("tier-cold", cold_stats);
      report_writer_stats("  coldmdat", cold_writer_stats[0]);
      report_writer_stats("  colddata", cold_writer_stats[1]);
    }

    auto report_by_src = [seconds, has_cold_tier, &oss,
                          &journal_stats,
                          &main_writer_stats,
                          &cold_writer_stats](transaction_type_t src) {
      auto t_stats = get_by_src(journal_stats.stats_by_src, src);
      for (const auto &writer_stats : main_writer_stats) {
        t_stats += get_by_src(writer_stats.stats_by_src, src);
      }
      for (const auto &writer_stats : cold_writer_stats) {
        t_stats += get_by_src(writer_stats.stats_by_src, src);
      }
      if (src == transaction_type_t::READ) {
        ceph_assert(t_stats.is_empty());
        return;
      }
      oss << "\n" << src << ": "
          << tw_stats_printer_t{seconds, t_stats};

      auto report_tw_stats = [seconds, src, &oss](
          const char* name,
          const writer_stats_t& stats) {
        const auto& tw_stats = get_by_src(stats.stats_by_src, src);
        if (tw_stats.is_empty()) {
          return;
        }
        oss << "\n  " << name << ": "
            << tw_stats_printer_t{seconds, tw_stats};
      };
      report_tw_stats("inline", journal_stats);
      report_tw_stats("oolmdat", main_writer_stats[0]);
      report_tw_stats("ooldata", main_writer_stats[1]);
      report_tw_stats("mainmdat", main_writer_stats[2]);
      report_tw_stats("maindata", main_writer_stats[3]);
      if (has_cold_tier) {
        report_tw_stats("coldmdat", cold_writer_stats[0]);
        report_tw_stats("colddata", cold_writer_stats[1]);
      }
    };
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      report_by_src(src);
    }

    INFO("{}", oss.str());
  }

  main_stats.add(cold_stats);
  return {main_stats.io_depth_stats.num_io,
          main_stats.io_depth_stats.num_io_grouped,
          main_stats.get_total_bytes()};
}

ExtentPlacementManager::open_ertr::future<>
ExtentPlacementManager::open_for_write()
{
  LOG_PREFIX(ExtentPlacementManager::open_for_write);
  DEBUG("started with {} devices", num_devices);
  ceph_assert(primary_device != nullptr);

#ifndef UNIT_TESTS_BUILT
  auto total_writers_num =
    data_writers_by_gen.size() + md_writers_by_gen.size();
  if (auto segments = background_process.get_segments_info();
      segments && // Only valid for SegmentCleaner
      std::cmp_less(segments->get_num_empty(), total_writers_num)) {
    ERROR("Not enough EMPTY segments! "
          "Consider increasing the device size (needed {} got {})",
          total_writers_num, segments->get_num_empty());
    co_await open_ertr::future<>(crimson::ct_error::enospc::make());
  }
#endif

  DEBUG("opening DATA writers", num_devices);
  for (auto& writer : data_writers_by_gen) {
    if (writer) {
      co_await writer->open();
    }
  }
  DEBUG("opening METADATA writers", num_devices);
  for (auto& writer : md_writers_by_gen) {
    if (writer) {
      co_await writer->open();
    }
  }
}

ExtentPlacementManager::dispatch_result_t
ExtentPlacementManager::dispatch_delayed_extents(Transaction &t)
{
  dispatch_result_t res;
  res.alloc_map.resize(writer_refs.size());
  for (std::size_t i = 0; i < writer_refs.size(); ++i) {
    res.alloc_map[i].writer = writer_refs[i].get();
  }

  // init projected usage
  for (auto& extent : t.get_inline_block_list()) {
    if (extent->is_valid()) {
      res.usage.inline_usage += extent->get_length();
      res.usage.cleaner_usage.main_usage += extent->get_length();
    }
  }

  t.for_each_delayed_alloc_extent([this, &t, &res](auto& extent) {
    if (dispatch_delayed_extent(extent)) {
      res.usage.inline_usage += extent->get_length();
      res.usage.cleaner_usage.main_usage += extent->get_length();
      t.mark_delayed_extent_inline(extent);
    } else {
      if (extent->get_rewrite_generation() < hot_tier_generations) {
        res.usage.cleaner_usage.main_usage += extent->get_length();
      } else {
        assert(background_process.has_cold_tier());
        res.usage.cleaner_usage.cold_ool_usage += extent->get_length();
      }
      t.mark_delayed_extent_ool(extent);
      // get_writer() is two array lookups keyed on (category, generation);
      // memoizing it per transaction is not worth carrying stale placement
      // state across reset_preserve_handle().
      auto writer_ptr = get_writer(
        extent->get_user_hint(),
        get_extent_category(extent->get_type()),
        extent->get_rewrite_generation());
      // alloc_map is a small_vector indexed by writer id, and operator[] is
      // unchecked: a stale or out-of-range id writes past the end of an
      // inline buffer and corrupts whatever follows it, which surfaces much
      // later as an unrelated bad pointer. The id is assigned as the writer's
      // index in writer_refs (see set_writer_id() in open_for_write()), so
      // this should always hold -- check it where being wrong is cheap.
      ceph_assert_always(writer_ptr != nullptr);
      ceph_assert_always(writer_ptr->get_writer_id() < res.alloc_map.size());
      res.alloc_map[writer_ptr->get_writer_id()].extents.emplace_back(extent);
    }
  });
  return res;
}

ExtentPlacementManager::alloc_paddr_iertr::future<>
ExtentPlacementManager::write_delayed_ool_extents(
    Transaction& t,
    extents_by_writer_t& alloc_map) {
  return trans_intr::do_for_each(alloc_map, [&t](auto& p) {
    auto writer = p.writer;
    auto& extents = p.extents;
    if (extents.empty()) {
      return ExtentOolWriter::alloc_write_iertr::now();
    }
#ifndef NDEBUG
    std::for_each(
      extents.begin(),
      extents.end(),
      [](auto &extent) {
      assert(extent->is_valid());
    });
#endif
    assert(writer->get_type() == backend_type_t::SEGMENTED);
    return writer->alloc_write_ool_extents(t, extents);
  });
}

ExtentPlacementManager::alloc_paddr_iertr::future<>
ExtentPlacementManager::write_preallocated_ool_extents(
    Transaction& t,
    std::vector<CachedExtentRef>& extents)
{
  LOG_PREFIX(ExtentPlacementManager::write_preallocated_ool_extents);
  DEBUGT("start with {} allocated extents",
         t, extents.size());
  if (extents.empty()) {
    co_return;
  }
  assert(writer_refs.size());

  extents_by_writer_t alloc_map;
  alloc_map.resize(writer_refs.size());
  for (std::size_t i = 0; i < writer_refs.size(); ++i) {
    alloc_map[i].writer = writer_refs[i].get();
  }
  for (auto& extent : extents) {
    auto writer_ptr = get_writer(
        extent->get_user_hint(),
        get_extent_category(extent->get_type()),
        extent->get_rewrite_generation());
    // see dispatch_delayed_extents(): unchecked small_vector indexing
    ceph_assert_always(writer_ptr != nullptr);
    ceph_assert_always(writer_ptr->get_writer_id() < alloc_map.size());
    alloc_map[writer_ptr->get_writer_id()].extents.emplace_back(extent);
  }
  for (auto& p : alloc_map) {
    if (!p.extents.empty()) {
      ceph_assert_always(p.writer->get_type() == backend_type_t::RANDOM_BLOCK);
      co_await p.writer->alloc_write_ool_extents(t, p.extents);
    }
  }
  co_return;
}

ExtentPlacementManager::close_ertr::future<>
ExtentPlacementManager::close()
{
  LOG_PREFIX(ExtentPlacementManager::close);
  INFO("started");
  for (auto &token_bucket : token_buckets) {
    token_bucket->stop();
  }
  return crimson::do_for_each(data_writers_by_gen, [](auto &writer) {
    if (writer) {
      return writer->close();
    }
    return close_ertr::now();
  }).safe_then([this] {
    return crimson::do_for_each(md_writers_by_gen, [](auto &writer) {
      if (writer) {
	return writer->close();
      }
      return close_ertr::now();
    });
  });
}

void ExtentPlacementManager::BackgroundProcess::log_state(const char *caller) const
{
  LOG_PREFIX(BackgroundProcess::log_state);
  DEBUG("caller {}, {}, {}",
        caller,
        JournalTrimmerImpl::stat_printer_t{*trimmer, true},
        AsyncCleaner::stat_printer_t{*main_cleaner, true});
  if (has_cold_tier()) {
    DEBUG("caller {}, cold_cleaner: {}",
          caller,
          AsyncCleaner::stat_printer_t{*cold_cleaner, true});
  }
}

ExtentPlacementManager::mount_ret ExtentPlacementManager::BackgroundProcess::mount(store_index_t store_index) {
  LOG_PREFIX(BackgroundProcess::mount);
  DEBUG("start");
  ceph_assert(state == state_t::STOP);
  state = state_t::MOUNT;
  trimmer->reset();
  stats = {};
  register_metrics(store_index);
  if (logical_bucket) {
    logical_bucket->mount(store_index);
  }
  DEBUG("mounting main cleaner");
  co_await main_cleaner->mount();
  if (has_cold_tier()) {
    DEBUG("mounting cold cleaner");
    co_await cold_cleaner->mount();
  }
}

void ExtentPlacementManager::BackgroundProcess::start_background()
{
  LOG_PREFIX(BackgroundProcess::start_background);
  INFO("{}, {}",
       JournalTrimmerImpl::stat_printer_t{*trimmer, true},
       AsyncCleaner::stat_printer_t{*main_cleaner, true});
  if (has_cold_tier()) {
    INFO("cold_cleaner: {}",
         AsyncCleaner::stat_printer_t{*cold_cleaner, true});
  }
  ceph_assert(trimmer->check_is_ready());
  ceph_assert(state == state_t::SCAN_SPACE);
  assert(!is_running());
  process_join = seastar::now();
  promote_process_join = seastar::now();
  state = state_t::RUNNING;
  assert(is_running());
  process_join = run();
  if (has_cold_tier()) {
    promote_process_join = run_promote();
  }
}

seastar::future<>
ExtentPlacementManager::BackgroundProcess::stop_background()
{
  LOG_PREFIX(BackgroundProcess::stop_background);
  if (!is_running()) {
    if (state != state_t::HALT) {
      INFO("isn't RUNNING or HALT, STOP");
      state = state_t::STOP;
    } else {
      INFO("isn't RUNNING, already HALT");
    }
    co_return;
  }
  INFO("is RUNNING, going to HALT...");
  std::vector<seastar::future<>> futs;
  futs.emplace_back(std::move(*process_join));
  process_join.reset();
  if (promote_process_join) {
    futs.emplace_back(std::move(*promote_process_join));
    promote_process_join.reset();
  }
  state = state_t::HALT;
  assert(!is_running());
  // Release anyone parked here, or umount hangs behind them. The woken
  // transaction sees !is_ready() and returns without reserving.
  if (blocking_io) {
    blocking_io->set_value();
    blocking_io = std::nullopt;
  }
  while (!background_waiters.empty()) {
    background_waiters.front().set_value();
    background_waiters.pop_front();
  }
  do_wake_background();
  do_wake_promote();
  co_await seastar::when_all(futs.begin(), futs.end());
  INFO("done, {}, {}",
       JournalTrimmerImpl::stat_printer_t{*trimmer, true},
       AsyncCleaner::stat_printer_t{*main_cleaner, true});
  if (has_cold_tier()) {
    INFO("done, cold_cleaner: {}",
         AsyncCleaner::stat_printer_t{*cold_cleaner, true});
  }
  co_return;
}

seastar::future<>
ExtentPlacementManager::BackgroundProcess::run_until_halt()
{
  // unit test only
  LOG_PREFIX(BackgroundProcess::run_until_halt);
  ceph_assert(state == state_t::HALT);
  assert(!is_running());
  if (is_running_until_halt) {
    WARN("already running");
    return seastar::now();
  }
  INFO("started...");
  is_running_until_halt = true;
  return seastar::do_until(
    [this] {
      log_state("run_until_halt");
      assert(is_running_until_halt);
      if (background_should_run()) {
        return false;
      } else {
        is_running_until_halt = false;
        return true;
      }
    },
    [this] {
      return do_background_cycle();
    }
  ).finally([FNAME] {
    INFO("finished");
  });
}

seastar::future<>
ExtentPlacementManager::BackgroundProcess::run_cleaner_until_done()
{
  LOG_PREFIX(BackgroundProcess::run_cleaner_until_done);
  ceph_assert(state == state_t::HALT);
  assert(!is_running());
  INFO("started...");
  return seastar::do_until(
    [this] {
      return !main_cleaner->should_clean_space();
    },
    [this] {
      return main_cleaner->clean_space(
      ).handle_error(
        crimson::ct_error::assert_all(
          "run_cleaner_until_done encountered error in clean_space"
        )
      );
    }
  ).finally([FNAME] {
    INFO("finished");
  });
}

seastar::future<>
ExtentPlacementManager::BackgroundProcess::reserve_projected_usage(
    io_usage_t usage)
{
  if (!is_ready()) {
    co_return;
  }
  // Only one transaction per shard is ever here: SeaStore::Shard::
  // dispatch_batches() awaits each batch to completion before starting the
  // next, and WritePipeline::ReserveProjectedUsage is OrderedExclusive on
  // top of that. Hence a single promise below rather than a queue of them.
  ++stats.io_count;

  auto res = try_reserve_io(usage);
  if (res.is_successful()) {
    co_return;
  }

  LOG_PREFIX(BackgroundProcess::reserve_projected_usage);
  DEBUG("blocked: inline={}, main={}, cold={}, usage={}",
        res.reserve_inline_success,
        res.cleaner_result.reserve_main_success,
        res.cleaner_result.reserve_cold_success,
        usage);
  abort_io_usage(usage, res);
  if (!res.reserve_inline_success) {
    ++stats.io_blocked_count_trim;
  }
  if (!res.cleaner_result.is_successful()) {
    ++stats.io_blocked_count_clean;
  }
  ++stats.io_blocking_num;
  ++stats.io_blocked_count;
  stats.io_blocked_sum += stats.io_blocking_num;

  auto begin_time = seastar::lowres_system_clock::now();
  // IO blocked -> needs cleaner -> cleaner sleeping -> nothing runs -> deadlock.
  // Kick the background so it can free space and call maybe_wake_blocked_io().
  auto arm_blocking_io_and_wake = [this] {
    if (!blocking_io) {
      blocking_io = seastar::shared_promise<>();
    }
    do_wake_background();
  };
  arm_blocking_io_and_wake();

  // The retry runs here, on our own stack, and never on the waker's. That is
  // what keeps abort_io_usage() -> release_projected_usage() ->
  // maybe_wake_blocked_io() from recursing back into the reserve path.
  while (true) {
    co_await blocking_io->get_shared_future();
    if (!is_ready()) {
      // Halted while we waited; mirror the early return above.
      // release_projected_usage() is also a no-op once halted, so the
      // caller's deferred release stays balanced against our not reserving.
      DEBUG("halted while blocked, usage={}", usage);
      ceph_assert_always(stats.io_blocking_num == 1);
      --stats.io_blocking_num;
      co_return;
    }
    auto res = try_reserve_io(usage);
    if (res.is_successful()) {
      DEBUG("unblocked");
      ceph_assert_always(stats.io_blocking_num == 1);
      --stats.io_blocking_num;
      auto end_time = seastar::lowres_system_clock::now();
      auto duration = end_time - begin_time;
      stats.io_blocked_time += std::chrono::duration_cast<
        std::chrono::milliseconds>(duration).count();
      break;
    }
    DEBUG("blocked again: inline={}, main={}, cold={}, usage={}",
          res.reserve_inline_success,
          res.cleaner_result.reserve_main_success,
          res.cleaner_result.reserve_cold_success,
          usage);
    abort_io_usage(usage, res);
    if (!res.reserve_inline_success) {
      ++stats.io_retried_blocked_count_trim;
    }
    if (!res.cleaner_result.is_successful()) {
      ++stats.io_retried_blocked_count_clean;
    }
    arm_blocking_io_and_wake();
  }
}

void
ExtentPlacementManager::BackgroundProcess::maybe_wake_blocked_io()
{
  if (!is_ready()) {
    return;
  }
  LOG_PREFIX(ExtentPlacementManager::maybe_wake_blocked_io);

  // Evaluate a predicate and fulfil the promise; never reserve or abort
  // here. The blocked transaction retries on its own stack, in
  // reserve_projected_usage().
  //
  // A FIFO waiter queue was tried here, with this function performing the
  // reservation on behalf of the head. That closed the cycle
  //   maybe_wake_blocked_io -> try_reserve_io -> (partial success)
  //     -> abort_io_usage -> abort_main_usage
  //     -> AsyncCleaner::release_projected_usage -> maybe_wake_blocked_io
  // which recursed until the stack was exhausted (~17% of runs under GC
  // pressure), and it reserved on behalf of waiters that had already been
  // interrupted, leaking the reservation because the matching release lives
  // on the waiter's own frame. should_block_io() is a pure predicate
  // invoking no callbacks, so this form cannot re-enter.
  if (!should_block_io() && blocking_io) {
    DEBUG("");
    blocking_io->set_value();
    blocking_io = std::nullopt;
    // Remember that we just woke a blocked IO; run() yields once on
    // this edge so the woken continuation has a chance to retry the
    // reservation before the cleaner spins another cycle and consumes
    // the projected_avail headroom we just freed.
    pending_user_io_wake = true;
  }

  while (!background_waiters.empty()) {
    background_waiters.front().set_value();
    background_waiters.pop_front();
  }
}

seastar::future<>
ExtentPlacementManager::BackgroundProcess::run()
{
  assert(is_running());
  while (is_running()) {
    if (background_should_run()
        || force_run_background()) {
      log_state("run(background)");
      co_await do_background_cycle();
      // Edge-triggered: yield only when a blocked IO was actually woken, so the
      // resumed continuation retries try_reserve_io() before the next cycle runs.
      if (pending_user_io_wake) {
        pending_user_io_wake = false;
        co_await seastar::yield();
      }
      // Adaptive threshold hook: each cleaner has its own state and floor.
      if (main_cleaner) {
        main_cleaner->maybe_adjust_thresholds();
      }
      if (cold_cleaner) {
        cold_cleaner->maybe_adjust_thresholds();
      }
      maybe_reschedule_force_process();
    } else {
      log_state("run(block)");
      assert(!blocking_background);
      if (unlikely(test_workload)) {
        set_next_force_process();
      }
      blocking_background = seastar::promise<>();
      co_await blocking_background->get_future();
      // After waking (typically because arm_blocking_io_and_wake() kicked us),
      // give any blocked user IO a chance to proceed. Without this call the
      // loop would go straight back to sleep if background_should_run() is
      // still false, but the space condition (should_block_io) may already be
      // satisfied, leaving blocked IO stuck with no future trigger to re-check.
      maybe_wake_blocked_io();
    }
  }
  log_state("run(exit)");
}

/**
 * Reservation Process
 *
 * Most of transctions need to reserve its space usage before performing the
 * ool writes and committing transactions. If the space reservation is
 * unsuccessful, the current transaction is blocked, and waits for new
 * background transactions to finish.
 *
 * The following are the reservation requirements for each transaction type:
 * 1. MUTATE transaction:
 *      (1) inline usage on the trimmer,
 *      (2) inline usage with OOL usage on the main cleaner,
 *      (3) cold OOL usage to the cold cleaner(if it exists).
 * 2. TRIM_DIRTY/TRIM_ALLOC transaction:
 *      (1) all extents usage on the main cleaner,
 *      (2) usage on the cold cleaner(if it exists)
 * 3. CLEANER_MAIN:
 *      (1) cleaned extents size on the cold cleaner(if it exists).
 * 4. CLEANER_COLD transction does not require space reservation.
 *
 * The reserve implementation should satisfy the following conditions:
 * 1. The reservation should be atomic. If a reservation involves several reservations,
 *    such as the MUTATE transaction that needs to reserve space on both the trimmer
 *    and cleaner at the same time, the successful condition is that all of its
 *    sub-reservations succeed. If one or more operations fail, the entire reservation
 *    fails, and the successful operation should be reverted.
 * 2. The reserve/block relationship should form a DAG to avoid deadlock. For example,
 *    TRIM_ALLOC transaction might be blocked by cleaner due to the failure of reserving
 *    on the cleaner. In such cases, the cleaner must not reserve space on the trimmer
 *    since the trimmer is already blocked by itself.
 *
 * Finally the reserve relationship can be represented as follows:
 *
 *    +-------------------------+----------------+
 *    |                         |                |
 *    |                         v                v
 * MUTATE ---> TRIM_* ---> CLEANER_MAIN ---> CLEANER_COLD
 *              |                                ^
 *              |                                |
 *              +--------------------------------+
 */
bool ExtentPlacementManager::BackgroundProcess::try_reserve_cold(std::size_t usage)
{
  if (usage == 0) {
    return true;
  }
  if (has_cold_tier()) {
    return cold_cleaner->try_reserve_projected_usage(usage);
  } else {
    return true;
  }
}
void ExtentPlacementManager::BackgroundProcess::abort_cold_usage(
  std::size_t usage, bool success)
{
  if (has_cold_tier() && success && usage > 0) {
    cold_cleaner->release_projected_usage(usage);
  }
}

bool ExtentPlacementManager::BackgroundProcess::try_reserve_main(
  std::size_t usage)
{
  if (usage == 0) {
    return true;
  }
  return main_cleaner->try_reserve_projected_usage(usage);
}

reserve_cleaner_result_t
ExtentPlacementManager::BackgroundProcess::try_reserve_cleaner(
  const cleaner_usage_t &usage)
{
  return {
    try_reserve_main(usage.main_usage),
    try_reserve_cold(usage.cold_ool_usage)
  };
}

void ExtentPlacementManager::BackgroundProcess::abort_main_usage(
  std::size_t usage, bool success)
{
  if (success) {
    main_cleaner->release_projected_usage(usage);
  }
}

void ExtentPlacementManager::BackgroundProcess::abort_cleaner_usage(
  const cleaner_usage_t &usage,
  const reserve_cleaner_result_t &result)
{
  abort_main_usage(usage.main_usage, result.reserve_main_success);
  abort_cold_usage(usage.cold_ool_usage, result.reserve_cold_success);
}

reserve_io_result_t
ExtentPlacementManager::BackgroundProcess::try_reserve_io(
  const io_usage_t &usage)
{
  return {
    trimmer->try_reserve_inline_usage(usage.inline_usage),
    try_reserve_cleaner(usage.cleaner_usage)
  };
}

void ExtentPlacementManager::BackgroundProcess::abort_io_usage(
  const io_usage_t &usage,
  const reserve_io_result_t &result)
{
  if (result.reserve_inline_success) {
    trimmer->release_inline_usage(usage.inline_usage);
  }
  abort_cleaner_usage(usage.cleaner_usage, result.cleaner_result);
}

seastar::future<>
ExtentPlacementManager::BackgroundProcess::do_background_cycle()
{
  LOG_PREFIX(BackgroundProcess::do_background_cycle);
  assert(is_ready());
  bool should_trim = trimmer->should_trim();
  bool proceed_trim = false;
  auto trim_size = trimmer->get_trim_size_per_cycle();
  cleaner_usage_t trim_usage{
    trim_size,
    // We take a cautious policy here that the trimmer also reserves
    // the max value on cold cleaner even if no extents will be rewritten
    // to the cold tier. Cleaner also takes the same policy.
    // The reason is that we don't know the exact value of reservation until
    // the construction of trimmer transaction completes after which the reservation
    // might fail then the trimmer is possible to be invalidated by cleaner.
    // Reserving the max size at first could help us avoid these trouble.
    has_cold_tier() ? trim_size : 0
  };

  reserve_cleaner_result_t trim_reserve_res;
  if (should_trim) {
    trim_reserve_res = try_reserve_cleaner(trim_usage);
    if (trim_reserve_res.is_successful()) {
      proceed_trim = true;
    } else {
      abort_cleaner_usage(trim_usage, trim_reserve_res);
    }
  }

  bool force_trim = false;
  bool should_abort_cleaner_usage = true;
  if (unlikely(should_force_trim())) {
    if (!proceed_trim) {
      should_abort_cleaner_usage = false;
    }
    proceed_trim = true;
    force_trim = true;
  }

  if (proceed_trim) {
    DEBUG("started trimming...");
    // Embedding the backref lookups in the reclaim transaction (see
    // do_reclaim_space()) makes it safe to run the TRIM_ALLOC backref merge
    // concurrently with a reclaim, but doing so is not a win: measured over
    // 8 runs at 75% utilization it left throughput unchanged while doubling
    // the transaction invalidation rate (1.85% -> 2.71%) and making write
    // amplification bimodal (sd 0.08 -> 0.41) by reclaiming victims earlier,
    // while they still held more live data. Kept sequential.
    return trimmer->trim(force_trim
    ).finally([this, trim_usage, should_abort_cleaner_usage, FNAME] {
      DEBUG("finished trimming");
      if (should_abort_cleaner_usage) {
        abort_cleaner_usage(trim_usage, {true, true});
      }
    });
  } else {
    assert(!proceed_trim);
    bool should_clean_main_for_trim =
      should_trim && !trim_reserve_res.reserve_main_success;
    bool should_clean_main =
      main_cleaner_should_run() || should_clean_main_for_trim;
    bool proceed_clean_main = false;
    auto main_cold_usage = main_cleaner->get_reclaim_size_per_cycle();
    if (should_clean_main) {
      if (has_cold_tier()) {
        proceed_clean_main = try_reserve_cold(main_cold_usage);
      } else {
        proceed_clean_main = true;
      }
    }

    bool should_clean_cold_for_trim =
      should_trim && !trim_reserve_res.reserve_cold_success;
    bool should_clean_cold_for_main =
      should_clean_main && !proceed_clean_main;
    bool proceed_clean_cold = false;
    if (has_cold_tier() &&
        (cold_cleaner->should_clean_space() ||
         should_clean_cold_for_trim ||
         should_clean_cold_for_main)) {
      proceed_clean_cold = true;
    }

    bool proceed_demote = false;
    if (demote_should_run()) {
      proceed_demote = true;
    }

    bool abort_cold_cleaner_usage = true;
    if (unlikely(should_force_clean())) {
      if (!proceed_clean_main) {
        abort_cold_cleaner_usage = false;
      }
      proceed_clean_main = main_cleaner->can_clean_space();
      if (has_cold_tier()) {
        proceed_clean_cold = cold_cleaner->can_clean_space();
      }
      if (logical_bucket) {
        proceed_demote = logical_bucket->could_demote();
      }
    }

    if (proceed_demote &&
        !try_reserve_cold(logical_bucket_demote_size_per_cycle)) {
      abort_cold_usage(logical_bucket_demote_size_per_cycle, false);
      proceed_demote = false;
    }

    if (!proceed_clean_main && !proceed_clean_cold && !proceed_demote) {
      // abort when the system is full, following the enospc handling
      // in ObjectDataHandler
      ceph_abort_msg("no background process will start, "
                     "this probably means the underlying disks are full");
    }
    return seastar::when_all(
      [this, FNAME, proceed_clean_main, abort_cold_cleaner_usage,
       should_clean_main_for_trim, main_cold_usage] {
        if (!proceed_clean_main) {
          return seastar::now();
        }
        DEBUG("started clean main... "
              "should_clean={}, for_trim={}, for_fast_evict={}",
              main_cleaner->should_clean_space(),
              should_clean_main_for_trim,
              main_cleaner_should_fast_evict());
        return main_cleaner->clean_space(
        ).handle_error(
          crimson::ct_error::assert_all(
            "do_background_cycle encountered invalid error in main clean_space"
          )
        ).finally([this, main_cold_usage, abort_cold_cleaner_usage, FNAME] {
          DEBUG("finished clean main");
          if (abort_cold_cleaner_usage) {
            abort_cold_usage(main_cold_usage, true);
          }
        });
      },
      [this, FNAME, proceed_clean_cold,
       should_clean_cold_for_trim, should_clean_cold_for_main] {
        if (!proceed_clean_cold) {
          return seastar::now();
        }
        DEBUG("started clean cold... "
              "should_clean={}, for_trim={}, for_main={}",
              cold_cleaner->should_clean_space(),
              should_clean_cold_for_trim,
              should_clean_cold_for_main);
        return cold_cleaner->clean_space(
        ).handle_error(
          crimson::ct_error::assert_all(
            "do_background_cycle encountered invalid error in cold clean_space"
          )
        ).finally([FNAME] {
          DEBUG("finished clean cold");
        });
      },
      [this, proceed_demote] {
        if (!proceed_demote) {
          return seastar::now();
        }
        return logical_bucket->demote(
        ).finally([this] {
          abort_cold_usage(logical_bucket_demote_size_per_cycle, true);
        });
      }
    ).discard_result();
  }
}

seastar::future<> ExtentPlacementManager::BackgroundProcess::run_promote()
{
  assert(pinboard);
  assert(is_running());
  return seastar::repeat([this] {
    if (!is_running()) {
      return seastar::make_ready_future<seastar::stop_iteration>(
          seastar::stop_iteration::yes);
    }

    return seastar::futurize_invoke([this] {
      if (pinboard->should_promote()) {
        auto usage = pinboard->get_promotion_size();
        auto reserved = try_reserve_main(usage);
        if (reserved) {
          return pinboard->promote(
          ).finally([this, usage] {
            abort_main_usage(usage, true);
          });
        } else {
          // reserve usage failed, block
          abort_main_usage(usage, false);
        }
      } // shouldn't promote, block

      ceph_assert(!blocking_promote);
      blocking_promote = seastar::promise<>();
      return blocking_promote->get_future();
    }).then([this] {
      if (unlikely(test_workload)) {
        return seastar::sleep(std::chrono::seconds(
          force_process_half_life));
      }
      return seastar::now();
    }).then([] {
      return seastar::stop_iteration::no;
    });
  });
}

void ExtentPlacementManager::BackgroundProcess::register_metrics(store_index_t store_index)
{
  namespace sm = seastar::metrics;
  metrics.add_group("background_process", {
    sm::make_counter("io_count", stats.io_count,
                     sm::description("the sum of IOs"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_count", stats.io_blocked_count,
                     sm::description("IOs that are blocked by gc"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_count_trim", stats.io_blocked_count_trim,
                     sm::description("IOs that are blocked by trimming"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_retried_blocked_count_clean", stats.io_retried_blocked_count_clean,
                     sm::description("Retried IOs that are blocked by cleaning"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_retried_blocked_count_trim", stats.io_retried_blocked_count_trim,
                     sm::description("Retried IOs that are blocked by trimming"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_count_clean", stats.io_blocked_count_clean,
                     sm::description("IOs that are blocked by cleaning"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_sum", stats.io_blocked_sum,
                     sm::description("the sum of blocking IOs"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("io_blocked_time", stats.io_blocked_time,
                     sm::description("the sum of the time(ms) in which IOs are blocked"),
                     {sm::label_instance("shard_store_index", std::to_string(store_index))})
  });
}

RandomBlockOolWriter::alloc_write_iertr::future<>
RandomBlockOolWriter::alloc_write_ool_extents(
  Transaction& t,
  ool_extents_vec_base_t& extents)
{
  if (extents.empty()) {
    co_return;
  }
  co_await seastar::with_gate(
    write_guard,
    [this, &t, &extents] -> alloc_write_iertr::future<> {
    uint64_t size = 0;
    for (auto &extent : extents) {
      size += extent->get_length();
    }
    try {
      co_await trans_intr::make_interruptible(
        token_bucket.get(size));
      // Backpressure on accumulated deferred frees of conflicted OOL writes.
      co_await trans_intr::make_interruptible(
        rb_cleaner->wait_for_conflict_drain());
      seastar::lw_shared_ptr<rbm_pending_ool_t> ptr =
          seastar::make_lw_shared<rbm_pending_ool_t>();
      // Only this write's extents: pre_alloc_list also holds extents of other
      // tiers' writers, which rb_cleaner neither owns nor accounts.
      ptr->pending_extents.assign(extents.begin(), extents.end());
      assert(!t.is_conflicted());
      t.set_pending_ool(ptr);
      // Conflict check, frees and clear_pending_ool() run in the completion
      // continuation itself: atomic w.r.t. task interleaving and on every exit
      // path. t outlives the future (the submit fiber awaits this coroutine).
      co_await do_write(t, extents
      ).finally([this, ptr=ptr, &t] {
        if (ptr->is_conflicted) {
          std::size_t freed = 0;
          for (auto &e : ptr->deferred_frees) {
            rb_cleaner->mark_space_free(e->get_paddr(), e->get_length());
            freed += e->get_length();
          }
          if (freed > 0) {
            rb_cleaner->deaccount_conflict_pending_free(freed);
          }
        }
        t.clear_pending_ool();
      });
    } catch (...) {
      token_bucket.release(size);
      throw;
    }
  });
}

RandomBlockOolWriter::alloc_write_iertr::future<>
RandomBlockOolWriter::do_write(
  Transaction& t,
  ool_extents_vec_base_t& extents)
{
  LOG_PREFIX(RandomBlockOolWriter::do_write);
  assert(!extents.empty());
  DEBUGT("start with {} allocated extents",
         t, extents.size());
  std::vector<write_info_t> writes;
  writes.reserve(extents.size());
  for (auto& ex : extents) {
    auto paddr = ex->get_paddr();
    assert(paddr.is_absolute());
    RandomBlockManager * rbm = rb_cleaner->get_rbm(paddr); 
    assert(rbm);
    TRACE("write extent {}, paddr {} ...",
          fmt::ptr(ex.get()), paddr);
    auto& stats = t.get_ool_write_stats();
    stats.extents.num += 1;
    stats.extents.bytes += ex->get_length();
    ex->prepare_write();

    bufferptr bp;
    if (can_inplace_rewrite(t, ex)) {
      assert(ex->is_logical());
      auto r = ex->template cast<LogicalCachedExtent>()->get_modified_region();
      ceph_assert(r.has_value());
      extent_len_t offset = p2align(r->offset, rbm->get_block_size());
      extent_len_t len =
	p2roundup(r->offset + r->len, rbm->get_block_size()) - offset;
      bp = ceph::bufferptr(ex->get_bptr(), offset, len);
      paddr = ex->get_paddr() + offset;
    } else {
      bp = ex->get_bptr();
      auto& trans_stats = get_by_src(w_stats.stats_by_src, t.get_src());
      trans_stats.data_bytes += ex->get_length();
      w_stats.data_bytes += ex->get_length();
    }

    if (ex->is_initial_pending()) {
      t.mark_allocated_extent_ool(ex);
    } else if (can_inplace_rewrite(t, ex)) {
      assert(ex->is_logical());
      t.mark_inplace_rewrite_extent_ool(
        ex->template cast<LogicalCachedExtent>());
    } else {
      ceph_assert("impossible");
    }

    // TODO : allocate a consecutive address based on a transaction
    if (writes.size() != 0 &&
	writes.back().offset + writes.back().get_mergeable_length() == paddr) {
      // We can write both the currrent extent and the previous one at once
      // if the extents are located in a row
      if (writes.back().mergeable_bps.size() == 0) {
	 writes.back().mergeable_bps.push_back(writes.back().bp);
      }
      writes.back().mergeable_bps.push_back(ex->get_bptr());
    } else {
      // Write a single extent in the existing way
      write_info_t w_info;
      w_info.offset = paddr;
      w_info.rbm = rbm;
      w_info.bp = bp;
      writes.push_back(w_info);
    }
    TRACE("current extent: {}~0x{:x},\
      maybe-merged current extent: {}~0x{:x}",
      paddr, ex->get_length(), writes.back().offset, writes.back().bp.length());
  }

  for (auto &w : writes) {
    if (w.mergeable_bps.size() > 0) {
      extent_len_t len = 0;
      for (auto &b : w.mergeable_bps) {
	len += b.length();
      }
      w.bp = create_extent_ptr_rand(len);
      extent_len_t cursor = 0;
      for (auto &b : w.mergeable_bps) {
	w.bp.copy_in(cursor, b.length(), b.c_str());
	cursor += b.length();
      }
      w.mergeable_bps.clear();
    }
  }

  return trans_intr::make_interruptible(
    seastar::do_with(std::move(writes),
      [&t, this](auto& writes) {
      auto& stats = t.get_ool_write_stats();
      stats.num_records += writes.size();
      auto& trans_stats = get_by_src(w_stats.stats_by_src, t.get_src());
      trans_stats.num_records += writes.size();
      return alloc_write_ertr::parallel_for_each(writes,
        [](auto& info) {
        return info.rbm->write(info.offset, std::move(info.bp)
        ).handle_error(
          alloc_write_ertr::pass_further{},
          crimson::ct_error::assert_all(
            "Invalid error when writing record")
        );
      });
    })
  );
}

}
