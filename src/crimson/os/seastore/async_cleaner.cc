// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cmath>

#include <fmt/chrono.h>
#include <seastar/core/metrics.hh>

#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/logging.h"

#include "common/ceph_time_fmt.h"
#include "crimson/os/seastore/async_cleaner.h"
#include "crimson/os/seastore/backref_manager.h"
#include "crimson/os/seastore/lba_manager.h"
#include "crimson/os/seastore/transaction_manager.h"

SET_SUBSYS(seastore_cleaner);

namespace {

}

namespace crimson::os::seastore {

void segment_info_t::set_open(
    segment_seq_t _seq, segment_type_t _type,
    data_category_t _category, rewrite_gen_t _generation)
{
  ceph_assert(_seq != NULL_SEG_SEQ);
  ceph_assert(_type != segment_type_t::NULL_SEG);
  ceph_assert(_category != data_category_t::NUM);
  state = Segment::segment_state_t::OPEN;
  seq = _seq;
  type = _type;
  category = _category;
  generation = _generation;
  written_to = 0;
}

void segment_info_t::set_empty()
{
  state = Segment::segment_state_t::EMPTY;
  seq = NULL_SEG_SEQ;
  type = segment_type_t::NULL_SEG;
  category = data_category_t::NUM;
  generation = NULL_GENERATION;
  modify_time = NULL_TIME;
  num_extents = 0;
  written_to = 0;
}

void segment_info_t::set_closed()
{
  state = Segment::segment_state_t::CLOSED;
  // the rest of information is unchanged
}

void segment_info_t::init_closed(
    segment_seq_t _seq, segment_type_t _type,
    data_category_t _category, rewrite_gen_t _generation,
    segment_off_t seg_size)
{
  ceph_assert(_seq != NULL_SEG_SEQ);
  ceph_assert(_type != segment_type_t::NULL_SEG);
  ceph_assert(_category != data_category_t::NUM);
  state = Segment::segment_state_t::CLOSED;
  seq = _seq;
  type = _type;
  category = _category;
  generation = _generation;
  written_to = seg_size;
}

std::ostream& operator<<(std::ostream &out, const segment_info_t &info)
{
  out << "seg_info_t("
      << "state=" << info.state
      << ", " << info.id;
  if (info.is_empty()) {
    // pass
  } else { // open or closed
    out << " " << info.type
        << " " << segment_seq_printer_t{info.seq}
        << " " << info.category
        << " " << rewrite_gen_printer_t{info.generation}
        << ", modify_time=" << sea_time_point_printer_t{info.modify_time}
        << ", num_extents=" << info.num_extents
        << ", written_to=" << info.written_to;
  }
  return out << ")";
}

void segments_info_t::reset()
{
  segments.clear();
  empty_segments_by_device.clear();
  device_ids.clear();
  next_device_cursor = 0;
  total_empty_segments_count = 0;

  segment_size = 0;

  journal_segment_id = NULL_SEG_ID;
  num_in_journal_open = 0;
  num_type_journal = 0;
  num_type_ool = 0;

  num_open = 0;
  num_empty = 0;
  num_closed = 0;

  count_open_journal = 0;
  count_open_ool = 0;
  count_release_journal = 0;
  count_release_ool = 0;
  count_close_journal = 0;
  count_close_ool = 0;

  total_bytes = 0;
  avail_bytes_in_open = 0;

  modify_times.clear();
}

void segments_info_t::add_segment_manager(
    SegmentManager &segment_manager)
{
  LOG_PREFIX(segments_info_t::add_segment_manager);
  device_id_t d_id = segment_manager.get_device_id();
  auto ssize = segment_manager.get_segment_size();
  auto nsegments = segment_manager.get_num_segments();
  auto sm_size = segment_manager.get_available_size();
  INFO("adding segment manager {}, size=0x{:x}, segment size=0x{:x}, segments={}",
       device_id_printer_t{d_id}, sm_size, ssize, nsegments);
  ceph_assert(ssize > 0);
  ceph_assert(nsegments > 0);
  ceph_assert(sm_size > 0);

  // also validate if the device is duplicated
  segments.add_device(d_id, nsegments, segment_info_t{});
  device_ids.push_back(d_id);
  if (d_id >= empty_segments_by_device.size()) {
    empty_segments_by_device.resize(d_id + 1);
  }

  // assume all the segment managers share the same settings as follows.
  if (segment_size == 0) {
    ceph_assert(ssize > 0);
    segment_size = ssize;
  } else {
    ceph_assert(segment_size == ssize);
  }

  for (std::size_t i = 0; i < nsegments; ++i) {
    segment_id_t seg_id(d_id, i);
    segments[seg_id].id = seg_id;
    add_empty_segment(seg_id);
  }

  // NOTE: by default the segments are empty
  num_empty += nsegments;

  total_bytes += sm_size;
}

void segments_info_t::init_closed(
    segment_id_t segment, segment_seq_t seq, segment_type_t type,
    data_category_t category, rewrite_gen_t generation)
{
  LOG_PREFIX(segments_info_t::init_closed);
  auto& segment_info = segments[segment];
  DEBUG("initiating {} {} {} {} {}, {}, "
        "num_segments(empty={}, opened={}, closed={})",
        segment, type, segment_seq_printer_t{seq},
        category, rewrite_gen_printer_t{generation},
        segment_info, num_empty, num_open, num_closed);
  ceph_assert(segment_info.is_empty());
  remove_empty_segment(segment);
  ceph_assert(num_empty > 0);
  --num_empty;
  ++num_closed;
  if (type == segment_type_t::JOURNAL) {
    // init_closed won't initialize journal_segment_id
    ceph_assert(get_submitted_journal_head() == JOURNAL_SEQ_NULL);
    ++num_type_journal;
  } else {
    ++num_type_ool;
  }
  // do not increment count_close_*;

  if (segment_info.modify_time != NULL_TIME) {
    modify_times.insert(segment_info.modify_time);
  } else {
    ceph_assert(segment_info.num_extents == 0);
  }

  segment_info.init_closed(
      seq, type, category, generation, get_segment_size());
}

void segments_info_t::mark_open(
    segment_id_t segment, segment_seq_t seq, segment_type_t type,
    data_category_t category, rewrite_gen_t generation)
{
  LOG_PREFIX(segments_info_t::mark_open);
  auto& segment_info = segments[segment];
  INFO("opening {} {} {} {} {}, {}, "
       "num_segments(empty={}, opened={}, closed={})",
       segment, type, segment_seq_printer_t{seq},
       category, rewrite_gen_printer_t{generation},
       segment_info, num_empty, num_open, num_closed);
  ceph_assert(segment_info.is_empty());
  remove_empty_segment(segment);
  ceph_assert(num_empty > 0);
  --num_empty;
  ++num_open;
  if (type == segment_type_t::JOURNAL) {
    if (journal_segment_id != NULL_SEG_ID) {
      auto& last_journal_segment = segments[journal_segment_id];
      ceph_assert(last_journal_segment.is_closed());
      ceph_assert(last_journal_segment.type == segment_type_t::JOURNAL);
      ceph_assert(last_journal_segment.seq + 1 == seq);
    }
    journal_segment_id = segment;

    ++num_in_journal_open;
    ++num_type_journal;
    ++count_open_journal;
  } else {
    ++num_type_ool;
    ++count_open_ool;
  }
  avail_bytes_in_open += get_segment_size();

  segment_info.set_open(seq, type, category, generation);
}

void segments_info_t::mark_empty(
    segment_id_t segment)
{
  LOG_PREFIX(segments_info_t::mark_empty);
  auto& segment_info = segments[segment];
  INFO("releasing {}, {}, num_segments(empty={}, opened={}, closed={})",
       segment, segment_info,
       num_empty, num_open, num_closed);
  ceph_assert(segment_info.is_closed());
  auto type = segment_info.type;
  assert(type != segment_type_t::NULL_SEG);
  ceph_assert(num_closed > 0);
  --num_closed;
  ++num_empty;
  add_empty_segment(segment);
  if (type == segment_type_t::JOURNAL) {
    ceph_assert(num_type_journal > 0);
    --num_type_journal;
    ++count_release_journal;
  } else {
    ceph_assert(num_type_ool > 0);
    --num_type_ool;
    ++count_release_ool;
  }

  if (segment_info.modify_time != NULL_TIME) {
    auto to_erase = modify_times.find(segment_info.modify_time);
    ceph_assert(to_erase != modify_times.end());
    modify_times.erase(to_erase);
  } else {
    ceph_assert(segment_info.num_extents == 0);
  }

  segment_info.set_empty();
}

void segments_info_t::mark_closed(
    segment_id_t segment)
{
  LOG_PREFIX(segments_info_t::mark_closed);
  auto& segment_info = segments[segment];
  INFO("closing {}, {}, num_segments(empty={}, opened={}, closed={})",
       segment, segment_info,
       num_empty, num_open, num_closed);
  ceph_assert(segment_info.is_open());
  ceph_assert(num_open > 0);
  --num_open;
  ++num_closed;
  if (segment_info.type == segment_type_t::JOURNAL) {
    ceph_assert(num_in_journal_open > 0);
    --num_in_journal_open;
    ++count_close_journal;
  } else {
    ++count_close_ool;
  }
  ceph_assert(get_segment_size() >= segment_info.written_to);
  auto seg_avail_bytes = get_segment_size() - segment_info.written_to;
  ceph_assert(avail_bytes_in_open >= (std::size_t)seg_avail_bytes);
  avail_bytes_in_open -= seg_avail_bytes;

  if (segment_info.modify_time != NULL_TIME) {
    modify_times.insert(segment_info.modify_time);
  } else {
    ceph_assert(segment_info.num_extents == 0);
  }

  segment_info.set_closed();
}

void segments_info_t::update_written_to(
    segment_type_t type,
    paddr_t offset)
{
  LOG_PREFIX(segments_info_t::update_written_to);
  auto& saddr = offset.as_seg_paddr();
  auto& segment_info = segments[saddr.get_segment_id()];
  if (!segment_info.is_open()) {
    ERROR("segment is not open, not updating, type={}, offset={}, {}",
          type, offset, segment_info);
    ceph_abort();
  }

  auto new_written_to = saddr.get_segment_off();
  ceph_assert(new_written_to <= get_segment_size());
  if (segment_info.written_to > new_written_to) {
    ERROR("written_to should not decrease! type={}, offset={}, {}",
          type, offset, segment_info);
    ceph_abort();
  }

  DEBUG("type={}, offset={}, {}", type, offset, segment_info);
  ceph_assert(type == segment_info.type);
  auto avail_deduction = new_written_to - segment_info.written_to;
  ceph_assert(avail_bytes_in_open >= (std::size_t)avail_deduction);
  avail_bytes_in_open -= avail_deduction;
  segment_info.written_to = new_written_to;
}

std::ostream &operator<<(std::ostream &os, const segments_info_t &infos)
{
  return os << "segments("
            << "empty=" << infos.get_num_empty()
            << ", open=" << infos.get_num_open()
            << ", closed=" << infos.get_num_closed()
            << ", type_journal=" << infos.get_num_type_journal()
            << ", type_ool=" << infos.get_num_type_ool()
            << ", total=0x" << std::hex << infos.get_total_bytes() << "B"
            << ", available=0x" << infos.get_available_bytes() << "B"
            << ", unavailable=0x" << infos.get_unavailable_bytes() << "B" << std::dec
            << ", available_ratio=" << infos.get_available_ratio()
            << ", submitted_head=" << infos.get_submitted_journal_head()
            << ", time_bound=" << sea_time_point_printer_t{infos.get_time_bound()}
            << ")";
}

void JournalTrimmerImpl::config_t::validate() const
{
  ceph_assert(max_journal_bytes <= DEVICE_OFF_MAX);
  ceph_assert(max_journal_bytes > target_journal_dirty_bytes);
  ceph_assert(target_journal_dirty_bytes >= min_journal_dirty_bytes);
  ceph_assert(target_journal_dirty_bytes > rewrite_dirty_bytes_per_cycle);
  ceph_assert(max_journal_bytes > target_journal_alloc_bytes);
  ceph_assert(rewrite_dirty_bytes_per_trans > 0);
  ceph_assert(rewrite_dirty_bytes_per_cycle >=
    rewrite_dirty_bytes_per_trans);
  ceph_assert(max_backref_bytes_per_cycle > 0);
}

JournalTrimmerImpl::config_t
JournalTrimmerImpl::config_t::get_default(
  std::size_t roll_size, backend_type_t type)
{
  assert(roll_size);
  std::size_t target_dirty_bytes = 0;
  std::size_t target_alloc_bytes = 0;
  std::size_t min_dirty_bytes = 0;
  std::size_t max_journal_bytes = 0;
  if (type == backend_type_t::SEGMENTED) {
    min_dirty_bytes = 12 * roll_size;
    target_alloc_bytes = 2 * roll_size;
    target_dirty_bytes = 14 * roll_size;
    max_journal_bytes = 16 * roll_size;
  } else {
    assert(type == backend_type_t::RANDOM_BLOCK);
    min_dirty_bytes = roll_size / 4;
    target_alloc_bytes = roll_size / 4;
    target_dirty_bytes = roll_size / 3;
    max_journal_bytes = roll_size / 2;
  }
  return config_t{
    target_dirty_bytes,
    target_alloc_bytes,
    min_dirty_bytes,
    max_journal_bytes,
    1<<26,// rewrite_dirty_bytes_per_cycle, 64MB
    1<<17,// rewrite_dirty_bytes_per_trans, 128KB
    1<<24 // max_backref_bytes_per_cycle, 16MB
  };
}

JournalTrimmerImpl::config_t
JournalTrimmerImpl::config_t::get_test(
  std::size_t roll_size, backend_type_t type)
{
  assert(roll_size);
  std::size_t target_dirty_bytes = 0;
  std::size_t target_alloc_bytes = 0;
  std::size_t min_dirty_bytes = 0;
  std::size_t max_journal_bytes = 0;
  if (type == backend_type_t::SEGMENTED) {
    min_dirty_bytes = 2 * roll_size;
    target_alloc_bytes = 2 * roll_size;
    target_dirty_bytes = 3 * roll_size;
    max_journal_bytes = 4 * roll_size;
  } else {
    assert(type == backend_type_t::RANDOM_BLOCK);
    min_dirty_bytes = roll_size / 36;
    target_alloc_bytes = roll_size / 4;
    target_dirty_bytes = roll_size / 24;
    max_journal_bytes = roll_size / 2;
  }
  return config_t{
    target_dirty_bytes,
    target_alloc_bytes,
    min_dirty_bytes,
    max_journal_bytes,
    (target_dirty_bytes > 1<<26)
      ? 1<<25
      : target_dirty_bytes / 2, // rewrite_dirty_bytes_per_cycle
    1<<17,// rewrite_dirty_bytes_per_trans, 128KB
    1<<24 // max_backref_bytes_per_cycle, 16MB
  };
}

JournalTrimmerImpl::JournalTrimmerImpl(
  store_index_t store_index,
  BackrefManager &backref_manager,
  config_t config,
  backend_type_t type,
  device_off_t roll_start,
  device_off_t roll_size,
  bool tail_include_alloc)
  : JournalTrimmer(tail_include_alloc),
    backref_manager(backref_manager),
    config(config),
    backend_type(type),
    roll_start(roll_start),
    roll_size(roll_size),
    reserved_usage(0)
{
  config.validate();
  ceph_assert(roll_start >= 0);
  ceph_assert(roll_size > 0);
  register_metrics(store_index);
}

void JournalTrimmerImpl::set_journal_head(journal_seq_t head)
{
  LOG_PREFIX(JournalTrimmerImpl::set_journal_head);

  ceph_assert(head != JOURNAL_SEQ_NULL);
  ceph_assert(journal_head == JOURNAL_SEQ_NULL ||
              head >= journal_head);
  ceph_assert(journal_alloc_tail == JOURNAL_SEQ_NULL ||
              head >= journal_alloc_tail);
  ceph_assert(journal_dirty_tail == JOURNAL_SEQ_NULL ||
              head >= journal_dirty_tail);

  std::swap(journal_head, head);
  if (journal_head.segment_seq == head.segment_seq) {
    DEBUG("journal_head {} => {}, {}",
          head, journal_head, stat_printer_t{*this, false});
  } else {
    INFO("journal_head {} => {}, {}",
          head, journal_head, stat_printer_t{*this, false});
  }
  background_callback->maybe_wake_background();
}

void JournalTrimmerImpl::set_journal_head_sequence(
  segment_seq_t seq)
{
  if (journal_head != JOURNAL_SEQ_NULL) {
    ceph_assert(seq == journal_head.segment_seq + 1);
  }
  if (journal_head_seq != NULL_SEG_SEQ) {
    ceph_assert(seq == journal_head_seq + 1);
  }
  journal_head_seq = seq;
}

void JournalTrimmerImpl::update_journal_tails(
  journal_seq_t dirty_tail,
  journal_seq_t alloc_tail)
{
  LOG_PREFIX(JournalTrimmerImpl::update_journal_tails);

  if (dirty_tail != JOURNAL_SEQ_NULL) {
    ceph_assert(journal_head == JOURNAL_SEQ_NULL ||
                journal_head >= dirty_tail);
    if (journal_dirty_tail != JOURNAL_SEQ_NULL &&
        journal_dirty_tail > dirty_tail) {
      ERROR("journal_dirty_tail {} => {} is backwards!",
            journal_dirty_tail, dirty_tail);
      ceph_abort();
    }
    std::swap(journal_dirty_tail, dirty_tail);
    if (journal_dirty_tail.segment_seq == dirty_tail.segment_seq) {
      DEBUG("journal_dirty_tail {} => {}, {}",
            dirty_tail, journal_dirty_tail, stat_printer_t{*this, false});
    } else {
      INFO("journal_dirty_tail {} => {}, {}",
            dirty_tail, journal_dirty_tail, stat_printer_t{*this, false});
    }
  }

  if (tail_include_alloc && alloc_tail != JOURNAL_SEQ_NULL) {
    ceph_assert(journal_head == JOURNAL_SEQ_NULL ||
                journal_head >= alloc_tail);
    if (journal_alloc_tail != JOURNAL_SEQ_NULL &&
        journal_alloc_tail > alloc_tail) {
      ERROR("journal_alloc_tail {} => {} is backwards!",
            journal_alloc_tail, alloc_tail);
      ceph_abort();
    }
    std::swap(journal_alloc_tail, alloc_tail);
    if (journal_alloc_tail.segment_seq == alloc_tail.segment_seq) {
      DEBUG("journal_alloc_tail {} => {}, {}",
            alloc_tail, journal_alloc_tail, stat_printer_t{*this, false});
    } else {
      INFO("journal_alloc_tail {} => {}, {}",
            alloc_tail, journal_alloc_tail, stat_printer_t{*this, false});
    }
  }

  background_callback->maybe_wake_background();
  background_callback->maybe_wake_blocked_io();
}

journal_seq_t JournalTrimmerImpl::get_tail_limit() const
{
  assert(background_callback->is_ready());
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(config.max_journal_bytes),
      roll_start,
      roll_size);
  return ret;
}

journal_seq_t JournalTrimmerImpl::get_dirty_tail_min_target() const
{
  assert(background_callback->is_ready());
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(config.min_journal_dirty_bytes),
      roll_start,
      roll_size);
  return ret;
}

journal_seq_t JournalTrimmerImpl::get_dirty_tail_target_per_cycle() const
{
  assert(background_callback->is_ready());
  auto journal_dirty_bytes = get_journal_dirty_bytes();
  assert(journal_dirty_bytes >= get_dirty_bytes_to_trim());
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(
	journal_dirty_bytes - get_dirty_bytes_to_trim()),
      roll_start,
      roll_size);
  return ret;
}

journal_seq_t JournalTrimmerImpl::get_dirty_tail_target() const
{
  assert(background_callback->is_ready());
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(config.target_journal_dirty_bytes),
      roll_start,
      roll_size);
  return ret;
}

journal_seq_t JournalTrimmerImpl::get_alloc_tail_target() const
{
  assert(background_callback->is_ready());
  auto ret = journal_head.add_offset(
      backend_type,
      -static_cast<device_off_t>(config.target_journal_alloc_bytes),
      roll_start,
      roll_size);
  return ret;
}

std::size_t JournalTrimmerImpl::get_dirty_journal_size() const
{
  if (!background_callback->is_ready()) {
    return 0;
  }
  auto ret = journal_head.relative_to(
      backend_type,
      journal_dirty_tail,
      roll_start,
      roll_size);
  ceph_assert(ret >= 0);
  return static_cast<std::size_t>(ret);
}

std::size_t JournalTrimmerImpl::get_alloc_journal_size() const
{
  if (!background_callback->is_ready() ||
      !tail_include_alloc) {
    return 0;
  }
  auto ret = journal_head.relative_to(
      backend_type,
      journal_alloc_tail,
      roll_start,
      roll_size);
  ceph_assert(ret >= 0);
  return static_cast<std::size_t>(ret);
}

seastar::future<> JournalTrimmerImpl::trim(bool force) {
  return seastar::when_all(
    [this, force] {
      if (force || should_trim_alloc()) {
        return trim_alloc(
        ).handle_error(
          crimson::ct_error::assert_all(
            "encountered invalid error in trim_alloc"
          )
        );
      } else {
        return seastar::now();
      }
    },
    [this, force] {
      if (force || should_start_trim_dirty()) {
        return trim_dirty(
        ).handle_error(
          crimson::ct_error::assert_all(
            "encountered invalid error in trim_dirty"
          )
        );
      } else {
        return seastar::now();
      }
    }
  ).discard_result();
}

JournalTrimmerImpl::trim_ertr::future<>
JournalTrimmerImpl::trim_alloc()
{
  LOG_PREFIX(JournalTrimmerImpl::trim_alloc);
  assert(background_callback->is_ready());

  auto& shard_stats = extent_callback->get_shard_stats();
  ++(shard_stats.trim_alloc_num);
  ++(shard_stats.pending_bg_num);

  return repeat_eagain([this, FNAME, &shard_stats] {
    ++(shard_stats.repeat_trim_alloc_num);

    return extent_callback->with_transaction_intr(
      Transaction::src_t::TRIM_ALLOC,
      "trim_alloc",
      CACHE_HINT_NOCACHE,
      [this, FNAME](auto &t)
    {
      auto target = get_alloc_tail_target();
      DEBUGT("start, alloc_tail={}, target={}",
             t, journal_alloc_tail, target);
      return backref_manager.merge_cached_backrefs(
        t,
        target,
        config.max_backref_bytes_per_cycle
      ).si_then([this, FNAME, &t](auto trim_alloc_to)
        -> ExtentCallbackInterface::submit_transaction_direct_iertr::future<>
      {
        DEBUGT("trim_alloc_to={}", t, trim_alloc_to);
        if (trim_alloc_to != JOURNAL_SEQ_NULL) {
          return extent_callback->submit_transaction_direct(
            t, std::make_optional<journal_seq_t>(trim_alloc_to));
        }
        return seastar::now();
      });
    });
  }).finally([this, FNAME, &shard_stats] {
    DEBUG("finish, alloc_tail={}", journal_alloc_tail);

    assert(shard_stats.pending_bg_num);
    --(shard_stats.pending_bg_num);
  });
}

JournalTrimmerImpl::trim_ertr::future<>
JournalTrimmerImpl::trim_dirty()
{
  LOG_PREFIX(JournalTrimmerImpl::trim_dirty);
  assert(background_callback->is_ready());

  auto& shard_stats = extent_callback->get_shard_stats();
  ++(shard_stats.trim_dirty_num);

  auto target = get_dirty_tail_target_per_cycle();
  return ::crimson::repeat([this, FNAME, &shard_stats, target] {
    if (should_stop_trim_dirty(target)) {
      return trim_ertr::make_ready_future<
	seastar::stop_iteration>(seastar::stop_iteration::yes);
    }
    ++(shard_stats.pending_bg_num);
    return repeat_eagain([this, FNAME, &shard_stats, target] {
      ++(shard_stats.repeat_trim_dirty_num);

      return extent_callback->with_transaction_intr(
	Transaction::src_t::TRIM_DIRTY,
	"trim_dirty",
	CACHE_HINT_NOCACHE,
	[this, FNAME, target](auto &t)
      {
	DEBUGT("start, dirty_tail={}, target={}",
	       t, journal_dirty_tail, target);
	return extent_callback->get_next_dirty_extents(
	  t,
	  target,
	  config.rewrite_dirty_bytes_per_trans
	).si_then([this, FNAME, &t](auto dirty_list) {
	  DEBUGT("rewrite {} dirty extents", t, dirty_list.size());
	  return seastar::do_with(
	    std::move(dirty_list),
	    [this, &t](auto &dirty_list)
	  {
	    return trans_intr::do_for_each(
	      dirty_list,
	      [this, &t](auto &e) {
              return extent_callback->maybe_remove_shadow(t, *e
              ).si_then([this, &t, e] {
	        return extent_callback->rewrite_extent(
		  t, e, INIT_GENERATION, NULL_TIME);
              });
	    });
	  });
	}).si_then([this, &t] {
	  return extent_callback->submit_transaction_direct(t);
	});
      });
    }).safe_then([] {
      return seastar::stop_iteration::no;
    }).finally([this, FNAME, &shard_stats] {
      DEBUG("finish, dirty_tail={}", journal_dirty_tail);

      assert(shard_stats.pending_bg_num);
      --(shard_stats.pending_bg_num);
      return seastar::stop_iteration::no;
    });
  });
}

void JournalTrimmerImpl::register_metrics(store_index_t store_index)
{
  namespace sm = seastar::metrics;
  metrics.add_group("journal_trimmer", {
    sm::make_counter("dirty_journal_bytes",
                     [this] { return get_dirty_journal_size(); },
                     sm::description("the size of the journal for dirty extents"),
                     {sm::label_instance("shard_store_index",
                                         std::to_string(store_index))}),
    sm::make_counter("alloc_journal_bytes",
                     [this] { return get_alloc_journal_size(); },
                     sm::description("the size of the journal for alloc info"),
                     {sm::label_instance("shard_store_index",
                                         std::to_string(store_index))}),
  });
}

std::ostream &operator<<(
    std::ostream &os, const JournalTrimmerImpl::stat_printer_t &stats)
{
  os << "JournalTrimmer(";
  if (stats.trimmer.background_callback->is_ready()) {
    os << "should_block_io_on_trim=" << stats.trimmer.should_block_io_on_trim()
       << ", should_(trim_dirty=" << stats.trimmer.should_start_trim_dirty()
       << ", trim_alloc=" << stats.trimmer.should_trim_alloc() << ")";
  } else {
    os << "not-ready";
  }
  if (stats.detailed) {
    os << ", journal_head=" << stats.trimmer.get_journal_head()
       << ", alloc_tail=" << stats.trimmer.get_alloc_tail()
       << ", dirty_tail=" << stats.trimmer.get_dirty_tail();
    if (stats.trimmer.background_callback->is_ready()) {
      os << ", alloc_tail_target=" << stats.trimmer.get_alloc_tail_target()
         << ", dirty_tail_min_target=" << stats.trimmer.get_dirty_tail_min_target()
	 << ", dirty_tail_target=" << stats.trimmer.get_dirty_tail_target()
         << ", tail_limit=" << stats.trimmer.get_tail_limit();
    }
  }
  os << ")";
  return os;
}

bool SpaceTrackerSimple::equals(const SpaceTrackerI &_other) const
{
  LOG_PREFIX(SpaceTrackerSimple::equals);
  const auto &other = static_cast<const SpaceTrackerSimple&>(_other);

  if (other.live_bytes_by_segment.size() != live_bytes_by_segment.size()) {
    ERROR("different segment counts, bug in test");
    assert(0 == "segment counts should match");
    return false;
  }

  bool all_match = true;
  for (auto i = live_bytes_by_segment.begin(), j = other.live_bytes_by_segment.begin();
       i != live_bytes_by_segment.end(); ++i, ++j) {
    if (i->second.live_bytes != j->second.live_bytes) {
      all_match = false;
      DEBUG("segment_id {} live bytes mismatch *this: {}, other: {}",
            i->first, i->second.live_bytes, j->second.live_bytes);
    }
  }
  return all_match;
}

int64_t SpaceTrackerDetailed::SegmentMap::allocate(
  device_segment_id_t segment,
  segment_off_t offset,
  extent_len_t len,
  const extent_len_t block_size)
{
  LOG_PREFIX(SegmentMap::allocate);
  assert(offset % block_size == 0);
  assert(len % block_size == 0);

  const auto b = (offset / block_size);
  const auto e = (offset + len) / block_size;

  bool error = false;
  for (auto i = b; i < e; ++i) {
    if (bitmap[i]) {
      if (!error) {
        ERROR("found allocated in {}, 0x{:x}~0x{:x}", segment, offset, len);
	error = true;
      }
      DEBUG("block 0x{:x}B allocated", i * block_size);
    }
    bitmap[i] = true;
  }
  return update_usage(len);
}

int64_t SpaceTrackerDetailed::SegmentMap::release(
  device_segment_id_t segment,
  segment_off_t offset,
  extent_len_t len,
  const extent_len_t block_size)
{
  LOG_PREFIX(SegmentMap::release);
  assert(offset % block_size == 0);
  assert(len % block_size == 0);

  const auto b = (offset / block_size);
  const auto e = (offset + len) / block_size;

  bool error = false;
  for (auto i = b; i < e; ++i) {
    if (!bitmap[i]) {
      if (!error) {
	ERROR("found unallocated in {}, 0x{:x}~0x{:x}", segment, offset, len);
	error = true;
      }
      DEBUG("block 0x{:x}B unallocated", i * block_size);
    }
    bitmap[i] = false;
  }
  return update_usage(-(int64_t)len);
}

bool SpaceTrackerDetailed::equals(const SpaceTrackerI &_other) const
{
  LOG_PREFIX(SpaceTrackerDetailed::equals);
  const auto &other = static_cast<const SpaceTrackerDetailed&>(_other);

  if (other.segment_usage.size() != segment_usage.size()) {
    ERROR("different segment counts, bug in test");
    assert(0 == "segment counts should match");
    return false;
  }

  bool all_match = true;
  for (auto i = segment_usage.begin(), j = other.segment_usage.begin();
       i != segment_usage.end(); ++i, ++j) {
    if (i->second.get_usage() != j->second.get_usage()) {
      all_match = false;
      ERROR("segment_id {} live bytes mismatch *this: {}, other: {}",
            i->first, i->second.get_usage(), j->second.get_usage());
    }
  }
  return all_match;
}

void SpaceTrackerDetailed::SegmentMap::dump_usage(extent_len_t block_size) const
{
  LOG_PREFIX(SegmentMap::dump_usage);
  INFO("dump start");
  for (unsigned i = 0; i < bitmap.size(); ++i) {
    if (bitmap[i]) {
      LOCAL_LOGGER.info("    0x{:x}B still live", i * block_size);
    }
  }
}

void SpaceTrackerDetailed::dump_usage(segment_id_t id) const
{
  LOG_PREFIX(SpaceTrackerDetailed::dump_usage);
  INFO("{}", id);
  segment_usage[id].dump_usage(
    block_size_by_segment_manager[id.device_id()]);
}

void SpaceTrackerSimple::dump_usage(segment_id_t id) const
{
  LOG_PREFIX(SpaceTrackerSimple::dump_usage);
  INFO("id: {}, live_bytes: 0x{:x}",
       id, live_bytes_by_segment[id].live_bytes);
}

std::ostream &operator<<(
    std::ostream &os, const AsyncCleaner::stat_printer_t &stats)
{
  stats.cleaner.print(os, stats.detailed);
  return os;
}

SegmentCleaner::SegmentCleaner(
  store_index_t store_index,
  config_t config,
  SegmentManagerGroupRef&& sm_group,
  BackrefManager &backref_manager,
  SegmentSeqAllocator &segment_seq_allocator,
  rewrite_gen_t max_rewrite_generation,
  bool detailed,
  bool is_cold)
  : store_index(store_index),
    detailed(detailed),
    is_cold(is_cold),
    config(config),
    sm_group(std::move(sm_group)),
    backref_manager(backref_manager),
    ool_segment_seq_allocator(segment_seq_allocator),
    max_rewrite_generation(max_rewrite_generation)
{
  LOG_PREFIX(SegmentCleaner::SegmentCleaner);
  auto formula = crimson::common::get_conf<std::string>(
    "seastore_segment_cleaner_gc_formula");
  INFO("gc_formula={}, max_rewrite_generation={}",
    formula, max_rewrite_generation);
  if (formula == "greedy") {
    gc_formula = gc_formula_t::GREEDY;
  } else if (formula == "cost_benefit") {
    gc_formula = gc_formula_t::COST_BENEFIT;
  } else {
    assert(formula == "benefit");
    gc_formula = gc_formula_t::BENEFIT;
  }
  config.validate();
}

void SegmentCleaner::register_metrics()
{
  namespace sm = seastar::metrics;
  stats.segment_util.buckets.resize(UTIL_BUCKETS);
  std::size_t i;
  for (i = 0; i < UTIL_BUCKETS; ++i) {
    stats.segment_util.buckets[i].upper_bound = ((double)(i + 1)) / NUM_CLOSED_UTIL_BUCKETS;
    stats.segment_util.buckets[i].count = 0;
  }
  // NOTE: by default the segments are empty
  i = get_bucket_index(UTIL_STATE_EMPTY);
  stats.segment_util.buckets[i].count = segments.get_num_segments();

  std::string prefix;
  if (is_cold) {
    prefix.append("cold_");
  }
  prefix.append("segment_cleaner");

  metrics.add_group(prefix, {
    sm::make_counter("segments_number",
		     [this] { return segments.get_num_segments(); },
		     sm::description("the number of segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segment_size",
		     [this] { return segments.get_segment_size(); },
		     sm::description("the bytes of a segment"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_in_journal",
		     [this] { return get_segments_in_journal(); },
		     sm::description("the number of segments in journal"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_type_journal",
		     [this] { return segments.get_num_type_journal(); },
		     sm::description("the number of segments typed journal"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_type_ool",
		     [this] { return segments.get_num_type_ool(); },
		     sm::description("the number of segments typed out-of-line"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_open",
		     [this] { return segments.get_num_open(); },
		     sm::description("the number of open segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_empty",
		     [this] { return segments.get_num_empty(); },
		     sm::description("the number of empty segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_closed",
		     [this] { return segments.get_num_closed(); },
		     sm::description("the number of closed segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_counter("segments_count_open_journal",
		     [this] { return segments.get_count_open_journal(); },
		     sm::description("the count of open journal segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_open_ool",
		     [this] { return segments.get_count_open_ool(); },
		     sm::description("the count of open ool segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_release_journal",
		     [this] { return segments.get_count_release_journal(); },
		     sm::description("the count of release journal segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_release_ool",
		     [this] { return segments.get_count_release_ool(); },
		     sm::description("the count of release ool segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_close_journal",
		     [this] { return segments.get_count_close_journal(); },
		     sm::description("the count of close journal segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("segments_count_close_ool",
		     [this] { return segments.get_count_close_ool(); },
		     sm::description("the count of close ool segment operations"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_counter("total_bytes",
		     [this] { return segments.get_total_bytes(); },
		     sm::description("the size of the space"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("available_bytes",
		     [this] { return segments.get_available_bytes(); },
		     sm::description("the size of the space is available"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("unavailable_unreclaimable_bytes",
		     [this] { return get_unavailable_unreclaimable_bytes(); },
		     sm::description("the size of the space is unavailable and unreclaimable"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("unavailable_reclaimable_bytes",
		     [this] { return get_unavailable_reclaimable_bytes(); },
		     sm::description("the size of the space is unavailable and reclaimable"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("used_bytes", stats.used_bytes,
		     sm::description("the size of the space occupied by live extents"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("unavailable_unused_bytes",
		     [this] { return get_unavailable_unused_bytes(); },
		     sm::description("the size of the space is unavailable and not alive"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_counter("projected_count", stats.projected_count,
		    sm::description("the number of projected usage reservations"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("projected_used_bytes_sum", stats.projected_used_bytes_sum,
		    sm::description("the sum of the projected usage in bytes"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_counter("reclaimed_bytes", stats.reclaimed_bytes,
		     sm::description("rewritten bytes due to reclaim"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("reclaimed_segment_bytes", stats.reclaimed_segment_bytes,
		     sm::description("rewritten bytes due to reclaim"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("closed_journal_used_bytes", stats.closed_journal_used_bytes,
		     sm::description("used bytes when close a journal segment"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("closed_journal_total_bytes", stats.closed_journal_total_bytes,
		     sm::description("total bytes of closed journal segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("closed_ool_used_bytes", stats.closed_ool_used_bytes,
		     sm::description("used bytes when close a ool segment"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("closed_ool_total_bytes", stats.closed_ool_total_bytes,
		     sm::description("total bytes of closed ool segments"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_gauge("available_ratio",
                   [this] { return segments.get_available_ratio(); },
                   sm::description("ratio of available space to total space"),
                   {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_gauge("reclaim_ratio",
                   [this] { return get_reclaim_ratio(); },
                   sm::description("ratio of reclaimable space to unavailable space"),
                   {sm::label_instance("shard_store_index", std::to_string(store_index))}),

    sm::make_histogram("segment_utilization_distribution",
		       [this]() -> seastar::metrics::histogram& {
		         return stats.segment_util;
		       },
		       sm::description("utilization distribution of all segments"),
           {sm::label_instance("shard_store_index", std::to_string(store_index))})
  });
}

segment_id_t SegmentCleaner::allocate_segment(
    segment_seq_t seq,
    segment_type_t type,
    data_category_t category,
    rewrite_gen_t generation)
{
  LOG_PREFIX(SegmentCleaner::allocate_segment);
  assert(seq != NULL_SEG_SEQ);
  ceph_assert(type == segment_type_t::OOL ||
              trimmer != nullptr); // segment_type_t::JOURNAL
  auto seg_id = segments.get_empty_segment();
  if (seg_id != NULL_SEG_ID) {
    auto old_usage = calc_utilization(seg_id);
    ceph_assert(is_rewrite_generation(generation, max_rewrite_generation));
    segments.mark_open(seg_id, seq, type, category, generation);
    if (type == segment_type_t::JOURNAL) {
      assert(trimmer != nullptr);
      trimmer->set_journal_head_sequence(seq);
    }
    background_callback->maybe_wake_background();
    auto new_usage = calc_utilization(seg_id);
    adjust_segment_util(seg_id, old_usage, new_usage);
    INFO("opened, {}", stat_printer_t{*this, false});
    return seg_id;
  }
  ERROR("out of space with {} {} {} {}",
        type, segment_seq_printer_t{seq}, category,
        rewrite_gen_printer_t{generation});
  ceph_abort_msg("seastore device size setting is too small");
  return NULL_SEG_ID;
}

void SegmentCleaner::maybe_adjust_thresholds()
{
  // Sample current open-segment count into the window peak each call.
  peak_open_segments_window = std::max(
      peak_open_segments_window, segments.get_num_open());

  // Recompute hard_limit periodically (every 30s) or immediately upon rapid bursty consumption
  LOG_PREFIX(SegmentCleaner::maybe_adjust_thresholds);
  auto now = seastar::lowres_clock::now();
  double elapsed_sec = 0.0;
  std::size_t total_bytes = segments.get_total_bytes();
  if (adaptive_last_time != seastar::lowres_clock::time_point{}) {
    elapsed_sec = std::chrono::duration<double>(
        now - adaptive_last_time).count();
    double cur_proj_used = static_cast<double>(stats.projected_used_bytes);
    bool rapid_consumption = false;
    if (total_bytes > 0 && elapsed_sec >= 10.0) {
      // Trigger early if net projected space consumption surges by >= 5% of total capacity
      double delta_consumed = cur_proj_used - last_adjusted_projected_used;
      if (delta_consumed >= static_cast<double>(total_bytes) * 0.05) {
        rapid_consumption = true;
      }
    }
    if (elapsed_sec < 30.0 && !rapid_consumption) {
      return;
    }
  }
  adaptive_last_time = now;
  last_adjusted_projected_used = stats.projected_used_bytes;
  double old_hard_limit = config.available_ratio_hard_limit;
  double old_gc_max = config.available_ratio_gc_max;

  // Architectural floor: named writers (journal + hot/cold gens + metadata).
  auto hot = crimson::common::get_conf<uint64_t>(
      "seastore_cache_device_generations");
  auto cold = crimson::common::get_conf<uint64_t>(
      "seastore_data_device_generations");
  std::size_t named_writers = hot + cold + 2;
  std::size_t seg_size = segments.get_segment_size();
  if (total_bytes == 0 || seg_size == 0) {
    return;
  }

  double segment_ratio =
      static_cast<double>(seg_size) /
      static_cast<double>(total_bytes);

  // hard_limit = (max(peak, named) + 1) * segment_ratio. "+1" is the minimum
  // safety unit: allow one more open segment than ever observed.
  std::size_t observed_peak =
      std::max<std::size_t>(peak_open_segments_window, named_writers);
  double new_hard_limit =
      static_cast<double>(observed_peak + 1) * segment_ratio;

  double crash_floor =
      static_cast<double>(named_writers) * segment_ratio;
  crash_floor = std::min(crash_floor, 0.95);
  new_hard_limit = std::min(std::max(new_hard_limit, crash_floor), 0.95);

  // Apply lazy decay covering elapsed time (allows gc_max to gradually fall
  // when workload eases) so peaks fade even when the background process was
  // idle and this hook went uncalled for many cycles.
  if (elapsed_sec > 0.0) {
    peak_projected_used_decayed *= std::pow(0.995, elapsed_sec / 30.0);
  }

  // gc_max decays halfway each window toward (hard_limit + recent peak burst).
  double burst_floor_ratio =
      peak_projected_used_decayed /
      static_cast<double>(total_bytes);
  double target_gc_max = new_hard_limit + burst_floor_ratio;
  double decayed_gc_max =
      (config.available_ratio_gc_max + target_gc_max) / 2.0;
  config.available_ratio_gc_max = std::max(decayed_gc_max, target_gc_max);
  if (config.available_ratio_gc_max <= new_hard_limit) {
    config.available_ratio_gc_max = new_hard_limit + segment_ratio;
  }
  config.available_ratio_hard_limit = new_hard_limit;

  if (old_hard_limit != new_hard_limit || old_gc_max != config.available_ratio_gc_max) {
    INFO("[ADAPTIVE_GC] update: hard_limit {:.4f} -> {:.4f}, gc_max {:.4f} -> {:.4f} "
         "(peak_open={} named={} peak_proj_decayed={:.0f} crash_floor={:.4f})",
         old_hard_limit, new_hard_limit,
         old_gc_max, config.available_ratio_gc_max,
         peak_open_segments_window, named_writers,
         peak_projected_used_decayed, crash_floor);
  } else {
    DEBUG("[ADAPTIVE_GC] no-op: hard_limit {:.4f}, gc_max {:.4f}",
          old_hard_limit, old_gc_max);
  }

  // Reset per-window open-segment peak.
  peak_open_segments_window = segments.get_num_open();
}

void SegmentCleaner::close_segment(segment_id_t segment)
{
  LOG_PREFIX(SegmentCleaner::close_segment);
  auto old_usage = calc_utilization(segment);
  segments.mark_closed(segment);
  auto &seg_info = segments[segment];
  if (seg_info.type == segment_type_t::JOURNAL) {
    stats.closed_journal_used_bytes += space_tracker->get_usage(segment);
    stats.closed_journal_total_bytes += segments.get_segment_size();
  } else {
    stats.closed_ool_used_bytes += space_tracker->get_usage(segment);
    stats.closed_ool_total_bytes += segments.get_segment_size();
  }
  auto new_usage = calc_utilization(segment);
  adjust_segment_util(segment, old_usage, new_usage);

  INFO("closed, {} -- {}", stat_printer_t{*this, false}, seg_info);
}

double SegmentCleaner::calc_gc_benefit_cost(
  segment_id_t id,
  const sea_time_point &now_time,
  const sea_time_point &bound_time) const
{
  double util = calc_utilization(id);
  ceph_assert(util >= 0 && util < 1);
  if (gc_formula == gc_formula_t::GREEDY) {
    return 1 - util;
  }

  if (gc_formula == gc_formula_t::COST_BENEFIT) {
    if (util == 0) {
      return std::numeric_limits<double>::max();
    }
    auto modify_time = segments[id].modify_time;
    double age_segment = modify_time.time_since_epoch().count();
    double age_now = now_time.time_since_epoch().count();
    if (likely(age_now > age_segment)) {
      return (1 - util) * (age_now - age_segment) / (2 * util);
    } else {
      // time is wrong
      return (1 - util) / (2 * util);
    }
  }

  assert(gc_formula == gc_formula_t::BENEFIT);
  auto modify_time = segments[id].modify_time;
  double age_factor = 0.5; // middle value if age is invalid
  if (likely(bound_time != NULL_TIME &&
             modify_time != NULL_TIME &&
             now_time > modify_time)) {
    assert(modify_time >= bound_time);
    double age_bound = bound_time.time_since_epoch().count();
    double age_now = now_time.time_since_epoch().count();
    double age_segment = modify_time.time_since_epoch().count();
    age_factor = (age_now - age_segment) / (age_now - age_bound);
  }
  return ((1 - 2 * age_factor) * util * util +
          (2 * age_factor - 2) * util + 1);
}

using do_reclaim_space_ertr = base_ertr;
using do_reclaim_space_ret = do_reclaim_space_ertr::future<>;
do_reclaim_space_ret do_reclaim_space(
    std::size_t &reclaimed,
    std::size_t &runs,
    ExtentCallbackInterface &extent_callback,
    bool is_cold,
    BackrefManager &backref_manager,
    sea_time_point modify_time,
    paddr_t start_pos,
    paddr_t end_pos,
    rewrite_gen_t target_generation)
{
  auto& shard_stats = extent_callback.get_shard_stats();
  if (is_cold) {
    ++(shard_stats.cleaner_cold_num);
  } else {
    ++(shard_stats.cleaner_main_num);
  }
  ++(shard_stats.pending_bg_num);

  // Extents satisfying any of the following requirements
  // are considered DEAD:
  // 1. can't find the corresponding mapping in both the
  // 	backref tree and the backref cache;
  // 2. the extent is logical, but its lba mapping doesn't
  // 	exist in the lba tree or the lba mapping in the lba
  // 	tree doesn't match the extent's paddr
  // 3. the extent is physical and doesn't exist in the
  // 	lba tree, backref tree or backref cache;
  return repeat_eagain([&extent_callback, &shard_stats, &reclaimed,
			&runs, is_cold, &backref_manager,
			modify_time, start_pos, end_pos, target_generation] {
    reclaimed = 0;
    runs++;
    transaction_type_t src;
    if (is_cold) {
      src = Transaction::src_t::CLEANER_COLD;
      ++(shard_stats.repeat_cleaner_cold_num);
    } else {
      src = Transaction::src_t::CLEANER_MAIN;
      ++(shard_stats.repeat_cleaner_main_num);
    }
    return extent_callback.with_transaction_intr(
      src,
      "clean_reclaim_space",
      CACHE_HINT_NOCACHE,
      [&extent_callback, modify_time,
      &backref_manager, &reclaimed, start_pos, end_pos,
      target_generation](auto &t)
    {
      // The backref tree is read by the transaction t itself, rather than
      // by a separate transaction whose cursors and extents are carried
      // over (which required the backref tree to be quiescent in between,
      // i.e. no concurrent trim). Everything is kept by value, and the
      // tree nodes are tracked by t's read set: if a concurrent
      // backref merge (TRIM_ALLOC) replaces any of them, t is conflicted
      // and retried by repeat_eagain, so t never acts on a stale view.
      return backref_manager.get_mappings(
        t, start_pos, end_pos
      ).si_then([&extent_callback, &t, &reclaimed, &backref_manager,
                 modify_time, start_pos, end_pos,
                 target_generation](auto pin_list)
      {
        // Snapshot the tree mappings and the cached backref entries in the
        // same synchronous section. The merge moves the cached entries into
        // the tree and trims them from the cache atomically in respect to
        // the other fibers, so the union of both is always consistent, and
        // this section can't interleave with a merge.
        backref_entry_query_set_t backref_entries;
        bool first_pin = true;
        for (auto &pin : pin_list) {
          if (first_pin && pin.get_key() < start_pos) {
            // BackrefManager::get_mappings may include a entry before
            // start_pos, which is semantically inconsistent with the
            // requirements of the cleaner
            first_pin = false;
            continue;
          }
          first_pin = false;
          backref_entries.emplace(
            pin.get_key(),
            pin.get_val(),
            pin.get_length(),
            pin.get_type());
        }
        auto cached_backref_entries =
          backref_manager.get_cached_backref_entries_in_range(start_pos, end_pos);
        for (auto &cached_backref : cached_backref_entries) {
          if (cached_backref.laddr == L_ADDR_NULL) {
            auto it = backref_entries.find(cached_backref.paddr);
            if (it == backref_entries.end()) {
              // The tree view is stale, the concurrent backref merge has
              // conflicted t, which is going to be retried.
              ceph_assert(t.is_conflicted());
              continue;
            }
            assert(it->len == cached_backref.len);
            backref_entries.erase(it);
          } else {
            backref_entries.emplace(cached_backref);
          }
        }
        // Sort backref entries to group logical extents by laddr for LBA B-tree cache locality
        std::vector<backref_entry_t> sorted_entries(
          backref_entries.begin(), backref_entries.end());
        std::sort(sorted_entries.begin(), sorted_entries.end(),
          [](const backref_entry_t &a, const backref_entry_t &b) {
            if (is_logical_type(a.type) && is_logical_type(b.type)) {
              return a.laddr < b.laddr;
            }
            if (is_logical_type(a.type) != is_logical_type(b.type)) {
              return is_logical_type(a.type);
            }
            return a.paddr < b.paddr;
          });

        return backref_manager.retrieve_backref_extents_in_range(
          t, start_pos, end_pos
        ).si_then([&extent_callback, &t, &reclaimed, modify_time,
                   target_generation,
                   sorted_entries=std::move(sorted_entries)](auto extents) mutable
        {
          return seastar::do_with(
            std::move(extents),
            std::move(sorted_entries),
            [&extent_callback, &t, &reclaimed, modify_time,
             target_generation](auto &extents, auto &sorted_entries)
          {
            LOG_PREFIX(SegmentCleaner::do_reclaim_space);
            // retrieve live extents
            DEBUGT("start, backref_entries={}, backref_extents={}",
                   t, sorted_entries.size(), extents.size());
            return trans_intr::parallel_for_each(
              sorted_entries,
              [&extent_callback, &extents, &t](auto &ent)
            {
              LOG_PREFIX(SegmentCleaner::do_reclaim_space);
              TRACET("getting extent of type {} at {}~0x{:x}",
                t,
                ent.type,
                ent.paddr,
                ent.len);
              return extent_callback.get_extents_if_live(
                t, ent.type, ent.paddr, ent.laddr, ent.len
              ).si_then([FNAME, &extents, &ent, &t](auto list) {
                if (list.empty()) {
                  TRACET("addr {} dead, skipping", t, ent.paddr);
                } else {
                  for (auto &e : list) {
                    extents.emplace_back(std::move(e));
                  }
                }
              });
            }).si_then([FNAME, &extents, &extent_callback,
                        &reclaimed, &t, modify_time, target_generation] {
              DEBUGT("reclaim {} extents", t, extents.size());
              // rewrite live extents
              for (auto &ext : extents) {
                reclaimed += ext->get_length();
              }
              return extent_callback.rewrite_extents(
                t, extents, target_generation, PLACEMENT_HINT_NULL, modify_time);
            });
          });
        });
      }).si_then([&extent_callback, &t] {
        return extent_callback.submit_transaction_direct(t);
      });
    });
  }).finally([&shard_stats] {
    assert(shard_stats.pending_bg_num);
    --(shard_stats.pending_bg_num);
  });
}

SegmentCleaner::clean_space_ret SegmentCleaner::clean_space()
{
  LOG_PREFIX(SegmentCleaner::clean_space);
  assert(background_callback->is_ready());
  ceph_assert(can_clean_space());
  if (!reclaim_state) {
    segment_id_t seg_id = get_next_reclaim_segment();
    auto &segment_info = segments[seg_id];
    INFO("reclaim start... {} {}, usage={}, time_bound={}",
         seg_id, segment_info,
         space_tracker->calc_utilization(seg_id),
         sea_time_point_printer_t{segments.get_time_bound()});
    ceph_assert(segment_info.is_closed());
    ceph_assert(is_rewrite_generation(
	segment_info.generation, max_rewrite_generation));
    reclaim_state = reclaim_state_t::create(
        seg_id, segment_info.generation, segments.get_segment_size());
    assert(is_target_rewrite_generation(
	reclaim_state->target_generation, max_rewrite_generation));
  }
  reclaim_state->advance(config.reclaim_bytes_per_cycle);

  double pavail_ratio = get_projected_available_ratio();
  DEBUG("reclaiming {} {}~{}, projected_avail_ratio={}",
        rewrite_gen_printer_t{reclaim_state->generation},
        reclaim_state->start_pos,
        reclaim_state->end_pos,
        pavail_ratio);
  sea_time_point start = seastar::lowres_system_clock::now();

  // The backref tree is read by the reclaim transactions themselves, see
  // do_reclaim_space(), rather than by a separate weak transaction whose
  // results had to stay valid in between. A reclaim that raced with a
  // concurrent backref merge would therefore be conflicted and retried
  // rather than acting on a stale view -- but the background process still
  // runs trim and reclaim sequentially, so that race does not arise today.
  return seastar::do_with(
    (size_t)0,
    (size_t)0,
    [this, FNAME, pavail_ratio, start](auto &reclaimed, auto &runs)
  {
    return do_reclaim_space(
          reclaimed,
          runs,
	  *extent_callback,
	  is_cold,
	  backref_manager,
	  segments[reclaim_state->get_segment_id()].modify_time,
	  reclaim_state->start_pos,
	  reclaim_state->end_pos,
	  reclaim_state->target_generation
      ).safe_then([this, FNAME, pavail_ratio, start, &reclaimed, &runs] {
        stats.reclaiming_bytes += reclaimed;
        auto d = seastar::lowres_system_clock::now() - start;
        DEBUG("duration: {}, pavail_ratio before: {}, repeats: {}",
              d, pavail_ratio, runs);
        if (reclaim_state->is_complete()) {
          auto segment_to_release = reclaim_state->get_segment_id();
          INFO("reclaim finish {}, reclaimed alive/total={}",
               segment_to_release,
               stats.reclaiming_bytes/(double)segments.get_segment_size());
          stats.reclaimed_bytes += stats.reclaiming_bytes;
          stats.reclaimed_segment_bytes += segments.get_segment_size();
          stats.reclaiming_bytes = 0;
          reclaim_state.reset();
          return sm_group->release_segment(segment_to_release
          ).handle_error(
            clean_space_ertr::pass_further{},
            crimson::ct_error::assert_all(
              "SegmentCleaner::clean_space encountered invalid error in release_segment"
            )
          ).safe_then([this, FNAME, segment_to_release] {
            auto old_usage = calc_utilization(segment_to_release);
            if(unlikely(old_usage != 0)) {
              space_tracker->dump_usage(segment_to_release);
              ERROR("segment {} old_usage {} != 0",
                     segment_to_release, old_usage);
              ceph_abort();
            }
            segments.mark_empty(segment_to_release);
            auto new_usage = calc_utilization(segment_to_release);
            adjust_segment_util(segment_to_release, old_usage, new_usage);
            INFO("reclaim released {}, {}",
                 segment_to_release, stat_printer_t{*this, false});
            background_callback->maybe_wake_blocked_io();
          });
        } else {
          return clean_space_ertr::now();
        }
      });
  });
}

SegmentCleaner::mount_ret SegmentCleaner::mount()
{
  LOG_PREFIX(SegmentCleaner::mount);
  const auto& sms = sm_group->get_segment_managers();
  INFO("{} segment managers", sms.size());

  assert(background_callback->get_state() == state_t::MOUNT);
  
  space_tracker.reset(
    detailed ?
    (SpaceTrackerI*)new SpaceTrackerDetailed(
      sms) :
    (SpaceTrackerI*)new SpaceTrackerSimple(
      sms));
  
  segments.reset();
  gc_util_dirty_segments.clear();
  for (auto sm : sms) {
    segments.add_segment_manager(*sm);
  }
  segments.assign_ids();

  stats = {};
  metrics.clear();
  register_metrics();

  INFO("{} segments", segments.get_num_segments());
  for (auto &[segment_id, _] : segments) {
    auto header = co_await sm_group->read_segment_header(segment_id
    ).handle_error(
      crimson::ct_error::enoent::handle([](auto) {
        return mount_ertr::make_ready_future<
          segment_header_t>(NULL_SEGMENT_HEADER);
      }),
      crimson::ct_error::enodata::handle([this, segment_id](auto) {
        return sm_group->release_segment(segment_id
        ).handle_error(
          crimson::ct_error::invarg::handle([](auto) {
            return mount_ertr::now();
          }),
          crimson::ct_error::input_output_error::pass_further{},
          crimson::ct_error::assert_all("unexpected error")
        ).safe_then([] {
          return mount_ertr::make_ready_future<
            segment_header_t>(NULL_SEGMENT_HEADER);
        });
      }),
      crimson::ct_error::input_output_error::pass_further{},
      crimson::ct_error::assert_all("unexpected error")
    );
    if (header == NULL_SEGMENT_HEADER) {
      continue;
    }
    DEBUG("segment_id={} -- {}", segment_id, header);
    auto s_type = header.get_type();
    if (s_type == segment_type_t::NULL_SEG) {
      ERROR("got null segment, segment_id={} -- {}", segment_id, header);
      ceph_abort();
    }
    auto tail = co_await sm_group->read_segment_tail(segment_id
    ).handle_error(
      crimson::ct_error::enodata::handle([](auto) {
        return mount_ertr::make_ready_future<
          segment_tail_t>(NULL_SEGMENT_TAIL);
      }),
      crimson::ct_error::enoent::handle([](auto) {
        return mount_ertr::make_ready_future<
          segment_tail_t>(NULL_SEGMENT_TAIL);
      }),
      crimson::ct_error::pass_further_all{}
    );
    bool tail_valid = (tail.segment_nonce == header.segment_nonce);
    if (!tail_valid && header.type == segment_type_t::JOURNAL) {
      co_await scan_no_tail_segment(header, segment_id
      ).handle_error(
        crimson::ct_error::enoent::handle([](auto) {
          return mount_ertr::now();
        }),
        crimson::ct_error::enodata::handle([](auto) {
          return mount_ertr::now();
        }),
        crimson::ct_error::input_output_error::pass_further{},
        crimson::ct_error::assert_all("unexpected error")
      );
    } else {
      ceph_assert(header.get_type() == tail.get_type() || !tail_valid);

      sea_time_point header_time = mod_to_timepoint(header.modify_time);
      if (tail_valid) {
        sea_time_point tail_time = mod_to_timepoint(tail.modify_time);
        std::size_t num_extents = tail.num_extents;
        DEBUG("updating modify time for segment {}, "
              "mod time {}-{}, num_extents {}",
              segment_id, header_time, tail_time, num_extents);
        if (num_extents == 0) {
          ceph_assert(tail_time == NULL_TIME);
        } else {
          ceph_assert(header_time != NULL_TIME);
          ceph_assert(tail_time != NULL_TIME);
          sea_time_point avg_time = get_average_time(
            header_time, 1, tail_time, 1);
          segments.update_modify_time(segment_id, avg_time, num_extents);
        }
      } else {
        DEBUG("updating modify time for segment {}, mod time {}, without tail",
              segment_id, header_time);
        segments.init_modify_time(segment_id, header_time);
      }

      init_mark_segment_closed(
        segment_id,
        header.segment_seq,
        header.type,
        header.category,
        header.generation);
    }
  }
  INFO("done, {}", segments);
}

SegmentCleaner::scan_extents_ret SegmentCleaner::scan_no_tail_segment(
  const segment_header_t &segment_header,
  segment_id_t segment_id)
{
  LOG_PREFIX(SegmentCleaner::scan_no_tail_segment);
  INFO("scan {} {}", segment_id, segment_header);
  return seastar::do_with(
    scan_valid_records_cursor({
      segments[segment_id].seq,
      paddr_t::make_seg_paddr(segment_id, 0)
    }),
    SegmentManagerGroup::found_record_handler_t(
      [this, segment_id, segment_header, FNAME](
        record_locator_t locator,
        const record_group_header_t &record_group_header,
        const bufferlist& mdbuf
      ) mutable -> SegmentManagerGroup::scan_valid_records_ertr::future<>
    {
      DEBUG("{} {}, decoding {} records",
            segment_id, segment_header.get_type(), record_group_header.records);

      auto maybe_headers = try_decode_record_headers(
          record_group_header, mdbuf);
      if (!maybe_headers) {
        // This should be impossible, we did check the crc on the mdbuf
        ERROR("unable to decode record headers for record group {}",
          locator.record_block_base);
        return crimson::ct_error::input_output_error::make();
      }

      for (auto &record_header : *maybe_headers) {
        auto modify_time = mod_to_timepoint(record_header.modify_time);
        if (record_header.extents == 0 || modify_time != NULL_TIME) {
          segments.update_modify_time(
              segment_id, modify_time, record_header.extents);
        } else {
          ERROR("illegal modify time {}", record_header);
          return crimson::ct_error::input_output_error::make();
        }
      }
      return seastar::now();
    }),
    [this, segment_header](auto &cursor, auto &handler)
  {
    return sm_group->scan_valid_records(
      cursor,
      segment_header.segment_nonce,
      segments.get_segment_size(),
      handler);
  }).safe_then([this, segment_id, segment_header] {
    init_mark_segment_closed(
      segment_id,
      segment_header.segment_seq,
      segment_header.type,
      segment_header.category,
      segment_header.generation);
  });
}

bool SegmentCleaner::check_usage(bool)
{
  SpaceTrackerIRef tracker(space_tracker->make_empty());
  extent_callback->with_transaction_weak(
      "check_usage",
      CACHE_HINT_NOCACHE,
      [this, &tracker](auto &t) {
    return backref_manager.scan_mapped_space(
      t,
      [&tracker](
        paddr_t paddr,
	paddr_t backref_key,
        extent_len_t len,
        extent_types_t type,
        laddr_t laddr)
    {
      if (paddr.is_absolute_segmented()) {
        if (is_backref_node(type)) {
	  assert(laddr == L_ADDR_NULL);
	  assert(backref_key.is_absolute_segmented()
                 || backref_key == P_ADDR_MIN);
          tracker->allocate(
            paddr.as_seg_paddr().get_segment_id(),
            paddr.as_seg_paddr().get_segment_off(),
            len);
        } else if (laddr == L_ADDR_NULL) {
	  assert(backref_key == P_ADDR_NULL);
          tracker->release(
            paddr.as_seg_paddr().get_segment_id(),
            paddr.as_seg_paddr().get_segment_off(),
            len);
        } else {
	  assert(backref_key == P_ADDR_NULL);
          tracker->allocate(
            paddr.as_seg_paddr().get_segment_id(),
            paddr.as_seg_paddr().get_segment_off(),
            len);
        }
      }
    });
  }).unsafe_get();
  return space_tracker->equals(*tracker);
}

void SegmentCleaner::mark_space_used(
  paddr_t addr,
  extent_len_t len)
{
  LOG_PREFIX(SegmentCleaner::mark_space_used);
  assert(background_callback->get_state() >= state_t::SCAN_SPACE);
  assert(len);
  // TODO: drop
  if (!addr.is_absolute_segmented()) {
    return;
  }

  auto& seg_addr = addr.as_seg_paddr();
  stats.used_bytes += len;
  auto old_usage = calc_utilization(seg_addr.get_segment_id());
  [[maybe_unused]] auto ret = space_tracker->allocate(
    seg_addr.get_segment_id(),
    seg_addr.get_segment_off(),
    len);
  auto new_usage = calc_utilization(seg_addr.get_segment_id());
  adjust_segment_util(seg_addr.get_segment_id(), old_usage, new_usage);

  background_callback->maybe_wake_background();
  assert(ret > 0);
  DEBUG("segment {} new len: {}~0x{:x}, live_bytes: 0x{:x}",
        seg_addr.get_segment_id(),
        addr,
        len,
        space_tracker->get_usage(seg_addr.get_segment_id()));
}

void SegmentCleaner::mark_space_free(
  paddr_t addr,
  extent_len_t len)
{
  LOG_PREFIX(SegmentCleaner::mark_space_free);
  assert(background_callback->get_state() >= state_t::SCAN_SPACE);
  assert(len);
  // TODO: drop
  if (!addr.is_absolute_segmented()) {
    return;
  }

  ceph_assert(stats.used_bytes >= len);
  stats.used_bytes -= len;
  auto& seg_addr = addr.as_seg_paddr();

  DEBUG("segment {} free len: {}~0x{:x}",
        seg_addr.get_segment_id(), addr, len);
  auto old_usage = calc_utilization(seg_addr.get_segment_id());
  [[maybe_unused]] auto ret = space_tracker->release(
    seg_addr.get_segment_id(),
    seg_addr.get_segment_off(),
    len);
  auto new_usage = calc_utilization(seg_addr.get_segment_id());
  adjust_segment_util(seg_addr.get_segment_id(), old_usage, new_usage);
  background_callback->maybe_wake_blocked_io();
  assert(ret >= 0);
  DEBUG("segment {} free len: {}~0x{:x}, live_bytes: 0x{:x}",
        seg_addr.get_segment_id(),
        addr,
        len,
        space_tracker->get_usage(seg_addr.get_segment_id()));
}

void SegmentCleaner::flush_gc_util_updates()
{
  for (auto seg_id : gc_util_dirty_segments) {
    auto &info = segments[seg_id];
    if (!info.gc_util_dirty) {
      continue;
    }
    info.gc_util_dirty = false;
    if (!info.is_closed()) {
      // went back to open/empty since it was queued
      assert(!info.gc_util_hook.is_linked());
      continue;
    }
    assert(!info.gc_util_hook.is_linked());
    info.gc_util_key = calc_utilization(seg_id);
    gc_util_tree.insert(info);
  }
  gc_util_dirty_segments.clear();
}

segment_id_t SegmentCleaner::get_next_reclaim_segment()
{
  LOG_PREFIX(SegmentCleaner::get_next_reclaim_segment);
  segment_id_t id = NULL_SEG_ID;
  double max_benefit_cost = 0;
  sea_time_point now_time;
  if (gc_formula != gc_formula_t::GREEDY) {
    now_time = seastar::lowres_system_clock::now();
  } else {
    now_time = NULL_TIME;
  }
  sea_time_point bound_time;
  if (gc_formula == gc_formula_t::BENEFIT) {
    bound_time = segments.get_time_bound();
    if (bound_time == NULL_TIME) {
      WARN("BENEFIT -- bound_time is NULL_TIME");
    }
  } else {
    bound_time = NULL_TIME;
  }
  // Track the configured formula's best-scoring candidate alongside the
  // greedy choice (lowest utilization / highest free fraction).
  // See doc/dev/crimson/seastore.rst#cleaner-gc-autotune.
  segment_id_t greedy_id = NULL_SEG_ID;
  double greedy_min_util = 1.0;

  // Segments of the journal in use can't be reclaimed.
  const auto journal_tail = (trimmer == nullptr)
    ? JOURNAL_SEQ_NULL
    : trimmer->get_journal_tail();
  auto is_eligible = [this, &journal_tail](const segment_info_t &info) {
    return info.is_closed() &&
           (trimmer == nullptr || !info.is_in_journal(journal_tail));
  };

  // The exact greedy candidate is the first eligible segment of the
  // utilization ordered tree: O(log N) plus the number of the leading
  // ineligible journal segments.
  flush_gc_util_updates();
  for (const auto &info : gc_util_tree) {
    if (is_eligible(info)) {
      greedy_id = info.id;
      greedy_min_util = info.gc_util_key;
      break;
    }
  }
  if (greedy_id != NULL_SEG_ID && greedy_min_util == 0.0) {
    DEBUG("fast-path zero-utilization segment {}", greedy_id);
    return greedy_id;
  }

  if (gc_formula == gc_formula_t::GREEDY) {
    if (greedy_id != NULL_SEG_ID) {
      DEBUG("greedy picked segment {} with util {:.4f}",
            greedy_id, greedy_min_util);
      return greedy_id;
    }
  } else {
    // For COST_BENEFIT / BENEFIT formulas: inspect the oldest (highest scoring)
    // segments from each utilization bucket in the prioritized bucket tree.
    for (std::size_t b = 0; b < NUM_CLOSED_UTIL_BUCKETS; ++b) {
      if (closed_util_buckets[b].empty()) {
        continue;
      }
      std::size_t examined = 0;
      for (const auto &segment_info : closed_util_buckets[b]) {
        if (is_eligible(segment_info)) {
          double util = calc_utilization(segment_info.id);
          if (util == 0.0) {
            DEBUG("fast-path zero-utilization segment {}", segment_info.id);
            return segment_info.id;
          }
          double benefit_cost = calc_gc_benefit_cost(
            segment_info.id, now_time, bound_time);
          if (benefit_cost > max_benefit_cost) {
            id = segment_info.id;
            max_benefit_cost = benefit_cost;
          }
          if (++examined >= GC_CANDIDATES_PER_BUCKET) {
            break;
          }
        }
      }
    }

    if (greedy_id != NULL_SEG_ID && (id == NULL_SEG_ID || greedy_id == id)) {
      double benefit_cost = calc_gc_benefit_cost(greedy_id, now_time, bound_time);
      if (benefit_cost > max_benefit_cost) {
        id = greedy_id;
        max_benefit_cost = benefit_cost;
      }
    }
  }
  // Autotune override: prefer greedy when its pick would free far more.
  // See doc/dev/crimson/seastore.rst#cleaner-gc-autotune.
  const bool autotune_enabled =
      crimson::common::get_conf<bool>(
        "seastore_segment_cleaner_gc_autotune");
  if (autotune_enabled &&
      gc_formula != gc_formula_t::GREEDY &&
      id != NULL_SEG_ID && greedy_id != NULL_SEG_ID && id != greedy_id) {
    double picked_util = calc_utilization(id);
    double picked_free = 1.0 - picked_util;
    double greedy_free = 1.0 - greedy_min_util;
    const double ratio = crimson::common::get_conf<double>(
      "seastore_segment_cleaner_gc_autotune_ratio");
    if (should_override_to_greedy(picked_free, greedy_free, ratio)) {
      DEBUG("auto-tune: formula picked seg {} (util {:.3f}, free {:.3f}),"
            " overriding with greedy seg {} (util {:.3f}, free {:.3f})",
            id, picked_util, picked_free,
            greedy_id, greedy_min_util, greedy_free);
      id = greedy_id;
      // Recompute the formula score for the chosen segment so the
      // value logged below stays semantically consistent.
      max_benefit_cost =
          calc_gc_benefit_cost(greedy_id, now_time, bound_time);
    }
  }
  if (id != NULL_SEG_ID) {
    DEBUG("segment {}, benefit_cost {}",
          id, max_benefit_cost);
    return id;
  } else {
    ceph_assert(get_segments_reclaimable() == 0);
    // see should_clean_space()
    ceph_abort_msg("impossible!");
    return NULL_SEG_ID;
  }
}

bool SegmentCleaner::try_reserve_projected_usage(std::size_t projected_usage)
{
  assert(background_callback->is_ready());
  if (projected_usage == 0) {
    return true;
  }
  stats.projected_used_bytes += projected_usage;
  // Adaptive Green-Zone Fast-Path:
  // When projected available ratio is comfortably above available_ratio_gc_max,
  // space is abundant and GC is not under pressure, bypassing block condition checks.
  if (likely(get_projected_available_ratio() >= config.available_ratio_gc_max)) {
    peak_projected_used_decayed = std::max(
        peak_projected_used_decayed,
        static_cast<double>(stats.projected_used_bytes));
    ++stats.projected_count;
    stats.projected_used_bytes_sum += stats.projected_used_bytes;
    return true;
  }
  // Update decayed peak; the slow decay in maybe_adjust_thresholds() lets old
  // peaks fade so gc_max can eventually re-discover lower floors.
  peak_projected_used_decayed = std::max(
      peak_projected_used_decayed,
      static_cast<double>(stats.projected_used_bytes));
  if (should_block_io_on_clean()) {
    stats.projected_used_bytes -= projected_usage;
    return false;
  } else {
    ++stats.projected_count;
    stats.projected_used_bytes_sum += stats.projected_used_bytes;
    return true;
  }
}

void SegmentCleaner::release_projected_usage(std::size_t projected_usage)
{
  assert(background_callback->is_ready());
  if (projected_usage == 0) {
    return;
  }
  ceph_assert(stats.projected_used_bytes >= projected_usage);
  stats.projected_used_bytes -= projected_usage;
  background_callback->maybe_wake_blocked_io();
}

void SegmentCleaner::print(std::ostream &os, bool is_detailed) const
{
  os << "SegmentCleaner(";
  if (background_callback->is_ready()) {
    os << "should_block_io_on_clean=" << should_block_io_on_clean()
       << ", should_clean=" << should_clean_space();
  } else {
    os << "not-ready";
  }
  os << ", projected_avail_ratio=" << get_projected_available_ratio()
     << ", reclaim_ratio=" << get_reclaim_ratio()
     << ", alive_ratio=" << get_alive_ratio();
  if (is_detailed) {
    os << ", unavailable_unreclaimable=0x" << std::hex
       << get_unavailable_unreclaimable_bytes() << "B"
       << ", unavailable_reclaimble=0x"
       << get_unavailable_reclaimable_bytes() << "B"
       << ", alive=0x" << stats.used_bytes << "B" << std::dec
       << ", " << segments;
  }
  os << ")";
}

RBMCleaner::RBMCleaner(
  store_index_t store_index,
  RBMDeviceGroupRef&& rb_group,
  BackrefManager &backref_manager,
  LBAManager &lba_manager,
  bool detailed,
  bool is_cold)
  : store_index(store_index),
    detailed(detailed),
    is_cold(is_cold),
    rb_group(std::move(rb_group)),
    backref_manager(backref_manager),
    lba_manager(lba_manager)
{}

void RBMCleaner::print(std::ostream &os, bool is_detailed) const
{
  // TODO
  return;
}

void RBMCleaner::mark_space_used(
  paddr_t addr,
  extent_len_t len)
{
  LOG_PREFIX(RBMCleaner::mark_space_used);
  assert(addr.is_absolute_random_block());
  auto rbms = rb_group->get_rb_managers();
  for (auto rbm : rbms) {
    if (addr.get_device_id() == rbm->get_device_id()) {
      if (rbm->get_start() <= addr) {
	DEBUG("allocate addr: {} len: 0x{:x}", addr, len);
	stats.used_bytes += len;
	rbm->mark_space_used(addr, len);
      }
      return;
    }
  }
}

void RBMCleaner::mark_space_free(
  paddr_t addr,
  extent_len_t len)
{
  LOG_PREFIX(RBMCleaner::mark_space_free);
  assert(addr.is_absolute_random_block());
  auto rbms = rb_group->get_rb_managers();
  for (auto rbm : rbms) {
    if (addr.get_device_id() == rbm->get_device_id()) {
      if (rbm->get_start() <= addr) {
	DEBUG("free addr: {} len: 0x{:x}", addr, len);
	ceph_assert(stats.used_bytes >= len);
	stats.used_bytes -= len;
	rbm->mark_space_free(addr, len);
	background_callback->maybe_wake_blocked_io();
      }
      return;
    }
  }
}

void RBMCleaner::account_conflict_pending_free(std::size_t bytes)
{
  conflict_pending_free_bytes += bytes;
}

void RBMCleaner::deaccount_conflict_pending_free(std::size_t bytes)
{
  ceph_assert(conflict_pending_free_bytes >= bytes);
  conflict_pending_free_bytes -= bytes;
  conflict_drained.broadcast();
  // Draining frees are a release source for try_reserve_projected_usage.
  background_callback->maybe_wake_blocked_io();
}

seastar::future<> RBMCleaner::wait_for_conflict_drain()
{
  auto data_capacity = get_total_bytes() - get_journal_bytes();
  if (data_capacity == 0) {
    return seastar::now();
  }
  auto threshold = data_capacity / 20; // 5% of data capacity
  return conflict_drained.wait([this, threshold] {
    return conflict_pending_free_bytes <= threshold;
  });
}

void RBMCleaner::commit_space_used(paddr_t addr, extent_len_t len) 
{
  auto rbms = rb_group->get_rb_managers();
  for (auto rbm : rbms) {
    if (addr.get_device_id() == rbm->get_device_id()) {
      if (rbm->get_start() <= addr) {
	rbm->complete_allocation(addr, len);
      }
      return;
    }
  }
}

bool RBMCleaner::try_reserve_projected_usage(std::size_t projected_usage)
{
  assert(background_callback->is_ready());

  // Allocator view, not stats.used_bytes (which drifts on unmetered paths).
  // 1% headroom covers the in-flight surge before alloc_paddr commits; the
  // allocator already accounts for metadata extents.
  assert(get_total_bytes() > get_journal_bytes());
  auto data_capacity = get_total_bytes() - get_journal_bytes();
  auto headroom = data_capacity / 100;
  auto committed_and_projected = get_allocator_used_bytes()
                               + stats.projected_used_bytes
                               + projected_usage;
  if (committed_and_projected + headroom > data_capacity) {
    // Block only while something can release space: RBM has no cleaner, so
    // with no in-flight usage a blocked IO would never wake. Otherwise admit
    // and let the allocator fail a genuinely full device with ENOSPC.
    // Zero-usage reservations cannot overcommit (deletes are metadata-only).
    bool has_release_source = stats.projected_used_bytes > 0 ||
                              conflict_pending_free_bytes > 0;
    if (projected_usage != 0 && has_release_source) {
      return false;
    }
  }
  stats.projected_used_bytes += projected_usage;
  return true;
}

void RBMCleaner::release_projected_usage(std::size_t projected_usage)
{
  assert(background_callback->is_ready());
  ceph_assert(stats.projected_used_bytes >= projected_usage);
  stats.projected_used_bytes -= projected_usage;
  background_callback->maybe_wake_blocked_io();
}

RBMCleaner::clean_space_ret RBMCleaner::clean_space()
{
  // TODO 
  return clean_space_ertr::now();
}

RBMCleaner::mount_ret RBMCleaner::mount()
{
  stats = {};
  register_metrics();
  return seastar::do_with(
    rb_group->get_rb_managers(),
    [](auto &rbs) {
    return crimson::do_for_each(
      rbs.begin(),
      rbs.end(),
      [](auto& it) {
      return it->open(
      ).handle_error(
	crimson::ct_error::input_output_error::pass_further(),
	crimson::ct_error::assert_all(
	"Invalid error when opening RBM")
      );
    });
  });
}

bool RBMCleaner::check_usage(bool has_cold_tier)
{
  assert(detailed);
  const auto& rbms = rb_group->get_rb_managers();
  RBMSpaceTracker tracker(rbms);
  extent_callback->with_transaction_weak(
      "check_usage",
      CACHE_HINT_NOCACHE,
      [this, &tracker, &rbms, has_cold_tier](auto &t) {
    if (has_cold_tier) {
      return backref_manager.scan_mapped_space(
        t,
        [&tracker, &rbms](
          paddr_t paddr,
          paddr_t backref_key,
          extent_len_t len,
          extent_types_t type,
          laddr_t laddr)
      {
        for (auto rbm : rbms) {
          if (rbm->get_device_id() == paddr.get_device_id()) {
            if (is_backref_node(type)) {
              assert(laddr == L_ADDR_NULL);
              assert(backref_key.is_absolute_random_block()
                     || backref_key == P_ADDR_MIN);
              tracker.allocate(
                paddr,
                len);
            } else if (laddr == L_ADDR_NULL) {
              assert(backref_key == P_ADDR_NULL);
              tracker.release(
                paddr,
                len);
            } else {
              assert(backref_key == P_ADDR_NULL);
              tracker.allocate(
                paddr,
                len);
            }
          }
        }
      });
    } else {
      return lba_manager.scan_mapped_space(
        t,
        [&tracker, &rbms](
          paddr_t paddr,
          extent_len_t len,
          extent_types_t type,
          laddr_t laddr)
      {
        for (auto rbm : rbms) {
          if (rbm->get_device_id() == paddr.get_device_id()) {
            tracker.allocate(paddr, len);
          }
        }
      });
    }
  }).unsafe_get();
  return equals(tracker);
}

bool RBMCleaner::equals(const RBMSpaceTracker &_other) const
{
  LOG_PREFIX(RBMSpaceTracker::equals);
  const auto &other = static_cast<const RBMSpaceTracker&>(_other);
  auto rbs = rb_group->get_rb_managers();
  //TODO: multiple rbm allocator
  auto rbm = rbs[0];
  assert(rbm);

  if (rbm->get_device()->get_available_size() / rbm->get_block_size()
      != other.block_usage.size()) {
    assert(0 == "block counts should match");
    return false;
  }
  bool all_match = true;
  for (auto i = other.block_usage.begin();
       i != other.block_usage.end(); ++i) {
    if (i->first < rbm->get_start().as_blk_paddr().get_device_off()) {
      continue;
    }
    auto addr = i->first;
    auto state = rbm->get_extent_state(
      convert_abs_addr_to_paddr(addr, rbm->get_device_id()),
      rbm->get_block_size());
    if ((i->second.used && state == rbm_extent_state_t::ALLOCATED) ||
	(!i->second.used && (state == rbm_extent_state_t::FREE ||
                         state == rbm_extent_state_t::RESERVED))) {
      // pass
    } else {
      all_match = false;
      ERROR("block addr {} mismatch other used: {}",
	    addr, i->second.used);
    }
  }
  return all_match;
}

void RBMCleaner::register_metrics()
{
  namespace sm = seastar::metrics;

  std::string prefix;
  if (is_cold) {
    prefix.append("cold_");
  }
  prefix.append("rbm_cleaner");

  metrics.add_group(prefix, {
    sm::make_counter("total_bytes",
		     [this] { return get_total_bytes(); },
		     sm::description("the size of the space"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("available_bytes",
		     [this] { return get_total_bytes() - get_journal_bytes() - get_used_bytes(); },
		     sm::description("the size of the space is available"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter("used_bytes",
		     [this] { return get_used_bytes(); },
		     sm::description("the size of the space occupied by live extents"),
         {sm::label_instance("shard_store_index", std::to_string(store_index))})
  });
}

}
