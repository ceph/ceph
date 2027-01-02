// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@ibm.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "sweeper.hpp"

#include "constants.hpp"
#include "fdb_latency.hpp"
#include "gc_value.hpp"
#include "keys.hpp"
#include "multipart_value.hpp"
#include "object_value.hpp"
#include "ref_tag.hpp"

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <iostream>
#include <limits>
#include <thread>

namespace kvrgw {

Sweeper::Sweeper(KvStore &store, std::atomic<bool> &stop_flag, int interval_sec,
                 int min_age_sec)
    : store_(store), stop_flag_(stop_flag), interval_sec_(interval_sec),
      min_age_sec_(min_age_sec)
{
}

void Sweeper::run()
{
  while (!stop_flag_) {
    sweep_once();
    for (int i = 0; i < interval_sec_ * 10 && !stop_flag_; ++i) {
      sleep_for_msec(100);
    }
  }
}

// Computes the exclusive upper bound of a prefix scan: the smallest key
// strictly greater than every key that starts with `prefix`.
std::string Sweeper::compute_exclusive_end(std::string_view prefix)
{
  std::string out(prefix);
  while (!out.empty()) {
    const unsigned char last = static_cast<unsigned char>(out.back());
    if (last < 0xFF) {
      out.back() = static_cast<char>(last + 1);
      return out;
    }
    out.pop_back();
  }
  return std::string("\xFF", 1);
}

// One pass over the pending range of the (fixed) shard. Each lane
// [P][sc][sid][lane] holds all three P: types ordered by age (timestamp right
// after the lane byte), so only the aged rows [P][sc][sid][lane] ..
// [P][sc][sid][lane][cutoff) are read; young rows are never touched and there
// is no per-bucket scan.
void Sweeper::sweep_once()
{
  // A row is aged when now - ts >= min_age_sec_, i.e. ts < cutoff.
  const int64_t cutoff64 = now_unix() - min_age_sec_ + 1;
  if (cutoff64 <= 0) {
    return;  // nothing can be old enough yet
  }
  const uint32_t cutoff = static_cast<uint32_t>(
      std::min<int64_t>(cutoff64, std::numeric_limits<uint32_t>::max()));

  for (uint32_t lane = 0; lane < lanes_p() && !stop_flag_; ++lane) {
    KeyBuf begin, end;
    make_p_lane_range(static_cast<uint8_t>(lane), cutoff, begin, end);
    sweep_range(begin.view(), end.view());
  }
}

// Scans [begin, end) of one lane in pages and promotes aged-out entries to
// the G: (GC) namespace. Dispatches each row on the type byte: P:G (group),
// P:M (multipart cleanup) or P:O (single object).
void Sweeper::sweep_range(std::string_view begin, std::string_view end)
{
  std::string pos(begin);
  bool exclusive = false;
  while (!stop_flag_) {
    // A new transaction per page (a scan transaction is short-lived).
    auto scan_tr = store_.begin_transaction();
    if (!scan_tr) {
      return;
    }
    // FdbRangeHolder owns the underlying FdbFuture (not scan_tr), so the
    // key/value views below remain valid for the lifetime of `holder`,
    // independent of scan_tr's state — safe to use across this entire loop
    // even though each iteration opens its own separate transaction for the
    // actual mutation/commit.
    FdbRangeHolder holder((*scan_tr)->kv_async_get_range_holder(
        pos, exclusive, end, kSweeperMaxKeys));
    if (holder.wait() || holder.count() == 0) {
      return;
    }
    const bool more = holder.more();
    std::string next_pos(holder.back().key);
    const int64_t now = now_unix();

    for (const auto &[key, value] : holder) {
      // Type byte of [ns][sc 2B][sid 2B][lane][ts 4B][type] (offset 10).
      if (key.size() <= offsetof(KeyHeaderPOGroup, cat)) {
        continue;
      }
      switch (key[offsetof(KeyHeaderPOGroup, cat)]) {
        case kOpTypeGroup:
          process_group_po_entry(key, value, now);
          break;
        case kCategoryMultipart:
          process_pm_entry(key, value, now);
          break;
        case kOpTypeObject:
          process_po_entry(key, value, now);
          break;
        default:
          break;
      }
    }

    if (!more) {
      return;
    }
    // Rows left in place (still alive, failed commit, ...) are skipped by
    // resuming after the last key of this page.
    pos = std::move(next_pos);
    exclusive = true;
  }
}

// Handles one single P:O row. The value's mtime is checked as a backstop
// (clock skew between RGWs shifts the key timestamp the same way). No-op if
// `key` doesn't match the P:O pattern.
void Sweeper::process_po_entry(std::string_view key, std::string_view value,
                               int64_t now)
{
  const auto parts = parse_po_key(key);
  if (!parts) {
    return;
  }
  const auto po_entry = parse_po_value_view(value);
  if (!po_entry) {
    return;
  }
  if (now - po_entry->gc.mtime < min_age_sec_) {
    return;
  }
  // TBD - move up-to kMaxBatchSize entries into a single Group GC
  auto tr = store_.begin_transaction();
  if (!tr) {
    return;
  }
  if (move_po_to_go(**tr, key, *parts, po_entry->gc, po_entry->object_name) != 0) {
    return;
  }
  if (fdb_error_t err = (*tr)->commit()) {
    std::cerr << "sweeper: commit failed: "
              << fdb_get_error(err) << std::endl;
  }
}

// Handles one P:M row — the Sweeper-driven multipart cleanup entry (see
// plans/fixing_agent_mess.md Section 4). No-op if `key` doesn't match the
// P:M pattern.
void Sweeper::process_pm_entry(std::string_view key, std::string_view value,
                                int64_t now)
{
  const auto parts = parse_pm_key(key);
  if (!parts) {
    return;
  }
  // P:M shares G:M's value layout; it only ever holds DEEP or MIXED.
  auto pm = parse_gm_value(value);
  if (!pm || pm->mode == GM_MODE_FREE_PARTS) {
    return;
  }
  if (now - static_cast<int64_t>(pm->mtime) < min_age_sec_) {
    return;
  }

  const std::string_view rt_view = parts->ref_tag.view();

  // Past the timeout: RangeScan S:U by ref_tag. COMMITTED rows are left
  // untouched here -- they're destined for the keep-list handoff below.
  // Each remaining PENDING row resolves one of two ways: either its owner
  // eventually reaches its own Phase 3 and self-migrates it to GC (head
  // already deleted, so Phase 3 finds no head and does the delete-S:U-
  // write-G:U itself), or, if the owner never returns, this force-cleans
  // it the same way. Both paths converge on the identical outcome, race-
  // safe via FDB's own conflict detection -- whichever commits first wins,
  // the other no-ops. No new PENDING row can appear at this point (the
  // S:M head is already gone), so a single pass here is enough to clear
  // the range.
  KeyBuf prefix_buf;
  make_u_prefix(parts->bucket_id, rt_view, prefix_buf);
  const std::string scan_end = compute_exclusive_end(prefix_buf.view());

  std::string scan_pos(prefix_buf.view());
  bool exclusive = false;
  for (;;) {
    auto scan_tr = store_.begin_transaction();
    if (!scan_tr) {
      return;
    }
    FdbRangeHolder holder((*scan_tr)->kv_async_get_range_holder(
        scan_pos, exclusive, scan_end, kSweeperMaxKeys));
    if (holder.wait()) {
      return;
    }
    if (holder.count() == 0) {
      break;
    }
    exclusive = true;
    const bool more = holder.more();
    std::string next_pos(holder.back().key);

    for (const auto &[row_key, row_value] : holder) {
      auto u_parts = parse_u_key(row_key);
      if (!u_parts) {
        continue;
      }
      auto pv = parse_m_part_value(row_value);
      if (!pv || pv->state != M_PART_PENDING) {
        continue;  // COMMITTED (or unparsable) -- leave untouched
      }
      auto tr = store_.begin_transaction();
      if (!tr) {
        continue;
      }
      KeyBuf gu_key;
      make_gu_key(parts->bucket_id, rt_view, u_parts->part_number,
                 u_parts->generation, gu_key);
      const GuEntry entry{u_parts->part_number, u_parts->generation};
      GuValueBuf gu_buf;
      make_gu_value(gu_buf, &entry, 1, pv->size);
      (*tr)->kv_put(gu_key.view(), gu_buf.view());
      (*tr)->kv_del(row_key);
      if (fdb_error_t err = (*tr)->commit()) {
        // Best-effort -- a conflict here just means the owner's own
        // Phase 3 won the race (row already gone); any other failure is
        // retried on the next sweep cycle.
        (void)err;
      }
    }

    if (!more) {
      break;
    }
    scan_pos.assign(next_pos);
  }

  // Range is now clear of PENDING rows -- hand off the committed portion
  // to GC and delete P:M.
  KeyBuf gm_key;
  make_gm_key(parts->bucket_id, rt_view, gm_key);
  auto tr = store_.begin_transaction();
  if (!tr) {
    return;
  }
  // P:M and G:M share one value layout (gm_value.hpp), so the pending
  // entry's bytes are written under the G:M key unchanged.
  (*tr)->kv_put(gm_key.view(), value);
  (*tr)->kv_del(key);
  if (fdb_error_t err = (*tr)->commit()) {
    std::cerr << "sweeper: P:M commit failed: "
              << fdb_get_error(err) << std::endl;
  }
}

// Handles one Group P:O row: checks liveness of each grouped entry via
// async S:O/R: reads, then promotes survivors to an individual G:O key or
// a grouped G:G key, or deletes the Group P:O key outright if nothing
// survived. No-op if `key` doesn't match the Group P:O pattern.
void Sweeper::process_group_po_entry(std::string_view key, std::string_view value,
                                      int64_t now)
{
  // Group P:O key: [ns='P'][sc 2B][sid 2B][lane 1B][ts 4B][cat='G']
  // [ref_tag_0 12B] = 23B
  if (!parse_group_po_key(key)) {
    return;
  }
  const auto group_val = parse_group_po_value_view(value);
  if (!group_val || group_val->count == 0) {
    return;
  }
  // Age check: mtime stored in first entry's GcDescriptor
  if (now - group_val->entries[0].gc.mtime < min_age_sec_) {
    return;
  }

  auto tr = store_.begin_transaction();
  if (!tr) {
    return;
  }

  // Issue async reads for each entry: S:O key and R: key
  struct EntryFutures {
    FdbFuture f_so;
    FdbFuture f_r;
  };
  EntryFutures futures[kMaxGroupPoSize];
  for (uint8_t i = 0; i < group_val->count; ++i) {
    const auto& entry = group_val->entries[i];
    KeyBuf so_key;
    make_object_key(entry.gc.chunk.get_bucket_id(), entry.object_name, so_key);
    futures[i].f_so = (*tr)->kv_async_get(so_key.view());
    KeyBuf r_key = make_r_key(entry.gc.chunk.ref_tag_view());
    futures[i].f_r = (*tr)->kv_async_get(r_key.view());
  }

  // Collect entries that need GC
  GcDescriptor gc_entries[kMaxGroupPoSize];
  uint8_t gc_count = 0;

  for (uint8_t i = 0; i < group_val->count; ++i) {
    const auto& entry = group_val->entries[i];

    FdbGetHolder so_holder(std::move(futures[i].f_so));
    if (so_holder.wait()) {
      continue; // FDB error — skip entry
    }
    if (so_holder.present()) {
      // S:O exists — check if ref_tag matches
      const auto* ovh = ovh_ptr(so_holder.value());
      if (ovh && ovh->ref_tag == entry.gc.chunk.get_ref_tag()) {
        continue; // still alive — skip
      }
    }

    FdbGetHolder r_holder(std::move(futures[i].f_r));
    if (r_holder.wait()) {
      continue; // FDB error — skip entry
    }
    if (r_holder.present()) {
      continue; // R: entry exists — shared object, skip
    }

    gc_entries[gc_count++] = entry.gc;
  }

  if (gc_count == 0) {
    // Nothing to GC — just delete the Group P:O key
    (*tr)->kv_del(key);
  } else if (gc_count == 1) {
    // Single entry: write individual G:O
    KeyBuf go_key;
    make_go_key(kShardCount, kShardId,
                gc_entries[0].chunk.get_bucket_id(),
                gc_entries[0].chunk.ref_tag_view(),
                gc_entries[0].object_size,
                go_key);
    GcValueHeader gc_hdr{};
    gc_hdr.chunk_type = CHUNK_STORAGE;
    GcValueBuf gc_buf;
    make_gc_value(gc_buf, gc_hdr, gc_entries[0]);
    (*tr)->kv_put(go_key.view(), gc_buf.view());
    (*tr)->kv_del(key);
  } else {
    // Multiple entries: write Group G:G
    const auto go_key = make_group_go_key(gc_entries[0].chunk.ref_tag_view());
    GroupGcValueBuf go_buf;
    make_group_gc_value(go_buf, gc_entries, gc_count);
    (*tr)->kv_put(go_key.view(), go_buf.view());
    (*tr)->kv_del(key);
  }

  if (fdb_error_t err = (*tr)->commit()) {
    std::cerr << "sweeper: group commit failed: "
              << fdb_get_error(err) << std::endl;
  }
}

} // namespace kvrgw
