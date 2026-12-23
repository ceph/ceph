// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "ECCommon.h"
#include "osd_perf_counters.h"

#include <algorithm>
#include <iostream>
#include <sstream>
#include <ranges>
#include <expected>
#include <fmt/ostream.h>

#include "ECInject.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpRead.h"
#include "common/debug.h"
#include "common/errno.h"
#include "crush/CrushWrapper.h"
#include "ECMsgTypes.h"
#include "PGLog.h"
#include "osd_tracer.h"

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#define DOUT_PREFIX_ARGS this
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

using std::dec;
using std::hex;
using std::less;
using std::list;
using std::make_pair;
using std::map;
using std::pair;
using std::ostream;
using std::set;
using std::string;
using std::unique_ptr;
using std::vector;

using ceph::bufferhash;
using ceph::bufferlist;
using ceph::bufferptr;
using ceph::ErasureCodeInterfaceRef;
using ceph::Formatter;

bool ECCommon::is_cross_zone(ECListener *parent,
                             const ECUtil::stripe_info_t &sinfo,
                             pg_shard_t peer)
{
  return sinfo.get_shard_zone(parent->whoami_shard().shard) !=
         sinfo.get_shard_zone(peer.shard);
}


static ostream &_prefix(std::ostream *_dout,
                        ECCommon::RMWPipeline const *rmw_pipeline) {
  return rmw_pipeline->get_parent()->gen_dbg_prefix(*_dout);
}

static ostream &_prefix(std::ostream *_dout,
                        ECCommon::ReadPipeline const *read_pipeline) {
  return read_pipeline->get_parent()->gen_dbg_prefix(*_dout);
}

static ostream &_prefix(std::ostream *_dout,
                        ECCommon::RecoveryBackend *pgb) {
  return pgb->get_parent()->gen_dbg_prefix(*_dout);
}

static ostream &_prefix(std::ostream *_dout,
                        struct ClientReadCompleter const *read_completer
  );

void ECCommon::ReadOp::dump(Formatter *f) const {
  f->dump_unsigned("tid", tid);
#ifndef WITH_CRIMSON
  if (op && op->get_req()) {
    f->dump_stream("op") << *(op->get_req());
  }
#endif
  f->dump_stream("to_read") << to_read;
  f->dump_stream("complete") << complete;
  f->dump_int("priority", priority);
  f->dump_stream("obj_to_source") << obj_to_source;
  f->dump_stream("source_to_obj") << source_to_obj;
  f->dump_stream("in_progress") << in_progress;
}

void ECCommon::RecoveryBackend::RecoveryOp::dump(Formatter *f) const {
  f->dump_stream("hoid") << hoid;
  f->dump_stream("v") << v;
  f->dump_stream("missing_on") << missing_on;
  f->dump_stream("missing_on_shards") << missing_on_shards;
  f->dump_stream("recovery_info") << recovery_info;
  f->dump_stream("recovery_progress") << recovery_progress;
  f->dump_stream("state") << tostr(state);
  f->dump_stream("waiting_on_pushes") << waiting_on_pushes;
}


void ECCommon::ReadPipeline::complete_read_op(ReadOp &&rop) {
  dout(20) << __func__ << " completing " << rop << dendl;
  auto req_iter = rop.to_read.begin();
  auto resiter = rop.complete.begin();
  ceph_assert(rop.to_read.size() == rop.complete.size());
  for (; req_iter != rop.to_read.end(); ++req_iter, ++resiter) {
    auto &hoid = req_iter->first;
    read_result_t &res = resiter->second;
    read_request_t &req = req_iter->second;
    rop.on_complete->finish_single_request(
      hoid, std::move(res), req);
  }
  ceph_assert(rop.on_complete);
  std::move(*rop.on_complete).finish(rop.priority);
  rop.on_complete = nullptr;

  // if the read op is over. clean all the data of this tid.
  for (auto &pg_shard: rop.in_progress) {
    shard_to_read_map[pg_shard].erase(rop.tid);
  }
  rop.in_progress.clear();
  tid_to_read_map.erase(rop.tid);
}

void ECCommon::ReadPipeline::on_change() {
  for (auto &rop: std::views::keys(tid_to_read_map)) {
    dout(10) << __func__ << ": cancelling " << rop << dendl;
  }
  tid_to_read_map.clear();
  shard_to_read_map.clear();
  in_progress_client_reads.clear();
}

std::pair<const shard_id_set, const shard_id_set>
ECCommon::ReadPipeline::get_readable_writable_shard_id_sets() {
  shard_id_set readable;
  shard_id_set writable;

  for (auto &&pg_shard: get_parent()->get_acting_shards()) {
    readable.insert(sinfo.get_rel_shard(pg_shard.shard));
  }

  for (auto shard: get_parent()->get_acting_recovery_backfill_shard_id_set()) {
    writable.insert(sinfo.get_rel_shard(shard));
  }
  return std::make_pair(std::move(readable), std::move(writable));
}

void ECCommon::ReadPipeline::get_all_avail_shards(
    const hobject_t &hoid,
    shard_id_set &have,
    shard_id_map<pg_shard_t> &shards,
    const bool for_recovery,
    int local_zone,
    bool allow_remote_zone,
    const std::optional<set<pg_shard_t>> &error_shards) {
  // get_parent()->get_acting_shards() (and the backfill/missing_loc
  // containers below) are ordered purely by OSD id, with no zone
  // weighting. To make sure a locally-available copy of a relative shard
  // is never displaced by a remote copy, the acting, backfill and
  // missing_loc candidates are considered in two passes: every local-zone
  // candidate first, and only then - and only when allow_remote_zone is
  // set - remote-zone candidates, to fill relative shards still missing.
  for (bool remote_pass : {false, true}) {
    if (remote_pass && !allow_remote_zone) {
      break;
    }
    for (auto &&pg_shard: get_parent()->get_acting_shards()) {
      const auto [rel_shard, zone] = sinfo.get_rel_shard_and_zone(pg_shard.shard);
      const bool is_local = zone == local_zone;
      if (remote_pass == is_local) {
        // First sub-pass only considers local-zone shards; second
        // sub-pass (remote_pass) only considers remote-zone ones.
        continue;
      }
      dout(10) << __func__ << ": checking acting " << pg_shard
               << " (rel_shard=" << rel_shard << ")" << dendl;
      const pg_missing_t &missing = get_parent()->get_shard_missing(pg_shard);
      if (error_shards && error_shards->contains(pg_shard)) {
        dout(10) << __func__ << ": skipping acting " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - in error_shards" << dendl;
        continue;
      }
#ifndef WITH_CRIMSON
      if (cct->_conf->bluestore_debug_inject_read_err &&
        ECInject::test_read_error1(ghobject_t(hoid, ghobject_t::NO_GEN, rel_shard))) {
        dout(0) << __func__ << " Error inject - Missing shard " << rel_shard << dendl;
        continue;
      }
#endif
      if (!missing.is_missing(hoid)) {
        if (have.contains(rel_shard)) {
          ceph_assert(allow_remote_zone);
          // With zones, multiple pg_shards can map to the same relative
          // shard. Skip if we already have this relative shard.
          dout(10) << __func__ << ": skipping acting " << pg_shard
                   << " (rel_shard=" << rel_shard << ") - already have this shard" << dendl;
          continue;
        }
        dout(10) << __func__ << ": adding acting " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - object not missing" << dendl;
        have.insert(rel_shard);
        ceph_assert(!shards.contains(rel_shard));
        shards.insert(rel_shard, pg_shard);
      } else {
        dout(10) << __func__ << ": skipping acting " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - object is missing" << dendl;
      }
    }

    // Once a shard has failed, every read may use a backfill target that has
    // the object already: it gets all writes of the object, as acting shards do.
    if (!for_recovery && !error_shards) {
      continue;
    }

    for (auto &&pg_shard: get_parent()->get_backfill_shards()) {
      if (error_shards && error_shards->contains(pg_shard)) {
        dout(10) << __func__ << ": skipping backfill " << pg_shard
                 << " - in error_shards" << dendl;
        continue;
      }
      const auto [rel_shard, zone] = sinfo.get_rel_shard_and_zone(pg_shard.shard);
      const bool is_local = zone == local_zone;
      if (remote_pass == is_local) {
        continue;
      }
      if (have.contains(rel_shard)) {
        ceph_assert(shards.contains(rel_shard));
        dout(10) << __func__ << ": skipping backfill " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - already have this shard" << dendl;
        continue;
      }
      dout(10) << __func__ << ": checking backfill " << pg_shard
               << " (rel_shard=" << rel_shard << ")" << dendl;
      ceph_assert(!shards.count(rel_shard));
      const pg_info_t &info = get_parent()->get_shard_info(pg_shard);
      if (hoid < info.last_backfill &&
        !get_parent()->get_shard_missing(pg_shard).is_missing(hoid)) {
        dout(10) << __func__ << ": adding backfill " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - hoid < last_backfill and not missing" << dendl;
        have.insert(rel_shard);
        shards.insert(rel_shard, pg_shard);
      } else {
        dout(10) << __func__ << ": skipping backfill " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - hoid=" << hoid
                 << " last_backfill=" << info.last_backfill
                 << " is_missing=" << get_parent()->get_shard_missing(pg_shard).is_missing(hoid) << dendl;
      }
    }

    // Only recovery can use the other OSDs: one of them can go down without
    // a new interval, and then filter_read_op() drops the read.
    if (!for_recovery) {
      continue;
    }

    auto miter = get_parent()->get_missing_loc_shards().find(hoid);
    if (miter == get_parent()->get_missing_loc_shards().end()) {
      continue;
    }
    for (auto &&pg_shard: miter->second) {

      dout(10) << __func__ << ": checking missing_loc " << pg_shard << dendl;
      if (const auto m = get_parent()->maybe_get_shard_missing(pg_shard)) {
        ceph_assert(!m->is_missing(hoid));
      }
      if (error_shards && error_shards->contains(pg_shard)) {
        dout(10) << __func__ << ": skipping missing_loc " << pg_shard
                 << " - in error_shards" << dendl;
        continue;
      }
      const auto [rel_shard, zone] = sinfo.get_rel_shard_and_zone(pg_shard.shard);
      const bool is_local = zone == local_zone;
      if (remote_pass == is_local) {
        continue;
      }
      if (have.contains(rel_shard)) {
        dout(10) << __func__ << ": skipping missing_loc " << pg_shard
                 << " (rel_shard=" << rel_shard << ") - already have this shard" << dendl;
        continue;
      }
      dout(10) << __func__ << ": adding missing_loc " << pg_shard
               << " (rel_shard=" << rel_shard << ")" << dendl;
      have.insert(rel_shard);
      shards.insert(rel_shard, pg_shard);
    }
  }
}

std::expected<std::tuple<shard_id_set, shard_id_map<pg_shard_t>, shard_id_set>, int>
ECCommon::ReadPipeline::select_shards_for_read(
    const hobject_t &hoid,
    const shard_id_set &want,
    bool for_recovery,
    bool allow_remote_zone,
    const std::optional<set<pg_shard_t>> &error_shards)
{
  shard_id_set have;
  shard_id_map<pg_shard_t> shards(sinfo.get_k_plus_m());
  auto zone = sinfo.get_shard_zone(get_parent()->whoami_shard().shard);
  get_all_avail_shards(hoid, have, shards, for_recovery, zone, allow_remote_zone, error_shards);

  shard_id_set need_set;

  int r = 0;
  auto kth_iter = want.find_nth(sinfo.get_k());
  if (kth_iter != want.end()) {
    // If we support partial reads, we are making the assumption that only
    // K shards need to be read to recover data.  We opt here for minimising
    // the number of reads over minimising the amount of parity calculations
    // that are needed.
    shard_id_set want_for_plugin = want;
    shard_id_t kth = *kth_iter;
    want_for_plugin.erase_range(kth, sinfo.get_k_plus_m() - (int)kth);
    r = ec_impl->minimum_to_decode(want_for_plugin, have, need_set);
  } else {
    r = ec_impl->minimum_to_decode(want, have, need_set);
  }

  if (r < 0) {
    dout(20) << "minimum_to_decode_failed r: " << r << " want: " << want
      << " have: " << have << " need: " << need_set << dendl;
    return std::unexpected(r);
  }

  return std::make_tuple(std::move(have), std::move(shards), std::move(need_set));
}

int ECCommon::ReadPipeline::  get_min_avail_to_read_shards(
    const hobject_t &hoid,
    bool for_recovery,
    bool do_redundant_reads,
    read_request_t &read_request,
    const std::optional<set<pg_shard_t>> &error_shards) {
  // Make sure we don't do redundant reads for recovery
  ceph_assert(!for_recovery || !do_redundant_reads);

  if (read_request.object_size == 0) {
    dout(10) << __func__ << " empty read" << dendl;
    return 0;
  }
  shard_id_set want;
  read_request.shard_want_to_read.populate_shard_id_set(want);

  // Try to get shards from local zone first, fall back to remote zone if
  // needed: also with one zone, as a pool that had more keeps their strays
  auto result = select_shards_for_read(hoid, want, for_recovery, false, error_shards);
  if (!result) {
    result = select_shards_for_read(hoid, want, for_recovery, true, error_shards);
  }
  if (!result) {
    return result.error();
  }

  // Extract the values from the expected result
  auto& [have, shards, need_set] = result.value();

  if (do_redundant_reads) {
    need_set.insert(have);
  }

  extent_set extra_extents;
  ECUtil::shard_extent_set_t read_mask(sinfo.get_k_plus_m());
  ECUtil::shard_extent_set_t zero_mask(sinfo.get_k_plus_m());

  sinfo.ro_size_to_read_mask(read_request.object_size, read_mask);
  sinfo.ro_size_to_zero_mask(read_request.object_size, zero_mask);

  /* First deal with missing shards */
  for (auto &&[shard, extent_set]: read_request.shard_want_to_read) {
    /* Work out what extra extents we need to read on each shard. If do
     * redundant reads is set, then we want to have the same reads on
     * every extent. Otherwise, we need to read every shard only if the
     * necessary shard is missing.
     * In some (recovery) scenarios, we can "want" a shard, but not "need" to
     * read it.  This typically happens when we do not have a data shard and the
     * recovery for this will read enough shards to also generate all the parity.
     *
     * Since parity shards are often larger than data shards, we must make sure
     * to read the extra bit!
     */
    if (!have.contains(shard) || do_redundant_reads ||
        (want.contains(shard) && !need_set.contains(shard))) {
      extra_extents.union_of(extent_set);
    }
  }

  read_request.zeros_for_decode.clear();
  for (auto &shard: need_set) {
    if (!have.contains(shard)) {
      continue;
    }
    shard_id_t shard_id(shard);
    extent_set extents = extra_extents;
    shard_read_t shard_read;
    shard_read.pg_shard = shards[shard_id];

    if (read_request.shard_want_to_read.contains(shard)) {
      extents.union_of(read_request.shard_want_to_read.at(shard));
    }

    extents.align(EC_ALIGN_SIZE);
    if (read_mask.contains(shard)) {
      shard_read.extents.intersection_of(extents, read_mask.at(shard));
    }

    if (zero_mask.contains(shard)) {
      extents.intersection_of(zero_mask.at(shard));

      /* Any remaining extents can be assumed ot be zeros... so record these. */
      if (!extents.empty()) {
        read_request.zeros_for_decode.emplace(shard, std::move(extents));
      }
    }

    if (!shard_read.extents.empty()) {
      read_request.shard_reads[shard_id] = std::move(shard_read);
    }
  }

  dout(20) << __func__ << " for_recovery: " << for_recovery
    << " do_redundant_reads: " << do_redundant_reads
    << " read_request: " << read_request
    << " error_shards: " << error_shards
    << dendl;
  return 0;
}


void ECCommon::ReadPipeline::get_min_want_to_read_shards(
    const ec_align_t &to_read,
    ECUtil::shard_extent_set_t &want_shard_reads) {
  sinfo.ro_range_to_shard_extent_set(to_read.offset, to_read.size,
                                     want_shard_reads);
  dout(20) << __func__ << ": to_read " << to_read
	   << " read_request " << want_shard_reads << dendl;
}

int ECCommon::ReadPipeline::get_remaining_shards(
    const hobject_t &hoid,
    read_result_t &read_result,
    read_request_t &read_request,
    const bool for_recovery,
    bool want_attrs,
    bool want_omap_header,
    bool want_omap_keys) {
  if (want_omap_header || want_omap_keys) {
    ceph_assert(get_parent()->get_pool().supports_omap());
  }
  
  set<pg_shard_t> error_shards;
  for (auto &shard: std::views::keys(read_result.errors)) {
    error_shards.insert(shard);
  }

  /* Fast reads have already asked for all shards, but not for the copies of
   * a shard on other OSDs. */
  const int r = get_min_avail_to_read_shards(
    hoid,
    for_recovery,
    false,
    read_request,
    error_shards);

  if (r) {
    dout(0) << __func__ << " not enough shards left to try for " << hoid
	    << " read result was " << read_result << dendl;
    return -EIO;
  }

  bool need_attr_request = want_attrs || want_omap_header || want_omap_keys;
  read_request.want_attrs = want_attrs;
  read_request.want_omap_header = want_omap_header;
  read_request.want_omap_keys = want_omap_keys;

  // Rather than repeating whole read, we can remove everything we already have.
  for (auto iter = read_request.shard_reads.begin();
       iter != read_request.shard_reads.end();) {
    auto &&[shard_id, shard_read] = *iter;
    bool do_erase = false;

    // Ignore where shard has not been read at all.
    if (read_result.processed_read_requests.contains(shard_id)) {
      shard_read.extents.subtract(
        read_result.processed_read_requests.at(shard_id));
      do_erase = shard_read.extents.empty();
    }

    if (do_erase) {
      iter = read_request.shard_reads.erase(iter);
    } else {
      if (need_attr_request && !sinfo.is_nonprimary_shard(shard_id)) {
        // We have a suitable candidate for attr requests.
        need_attr_request = false;
      }
      ++iter;
    }
  }

  if (need_attr_request) {
    int r = ensure_primary_shard_for_omap(hoid, read_request, for_recovery, error_shards);
    if (r != 0) {
      return r;
    }
  }

  if (read_request.shard_reads.empty()) {
    dout(0) << __func__ << " no shards to read for " << hoid 
            << " after filtering already-read extents" << dendl;
    return -EIO;
  }

  return 0;
}

int ECCommon::ReadPipeline::ensure_primary_shard_for_omap(
    const hobject_t &hoid,
    read_request_t &read_request,
    const bool for_recovery,
    const std::optional<std::set<pg_shard_t>> &error_shards) {
  
  if (!get_parent()->get_pool().supports_omap()) {
    return 0;
  }
  if (!read_request.want_omap_header && !read_request.want_omap_keys) {
    return 0;
  }

  // Check if there is already a suitable primary-capable shard in shard_reads
  for (auto &[shard_id, shard_read] : read_request.shard_reads) {
    if (!sinfo.is_nonprimary_shard(shard_id)) {
      // Found a primary-capable shard, verify it has clean omap
      if (for_recovery) {
        const pg_missing_t &missing = get_parent()->get_shard_missing(shard_read.pg_shard);
        auto miter = missing.get_items().find(hoid);
        if (miter != missing.get_items().end() && miter->second.clean_regions.omap_is_dirty()) {
          // This shard has dirty omap, keep looking
          continue;
        }
      }
      dout(20) << __func__ << ": existing shard " << shard_id
               << " can handle omap read for " << hoid << dendl;
      return 0;
    }
  }

  // No suitable shard exists in shard_reads, need to add one. Mirror the
  // local-zone-first, remote-zone-fallback pattern used by
  // select_shards_for_read()/get_min_avail_to_read_shards(): try the
  // primary's own zone first, and only if that has no primary-capable
  // shard with clean omap, retry allowing remote zones.
  const int local_zone = sinfo.get_shard_zone(get_parent()->whoami_shard().shard);
  for (bool allow_remote_zone : {false, true}) {
    shard_id_set have;
    shard_id_map<pg_shard_t> pg_shards(sinfo.get_k_plus_m());
    get_all_avail_shards(hoid, have, pg_shards, for_recovery, local_zone,
                          allow_remote_zone, error_shards);
    for (auto shard : have) {
      if (!sinfo.is_nonprimary_shard(shard)) {
        // Check if this shard has clean omap
        if (for_recovery) {
          const pg_missing_t &missing = get_parent()->get_shard_missing(pg_shards[shard]);
          auto miter = missing.get_items().find(hoid);
          if (miter != missing.get_items().end() && miter->second.clean_regions.omap_is_dirty()) {
            dout(20) << __func__ << ": skipping shard " << shard
                     << " for " << hoid << " due to dirty omap" << dendl;
            continue;
          }
        }

        // Found a suitable shard, add it to shard_reads
        shard_read_t shard_read;
        shard_read.pg_shard = pg_shards[shard];
        read_request.shard_reads.insert(shard, shard_read);
        dout(20) << __func__ << ": added shard " << shard
                 << " for omap read of " << hoid << dendl;
        return 0;
      }
    }
  }

  // No suitable shard found
  dout(0) << __func__ << " no primary-capable shard with clean omap available for "
          << hoid << dendl;
  return -EIO;
}

void ECCommon::ReadPipeline::start_read_op(
    const int priority,
    map<hobject_t, read_request_t> &to_read,
    const bool do_redundant_reads,
    const bool for_recovery,
    std::unique_ptr<ReadCompleter> on_complete) {
  ceph_tid_t tid = get_parent()->get_tid();
  ceph_assert(!tid_to_read_map.contains(tid));
  auto &op = tid_to_read_map.emplace(
    tid,
    ReadOp(
      priority,
      tid,
      do_redundant_reads,
      for_recovery,
      std::move(on_complete),
      std::move(to_read))).first->second;
  dout(10) << __func__ << ": starting " << op << dendl;
  if (op.op) {
#ifndef WITH_CRIMSON
    op.trace = op.op->pg_trace;
#endif
    op.trace.event("start ec read");
  }
  do_read_op(op);
}

void ECCommon::ReadPipeline::do_read_op(ReadOp &rop) {
  const int priority = rop.priority;
  const ceph_tid_t tid = rop.tid;
  bool reads_sent = false;

  dout(10) << __func__ << ": starting read " << rop << dendl;
  ceph_assert(!rop.to_read.empty());

  map<pg_shard_t, ECSubRead> messages;
  for (auto &&[hoid, read_request]: rop.to_read) {
    bool need_attrs = read_request.want_attrs;
    bool need_omap_header = read_request.want_omap_header;
    bool need_omap_keys = read_request.want_omap_keys;
    bool need_omap = need_omap_header || need_omap_keys;
    if (need_omap) {
      ceph_assert(get_parent()->get_pool().supports_omap());
    }

    for (auto &&[shard, shard_read]: read_request.shard_reads) {
      if (need_attrs && !sinfo.is_nonprimary_shard(shard)) {
        messages[shard_read.pg_shard].attrs_to_read.insert(hoid);
        reads_sent = true;
        need_attrs = false;
      }
      if (need_omap && !sinfo.is_nonprimary_shard(shard)) {
        if (need_omap_header) {
          messages[shard_read.pg_shard].omap_headers_to_read.insert(hoid);
          reads_sent = true;
        }
        if (need_omap_keys) {
          messages[shard_read.pg_shard].omap_read_from.insert(
            {hoid, {read_request.omap_read_from, read_request.omap_max_bytes}});
          reads_sent = true;
        }
        shard_read.omap_source = true;
        need_omap = false;
        need_omap_header = false;
        need_omap_keys = false;
      }
      // Sub-chunks are not supported, but replicas running older code
      // require a whole-chunk sub-chunk entry for every object read.
      static const std::vector default_sub_chunk = {make_pair(0, 1)};
      messages[shard_read.pg_shard].subchunks[hoid] = default_sub_chunk;
      rop.obj_to_source[hoid].insert(shard_read.pg_shard);
      rop.source_to_obj[shard_read.pg_shard].insert(hoid);
    }
    for (auto &[_, shard_read]: read_request.shard_reads) {
      rop.debug_log.emplace_back(ECUtil::READ_REQUEST, shard_read.pg_shard,
                                   shard_read.extents);
      for (auto &[start, len]: shard_read.extents) {
        messages[shard_read.pg_shard].to_read[hoid].emplace_back(
          boost::make_tuple(start, len, read_request.flags));
        reads_sent = true;
      }
    }
    ceph_assert(!need_attrs);
    ceph_assert(!need_omap);
    ceph_assert(!need_omap_header);
    ceph_assert(!need_omap_keys);
  }
  ceph_assert(reads_sent);

#ifdef WITH_CRIMSON
  const bool read_own_shard_now = true;
#else
  // All shards must do the read before the writes that go out after it. The
  // primary does its own part of a write at once, see cache_ready(), so a
  // message to itself would be too late.
  const bool read_own_shard_now = std::ranges::any_of(
    rop.to_read, [](const auto &r) { return r.second.overlaps_writes; });
#endif
  std::optional<ECSubRead> local_read_op;
  std::vector<std::pair<int, Message*>> m;
  m.reserve(messages.size());
  // Matches default_sub_chunk above: every read is of whole chunks.
  std::pair<int, int> subchunk_info(1, sinfo.get_chunk_size());
  for (auto &&[pg_shard, read]: messages) {
    rop.in_progress.insert(pg_shard);
    shard_to_read_map[pg_shard].insert(rop.tid);
    read.tid = tid;
    if (read_own_shard_now && pg_shard == get_parent()->whoami_shard()) {
      local_read_op = std::move(read);
      continue;
    }
    auto *msg = new MOSDECSubOpRead;
    msg->set_priority(priority);
    msg->pgid = spg_t(get_info().pgid.pgid, pg_shard.shard);
    msg->map_epoch = get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_interval_start_epoch();
    msg->op = read;
    msg->op.from = get_parent()->whoami_shard();
    msg->op.tid = tid;
    if (rop.trace) {
      // initialize a child span for this shard
      msg->trace.init("ec sub read", nullptr, &rop.trace);
      msg->trace.keyval("shard", pg_shard.shard.id);
    }
    msg->compute_cost(cct, subchunk_info);
    if (is_cross_zone(get_parent(), sinfo, pg_shard)) {
      uint64_t requested = 0;
      for (const auto &[hoid, extents] : read.to_read) {
        for (const auto &extent : extents) {
          requested += extent.get<1>();
        }
      }
      get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_read_ops);
      get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_read_sent_bytes,
                                      requested);
      rop.cross_zone_read_dispatch_time[pg_shard] = ceph_clock_now();
    }
    m.push_back(std::make_pair(pg_shard.osd, msg));
    dout(10) << __func__ << ": will send msg " << *msg
             << " to osd." << pg_shard.osd << dendl;
  }
  if (!m.empty()) {
    get_parent()->send_message_osd_cluster(m, get_osdmap_epoch());
  }

  dout(10) << __func__ << ": started " << rop << dendl;

  if (local_read_op) {
    dout(10) << __func__ << ": doing local read for " << rop << dendl;
    handle_sub_read_n_reply(
      get_parent()->whoami_shard(),
      *local_read_op,
      rop.trace);
  }
}

void ECCommon::ReadPipeline::get_want_to_read_shards(
    const list<ec_align_t> &to_read,
    ECUtil::shard_extent_set_t &want_shard_reads) {
  if (sinfo.supports_partial_reads()) {
    // Optimised.
    for (const auto &single_region: to_read) {
      get_min_want_to_read_shards(single_region, want_shard_reads);
    }
    return;
  }

  // Non-optimised version.
  for (const shard_id_t shard: sinfo.get_data_shards()) {
    for (auto &&read: to_read) {
      auto &&[offset, len] = sinfo.chunk_aligned_ro_range_to_shard_ro_range(
        read.offset, read.size);
      want_shard_reads[shard].union_insert(offset, len);
    }
  }
}

void ECCommon::ReadPipeline::get_want_to_read_all_shards(
    const list<ec_align_t> &to_read,
    ECUtil::shard_extent_set_t &want_shard_reads)
{
  for (const auto &single_region: to_read) {
    sinfo.ro_range_to_shard_extent_set_with_parity(single_region.offset,
                                                   single_region.size,
                                                   want_shard_reads);
  }
  dout(20) << __func__ << ": to_read " << to_read
  << " read_request " << want_shard_reads << dendl;
}

/**
 * Create a buffer containing both the ordered data and parity shards
 *
 * @param buffers_read shard_extent_map_t of shard indexes and their corresponding extent maps
 * @param read ec_align_t Read size and offset for rados object
 * @param outbl Pointer to output buffer
 */
void ECCommon::ReadPipeline::create_parity_read_buffer(
  ECUtil::shard_extent_map_t buffers_read,
  ec_align_t read,
  bufferlist *outbl)
{
  bufferlist data, parity;
  data = buffers_read.get_ro_buffer(read.offset, read.size);

  for (raw_shard_id_t raw_shard(sinfo.get_k());
       raw_shard < sinfo.get_k_plus_m(); ++raw_shard) {
    shard_id_t shard = sinfo.get_shard(raw_shard);
    buffers_read.get_shard_first_buffer(shard, parity);
  }

  outbl->append(data);
  outbl->append(parity);
}

struct ClientReadCompleter final : ECCommon::ReadCompleter {
  ClientReadCompleter(ECCommon::ReadPipeline &read_pipeline,
                      ECCommon::ClientAsyncReadStatus *status
    )
    : read_pipeline(read_pipeline),
      status(status) {}

  void finish_single_request(
      const hobject_t &hoid,
      ECCommon::read_result_t &&res,
      ECCommon::read_request_t &req) override {
#ifndef WITH_CRIMSON
    auto *cct = read_pipeline.cct;
#endif
    dout(20) << __func__ << " completing hoid=" << hoid
             << " res=" << res << " req=" << req << dendl;
    extent_map result;
    if (res.r == 0) {
      ceph_assert(res.errors.empty());
      dout(30) << __func__ << ": before decode: "
               << res.buffers_read.debug_string(2048, 0)
               << dendl;
      /* Decode any missing buffers */
      res.buffers_read.add_zero_padding_for_decode(req.zeros_for_decode);
      int r = res.buffers_read.decode(read_pipeline.ec_impl,
                                  req.shard_want_to_read,
                                  req.object_size,
                                  read_pipeline.get_parent()->get_dpp());
      if (r != 0) {
        // The shards have less data than an object of this size should have.
        derr << __func__ << " cannot decode " << hoid << " with size "
             << req.object_size << ": " << r << dendl;
        res.r = -EIO;
      }
      dout(30) << __func__ << ": after decode: "
               << res.buffers_read.debug_string(2048, 0)
               << dendl;
    }
    if (res.r == 0) {
      for (auto &&read: req.to_read) {
        // Return a buffer containing both data and parity
        // if the parity read inject is set
#ifndef WITH_CRIMSON
        if (cct->_conf->bluestore_debug_inject_read_err &&
            ECInject::test_parity_read(hoid)) {
          bufferlist data_and_parity;
          read_pipeline.create_parity_read_buffer(res.buffers_read, read, &data_and_parity);
          result.insert(read.offset, data_and_parity.length(), data_and_parity);
        } else
#endif
        {
          bufferlist bl = res.buffers_read.get_ro_buffer(read.offset, read.size);
          if (bl.length() != read.size) {
            // A shard that has a part of what it was asked for needs no
            // decoding, but its data is not complete either.
            derr << __func__ << " got " << bl.length() << " of " << read.size
                 << " bytes at " << read.offset << " of " << hoid
                 << " with size " << req.object_size << dendl;
            result.clear();
            res.r = -EIO;
            break;
          }
          result.insert(read.offset, read.size, std::move(bl));
        }
      }
    }
    dout(20) << __func__ << " calling complete_object with result="
             << result << dendl;
    status->complete_object(hoid, res.r, std::move(result),
                            std::move(res.buffers_read));
    read_pipeline.kick_reads();
  }

  void finish(int priority) && override {
    // NOP
  }

  ECCommon::ReadPipeline &read_pipeline;
  ECCommon::ClientAsyncReadStatus *status;
};

static ostream &_prefix(std::ostream *_dout,
                        ClientReadCompleter const *read_completer) {
  return _prefix(_dout, &read_completer->read_pipeline);
}

void ECCommon::ReadPipeline::objects_read_and_reconstruct(
    const map<hobject_t, std::list<ec_align_t>> &reads,
    const bool fast_read,
    const uint64_t object_size,
    GenContextURef<ec_extents_t&&> &&func) {
  in_progress_client_reads.emplace_back(reads.size(), std::move(func));
  if (!reads.size()) {
    kick_reads();
    return;
  }

  map<hobject_t, read_request_t> for_read_op;
  for (auto &&[hoid, to_read_asked]: reads) {
    // As a store read: nothing past the end of the object. The shard reads
    // and the zero padding for decode stop there (read_mask, zero_mask),
    // so the pipeline could not return more than this.
    std::list<ec_align_t> to_read;
    for (const auto &read: to_read_asked) {
      if (read.offset < object_size && read.size > 0) {
        to_read.emplace_back(ec_align_t{
          read.offset, std::min(read.size, object_size - read.offset),
          read.flags});
      }
    }
    if (to_read.empty()) {
      dout(20) << __func__ << ": nothing to read for " << hoid
               << " below object_size " << object_size << dendl;
      in_progress_client_reads.back().complete_object(
        hoid, 0, extent_map(), ECUtil::shard_extent_map_t(&sinfo));
      continue;
    }
    ECUtil::shard_extent_set_t want_shard_reads(sinfo.get_k_plus_m());
#ifndef WITH_CRIMSON
    if (cct->_conf->bluestore_debug_inject_read_err &&
        ECInject::test_parity_read(hoid)) {
      get_want_to_read_all_shards(to_read, want_shard_reads);
    } else
#endif
    {
      get_want_to_read_shards(to_read, want_shard_reads);
    }

    read_request_t read_request(
      to_read, want_shard_reads, WantAttrs::No, WantOmapHeader::No,
      WantOmapKeys::No, "", 0, object_size
    );
    const int r = get_min_avail_to_read_shards(
      hoid,
      false,
      fast_read,
      read_request);
    ceph_assert(r == 0);

    for_read_op.insert(make_pair(hoid, read_request));
  }
  if (for_read_op.empty()) {
    kick_reads();
    return;
  }

  start_read_op(
    CEPH_MSG_PRIO_DEFAULT,
    for_read_op,
    fast_read,
    false,
    std::make_unique<ClientReadCompleter>(
      *this, &(in_progress_client_reads.back())));
}

void ECCommon::ReadPipeline::objects_read_and_reconstruct_for_rmw(
    map<hobject_t, read_request_t> &&to_read,
    GenContextURef<ec_extents_t&&> &&func) {
  in_progress_client_reads.emplace_back(to_read.size(), std::move(func));
  if (!to_read.size()) {
    kick_reads();
    return;
  }

  map<hobject_t, read_request_t> for_read_op;
  for (auto &&[hoid, read_request]: to_read) {
    read_request.overlaps_writes = true;
    const int r =
        get_min_avail_to_read_shards(hoid, false, false, read_request);
    ceph_assert(r == 0);

    for_read_op.insert(make_pair(hoid, read_request));
  }

  start_read_op(
    CEPH_MSG_PRIO_DEFAULT,
    for_read_op, false, false,
    std::make_unique<ClientReadCompleter>(
      *this, &(in_progress_client_reads.back())));
}


int ECCommon::ReadPipeline::send_all_remaining_reads(
    const hobject_t &hoid,
    ReadOp &rop) {
  // (Note cuixf) If we need to read attrs and we read failed, try to read again.
  const bool want_attrs =
      rop.to_read.at(hoid).want_attrs &&
      (!rop.complete.at(hoid).attrs || rop.complete.at(hoid).attrs->empty());
  if (want_attrs) {
    dout(10) << __func__ << " want attrs again" << dendl;
  }

  // Check if we need to read omap_header again
  const bool want_omap_header =
      rop.to_read.at(hoid).want_omap_header &&
      !rop.complete.at(hoid).omap_header;
  if (want_omap_header) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    dout(10) << __func__ << " want omap_header again" << dendl;
  }

  // Check if we need to read omap_keys again
  const bool want_omap_keys =
      rop.to_read.at(hoid).want_omap_keys &&
      (!rop.complete.at(hoid).omap_entries || rop.complete.at(hoid).omap_entries->empty());
  if (want_omap_keys) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    dout(10) << __func__ << " want omap_keys again" << dendl;
  }

  read_request_t &read_request = rop.to_read.at(hoid);
  // reset the old shard reads, we are going to read them again.
  read_request.shard_reads.clear();
  read_result_t &read_result = rop.complete.at(hoid);
  if (read_request.overlaps_writes &&
      read_result.errors.size() > read_request.started_over_for) {
    // An earlier write of the object may have gone to the shards since they
    // answered. It does not change the extents that this read is for (see
    // do_not_read in the extent cache), but it can change the others, which
    // are read to decode a missing shard: data and parity from before and
    // after a write do not decode to anything useful. So do not keep the
    // answers, and ask all shards again except those that failed.
    read_request.started_over_for = read_result.errors.size();
    read_result.buffers_read.clear();
    read_result.processed_read_requests.clear();
  }
  return get_remaining_shards(hoid, read_result, read_request,
                              rop.for_recovery, want_attrs, want_omap_header,
                              want_omap_keys);
}

void ECCommon::ReadPipeline::kick_reads() {
  while (in_progress_client_reads.size() &&
         in_progress_client_reads.front().is_complete()) {
         in_progress_client_reads.front().run();
         in_progress_client_reads.pop_front();
  }
}

bool ec_align_t::operator==(const ec_align_t &other) const {
  return offset == other.offset && size == other.size && flags == other.flags;
}

bool ECCommon::shard_read_t::operator==(const shard_read_t &other) const {
  return extents == other.extents &&
      pg_shard == other.pg_shard &&
      omap_source == other.omap_source;
}

bool ECCommon::read_request_t::operator==(const read_request_t &other) const {
  return to_read == other.to_read &&
         flags == other.flags &&
         shard_want_to_read == other.shard_want_to_read &&
         shard_reads == other.shard_reads &&
         want_attrs == other.want_attrs &&
         want_omap_header == other.want_omap_header &&
         want_omap_keys == other.want_omap_keys &&
         omap_read_from == other.omap_read_from &&
         omap_max_bytes == other.omap_max_bytes;
}

void ECCommon::RMWPipeline::start_rmw(OpRef op) {
  dout(20) << __func__ << " op=" << *op << dendl;

  ceph_assert(!tid_to_op_map.contains(op->tid));
  tid_to_op_map[op->tid] = op;

  op->pending_cache_ops = op->plan.plans.size();
  waiting_commit.push_back(op);

  for (auto &plan: op->plan.plans) {
    ECExtentCache::OpRef cache_op = extent_cache.prepare(plan.hoid,
      plan.to_read,
      plan.will_write,
      plan.orig_size,
      plan.projected_size,
      plan.invalidates_cache,
      [op](ECExtentCache::OpRef const &cop)
      {
        op->cache_ready(cop->get_hoid(), cop->get_result());
      });
    op->cache_ops.emplace_back(std::move(cache_op));
  }
  extent_cache.execute(op->cache_ops);
}

/* Too few shards could be read to update the parity of oid. Do not complete
 * the read: writing without the data would corrupt the object. The ops that
 * wait for it, and every later write of the PG, stay until on_change() drops
 * them. See "Read errors" in the header.
 */
void ECCommon::RMWPipeline::read_failed(const hobject_t &oid, int err) {
  get_parent()->clog_error() << get_info().pgid
    << " needs a new interval: error " << cpp_strerror(err)
    << " reading " << oid << " to update its parity";
  derr << __func__ << " needs a new interval: error " << cpp_strerror(err)
       << " reading " << oid << " to update its parity" << dendl;
  start_checking_reads();
  if (!new_interval_requested) {
    new_interval_requested = true;
    get_parent()->request_new_interval();
  }
}

void ECCommon::RMWPipeline::start_checking_reads() {
  check_reads_until = ceph::coarse_mono_clock::now() +
    cct->_conf.get_val<std::chrono::seconds>("osd_ec_rmw_read_check_period");
}

bool ECCommon::RMWPipeline::check_reads(
    const ECTransaction::WritePlan &plan,
    std::function<void(int)> &&on_checked) {
  if (check_reads_until == ceph::coarse_mono_time::max()) {
    start_checking_reads();
  }
  map<hobject_t, read_request_t> reads;
  for (auto &&obj_plan: plan.plans) {
    if (obj_plan.to_read && !obj_plan.to_read->empty()) {
      reads.emplace(
        obj_plan.hoid,
        read_request_t(
          *obj_plan.to_read, WantAttrs::No, WantOmapHeader::No,
          WantOmapKeys::No, "", 0, obj_plan.orig_size));
    }
  }
  if (reads.empty()) {
    return false;
  }
  dout(10) << __func__ << " " << reads << dendl;
  objects_read_async_no_cache(
    std::move(reads),
    [this, on_checked = std::move(on_checked)](ec_extents_t &&results) {
      int r = 0;
      for (auto &&[oid, result]: results) {
        if (result.err) {
          dout(5) << "check_reads: error " << cpp_strerror(result.err)
                  << " reading " << oid << dendl;
          r = result.err;
        }
      }
      if (r) {
        start_checking_reads();
      }
      on_checked(r);
    });
  return true;
}

void ECCommon::RMWPipeline::cache_ready(Op &op) {
  get_parent()->apply_stats(
    op.hoid,
    op.delta_stats);

  // Construct each shard's transaction with the peer feature set so that
  // Transaction::write() can route page-aligned data into the aligned
  // bufferlist and ECSubWrite ships it first in the data segment; a
  // default-constructed transaction never takes the aligned format.
  shard_id_map<ObjectStore::Transaction> trans(sinfo.get_k_plus_m());
  for (auto &&shard : sinfo.zones_or(get_parent()->
           get_acting_recovery_backfill_shard_id_set())) {
    trans.emplace(shard, get_parent()->min_peer_features());
  }

  op.trace.event("start ec write");

  map<hobject_t, ECUtil::shard_extent_map_t> written;
  op.generate_transactions(
    ec_impl,
    get_parent()->get_info().pgid.pgid,
    sinfo,
    &written,
    &trans,
    get_parent()->get_dpp(),
    get_osdmap(),
    first_write_in_interval,
    ec_backend.ec_omap_journal);

  dout(20) << __func__ << ": written: " << written << ", op: " << op << dendl;

  ObjectStore::Transaction empty;
  bool should_write_local = false;
  ECSubWrite local_write_op;
  std::vector<std::pair<int, Message*>> messages;
  messages.reserve(get_parent()->get_acting_recovery_backfill_shards().size());
  set<pg_shard_t> backfill_shards = get_parent()->get_backfill_shards();
  std::optional<hobject_t> migration_watermark =
    op.consider_updating_migration_watermark(get_parent());

  for (auto &&pg_shard: get_parent()->get_acting_recovery_backfill_shards()) {
    // Use shard % (k+m) to get the relative shard for zone duplication
    shard_id_t abs_shard = pg_shard.shard;
    shard_id_t rel_shard = sinfo.get_rel_shard(abs_shard);

    // ECSubWrite's constructor always copies its Transaction argument (once),
    // deep-copying the transaction's std::map index structures -- that one
    // copy is unavoidable. For the common single-zone case (abs == rel) we
    // use a reference here so that is the only copy made. For multi-zone
    // pools abs != rel, so we first need our own copy to call remap_shard()
    // on; below, we avoid paying for that copy a second time by swapping it
    // into sop.t instead of also passing it through ECSubWrite's copying
    // constructor.
    std::optional<ObjectStore::Transaction> transaction_copy;
    ObjectStore::Transaction *transaction_ptr;
    if (abs_shard != rel_shard) {
      transaction_copy.emplace(trans.at(rel_shard));
      transaction_copy->remap_shard(abs_shard);
      transaction_ptr = &*transaction_copy;
    } else {
      transaction_ptr = &trans.at(rel_shard);
    }
    ObjectStore::Transaction &transaction = *transaction_ptr;
    if (transaction.empty()) {
      dout(20) << __func__ << " Transaction for osd." << pg_shard.osd << " shard " << pg_shard.shard << " is empty" << dendl;
    } else {
      // NOTE: All code between dout and dendl is executed conditionally on
      //       debug level.
      dout(20) << __func__ << " Transaction for osd." << pg_shard.osd << " shard " << pg_shard.shard << " contents ";
      Formatter *f = Formatter::create("json");
      f->open_object_section("t");
      transaction.dump(f);
      f->close_section();
      f->flush(*_dout);
      delete f;
      *_dout << dendl;
    }
    bool should_send = get_parent()->should_send_op(pg_shard, op.hoid);
    /* should_send being false indicates that a recovery is going on to this
     * object this makes it critical that the log on the non-primary shards is
     * complete:- We may need to update "missing" with the latest version.
     * As such we must never skip a transaction completely.  Note that if
     * should_send is false, then an empty transaction is sent.
     */
    /* Ask even when the op has to go to every shard: skip_transaction() also
     * keeps the record of which shards must be told to roll forward once the
     * cache is idle.
     */
    const bool skip = should_send &&
      op.skip_transaction(pending_roll_forward, pg_shard.shard, transaction);
    if (skip && !next_write_all_shards) {
      // Must be an empty transaction
      ceph_assert(transaction.empty());
      dout(20) << __func__ << " Skipping transaction for shard " << pg_shard.shard << dendl;
      continue;
    }
    if (skip && !op.log_entries.empty()) {
      /* next_write_all_shards: this shard has nothing to write, but it does get
       * the log entries, so it must be told to roll them forward too. An op
       * without log entries is the one that tells the shards to do so.
       */
      pending_roll_forward.insert(pg_shard.shard);
    }
    if (!should_send || transaction.empty()) {
      dout(20) << __func__ << " Sending empty transaction for shard " << pg_shard.shard << dendl;
    }
    op.pending_commits++;
    // A shard that is not complete has stats of its own, which count only
    // what it has
    const pg_info_t &stats_from =
        (backfill_shards.contains(pg_shard) &&
         (!should_send ||
          get_parent()->get_shard_info().at(pg_shard).is_incomplete()))
          ? get_parent()->get_shard_info().at(pg_shard)
          : get_info();
    const pg_stat_t &stats = stats_from.stats;

    // transaction_copy, when present, is a private, single-use local (it is
    // never read again after this point in this iteration) and trans.at()
    // for the abs_shard == rel_shard case is a live reference that may still
    // be read by other zones' iterations later in this same loop, so only
    // the former is safe to move from. Feed ECSubWrite's constructor the
    // cheap "empty" transaction in that case and swap the real content in
    // immediately after, instead of paying for a second copy of it.
    ECSubWrite sop(
      get_parent()->whoami_shard(),
      op.tid,
      op.reqid,
      op.hoid,
      stats,
      (should_send && !transaction_copy) ? transaction : empty,
      op.version,
      op.trim_to,
      op.pg_committed_to,
      op.log_entries,
      op.updated_hit_set_history,
      op.temp_added,
      op.temp_cleared,
      migration_watermark,
      !should_send);
    if (should_send && transaction_copy) {
      // Swap (not copy) the real content into sop.t now: transaction_copy
      // is never used again after this point.
      sop.t.swap(*transaction_copy);
    }
    // MOSDECSubOpWrite claims sop below
    const uint64_t sub_write_bytes = sop.t.get_num_bytes();

    ZTracer::Trace trace;
    if (op.trace) {
      // initialize a child span for this shard
      trace.init("ec sub write", nullptr, &op.trace);
      trace.keyval("shard", pg_shard.shard.id);
    }

    if (pg_shard == get_parent()->whoami_shard()) {
      should_write_local = true;
      local_write_op.claim(sop);
#ifndef WITH_CRIMSON
    } else if (cct->_conf->bluestore_debug_inject_read_err &&
      ECInject::test_write_error1(ghobject_t(op.hoid,
                                             ghobject_t::NO_GEN,
                                             pg_shard.shard))) {
      dout(0) << " Error inject - Dropping write message to shard " <<
          pg_shard.shard << dendl;
#endif
    } else {
      auto *r = new MOSDECSubOpWrite(sop);
      r->pgid = spg_t(get_parent()->primary_spg_t().pgid, pg_shard.shard);
      r->map_epoch = get_osdmap_epoch();
      r->min_epoch = get_parent()->get_interval_start_epoch();
      r->trace = trace;
      if (should_send && is_cross_zone(get_parent(), sinfo, pg_shard)) {
        get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_write_ops);
        get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_write_bytes,
                                        sub_write_bytes);
        op.cross_zone_write_dispatch_time[pg_shard] = ceph_clock_now();
      }
      messages.push_back(std::make_pair(pg_shard.osd, r));
    }
  }

  next_write_all_shards = false;

  if (!messages.empty()) {
    get_parent()->send_message_osd_cluster(messages, get_osdmap_epoch());
  }

  if (should_write_local) {
    handle_sub_write(
      get_parent()->whoami_shard(),
      op.client_op,
      local_write_op,
      op.trace);
  }


  for (auto &cop: op.cache_ops) {
    const hobject_t &oid = cop->get_hoid();
    if (written.contains(oid)) {
      extent_cache.write_done(cop, std::move(written.at(oid)));
    } else {
      extent_cache.write_done(cop, ECUtil::shard_extent_map_t(&sinfo));
    }
  }
}

struct ECDummyOp final : ECCommon::RMWPipeline::Op {
  ECDummyOp(ECCommon::RMWPipeline &rmw_pipeline)
    : Op(rmw_pipeline) {
  }

  void generate_transactions(
      ceph::ErasureCodeInterfaceRef &ec_impl,
      pg_t pgid,
      const ECUtil::stripe_info_t &sinfo,
      map<hobject_t, ECUtil::shard_extent_map_t> *written,
      shard_id_map<ObjectStore::Transaction> *transactions,
      DoutPrefixProvider *dpp,
      const OSDMapRef &osdmap,
      bool &first_write_in_interval,
      ECOmapJournal &ec_omap_journal
    ) override {
    // NOP, as -- in contrast to ECClassicalOp -- there is no
    // transaction involved
  }

  bool skip_transaction(
      std::set<shard_id_t> &pending_roll_forward,
      const shard_id_t shard,
      ceph::os::Transaction &transaction
    ) override {
    return !pending_roll_forward.erase(shard);
  }

  std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) override {
    return {};
  }
};

void ECCommon::RMWPipeline::try_finish_rmw() {
  while (waiting_commit.size() > 0) {
    OpRef op = waiting_commit.front();

    if (op->pending_commits != 0 || op->pending_cache_ops != 0) {
      return;
    }

    waiting_commit.pop_front();
    finish_rmw(op);
  }
}

void ECCommon::RMWPipeline::finish_rmw(OpRef const &op) {
  dout(20) << __func__ << " op=" << *op << dendl;

  if (op->on_all_commit) {
    dout(10) << __func__ << " Calling on_all_commit on " << *op << dendl;
    op->on_all_commit->complete(0);
    op->on_all_commit = nullptr;
    op->trace.event("ec write all committed");
  }

  if (op->pg_committed_to > completed_to)
    completed_to = op->pg_committed_to;
  if (op->version > committed_to)
    committed_to = op->version;

  op->cache_ops.clear();

  if (extent_cache.idle()) {
    if (op->version > get_parent()->get_log().get_can_rollback_to()) {
      dout(20) << __func__ << " cache idle " << op->version << dendl;
      // submit a dummy, transaction-empty op to kick the rollforward
      const auto tid = get_parent()->get_tid();
      const auto nop = std::make_shared<ECDummyOp>(*this);
      nop->hoid = op->hoid;
      nop->trim_to = op->trim_to;
      nop->pg_committed_to = op->version;
      nop->tid = tid;
      nop->reqid = op->reqid;
      nop->pending_cache_ops = 1;
      nop->pipeline = this;

      tid_to_op_map[tid] = nop;
      waiting_commit.push_back(nop);

      /* The cache is idle (we checked above) and this IO never blocks for reads
       * so we can skip the extent cache and immediately call the completion.
       */
      nop->cache_ready(nop->hoid, ECUtil::shard_extent_map_t(&sinfo));
    }
  }

  tid_to_op_map.erase(op->tid);
}

void ECCommon::RMWPipeline::on_change() {
  dout(10) << __func__ << dendl;

  completed_to = eversion_t();
  committed_to = eversion_t();
  extent_cache.on_change();
  tid_to_op_map.clear();
  waiting_commit.clear();
  next_write_all_shards = false;
  first_write_in_interval = true;
  if (new_interval_requested) {
    new_interval_requested = false;
    // The next write starts the time. If peering took longer than that, the
    // PG would otherwise end up here again and again.
    check_reads_until = ceph::coarse_mono_time::max();
  }
}

void ECCommon::RMWPipeline::on_change2() {
  extent_cache.on_change2();
}

void ECCommon::RMWPipeline::call_write_ordered(std::function<void(void)> &&cb) {
  extent_cache.add_on_write([this, cb = std::move(cb)] {
    // Not before: writes already queued would be sent first and use the flag.
    next_write_all_shards = true;
    cb();
  });
}

ECCommon::RecoveryBackend::RecoveryBackend(
  CephContext *cct,
  const coll_t &coll,
  ceph::ErasureCodeInterfaceRef ec_impl,
  const ECUtil::stripe_info_t &sinfo,
  ReadPipeline &read_pipeline,
  ECListener *parent)
  : cct(cct),
    coll(coll),
    ec_impl(std::move(ec_impl)),
    sinfo(sinfo),
    read_pipeline(read_pipeline),
    parent(parent) {}

void ECCommon::RecoveryBackend::_failed_push(const hobject_t &hoid,
                                             ECCommon::read_result_t &res) {
  dout(10) << __func__ << ": Read error " << hoid << " r="
	   << res.r << " errors=" << res.errors << dendl;
  dout(10) << __func__ << ": canceling recovery op for obj " << hoid
	   << dendl;
  ceph_assert(recovery_ops.count(hoid));
  eversion_t v = recovery_ops[hoid].v;
  recovery_ops.erase(hoid);

  set<pg_shard_t> fl;
  for (auto &&i: res.errors) {
    fl.insert(i.first);
  }
  get_parent()->on_failed_pull(fl, hoid, v);
}

void ECCommon::RecoveryBackend::handle_recovery_push(
  const PushOp &op,
  RecoveryMessages *m,
  bool is_repair) {
  if (get_parent()->check_failsafe_full()) {
    dout(10) << __func__ << " Out of space (failsafe) processing push request."
             << dendl;
    ceph_abort();
  }

  bool oneshot = op.before_progress.first
    && op.after_progress.data_complete && op.after_progress.omap_complete;
  ghobject_t tobj;
  if (oneshot) {
    tobj = ghobject_t(op.soid, ghobject_t::NO_GEN,
                      get_parent()->whoami_shard().shard);
  } else {
    tobj = ghobject_t(get_parent()->get_temp_recovery_object(op.soid,
                                                             op.version),
                      ghobject_t::NO_GEN,
                      get_parent()->whoami_shard().shard);
    if (op.before_progress.first) {
      dout(10) << __func__ << ": Adding oid "
	       << tobj.hobj << " in the temp collection" << dendl;
      add_temp_obj(tobj.hobj);
    }
  }

  if (op.before_progress.first) {
    m->t.remove(coll, tobj);
    m->t.touch(coll, tobj);
  }

  ceph_assert(op.data.length() == op.data_included.size());
  uint64_t tobj_size = 0;

  uint64_t cursor = 0;
  for (auto [off, len] : op.data_included) {
    bufferlist bl;
    if (len != op.data.length()) {
      bl.substr_of(op.data, cursor, len);
    } else {
      bl = op.data;
    }
    m->t.write(coll, tobj, off, len, bl);
    tobj_size = off + len;
    cursor += len;
  }

  if (op.before_progress.first) {
    ceph_assert(op.attrset.contains(OI_ATTR));
    m->t.setattrs(
      coll,
      tobj,
      op.attrset);
    if (get_parent()->get_pool().supports_omap() &&
        !sinfo.is_nonprimary_shard(get_parent()->whoami_shard().shard)) {
      dout(20) << __func__ << ": recovery_omap_clear tobj=" << tobj << dendl;
      m->t.omap_clear(
        coll,
        tobj);
      dout(20) << __func__ << ": recovery_omap_setheader tobj=" << tobj
              << " header_size=" << op.omap_header.length() << dendl;
      m->t.omap_setheader(
        coll,
        tobj,
        op.omap_header);
    }
  }

  if (!op.omap_entries.empty()) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    if (!sinfo.is_nonprimary_shard(get_parent()->whoami_shard().shard)) {
      m->t.omap_setkeys(
      coll,
      tobj,
      op.omap_entries);
    }
  }

  if (op.after_progress.data_complete && op.after_progress.omap_complete) {
    uint64_t shard_size = sinfo.object_size_to_shard_size(op.recovery_info.size,
      get_parent()->whoami_shard().shard);
    ceph_assert(shard_size >= tobj_size);
    if (shard_size != tobj_size) {
      m->t.truncate( coll, tobj, shard_size);
    }
  }

  if (op.after_progress.data_complete
    && op.after_progress.omap_complete && !oneshot) {
    dout(10) << __func__ << ": Removing oid "
	     << tobj.hobj << " from the temp collection" << dendl;
    clear_temp_obj(tobj.hobj);
    m->t.remove(coll, ghobject_t(
                  op.soid, ghobject_t::NO_GEN,
                  get_parent()->whoami_shard().shard));
    m->t.collection_move_rename(
      coll, tobj,
      coll, ghobject_t(
        op.soid, ghobject_t::NO_GEN, get_parent()->whoami_shard().shard));
  }
  if (op.after_progress.data_complete && op.after_progress.omap_complete) {
    if ((get_parent()->pgb_is_primary())) {
      ceph_assert(recovery_ops.count(op.soid));
      ceph_assert(recovery_ops[op.soid].obc);
      if (get_parent()->pg_is_repair() || is_repair)
        get_parent()->inc_osd_stat_repaired();
      get_parent()->on_local_recover(
        op.soid,
        op.recovery_info,
        recovery_ops[op.soid].obc,
        false,
        &m->t);
    } else {
      // If primary told us this is a repair, bump osd_stat_t::num_objects_repaired
      if (is_repair)
        get_parent()->inc_osd_stat_repaired();
      get_parent()->on_local_recover(
        op.soid,
        op.recovery_info,
        ObjectContextRef(),
        false,
        &m->t);
    }
  }
  m->push_replies[get_parent()->primary_shard()].push_back(PushReplyOp());
  m->push_replies[get_parent()->primary_shard()].back().soid = op.soid;
}

void ECCommon::RecoveryBackend::handle_recovery_push_reply(
    const PushReplyOp &op,
    pg_shard_t from,
    RecoveryMessages *m) {
  if (!recovery_ops.count(op.soid))
    return;
  RecoveryOp &rop = recovery_ops[op.soid];
  ceph_assert(rop.waiting_on_pushes.contains(from));
  rop.waiting_on_pushes.erase(from);

  if (rop.cross_zone_recovery_push_dispatch_time.contains(from)) {
    utime_t lat = ceph_clock_now() - rop.cross_zone_recovery_push_dispatch_time.at(from);
    get_parent()->get_perf_logger().tinc(l_osd_stretch_cross_zone_recovery_push_lat,
                                     lat);
    get_parent()->get_perf_logger().hinc(l_osd_stretch_cross_zone_recovery_push_lat_hist,
                                     lat.to_nsec(), 0);
  }

  continue_recovery_op(rop, m);
}

void ECCommon::RecoveryBackend::update_object_size_after_read(
    uint64_t size,
    read_result_t &res,
    read_request_t &req) {
  // We didn't know the size before, meaning the zero for decode calculations
  // will be off. Recalculate them!
  ECUtil::shard_extent_set_t zero_mask(sinfo.get_k_plus_m());
  sinfo.ro_size_to_zero_mask(size, zero_mask);
  ECUtil::shard_extent_set_t read_mask(sinfo.get_k_plus_m());
  sinfo.ro_size_to_read_mask(size, read_mask);
  extent_set superset = res.buffers_read.get_extent_superset();

  for (auto &&[shard, eset] : zero_mask) {
    eset.intersection_of(superset);
    if (!eset.empty() &&
        (res.zero_length_reads.contains(shard) ||
          res.buffers_read.contains(shard))) {
      req.zeros_for_decode[shard].insert(eset);
    }
  }

  /* Correct the shard_want_to_read, to make sure everything is within scope
   * of the newly found object size.
   */
  for (auto iter = req.shard_want_to_read.begin(); iter != req.shard_want_to_read.end();) {
    auto &&[shard, eset] = *iter;
    bool erase = false;

    if (read_mask.contains(shard)) {
      eset.intersection_of(read_mask.get(shard));
      erase = eset.empty();
    } else {
      erase = true;
    }

    /* Some shards may be empty */
    if (erase) {
      iter = req.shard_want_to_read.erase(iter);
    } else {
      ++iter;
    }
  }

  dout(20) << "Update want and zeros from read:size=" << size
           << " res=" << res
           << " req=" << req
           << dendl;
}

void ECCommon::RecoveryBackend::handle_recovery_read_complete(
    const hobject_t &hoid,
    read_result_t &&res,
    read_request_t &req,
    RecoveryMessages *m) {
  dout(10) << __func__ << ": returned " << hoid << " " << res << dendl;
  ceph_assert(recovery_ops.contains(hoid));
  RecoveryBackend::RecoveryOp &op = recovery_ops[hoid];

  if (res.attrs) {
    op.xattrs.swap(*(res.attrs));
    const auto empty_obc = !op.obc_current;
    maybe_load_obc(op.xattrs, op);
    op.obc_current = true;
#ifdef WITH_CRIMSON
    ceph_assert(hoid == op.hoid);
#endif
    if (empty_obc) {
      update_object_size_after_read(op.recovery_info.size, res, req);
      
      // Check if object has omap flag - if not, mark omap_complete
      if (get_parent()->get_pool().supports_omap()) {
        if (op.obc && !op.obc->obs.oi.is_omap()) {
          op.recovery_progress.omap_complete = true;
          dout(10) << __func__ << ": object " << hoid
                   << " has no omap flag, marking omap_complete" << dendl;
        }
      } else {
        ceph_assert(op.recovery_progress.omap_complete);
      }
    }
  }
  ceph_assert(op.xattrs.size());
  ceph_assert(op.obc);

  if (res.omap_header) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    op.omap_header = std::move(res.omap_header);
  }
  if (res.omap_entries) {
    ceph_assert(get_parent()->get_pool().supports_omap());
    if (!res.omap_entries->empty()) {
      op.recovery_progress.omap_recovered_to = res.omap_entries->rbegin()->first;
    }
    op.recovery_info.num_omap_keys += res.omap_entries->size();
    op.omap_entries = std::move(res.omap_entries);
  }
  if (res.omap_complete) {
    op.recovery_progress.omap_complete = true;
  }

  op.returned_data.emplace(std::move(res.buffers_read));
  uint64_t aligned_size = ECUtil::align_next(op.obc->obs.oi.size);

  dout(30) << __func__ << " before decode: oid=" << op.hoid << " EC_DEBUG_BUFFERS: "
         << op.returned_data->debug_string(2048, 0)
         << dendl;

  op.returned_data->add_zero_padding_for_decode(req.zeros_for_decode);
  int r = op.returned_data->decode(ec_impl, req.shard_want_to_read, aligned_size, get_parent()->get_dpp(), true);
  ceph_assert(r == 0);

  // Finally, we don't want to write any padding, so truncate the buffer
  // to remove it.
  op.returned_data->erase_after_ro_offset(aligned_size);

  dout(20) << __func__ << ": oid=" << op.hoid << dendl;
  dout(30) << __func__ << " after decode: oid=" << op.hoid << " EC_DEBUG_BUFFERS: "
           << op.returned_data->debug_string(2048, 0)
           << dendl;

  continue_recovery_op(op, m);
}


struct RecoveryReadCompleter : ECCommon::ReadCompleter {
  RecoveryReadCompleter(ECCommon::RecoveryBackend &backend)
    : backend(backend) {}

  void finish_single_request(
      const hobject_t &hoid,
      ECCommon::read_result_t &&res,
      ECCommon::read_request_t &req) override {
    // The op may have been cancelled (e.g. by pool-migration cleanup) while its
    // recovery read was in flight; both paths below assume the op still exists.
    if (!backend.recovery_ops.contains(hoid)) {
      return;
    }
    if (!(res.r == 0 && res.errors.empty())) {
      backend._failed_push(hoid, res);
      return;
    }
    ceph_assert(req.to_read.size() == 0);
    backend.handle_recovery_read_complete(
      hoid,
      std::move(res),
      req,
      &rm);
  }

  void finish(int priority) && override {
    backend.dispatch_recovery_messages(rm, priority);
  }

  ECCommon::RecoveryBackend &backend;
  RecoveryMessages rm;
};

void ECCommon::RecoveryBackend::dispatch_recovery_messages(
  RecoveryMessages &m, int priority) {
  for (map<pg_shard_t, vector<PushOp>>::iterator i = m.pushes.begin();
       i != m.pushes.end();
       m.pushes.erase(i++)) {
    MOSDPGPush *msg = new MOSDPGPush();
    msg->set_priority(priority);
    msg->map_epoch = get_parent()->pgb_get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_last_peering_reset_epoch();
    msg->from = get_parent()->whoami_shard();
    msg->pgid = spg_t(get_parent()->get_info().pgid.pgid, i->first.shard);
    msg->pushes.swap(i->second);
    msg->compute_cost(cct);
    msg->is_repair = get_parent()->pg_is_repair();
    get_parent()->send_message_osd_cluster(i->first.osd, msg, msg->map_epoch);
  }
  std::map<int, MOSDPGPushReply*> replies;
  for (map<pg_shard_t, vector<PushReplyOp>>::iterator i =
         m.push_replies.begin();
       i != m.push_replies.end();
       m.push_replies.erase(i++)) {
    MOSDPGPushReply *msg = new MOSDPGPushReply();
    msg->set_priority(priority);
    msg->map_epoch = get_parent()->pgb_get_osdmap_epoch();
    msg->min_epoch = get_parent()->get_last_peering_reset_epoch();
    msg->from = get_parent()->whoami_shard();
    msg->pgid = spg_t(get_parent()->get_info().pgid.pgid, i->first.shard);
    msg->replies.swap(i->second);
    msg->compute_cost(cct);
    replies.insert(std::pair(i->first.osd, msg));
  }

  if (!replies.empty()) {
    dout(20) << __func__ << " recovery_transactions=";
    Formatter *f = Formatter::create("json");
    f->open_object_section("t");
    m.t.dump(f);
    f->close_section();
    f->flush(*_dout);
    delete f;
    *_dout << dendl;
    commit_txn_send_replies(std::move(m.t), std::move(replies));
  }

  if (m.recovery_reads.empty())
    return;
  read_pipeline.start_read_op(
    priority,
    m.recovery_reads,
    false,
    true,
    std::make_unique<RecoveryReadCompleter>(*this));
}

void ECCommon::RecoveryBackend::continue_recovery_op(
  RecoveryBackend::RecoveryOp &op,
  RecoveryMessages *m) {
  dout(10) << __func__ << ": continuing " << op << dendl;
  using RecoveryOp = RecoveryBackend::RecoveryOp;
  while (1) {
    switch (op.state) {
    case RecoveryOp::IDLE: {
      ceph_assert(!op.recovery_progress.data_complete
                  || !op.recovery_progress.omap_complete);
      ECUtil::shard_extent_set_t want(sinfo.get_k_plus_m());

      op.state = RecoveryOp::READING;

      /* When beginning recovery, the OI may not be known. As such the object
       * size is not known. For the first read, attempt to read the default
       * size.  If this is larger than the object sizes, then the OSD will
       * return truncated reads.  If the object size is known, then attempt
       * correctly sized reads.
       */
      uint64_t available = get_recovery_chunk_size();
      uint64_t read_size = available;
      if (op.obc_current) {
        uint64_t aligned_size = ECUtil::align_next(op.obc->obs.oi.size);
        uint64_t read_to_end = 0;

        if (aligned_size > op.recovery_progress.data_recovered_to) {
          read_to_end = aligned_size - op.recovery_progress.data_recovered_to;
        }

        if (read_to_end < read_size) {
          read_size = read_to_end;
        }
      }
      sinfo.ro_range_to_shard_extent_set_with_parity(
        op.recovery_progress.data_recovered_to, read_size, want);

      op.recovery_progress.data_recovered_to += read_size;
      available -= read_size;

      shard_id_set missing_for_read = sinfo.zones_or(op.missing_on_shards);

      // We only need to recover shards that are missing.
      for (auto shard : shard_id_set::difference(sinfo.get_all_shards(), missing_for_read)) {
        want.erase(shard);
      }

      if (op.recovery_progress.first && op.obc_current) {
        op.xattrs = op.obc->attr_cache;
      }

      const auto want_attrs = (
#ifdef WITH_CRIMSON
        op.recovery_progress.first && op.xattrs.count(OI_ATTR) == 0
#else
        op.recovery_progress.first && !op.obc_current
#endif
      ) ? WantAttrs::Yes : WantAttrs::No;
      const auto want_omap_header = (op.recovery_progress.first && !op.recovery_progress.omap_complete)
                                      ? WantOmapHeader::Yes
                                      : WantOmapHeader::No;
      if (want_omap_header == WantOmapHeader::Yes) {
        ceph_assert(get_parent()->get_pool().supports_omap());
      }
      const auto want_omap_keys = !op.recovery_progress.omap_complete
                                    ? WantOmapKeys::Yes
                                    : WantOmapKeys::No;
      if (want_omap_keys == WantOmapKeys::Yes) {
        ceph_assert(get_parent()->get_pool().supports_omap());
      }
      const auto chunk_size = op.obc_current ? op.obc->obs.oi.size : get_recovery_chunk_size();
      read_request_t read_request(
        std::move(want),
        want_attrs,
        want_omap_header,
        want_omap_keys,
        op.recovery_progress.omap_recovered_to,
        available,
        chunk_size
      );

      int r = read_pipeline.get_min_avail_to_read_shards(
        op.hoid, true, false, read_request);

      if (r != 0) {
        // we must have lost a recovery source
#ifndef WITH_CRIMSON
        ceph_assert(!op.recovery_progress.first);
#else
        // Nor is it unexpected for the first chunk: crimson looks for the
        // sources before it waits for a recovery slot and the object lock.
#endif
        dout(10) << __func__ << ": canceling recovery op for obj " << op.hoid
                 << dendl;
        // in crimson
        get_parent()->cancel_pull(op.hoid);
        recovery_ops.erase(op.hoid);
        return;
      }
      int r2 = read_pipeline.ensure_primary_shard_for_omap(
        op.hoid, read_request, true, {});
      if (r2 != 0) {
        get_parent()->cancel_pull(op.hoid);
        recovery_ops.erase(op.hoid);
        return;
      }
      if (read_request.shard_reads.empty()) {
        ceph_assert(op.obc);
        /* This can happen for several reasons
         * - A zero-sized object.
         * - The missing shards have no data.
         * - The previous recovery did not need the last data shard. In this
         *   case, data_recovered_to may indicate that the last shard still
         *   needs recovery, when it does not.
         * We can just skip the read and fall through below.
         */
        dout(10) << __func__ << " No reads required " << op << dendl;
        // Create an empty read result and fall through.
        op.returned_data.emplace(&sinfo);
      } else {
        m->recovery_read(
          op.hoid,
          read_request);
        dout(10) << __func__ << ": IDLE return " << op << dendl;
        return;
      }
    }
      [[fallthrough]];
    case RecoveryOp::READING: {
      // read completed, start write
      ceph_assert(op.xattrs.size());
      ceph_assert(op.returned_data);
      dout(20) << __func__ << ": returned_data=" << op.returned_data << dendl;
      op.state = RecoveryOp::WRITING;
      ObjectRecoveryProgress after_progress = op.recovery_progress;
      after_progress.first = false;
      if (after_progress.data_recovered_to >= op.obc->obs.oi.size) {
        after_progress.data_complete = true;
      }

      for (auto &&pg_shard: op.missing_on) {
        m->pushes[pg_shard].push_back(PushOp());
        PushOp &pop = m->pushes[pg_shard].back();
        pop.soid = op.hoid;
        // For multi-zone EC, convert absolute shard to relative shard (shard % (k+m))
        shard_id_t rel_shard = sinfo.get_rel_shard(pg_shard.shard);
        pop.version = op.recovery_info.oi.get_version_for_shard(rel_shard);

        op.returned_data->get_sparse_buffer(rel_shard, pop.data, pop.data_included);
        ceph_assert(pop.data.length() == pop.data_included.size());
        if (is_cross_zone(get_parent(), sinfo, pg_shard)) {
          get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_recovery_push_ops);
          get_parent()->get_perf_logger().inc(l_osd_stretch_cross_zone_recovery_push_bytes,
                                          pop.data.length());
          op.cross_zone_recovery_push_dispatch_time[pg_shard] = ceph_clock_now();
        }
        dout(10) << __func__ << ": pop shard=" << pg_shard
                 << ", oid=" << pop.soid
                 << ", before_progress=" << op.recovery_progress
		 << ", after_progress=" << after_progress
		 << ", pop.data.length()=" << pop.data.length()
                 << ", pop.data_included=" << pop.data_included
		 << ", size=" << op.obc->obs.oi.size << dendl;

        if (op.recovery_progress.first) {
          if (sinfo.is_nonprimary_shard(pg_shard.shard)) {
            if (pop.version == op.recovery_info.oi.version) {
              dout(10) << __func__ << ": copy OI attr only" << dendl;
              pop.attrset[OI_ATTR] = op.xattrs[OI_ATTR];
            } else {
              // We are recovering a partial write - make sure we push the correct
              // version in the OI or a scrub error will occur.
              object_info_t oi(op.recovery_info.oi);
              oi.version = pop.version;
              std::erase_if(oi.shard_versions,
                [&oi](const auto& kv) { return kv.second >= oi.version; });
              dout(10) << __func__ << ": partial write OI attr: oi=" << oi << dendl;
              bufferlist bl;
              oi.encode(bl, get_osdmap()->get_features(
                CEPH_ENTITY_TYPE_OSD, nullptr));
              pop.attrset[OI_ATTR] = bl;
            }
          } else {
            dout(10) << __func__ << ": push all attrs (not nonprimary)" << dendl;
            pop.attrset = op.xattrs;
            if (op.omap_header) {
              ceph_assert(get_parent()->get_pool().supports_omap());
              pop.omap_header = *(op.omap_header);
            }
          }

          // Following an upgrade, or turning of overwrites, we can take this
          // opportunity to clean up hinfo.
          if (pop.attrset.contains(ECUtil::get_hinfo_key())) {
            pop.attrset.erase(ECUtil::get_hinfo_key());
          }
        }
        if (!sinfo.is_nonprimary_shard(pg_shard.shard) && op.omap_entries) {
          ceph_assert(get_parent()->get_pool().supports_omap());
          pop.omap_entries = *(op.omap_entries);
        }
        pop.recovery_info = op.recovery_info;
        pop.before_progress = op.recovery_progress;
        pop.after_progress = after_progress;
        if (pg_shard != get_parent()->primary_shard()) {
          // already in crimson -- junction point with PeeringState
          get_parent()->begin_peer_recover(
            pg_shard,
            op.hoid);
        }
      }
      op.returned_data.reset();
      op.waiting_on_pushes = op.missing_on;
      op.recovery_progress = after_progress;
      dout(10) << __func__ << ": READING return " << op << dendl;
      return;
    }
    case RecoveryOp::WRITING: {
      if (op.waiting_on_pushes.empty()) {
        if (op.recovery_progress.data_complete &&
            op.recovery_progress.omap_complete) {
          op.state = RecoveryOp::COMPLETE;
          for (set<pg_shard_t>::iterator i = op.missing_on.begin();
               i != op.missing_on.end();
               ++i) {
            if (*i != get_parent()->primary_shard()) {
              dout(10) << __func__ << ": on_peer_recover on " << *i
		       << ", obj " << op.hoid << dendl;
              get_parent()->on_peer_recover(
                *i,
                op.hoid,
                op.recovery_info);
            }
          }
          object_stat_sum_t stat;
          stat.num_bytes_recovered = op.recovery_info.size;
          stat.num_keys_recovered = op.recovery_info.num_omap_keys;
          stat.num_objects_recovered = 1;
          // TODO: not in crimson yet
          if (get_parent()->pg_is_repair())
            stat.num_objects_repaired = 1;
          // pg_recovery.cc in crimson has it
          get_parent()->on_global_recover(op.hoid, stat, false);
          dout(10) << __func__ << ": WRITING return " << op << dendl;
          recovery_ops.erase(op.hoid);
          return;
        } else {
          op.state = RecoveryOp::IDLE;
          dout(10) << __func__ << ": WRITING continue " << op << dendl;
          continue;
        }
      }
      return;
    }
    // should never be called once complete
    case RecoveryOp::COMPLETE:
    default: {
      ceph_abort();
    };
    }
  }
}

ECCommon::RecoveryBackend::RecoveryOp
ECCommon::RecoveryBackend::recover_object(
  const hobject_t &hoid,
  eversion_t v,
  ObjectContextRef head,
  ObjectContextRef obc) {
  RecoveryOp op;
  op.v = v;
  op.hoid = hoid;
  op.obc = obc;
  // The classic OSD passes no obc when the primary is missing the object.
  // crimson always passes the primary's own obc, which then describes an
  // older version of the object or none at all: the object info, the attrs
  // and the size must then come from the shards, as without an obc.
  op.obc_current = obc && !get_parent()->is_missing_object(hoid);
  op.recovery_info.soid = hoid;
  op.recovery_info.version = v;
  if (op.obc_current) {
    op.recovery_info.size = obc->obs.oi.size;
    op.recovery_info.oi = obc->obs.oi;
  }
  if (hoid.is_snap()) {
    if (obc) {
      ceph_assert(obc->ssc);
      op.recovery_info.ss = obc->ssc->snapset;
    } else if (head) {
      ceph_assert(head->ssc);
      op.recovery_info.ss = head->ssc->snapset;
    } else {
      ceph_abort_msg("neither obc nor head set for a snap object");
    }
  }
  bool omap_dirty_in_missing = false;
  bool omap_shard_missing = false;
  for (set<pg_shard_t>::const_iterator i =
         get_parent()->get_acting_recovery_backfill_shards().begin();
       i != get_parent()->get_acting_recovery_backfill_shards().end();
       ++i) {
    dout(10) << "checking " << *i << dendl;
    const auto& missing = get_parent()->get_shard_missing(*i);
    if (auto it = missing.get_items().find(hoid);
          it != missing.get_items().end()) {
      op.missing_on.insert(*i);
      op.missing_on_shards.insert(i->shard);
      if (get_parent()->get_pool().supports_omap()) {
        if (it->second.clean_regions.omap_is_dirty()) {
          omap_dirty_in_missing = true;
        }
        if (!sinfo.is_nonprimary_shard(i->shard)) {
          omap_shard_missing = true;
        }
      }
    }
  }
  if (!get_parent()->get_pool().supports_omap()) {
    op.recovery_progress.omap_complete = true;
  } else {
    if (!op.obc_current) {
      op.recovery_progress.omap_complete = false;
    } else {
      op.recovery_progress.omap_complete = !(
        op.recovery_info.oi.is_omap()
        || omap_dirty_in_missing
        || omap_shard_missing
      );
    }
    if (!op.recovery_progress.omap_complete) {
      ceph_assert(get_parent()->get_pool().supports_omap());
    }
  }
  dout(10) << __func__ << ": built op " << op << dendl;
  return op;
}

std::optional<object_info_t> ECCommon::get_object_info_from_obc(
    ObjectContextRef &obc) {
  std::optional<object_info_t> ret;

  auto attr_cache = obc->attr_cache;
  if (!attr_cache.contains(OI_ATTR))
    return ret;

  ret.emplace(attr_cache.at(OI_ATTR));
  return ret;
}

ECTransaction::WritePlan ECCommon::get_write_plan(
  const ECUtil::stripe_info_t &sinfo,
  PGTransaction &t,
  ECCommon::ReadPipeline &read_pipeline,
  ECCommon::RMWPipeline &rmw_pipeline,
  DoutPrefixProvider *dpp,
  const object_info_t *new_oi) {
  ECTransaction::WritePlan plans;
  auto obc_map = t.obc_map;
  t.safe_create_traverse(
    [&](std::pair<const hobject_t, PGTransaction::ObjectOperation> &i) {
      const auto &[oid, inner_op] = i;
      ObjectContextRef obc;
      object_info_t oi(oid);
      if (auto obc_iter = obc_map.find(oid); obc_iter != obc_map.end()) {
        obc = obc_iter->second;
        oi = new_oi && new_oi->soid == oid ? *new_oi : obc->obs.oi;
      } else {
        // PGTransaction::remove() of an object that a temp object was renamed
        // to removes the temp object, which has no obc here.
        ceph_assert(oid.is_temp() && inner_op.is_delete());
      }
      std::optional<object_info_t> soi;

      hobject_t source;
      if (inner_op.has_source(&source)) {
        if (!inner_op.is_rename()) {
          soi = get_object_info_from_obc(obc_map.at(source));
        }
      }

      uint64_t old_object_size = 0;
      bool object_in_cache = false;
      if (rmw_pipeline.extent_cache.contains_object(oid)) {
        /* We have a valid extent cache for this object. If we need to read, we
         * need to behave as if the object is already the size projected by the
         * extent cache, or we may not read enough data.
         */
        old_object_size = rmw_pipeline.extent_cache.get_projected_size(oid);
        object_in_cache = true;
      } else {
        std::optional<object_info_t> old_oi;
        if (obc) {
          old_oi = get_object_info_from_obc(obc);
        }
        if (old_oi) {
          old_object_size = old_oi->size;
        }
      }
      if (inner_op.delete_first) {
        // The rest of the transaction makes a new object.
        old_object_size = 0;
      }

      auto [readable_shards, writable_shards] =
        read_pipeline.get_readable_writable_shard_id_sets();
      ECTransaction::WritePlanObj plan(oid, inner_op, sinfo, readable_shards,
                                       writable_shards,
                                       object_in_cache, old_object_size,
                                       oi, soi,
                                       rmw_pipeline.ec_pdw_write_mode);

      if (plan.to_read) plans.want_read = true;
      plans.plans.emplace_back(std::move(plan));
  });
  ldpp_dout(dpp, 20) << __func__ << " plans=" << plans << dendl;
  return plans;
}


END_IGNORE_DEPRECATED
