/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <algorithm>
#include <tuple>

#include "osdc/SplitOp.h"
#include "osdc/Objecter.h"
#include "crush/crush.h"   // CRUSH_ITEM_NONE
#include "crush/CrushWrapper.h"
#include "osd/osd_types.h"

using namespace std::literals;

#define dout_subsys ceph_subsys_objecter
#define DBG_LVL 20

namespace {
inline boost::system::error_code osdcode(int r) {
  return (r < 0) ? boost::system::error_code(-r, osd_category()) : boost::system::error_code();
}
}

constexpr static uint64_t kReplicaMinShardReads = 2;

#undef dout_prefix
#define dout_prefix *_dout << " ECSplitOp::"

/**
 * @brief Initialize reference_sub_read to primary shard.
 *
 * Performs reverse lookup to find which acting index corresponds to the
 * primary shard. Must be called after _calc_target() populates the acting set.
 */
void ECSplitOp::init_reference_sub_read() {
  auto &target = orig_op->target;
  shard_id_t primary_abs_shard = target.actual_pgid.shard;

  for (size_t i = 0; i < target.acting.size(); i++) {
    if (shard_id_t(i) == primary_abs_shard) {
      reference_sub_read = pg_shard_t(target.acting[i], primary_abs_shard);
      reference_sub_read_key = i;
      primary_sub_read_key = i;
      ldout(cct, DBG_LVL) << __func__ << " set reference_sub_read=" << reference_sub_read
                          << " for primary_abs_shard=" << (int)primary_abs_shard << dendl;
      return;
    }
  }

  ldout(cct, DBG_LVL) << __func__ << " WARNING: Could not find primary shard "
                << (int)primary_abs_shard << " in acting set" << dendl;
  abort = true;
}

/**
 * @brief Assemble sparse read results from EC shards into logical object view.
 *
 * Iterates through the EC stripe using ECStripeView, collecting extent maps
 * and data buffers from each shard. The resulting buffer is built up in order,
 * only extending (never inserting into the middle), which maintains buffer
 * efficiency and allows for zero-copy operations where possible.
 *
 * @param ops_index Index of the operation in the operation list
 * @return Pair containing the extent set and assembled buffer list
 */
std::pair<SplitOp::extent_set, bufferlist> ECSplitOp::assemble_buffer_sparse_read(int ops_index) const {
  bufferlist bl_out;
  extent_set extents_out;

  auto &orig_osd_op = orig_op->ops[ops_index].op;
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(orig_op->target.target_oloc.pool);
  ceph_assert(pi);
  ECStripeView stripe_view(orig_osd_op.extent.offset, orig_osd_op.extent.length, pi);
  ldout(cct, DBG_LVL) << __func__ << " START -->" << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " extent="
    << orig_osd_op.extent.offset << "~" << orig_osd_op.extent.length << dendl;

  std::vector<uint64_t> buffer_offset(stripe_view.data_chunk_count);
  mini_flat_map<int, extents_map::const_iterator> map_iterators(stripe_view.data_chunk_count);

  for (auto &&chunk_info : stripe_view) {
    shard_id_t shard = pi->get_shard(chunk_info.raw_shard);
    ceph_assert(shard != shard_id_t::NO_SHARD);
    int shard_index = (int)data_shards.at(shard);
    ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " chunk: " << chunk_info
        << " shard: " << shard << dendl;
    auto &details = sub_reads.at(shard_index).details.at(ops_index);

    if (!map_iterators.contains((int)chunk_info.raw_shard)) {
      map_iterators.emplace((int)chunk_info.raw_shard, details.e->begin());
    }

    extents_map::const_iterator &extent_iter = map_iterators.at((int)chunk_info.raw_shard);

    uint64_t bl_len = 0;
    while (extent_iter != details.e->end() && extent_iter->first < chunk_info.ro_offset + stripe_view.chunk_size) {
      auto [off, len] = *extent_iter;
      ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " extent=" << off << "~" <<  len << dendl;
      extents_out.insert(off, len);
      bl_len += len;
      ++extent_iter;
    }

    // We try to keep the buffers together where possible.
    if (bl_len != 0) {
      bufferlist bl;
      bl.substr_of(details.bl, buffer_offset[(int)chunk_info.raw_shard], bl_len);
      bl_out.append(bl);
      buffer_offset[(int)chunk_info.raw_shard] += bl_len;
    }
  }

  ldout(cct, DBG_LVL) << __func__ << " END -->" << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " extent="
    << orig_osd_op.extent.offset << "~" << orig_osd_op.extent.length << dendl;

  return std::pair(extents_out, bl_out);
}

/**
 * @brief Assemble dense read results from EC shards into contiguous buffer.
 *
 * Iterates through the EC stripe, extracting data from each shard in order.
 * The output buffer is built sequentially by appending data, never inserting
 * into the middle, which maintains buffer efficiency.
 *
 * @param bl_out Output buffer to append assembled data
 * @param ops_index Index of the operation in the operation list
 */
void ECSplitOp::assemble_buffer_read(bufferlist &bl_out, int ops_index) const {
  auto &orig_osd_op = orig_op->ops[ops_index].op;
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(orig_op->target.target_oloc.pool);
  ceph_assert(pi);
  ECStripeView stripe_view(orig_osd_op.extent.offset, orig_osd_op.extent.length, pi);

  std::vector<uint64_t> buffer_offset(stripe_view.data_chunk_count);
  ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " extent="
    << orig_osd_op.extent.offset << "~" << orig_osd_op.extent.length << dendl;

  for (auto &&chunk_info : stripe_view) {
    ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " chunk info " << chunk_info << dendl;
    shard_id_t shard = pi->get_shard(chunk_info.raw_shard);
    ceph_assert(shard != shard_id_t::NO_SHARD);
    int shard_index = (int)data_shards.at(shard);
    auto &details = sub_reads.at(shard_index).details.at(ops_index);
    uint64_t src_len = details.bl.length();
    uint64_t buf_off = buffer_offset[(int)chunk_info.raw_shard];
    if (src_len <= buf_off) {
      // Early termination: we've exhausted the available buffer data.
      // This is a normal completion scenario, not an error condition.
      break;
    }
    uint64_t len = std::min(chunk_info.length, src_len - buf_off);
    bufferlist bl;
    bl.substr_of(details.bl, buf_off, len);
    bl_out.append(bl);
    buffer_offset[(int)chunk_info.raw_shard] += len;
  }
}

/**
 * @brief Initialize read sub-operations for erasure-coded pool.
 *
 * Determines which EC shards need to be read based on stripe geometry and
 * creates sub-operations for each required shard. Sets the abort flag if
 * any required OSD is unavailable.
 *
 * Primary shard is required when reading from multiple chunks, when version
 * information is requested, or when non-read operations are present.
 *
 * @param op Operation descriptor containing offset and length
 * @param sparse Whether this is a sparse read operation
 * @param ops_index Index of the operation in the operation list
 * @param single_op True if the whole op will be sent as a single op
 */
void ECSplitOp::init_read(OSDOp &op, bool sparse, int ops_index, bool single_op) {
  auto &target = orig_op->target;
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);

  std::optional<int> local_zone;

  uint64_t offset = op.op.extent.offset;
  uint64_t length = op.op.extent.length;
  uint64_t data_chunk_count = pi->get_ec_data_shard_count();
  uint32_t chunk_size = pi->get_stripe_width() / data_chunk_count;
  uint64_t start_chunk = offset / chunk_size;
  // This calculation is wrong for length = 0, but such IOs should not have
  // reached here! Zero-length reads are rejected earlier in the validate()
  // function (see lines 551-556), which returns {false, false} for any
  // operation with length == 0, preventing it from being split and processed.
  ceph_assert(op.op.extent.length != 0);
  // No overflow: length >= 1 (asserted above), so offset + length - 1 <= offset + length.
  // Since offset and length are uint64_t, their sum cannot exceed UINT64_MAX in practice
  // due to object size limits and memory constraints. Even if offset + length == UINT64_MAX + 1
  // (impossible in uint64_t), subtracting 1 brings it back to UINT64_MAX (valid).
  uint64_t end_chunk = (offset + op.op.extent.length - 1) / chunk_size;

  uint64_t count = std::min<uint64_t>(data_chunk_count, end_chunk - start_chunk + 1);
  // The primary is required for non-read operations, and by the legacy
  // version check (FromPrimaryShard) for a read of more than one chunk or of
  // the object's version. Otherwise init_version_sub_read() chooses a shard
  // that has the version.
  bool has_non_read_ops = false;
  for (const auto &op : orig_op->ops) {
    if (op.op.op != CEPH_OSD_OP_READ && op.op.op != CEPH_OSD_OP_SPARSE_READ) {
      has_non_read_ops = true;
      break;
    }
  }

  bool primary_required = has_non_read_ops ||
                          (strategy == InternalVersionStrategy::FromPrimaryShard &&
                           (orig_op->objver || !single_op));

  int first_shard = start_chunk % data_chunk_count;
  // Check all shards are online.
  for (unsigned i = first_shard; i < first_shard + count; i++) {
    int rel_shard = (i >= data_chunk_count ? i - data_chunk_count : i);
    raw_shard_id_t raw_shard(rel_shard);
    shard_id_t shard(pi->get_shard(raw_shard));
    if (shard == shard_id_t::NO_SHARD) {
      ldout(cct, DBG_LVL) << __func__ << " ABORT: no shard mapping for "
                          << "raw_shard=" << (int)raw_shard << dendl;
      abort = true;
      return;
    }
    if (!data_shards.contains(shard)) {
      shard_id_t abs_shard = choose_read_shard(objecter, cct, target, localize,
                                               shard, local_zone);
      if (abs_shard == shard_id_t::NO_SHARD) {
        ldout(cct, DBG_LVL) << __func__ << " ABORT: no available OSD for "
                            << "shard=" << shard << dendl;
        abort = true;
        return;
      }
      data_shards.emplace(shard, abs_shard);
    }
    shard_id_t abs_shard = data_shards.at(shard);
    if (!sub_reads.contains((int)abs_shard)) {
      sub_reads.emplace((int)abs_shard, orig_op->ops.size() + 1, abs_shard);
    }
    auto &sr = sub_reads.at((int)abs_shard);

    auto &d = sr.details[ops_index];
    if (sparse) {
      d.e.emplace();
      sr.rd.sparse_read(offset, length, &(*d.e), &d.bl, &d.rval);
    } else {
      sr.rd.read(offset, length, &d.ec, &d.bl);
    }
  }

  if (primary_required && !sub_reads.contains(reference_sub_read_key)) {
    sub_reads.emplace(reference_sub_read_key, orig_op->ops.size() + 1,
                      reference_sub_read.shard);
  }
}

/**
 * @brief Choose the sub-read whose reply gives the object's version.
 *
 * A partial write can skip the data shards that cannot become primary, whose
 * object info then holds an older version. So the version comes from the
 * first of: a sub-read of the read to a shard that can become primary, a new
 * sub-read to such a shard in the zone that the data is read from, and the
 * primary.
 */
void ECSplitOp::init_version_sub_read() {
  version_sub_read_key = reference_sub_read_key;
  if (!orig_op->objver ||
      strategy != InternalVersionStrategy::FromParticipatingShards ||
      sub_reads.contains(reference_sub_read_key)) {
    return;
  }
  auto &target = orig_op->target;
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);

  for (auto &&[index, sub_read] : sub_reads) {
    if (!pi->is_nonprimary_shard(shard_id_t(index))) {
      version_sub_read_key = index;
      return;
    }
  }
  std::optional<int> local_zone;
  for (shard_id_t shard; shard < pi->get_zone_size(); ++shard) {
    if (pi->is_nonprimary_shard(shard)) {
      continue;
    }
    shard_id_t abs_shard = choose_read_shard(objecter, cct, target, localize,
                                             shard, local_zone);
    if (abs_shard != shard_id_t::NO_SHARD) {
      version_sub_read_key = (int)abs_shard;
      sub_reads.emplace(version_sub_read_key, orig_op->ops.size() + 1,
                        abs_shard);
      return;
    }
  }
  sub_reads.emplace(reference_sub_read_key, orig_op->ops.size() + 1,
                    reference_sub_read.shard);
}

int SplitOp::local_zone_for_acting_set(
    const std::vector<int>& acting,
    int num_zones,
    int zone_size,
    CrushWrapper* crush,
    CephContext* cct,
    const std::multimap<std::string, std::string>& crush_location)
{
  ceph_assert(zone_size > 0);
  if (num_zones < 2 || !crush || crush_location.empty()) {
    return 0;
  }
  if ((int)acting.size() < num_zones * zone_size) {
    return 0;
  }

  int best_zone = 0;
  int best_score = INT_MAX;

  for (int zone = 0; zone < num_zones; ++zone) {
    int representative_osd = CRUSH_ITEM_NONE;
    for (int shard = zone * zone_size; shard < (zone + 1) * zone_size; ++shard) {
      if (acting[shard] != CRUSH_ITEM_NONE) {
        representative_osd = acting[shard];
        break;
      }
    }
    if (representative_osd == CRUSH_ITEM_NONE) {
      continue;  // no valid OSD in this zone
    }
    int locality = crush->get_common_ancestor_distance(cct, representative_osd, crush_location);
    if (locality >= 0 && locality < best_score) {
      best_score = locality;
      best_zone = zone;
    }
  }
  return best_zone;
}

shard_id_t ECSplitOp::choose_read_shard(
    Objecter &objecter,
    CephContext *cct,
    const Objecter::op_target_t &target,
    bool localize,
    shard_id_t shard,
    std::optional<int> &local_zone)
{
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);
  // CRUSH may have found fewer zones than the pool has
  auto readable = [&](int zone) {
    const unsigned pos = (int)pi->get_abs_shard(shard, zone);
    return pos < target.acting.size() &&
      objecter.osdmap->exists(target.acting[pos]);
  };

  if (localize) {
    if (!local_zone) {
      local_zone = local_zone_for_acting_set(
          target.acting, pi->get_num_zones(), pi->get_zone_size(),
          objecter.osdmap->crush.get(), cct, objecter.crush_location);
    }
    return readable(*local_zone) ? pi->get_abs_shard(shard, *local_zone)
                                 : shard_id_t::NO_SHARD;
  }

  std::vector<int> zones;
  for (int zone = 0; std::cmp_less(zone, pi->get_num_zones()); ++zone) {
    if (readable(zone)) {
      zones.push_back(zone);
    }
  }
  if (zones.empty()) {
    return shard_id_t::NO_SHARD;
  }
  int zone = zones.size() > 1 ? zones[rand() % zones.size()] : zones.front();
  return pi->get_abs_shard(shard, zone);
}

#undef dout_prefix
#define dout_prefix *_dout << " ReplicaSplitOp::"

/**
 * @brief Initialize reference_sub_read to a random valid OSD.
 *
 * Collects the valid acting indices, only those of the local zone for a
 * localized read of a stretch pool, and picks one at random. Must be
 * called after _calc_target() populates the acting set.
 */
void ReplicaSplitOp::init_reference_sub_read() {
  auto &target = orig_op->target;
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);

  // When LOCALIZE_READS is set on a stretch replica pool, restrict sub-reads
  // to replicas in the client's local zone only.  If fewer than two are
  // available the split is aborted and the op goes to the nearest replica.
  //
  // For BALANCE_READS (localize=false) we use all available replicas.
  if (localize && pi->is_stretch_pool() && pi->get_num_zones() > 1) {
    // A replicated acting set is not ordered by zone: the local zone is that
    // of the replica nearest the client.
    CrushWrapper *crush = objecter.osdmap->crush.get();
    std::map<int, std::vector<int>> zone_indices;
    int local_zone = CRUSH_ITEM_NONE;
    int best_distance = INT_MAX;
    for (int i = 0; i < (int)target.acting.size(); i++) {
      const int osd = target.acting[i];
      if (!objecter.osdmap->exists(osd)) {
        continue;
      }
      // the real bucket, which a client's crush_location names
      const int zone = crush->get_parent_of_type(
        osd, pi->peering_crush_bucket_barrier, -1);
      zone_indices[zone].push_back(i);
      const int distance = crush->get_common_ancestor_distance(
        cct, osd, objecter.crush_location);
      if (distance >= 0 && distance < best_distance) {
        best_distance = distance;
        local_zone = zone;
      }
    }
    if (local_zone != CRUSH_ITEM_NONE) {
      valid_indices = std::move(zone_indices[local_zone]);
    }
  } else {
    for (int i = 0; i < (int)target.acting.size(); i++) {
      if (objecter.osdmap->exists(target.acting[i])) {
        valid_indices.push_back(i);
      }
    }
  }

  if (valid_indices.size() < 2) {
    abort = true;
    ldout(cct, DBG_LVL) << __func__ << " ABORT: Not enough valid OSDs" << dendl;
    return;
  }

  primary_sub_read_key = -1;
  for (int i = 0; i < (int)target.acting.size(); i++) {
    if (target.acting[i] == target.acting_primary) {
      primary_sub_read_key = i;
      break;
    }
  }
  if (primary_sub_read_key == -1) {
    abort = true;
    ldout(cct, DBG_LVL) << __func__ << " ABORT: Primary "
                        << target.acting_primary << " not in acting set"
                        << dendl;
    return;
  }

  reference_valid_index = rand() % valid_indices.size();
  reference_sub_read_key = valid_indices[reference_valid_index];
  reference_sub_read = pg_shard_t(target.acting[reference_sub_read_key],
                                  shard_id_t::NO_SHARD);
}

/**
 * @brief Assemble sparse read results from replicas.
 *
 * Collects extent maps and buffers from each sub-operation. Results are
 * assembled in order by appending, maintaining buffer efficiency.
 *
 * @param ops_index Index of the operation in the operation list
 * @return Pair containing the combined extent set and buffer list
 */
std::pair<SplitOp::extent_set, bufferlist> ReplicaSplitOp::assemble_buffer_sparse_read(int ops_index) const {
  extent_set extents_out;
  bufferlist bl_out;

  for (auto && [acting_index, sr] : sub_reads) {
    // Ops with fewer chunks than sub-reads do not use every sub-read.
    if (!sr.details.contains(ops_index)) {
      continue;
    }
    for (auto [off, len] : *sr.details.at(ops_index).e) {
      extents_out.insert(off, len);
    }
    bl_out.append(sr.details.at(ops_index).bl);
  }

  return std::pair(extents_out, bl_out);
}

/**
 * @brief Assemble dense read results from replicas.
 *
 * Appends buffers from each sub-operation in order.
 *
 * @param bl_out Output buffer to append assembled data
 * @param ops_index Index of the operation in the operation list
 */
void ReplicaSplitOp::assemble_buffer_read(bufferlist &bl_out, int ops_index) const {
  for (auto && [acting_index, sr] : sub_reads) {
    if (!sr.details.contains(ops_index)) {
      continue;
    }
    bl_out.append(sr.details.at(ops_index).bl);
  }
}

/**
 * @brief Initialize read sub-operations for replicated pool.
 *
 * Divides the operation into chunks and distributes them across available
 * replicas for parallel execution. Chunk size is calculated based on the
 * minimum shard read size configuration and number of available OSDs.
 * Chunks are aligned to page boundaries for efficiency.
 *
 * If the operation is too small to benefit from splitting across all replicas,
 * fewer OSDs are used with a random starting offset for load balancing.
 *
 * @param op Operation descriptor containing offset and length
 * @param sparse Whether this is a sparse read operation
 * @param ops_index Index of the operation in the operation list
 * @param single_op True if the whole op will be sent as a single op
 */
void ReplicaSplitOp::init_read(OSDOp &op, bool sparse, int ops_index, bool single_op) {
  // init_reference_sub_read() aborts on < 2 valid OSDs; checked by create().
  ceph_assert(valid_indices.size() >= 2);

  uint64_t replica_min_shard_read_size
    = objecter.get_min_split_replica_read_size();

  uint64_t offset = op.op.extent.offset;
  uint64_t length = op.op.extent.length;
  uint64_t slice_count = replica_min_shard_read_size == 0 ? 1 :
                          std::min(length / replica_min_shard_read_size,
                                   static_cast<uint64_t>(valid_indices.size()));
  // A multi-op request may carry a read shorter than the minimum split
  // size; serve it whole from the reference OSD.
  slice_count = std::max<uint64_t>(slice_count, 1);
  // Round up, otherwise chunk_count can exceed slice_count and reuse a
  // sub-read.
  uint64_t chunk_size = p2roundup(div_round_up(length, slice_count),
                                  REPLICA_MIN_SPLIT_SIZE);
  uint64_t chunk_count = div_round_up(length, chunk_size);

  // Window starts at reference_sub_read for load balancing; chunks are
  // assigned in ascending acting-index order to match assemble_buffer_read().
  std::vector<int> chosen_indices;
  for (uint64_t i = 0; i < chunk_count; i++) {
    chosen_indices.push_back(
      valid_indices[(reference_valid_index + i) % valid_indices.size()]);
  }
  std::sort(chosen_indices.begin(), chosen_indices.end());

  for (int acting_index : chosen_indices) {
    if (!sub_reads.contains(acting_index)) {
      sub_reads.emplace(acting_index, orig_op->ops.size() + 1, shard_id_t(acting_index));
    }
    auto &sr = sub_reads.at(acting_index);
    auto bl = &sr.details[ops_index].bl;
    auto rval = &sr.details[ops_index].rval;
    uint64_t len = std::min(length, chunk_size);
    if (sparse) {
      sr.details[ops_index].e.emplace();
      sr.rd.sparse_read(offset, len, &(*sr.details[ops_index].e), bl, rval);
    } else {
      sr.rd.read(offset, len, &sr.details[ops_index].ec, bl);
    }
    offset += len;
    length -= len;
  }
  ceph_assert(length == 0);
}

#undef dout_prefix
#define dout_prefix *_dout << " SplitOp::"

/**
 * @brief Assemble the final return code from all sub-operations.
 *
 * Returns the first non-EAGAIN error encountered, or EAGAIN if any
 * sub-operation returned EAGAIN or if version mismatch is detected.
 * Otherwise returns the reference sub-operation's return code.
 *
 * @return Combined return code for the operation
 */
int SplitOp::assemble_rc() const {
  int rc = 0;
  bool eagain = false;

  // Sub-reads which use a single op should re-use original op.
  ceph_assert(sub_reads.size() > 1);

  // Pick the first bad RC, otherwise return 0.
  for (auto & [index, sub_read] : sub_reads) {
    if (sub_read.rc == -EAGAIN) {
      eagain = true;
    } else if (sub_read.rc < 0) {
      return sub_read.rc;
    }

    // Only the reference's rc is needed as errors are handled above
    if (index == reference_sub_read_key) {
      rc = sub_read.rc;
    }
  }

  if (eagain || version_mismatch()) {
    return -EAGAIN;
  }
  return rc;
}

/**
 * @brief Check for version mismatches across EC shards.
 *
 * Implements torn read detection by comparing internal versions returned
 * by each shard. The reference shard maintains a map of all shard versions,
 * allowing detection of inconsistencies across the EC stripe.
 *
 * @return true if versions mismatch, false if consistent
 */
bool SplitOp::version_mismatch() const {
  ceph_assert(!sub_reads.empty());

  switch(strategy) {
    case InternalVersionStrategy::FromParticipatingShards:
      return version_mismatch_v2();
    case InternalVersionStrategy::FromPrimaryShard:
      return legacy_version_mismatch();
    default:
      ceph_abort_msg("Unknown internal version strategy used");
  }
}

bool ECSplitOp::legacy_version_mismatch() const {
  // First we need to decode the version list from the reference.
  ceph_assert(!reference_sub_read.is_undefined());
  ceph_assert(sub_reads.contains(reference_sub_read_key));
  ceph_assert(sub_reads.at(reference_sub_read_key).internal_version.has_value());

  std::map<shard_id_t, eversion_t> ref_vers;
  decode(ref_vers, sub_reads.at(reference_sub_read_key).internal_version->bl);

  for (auto & [shard_index, sub_read] : sub_reads) {
    if (shard_index == reference_sub_read_key) {
      continue;
    }

    ceph_assert(sub_read.internal_version.has_value());
    std::map<shard_id_t, eversion_t> shard_vers;
    decode(shard_vers, sub_read.internal_version->bl);

    shard_id_t shard = sub_read.abs_shard;
    if (!ref_vers.contains(shard)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
         << "Reference shard version missing, failing split op." << dendl;
      return true;
    }
    if (!shard_vers.contains(shard)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
         << "Shard version missing, failing split op." << dendl;
      return true;
    }
    if (ref_vers.at(shard) != shard_vers.at(shard)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
               << "Primary version (" << ref_vers.at(shard) << ") != "
               << "shard version (" << shard_vers.at(shard) <<") "
               << "for shard " << shard << dendl;
      return true;
    }
  }
  return false;
}

bool ECSplitOp::version_mismatch_v2() const {
  // Our reference shard needs to be the newest shard
  std::map<shard_id_t, std::map<shard_id_t, eversion_t>> shard_to_shard_vers_map;
  int ref_shard_index = -1;
  std::optional<eversion_t> latest_version;
  for (auto & [shard_index, sub_read] : sub_reads) {
    ceph_assert(sub_read.internal_version.has_value());

    shard_id_t shard_id(shard_index);
    internal_versions_v2_response_t response;
    decode(response, sub_read.internal_version->bl);
    std::map<shard_id_t, eversion_t>& shard_versions
      = shard_to_shard_vers_map[shard_id];
    shard_versions = std::move(response.shard_versions);

    if(!shard_versions.contains(shard_id)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
         << "Shard version missing, failing split op." << dendl;
      return true;
    }

    if (!latest_version || latest_version < shard_versions.at(shard_id)) {
      latest_version = shard_versions.at(shard_id);
      ref_shard_index = shard_index;
    }
  }

  ceph_assert(latest_version);

  const std::map<shard_id_t, eversion_t>& reference_shard_versions
    = shard_to_shard_vers_map.at(shard_id_t(ref_shard_index));

  for (auto & [shard_index, sub_read] : sub_reads) {
    // Reference shard can't be different to itself.
    if (shard_index == ref_shard_index) {
      continue;
    }

    shard_id_t shard_id(shard_index);
    const std::map<shard_id_t, eversion_t>& shard_versions =
      shard_to_shard_vers_map.at(shard_id);

    if (!reference_shard_versions.contains(shard_id)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
         << "Reference shard version missing, failing split op." << dendl;
      return true;
    }
    if (reference_shard_versions.at(shard_id) != shard_versions.at(shard_id)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
               << "Primary version (" << reference_shard_versions.at(shard_id)
               << ") != " << "shard version (" << shard_versions.at(shard_id)
               << ") " << "for shard " << shard_id << dendl;
      return true;
    }
  }
  return false;
}

/**
 * @brief Check for version mismatches across replicas.
 *
 * For replicated pools, checks that all replicas returned the same version.
 * No single replica maintains a reference version list, so the first replica's
 * version becomes the reference for comparison.
 *
 * @return true if versions mismatch, false if consistent
 */
bool ReplicaSplitOp::legacy_version_mismatch() const {
  std::optional<eversion_t> ref_version;

  for (const auto& [acting_index, sub_read] : sub_reads) {
    ceph_assert(sub_read.internal_version.has_value());

    std::map<shard_id_t, eversion_t> shard_vers;
    decode(shard_vers, sub_read.internal_version->bl);

    if (!shard_vers.contains(shard_id_t::NO_SHARD)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
        << "Replica version missing for acting index, failing split op." << dendl;
      return true;
    }

    if (!ref_version) {
      ref_version = shard_vers.at(shard_id_t::NO_SHARD);
    } else if (*ref_version != shard_vers.at(shard_id_t::NO_SHARD)) {
      return true;
    }
  }

  return false;
}

/**
 * @brief Check for version mismatches across replicas.
 *
 * For replicated pools, checks that all replicas returned the same version.
 * No single replica maintains a reference version list, so the first replica's
 * version becomes the reference for comparison.
 *
 * @return true if versions mismatch, false if consistent
 */
bool ReplicaSplitOp::version_mismatch_v2() const {
  std::optional<eversion_t> reference_version;

  for (const auto& [acting_index, sub_read] : sub_reads) {
    ceph_assert(sub_read.internal_version.has_value());

    internal_versions_v2_response_t response;
    decode(response, sub_read.internal_version->bl);
    std::map<shard_id_t, eversion_t> shard_versions = response.shard_versions;

    if (!shard_versions.contains(shard_id_t::NO_SHARD)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
        << "Replica version missing for acting index, failing split op." << dendl;
      return true;
    }

    if (!reference_version) {
      reference_version = shard_versions.at(shard_id_t::NO_SHARD);
    } else if (*reference_version != shard_versions.at(shard_id_t::NO_SHARD)) {
      return true;
    }
  }

  return false;
}

/**
 * @brief Complete the split operation by assembling and returning results.
 *
 * Assembles results from all sub-operations and invokes the original operation's
 * completion handlers. For successful operations, results are assembled based on
 * operation type (SPARSE_READ, READ, or other). For failures or version mismatches,
 * triggers retry through the normal operation path.
 *
 * The buffer handling maintains compatibility with librados expectations, including
 * special handling for pre-allocated buffers used by RadosStriper.
 *
 * @note Only called for successfully sent operations where abort=false
 */
void SplitOp::complete() {
  // STAGE 6: complete() only runs for successfully sent operations.
  // If abort was set during creation, the split op was discarded and
  // complete() is never called. This check handles the edge case where
  // abort might be set after creation but before sending (though this
  // should not happen in the current implementation).
  if (abort) {
    return;
  }
  ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " entry this=" << this << dendl;
  boost::system::error_code handler_error;

  int rc = assemble_rc();
  if (rc >= 0) {

    // In a "normal" completion, out_ops is generated in the MOSDOpReply reply
    // which we do not have here. Here we are going to mimic this behaviour
    // so as to reproduce as much as possible of the IO completion.
    std::vector out_ops(orig_op->ops.begin(), orig_op->ops.end());

    std::optional<bufferlist> read_bl;
    if (orig_op->outbl) {
      read_bl = bufferlist();
    }

    // Copy is necessary: process_op_reply_handlers() reads out_ops while
    // modifying orig_op state. Overhead is acceptable for typical 1-3 ops.
    for (unsigned ops_index=0; ops_index < out_ops.size(); ++ops_index) {
      auto &out_osd_op = out_ops[ops_index];
      switch (out_osd_op.op.op) {
        case CEPH_OSD_OP_SPARSE_READ: {
          auto [extents, bl] = assemble_buffer_sparse_read(ops_index);
          encode(std::move(extents).detach(), out_osd_op.outdata);
          encode_destructively(bl, out_osd_op.outdata);
          if (read_bl) {
            read_bl->append(out_osd_op.outdata);
          }
          break;
        }
        case CEPH_OSD_OP_READ: {
          assemble_buffer_read(out_osd_op.outdata, ops_index);
          if (read_bl) {
            read_bl->append(out_osd_op.outdata);
          }
          break;
        }
        case CEPH_OSD_OP_CALL: {
          auto &d = sub_reads.at(primary_sub_read_key).details[ops_index];
          out_osd_op.outdata = std::move(d.bl);
          out_osd_op.rval = d.rval;
          break;
        }
        default: {
          out_osd_op.outdata = std::move(sub_reads.at(reference_sub_read_key).details[ops_index].bl);
          out_osd_op.rval = sub_reads.at(reference_sub_read_key).details[ops_index].rval;
          break;
        }
      }
    }

    // Copied from Objecter::handle_osd_op_reply() to match correct API behaviour.
    // This is policed in the librados test harness.
    if (orig_op->outbl) {
      ceph_assert(read_bl);
      // Note: Objecter will check for a single buffer here - this will always
      //       be true. Here, there will frequently be multiple buffers due
      //       to the splitting and the original buffer still needs to be
      //       honoured.
      if (orig_op->outbl->length() == read_bl->length()) {
        // this is here to keep previous users to *relied* on getting data
        // read into existing buffers happy.  Notably,
        // libradosstriper::RadosStriperImpl::aio_read().
        ldout(cct,10) << __func__ << " copying resulting " << read_bl->length()
                      << " into existing ceph::buffer of length " << orig_op->outbl->length()
                      << dendl;
        // The following seems a little convoluted, but the assumption is that
        // there is a good reason why Sage Weil wrote it this way in Objecter.
        bufferlist t;
        t = std::move(*orig_op->outbl);
        t.invalidate_crc();  // we're overwriting the raw buffers via c_str()
        read_bl->begin().copy(read_bl->length(), t.c_str());
        orig_op->outbl->substr_of(t, 0, read_bl->length());
      } else {
        // librados insists that if it provided a buffer and the client is
        // going to be returning a buffer, that this buffer must be
        // contiguous.
        if (orig_op->outbl->length() != 0) {
          read_bl->rebuild();
        }
        orig_op->outbl->substr_of(*read_bl, 0, read_bl->length());
      }
      orig_op->outbl = 0;
    }

    handler_error = objecter.process_op_reply_handlers(orig_op, out_ops);
    ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " success this=" << this << " rc=" << rc << dendl;
  } else {
    ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " retry this=" << this << " rc=" << rc << dendl;
  }
  objecter.op_post_split_op_complete(orig_op, handler_error, rc);
}

/**
 * @brief Add version tracking to sub-operations for torn read protection.
 *
 * Adds internal version queries to all sub-operations to enable detection of
 * version mismatches. If sub-operations read different versions of the object
 * (torn read), the operation will be retried.
 */
SplitOp::InternalVersionStrategy SplitOp::internal_version_strategy(
  const OSDMap& osdmap, const std::vector<int>& acting)
{
  for (int osd : acting) {
    if (osd != CRUSH_ITEM_NONE &&
        !HAVE_FEATURE(osdmap.get_xinfo(osd).features, INTERNAL_VERSIONS_V2)) {
      return InternalVersionStrategy::FromPrimaryShard;
    }
  }
  return InternalVersionStrategy::FromParticipatingShards;
}

void SplitOp::protect_torn_reads() {
  // If multiple reads are emitted from objecter, then it is essential that
  // each read reads the same version. It is not possible to efficiently
  // guarantee this, so instead read the version along with the data and if they
  // are different, then repeat the read to the primary. Such version mismatches
  // should be rare enough that this is not a significant performance impact.

  for (auto&& [index, sr] : sub_reads) {
    auto &internal_version = sr.internal_version;
    internal_version = std::make_optional<InternalVersion>();
    switch(strategy) {
      case InternalVersionStrategy::FromParticipatingShards:
        sr.rd.get_internal_versions_v2(&internal_version->ec, &internal_version->bl);
        break;
      case InternalVersionStrategy::FromPrimaryShard:
        sr.rd.get_internal_versions(&internal_version->ec, &internal_version->bl);
        break;
      default:
        ceph_abort_msg("Unknown internal version strategy used");
    }
  }
}

void SplitOp::init(OSDOp &op, int ops_index, bool single_op) {
  switch (op.op.op) {
  case CEPH_OSD_OP_SPARSE_READ: {
    init_read(op, true, ops_index, single_op);
    break;
  }
  case CEPH_OSD_OP_READ: {
    init_read(op, false, ops_index, single_op);
    break;
  }
  case CEPH_OSD_OP_CALL: {
    init_single_shard_op(op, ops_index, primary_sub_read_key);
    break;
  }
  default: {
    init_single_shard_op(op, ops_index, reference_sub_read_key);
    break;
  }
  }
}

void SplitOp::init_single_shard_op(OSDOp& op, int ops_index, int sub_read_key)
{
  sub_reads.emplace(sub_read_key, orig_op->ops.size() + 1,
                    shard_id_t(sub_read_key));
  Details& d = sub_reads.at(sub_read_key).details[ops_index];
  orig_op->pass_thru_op(sub_reads.at(sub_read_key).rd, ops_index, &d.bl,
                        &d.rval);
}

#undef dout_prefix
#define dout_prefix *_dout << " SplitOp::"

namespace {
/**
 * Work out which shard serves a read.
 *
 * @param pi The pool the read is against
 * @param offset Object offset of the read
 * @param len Length of the read
 * @return the raw shard holding the whole read, or nullopt if no single shard
 *         does. A read that crosses a chunk boundary involves more than one
 *         shard, so it has no containing shard and returns nullopt. So does any
 *         read against a pool that is not erasure coded.
 */
std::optional<raw_shard_id_t> containing_shard(const pg_pool_t *pi, uint64_t offset, uint64_t len) {
  if (!pi->is_erasure()) {
    return std::nullopt;
  }

  uint64_t stripe_width = pi->get_stripe_width();

  // Optimization: Use stripe_width / 2 as a threshold to quickly reject requests
  // that cannot fit in a single chunk. Since k (data chunks) is at least 2,
  // chunk_size = stripe_width / k <= stripe_width / 2. This early check avoids
  // the more expensive division operation (stripe_width / data_chunk_count) below.
  if (len > stripe_width / 2) {
    return std::nullopt;
  }
  uint64_t data_chunk_count = pi->get_ec_data_shard_count();
  uint32_t chunk_size = pi->get_stripe_width() / data_chunk_count;

  // Chunk_size should never be zero, so this is paranoia.
  if (len > chunk_size || chunk_size == 0) {
    return std::nullopt;
  }

  uint64_t offset_to_end_of_chunk;

  // Chunk size is normally, but not always a power of 2.
  if (std::has_single_bit(chunk_size)) {
    offset_to_end_of_chunk = chunk_size - (offset & (chunk_size - 1));
  } else {
    offset_to_end_of_chunk = chunk_size - (offset % chunk_size);
  }

  if (len > offset_to_end_of_chunk) {
    return std::nullopt;
  }

  return raw_shard_id_t(offset / chunk_size % data_chunk_count);
}

/**
 * Validate operation types and check read size constraints.
 *
 * Processes all operations in the op list, checking for:
 * - Supported operation types (READ, SPARSE_READ, and various metadata ops)
 * - Valid read sizes (non-zero length, meets minimum size requirements)
 * - Single chunk constraints for erasure coded pools
 *
 * @param op The operation to validate
 * @param pi Pool information
 * @param is_erasure Whether the pool is erasure coded
 * @param replica_min_read_size Minimum read size for replica pools
 * @param cct CephContext for logging
 * @param[out] has_primary_ops Set to true if primary-only ops are found
 * @param[out] single_direct_op Set to true if op can be sent directly to single OSD
 * @param[out] has_call Set to true if an object class call is found
 * @return true if a suitable read operation was found, false otherwise
 */
bool validate_operations(Objecter::Op *op, const pg_pool_t *pi, bool is_erasure,
                        uint64_t replica_min_read_size, CephContext *cct,
                        bool &has_primary_ops, bool &single_direct_op,
                        bool &has_call) {
  bool suitable_read_found = false;
  bool rejected = false;

  std::optional<raw_shard_id_t> target_shard;

  for (auto &o : op->ops) {
    switch (o.op.op) {
      case CEPH_OSD_OP_READ:
      case CEPH_OSD_OP_SPARSE_READ: {
        uint64_t length = o.op.extent.length;
        if (length == 0) {
          // length of zero actually means "the whole object". This code cannot
          // know the size of the object efficiently, so reject the op.
          ldout(cct, DBG_LVL) << __func__ << " REJECT: Zero length read" << dendl;
          rejected = true;
          break;
        }
        if ((is_erasure && length > 0) ||
            (!is_erasure && length >= replica_min_read_size)) {
          suitable_read_found = true;
        }
        if (single_direct_op) {
          std::optional<raw_shard_id_t> read_shard
            = containing_shard(pi, o.op.extent.offset, length);
          if (!target_shard && read_shard) {
            target_shard = read_shard;
          }
          single_direct_op = read_shard.has_value() && read_shard == target_shard;
        }
        break;
      }
      case CEPH_OSD_OP_GETXATTRS:
      case CEPH_OSD_OP_CHECKSUM:
      case CEPH_OSD_OP_GETXATTR:
      case CEPH_OSD_OP_CMPXATTR:
      case CEPH_OSD_OP_STAT: {
        has_primary_ops |= is_erasure;
        break;
      }
      case CEPH_OSD_OP_CALL: {
        has_primary_ops = true;
        has_call = true;
        break; // Do not block validate.
      }
      default: {
        ldout(cct, DBG_LVL) << __func__ << " REJECT: unsupported op" << dendl;
        rejected = true;
        break;
      }
    }
  }

  if (single_direct_op && has_primary_ops) {
    single_direct_op = target_shard == raw_shard_id_t(0);
  }

  return rejected ? false : suitable_read_found;
}

/**
 * Validate if an operation is eligible for split operation optimization.
 *
 * This function performs a multi-stage validation to determine if an operation
 * can be split across multiple OSDs for improved read performance:
 * 1. Validates operation flags (BALANCE_READS required, no WRITE flag)
 * 2. For replicated pools, rejects if min_split_replica_read_size is 0 (splitting disabled)
 * 3. Validates operation types and read size constraints
 *
 * @param op The operation to validate
 * @param objecter Objecter instance for configuration access
 * @param pi Pool information
 * @param cct CephContext for logging
 * @return A tuple of bools: {suitable_read_found, single_direct_op,
 *         has_primary_ops, has_call}
 *         - suitable_read_found: true if operation contains valid read(s)
 *         - single_direct_op: true if operation can be sent to single OSD
 *         - has_primary_ops: true if operation contains ops that must be
 *           sent to the primary
 *         - has_call: true if operation contains an object class call
 */
std::tuple<bool, bool, bool, bool> validate(Objecter::Op* op,
                                            Objecter& objecter,
                                            const pg_pool_t* pi,
                                            CephContext* cct)
{
  if (!(op->target.flags &
        (CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS))) {
    return {false, false, false, false};
  }

  bool is_erasure = pi->is_erasure();

  bool has_primary_ops = is_erasure && (nullptr != op->objver);
  bool single_direct_op = is_erasure;
  bool has_call = false;

  uint64_t replica_min_shard_read_size = objecter.get_min_split_replica_read_size();
  uint64_t replica_min_read_size = replica_min_shard_read_size * kReplicaMinShardReads;

  bool replica_splitting_disabled = !is_erasure &&
                                    replica_min_shard_read_size == 0;

  // Validate operations and read sizes
  bool suitable_read_found = validate_operations(op, pi, is_erasure,
                                                 replica_min_read_size, cct,
                                                 has_primary_ops, single_direct_op,
                                                 has_call);

  // Reject if the pool has the EIO flag set, so that the op reaches
  // _op_submit() and is failed there.  Splitting would send sub-ops that
  // _op_submit() fails and frees immediately, and a single-op direct read
  // would skip _op_submit()'s _calc_target(), and with it the EIO check.
  if (pi->has_flag(pg_pool_t::FLAG_EIO)) {
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: pool EIO" << dendl;
    suitable_read_found = false;
  } else if (op->snapid != CEPH_NOSNAP || !op->snapc.empty()) {
    // Reject if the operation is a snapshot operation
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: snapshot operation" << dendl;
    suitable_read_found = false;
  } else if (!pi->has_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS)) {
    // Reject if direct reads not supported by profile.
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: split reads off" << dendl;
    suitable_read_found = false;
  } else if (!pi->allows_nonprimary_reads()) {
    // Reject if pool does not support non-primary reads.
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: non-primary reads not supported for split ops" << dendl;
    suitable_read_found = false;
  } else if (replica_splitting_disabled) {
    ldout(cct, DBG_LVL) << __func__ << " REJECT: splitting disabled (min_split_replica_read_size=0)" << dendl;
    suitable_read_found = false;
  } else if (!SplitOp::validate_flags(pi, op->target.flags, cct)) {
    suitable_read_found = false;
  }

  return {suitable_read_found, single_direct_op, has_primary_ops, has_call};
}

void debug_op_summary(const std::string &str, Objecter::Op *op, CephContext *cct) {
  auto &target = op->target;
  ldout(cct, DBG_LVL) << str
    << " object_id=" << target.base_oid
    << " tid=" << op->tid
    << " pool=" << target.base_oloc.pool
    << " pgid=" << target.actual_pgid
    << " osd=" << target.osd
    << " force_osd=" << ((target.flags & CEPH_OSD_FLAG_FORCE_OSD) != 0)
    << " balance_reads=" << ((target.flags & CEPH_OSD_FLAG_BALANCE_READS) != 0)
    << " localize_reads=" << ((target.flags & CEPH_OSD_FLAG_LOCALIZE_READS) != 0)
    << " ops.size()=" << op->ops.size()
    << " needs_version=" << (op->objver?"true":"false");

  for (auto && o : op->ops) {
    *_dout << " op_code=" << ceph_osd_op_name(o.op.op);
    switch (o.op.op) {
      case CEPH_OSD_OP_READ:
      case CEPH_OSD_OP_SPARSE_READ: {
        *_dout << "(" << o.op.extent.offset << "~" << o.op.extent.length << ")";
        break;
      }
      default:
      break;
    }
  }
  *_dout << dendl;
}
}

#ifdef UNIT_TESTS_BUILT
bool test_validate_operations(Objecter::Op *op, const pg_pool_t *pi,
                              bool is_erasure, uint64_t replica_min_read_size,
                              CephContext *cct, bool &has_primary_ops,
                              bool &single_direct_op) {
  bool has_call = false;
  return validate_operations(op, pi, is_erasure, replica_min_read_size, cct,
                             has_primary_ops, single_direct_op, has_call);
}
#endif

/**
 * @brief Prepare a single-chunk operation for direct execution.
 *
 * When an operation can be satisfied by reading from a single OSD (e.g.,
 * single chunk in EC pool), configures the operation for direct execution
 * without splitting. Sets EC_DIRECT_READ and FORCE_OSD flags and updates
 * the target OSD and shard ID.
 *
 * This optimization avoids split operation overhead when data can be
 * retrieved from a single shard.
 *
 * An operation that holds ops only the primary may run is left to go to the
 * primary unless the read's shard is the primary's.
 *
 * @param op Operation to prepare
 * @param objecter Objecter instance
 * @param cct CephContext for logging
 * @param has_primary_ops Operation holds ops only the primary may run
 */
void SplitOp::prepare_single_op(Objecter::Op *op, Objecter &objecter,
                                CephContext *cct, bool has_primary_ops) {
  auto &target = op->target;
  objecter._calc_target(&op->target, op->snapid, true);
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);

  uint64_t data_chunk_count = pi->get_ec_data_shard_count();
  uint32_t chunk_size = pi->get_stripe_width() / data_chunk_count;

  // Find the first read to work out where the IO goes.
  for (auto o : op->ops) {
    if (o.op.op == CEPH_OSD_OP_SPARSE_READ ||
        o.op.op == CEPH_OSD_OP_READ) {
      raw_shard_id_t raw_shard((o.op.extent.offset) / chunk_size % data_chunk_count);
      shard_id_t shard = pi->get_shard(raw_shard);
      if (shard != shard_id_t::NO_SHARD) {
        std::optional<int> local_zone;
        shard = ECSplitOp::choose_read_shard(
            objecter, cct, target,
            (target.flags & CEPH_OSD_FLAG_LOCALIZE_READS) != 0, shard,
            local_zone);
      }
      if (shard != shard_id_t::NO_SHARD &&
          (!has_primary_ops || shard == target.actual_pgid.shard)) {
        op->target.flags |= CEPH_OSD_FLAG_EC_DIRECT_READ;
        op->target.flags |= CEPH_OSD_FLAG_FORCE_OSD;
        target.osd = target.acting[(int)shard];
        target.actual_pgid.reset_shard(shard);
        target.used_replica = (target.acting_primary != target.osd);
      }
      break;
    }
  }
  debug_op_summary("reuse_op:", op, cct);
}

/**
 * Create and initialize a split operation for parallel reads.
 *
 * This function implements the abort flag pattern to efficiently handle
 * validation and creation failures:
 *
 * STAGE 1: Cheap validation tests (lines 643-666)
 * - Check pool exists
 * - Check split reads are enabled
 * - Validate operation types and parameters
 * - Return false immediately if validation fails (no split op created)
 *
 * STAGE 2: Create split op object (lines 668-674)
 * - Allocate ECSplitOp or ReplicaSplitOp based on pool type
 * - Constructor may detect issues and set abort flag
 *
 * STAGE 3: Check abort after construction (lines 676-679)
 * - If abort is set during construction, discard split op and return false
 * - This catches issues that can only be detected during object creation
 *
 * STAGE 4: Initialize sub-operations (lines 681-690)
 * - Call init() for each operation in the request
 * - init_read() may set abort if OSDs are missing or state is invalid
 * - Break early if abort is detected to avoid unnecessary work
 *
 * STAGE 5: Final abort check (lines 692-695)
 * - If abort was set during initialization, discard split op and return false
 * - Allows fallback to normal (non-split) operation path
 *
 * STAGE 6: Send operations (lines 697-747)
 * - Only reached if abort=false, meaning split op is valid
 * - complete() will only run for these successfully sent operations
 *
 * @return true if split op was created and sent, false to use normal operation
 */
bool SplitOp::create(Objecter::Op *op, Objecter &objecter,
  shunique_lock<ceph::shared_mutex>& sul, CephContext *cct) {

  auto &target = op->target;
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.base_oloc.pool);

  // STAGE 1: Cheap validation tests run first before creating split op
  if (!pi) {
    if (!objecter.get_replica_read_policy_on_objclass() &&
        std::any_of(op->ops.begin(), op->ops.end(), [](const OSDOp& o) {
          return o.op.op == CEPH_OSD_OP_CALL;
        })) {
      op->target.flags &= ~(CEPH_OSD_FLAG_BALANCE_READS |
                            CEPH_OSD_FLAG_LOCALIZE_READS);
    }
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: No Pool" << dendl;
    return false;
  }

  debug_op_summary("orig_op:", op, cct);

  // A pool migration routes the op to either pool of the migration, which
  // may differ in layout: plan the read for the pool it is routed to.
  if (pi->is_migrating()) {
    auto routed = target;
    routed.flags &= ~CEPH_OSD_FLAG_BALANCE_READS;
    objecter._calc_target(&routed, op->snapid);
    pi = objecter.osdmap->get_pg_pool(routed.target_oloc.pool);
    if (!pi || routed.osd < 0) {
      ldout(cct, DBG_LVL) << __func__ << " REJECT: no OSD in the routed pool"
                          << dendl;
      return false;
    }
  }

  auto [validated, single_op, has_primary_ops,
        has_call] = validate(op, objecter, pi, cct);

  if (has_call && pi->is_replicated() &&
      !objecter.get_replica_read_policy_on_objclass()) {
    ldout(cct, DBG_LVL) << __func__ << " REJECT: object class call with "
                        << "rados_replica_read_policy_on_objclass disabled"
                        << dendl;
    op->target.flags &= ~(CEPH_OSD_FLAG_BALANCE_READS |
                          CEPH_OSD_FLAG_LOCALIZE_READS);
    return false;
  }

  if (!validated) {
    return false;
  }

  if (single_op) {
    ldout(cct, DBG_LVL) << __func__ <<" reusing original op " << dendl;
    prepare_single_op(op, objecter, cct, has_primary_ops);
    return false;
  }

  // STAGE 2: Create split op object (may set abort during construction)
  std::shared_ptr<SplitOp> split_read;

  if (pi->is_erasure()) {
    split_read = std::make_shared<ECSplitOp>(op, objecter, cct, pi->size, (target.flags & CEPH_OSD_FLAG_LOCALIZE_READS) != 0);
  } else {
    split_read = std::make_shared<ReplicaSplitOp>(op, objecter, cct, pi->size,
      (target.flags & CEPH_OSD_FLAG_LOCALIZE_READS) != 0);
  }

  // STAGE 3: Check if abort was set during construction
  if (split_read->abort) {
    ldout(cct, DBG_LVL) << __func__ <<" ABORTED 1" << dendl;
    return false;
  }

  // Populate the target, to extract the acting set from it. _calc_target()
  // short-circuits once pgid is set.
  const auto saved_target = target;
  target.flags &= ~CEPH_OSD_FLAG_BALANCE_READS;
  objecter._calc_target(&op->target, op->snapid, true);

  // Initialize reference_sub_read now that acting set is populated
  split_read->init_reference_sub_read();

  if (split_read->reference_sub_read_key == -1 ||
      split_read->primary_sub_read_key == -1) {
    split_read->abort = true;
  }

  if (split_read->abort) {
    ldout(cct, DBG_LVL) << __func__ <<" ABORTED after init_reference_sub_read" << dendl;
    target = saved_target;
    return false;
  }

  split_read->strategy =
    internal_version_strategy(*objecter.osdmap, target.acting);

  // STAGE 4: Initialize sub-operations (may set abort if problems detected)
  for (unsigned i = 0; i < op->ops.size(); ++i) {
    split_read->init(op->ops[i], i, single_op);
    if (split_read->abort) {
      break;
    }
  }

  if (!split_read->abort) {
    split_read->init_version_sub_read();
  }

  // STAGE 5: Final abort check - discard split op if problems were detected
  if (split_read->abort) {
    ldout(cct, DBG_LVL) << __func__ <<" ABORTED 2" << dendl;
    target = saved_target;
    return false;
  }

  // Ideally, the validate should detect any single-op read. However, if that
  // fails, then this will catch the cases (albeit less efficiently).
  if (split_read->sub_reads.size() <= 1) {
    ldout(cct, DBG_LVL) << __func__ <<" reusing original op - inefficient" << dendl;
    target = saved_target;
    prepare_single_op(op, objecter, cct, has_primary_ops);
    split_read->abort = true; // Required for destructor.
    return false;
  }

  objecter.add_op_to_splitop_session(op);

  split_read->protect_torn_reads();


  op->split_op_tids = std::make_unique<std::vector<ceph_tid_t>>(split_read->sub_reads.size());
  auto &tids = *op->split_op_tids;

  int i=0;

  // We are committed to doing a split read. Any re-attempts should not be either
  // split or balanced.
  for (auto && [index, sub_read] : split_read->sub_reads) {
    auto fin = new Finisher(split_read, sub_read); // Self-destructs when called.

    version_t *objver = nullptr;
    if (index == split_read->version_sub_read_key) {
      objver = split_read->orig_op->objver;
    }

    auto sub_op = objecter.prepare_read_op(
      target.base_oid, target.base_oloc, split_read->sub_reads.at(index).rd, op->snapid,
      nullptr, split_read->flags, -1, fin, objver);

    auto &st = sub_op->target;
    st = target; // Target can start off in same state as parent.
    st.flags |= CEPH_OSD_FLAG_FORCE_OSD;
    st.flags |= CEPH_OSD_FLAG_FAIL_ON_EAGAIN;
    if (pi->is_erasure()) {
      st.flags |= CEPH_OSD_FLAG_EC_DIRECT_READ;
      st.actual_pgid.reset_shard(shard_id_t(sub_read.abs_shard));
    } else {
      st.flags |= CEPH_OSD_FLAG_BALANCE_READS;
    }
    st.osd = st.acting[(int)sub_read.abs_shard];

    st.used_replica = (st.acting_primary != st.osd);

    objecter._op_submit(sub_op, sul, &tids[i++]);

    debug_op_summary("sent_op", sub_op, cct);
  }

  ceph_assert(split_read->sub_reads.size() > 0);

  ldout(cct, DBG_LVL) << __func__ << " object_id=" << target.base_oid
    << " assigned parent tid=" << op->tid << dendl;

  return true;
}

bool SplitOp::validate_flags(const pg_pool_t *pi, int flags, CephContext *cct) {
  // Only a multi-zone pool splits a localized read; other localized reads go
  // to the nearest replica, chosen by _calc_target().
  bool localize = (flags & CEPH_OSD_FLAG_LOCALIZE_READS) &&
                  pi->get_num_zones() > 1;
  if (!(flags & CEPH_OSD_FLAG_BALANCE_READS) && !localize) {
    ldout(cct, DBG_LVL) << __func__ << " REJECT: Neither BALANCE_READS nor "
                        << "multi-zone LOCALIZE_READS set" << dendl;
    return false;
  }

  // We really should not have a WRITE flagged as balanced read, but out of
  // paranoia ignore it.
  if (flags & CEPH_OSD_FLAG_WRITE) {
    ldout(cct, DBG_LVL) << __func__ << " REJECT: Flagged as write!" << dendl;
    return false;
  }

  if (pi->has_flag(pg_pool_t::FLAG_CRIMSON)) {
    ldout(cct, DBG_LVL) << __func__ <<" ABORT: Crimson doesn't support"
                                      " direct reads" << dendl;
    return false;
  }

  return true;
}


#undef dout_prefix
#define dout_prefix *_dout << messenger->get_myname() << ".objecter "
