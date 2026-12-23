// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Inktank <info@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public
 * License version 2, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "mon/PGMap.h"

#include <iomanip>  // for std::fixed, std::setprecision

#include "gtest/gtest.h"

#include "common/TextTable.h"
#include "global/global_context.h"
#include "include/stringify.h"
#include "osd/OSDMap.h"

using namespace std;

namespace {
  class CheckTextTable : public TextTable {
  public:
    explicit CheckTextTable(bool verbose) {
      for (int i = 0; i < 5; i++) {
        define_column("", TextTable::LEFT, TextTable::LEFT);
      }
      if (verbose) {
        for (int i = 0; i < 9; i++) {
          define_column("", TextTable::LEFT, TextTable::LEFT);
        }
      }
    }
    const string& get(unsigned r, unsigned c) const {
      ceph_assert(r < row.size());
      ceph_assert(c < row[r].size());
      return row[r][c];
    }
  };

  // copied from PGMap.cc
  string percentify(float a) {
    stringstream ss;
    if (a < 0.01)
      ss << "0";
    else
      ss << std::fixed << std::setprecision(2) << a;
    return ss.str();
  }
}

// dump_object_stat_sum() is called by "ceph df" command
// with table, without formatter, verbose = true, not empty, avail > 0
TEST(pgmap, dump_object_stat_sum_0)
{
  bool verbose = true;
  CheckTextTable tbl(verbose);
  pool_stat_t pool_stat;
  object_stat_sum_t& sum = pool_stat.stats.sum;
  sum.num_bytes = 42 * 1024 * 1024;
  sum.num_objects = 42;
  sum.num_objects_degraded = 13; // there are 13 missings + not_yet_backfilled
  sum.num_objects_dirty = 2;
  sum.num_rd = 100;
  sum.num_rd_kb = 123;
  sum.num_wr = 101;
  sum.num_wr_kb = 321;    
  pool_stat.num_store_stats = 3;
  store_statfs_t &statfs = pool_stat.store_stats;
  statfs.data_stored = 40 * 1024 * 1024;
  statfs.allocated = 41 * 1024 * 1024 * 2;
  statfs.data_compressed_allocated = 4334;
  statfs.data_compressed_original = 1213;

  sum.calc_copies(3); // assuming we have 3 copies for each obj
  // nominal amount of space available for new objects in this pool
  uint64_t avail = 2016 * 1024 * 1024;
  pg_pool_t pool;
  pool.quota_max_objects = 2000;
  pool.quota_max_bytes = 2000 * 1024 * 1024;
  pool.size = 2;
  pool.type = pg_pool_t::TYPE_REPLICATED;
  pool.tier_of = 0;
  PGMap::dump_object_stat_sum(tbl, nullptr, pool_stat, avail,
			      pool.get_size(), verbose, true, true, &pool);

  float used_percent = (float)statfs.allocated /
    (statfs.allocated + avail) * 100;

  unsigned col = 0;
  ASSERT_EQ(stringify(byte_u_t(statfs.data_stored/pool.get_size())), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(statfs.data_stored/pool.get_size())), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(si_u_t(sum.num_objects)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(statfs.allocated)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(statfs.allocated)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(percentify(used_percent), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(avail/pool.get_size())), tbl.get(0, col++));
  ASSERT_EQ(stringify(si_u_t(pool.quota_max_objects)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(pool.quota_max_bytes)), tbl.get(0, col++));
  ASSERT_EQ(stringify(si_u_t(sum.num_objects_dirty)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(statfs.data_compressed_allocated)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(statfs.data_compressed_original)), tbl.get(0, col++));
}

// with table, without formatter, verbose = true, empty, avail > 0
TEST(pgmap, dump_object_stat_sum_1)
{
  bool verbose = true;
  CheckTextTable tbl(verbose);
  pool_stat_t pool_stat;
  object_stat_sum_t& sum = pool_stat.stats.sum; // zero by default
  ASSERT_TRUE(sum.is_zero());
  // nominal amount of space available for new objects in this pool
  uint64_t avail = 2016 * 1024 * 1024;
  pg_pool_t pool;
  pool.quota_max_objects = 2000;
  pool.quota_max_bytes = 2000 * 1024 * 1024;
  pool.size = 2;
  pool.type = pg_pool_t::TYPE_REPLICATED;
  pool.tier_of = 0;
  PGMap::dump_object_stat_sum(tbl, nullptr, pool_stat, avail,
			      pool.get_size(), verbose, true, true, &pool);
  unsigned col = 0;
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(si_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(percentify(0), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(avail/pool.size)), tbl.get(0, col++));
  ASSERT_EQ(stringify(si_u_t(pool.quota_max_objects)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(pool.quota_max_bytes)), tbl.get(0, col++));
  ASSERT_EQ(stringify(si_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
}

// with table, without formatter, verbose = false, empty, avail = 0
TEST(pgmap, dump_object_stat_sum_2)
{
  bool verbose = false;
  CheckTextTable tbl(verbose);
  pool_stat_t pool_stat;
  object_stat_sum_t& sum = pool_stat.stats.sum; // zero by default
  ASSERT_TRUE(sum.is_zero());
  // nominal amount of space available for new objects in this pool
  uint64_t avail = 0;
  pg_pool_t pool;
  pool.quota_max_objects = 2000;
  pool.quota_max_bytes = 2000 * 1024 * 1024;
  pool.size = 2;
  pool.type = pg_pool_t::TYPE_REPLICATED;

  PGMap::dump_object_stat_sum(tbl, nullptr, pool_stat, avail,
			      pool.get_size(), verbose, true, true, &pool);  
  unsigned col = 0;
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(si_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(0)), tbl.get(0, col++));
  ASSERT_EQ(percentify(0), tbl.get(0, col++));
  ASSERT_EQ(stringify(byte_u_t(avail/pool.size)), tbl.get(0, col++));
}

// When a PG has been merged into another one, a snap that only one of them had
// purged does not count as purged until the merged PG says so.
TEST(pgmap, purged_snaps_after_merge)
{
  constexpr int64_t POOL = 1;
  OSDMap osdmap;
  uuid_d fsid;
  osdmap.build_simple(g_ceph_context, 0, fsid, 1);
  auto set_pg_num = [&](unsigned pg_num, pg_merge_meta_t merge_meta = {}) {
    OSDMap::Incremental inc(osdmap.get_epoch() + 1);
    inc.fsid = osdmap.get_fsid();
    inc.new_pool_max = POOL;
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.set_pg_num(pg_num);
    pool.set_pgp_num(1);
    pool.last_change = inc.epoch;
    pool.last_pg_merge_meta = merge_meta;
    inc.new_pools[POOL] = pool;
    inc.new_pool_names[POOL] = "pool";
    osdmap.apply_incremental(inc);
  };

  PGMap pgmap;
  auto apply = [&](PGMap::Incremental &inc) {
    inc.version = pgmap.version + 1;
    pgmap.apply_incremental(g_ceph_context, inc);
    pgmap.calc_purged_snaps();
  };
  auto is_purged = [&](snapid_t snap) {
    auto p = pgmap.purged_snaps.find(POOL);
    return p != pgmap.purged_snaps.end() && p->second.contains(snap);
  };

  // all PGs have purged snap 1, but only the targets 0 and 1 have purged 2
  set_pg_num(4);
  {
    PGMap::Incremental inc;
    for (unsigned ps = 0; ps < 4; ++ps) {
      auto &stat = inc.pg_stat_updates[pg_t(ps, POOL)];
      stat.state = PG_STATE_ACTIVE | PG_STATE_CLEAN;
      stat.reported_epoch = osdmap.get_epoch();
      stat.reported_seq = 5;
      stat.purged_snaps.insert(1);
      if (ps < 2) {
	stat.purged_snaps.insert(2);
      }
    }
    apply(inc);
  }
  EXPECT_TRUE(is_purged(1));
  EXPECT_FALSE(is_purged(2));

  // PG 3 and then PG 2 merge. The mgr gets both maps, and one more, at once.
  pg_merge_meta_t merge_meta;
  merge_meta.source_pgid = pg_t(2, POOL);
  merge_meta.ready_epoch = osdmap.get_epoch() + 2;
  set_pg_num(3);
  set_pg_num(2, merge_meta);
  set_pg_num(2, merge_meta);
  ASSERT_LT(merge_meta.ready_epoch, osdmap.get_epoch());
  {
    PGMap::Incremental inc;
    // reported, but not applied yet
    auto &stat = inc.pg_stat_updates[pg_t(3, POOL)];
    stat.state = PG_STATE_ACTIVE | PG_STATE_CLEAN;
    stat.purged_snaps.insert(1);
    PGMapUpdater::check_osd_map(g_ceph_context, osdmap, pgmap, &inc);
    apply(inc);
  }
  EXPECT_EQ(pgmap.pg_stat.size(), 2u);
  EXPECT_TRUE(is_purged(1));
  EXPECT_FALSE(is_purged(2));
  // A report from before the merge is older, and one of the merged PG newer,
  // also if the PG has not seen the newest map.
  const std::pair<epoch_t, version_t> merge_version(merge_meta.ready_epoch, 0);
  for (const auto &[pgid, stat] : pgmap.pg_stat) {
    EXPECT_EQ(stat.get_version_pair(), merge_version) << pgid;
  }

  // PG 1 merges, and the merge after that is stopped: the pool does not have
  // the epoch of the merge any more.
  set_pg_num(1);
  {
    PGMap::Incremental inc;
    PGMapUpdater::check_osd_map(g_ceph_context, osdmap, pgmap, &inc);
    apply(inc);
  }
  ASSERT_EQ(pgmap.pg_stat.size(), 1u);
  EXPECT_EQ(pgmap.pg_stat.begin()->second.get_version_pair(),
	    std::make_pair(osdmap.get_epoch(), version_t(0)));
}

// The last report of a merge target has no purged snaps. A later one, which is
// also from before the merge, must be ignored all the same.
TEST(pgmap, version_of_merge_target_without_purged_snaps)
{
  constexpr int64_t POOL = 1;
  const pg_t target(0, POOL);
  const pg_t source(1, POOL);
  // whether the merged PG has reported before the mgr handles the map
  for (bool reported : {false, true}) {
    OSDMap osdmap;
    uuid_d fsid;
    osdmap.build_simple(g_ceph_context, 0, fsid, 1);
    const epoch_t merge_epoch = osdmap.get_epoch() + 1;
    OSDMap::Incremental osdmap_inc(merge_epoch);
    osdmap_inc.fsid = osdmap.get_fsid();
    osdmap_inc.new_pool_max = POOL;
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    pool.last_change = merge_epoch;
    pool.last_pg_merge_meta.source_pgid = source;
    pool.last_pg_merge_meta.ready_epoch = merge_epoch;
    osdmap_inc.new_pools[POOL] = pool;
    osdmap_inc.new_pool_names[POOL] = "pool";
    osdmap.apply_incremental(osdmap_inc);

    PGMap pgmap;
    PGMap::Incremental inc;
    inc.version = 1;
    for (pg_t pgid : {target, source}) {
      auto &stat = inc.pg_stat_updates[pgid];
      stat.state = PG_STATE_ACTIVE | PG_STATE_CLEAN;
      stat.reported_epoch = merge_epoch - 1;
      stat.reported_seq = 5;
    }
    if (reported) {
      auto &stat = inc.pg_stat_updates[target];
      stat.reported_epoch = merge_epoch;
      stat.reported_seq = 1;
      stat.purged_snaps.insert(1);
    }
    pgmap.apply_incremental(g_ceph_context, inc);

    PGMap::Incremental merge_inc;
    merge_inc.version = 2;
    PGMapUpdater::check_osd_map(g_ceph_context, osdmap, pgmap, &merge_inc);
    pgmap.apply_incremental(g_ceph_context, merge_inc);

    ASSERT_EQ(pgmap.pg_stat.size(), 1u);
    const auto &stat = pgmap.pg_stat.at(target);
    EXPECT_EQ(stat.reported_epoch, merge_epoch);
    EXPECT_EQ(stat.reported_seq, reported ? 1u : 0u);
    EXPECT_EQ(stat.purged_snaps.contains(1), reported);
  }
}
