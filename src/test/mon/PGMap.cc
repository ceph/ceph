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
#include "include/stringify.h"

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

namespace {
  // with a null CephContext, deltas are not smoothed: each delta covers
  // exactly the last incremental applied
  pg_stat_t make_pg_stat(int32_t primary, epoch_t mapping_epoch,
                         uint64_t state, int64_t objects_recovered,
                         int64_t bytes_recovered)
  {
    pg_stat_t s;
    s.acting_primary = primary;
    s.up_primary = primary;
    s.mapping_epoch = mapping_epoch;
    s.state = state;
    s.stats.sum.num_objects = 1000;
    s.stats.sum.num_bytes = 1 << 30;
    s.stats.sum.num_objects_recovered = objects_recovered;
    s.stats.sum.num_bytes_recovered = bytes_recovered;
    return s;
  }

  void apply(PGMap& pg_map, time_t t,
             const std::map<pg_t, pg_stat_t>& updates,
             const std::set<pg_t>& removes = {})
  {
    PGMap::Incremental inc;
    inc.version = pg_map.version + 1;
    inc.stamp = utime_t(t, 0);
    for (auto& [pgid, s] : updates) {
      inc.pg_stat_updates[pgid] = s;
    }
    for (auto& pgid : removes) {
      inc.pg_remove.insert(pgid);
    }
    pg_map.apply_incremental(nullptr, inc);
  }

  int64_t pool_bytes_recovered_delta(PGMap& pg_map, int64_t pool)
  {
    return pg_map.per_pool_sum_delta[pool].first.stats.sum.num_bytes_recovered;
  }

  int64_t total_bytes_recovered_delta(const PGMap& pg_map)
  {
    return pg_map.pg_sum_delta.stats.sum.num_bytes_recovered;
  }

  constexpr uint64_t ACTIVE = PG_STATE_ACTIVE | PG_STATE_CLEAN;
  constexpr int64_t LIFETIME = 50ll << 40;  // 50 TiB recovered so far
}

// A PG's lifetime *_recovered counters are reported by its current
// primary, and other OSDs may hold stale copies of them.  A change of
// primary must not be mistaken for recovery progress.
TEST(pgmap, recovery_delta_ignores_primary_change)
{
  PGMap pg_map;
  const pg_t pga(0, 1), pgb(1, 1);
  time_t t = 1000;

  apply(pg_map, t, {{pga, make_pg_stat(0, 10, ACTIVE, 1000, LIFETIME)},
                    {pgb, make_pg_stat(1, 10, ACTIVE, 0, 0)}});
  // real recovery progress on the same primary is counted
  apply(pg_map, t += 2, {{pga, make_pg_stat(0, 10, ACTIVE, 1001, LIFETIME + 4096)}});
  ASSERT_EQ(4096, pool_bytes_recovered_delta(pg_map, 1));
  ASSERT_EQ(4096, total_bytes_recovered_delta(pg_map));

  // osd.0 goes down; osd.2 takes over with a stale copy of the counters
  apply(pg_map, t += 2, {{pga, make_pg_stat(2, 11, PG_STATE_PEERING, 0, 0)}});
  ASSERT_EQ(0, pool_bytes_recovered_delta(pg_map, 1));
  ASSERT_EQ(0, total_bytes_recovered_delta(pg_map));
  apply(pg_map, t += 2, {{pga, make_pg_stat(2, 11, ACTIVE, 0, 0)}});
  ASSERT_EQ(0, pool_bytes_recovered_delta(pg_map, 1));

  // osd.0 comes back and becomes primary again with its own copy: this
  // used to be reported as 50 TiB recovered in 2 seconds
  apply(pg_map, t += 2, {{pga, make_pg_stat(0, 12, PG_STATE_PEERING, 1001, LIFETIME + 4096)}});
  ASSERT_EQ(0, pool_bytes_recovered_delta(pg_map, 1));
  ASSERT_EQ(0, total_bytes_recovered_delta(pg_map));

  // the new primary adopting another copy while peering in the same
  // interval is not recovery progress either
  apply(pg_map, t += 2, {{pga, make_pg_stat(0, 12, PG_STATE_ACTIVE, 1002, LIFETIME + 8192)}});
  ASSERT_EQ(0, pool_bytes_recovered_delta(pg_map, 1));

  // once active, progress is counted again, also alongside other PGs
  apply(pg_map, t += 2, {{pga, make_pg_stat(0, 12, ACTIVE, 1003, LIFETIME + 12288)},
                         {pgb, make_pg_stat(1, 10, ACTIVE, 1, 100)}});
  ASSERT_EQ(4196, pool_bytes_recovered_delta(pg_map, 1));
  ASSERT_EQ(4196, total_bytes_recovered_delta(pg_map));
}

// a PG that appears in or disappears from the map (e.g. pg_num changes, or
// the mgr hearing from it for the first time) must not be counted as
// recovery either
TEST(pgmap, recovery_delta_ignores_added_and_removed_pgs)
{
  PGMap pg_map;
  const pg_t pga(0, 1), pgb(1, 1), pgc(2, 1);
  time_t t = 1000;

  apply(pg_map, t, {{pga, make_pg_stat(0, 10, ACTIVE, 0, 0)}});
  apply(pg_map, t += 2, {{pga, make_pg_stat(0, 10, ACTIVE, 1, 100)},
                         {pgb, make_pg_stat(1, 10, ACTIVE, 1000, LIFETIME)}});
  ASSERT_EQ(100, pool_bytes_recovered_delta(pg_map, 1));
  ASSERT_EQ(100, total_bytes_recovered_delta(pg_map));

  apply(pg_map, t += 2, {{pgc, make_pg_stat(2, 10, ACTIVE, 1000, LIFETIME)},
                         {pga, make_pg_stat(0, 10, ACTIVE, 2, 200)}},
        {pgb});
  ASSERT_EQ(100, pool_bytes_recovered_delta(pg_map, 1));
  ASSERT_EQ(100, total_bytes_recovered_delta(pg_map));
}
