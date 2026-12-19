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

#include "common/Clock.h"
#include "common/JSONFormatter.h"
#include "common/TextTable.h"
#include "global/global_context.h"
#include "include/stringify.h"
#include "mon/health_check.h"
#include "osd/OSDMap.h"

#include <algorithm>
#include <tuple>
#include <vector>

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

namespace {
// PGs on both sides of each scrub cutoff, for "pg stat" and the
// PG_NOT_SCRUBBED and PG_NOT_DEEP_SCRUBBED health checks. Pool 1 uses the
// global intervals of a week: a PG is overdue after 10.5 days for a scrub
// and 12.25 days for a deep scrub. Pool 2 sets an hour and two hours:
// overdue after 1.5 hours and 3.5 hours. TearDown() puts back every option
// a test sets, also when an assertion fails.
class OverdueScrubs : public ::testing::Test {
protected:
  static constexpr double hour = 60 * 60;
  static constexpr double day = 24 * hour;
  using pg_ages_t = std::vector<std::tuple<pg_t, double, double>>;

  // 1.0 in time, 1.1 both overdue, 1.2 deep scrub overdue, 1.3 in time,
  // 2.0 in time, 2.1 both overdue, 2.2 in time, 2.3 scrub overdue
  const pg_ages_t mixed = {
    {pg_t(0, 1), 0, 0},
    {pg_t(1, 1), 30 * day, 31 * day},
    {pg_t(2, 1), 1 * day, 30 * day},
    {pg_t(3, 1), 9 * day, 11 * day},
    {pg_t(0, 2), 0, 0},
    {pg_t(1, 2), 1 * day, 1 * day},
    {pg_t(2, 2), 1 * hour, 3 * hour},
    {pg_t(3, 2), 2 * hour, 1 * hour},
  };

  CephContext *cct = g_ceph_context;
  const utime_t now = ceph_clock_now();
  OSDMap osdmap;
  map<string, string> saved_conf;

  void set_conf(const string& name, const string& value) {
    if (!saved_conf.contains(name)) {
      string old;
      ASSERT_EQ(0, cct->_conf.get_val(name, &old)) << name;
      saved_conf[name] = old;
    }
    cct->_conf.set_val_or_die(name, value);
    cct->_conf.apply_changes(nullptr);
  }

  void SetUp() override {
    set_conf("osd_scrub_max_interval", "604800");
    set_conf("osd_deep_scrub_interval", "604800");
    set_conf("mon_warn_pg_not_scrubbed_ratio", "0.5");
    set_conf("mon_warn_pg_not_deep_scrubbed_ratio", "0.75");
    set_conf("mon_health_max_detail", "50");

    uuid_d fsid;
    osdmap.build_simple(cct, 0, fsid, 3);
    OSDMap::Incremental pool_inc(osdmap.get_epoch() + 1);
    pool_inc.fsid = osdmap.get_fsid();
    pool_inc.new_pool_max = 2;
    for (int64_t id : {1, 2}) {
      pg_pool_t empty;
      pg_pool_t *pool = pool_inc.get_new_pool(id, &empty);
      pool->size = 3;
      pool->set_pg_num(4);
      pool->set_pgp_num(4);
      pool->type = pg_pool_t::TYPE_REPLICATED;
      pool->crush_rule = 0;
      pool_inc.new_pool_names[id] = "pool" + stringify(id);
    }
    pool_inc.new_pools[2].opts.set(pool_opts_t::SCRUB_MAX_INTERVAL, 1 * hour);
    pool_inc.new_pools[2].opts.set(pool_opts_t::DEEP_SCRUB_INTERVAL,
                                   2 * hour);
    osdmap.apply_incremental(pool_inc);
  }

  void TearDown() override {
    for (const auto& [name, value] : saved_conf) {
      cct->_conf.set_val_or_die(name, value);
    }
    cct->_conf.apply_changes(nullptr);
  }

  utime_t ago(double age) const {
    utime_t t = now;
    t -= age;
    return t;
  }

  // {pgid, age of the last scrub, age of the last deep scrub}
  void build(PGMap& pg_map, const pg_ages_t& pgs) const {
    PGMap::Incremental inc;
    inc.version = pg_map.version + 1;
    for (const auto& [pgid, scrub_age, deep_scrub_age] : pgs) {
      pg_stat_t& stat = inc.pg_stat_updates[pgid];
      stat.state = PG_STATE_ACTIVE | PG_STATE_CLEAN;
      stat.last_scrub_stamp = ago(scrub_age);
      stat.last_deep_scrub_stamp = ago(deep_scrub_age);
    }
    pg_map.apply_incremental(cct, inc);
  }

  PGMap::overdue_scrubs_t overdue(const PGMap& pg_map,
                                  set<pg_t> *not_scrubbed,
                                  set<pg_t> *not_deep_scrubbed) const {
    return pg_map.get_overdue_scrubs(
      cct, osdmap, now,
      [=](const pg_t& pgid, const pg_stat_t&) {
        not_scrubbed->insert(pgid);
      },
      [=](const pg_t& pgid, const pg_stat_t&) {
        not_deep_scrubbed->insert(pgid);
      });
  }

  health_check_map_t health(const PGMap& pg_map) const {
    health_check_map_t checks;
    pg_map.get_health_checks(cct, osdmap, &checks);
    return checks;
  }

  string pg_stat_text(const PGMap& pg_map) const {
    cmdmap_t cmdmap;
    stringstream ss;
    bufferlist odata;
    EXPECT_EQ(0, process_pg_map_command("pg stat", cmdmap, pg_map, osdmap,
                                        nullptr, &ss, &odata));
    return odata.to_str();
  }

  // a key's value in the "pg stat" JSON, or -1 if the key is missing
  long pg_stat_json(const PGMap& pg_map, const string& key) const {
    ceph::JSONFormatter f;
    cmdmap_t cmdmap;
    stringstream ss;
    bufferlist odata;
    EXPECT_EQ(0, process_pg_map_command("pg stat", cmdmap, pg_map, osdmap,
                                        &f, &ss, &odata));
    const string out = odata.to_str();
    const string k = "\"" + key + "\":";
    const auto p = out.find(k);
    return p == string::npos ? -1 : std::stol(out.substr(p + k.size()));
  }

  static bool has_line(const health_check_t& check, const string& line) {
    return std::find(check.detail.begin(), check.detail.end(), line) !=
      check.detail.end();
  }
};
}

TEST_F(OverdueScrubs, counts_detail_and_pg_stat_agree)
{
  PGMap pg_map;
  build(pg_map, mixed);

  set<pg_t> not_scrubbed, not_deep_scrubbed;
  const auto o = overdue(pg_map, &not_scrubbed, &not_deep_scrubbed);
  EXPECT_EQ(3u, o.not_scrubbed);
  EXPECT_EQ(3u, o.not_deep_scrubbed);
  EXPECT_EQ((set<pg_t>{pg_t(1, 1), pg_t(1, 2), pg_t(3, 2)}), not_scrubbed);
  EXPECT_EQ((set<pg_t>{pg_t(1, 1), pg_t(2, 1), pg_t(1, 2)}),
            not_deep_scrubbed);

  auto checks = health(pg_map);
  ASSERT_EQ(1u, checks.checks.count("PG_NOT_SCRUBBED"));
  ASSERT_EQ(1u, checks.checks.count("PG_NOT_DEEP_SCRUBBED"));
  const auto& scrub = checks.checks["PG_NOT_SCRUBBED"];
  const auto& deep = checks.checks["PG_NOT_DEEP_SCRUBBED"];
  EXPECT_EQ(3, scrub.count);
  EXPECT_EQ("3 pgs not scrubbed in time", scrub.summary);
  EXPECT_EQ(3u, scrub.detail.size());
  const string scrub_line =
    "pg 1.1 not scrubbed since " + stringify(ago(30 * day));
  EXPECT_TRUE(has_line(scrub, scrub_line)) << scrub_line;
  EXPECT_EQ(3, deep.count);
  EXPECT_EQ("3 pgs not deep-scrubbed in time", deep.summary);
  EXPECT_EQ(3u, deep.detail.size());
  const string deep_line =
    "pg 1.1 not deep-scrubbed since " + stringify(ago(31 * day));
  EXPECT_TRUE(has_line(deep, deep_line)) << deep_line;

  const string text = pg_stat_text(pg_map);
  EXPECT_NE(string::npos,
            text.find("; 3 pgs not scrubbed in time"
                      "; 3 pgs not deep-scrubbed in time")) << text;
  EXPECT_EQ(3, pg_stat_json(pg_map, "num_pgs_not_scrubbed"));
  EXPECT_EQ(3, pg_stat_json(pg_map, "num_pgs_not_deep_scrubbed"));
}

// No PGs overdue: no health checks, nothing added to the text, and both
// JSON keys present at 0
TEST_F(OverdueScrubs, none_overdue)
{
  PGMap pg_map;
  build(pg_map, {{pg_t(0, 1), 0, 0}, {pg_t(1, 1), 1 * day, 1 * day},
                 {pg_t(0, 2), 0, 0}, {pg_t(1, 2), 1 * hour, 1 * hour}});

  set<pg_t> not_scrubbed, not_deep_scrubbed;
  const auto o = overdue(pg_map, &not_scrubbed, &not_deep_scrubbed);
  EXPECT_EQ(0u, o.not_scrubbed);
  EXPECT_EQ(0u, o.not_deep_scrubbed);
  EXPECT_TRUE(not_scrubbed.empty());
  EXPECT_TRUE(not_deep_scrubbed.empty());

  auto checks = health(pg_map);
  EXPECT_EQ(0u, checks.checks.count("PG_NOT_SCRUBBED"));
  EXPECT_EQ(0u, checks.checks.count("PG_NOT_DEEP_SCRUBBED"));

  const string text = pg_stat_text(pg_map);
  EXPECT_EQ(string::npos, text.find("scrubbed in time")) << text;
  EXPECT_EQ(0, pg_stat_json(pg_map, "num_pgs_not_scrubbed"));
  EXPECT_EQ(0, pg_stat_json(pg_map, "num_pgs_not_deep_scrubbed"));
}

// Only scrubs overdue: the text has no deep scrub clause
TEST_F(OverdueScrubs, only_scrubs_overdue)
{
  PGMap pg_map;
  build(pg_map, {{pg_t(0, 2), 0, 0}, {pg_t(3, 2), 2 * hour, 1 * hour}});

  auto checks = health(pg_map);
  EXPECT_EQ(1, checks.checks["PG_NOT_SCRUBBED"].count);
  EXPECT_EQ(0u, checks.checks.count("PG_NOT_DEEP_SCRUBBED"));

  const string text = pg_stat_text(pg_map);
  EXPECT_NE(string::npos, text.find("; 1 pgs not scrubbed in time")) << text;
  EXPECT_EQ(string::npos, text.find("deep-scrubbed in time")) << text;
  EXPECT_EQ(1, pg_stat_json(pg_map, "num_pgs_not_scrubbed"));
  EXPECT_EQ(0, pg_stat_json(pg_map, "num_pgs_not_deep_scrubbed"));
}

// mon_health_max_detail caps the detail lines of each check, and the last
// line counts the rest
TEST_F(OverdueScrubs, max_detail)
{
  set_conf("mon_health_max_detail", "2");
  PGMap pg_map;
  build(pg_map, mixed);

  auto checks = health(pg_map);
  for (const char *code : {"PG_NOT_SCRUBBED", "PG_NOT_DEEP_SCRUBBED"}) {
    ASSERT_EQ(1u, checks.checks.count(code)) << code;
    const auto& check = checks.checks[code];
    EXPECT_EQ(3, check.count) << code;
    ASSERT_EQ(3u, check.detail.size()) << code;
    EXPECT_EQ("1 more pgs... ", check.detail.back()) << code;
  }
}

// A ratio of 0 turns that health check off, and "pg stat" reports 0
TEST_F(OverdueScrubs, scrub_ratio_0)
{
  set_conf("mon_warn_pg_not_scrubbed_ratio", "0");
  PGMap pg_map;
  build(pg_map, mixed);

  set<pg_t> not_scrubbed, not_deep_scrubbed;
  const auto o = overdue(pg_map, &not_scrubbed, &not_deep_scrubbed);
  EXPECT_EQ(0u, o.not_scrubbed);
  EXPECT_EQ(3u, o.not_deep_scrubbed);
  EXPECT_TRUE(not_scrubbed.empty());

  auto checks = health(pg_map);
  EXPECT_EQ(0u, checks.checks.count("PG_NOT_SCRUBBED"));
  EXPECT_EQ(3, checks.checks["PG_NOT_DEEP_SCRUBBED"].count);

  const string text = pg_stat_text(pg_map);
  EXPECT_EQ(string::npos, text.find("not scrubbed in time")) << text;
  EXPECT_NE(string::npos, text.find("; 3 pgs not deep-scrubbed in time"))
    << text;
  EXPECT_EQ(0, pg_stat_json(pg_map, "num_pgs_not_scrubbed"));
  EXPECT_EQ(3, pg_stat_json(pg_map, "num_pgs_not_deep_scrubbed"));
}

TEST_F(OverdueScrubs, deep_ratio_0)
{
  set_conf("mon_warn_pg_not_deep_scrubbed_ratio", "0");
  PGMap pg_map;
  build(pg_map, mixed);

  set<pg_t> not_scrubbed, not_deep_scrubbed;
  const auto o = overdue(pg_map, &not_scrubbed, &not_deep_scrubbed);
  EXPECT_EQ(3u, o.not_scrubbed);
  EXPECT_EQ(0u, o.not_deep_scrubbed);
  EXPECT_TRUE(not_deep_scrubbed.empty());

  auto checks = health(pg_map);
  EXPECT_EQ(3, checks.checks["PG_NOT_SCRUBBED"].count);
  EXPECT_EQ(0u, checks.checks.count("PG_NOT_DEEP_SCRUBBED"));

  const string text = pg_stat_text(pg_map);
  EXPECT_NE(string::npos, text.find("; 3 pgs not scrubbed in time")) << text;
  EXPECT_EQ(string::npos, text.find("deep-scrubbed in time")) << text;
  EXPECT_EQ(3, pg_stat_json(pg_map, "num_pgs_not_scrubbed"));
  EXPECT_EQ(0, pg_stat_json(pg_map, "num_pgs_not_deep_scrubbed"));
}

TEST_F(OverdueScrubs, both_ratios_0)
{
  set_conf("mon_warn_pg_not_scrubbed_ratio", "0");
  set_conf("mon_warn_pg_not_deep_scrubbed_ratio", "0");
  PGMap pg_map;
  build(pg_map, mixed);

  set<pg_t> not_scrubbed, not_deep_scrubbed;
  const auto o = overdue(pg_map, &not_scrubbed, &not_deep_scrubbed);
  EXPECT_EQ(0u, o.not_scrubbed);
  EXPECT_EQ(0u, o.not_deep_scrubbed);
  EXPECT_TRUE(not_scrubbed.empty());
  EXPECT_TRUE(not_deep_scrubbed.empty());

  auto checks = health(pg_map);
  EXPECT_EQ(0u, checks.checks.count("PG_NOT_SCRUBBED"));
  EXPECT_EQ(0u, checks.checks.count("PG_NOT_DEEP_SCRUBBED"));

  const string text = pg_stat_text(pg_map);
  EXPECT_EQ(string::npos, text.find("scrubbed in time")) << text;
  EXPECT_EQ(0, pg_stat_json(pg_map, "num_pgs_not_scrubbed"));
  EXPECT_EQ(0, pg_stat_json(pg_map, "num_pgs_not_deep_scrubbed"));
}

// A PG whose pool is not in the OSDMap is not counted
TEST_F(OverdueScrubs, pool_not_in_osdmap)
{
  pg_ages_t pgs = mixed;
  pgs.emplace_back(pg_t(0, 9), 30 * day, 30 * day);
  PGMap pg_map;
  build(pg_map, pgs);

  set<pg_t> not_scrubbed, not_deep_scrubbed;
  const auto o = overdue(pg_map, &not_scrubbed, &not_deep_scrubbed);
  EXPECT_EQ(3u, o.not_scrubbed);
  EXPECT_EQ(3u, o.not_deep_scrubbed);
  EXPECT_EQ(0u, not_scrubbed.count(pg_t(0, 9)));
  EXPECT_EQ(0u, not_deep_scrubbed.count(pg_t(0, 9)));

  auto checks = health(pg_map);
  EXPECT_EQ(3, checks.checks["PG_NOT_SCRUBBED"].count);
  EXPECT_EQ(3, checks.checks["PG_NOT_DEEP_SCRUBBED"].count);
  EXPECT_EQ(3, pg_stat_json(pg_map, "num_pgs_not_scrubbed"));
  EXPECT_EQ(3, pg_stat_json(pg_map, "num_pgs_not_deep_scrubbed"));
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
