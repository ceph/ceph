// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Ceph contributors
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "gtest/gtest.h"
#include "mds/MDSMap.h"
#include "mon/health_check.h"

namespace {

class TestableMDSMap : public MDSMap {
public:
  using MDSMap::damaged;
  using MDSMap::failed;
  using MDSMap::in;

  void add_up_rank(mds_rank_t rank, mds_gid_t gid, DaemonState state)
  {
    up.emplace(rank, gid);
    auto& info = mds_info[gid];
    info.global_id = gid;
    info.rank = rank;
    info.state = state;
  }
};

} // anonymous namespace

TEST(MDSMap, InRankWithoutDaemonIsDegraded)
{
  TestableMDSMap map;
  map.in = {0, 1, 2, 3, 4};

  EXPECT_TRUE(map.is_degraded());
  EXPECT_FALSE(map.is_resizeable());
}

TEST(MDSMap, DegradedHealthIdentifiesUnassignedRanks)
{
  TestableMDSMap map;
  map.set_fs_name("testfs");
  map.set_max_mds(1);
  map.in = {0, 1, 2, 3, 4};
  map.add_up_rank(0, mds_gid_t(1), MDSMap::STATE_ACTIVE);
  map.failed = {1};
  map.damaged = {2};

  health_check_map_t checks;
  map.get_health_checks(&checks);
  ASSERT_TRUE(checks.checks.contains("FS_DEGRADED"));
  const auto& degraded = checks.checks.at("FS_DEGRADED");
  EXPECT_EQ(1, degraded.count);
  ASSERT_EQ(1u, degraded.detail.size());
  EXPECT_EQ("fs testfs is degraded (no daemon assigned to ranks 3,4)",
            degraded.detail.front());
}

TEST(MDSMap, UpRankOutsideInIsDegraded)
{
  TestableMDSMap map;
  map.in = {1};
  map.add_up_rank(0, mds_gid_t(1), MDSMap::STATE_ACTIVE);

  EXPECT_TRUE(map.is_degraded());
  EXPECT_FALSE(map.is_resizeable());
}

TEST(MDSMap, ReplayingRankIsDegraded)
{
  TestableMDSMap map;
  map.in = {0};
  map.add_up_rank(0, mds_gid_t(1), MDSMap::STATE_REPLAY);

  EXPECT_TRUE(map.is_degraded());
  EXPECT_FALSE(map.is_resizeable());
}

TEST(MDSMap, MatchingInAndUpIsNotDegraded)
{
  TestableMDSMap map;
  map.in = {0};
  map.add_up_rank(0, mds_gid_t(1), MDSMap::STATE_ACTIVE);

  EXPECT_FALSE(map.is_degraded());
  EXPECT_TRUE(map.is_resizeable());
}
