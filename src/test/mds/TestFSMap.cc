// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

/*
 * Tests for the changes of the rank sets of an FSMap.
 */

#include <set>
#include <string>
#include <utility>

#include "gtest/gtest.h"

#include "include/ceph_features.h"
#include "mds/FSMap.h"
#include "mds/MDSMap.h"

namespace {

MDSMap::mds_info_t make_standby(uint64_t id)
{
  const mds_gid_t gid(id);
  MDSMap::mds_info_t info;
  info.global_id = gid;
  info.name = "mds." + std::to_string(gid);
  info.state = MDSMap::STATE_STANDBY;
  info.compat = MDSMap::get_compat_set_default();
  return info;
}

} // namespace

/*
 * A file system with max_mds = 2 and two active ranks, with daemon GIDs
 * 100 and 101 for ranks 0 and 1.
 */
class FSMapTest : public ::testing::Test {
protected:
  FSMap fsmap;
  fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;

  void SetUp() override {
    auto fs = fsmap.create_filesystem("a", 1, 2, CEPH_FEATURES_ALL, false);
    fscid = fsmap.commit_filesystem(FS_CLUSTER_ID_NONE, std::move(fs)).get_fscid();
    fsmap.modify_filesystem(fscid, [](auto&& fs) {
      fs.get_mds_map().set_max_mds(2);
    });
    for (mds_rank_t r = 0; r < 2; ++r) {
      const mds_gid_t gid = mds_gid_t(100 + r);
      fsmap.insert(make_standby(gid));
      fsmap.promote(gid, fscid, r);
      fsmap.modify_daemon(gid, [](auto& info) {
        info.state = MDSMap::STATE_ACTIVE;
      });
    }
    fsmap.sanity();
  }

  const MDSMap& mdsmap() const {
    return fsmap.get_filesystem(fscid).get_mds_map();
  }

  std::set<mds_rank_t> in_set() const {
    std::set<mds_rank_t> s;
    mdsmap().get_mds_set(s);
    return s;
  }
  std::set<mds_rank_t> failed_set() const {
    std::set<mds_rank_t> s;
    mdsmap().get_failed_mds_set(s);
    return s;
  }
  std::set<mds_rank_t> damaged_set() const {
    std::set<mds_rank_t> s;
    mdsmap().get_damaged_mds_set(s);
    return s;
  }
  std::set<mds_rank_t> stopped_set() const {
    std::set<mds_rank_t> s;
    mdsmap().get_stopped_mds_set(s);
    return s;
  }
};

TEST_F(FSMapTest, PromoteFailedRank)
{
  // the daemon of rank 1 fails, and a standby replays the rank
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.sanity();
  ASSERT_EQ((std::set<mds_rank_t>{1}), failed_set());

  fsmap.insert(make_standby(200));
  fsmap.promote(mds_gid_t(200), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_REPLAY, mdsmap().get_state(1));
  EXPECT_TRUE(failed_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1}), in_set());
}

TEST_F(FSMapTest, PromoteRepairedStartingRank)
{
  // "max_mds 1" stops rank 1, then "max_mds 2" starts it again
  fsmap.stop(mds_gid_t(101));
  fsmap.sanity();
  fsmap.insert(make_standby(200));
  fsmap.promote(mds_gid_t(200), fscid, 1);
  fsmap.sanity();
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));

  // the daemon reports down:damaged in up:starting. Rank 1 is the highest
  // rank: it goes to the stopped set and to the damaged set.
  fsmap.damaged(mds_gid_t(200), 0);
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{0}), in_set());
  EXPECT_EQ((std::set<mds_rank_t>{1}), stopped_set());
  EXPECT_EQ((std::set<mds_rank_t>{1}), damaged_set());

  // "ceph mds repaired a:1" makes the rank failed
  EXPECT_TRUE(fsmap.undamaged(fscid, 1));
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{1}), failed_set());
  EXPECT_TRUE(damaged_set().empty());

  // a standby takes the failed rank (MDSMonitor::maybe_promote_standby()).
  // The rank is also in the stopped set, so it starts like a stopped rank.
  // An up rank must not stay in the failed set.
  fsmap.insert(make_standby(201));
  fsmap.promote(mds_gid_t(201), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));
  EXPECT_TRUE(mdsmap().is_up(1));
  EXPECT_TRUE(failed_set().empty());
  EXPECT_TRUE(stopped_set().empty());
  EXPECT_TRUE(damaged_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1}), in_set());
}
