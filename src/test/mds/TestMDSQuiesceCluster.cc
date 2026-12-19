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
 * Tests for the quiesce db cluster that MDSMap::calc_quiesce_db_cluster()
 * calculates from the daemons of an MDSMap.
 */

#include <initializer_list>
#include <string>
#include <tuple>
#include <unordered_set>
#include <utility>

#include "gtest/gtest.h"

#include "include/ceph_features.h"
#include "include/ceph_fs.h"
#include "mds/FSMap.h"
#include "mds/MDSMap.h"

using State = MDSMap::DaemonState;

namespace {

constexpr uint64_t FEATURES_PRE_VAMPIRE =
  CEPH_FEATURES_ALL & ~CEPH_FEATURE_SERVER_VAMPIRE;
// A peer of Luminous to Nautilus has bit 53 (ERASURE_CODE_PLUGINS_V3),
// which is also the bit of SERVER_VAMPIRE, but not SERVER_OCTOPUS.
constexpr uint64_t FEATURES_NAUTILUS =
  CEPH_FEATURES_ALL & ~CEPH_FEATURE_SERVER_OCTOPUS;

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

using QdbMembers = std::unordered_set<mds_gid_t>;

QdbMembers qdb_members(std::initializer_list<uint64_t> gids)
{
  QdbMembers s;
  for (auto g : gids)
    s.insert(mds_gid_t(g));
  return s;
}

} // namespace

/*
 * A file system with max_mds = 3 and three active ranks, with daemon
 * GIDs 100, 101 and 102 for ranks 0, 1 and 2.
 */
class MDSQuiesceClusterTest : public ::testing::Test {
protected:
  FSMap fsmap;
  fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;

  void SetUp() override {
    auto fs = fsmap.create_filesystem("a", 1, 2, CEPH_FEATURES_ALL, false);
    fscid = fsmap.commit_filesystem(FS_CLUSTER_ID_NONE, std::move(fs)).get_fscid();
    fsmap.modify_filesystem(fscid, [](auto&& fs) {
      fs.get_mds_map().set_max_mds(3);
    });
    for (mds_rank_t r = 0; r < 3; ++r) {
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

  void set_state(uint64_t gid, State s) {
    fsmap.modify_daemon(mds_gid_t(gid), [s](auto& info) { info.state = s; });
  }
};

/*
 * A daemon in up:stopping serves clients until it has exported its
 * metadata. It is a member of the quiesce db cluster if it is of this
 * release. A daemon of an older release in up:stopping resets its quiesce
 * agent, and its inactive responder acknowledges a quiesce without the
 * roots. The leader counts a root that an ack does not list as QUIESCING,
 * so such a member keeps each set in QUIESCING until the timeout. A member
 * in up:stopping is the leader only if no member is up:active. Then the
 * member in up:stopping with the lowest rank is the leader.
 */
class MDSQuiesceStoppingTest : public MDSQuiesceClusterTest {
protected:
  void set_features(uint64_t gid, uint64_t features) {
    fsmap.modify_daemon(mds_gid_t(gid), [features](auto& info) {
      info.mds_features = features;
    });
  }
  // put the daemon in up:stopping, as a daemon of this release
  void stop_new(uint64_t gid) {
    set_features(gid, CEPH_FEATURES_ALL);
    set_state(gid, MDSMap::STATE_STOPPING);
  }
  // put the daemon in up:stopping, as a daemon of an older release
  void stop_old(uint64_t gid, uint64_t features = FEATURES_PRE_VAMPIRE) {
    set_features(gid, features);
    set_state(gid, MDSMap::STATE_STOPPING);
  }
  std::pair<mds_gid_t, QdbMembers> cluster() const {
    mds_gid_t leader(999);
    QdbMembers members = qdb_members({999});
    mdsmap().calc_quiesce_db_cluster(leader, members);
    return {leader, members};
  }
};

TEST_F(MDSQuiesceStoppingTest, StoppingDaemonOfThisReleaseIsMember)
{
  stop_new(102);
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSQuiesceStoppingTest, StoppingDaemonOfOlderReleaseIsNotMember)
{
  stop_old(102);
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101}), members);

  // a daemon that did not report its features is of an older release
  stop_old(102, 0);
  std::tie(leader, members) = cluster();
  EXPECT_EQ(qdb_members({100, 101}), members);

  // a daemon of Nautilus has bit 53, but not SERVER_OCTOPUS
  ASSERT_TRUE(HAVE_FEATURE(FEATURES_NAUTILUS, SERVER_VAMPIRE));
  stop_old(102, FEATURES_NAUTILUS);
  std::tie(leader, members) = cluster();
  EXPECT_EQ(qdb_members({100, 101}), members);
}

TEST_F(MDSQuiesceStoppingTest, FeaturesDoNotChangeActiveMembers)
{
  // an active daemon is a member with or without the features
  set_features(101, FEATURES_PRE_VAMPIRE);
  set_features(102, CEPH_FEATURES_ALL);
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSQuiesceStoppingTest, ActiveLeaderBeforeLowerStoppingRank)
{
  // rank 0 stops, for example after "fs set down true"
  stop_new(100);
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(101), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);

  // the active member with the lowest rank is the leader
  stop_new(101);
  std::tie(leader, members) = cluster();
  EXPECT_EQ(mds_gid_t(102), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSQuiesceStoppingTest, OnlyStoppingMembers)
{
  for (uint64_t gid : {102, 101, 100})
    stop_new(gid);
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);

  // a recovering daemon is not a member and not the leader
  set_state(100, MDSMap::STATE_REPLAY);
  std::tie(leader, members) = cluster();
  EXPECT_EQ(mds_gid_t(101), leader);
  EXPECT_EQ(qdb_members({101, 102}), members);
}

TEST_F(MDSQuiesceStoppingTest, OldStoppingDaemonIsNeverLeader)
{
  set_state(100, MDSMap::STATE_REPLAY);
  stop_old(101);
  stop_new(102);
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(102), leader);
  EXPECT_EQ(qdb_members({102}), members);
}

TEST_F(MDSQuiesceStoppingTest, NoMemberWithOnlyOldStoppingDaemons)
{
  for (uint64_t gid : {100, 101, 102})
    stop_old(gid);
  auto [leader, members] = cluster();
  EXPECT_EQ(MDS_GID_NONE, leader);
  EXPECT_TRUE(members.empty());
}

TEST_F(MDSQuiesceStoppingTest, StoppedDaemonLeavesTheCluster)
{
  stop_new(102);
  fsmap.stop(mds_gid_t(102));
  fsmap.sanity();
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101}), members);
}
