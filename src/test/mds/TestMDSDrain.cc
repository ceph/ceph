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
 * Tests for the MDS rank drain states and the MDSMap/FSMap drain sets
 * (https://tracker.ceph.com/issues/77994).
 */

#include <cstdint>
#include <initializer_list>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "gtest/gtest.h"

#include "common/JSONFormatter.h"
#include "include/ceph_features.h"
#include "include/ceph_fs.h"
#include "mds/FSMap.h"
#include "mds/MDSMap.h"
#include "messages/MMDSMap.h"
#include "mon/health_check.h"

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

MDSMap roundtrip(const MDSMap& m, uint64_t features)
{
  ceph::bufferlist bl;
  m.encode(bl, features);
  MDSMap out;
  auto p = bl.cbegin();
  out.decode(p);
  return out;
}

} // namespace

/*
 * A file system with max_mds = 3 and three active ranks, with daemon
 * GIDs 100, 101 and 102 for ranks 0, 1 and 2.
 */
class MDSDrainTest : public ::testing::Test {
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

  // Drain rank `rank` (held by daemon `gid`) to the end: the rank is
  // drained and held.
  void drain_to_end(mds_rank_t rank, uint64_t gid) {
    fsmap.drain(fscid, rank);
    set_state(gid, MDSMap::STATE_DRAINING);
    fsmap.drained(mds_gid_t(gid));
  }

  // Increment the epoch of the FSMap, so that a test can see which
  // operation changes the epoch of the MDSMap.
  epoch_t next_epoch() {
    fsmap.inc_epoch();
    return fsmap.get_epoch();
  }

  std::set<mds_rank_t> in_set() const {
    std::set<mds_rank_t> s;
    mdsmap().get_mds_set(s);
    return s;
  }
  std::set<mds_rank_t> draining_set() const {
    std::set<mds_rank_t> s;
    mdsmap().get_draining_mds_set(s);
    return s;
  }
  std::set<mds_rank_t> drained_set() const {
    std::set<mds_rank_t> s;
    mdsmap().get_drained_mds_set(s);
    return s;
  }
  std::set<mds_rank_t> stopped_set() const {
    std::set<mds_rank_t> s;
    mdsmap().get_stopped_mds_set(s);
    return s;
  }

  bool has_health_check(const std::string& name) const {
    health_check_map_t checks;
    mdsmap().get_health_checks(&checks);
    return checks.checks.count(name) > 0;
  }
};

TEST(MDSDrainStates, Names)
{
  EXPECT_STREQ("up:draining", ceph_mds_state_name(CEPH_MDS_STATE_DRAINING));
  EXPECT_STREQ("down:drained", ceph_mds_state_name(CEPH_MDS_STATE_DRAINED));
  EXPECT_EQ(int(MDSMap::STATE_DRAINING), CEPH_MDS_STATE_DRAINING);
  EXPECT_EQ(int(MDSMap::STATE_DRAINED), CEPH_MDS_STATE_DRAINED);
}

TEST(MDSDrainStates, StateNumbersDoNotCollide)
{
  const int others[] = {
    CEPH_MDS_STATE_DNE, CEPH_MDS_STATE_STOPPED, CEPH_MDS_STATE_BOOT,
    CEPH_MDS_STATE_STANDBY, CEPH_MDS_STATE_CREATING, CEPH_MDS_STATE_STARTING,
    CEPH_MDS_STATE_STANDBY_REPLAY, CEPH_MDS_STATE_REPLAYONCE,
    CEPH_MDS_STATE_NULL, CEPH_MDS_STATE_REPLAY, CEPH_MDS_STATE_RESOLVE,
    CEPH_MDS_STATE_RECONNECT, CEPH_MDS_STATE_REJOIN,
    CEPH_MDS_STATE_CLIENTREPLAY, CEPH_MDS_STATE_ACTIVE,
    CEPH_MDS_STATE_STOPPING, CEPH_MDS_STATE_DAMAGED,
  };
  for (int s : others) {
    EXPECT_NE(s, CEPH_MDS_STATE_DRAINING);
    EXPECT_NE(s, CEPH_MDS_STATE_DRAINED);
  }
}

/*
 * The transitions of a rank other than 0. MDSDrainStates.TransitionsOfRankZero
 * has the differences for rank 0.
 */
TEST(MDSDrainStates, ValidTransitions)
{
  // drain an active rank
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_ACTIVE, MDSMap::STATE_DRAINING, 1));
  // finish draining
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_DRAINED, 1));
  // a recovering rank in the draining set goes to up:draining, not up:active
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_REJOIN, MDSMap::STATE_DRAINING, 1));
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_CLIENTREPLAY, MDSMap::STATE_DRAINING, 1));
  // a recovered rank with no subtrees finishes draining at once
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_REJOIN, MDSMap::STATE_DRAINED, 1));
  // a draining rank can always become damaged
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_DAMAGED, 1));
  // a drained rank comes back through up:starting
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_STANDBY, MDSMap::STATE_STARTING, 1));
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_STARTING, MDSMap::STATE_ACTIVE, 1));
}

TEST(MDSDrainStates, InvalidTransitions)
{
  // a rank other than 0 that drains always finishes: a cleared drain does
  // not make the daemon active again
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_ACTIVE, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_STOPPED, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_STOPPING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_STANDBY, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_STOPPING, MDSMap::STATE_DRAINED, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_STOPPING, MDSMap::STATE_DRAINING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_ACTIVE, MDSMap::STATE_DRAINED, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_STANDBY, MDSMap::STATE_DRAINING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_STANDBY, MDSMap::STATE_DRAINED, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_STANDBY_REPLAY, MDSMap::STATE_DRAINING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_REPLAY, MDSMap::STATE_DRAINING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_RESOLVE, MDSMap::STATE_DRAINING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_RECONNECT, MDSMap::STATE_DRAINING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_RECONNECT, MDSMap::STATE_DRAINED, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_CLIENTREPLAY, MDSMap::STATE_DRAINED, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_STARTING, MDSMap::STATE_DRAINING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_STARTING, MDSMap::STATE_DRAINED, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_CREATING, MDSMap::STATE_DRAINING, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_CREATING, MDSMap::STATE_DRAINED, 1));
}

TEST(MDSDrainStates, TransitionsOfRankZero)
{
  // rank 0 has the active role in up:draining: a cleared drain makes its
  // daemon up:active again
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_ACTIVE, 0));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_ACTIVE, 1));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_ACTIVE, 2));
  // rank 0 reports down:drained as the signal of the end of its drain
  EXPECT_TRUE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_DRAINED, 0));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_STOPPING, 0));
  EXPECT_FALSE(MDSMap::state_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_STOPPED, 0));

  // all other transitions are the same for rank 0 and the other ranks
  const State states[] = {
    MDSMap::STATE_NULL, MDSMap::STATE_BOOT, MDSMap::STATE_STANDBY,
    MDSMap::STATE_STANDBY_REPLAY, MDSMap::STATE_STOPPED,
    MDSMap::STATE_CREATING, MDSMap::STATE_STARTING, MDSMap::STATE_REPLAY,
    MDSMap::STATE_RESOLVE, MDSMap::STATE_RECONNECT, MDSMap::STATE_REJOIN,
    MDSMap::STATE_CLIENTREPLAY, MDSMap::STATE_ACTIVE, MDSMap::STATE_STOPPING,
    MDSMap::STATE_DAMAGED, MDSMap::STATE_DRAINING, MDSMap::STATE_DRAINED,
  };
  for (const auto prev : states) {
    for (const auto next : states) {
      if (prev == MDSMap::STATE_DRAINING && next == MDSMap::STATE_ACTIVE) {
        continue;
      }
      EXPECT_EQ(MDSMap::state_transition_valid(prev, next, 1),
                MDSMap::state_transition_valid(prev, next, 0))
        << ceph_mds_state_name(prev) << " -> " << ceph_mds_state_name(next);
    }
  }
}

TEST(MDSDrainStates, BeaconTransitions)
{
  // Only FSMap::clear_drain() moves rank 0 from up:draining to up:active:
  // the monitor refuses a beacon that requests this change.
  EXPECT_FALSE(MDSMap::beacon_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_ACTIVE, 0));
  EXPECT_FALSE(MDSMap::beacon_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_ACTIVE, 1));
  // the signal of the end of the drain, also for rank 0
  EXPECT_TRUE(MDSMap::beacon_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_DRAINED, 0));
  EXPECT_TRUE(MDSMap::beacon_transition_valid(MDSMap::STATE_DRAINING, MDSMap::STATE_DRAINED, 1));

  // all other transitions are the same as for the map
  const State states[] = {
    MDSMap::STATE_NULL, MDSMap::STATE_BOOT, MDSMap::STATE_STANDBY,
    MDSMap::STATE_STANDBY_REPLAY, MDSMap::STATE_STOPPED,
    MDSMap::STATE_CREATING, MDSMap::STATE_STARTING, MDSMap::STATE_REPLAY,
    MDSMap::STATE_RESOLVE, MDSMap::STATE_RECONNECT, MDSMap::STATE_REJOIN,
    MDSMap::STATE_CLIENTREPLAY, MDSMap::STATE_ACTIVE, MDSMap::STATE_STOPPING,
    MDSMap::STATE_DAMAGED, MDSMap::STATE_DRAINING, MDSMap::STATE_DRAINED,
  };
  for (const mds_rank_t rank : {0, 1}) {
    for (const auto prev : states) {
      for (const auto next : states) {
        if (prev == MDSMap::STATE_DRAINING && next == MDSMap::STATE_ACTIVE) {
          continue;
        }
        EXPECT_EQ(MDSMap::state_transition_valid(prev, next, rank),
                  MDSMap::beacon_transition_valid(prev, next, rank))
          << "rank " << rank << ": " << ceph_mds_state_name(prev) << " -> "
          << ceph_mds_state_name(next);
      }
    }
  }
}

/*
 * The two rules of the role of a daemon: "has the active role" (it does
 * all the work of up:active) and "is leaving" (it exports its metadata and
 * then leaves its rank). Rank 0 in up:draining has the active role.
 */
TEST(MDSDrainStates, RoleRules)
{
  struct Row {
    State s;
    bool active0, active1, leaving0, leaving1;
  };
  const Row rows[] = {
    // state                    active role  leaving
    //                          r0     r1    r0     r1
    {MDSMap::STATE_NULL,          false, false, false, false},
    {MDSMap::STATE_BOOT,          false, false, false, false},
    {MDSMap::STATE_STANDBY,       false, false, false, false},
    {MDSMap::STATE_STANDBY_REPLAY, false, false, false, false},
    {MDSMap::STATE_STOPPED,       false, false, false, false},
    {MDSMap::STATE_CREATING,      false, false, false, false},
    {MDSMap::STATE_STARTING,      false, false, false, false},
    {MDSMap::STATE_REPLAY,        false, false, false, false},
    {MDSMap::STATE_RESOLVE,       false, false, false, false},
    {MDSMap::STATE_RECONNECT,     false, false, false, false},
    {MDSMap::STATE_REJOIN,        false, false, false, false},
    {MDSMap::STATE_CLIENTREPLAY,  false, false, false, false},
    {MDSMap::STATE_ACTIVE,        true,  true,  false, false},
    {MDSMap::STATE_STOPPING,      false, false, true,  true},
    {MDSMap::STATE_DAMAGED,       false, false, false, false},
    {MDSMap::STATE_DRAINING,      true,  false, false, true},
    {MDSMap::STATE_DRAINED,       false, false, false, false},
    {MDSMap::STATE_DNE,           false, false, false, false},
  };
  for (const auto& row : rows) {
    SCOPED_TRACE(ceph_mds_state_name(row.s));
    EXPECT_EQ(row.active0, MDSMap::state_has_active_role(row.s, 0));
    EXPECT_EQ(row.active1, MDSMap::state_has_active_role(row.s, 1));
    EXPECT_EQ(row.leaving0, MDSMap::state_is_leaving(row.s, 0));
    EXPECT_EQ(row.leaving1, MDSMap::state_is_leaving(row.s, 1));
    // a rank other than 1 follows the rule of rank 1
    EXPECT_EQ(row.active1, MDSMap::state_has_active_role(row.s, 5));
    EXPECT_EQ(row.leaving1, MDSMap::state_is_leaving(row.s, 5));
  }
}

TEST(MDSDrainStates, OnlyVampireDaemonsCanDrain)
{
  MDSMap::mds_info_t info;
  // a daemon that did not report its features is older than Vampire
  EXPECT_FALSE(info.can_drain());
  info.mds_features = FEATURES_PRE_VAMPIRE;
  EXPECT_FALSE(info.can_drain());
  // a daemon of Nautilus has bit 53, but not SERVER_OCTOPUS
  info.mds_features = FEATURES_NAUTILUS;
  EXPECT_FALSE(info.can_drain());
  info.mds_features = CEPH_FEATURES_ALL;
  EXPECT_TRUE(info.can_drain());
}

TEST_F(MDSDrainTest, DrainMarksRank)
{
  const auto e = next_epoch();
  fsmap.drain(fscid, 1);
  fsmap.sanity();

  EXPECT_EQ((std::set<mds_rank_t>{1}), draining_set());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
  EXPECT_TRUE(mdsmap().is_drain_requested(1));
  EXPECT_TRUE(mdsmap().is_draining_or_drained(1));
  EXPECT_FALSE(mdsmap().is_drained(1));
  EXPECT_FALSE(mdsmap().is_drain_requested(0));
  EXPECT_FALSE(mdsmap().is_draining_or_drained(2));
  // the set only records the request: the daemon state does not change
  EXPECT_EQ(MDSMap::STATE_ACTIVE, mdsmap().get_state(1));
  EXPECT_EQ(e, mdsmap().get_epoch());
}

TEST_F(MDSDrainTest, DrainRankZero)
{
  // rank 0 can be in the draining set. FSMap::drain() does not change the
  // state of the daemon: the monitor moves it to up:draining.
  fsmap.drain(fscid, 0);
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_drain_requested(0));
  EXPECT_FALSE(mdsmap().is_drained(0));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, mdsmap().get_state(0));
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());

  EXPECT_TRUE(fsmap.clear_drain(fscid, 0));
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().is_drain_requested(0));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, mdsmap().get_state(0));
}

TEST_F(MDSDrainTest, DrainFailedRank)
{
  // a failed rank is in: it can drain after a standby replays it
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.drain(fscid, 1);
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_failed(1));
  EXPECT_TRUE(mdsmap().is_drain_requested(1));
}

TEST_F(MDSDrainTest, DrainingDaemonIsUpAndIn)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.sanity();

  const auto& m = mdsmap();
  EXPECT_TRUE(m.is_draining(1));
  EXPECT_TRUE(m.is_stopping_or_draining(1));
  EXPECT_FALSE(m.is_stopping(1));
  EXPECT_TRUE(m.is_active_or_stopping(1));
  EXPECT_TRUE(m.is_clientreplay_or_active_or_stopping(1));
  EXPECT_TRUE(m.is_up(1));
  EXPECT_TRUE(m.is_in(1));
  EXPECT_FALSE(m.is_degraded());

  // peers must see a draining rank as up and in
  std::set<mds_rank_t> s;
  m.get_mds_set_lower_bound(s, MDSMap::STATE_CLIENTREPLAY);
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), s);
  s.clear();
  m.get_mds_set_lower_bound(s, MDSMap::STATE_REJOIN);
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), s);
  s.clear();
  m.get_recovery_mds_set(s);
  EXPECT_TRUE(s.count(1));

  // a draining rank is not active
  s.clear();
  m.get_active_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{0, 2}), s);
}

TEST_F(MDSDrainTest, DrainingDaemonBlocksResize)
{
  EXPECT_TRUE(mdsmap().is_resizeable());

  // only the request: the map can still change size
  fsmap.drain(fscid, 1);
  EXPECT_TRUE(mdsmap().is_resizeable());

  // the cluster does not grow, shrink or restart a drained rank while a
  // rank drains
  set_state(101, MDSMap::STATE_DRAINING);
  EXPECT_FALSE(mdsmap().is_degraded());
  EXPECT_FALSE(mdsmap().is_resizeable());

  fsmap.drained(mds_gid_t(101));
  EXPECT_TRUE(mdsmap().is_resizeable());
}

TEST_F(MDSDrainTest, DrainedKeepsRankIn)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);

  const auto e = next_epoch();
  auto erased = fsmap.drained(mds_gid_t(101));
  fsmap.sanity();
  EXPECT_TRUE(erased.empty());
  EXPECT_EQ(e, mdsmap().get_epoch());

  const auto& m = mdsmap();
  // the rank stays in and stays in the draining set: it is held
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
  EXPECT_EQ(3u, m.get_num_in_mds());
  EXPECT_EQ((std::set<mds_rank_t>{1}), drained_set());
  EXPECT_EQ((std::set<mds_rank_t>{1}), draining_set());
  EXPECT_TRUE(m.is_drained(1));
  EXPECT_TRUE(m.is_drain_requested(1));
  EXPECT_FALSE(m.is_dne(1));

  // no daemon holds the rank, and it is not failed, damaged or stopped
  EXPECT_FALSE(m.is_up(1));
  EXPECT_FALSE(m.is_in(1));
  EXPECT_FALSE(m.is_failed(1));
  EXPECT_FALSE(m.is_stopped(1));
  EXPECT_TRUE(stopped_set().empty());
  EXPECT_FALSE(fsmap.gid_exists(mds_gid_t(101)));
  EXPECT_EQ(MDSMap::STATE_NULL, m.get_state(1));

  // a held drained rank does not degrade the file system
  EXPECT_FALSE(m.is_degraded());
  EXPECT_TRUE(m.is_resizeable());
  std::set<mds_rank_t> s;
  m.get_recovery_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{0, 2}), s);
  s.clear();
  m.get_down_mds_set(&s);
  EXPECT_TRUE(s.empty());
}

TEST_F(MDSDrainTest, DrainedAlsoRemovesStandbyReplay)
{
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_flag(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY);
  });
  fsmap.insert(make_standby(200));
  fsmap.assign_standby_replay(mds_gid_t(200), fscid, 1);
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);

  auto erased = fsmap.drained(mds_gid_t(101));
  fsmap.sanity();
  ASSERT_EQ(1u, erased.size());
  EXPECT_EQ(mds_gid_t(200), erased[0]);
  EXPECT_FALSE(fsmap.gid_exists(mds_gid_t(200)));
  EXPECT_TRUE(mdsmap().is_drained(1));
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
}

TEST_F(MDSDrainTest, DrainingOrDrainedSetIsTheUnion)
{
  std::set<mds_rank_t> s{7};
  mdsmap().get_draining_or_drained_mds_set(s);
  EXPECT_TRUE(s.empty());

  // rank 1 is drained and held, rank 2 is in the draining set
  drain_to_end(1, 101);
  fsmap.drain(fscid, 2);
  fsmap.sanity();

  mdsmap().get_draining_or_drained_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{1, 2}), s);

  // rank 1 is still drained after the drain is cleared
  fsmap.clear_drain(fscid, 1);
  mdsmap().get_draining_or_drained_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{1, 2}), s);
  EXPECT_TRUE(mdsmap().is_draining_or_drained(1));
}

namespace {

max_mds_bitset_t make_mask(std::initializer_list<mds_rank_t> ranks)
{
  max_mds_bitset_t mask;
  for (auto r : ranks) {
    mask.set(r);
  }
  return mask;
}

} // namespace

TEST_F(MDSDrainTest, LowestImportRankEmptyMask)
{
  EXPECT_EQ(MDS_RANK_NONE, mdsmap().get_lowest_import_rank(make_mask({})));
}

TEST_F(MDSDrainTest, LowestImportRankAtOrAboveMaxMds)
{
  // max_mds is 3: ranks 3 and 255 do not count
  EXPECT_EQ(MDS_RANK_NONE,
            mdsmap().get_lowest_import_rank(make_mask({3, 255})));
  EXPECT_EQ(2, mdsmap().get_lowest_import_rank(make_mask({2, 3})));
}

TEST_F(MDSDrainTest, LowestImportRankSkipsDrainingRank)
{
  fsmap.drain(fscid, 1);
  EXPECT_EQ(2, mdsmap().get_lowest_import_rank(make_mask({1, 2})));
  // also while its daemon drains
  set_state(101, MDSMap::STATE_DRAINING);
  EXPECT_EQ(2, mdsmap().get_lowest_import_rank(make_mask({1, 2})));
  // rank 0 in the draining set stays active, but it does not count
  fsmap.drain(fscid, 0);
  EXPECT_EQ(2, mdsmap().get_lowest_import_rank(make_mask({0, 1, 2})));
}

TEST_F(MDSDrainTest, LowestImportRankSkipsDrainedRank)
{
  drain_to_end(1, 101);
  fsmap.sanity();
  EXPECT_EQ(2, mdsmap().get_lowest_import_rank(make_mask({1, 2})));
  // a drained rank whose drain is cleared has no daemon yet: it does not
  // count
  fsmap.clear_drain(fscid, 1);
  EXPECT_EQ(2, mdsmap().get_lowest_import_rank(make_mask({1, 2})));
}

TEST_F(MDSDrainTest, LowestImportRankAllExcluded)
{
  fsmap.drain(fscid, 0);
  drain_to_end(1, 101);
  fsmap.drain(fscid, 2);
  fsmap.sanity();
  EXPECT_EQ(MDS_RANK_NONE,
            mdsmap().get_lowest_import_rank(make_mask({0, 1, 2, 3})));
}

TEST_F(MDSDrainTest, LowestImportRankWithoutDrain)
{
  // the lowest rank of the mask below max_mds, as without a drain
  EXPECT_EQ(0, mdsmap().get_lowest_import_rank(make_mask({0, 1, 2})));
  EXPECT_EQ(1, mdsmap().get_lowest_import_rank(make_mask({1, 2})));
  EXPECT_EQ(2, mdsmap().get_lowest_import_rank(make_mask({2})));
  // the rank does not have to be active
  set_state(101, MDSMap::STATE_REJOIN);
  EXPECT_EQ(1, mdsmap().get_lowest_import_rank(make_mask({1, 2})));
}

TEST_F(MDSDrainTest, ActiveImportRankKeyAndPrefer)
{
  // An empty mask gives no rank with each key. The tests of
  // unittest_mds_mdsmap use the key 0; here the key is not 0.
  EXPECT_EQ(MDS_RANK_NONE,
            mdsmap().get_active_import_rank(make_mask({}), MDS_RANK_NONE, 1));
  // the preferred rank fits: the key does not count
  for (uint64_t key = 0; key < 3; ++key) {
    EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({1, 2}), 2, key));
    EXPECT_EQ(0,
              mdsmap().get_active_import_rank(make_mask({0, 1, 2}), 0, key));
  }
  // the preferred rank does not fit: the key selects a rank that fits
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({1, 2}), 0, 1));
  // max_mds is 3: rank 3 does not count
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({2, 3}), 3, 1));
  // rank 2 is not active: only rank 1 fits
  set_state(102, MDSMap::STATE_STOPPING);
  EXPECT_EQ(1, mdsmap().get_active_import_rank(make_mask({1, 2}), 2, 1));
  // rank 2 is active, but max_mds is 2: only rank 1 fits
  set_state(102, MDSMap::STATE_ACTIVE);
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_max_mds(2);
  });
  EXPECT_EQ(1, mdsmap().get_active_import_rank(make_mask({1, 2}), 2, 1));
}

TEST_F(MDSDrainTest, ActiveImportRankSkipsDrainingRank)
{
  fsmap.drain(fscid, 1);
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({1, 2}), 1));
  // also while its daemon drains
  set_state(101, MDSMap::STATE_DRAINING);
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({1, 2}), 1));
  // rank 0 in the draining set stays active, but it does not count
  fsmap.drain(fscid, 0);
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({0, 1, 2}), 0));
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({0, 1, 2}), 0, 1));
}

TEST_F(MDSDrainTest, ActiveImportRankSkipsDrainedRank)
{
  drain_to_end(1, 101);
  fsmap.sanity();
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({1, 2}), 1));
  // a drained rank whose drain is cleared has no daemon yet
  fsmap.clear_drain(fscid, 1);
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({1, 2}), 1));
}

TEST_F(MDSDrainTest, ActiveImportRankAllExcluded)
{
  fsmap.drain(fscid, 0);
  drain_to_end(1, 101);
  set_state(102, MDSMap::STATE_REJOIN);
  fsmap.sanity();
  for (uint64_t key = 0; key < 3; ++key) {
    EXPECT_EQ(MDS_RANK_NONE,
              mdsmap().get_active_import_rank(make_mask({0, 1, 2, 3}), 2,
                                              key));
  }
}

TEST_F(MDSDrainTest, ActiveImportRankKey)
{
  // the key selects the rank at the index key modulo the number of ranks
  // that fit, in the order of the ranks
  const auto all = make_mask({0, 1, 2});
  EXPECT_EQ(0, mdsmap().get_active_import_rank(all, MDS_RANK_NONE, 0));
  EXPECT_EQ(1, mdsmap().get_active_import_rank(all, MDS_RANK_NONE, 1));
  EXPECT_EQ(2, mdsmap().get_active_import_rank(all, MDS_RANK_NONE, 2));
  EXPECT_EQ(0, mdsmap().get_active_import_rank(all, MDS_RANK_NONE, 3));
  EXPECT_EQ(1, mdsmap().get_active_import_rank(all, MDS_RANK_NONE, 7));
  // 2^64 - 1 is a multiple of 3
  EXPECT_EQ(0, mdsmap().get_active_import_rank(all, MDS_RANK_NONE,
                                               UINT64_MAX));
  // the ranks that do not fit are not in the count
  fsmap.drain(fscid, 1);
  EXPECT_EQ(0, mdsmap().get_active_import_rank(all, MDS_RANK_NONE, 0));
  EXPECT_EQ(2, mdsmap().get_active_import_rank(all, MDS_RANK_NONE, 1));
  EXPECT_EQ(0, mdsmap().get_active_import_rank(all, MDS_RANK_NONE, 2));
}

TEST_F(MDSDrainTest, ActiveImportRankLowestRankNotActive)
{
  // The lowest rank of the mask is not active. get_lowest_import_rank()
  // selects it, and get_active_import_rank() does not.
  set_state(101, MDSMap::STATE_REJOIN);
  EXPECT_EQ(1, mdsmap().get_lowest_import_rank(make_mask({1, 2})));
  EXPECT_EQ(2,
            mdsmap().get_active_import_rank(make_mask({1, 2}), MDS_RANK_NONE));
}

TEST_F(MDSDrainTest, DrainTargetActiveRanks)
{
  // ranks 0, 1 and 2 are active, max_mds is 3
  EXPECT_TRUE(mdsmap().have_drain_target(3, 0));
  EXPECT_TRUE(mdsmap().have_drain_target(3, 1));
  EXPECT_TRUE(mdsmap().have_drain_target(3));

  // a rank at or above max_mds stops: it does not count
  EXPECT_TRUE(mdsmap().have_drain_target(2, 0));
  EXPECT_FALSE(mdsmap().have_drain_target(1, 0));
  // without `except`, rank 0 counts
  EXPECT_TRUE(mdsmap().have_drain_target(1));
}

TEST_F(MDSDrainTest, DrainTargetExcludesDrainSets)
{
  fsmap.stop(mds_gid_t(102));
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().have_drain_target(3, 0));

  // a rank in the draining set does not count
  fsmap.drain(fscid, 1);
  EXPECT_FALSE(mdsmap().have_drain_target(3, 0));
  // also while its daemon drains, and when the rank is drained
  set_state(101, MDSMap::STATE_DRAINING);
  EXPECT_FALSE(mdsmap().have_drain_target(3, 0));
  fsmap.drained(mds_gid_t(101));
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().have_drain_target(3, 0));
  // a drained rank that is not held does not count: it has no daemon
  fsmap.clear_drain(fscid, 1);
  EXPECT_FALSE(mdsmap().have_drain_target(3, 0));
}

TEST_F(MDSDrainTest, DrainTargetExcludesStoppingRank)
{
  // ranks 0 and 1; "max_mds 1" stops rank 1, then "max_mds 2" again
  fsmap.stop(mds_gid_t(102));
  set_state(101, MDSMap::STATE_STOPPING);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().is_draining_or_drained(1));
  EXPECT_FALSE(mdsmap().have_drain_target(2, 0));
  EXPECT_FALSE(mdsmap().have_drain_target(3, 0));
  // rank 0 is a target for the other ranks
  EXPECT_TRUE(mdsmap().have_drain_target(2, 1));
}

TEST_F(MDSDrainTest, DrainTargetExcludesDrainingDaemonOfClearedDrain)
{
  // "fs drain 1", then "fs clear-drain 1" while the daemon drains: the rank
  // is in no drain set, but the daemon continues its drain
  fsmap.stop(mds_gid_t(102));
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.clear_drain(fscid, 1);
  fsmap.sanity();
  ASSERT_FALSE(mdsmap().is_draining_or_drained(1));
  EXPECT_FALSE(mdsmap().have_drain_target(3, 0));
}

TEST_F(MDSDrainTest, DrainTargetExcludesDamagedRank)
{
  drain_to_end(1, 101);
  ASSERT_TRUE(mdsmap().have_drain_target(3, 0));

  // rank 2 is the only target, and it becomes damaged
  fsmap.damaged(mds_gid_t(102), 0);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().have_drain_target(3, 0));
  // "max_mds": rank 0 counts
  EXPECT_TRUE(mdsmap().have_drain_target(3));

  // after "mds repaired" the rank is failed: it comes back, so it counts
  fsmap.undamaged(fscid, 2);
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().have_drain_target(3, 0));
}

TEST_F(MDSDrainTest, StopsAboveDrainHeldMiddleRank)
{
  // ranks 0, 1 and 2, no drain: a lower max_mds stops ranks with no check
  EXPECT_FALSE(mdsmap().stops_above_drain(1));

  drain_to_end(1, 101);
  fsmap.sanity();
  std::set<mds_rank_t> stops, drains;
  EXPECT_TRUE(mdsmap().stops_above_drain(2, MDS_RANK_NONE, &stops, &drains));
  EXPECT_EQ(std::set<mds_rank_t>({2}), stops);
  EXPECT_EQ(std::set<mds_rank_t>({1}), drains);
  // the drained rank 1 does not stop: only rank 2 must stop
  stops.clear();
  drains.clear();
  EXPECT_TRUE(mdsmap().stops_above_drain(1, MDS_RANK_NONE, &stops, &drains));
  EXPECT_EQ(std::set<mds_rank_t>({2}), stops);
  EXPECT_EQ(std::set<mds_rank_t>({1}), drains);
  // "fs set down true"
  EXPECT_TRUE(mdsmap().stops_above_drain(0));
  // no rank stops
  EXPECT_FALSE(mdsmap().stops_above_drain(3));

  // the drain is cleared, but the rank is drained until a standby takes it
  fsmap.clear_drain(fscid, 1);
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().stops_above_drain(2));
}

TEST_F(MDSDrainTest, StopsAboveDrainHeldTopRank)
{
  // the drained top rank stops at once: no rank stops above it
  drain_to_end(2, 102);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().stops_above_drain(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(1));
  EXPECT_FALSE(mdsmap().stops_above_drain(0));
}

TEST_F(MDSDrainTest, StopsAboveDrainRank0)
{
  // rank 0 keeps its daemon and the active role when it drains: each
  // change of max_mds works
  fsmap.drain(fscid, 0);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().stops_above_drain(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(1));
  EXPECT_FALSE(mdsmap().stops_above_drain(0));
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().stops_above_drain(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(1));
  EXPECT_FALSE(mdsmap().stops_above_drain(0));
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().stops_above_drain(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(1));
  EXPECT_FALSE(mdsmap().stops_above_drain(0));
}

TEST_F(MDSDrainTest, StopsAboveDrainDrainingRank)
{
  // rank 1 is in up:draining below rank 2, which must stop
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.sanity();
  std::set<mds_rank_t> stops, drains;
  EXPECT_TRUE(mdsmap().stops_above_drain(2, MDS_RANK_NONE, &stops, &drains));
  EXPECT_EQ(std::set<mds_rank_t>({2}), stops);
  EXPECT_EQ(std::set<mds_rank_t>({1}), drains);
  EXPECT_FALSE(mdsmap().stops_above_drain(3));
}

TEST_F(MDSDrainTest, StopsAboveDrainClearedDrainingRank)
{
  // "fs clear-drain 1" while the daemon drains: the rank is in no drain
  // set, but the daemon finishes the drain, and the rank is then drained
  // with no daemon below rank 2
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  ASSERT_TRUE(fsmap.clear_drain(fscid, 1));
  fsmap.sanity();
  ASSERT_FALSE(mdsmap().is_draining_or_drained(1));
  std::set<mds_rank_t> stops, drains;
  EXPECT_TRUE(mdsmap().stops_above_drain(2, MDS_RANK_NONE, &stops, &drains));
  EXPECT_EQ(std::set<mds_rank_t>({2}), stops);
  EXPECT_EQ(std::set<mds_rank_t>({1}), drains);
  // "fs set down true"
  EXPECT_TRUE(mdsmap().stops_above_drain(0));
  // no rank stops
  EXPECT_FALSE(mdsmap().stops_above_drain(3));
}

TEST_F(MDSDrainTest, StopsAboveDrainClearedDrainingTopRank)
{
  // the cleared top rank in up:draining: no rank stops above it
  fsmap.drain(fscid, 2);
  set_state(102, MDSMap::STATE_DRAINING);
  ASSERT_TRUE(fsmap.clear_drain(fscid, 2));
  fsmap.sanity();
  ASSERT_FALSE(mdsmap().is_draining_or_drained(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(1));
  EXPECT_FALSE(mdsmap().stops_above_drain(0));
}

TEST_F(MDSDrainTest, StopsAboveDrainStartingRank)
{
  // "fs clear-drain 1" of the held drained rank 1: a standby daemon
  // starts it in up:starting below rank 2. FSMap::promote() removes the
  // rank from the drained set, but FSMap::erase() makes it drained again
  // if the daemon fails: rank 2 must not stop
  drain_to_end(1, 101);
  fsmap.clear_drain(fscid, 1);
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  fsmap.sanity();
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));
  ASSERT_FALSE(mdsmap().is_draining_or_drained(1));
  std::set<mds_rank_t> stops, drains;
  EXPECT_TRUE(mdsmap().stops_above_drain(1, MDS_RANK_NONE, &stops, &drains));
  EXPECT_EQ(std::set<mds_rank_t>({2}), stops);
  EXPECT_EQ(std::set<mds_rank_t>({1}), drains);
  // "fs set down true"
  EXPECT_TRUE(mdsmap().stops_above_drain(0));
  // no rank stops
  EXPECT_FALSE(mdsmap().stops_above_drain(3));

  // the daemon fails in up:starting: the rank is drained again
  fsmap.erase(mds_gid_t(300), 0);
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_drained(1));
  EXPECT_TRUE(mdsmap().stops_above_drain(1));

  // the next daemon goes to up:active: no rank is held
  fsmap.insert(make_standby(301));
  fsmap.promote(mds_gid_t(301), fscid, 1);
  set_state(301, MDSMap::STATE_ACTIVE);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().stops_above_drain(1));
  EXPECT_FALSE(mdsmap().stops_above_drain(0));
}

TEST_F(MDSDrainTest, StopsAboveDrainStartingTopRank)
{
  // the cleared top rank in up:starting: FSMap::erase() stops it if the
  // daemon fails, so no rank stops above a drained rank
  drain_to_end(2, 102);
  fsmap.clear_drain(fscid, 2);
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 2);
  fsmap.sanity();
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(1));
  EXPECT_FALSE(mdsmap().stops_above_drain(0));

  // no drain: a rank that grows the cluster starts in up:starting
  set_state(300, MDSMap::STATE_ACTIVE);
  fsmap.stop(mds_gid_t(300));
  fsmap.insert(make_standby(301));
  fsmap.promote(mds_gid_t(301), fscid, 2);
  fsmap.sanity();
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(2));
  EXPECT_FALSE(mdsmap().stops_above_drain(1));
  EXPECT_FALSE(mdsmap().stops_above_drain(0));
}

TEST_F(MDSDrainTest, StopsAboveDrainNewDrain)
{
  // "fs drain 1" with max_mds 3: no rank stops
  EXPECT_FALSE(mdsmap().stops_above_drain(3, 1));
  // after "max_mds 2", rank 2 must stop above rank 1
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_max_mds(2);
  });
  std::set<mds_rank_t> stops, drains;
  EXPECT_TRUE(mdsmap().stops_above_drain(2, 1, &stops, &drains));
  EXPECT_EQ(std::set<mds_rank_t>({2}), stops);
  EXPECT_EQ(std::set<mds_rank_t>({1}), drains);
  // also while rank 2 is up:stopping
  set_state(102, MDSMap::STATE_STOPPING);
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().stops_above_drain(2, 1));
  // the drain of the rank that stops, or of rank 0, has no rank above it
  EXPECT_FALSE(mdsmap().stops_above_drain(2, 2));
  EXPECT_FALSE(mdsmap().stops_above_drain(2, 0));
}

TEST_F(MDSDrainTest, DrainTargetCountsFailedAndRecoveringRank)
{
  fsmap.stop(mds_gid_t(102));

  // a failed rank comes back
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_failed(1));
  EXPECT_TRUE(mdsmap().have_drain_target(3, 0));

  // a rank in a recovery state
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  fsmap.sanity();
  for (const auto s : {MDSMap::STATE_REPLAY, MDSMap::STATE_RESOLVE,
                       MDSMap::STATE_RECONNECT, MDSMap::STATE_REJOIN,
                       MDSMap::STATE_CLIENTREPLAY}) {
    set_state(300, s);
    EXPECT_TRUE(mdsmap().have_drain_target(3, 0)) << ceph_mds_state_name(s);
  }
}

namespace {

/* "ceph mds rmfailed" erases a rank from MDSMap::failed. The monitor is a
 * friend of MDSMap. A test gets the protected set through a derived class.
 */
struct MDSMapFailedSet : MDSMap {
  static std::set<mds_rank_t>& of(MDSMap& m) {
    return m.*(&MDSMapFailedSet::failed);
  }
};

} // namespace

TEST_F(MDSDrainTest, DrainTargetExcludesRankInWithoutDaemon)
{
  // ranks 0 and 1, then "mds fail a:1" and "mds rmfailed a:1"
  fsmap.stop(mds_gid_t(102));
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_failed(1));
  EXPECT_TRUE(mdsmap().have_drain_target(3, 0));
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    MDSMapFailedSet::of(fs.get_mds_map()).erase(1);
  });
  fsmap.sanity();

  // rank 1 is in the "in" set, but it is not up and not failed. It gets a
  // daemon only when max_mds grows: it does not count.
  ASSERT_EQ((std::set<mds_rank_t>{0, 1}), in_set());
  ASSERT_FALSE(mdsmap().is_up(1));
  ASSERT_FALSE(mdsmap().is_failed(1));
  EXPECT_FALSE(mdsmap().have_drain_target(3, 0));
  EXPECT_FALSE(mdsmap().have_drain_target(2, 0));
  // without `except`, rank 0 counts
  EXPECT_TRUE(mdsmap().have_drain_target(3));
}

TEST_F(MDSDrainTest, DrainedRankDoesNotWarnUpLessThanMax)
{
  drain_to_end(1, 101);
  fsmap.sanity();

  // a drained rank is in: it is not missing
  EXPECT_FALSE(has_health_check("MDS_UP_LESS_THAN_MAX"));
  EXPECT_FALSE(has_health_check("FS_DEGRADED"));

  // a rank that is missing for another reason still causes the warning
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_max_mds(4);
  });
  EXPECT_TRUE(has_health_check("MDS_UP_LESS_THAN_MAX"));
}

TEST_F(MDSDrainTest, HeldRankIsNotPromotable)
{
  drain_to_end(1, 101);

  // FSMap::promote() asserts that a drained rank is not held: the monitor
  // starts a standby only in a drained rank that is not in the draining set
  EXPECT_TRUE(mdsmap().is_drained(1));
  EXPECT_TRUE(mdsmap().is_drain_requested(1));

  // a held rank is not failed: maybe_promote_standby() does not see it
  std::set<mds_rank_t> s;
  mdsmap().get_failed_mds_set(s);
  EXPECT_TRUE(s.empty());
}

TEST_F(MDSDrainTest, ClearDrainOfDrainedRankThenPromote)
{
  drain_to_end(1, 101);

  const auto e = next_epoch();
  EXPECT_TRUE(fsmap.clear_drain(fscid, 1));
  fsmap.sanity();
  EXPECT_EQ(e, mdsmap().get_epoch());
  // the rank is not held, but it stays drained until a standby takes it
  EXPECT_TRUE(draining_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{1}), drained_set());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
  EXPECT_FALSE(mdsmap().is_stopped(1));
  EXPECT_FALSE(mdsmap().is_failed(1));

  // a standby takes the drained rank in up:starting: the rank has an empty
  // journal, so it does not replay, and it exists, so it is not created
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));
  EXPECT_NE(MDSMap::STATE_CREATING, mdsmap().get_state(1));
  EXPECT_NE(MDSMap::STATE_REPLAY, mdsmap().get_state(1));
  EXPECT_FALSE(mdsmap().is_drained(1));
  EXPECT_FALSE(mdsmap().is_stopped(1));
  EXPECT_TRUE(mdsmap().is_in(1));
  EXPECT_TRUE(drained_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
}

TEST_F(MDSDrainTest, ClearDrainWhileDraining)
{
  // an operator clears the drain while the daemon drains: the daemon
  // finishes the drain, and the rank then waits for a standby
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  EXPECT_TRUE(fsmap.clear_drain(fscid, 1));
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().is_drain_requested(1));
  EXPECT_EQ(MDSMap::STATE_DRAINING, mdsmap().get_state(1));

  fsmap.drained(mds_gid_t(101));
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_drained(1));
  EXPECT_FALSE(mdsmap().is_drain_requested(1));
  EXPECT_FALSE(mdsmap().is_stopped(1));
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());

  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));
}

TEST_F(MDSDrainTest, DrainHoldsDrainedRankAgain)
{
  drain_to_end(1, 101);
  fsmap.clear_drain(fscid, 1);

  fsmap.drain(fscid, 1);
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_drained(1));
  EXPECT_TRUE(mdsmap().is_drain_requested(1));
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
}

TEST_F(MDSDrainTest, ClearDrainOfOtherRankDoesNothing)
{
  const auto epoch = mdsmap().get_epoch();
  next_epoch();
  EXPECT_FALSE(fsmap.clear_drain(fscid, 2));
  EXPECT_EQ(epoch, mdsmap().get_epoch());
  EXPECT_FALSE(mdsmap().is_stopped(2));
  fsmap.sanity();

  // a second clear of the same rank does nothing
  fsmap.drain(fscid, 1);
  EXPECT_TRUE(fsmap.clear_drain(fscid, 1));
  const auto epoch2 = mdsmap().get_epoch();
  next_epoch();
  EXPECT_FALSE(fsmap.clear_drain(fscid, 1));
  EXPECT_EQ(epoch2, mdsmap().get_epoch());
}

TEST_F(MDSDrainTest, EraseStartingNonTopRankKeepsRankIn)
{
  drain_to_end(1, 101);
  fsmap.clear_drain(fscid, 1);
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));

  // the daemon fails in up:starting: rank 2 is in, so rank 1 stays in and
  // becomes drained again
  fsmap.erase(mds_gid_t(300), 0);
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
  EXPECT_EQ((std::set<mds_rank_t>{1}), drained_set());
  EXPECT_TRUE(draining_set().empty());
  EXPECT_FALSE(mdsmap().is_stopped(1));
  EXPECT_FALSE(mdsmap().is_failed(1));
  EXPECT_FALSE(mdsmap().is_up(1));
  EXPECT_FALSE(mdsmap().is_degraded());

  // the next standby starts the rank again
  fsmap.insert(make_standby(301));
  fsmap.promote(mds_gid_t(301), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));
}

TEST_F(MDSDrainTest, EraseStartingTopRankStopsRank)
{
  drain_to_end(2, 102);
  fsmap.clear_drain(fscid, 2);
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 2);
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(2));

  // no higher rank is in: the rank stops, as for a rank that grows the
  // cluster
  fsmap.erase(mds_gid_t(300), 0);
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{0, 1}), in_set());
  EXPECT_EQ((std::set<mds_rank_t>{2}), stopped_set());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_TRUE(draining_set().empty());
}

TEST_F(MDSDrainTest, EraseStartingOfStoppedRankStopsRank)
{
  // no drain: the behavior for a rank that grows the cluster
  fsmap.stop(mds_gid_t(102));
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 2);
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(2));

  fsmap.erase(mds_gid_t(300), 0);
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{0, 1}), in_set());
  EXPECT_EQ((std::set<mds_rank_t>{2}), stopped_set());
  EXPECT_TRUE(drained_set().empty());
}

TEST_F(MDSDrainTest, FailedDrainingRankStaysInDrainingSet)
{
  // a draining daemon fails: a standby replays the rank and the rank
  // continues to drain
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.sanity();

  EXPECT_TRUE(mdsmap().is_failed(1));
  EXPECT_TRUE(mdsmap().is_drain_requested(1));
  EXPECT_FALSE(mdsmap().is_drained(1));
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
  EXPECT_TRUE(mdsmap().is_degraded());

  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_REPLAY, mdsmap().get_state(1));
  EXPECT_TRUE(mdsmap().is_drain_requested(1));
}

TEST_F(MDSDrainTest, DamagedDrainingRankStaysInDrainingSet)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.damaged(mds_gid_t(101), 0);
  fsmap.sanity();

  EXPECT_TRUE(mdsmap().is_drain_requested(1));
  EXPECT_FALSE(mdsmap().is_drained(1));
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
}

TEST_F(MDSDrainTest, DamagedStartingNonTopRankIsNotDrained)
{
  // a standby starts a drained rank that is not held, and it cannot load
  // the rank: it reports down:damaged in up:starting. Rank 2 is in.
  drain_to_end(1, 101);
  fsmap.clear_drain(fscid, 1);
  fsmap.sanity();
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  fsmap.sanity();
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));

  // the rank stays in and becomes damaged. It is not drained: a drained
  // rank is never damaged.
  fsmap.damaged(mds_gid_t(300), 0);
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
  std::set<mds_rank_t> damaged;
  mdsmap().get_damaged_mds_set(damaged);
  EXPECT_EQ((std::set<mds_rank_t>{1}), damaged);
  EXPECT_TRUE(drained_set().empty());
  EXPECT_TRUE(draining_set().empty());
  EXPECT_TRUE(stopped_set().empty());
  EXPECT_FALSE(mdsmap().is_drained(1));
  EXPECT_FALSE(mdsmap().is_failed(1));
  EXPECT_FALSE(mdsmap().is_stopped(1));
  EXPECT_FALSE(mdsmap().is_up(1));
  EXPECT_FALSE(mdsmap().is_in(1));

  // "ceph mds repaired" makes the rank failed
  EXPECT_TRUE(fsmap.undamaged(fscid, 1));
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_failed(1));
  EXPECT_TRUE(mdsmap().is_in(1));
  mdsmap().get_damaged_mds_set(damaged);
  EXPECT_TRUE(damaged.empty());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_TRUE(stopped_set().empty());
  std::set<mds_rank_t> failed;
  mdsmap().get_failed_mds_set(failed);
  EXPECT_EQ((std::set<mds_rank_t>{1}), failed);

  // a standby replays the journal of the failed rank
  fsmap.insert(make_standby(301));
  fsmap.promote(mds_gid_t(301), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_REPLAY, mdsmap().get_state(1));
  EXPECT_FALSE(mdsmap().is_failed(1));
  EXPECT_TRUE(drained_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
}

TEST_F(MDSDrainTest, DamagedStartingHeldRankStaysInDrainingSet)
{
  // FSMap only: no command sequence gives this state. "fs drain" refuses a
  // rank whose daemon is in up:starting (EBUSY), and FSMap::promote()
  // starts only a drained rank that is not held. If the rank is in the
  // draining set, damaged() keeps it there.
  drain_to_end(1, 101);
  fsmap.clear_drain(fscid, 1);
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  fsmap.drain(fscid, 1);
  fsmap.sanity();

  fsmap.damaged(mds_gid_t(300), 0);
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{1}), draining_set());
  EXPECT_FALSE(mdsmap().is_in(1));

  EXPECT_TRUE(fsmap.undamaged(fscid, 1));
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_failed(1));
  fsmap.insert(make_standby(301));
  fsmap.promote(mds_gid_t(301), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_REPLAY, mdsmap().get_state(1));
  EXPECT_TRUE(mdsmap().is_drain_requested(1));
}

TEST_F(MDSDrainTest, DamagedStartingTopRank)
{
  // the highest rank: erase() stops the rank, as for a rank that grows the
  // cluster. This is the behavior of a rank that was not drained.
  drain_to_end(2, 102);
  fsmap.clear_drain(fscid, 2);
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 2);
  fsmap.sanity();
  ASSERT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(2));

  fsmap.damaged(mds_gid_t(300), 0);
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{0, 1}), in_set());
  std::set<mds_rank_t> damaged;
  mdsmap().get_damaged_mds_set(damaged);
  EXPECT_EQ((std::set<mds_rank_t>{2}), damaged);
  EXPECT_EQ((std::set<mds_rank_t>{2}), stopped_set());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_TRUE(draining_set().empty());
  EXPECT_FALSE(mdsmap().is_in(2));

  EXPECT_TRUE(fsmap.undamaged(fscid, 2));
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().is_drained(2));
  EXPECT_TRUE(drained_set().empty());

  // a standby takes the failed rank: the rank is up and not failed
  fsmap.insert(make_standby(301));
  fsmap.promote(mds_gid_t(301), fscid, 2);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(2));
  EXPECT_FALSE(mdsmap().is_failed(2));
  EXPECT_TRUE(stopped_set().empty());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
}

TEST_F(MDSDrainTest, StopDrainedRank)
{
  // the cluster shrinks into a held drained rank
  drain_to_end(2, 102);
  const auto e = next_epoch();
  fsmap.stop_drained(fscid, 2);
  fsmap.sanity();
  EXPECT_EQ(e, mdsmap().get_epoch());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1}), in_set());
  EXPECT_EQ((std::set<mds_rank_t>{2}), stopped_set());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_TRUE(draining_set().empty());
  EXPECT_TRUE(mdsmap().is_dne(2));

  // and into a drained rank that is not held
  drain_to_end(1, 101);
  fsmap.clear_drain(fscid, 1);
  fsmap.stop_drained(fscid, 1);
  fsmap.sanity();
  EXPECT_EQ((std::set<mds_rank_t>{0}), in_set());
  EXPECT_EQ((std::set<mds_rank_t>{1, 2}), stopped_set());
  EXPECT_TRUE(drained_set().empty());

  // a standby takes a stopped rank in up:starting
  fsmap.insert(make_standby(300));
  fsmap.promote(mds_gid_t(300), fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_STARTING, mdsmap().get_state(1));
}

TEST_F(MDSDrainTest, StopRemovesRankFromDrainingSet)
{
  fsmap.drain(fscid, 2);
  fsmap.stop(mds_gid_t(102));
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().is_drain_requested(2));
  EXPECT_FALSE(mdsmap().is_drained(2));
  EXPECT_TRUE(mdsmap().is_stopped(2));
  EXPECT_EQ((std::set<mds_rank_t>{0, 1}), in_set());
}

/*
 * The state that a rank with an empty cache requests at the end of
 * up:rejoin (MDSRank::rejoin_done()).
 */
TEST_F(MDSDrainTest, EmptyRejoinStateWithoutDrain)
{
  constexpr auto old_mons = ceph_release_t::umbrella;
  constexpr auto new_mons = ceph_release_t::vampire;
  auto state = [this](mds_rank_t rank, ceph_release_t release) {
    return mdsmap().get_empty_rejoin_state(rank, release);
  };

  // below max_mds: down:stopped would make a gap in "in", but a monitor
  // older than Vampire does not know down:drained
  EXPECT_EQ(MDSMap::STATE_STOPPED, state(1, old_mons));
  EXPECT_EQ(MDSMap::STATE_STOPPED, state(1, ceph_release_t::unknown));
  EXPECT_EQ(MDSMap::STATE_DRAINED, state(1, new_mons));
  EXPECT_EQ(MDSMap::STATE_DRAINED, state(2, new_mons));

  // rank 0 never becomes drained with no daemon
  EXPECT_EQ(MDSMap::STATE_STOPPED, state(0, old_mons));
  EXPECT_EQ(MDSMap::STATE_STOPPED, state(0, new_mons));

  // rank 2 is the highest rank in "in" and at max_mds: it stops
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_max_mds(2);
  });
  EXPECT_EQ(MDSMap::STATE_STOPPED, state(2, old_mons));
  EXPECT_EQ(MDSMap::STATE_STOPPED, state(2, new_mons));

  // rank 1 is at max_mds, but below rank 2 in "in"
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_max_mds(1);
  });
  EXPECT_EQ(MDSMap::STATE_STOPPED, state(1, old_mons));
  EXPECT_EQ(MDSMap::STATE_DRAINED, state(1, new_mons));
  EXPECT_EQ(MDSMap::STATE_STOPPED, state(2, new_mons));
}

TEST_F(MDSDrainTest, EmptyRejoinStateWithDrain)
{
  // "fs drain" passed its check of min_mon_release: the monitors know
  // down:drained
  fsmap.drain(fscid, 2);
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_max_mds(2);
  });
  for (const auto release : {ceph_release_t::umbrella,
                             ceph_release_t::vampire}) {
    EXPECT_EQ(MDSMap::STATE_DRAINED,
              mdsmap().get_empty_rejoin_state(2, release)) << release;
  }

  // rank 0 keeps its daemon when it is drained
  fsmap.drain(fscid, 0);
  for (const auto release : {ceph_release_t::umbrella,
                             ceph_release_t::vampire}) {
    EXPECT_EQ(MDSMap::STATE_STOPPED,
              mdsmap().get_empty_rejoin_state(0, release)) << release;
  }
}

TEST_F(MDSDrainTest, ResetFilesystemClearsSets)
{
  drain_to_end(1, 101);
  fsmap.drain(fscid, 2);
  set_state(102, MDSMap::STATE_DRAINING);
  fsmap.drain(fscid, 0);

  // a reset requires that no daemon holds a rank
  fsmap.erase(mds_gid_t(100), 0);
  fsmap.erase(mds_gid_t(102), 0);
  fsmap.sanity();

  fsmap.reset_filesystem(fscid);
  fsmap.sanity();
  EXPECT_TRUE(draining_set().empty());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_EQ((std::set<mds_rank_t>{0}), in_set());
  EXPECT_TRUE(mdsmap().is_failed(0));
  // the drained rank existed: it starts again in up:starting
  EXPECT_EQ((std::set<mds_rank_t>{1, 2}), stopped_set());
}

TEST_F(MDSDrainTest, EncodeDecodeKeepsSets)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  drain_to_end(2, 102);
  fsmap.sanity();

  MDSMap m = roundtrip(mdsmap(), CEPH_FEATURES_ALL);
  EXPECT_TRUE(m.is_drain_requested(1));
  EXPECT_TRUE(m.is_drain_requested(2));
  EXPECT_TRUE(m.is_drained(2));
  EXPECT_FALSE(m.is_drained(1));
  EXPECT_EQ(3u, m.get_num_in_mds());
  EXPECT_EQ(MDSMap::STATE_DRAINING, m.get_state(1));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, m.get_state(0));
}

TEST(MDSDrainStates, TestInstancesRoundTrip)
{
  for (const auto& m : MDSMap::generate_test_instances()) {
    MDSMap out = roundtrip(m, CEPH_FEATURES_ALL);
    std::set<mds_rank_t> a, b;
    m.get_draining_mds_set(a);
    out.get_draining_mds_set(b);
    EXPECT_EQ(a, b);
    m.get_drained_mds_set(a);
    out.get_drained_mds_set(b);
    EXPECT_EQ(a, b);
    // a drained rank is in
    std::set<mds_rank_t> in;
    out.get_mds_set(in);
    for (const auto& r : b) {
      EXPECT_TRUE(in.count(r));
    }
  }
}

TEST_F(MDSDrainTest, EncodeMasksDrainingForOldPeers)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);

  // a peer older than Vampire sees up:stopping
  MDSMap old = roundtrip(mdsmap(), FEATURES_PRE_VAMPIRE);
  EXPECT_EQ(MDSMap::STATE_STOPPING, old.get_state(1));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, old.get_state(0));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, old.get_state(2));
  // the sets are at the end of the encoding: a new decoder still reads them
  EXPECT_TRUE(old.is_drain_requested(1));

  // the in-memory map does not change
  EXPECT_EQ(MDSMap::STATE_DRAINING, mdsmap().get_state(1));

  const auto& info = mdsmap().get_info(1);
  EXPECT_EQ(MDSMap::STATE_DRAINING, info.get_state_for_features(CEPH_FEATURES_ALL));
  EXPECT_EQ(MDSMap::STATE_STOPPING, info.get_state_for_features(FEATURES_PRE_VAMPIRE));
  EXPECT_EQ(MDSMap::STATE_STOPPING, info.get_state_for_features(0));
  EXPECT_EQ(MDSMap::STATE_ACTIVE,
            mdsmap().get_info(0).get_state_for_features(FEATURES_PRE_VAMPIRE));
}

TEST_F(MDSDrainTest, MMDSMapReencodesForOldPeers)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);

  {
    auto msg = ceph::make_message<MMDSMap>(uuid_d(), mdsmap());
    EXPECT_TRUE(msg->has_draining);
    msg->encode_payload(FEATURES_PRE_VAMPIRE);
    MDSMap m;
    auto p = msg->get_encoded().cbegin();
    m.decode(p);
    EXPECT_EQ(MDSMap::STATE_STOPPING, m.get_state(1));
  }
  {
    auto msg = ceph::make_message<MMDSMap>(uuid_d(), mdsmap());
    msg->encode_payload(CEPH_FEATURES_ALL);
    MDSMap m;
    auto p = msg->get_encoded().cbegin();
    m.decode(p);
    EXPECT_EQ(MDSMap::STATE_DRAINING, m.get_state(1));
  }
}

TEST_F(MDSDrainTest, NautilusPeerSeesStopping)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  ASSERT_TRUE(HAVE_FEATURE(FEATURES_NAUTILUS, SERVER_VAMPIRE));
  ASSERT_FALSE(HAVE_FEATURE(FEATURES_NAUTILUS, SERVER_OCTOPUS));

  EXPECT_EQ(MDSMap::STATE_STOPPING,
            mdsmap().get_info(1).get_state_for_features(FEATURES_NAUTILUS));
  auto msg = ceph::make_message<MMDSMap>(uuid_d(), mdsmap());
  msg->encode_payload(FEATURES_NAUTILUS);
  MDSMap m;
  auto p = msg->get_encoded().cbegin();
  m.decode(p);
  EXPECT_EQ(MDSMap::STATE_STOPPING, m.get_state(1));
}

TEST_F(MDSDrainTest, MMDSMapWithoutDrainingIsNotReencoded)
{
  /* A map with no daemon in up:draining has the same encoding for a peer
   * older than Vampire, so its bytes do not show a re-encode. Put the
   * encoding of a map with a daemon in up:draining in the message: a
   * re-encode for such a peer changes up:draining to up:stopping.
   */
  auto msg = ceph::make_message<MMDSMap>(uuid_d(), mdsmap());
  EXPECT_FALSE(msg->has_draining);

  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  auto draining = ceph::make_message<MMDSMap>(uuid_d(), mdsmap());
  ASSERT_TRUE(draining->has_draining);
  const ceph::bufferlist before = draining->get_encoded();

  msg->encoded = before;
  msg->encode_payload(FEATURES_PRE_VAMPIRE);
  EXPECT_TRUE(before.contents_equal(msg->get_encoded()));

  // the control: a message with has_draining re-encodes the same bytes
  draining->encode_payload(FEATURES_PRE_VAMPIRE);
  EXPECT_FALSE(before.contents_equal(draining->get_encoded()));
}

/*
 * Rank 0 keeps the root inode. In up:draining it has the active role, and
 * when it is drained it keeps its daemon in up:draining.
 */
namespace {

std::set<mds_rank_t> drained_down_set(const MDSMap& m)
{
  std::set<mds_rank_t> s{7};
  m.get_drained_down_mds_set(s);
  return s;
}

} // namespace

TEST_F(MDSDrainTest, RoleOfDrainingRanks)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  set_state(102, MDSMap::STATE_STOPPING);
  fsmap.sanity();

  const auto& m = mdsmap();
  // the literal tests do not change
  EXPECT_FALSE(m.is_active(0));
  EXPECT_TRUE(m.is_draining(0));
  EXPECT_TRUE(m.is_stopping_or_draining(0));
  // rank 0 has the active role and does not leave
  EXPECT_TRUE(m.has_active_role(0));
  EXPECT_FALSE(m.is_leaving(0));
  EXPECT_TRUE(m.get_info(0).has_active_role());
  // rank 1 drains and rank 2 stops: both leave
  EXPECT_FALSE(m.has_active_role(1));
  EXPECT_TRUE(m.is_leaving(1));
  EXPECT_FALSE(m.get_info(1).has_active_role());
  EXPECT_FALSE(m.has_active_role(2));
  EXPECT_TRUE(m.is_leaving(2));
  // a rank with no daemon
  EXPECT_FALSE(m.has_active_role(3));
  EXPECT_FALSE(m.is_leaving(3));

  // an active rank
  set_state(102, MDSMap::STATE_ACTIVE);
  EXPECT_TRUE(mdsmap().has_active_role(2));
  EXPECT_FALSE(mdsmap().is_leaving(2));
  EXPECT_TRUE(mdsmap().get_info(2).has_active_role());
}

TEST_F(MDSDrainTest, ActiveRoleSet)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.sanity();

  // the literal set has only the rank in up:active
  std::set<mds_rank_t> s;
  mdsmap().get_active_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{2}), s);
  // rank 0 in up:draining has the active role, rank 1 leaves
  s.clear();
  mdsmap().get_active_role_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{0, 2}), s);

  // a rank in up:stopping or in recovery does not have the active role
  set_state(102, MDSMap::STATE_STOPPING);
  s.clear();
  mdsmap().get_active_role_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{0}), s);
  set_state(102, MDSMap::STATE_REJOIN);
  s.clear();
  mdsmap().get_active_role_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{0}), s);

  // rank 0 keeps the active role when it is drained
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  s.clear();
  mdsmap().get_active_role_mds_set(s);
  EXPECT_EQ((std::set<mds_rank_t>{0}), s);
}

TEST_F(MDSDrainTest, CheckHealthCountsRankZeroDraining)
{
  // rank 0 in up:draining is the only rank with the active role
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  set_state(101, MDSMap::STATE_REPLAY);
  set_state(102, MDSMap::STATE_REJOIN);

  MDSMap m = mdsmap();
  ASSERT_EQ(0, m.get_standby_count_wanted(0));
  // with a standby, the map wants one standby
  EXPECT_TRUE(m.check_health(1));
  EXPECT_EQ(1, m.get_standby_count_wanted(0));
  EXPECT_FALSE(m.check_health(1));

  // no rank with the active role: the map keeps the default
  set_state(100, MDSMap::STATE_REPLAY);
  MDSMap m2 = mdsmap();
  EXPECT_FALSE(m2.check_health(1));
  EXPECT_EQ(0, m2.get_standby_count_wanted(0));
}

TEST_F(MDSDrainTest, RankZeroDrainingKeepsResize)
{
  // rank 0 in up:draining does not leave: the map can change size
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  EXPECT_TRUE(mdsmap().is_resizeable());
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_resizeable());

  // another rank in up:draining or up:stopping blocks it
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  EXPECT_FALSE(mdsmap().is_resizeable());
  set_state(101, MDSMap::STATE_STOPPING);
  EXPECT_FALSE(mdsmap().is_resizeable());
  set_state(101, MDSMap::STATE_ACTIVE);
  EXPECT_TRUE(mdsmap().is_resizeable());
  set_state(102, MDSMap::STATE_STARTING);
  EXPECT_FALSE(mdsmap().is_resizeable());
}

TEST_F(MDSDrainTest, ClusterAvailableWithRankZeroDraining)
{
  next_epoch();
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  set_state(101, MDSMap::STATE_REPLAY);
  set_state(102, MDSMap::STATE_REJOIN);
  ASSERT_NE(0u, mdsmap().get_epoch());
  // rank 0 in up:draining serves clients: a client can mount
  EXPECT_EQ(MDSMap::AVAILABLE, mdsmap().is_cluster_available());

  // a rank other than 0 in up:draining does not count
  fsmap.drain(fscid, 1);
  set_state(100, MDSMap::STATE_REPLAY);
  set_state(101, MDSMap::STATE_DRAINING);
  EXPECT_EQ(MDSMap::STUCK_UNAVAILABLE, mdsmap().is_cluster_available());

  set_state(102, MDSMap::STATE_ACTIVE);
  EXPECT_EQ(MDSMap::AVAILABLE, mdsmap().is_cluster_available());
}

TEST_F(MDSDrainTest, RankZeroDrainedKeepsDaemon)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);

  const auto e = next_epoch();
  auto erased = fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  EXPECT_TRUE(erased.empty());
  EXPECT_EQ(e, mdsmap().get_epoch());

  const auto& m = mdsmap();
  EXPECT_EQ((std::set<mds_rank_t>{0}), drained_set());
  EXPECT_EQ((std::set<mds_rank_t>{0}), draining_set());
  EXPECT_EQ((std::set<mds_rank_t>{0, 1, 2}), in_set());
  EXPECT_TRUE(m.is_drained(0));
  EXPECT_TRUE(m.is_drain_requested(0));
  // the daemon stays in up:draining
  EXPECT_TRUE(fsmap.gid_exists(mds_gid_t(100)));
  EXPECT_TRUE(m.is_up(0));
  EXPECT_TRUE(m.is_in(0));
  EXPECT_EQ(mds_gid_t(100), m.get_gid(0));
  EXPECT_EQ(MDSMap::STATE_DRAINING, m.get_state(0));
  EXPECT_TRUE(m.has_active_role(0));
  // the rank is not "drained with no daemon"
  EXPECT_FALSE(m.is_drained_down(0));
  EXPECT_TRUE(drained_down_set(m).empty());
  EXPECT_EQ(0, m.get_num_drained_down_mds());
  EXPECT_FALSE(m.is_failed(0));
  EXPECT_FALSE(m.is_degraded());
  EXPECT_TRUE(m.is_resizeable());

  // a second report changes nothing but the epoch
  const auto e2 = next_epoch();
  erased = fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  EXPECT_TRUE(erased.empty());
  EXPECT_EQ(e2, mdsmap().get_epoch());
  EXPECT_EQ((std::set<mds_rank_t>{0}), drained_set());
  EXPECT_EQ(MDSMap::STATE_DRAINING, mdsmap().get_state(0));
}

TEST_F(MDSDrainTest, DrainedDownSet)
{
  EXPECT_TRUE(drained_down_set(mdsmap()).empty());

  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));
  drain_to_end(1, 101);
  fsmap.sanity();

  const auto& m = mdsmap();
  EXPECT_EQ((std::set<mds_rank_t>{0, 1}), drained_set());
  EXPECT_EQ((std::set<mds_rank_t>{1}), drained_down_set(m));
  EXPECT_EQ(1, m.get_num_drained_down_mds());
  EXPECT_TRUE(m.is_drained(1));
  EXPECT_TRUE(m.is_drained_down(1));
  EXPECT_FALSE(m.is_drained_down(0));
  EXPECT_FALSE(m.is_drained_down(2));

  // rank 1 stays drained with no daemon after its drain is cleared
  fsmap.clear_drain(fscid, 1);
  EXPECT_EQ((std::set<mds_rank_t>{1}), drained_down_set(mdsmap()));
}

TEST_F(MDSDrainTest, RankZeroLeavesDrainedSetWithItsDaemon)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));

  // the daemon of rank 0 fails: the rank is failed and stays in the
  // draining set
  fsmap.erase(mds_gid_t(100), 0);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().is_drained(0));
  EXPECT_TRUE(mdsmap().is_failed(0));
  EXPECT_TRUE(mdsmap().is_drain_requested(0));
  EXPECT_TRUE(drained_set().empty());

  // the next daemon replays the rank and drains it again
  fsmap.insert(make_standby(110));
  fsmap.promote(mds_gid_t(110), fscid, 0);
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_REPLAY, mdsmap().get_state(0));
  set_state(110, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(110));
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_drained(0));
  EXPECT_EQ(mds_gid_t(110), mdsmap().get_gid(0));
}

TEST_F(MDSDrainTest, DamagedRankZeroLeavesDrainedSet)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));

  fsmap.damaged(mds_gid_t(100), 0);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().is_drained(0));
  EXPECT_FALSE(mdsmap().is_failed(0));
  EXPECT_TRUE(mdsmap().is_any_damaged());
  EXPECT_TRUE(mdsmap().is_drain_requested(0));
  EXPECT_TRUE(drained_set().empty());
}

TEST_F(MDSDrainTest, ClearDrainOfDrainedRankZero)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));

  // one change: the rank leaves both sets and the daemon is up:active
  const auto e = next_epoch();
  EXPECT_TRUE(fsmap.clear_drain(fscid, 0));
  fsmap.sanity();
  EXPECT_EQ(e, mdsmap().get_epoch());
  EXPECT_TRUE(draining_set().empty());
  EXPECT_TRUE(drained_set().empty());
  EXPECT_EQ(mds_gid_t(100), mdsmap().get_gid(0));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, mdsmap().get_state(0));

  // a second clear changes nothing
  next_epoch();
  EXPECT_FALSE(fsmap.clear_drain(fscid, 0));
  EXPECT_EQ(e, mdsmap().get_epoch());

  // the same daemon drains the rank again
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  EXPECT_TRUE(mdsmap().is_drained(0));
  EXPECT_EQ(mds_gid_t(100), mdsmap().get_gid(0));
}

TEST_F(MDSDrainTest, ClearDrainOfRankZeroBeforeTheEnd)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);

  EXPECT_TRUE(fsmap.clear_drain(fscid, 0));
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().is_drain_requested(0));
  EXPECT_FALSE(mdsmap().is_drained(0));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, mdsmap().get_state(0));

  // a rank other than 0 finishes its drain
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  EXPECT_TRUE(fsmap.clear_drain(fscid, 1));
  EXPECT_EQ(MDSMap::STATE_DRAINING, mdsmap().get_state(1));
}

TEST_F(MDSDrainTest, ClearDrainOfRecoveringRankZero)
{
  // the daemon of rank 0 is not up:draining: its state does not change
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_REJOIN);
  EXPECT_TRUE(fsmap.clear_drain(fscid, 0));
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_REJOIN, mdsmap().get_state(0));
}

TEST_F(MDSDrainTest, RankZeroDrainedInvariant)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();

  // rank 0 in the drained set keeps its daemon in up:draining
  set_state(100, MDSMap::STATE_ACTIVE);
  EXPECT_DEATH(fsmap.sanity(), "");
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.sanity();

  // a drained rank with a daemon does not stop as a drained rank
  EXPECT_DEATH(fsmap.stop_drained(fscid, 0), "");
}

TEST_F(MDSDrainTest, RankZeroDrainedNeedsUpDraining)
{
  // only a daemon in up:draining of a rank in the draining set can report
  // the end of the drain of rank 0
  fsmap.drain(fscid, 0);
  EXPECT_DEATH(fsmap.drained(mds_gid_t(100)), "");
  fsmap.clear_drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  EXPECT_DEATH(fsmap.drained(mds_gid_t(100)), "");
}

TEST_F(MDSDrainTest, EncodeKeepsDrainedRankZero)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();

  // a peer of this release sees rank 0 in up:draining and drained
  MDSMap m = roundtrip(mdsmap(), CEPH_FEATURES_ALL);
  EXPECT_EQ(MDSMap::STATE_DRAINING, m.get_state(0));
  EXPECT_TRUE(m.is_drained(0));
  EXPECT_TRUE(m.is_drain_requested(0));
  EXPECT_FALSE(m.is_drained_down(0));

  auto msg = ceph::make_message<MMDSMap>(uuid_d(), mdsmap());
  EXPECT_TRUE(msg->has_draining);
  msg->encode_payload(CEPH_FEATURES_ALL);
  MDSMap fm;
  auto p = msg->get_encoded().cbegin();
  fm.decode(p);
  EXPECT_EQ(MDSMap::STATE_DRAINING, fm.get_state(0));
  EXPECT_TRUE(fm.is_drained(0));
}

/*
 * The monitor stores the FSMap with the features of the quorum, and each
 * monitor runs FSMap::sanity() on the map that it loads. With all
 * features, the store keeps rank 0 in up:draining and in the drained set.
 */
TEST_F(MDSDrainTest, FSMapStoreKeepsRankZeroDrainingAndDrained)
{
  auto store_roundtrip = [this]() {
    ceph::bufferlist bl;
    fsmap.encode(bl, CEPH_FEATURES_ALL);
    FSMap out;
    auto p = bl.cbegin();
    out.decode(p);
    out.sanity();
    return out;
  };

  // rank 0 in up:draining
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.sanity();
  {
    FSMap out = store_roundtrip();
    const auto& m = out.get_filesystem(fscid).get_mds_map();
    EXPECT_EQ(MDSMap::STATE_DRAINING, m.get_state(0));
    EXPECT_TRUE(m.is_drain_requested(0));
    EXPECT_FALSE(m.is_drained(0));
    EXPECT_EQ(MDSMap::STATE_DRAINING,
              out.get_info_gid(mds_gid_t(100)).state);
  }

  // rank 0 in the drained set, with its daemon in up:draining
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  {
    FSMap out = store_roundtrip();
    const auto& m = out.get_filesystem(fscid).get_mds_map();
    EXPECT_EQ(MDSMap::STATE_DRAINING, m.get_state(0));
    EXPECT_EQ(mds_gid_t(100), m.get_gid(0));
    EXPECT_TRUE(m.is_drain_requested(0));
    EXPECT_TRUE(m.is_drained(0));
    EXPECT_FALSE(m.is_drained_down(0));
  }
}

/*
 * The monitor adds rank 0 to the drained set only if the request of
 * down:drained comes from its daemon in up:draining while rank 0 is in the
 * draining set. It ignores a late request, for example one that comes
 * after "fs clear-drain".
 */
TEST_F(MDSDrainTest, RankZeroReportsDrainedOnlyInUpDraining)
{
  EXPECT_FALSE(mdsmap().can_rank0_report_drained());

  // in the draining set, but the daemon is not in up:draining yet
  fsmap.drain(fscid, 0);
  EXPECT_FALSE(mdsmap().can_rank0_report_drained());

  set_state(100, MDSMap::STATE_DRAINING);
  EXPECT_TRUE(mdsmap().can_rank0_report_drained());
  // the end of the drain: rank 0 is in the drained set, and its daemon
  // stays in up:draining. A repeated request also passes the test.
  fsmap.drained(mds_gid_t(100));
  EXPECT_TRUE(mdsmap().can_rank0_report_drained());

  // "fs clear-drain 0": the daemon is up:active again
  ASSERT_TRUE(fsmap.clear_drain(fscid, 0));
  fsmap.sanity();
  EXPECT_EQ(MDSMap::STATE_ACTIVE, mdsmap().get_state(0));
  EXPECT_FALSE(mdsmap().can_rank0_report_drained());

  // "fs drain 0" again: the daemon is not in up:draining yet
  fsmap.drain(fscid, 0);
  EXPECT_FALSE(mdsmap().can_rank0_report_drained());

  // a new daemon of rank 0 in a recovery state
  fsmap.erase(mds_gid_t(100), 0);
  fsmap.insert(make_standby(110));
  fsmap.promote(mds_gid_t(110), fscid, 0);
  fsmap.sanity();
  EXPECT_FALSE(mdsmap().can_rank0_report_drained());
  set_state(110, MDSMap::STATE_DRAINING);
  EXPECT_TRUE(mdsmap().can_rank0_report_drained());

  // the state of the other ranks does not count
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  ASSERT_TRUE(fsmap.clear_drain(fscid, 0));
  EXPECT_FALSE(mdsmap().can_rank0_report_drained());
}

TEST_F(MDSDrainTest, HoldDrainedReportWhileRankRecovers)
{
  fsmap.drain(fscid, 2);
  set_state(102, MDSMap::STATE_DRAINING);
  auto held = [this](uint64_t gid) {
    const auto& m = mdsmap();
    return m.must_hold_drained_report(m.get_info_gid(mds_gid_t(gid)));
  };
  // no other rank recovers
  EXPECT_FALSE(held(102));

  // rank 1 has rank 2 in its recovery set in these states
  for (const auto s : {MDSMap::STATE_RESOLVE, MDSMap::STATE_RECONNECT,
                       MDSMap::STATE_REJOIN}) {
    set_state(101, s);
    EXPECT_TRUE(held(102)) << ceph_mds_state_name(s);
  }

  // rank 1 has no recovery set yet, or it handles a rank that leaves
  for (const auto s : {MDSMap::STATE_REPLAY, MDSMap::STATE_CLIENTREPLAY,
                       MDSMap::STATE_ACTIVE, MDSMap::STATE_STOPPING,
                       MDSMap::STATE_DRAINING}) {
    set_state(101, s);
    EXPECT_FALSE(held(102)) << ceph_mds_state_name(s);
  }

  // a failed rank 1: the map is degraded, but the daemon of rank 2 can be
  // the only daemon that can take rank 1
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_degraded());
  EXPECT_FALSE(held(102));

  // a new daemon of rank 1 replays, and then it resolves
  fsmap.insert(make_standby(110));
  fsmap.promote(mds_gid_t(110), fscid, 1);
  fsmap.sanity();
  set_state(110, MDSMap::STATE_REPLAY);
  EXPECT_FALSE(held(102));
  set_state(110, MDSMap::STATE_RESOLVE);
  EXPECT_TRUE(held(102));

  // only a daemon in up:draining is held. A daemon in up:rejoin with no
  // metadata also requests down:drained (MDSRank::rejoin_done()). The
  // monitor does not hold it: a hold in up:rejoin would make two empty
  // ranks in up:rejoin hold each other with no end.
  set_state(102, MDSMap::STATE_REJOIN);
  EXPECT_FALSE(held(102));
  // two empty ranks in up:rejoin request down:drained: neither is held
  set_state(110, MDSMap::STATE_REJOIN);
  EXPECT_FALSE(held(102));
  EXPECT_FALSE(held(110));
  set_state(110, MDSMap::STATE_RESOLVE);
  set_state(102, MDSMap::STATE_ACTIVE);
  EXPECT_FALSE(held(102));
  set_state(102, MDSMap::STATE_DRAINING);
  EXPECT_TRUE(held(102));

  // rank 0 keeps its daemon when it is drained: no rank waits for it
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  EXPECT_FALSE(held(100));
  EXPECT_TRUE(held(102));
}

TEST_F(MDSDrainTest, EncodeMasksRankZeroDrainingAsActive)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);

  // a peer older than Vampire sees rank 0 up:active and rank 1 up:stopping
  MDSMap old = roundtrip(mdsmap(), FEATURES_PRE_VAMPIRE);
  EXPECT_EQ(MDSMap::STATE_ACTIVE, old.get_state(0));
  EXPECT_EQ(MDSMap::STATE_STOPPING, old.get_state(1));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, old.get_state(2));

  const auto& info = mdsmap().get_info(0);
  EXPECT_EQ(MDSMap::STATE_DRAINING, info.get_state_for_features(CEPH_FEATURES_ALL));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, info.get_state_for_features(FEATURES_PRE_VAMPIRE));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, info.get_state_for_features(FEATURES_NAUTILUS));
  EXPECT_EQ(MDSMap::STATE_ACTIVE, info.get_state_for_features(0));

  // MMDSMap encodes the map again for such a peer
  auto msg = ceph::make_message<MMDSMap>(uuid_d(), mdsmap());
  msg->encode_payload(FEATURES_PRE_VAMPIRE);
  MDSMap m;
  auto p = msg->get_encoded().cbegin();
  m.decode(p);
  EXPECT_EQ(MDSMap::STATE_ACTIVE, m.get_state(0));
  EXPECT_EQ(MDSMap::STATE_STOPPING, m.get_state(1));
}

TEST_F(MDSDrainTest, SummariesCountDrainedRanksWithNoDaemon)
{
  // drained rank 0 keeps its daemon: the summaries do not count it
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  {
    std::ostringstream daemons, summary, mds_summary;
    fsmap.print_daemon_summary(daemons);
    fsmap.print_summary(nullptr, &summary);
    mdsmap().print_summary(nullptr, &mds_summary);
    EXPECT_EQ("3/3 daemons up", daemons.str());
    EXPECT_EQ(std::string::npos, summary.str().find("drained"));
    EXPECT_EQ(std::string::npos, mds_summary.str().find("drained"));
    EXPECT_NE(std::string::npos, mds_summary.str().find("up:draining"));
  }

  // rank 1 is drained with no daemon
  drain_to_end(1, 101);
  fsmap.sanity();
  {
    std::ostringstream daemons, summary, mds_summary;
    fsmap.print_daemon_summary(daemons);
    fsmap.print_summary(nullptr, &summary);
    mdsmap().print_summary(nullptr, &mds_summary);
    EXPECT_EQ("2/3 daemons up (1 drained)", daemons.str());
    EXPECT_NE(std::string::npos, summary.str().find(", 1 drained"));
    EXPECT_NE(std::string::npos, mds_summary.str().find(", 1 drained"));
  }

  ceph::JSONFormatter f;
  f.open_object_section("fsmap");
  fsmap.print_summary(&f, nullptr);
  f.close_section();
  std::ostringstream json;
  f.flush(json);
  EXPECT_NE(std::string::npos, json.str().find("\"drained\":1"));
}

TEST_F(MDSDrainTest, DumpShowsSets)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  drain_to_end(2, 102);

  std::ostringstream oss;
  mdsmap().print(oss);
  const std::string out = oss.str();
  EXPECT_NE(std::string::npos, out.find("in\t0,1,2\n"));
  EXPECT_NE(std::string::npos, out.find("draining\t1,2\n"));
  EXPECT_NE(std::string::npos, out.find("drained\t2\n"));
  EXPECT_NE(std::string::npos, out.find("up:draining"));

  std::ostringstream summary;
  mdsmap().print_summary(nullptr, &summary);
  EXPECT_NE(std::string::npos, summary.str().find("1 drained"));

  // "ceph fs dump -f json" and "ceph fs get -f json"
  ceph::JSONFormatter f;
  f.open_object_section("mdsmap");
  mdsmap().dump(&f);
  f.close_section();
  std::ostringstream json;
  f.flush(json);
  EXPECT_NE(std::string::npos, json.str().find("\"in\":[0,1,2]"));
  EXPECT_NE(std::string::npos, json.str().find("\"draining\":[1,2]"));
  EXPECT_NE(std::string::npos, json.str().find("\"drained\":[2]"));
}

TEST_F(MDSDrainTest, FSMapSummariesShowDrainedRanks)
{
  // without a drained rank, the summaries do not tell "drained"
  {
    std::ostringstream daemons, summary;
    fsmap.print_daemon_summary(daemons);
    fsmap.print_summary(nullptr, &summary);
    EXPECT_EQ("3/3 daemons up", daemons.str());
    EXPECT_EQ(std::string::npos, summary.str().find("drained"));
  }

  // "ceph status": a drained rank is in, but it has no daemon
  drain_to_end(2, 102);
  fsmap.sanity();
  {
    std::ostringstream daemons, summary;
    fsmap.print_daemon_summary(daemons);
    fsmap.print_summary(nullptr, &summary);
    EXPECT_EQ("2/3 daemons up (1 drained)", daemons.str());
    EXPECT_NE(std::string::npos, summary.str().find(", 1 drained"));
    EXPECT_EQ(std::string::npos, summary.str().find("failed"));
  }

  // a failed rank and a drained rank
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.sanity();
  {
    std::ostringstream daemons;
    fsmap.print_daemon_summary(daemons);
    EXPECT_EQ("1/3 daemons up (1 failed, 1 drained)", daemons.str());
  }

  // "ceph mds stat -f json"
  ceph::JSONFormatter f;
  f.open_object_section("fsmap");
  fsmap.print_summary(&f, nullptr);
  f.close_section();
  std::ostringstream json;
  f.flush(json);
  EXPECT_NE(std::string::npos, json.str().find("\"drained\":1"));
  EXPECT_NE(std::string::npos, json.str().find("\"failed\":1"));
}

/*
 * The quiesce db cluster: the members are the daemons in up:active and in
 * up:draining. The leader is the member with the active role (up:active,
 * or rank 0 in up:draining) and the lowest rank. A member that leaves is
 * the leader only if no member has the active role.
 */
namespace {

using QdbMembers = std::unordered_set<mds_gid_t>;

QdbMembers qdb_members(std::initializer_list<uint64_t> gids)
{
  QdbMembers s;
  for (auto g : gids)
    s.insert(mds_gid_t(g));
  return s;
}

} // namespace

TEST_F(MDSDrainTest, QuiesceClusterOfActiveRanks)
{
  mds_gid_t leader;
  QdbMembers members;
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSDrainTest, QuiesceClusterReplacesTheOutput)
{
  mds_gid_t leader(999);
  QdbMembers members = qdb_members({999, 998});
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSDrainTest, QuiesceClusterHasDrainingDaemon)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.sanity();

  mds_gid_t leader;
  QdbMembers members;
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSDrainTest, QuiesceClusterPrefersActiveLeaderToLowerDrainingRank)
{
  // rank 0 recovers after a failure, rank 1 drains, rank 2 is active
  set_state(100, MDSMap::STATE_REPLAY);
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);

  mds_gid_t leader;
  QdbMembers members;
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(102), leader);
  EXPECT_EQ(qdb_members({101, 102}), members);
}

TEST_F(MDSDrainTest, QuiesceClusterDrainingLeaderWithoutActiveMember)
{
  set_state(100, MDSMap::STATE_REPLAY);
  fsmap.drain(fscid, 1);
  fsmap.drain(fscid, 2);
  set_state(102, MDSMap::STATE_DRAINING);
  set_state(101, MDSMap::STATE_DRAINING);

  mds_gid_t leader;
  QdbMembers members;
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(101), leader);
  EXPECT_EQ(qdb_members({101, 102}), members);

  // an active member replaces the draining leader
  set_state(100, MDSMap::STATE_ACTIVE);
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSDrainTest, QuiesceClusterWithoutStoppingOrRecoveringDaemons)
{
  // a daemon of an older release in up:stopping is not a member: it resets
  // its quiesce agent, and its inactive responder acknowledges a quiesce
  // without the roots, so the leader counts each root as QUIESCING
  set_state(102, MDSMap::STATE_STOPPING);
  set_state(101, MDSMap::STATE_REJOIN);

  mds_gid_t leader;
  QdbMembers members;
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100}), members);

  set_state(101, MDSMap::STATE_CLIENTREPLAY);
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(qdb_members({100}), members);
}

TEST_F(MDSDrainTest, QuiesceClusterWithoutStandbyReplay)
{
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_flag(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY);
  });
  fsmap.insert(make_standby(200));
  fsmap.assign_standby_replay(mds_gid_t(200), fscid, 0);
  fsmap.sanity();

  mds_gid_t leader;
  QdbMembers members;
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSDrainTest, QuiesceClusterWithoutDrainedRank)
{
  drain_to_end(1, 101);
  fsmap.sanity();

  mds_gid_t leader;
  QdbMembers members;
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 102}), members);
}

TEST_F(MDSDrainTest, QuiesceClusterWithoutMember)
{
  for (uint64_t gid : {100, 101, 102})
    set_state(gid, MDSMap::STATE_REPLAY);

  mds_gid_t leader(100);
  QdbMembers members = qdb_members({100});
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(MDS_GID_NONE, leader);
  EXPECT_TRUE(members.empty());
}

TEST_F(MDSDrainTest, QuiesceClusterRankZeroDrainingStaysLeader)
{
  // rank 0 in up:draining has the active role: it stays the leader, and a
  // member in up:active does not replace it
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.sanity();

  mds_gid_t leader;
  QdbMembers members;
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);

  // rank 0 is drained and keeps its daemon: it stays the leader
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);

  // with a draining rank 1 and no other active member, rank 0 leads
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  set_state(102, MDSMap::STATE_REPLAY);
  mdsmap().calc_quiesce_db_cluster(leader, members);
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101}), members);
}

/*
 * The quiesce db cluster with daemons in up:stopping and in up:draining.
 * A daemon of this release in up:stopping is a member. A member in
 * up:stopping or up:draining is the leader only if no member is
 * up:active. Then the member in up:stopping or up:draining with the
 * lowest rank is the leader. unittest_mds_quiesce_cluster has the tests
 * with daemons in up:stopping and no draining rank.
 */
class MDSQuiesceStoppingTest : public MDSDrainTest {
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
  std::pair<mds_gid_t, QdbMembers> cluster() const {
    mds_gid_t leader(999);
    QdbMembers members = qdb_members({999});
    mdsmap().calc_quiesce_db_cluster(leader, members);
    return {leader, members};
  }
};

TEST_F(MDSQuiesceStoppingTest, ActiveLeaderBeforeStoppingAndDraining)
{
  set_state(100, MDSMap::STATE_REPLAY);
  stop_new(101);
  fsmap.drain(fscid, 2);
  set_state(102, MDSMap::STATE_DRAINING);
  set_state(100, MDSMap::STATE_ACTIVE);
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(100), leader);
  EXPECT_EQ(qdb_members({100, 101, 102}), members);
}

TEST_F(MDSQuiesceStoppingTest, LowestLeavingRankLeadsWithoutActiveMember)
{
  // stopping and draining members have the same priority: the lowest
  // rank is the leader
  set_state(100, MDSMap::STATE_REPLAY);
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  stop_new(102);
  auto [leader, members] = cluster();
  EXPECT_EQ(mds_gid_t(101), leader);
  EXPECT_EQ(qdb_members({101, 102}), members);

  fsmap.clear_drain(fscid, 1);
  stop_new(101);
  fsmap.drain(fscid, 2);
  set_state(102, MDSMap::STATE_DRAINING);
  std::tie(leader, members) = cluster();
  EXPECT_EQ(mds_gid_t(101), leader);
  EXPECT_EQ(qdb_members({101, 102}), members);
}

/*
 * The health check FS_WITH_DRAINING_RANK (HEALTH_WARN): it is raised while
 * a rank of a file system is in the draining set or in the drained set.
 * There is one detail line for each such rank. The line tells the state
 * of the rank and what ends that state.
 */
class MDSDrainHealthTest : public MDSDrainTest {
protected:
  static constexpr const char* CHECK = "FS_WITH_DRAINING_RANK";

  void SetUp() override {
    MDSDrainTest::SetUp();
    // daemons of this release, with the plain names of real daemons ("a",
    // "b" and "c"), so that a detail line shows the real text
    for (uint64_t gid = 100; gid < 103; ++gid) {
      set_features(gid, CEPH_FEATURES_ALL);
      const std::string name(1, char('a' + (gid - 100)));
      fsmap.modify_daemon(mds_gid_t(gid), [&name](auto& info) {
        info.name = name;
      });
    }
  }

  void set_joinable(bool joinable) {
    fsmap.modify_filesystem(fscid, [joinable](auto&& fs) {
      if (joinable) {
        fs.get_mds_map().clear_flag(CEPH_MDSMAP_NOT_JOINABLE);
      } else {
        fs.get_mds_map().set_flag(CEPH_MDSMAP_NOT_JOINABLE);
      }
    });
  }

  void set_features(uint64_t gid, uint64_t features) {
    fsmap.modify_daemon(mds_gid_t(gid), [features](auto& info) {
      info.mds_features = features;
    });
  }

  void set_max_mds(mds_rank_t max) {
    fsmap.modify_filesystem(fscid, [max](auto&& fs) {
      fs.get_mds_map().set_max_mds(max);
    });
  }

  health_check_map_t checks() const {
    health_check_map_t checks;
    mdsmap().get_health_checks(&checks);
    return checks;
  }

  std::vector<std::string> details() const {
    auto c = checks();
    auto it = c.checks.find(CHECK);
    if (it == c.checks.end()) {
      return {};
    }
    const auto& d = it->second.detail;
    return std::vector<std::string>(d.begin(), d.end());
  }
};

TEST_F(MDSDrainHealthTest, NoCheckWithoutDrain)
{
  EXPECT_FALSE(has_health_check(CHECK));
}

TEST_F(MDSDrainHealthTest, DrainingRank)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.sanity();

  auto c = checks();
  ASSERT_EQ(1u, c.checks.count(CHECK));
  const auto& check = c.checks.at(CHECK);
  EXPECT_EQ(HEALTH_WARN, check.severity);
  EXPECT_EQ("%num% MDS rank%plurals% %isorare% draining or drained",
            check.summary);
  EXPECT_EQ(1, check.count);
  EXPECT_EQ(std::vector<std::string>{"fs a rank 1 is draining"}, details());
}

TEST_F(MDSDrainHealthTest, DrainRequestedBeforeUpDraining)
{
  // the monitor did not yet move the daemon from up:active to up:draining
  fsmap.drain(fscid, 1);
  EXPECT_EQ(std::vector<std::string>{"fs a rank 1 is draining"}, details());
}

TEST_F(MDSDrainHealthTest, DrainedAndHeldRank)
{
  drain_to_end(1, 101);
  fsmap.sanity();
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is drained and held; run "
              "'ceph fs clear-drain a 1' to start it again"},
            details());
}

TEST_F(MDSDrainHealthTest, DrainedRankThatIsNotHeld)
{
  drain_to_end(1, 101);
  ASSERT_TRUE(fsmap.clear_drain(fscid, 1));
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_drained(1));
  ASSERT_FALSE(mdsmap().is_drain_requested(1));
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is drained; a standby daemon will start it"},
            details());
}

TEST_F(MDSDrainHealthTest, DrainedRankThatIsNotHeldWhileNotJoinable)
{
  // the monitor gives no rank to a standby daemon while the file system
  // is not joinable
  drain_to_end(1, 101);
  ASSERT_TRUE(fsmap.clear_drain(fscid, 1));
  set_joinable(false);
  fsmap.sanity();
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is drained; no standby daemon starts it while "
              "the file system is not joinable"},
            details());

  set_joinable(true);
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is drained; a standby daemon will start it"},
            details());
}

TEST_F(MDSDrainHealthTest, DrainedRankThatIsNotHeldWhileNotResizeable)
{
  // MDSMonitor::maybe_resize_cluster() starts a drained rank only when the
  // map is resizeable
  const std::vector<std::string> waits{
    "fs a rank 2 is drained; a standby daemon will start it when no other "
    "rank is failed, damaged, recovering, creating, starting, stopping or "
    "draining"};
  const std::vector<std::string> starts{
    "fs a rank 2 is drained; a standby daemon will start it"};
  drain_to_end(2, 102);
  ASSERT_TRUE(fsmap.clear_drain(fscid, 2));
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_resizeable());
  EXPECT_EQ(starts, details());

  // a rank recovers
  set_state(101, MDSMap::STATE_REJOIN);
  ASSERT_FALSE(mdsmap().is_resizeable());
  EXPECT_EQ(waits, details());

  // a failed rank
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.sanity();
  EXPECT_EQ(waits, details());

  // a standby daemon takes rank 1, and rank 1 is active again
  fsmap.insert(make_standby(110));
  fsmap.promote(mds_gid_t(110), fscid, 1);
  set_state(110, MDSMap::STATE_ACTIVE);
  fsmap.sanity();
  EXPECT_EQ(starts, details());

  // a rank that stops
  set_state(110, MDSMap::STATE_STOPPING);
  EXPECT_EQ(waits, details());
  set_state(110, MDSMap::STATE_ACTIVE);

  // rank 0 in up:draining has the active role: the map is resizeable
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  ASSERT_TRUE(mdsmap().is_resizeable());
  EXPECT_EQ((std::vector<std::string>{"fs a rank 0 is draining",
                                      starts[0]}),
            details());

  // the file system is not joinable: that line comes first
  set_joinable(false);
  set_state(110, MDSMap::STATE_STOPPING);
  EXPECT_EQ((std::vector<std::string>{
              "fs a rank 0 is draining",
              "fs a rank 2 is drained; no standby daemon starts it while "
              "the file system is not joinable"}),
            details());
}

TEST_F(MDSDrainHealthTest, DrainedAndHeldRankWhileNotJoinable)
{
  // the operator must clear the drain also while the file system is not
  // joinable
  drain_to_end(1, 101);
  set_joinable(false);
  fsmap.sanity();
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is drained and held; run "
              "'ceph fs clear-drain a 1' to start it again"},
            details());
}

TEST_F(MDSDrainHealthTest, FailedRankInDrainingSet)
{
  // the daemon of a draining rank fails, and no standby takes the rank
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.erase(mds_gid_t(101), 0);
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_failed(1));
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is in the draining set and has no daemon"},
            details());

  // a standby replays the rank: the rank continues to drain
  fsmap.insert(make_standby(110));
  fsmap.promote(mds_gid_t(110), fscid, 1);
  fsmap.sanity();
  ASSERT_EQ(MDSMap::STATE_REPLAY, mdsmap().get_state(1));
  EXPECT_EQ(std::vector<std::string>{"fs a rank 1 is draining"}, details());
}

TEST_F(MDSDrainHealthTest, FailedRankZeroInDrainingSet)
{
  // rank 0 does not stay up:active when its daemon fails
  fsmap.drain(fscid, 0);
  fsmap.erase(mds_gid_t(100), 0);
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_failed(0));
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 0 is in the draining set and has no daemon"},
            details());

  // a standby replays rank 0: the rank is not up:active, so the line must
  // not say that it stays up:active
  fsmap.insert(make_standby(110));
  fsmap.promote(mds_gid_t(110), fscid, 0);
  fsmap.sanity();
  ASSERT_EQ(MDSMap::STATE_REPLAY, mdsmap().get_state(0));
  EXPECT_EQ(std::vector<std::string>{"fs a rank 0 is draining"}, details());
}

TEST_F(MDSDrainHealthTest, StoppingRankInDrainingSet)
{
  // MDSMonitor::maybe_resize_cluster() stops the highest rank when it is
  // up:active and "in" is larger than max_mds. A rank in the draining set
  // is up:active before the monitor moves it to up:draining, or always if
  // its daemon cannot drain.
  fsmap.drain(fscid, 2);
  set_max_mds(2);
  set_state(102, MDSMap::STATE_STOPPING);
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_drain_requested(2));
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 2 is in the draining set and is stopping; "
              "max_mds is 2"},
            details());
}

TEST_F(MDSDrainHealthTest, DamagedRankInDrainingSet)
{
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.damaged(mds_gid_t(101), 0);
  fsmap.sanity();
  ASSERT_FALSE(mdsmap().is_up(1));
  ASSERT_FALSE(mdsmap().is_failed(1));
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is in the draining set and has no daemon"},
            details());
}

TEST_F(MDSDrainHealthTest, DrainedRankAtOrAboveMaxMds)
{
  drain_to_end(2, 102);
  set_max_mds(2);
  fsmap.sanity();
  const std::vector<std::string> expected{
    "fs a rank 2 is drained; max_mds is 2, the monitor stops the rank when "
    "it is the highest rank"};
  // held
  EXPECT_EQ(expected, details());
  // not held
  ASSERT_TRUE(fsmap.clear_drain(fscid, 2));
  EXPECT_EQ(expected, details());
}

TEST_F(MDSDrainHealthTest, RankZeroDraining)
{
  // rank 0 in the draining set, before the monitor moves its daemon from
  // up:active to up:draining
  fsmap.drain(fscid, 0);
  fsmap.sanity();
  ASSERT_TRUE(mdsmap().is_active(0));
  EXPECT_TRUE(has_health_check(CHECK));
  EXPECT_EQ(std::vector<std::string>{"fs a rank 0 is draining"}, details());
}

TEST_F(MDSDrainHealthTest, DaemonThatCannotDrain)
{
  // a daemon of an older release took rank 1 after "fs drain"
  set_features(101, FEATURES_PRE_VAMPIRE);
  fsmap.drain(fscid, 1);
  fsmap.sanity();
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is in the draining set, but daemon mds.b does "
              "not support a drain"},
            details());

  // The incompat feature 13 keeps the daemons of older releases out of a
  // file system in which rank 0 drains, so this state does not occur. The
  // check gives the same line as for the other ranks.
  set_features(100, FEATURES_PRE_VAMPIRE);
  fsmap.drain(fscid, 0);
  EXPECT_EQ((std::vector<std::string>{
               "fs a rank 0 is in the draining set, but daemon mds.a does "
               "not support a drain",
               "fs a rank 1 is in the draining set, but daemon mds.b does "
               "not support a drain"}),
            details());
}

TEST_F(MDSDrainHealthTest, OneDetailForEachRank)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  drain_to_end(1, 101);
  fsmap.drain(fscid, 2);
  set_state(102, MDSMap::STATE_DRAINING);
  fsmap.sanity();

  auto c = checks();
  ASSERT_EQ(1u, c.checks.count(CHECK));
  EXPECT_EQ(3, c.checks.at(CHECK).count);
  EXPECT_EQ((std::vector<std::string>{
               "fs a rank 0 is draining",
               "fs a rank 1 is drained and held; run "
               "'ceph fs clear-drain a 1' to start it again",
               "fs a rank 2 is draining"}),
            details());
}

TEST_F(MDSDrainHealthTest, DrainingRankAfterClearDrain)
{
  // "fs clear-drain 1" while the daemon drains: the rank is in no drain
  // set, but the daemon finishes the drain first
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  ASSERT_TRUE(fsmap.clear_drain(fscid, 1));
  fsmap.sanity();
  ASSERT_FALSE(mdsmap().is_draining_or_drained(1));
  auto c = checks();
  ASSERT_EQ(1u, c.checks.count(CHECK));
  EXPECT_EQ(1, c.checks.at(CHECK).count);
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 finishes its drain; a standby daemon will then "
              "start the rank"},
            details());

  set_joinable(false);
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 finishes its drain; no standby daemon will then "
              "start the rank while the file system is not joinable"},
            details());
  set_joinable(true);

  // a lower max_mds: the monitor stops the drained rank
  set_max_mds(1);
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 finishes its drain; max_mds is 1, the monitor "
              "will then stop the rank when it is the highest rank"},
            details());
  set_max_mds(3);

  // the drain ends: the rank is drained and not held
  fsmap.drained(mds_gid_t(101));
  fsmap.sanity();
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 1 is drained; a standby daemon will start it"},
            details());
}

TEST_F(MDSDrainHealthTest, CheckClearsAfterClearDrainAndStart)
{
  drain_to_end(1, 101);
  ASSERT_TRUE(fsmap.clear_drain(fscid, 1));
  EXPECT_TRUE(has_health_check(CHECK));

  // a standby starts the drained rank
  fsmap.insert(make_standby(110));
  fsmap.promote(mds_gid_t(110), fscid, 1);
  fsmap.sanity();
  ASSERT_FALSE(mdsmap().is_drained(1));
  EXPECT_FALSE(has_health_check(CHECK));
}

TEST_F(MDSDrainHealthTest, TwoFilesystems)
{
  auto fs = fsmap.create_filesystem("b", 3, 4, CEPH_FEATURES_ALL, false);
  const auto fscid_b =
    fsmap.commit_filesystem(FS_CLUSTER_ID_NONE, std::move(fs)).get_fscid();
  fsmap.insert(make_standby(200));
  fsmap.promote(mds_gid_t(200), fscid_b, 0);
  fsmap.modify_daemon(mds_gid_t(200), [](auto& info) {
    info.state = MDSMap::STATE_ACTIVE;
    info.mds_features = CEPH_FEATURES_ALL;
  });
  fsmap.drain(fscid, 1);
  set_state(101, MDSMap::STATE_DRAINING);
  fsmap.drain(fscid_b, 0);
  fsmap.modify_daemon(mds_gid_t(200), [](auto& info) {
    info.state = MDSMap::STATE_DRAINING;
  });
  fsmap.sanity();

  health_check_map_t c;
  fsmap.get_health_checks(&c);
  ASSERT_EQ(1u, c.checks.count(CHECK));
  const auto& check = c.checks.at(CHECK);
  // MDSMonitor gives %num% the number of detail lines
  EXPECT_EQ(2, check.count);
  EXPECT_EQ(2u, check.detail.size());
  std::set<std::string> d(check.detail.begin(), check.detail.end());
  EXPECT_EQ((std::set<std::string>{
               "fs a rank 1 is draining",
               "fs b rank 0 is draining"}),
            d);
}

TEST_F(MDSDrainHealthTest, RankZeroInUpDraining)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.sanity();
  EXPECT_EQ(std::vector<std::string>{"fs a rank 0 is draining"}, details());
}

TEST_F(MDSDrainHealthTest, RankZeroDrained)
{
  // rank 0 keeps its daemon in up:draining when it is drained
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));
  fsmap.sanity();
  const std::vector<std::string> expected{
    "fs a rank 0 is drained and its daemon mds.a stays up:draining; run "
    "'ceph mds fail a:0' to replace the daemon, or 'ceph fs clear-drain a "
    "0' to end the drain"};
  auto c = checks();
  ASSERT_EQ(1u, c.checks.count(CHECK));
  EXPECT_EQ(1, c.checks.at(CHECK).count);
  EXPECT_EQ(expected, details());

  // the text does not depend on max_mds or on the joinable flag
  set_max_mds(1);
  set_joinable(false);
  EXPECT_EQ(expected, details());
  set_max_mds(3);
  set_joinable(true);

  // with a drained rank 1 that is held: one line for each rank
  drain_to_end(1, 101);
  fsmap.sanity();
  EXPECT_EQ((std::vector<std::string>{
               expected[0],
               "fs a rank 1 is drained and held; run "
               "'ceph fs clear-drain a 1' to start it again"}),
            details());
}

TEST_F(MDSDrainHealthTest, RankZeroDrainedThenFailover)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));

  // the daemon fails: the rank leaves the drained set
  fsmap.erase(mds_gid_t(100), 0);
  fsmap.sanity();
  EXPECT_EQ(std::vector<std::string>{
              "fs a rank 0 is in the draining set and has no daemon"},
            details());
}

TEST_F(MDSDrainHealthTest, RankZeroDrainedThenClearDrain)
{
  fsmap.drain(fscid, 0);
  set_state(100, MDSMap::STATE_DRAINING);
  fsmap.drained(mds_gid_t(100));
  ASSERT_TRUE(fsmap.clear_drain(fscid, 0));
  fsmap.sanity();
  EXPECT_FALSE(has_health_check(CHECK));
}
