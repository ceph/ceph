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

// Unit tests of the majority lease (tso/lease.h). The tests named after the
// model's buggy variants (B1..B9) fail when the corresponding rule is broken;
// see src/tso/model/README.md, "Majority-lease proposal".

#include "tso/lease.h"

#include <gtest/gtest.h>

using namespace rados::tso::lease;

namespace {

const std::vector<std::string> kMons3 = {"a", "b", "c"};
const std::vector<std::string> kMons5 = {"a", "b", "c", "d", "e"};

DomainView view(uint64_t epoch, const std::string& active, uint64_t inst, uint64_t ttl,
                uint64_t qwait = 0, bool done = false) {
  DomainView v;
  v.present = true;
  v.epoch = epoch;
  v.active_id = active;
  v.active_instance_id = inst;
  v.ttl_ms = ttl;
  v.qwait_ms = qwait;
  v.quarantine_done = done;
  return v;
}

// A daemon "d1" (instance 7) that holds monmap `mm` and is the active of
// epoch `epoch` with the given TTL and qwait.
DaemonLease active_daemon(uint64_t epoch, uint64_t ttl, uint64_t qwait,
                          const std::vector<std::string>& mons = kMons3,
                          uint64_t mm = 1, bool step_down = true) {
  DaemonLease l("d1", 7, step_down);
  l.observe_monmap(mm, mons);
  l.observe_map(view(epoch, "d1", 7, ttl, qwait), 0);
  return l;
}

// The answer of monitor `mon` to a keepalive of `l` sent at `send`, received
// at `recv`, from a monitor whose applied state is `st` / `mm`.
Answer answer(const DaemonLease& l, const std::string& mon, uint64_t send, uint64_t recv,
              const DomainView& st, uint64_t mm, const std::vector<std::string>& members) {
  Answer a;
  a.mon = mon;
  a.send_ms = send;
  a.recv_ms = recv;
  a.req = l.request();
  a.monmap_epoch = mm;
  a.mon_members = members;
  a.st = st;
  a.yes = monitor_says_yes(st, mm, a.req, true);
  return a;
}

Answer yes_answer(const DaemonLease& l, const std::string& mon, uint64_t send, uint64_t recv) {
  Answer a = answer(l, mon, send, recv,
                    view(l.epoch(), l.member_id(), l.instance_id(), l.ttl_ms(), l.qwait_ms()),
                    l.monmap_epoch(), std::vector<std::string>(l.members().begin(), l.members().end()));
  EXPECT_TRUE(a.yes);
  return a;
}

}  // namespace

// ------------------------------------------------------------- R2 monitor

TEST(TsoLeaseMonitor, YesOnlyForExactEpochMemberInstanceMonmap) {
  const DomainView st = view(5, "d1", 7, 2000);
  KeepaliveRequest r{"d1", 7, 5, 3};
  EXPECT_TRUE(monitor_says_yes(st, 3, r, true));
  EXPECT_FALSE(monitor_says_yes(st, 4, r, true)) << "monmap epoch must be equal";
  EXPECT_FALSE(monitor_says_yes(st, 2, r, true)) << "monmap epoch must be equal";
  r.epoch = 4;
  EXPECT_FALSE(monitor_says_yes(st, 3, r, true)) << "older epoch";
  r.epoch = 6;
  EXPECT_FALSE(monitor_says_yes(st, 3, r, true)) << "newer epoch";
  r = {"d2", 7, 5, 3};
  EXPECT_FALSE(monitor_says_yes(st, 3, r, true)) << "other member";
  r = {"d1", 8, 5, 3};
  EXPECT_FALSE(monitor_says_yes(st, 3, r, true)) << "other instance";
}

TEST(TsoLeaseMonitor, EmptyOrAbsentMapSaysNo) {
  DomainView absent;  // store cleared during a sync, or no such domain
  EXPECT_FALSE(monitor_says_yes(absent, 0, {"d1", 7, 0, 0}, true));
  EXPECT_FALSE(monitor_says_yes(absent, 3, {"", 0, 0, 3}, true));
  DomainView zero = view(0, "", 0, 0);
  EXPECT_FALSE(monitor_says_yes(zero, 3, {"", 0, 0, 3}, true));
  DomainView cleared = view(5, "", 0, 2000);  // active cleared, no successor
  EXPECT_FALSE(monitor_says_yes(cleared, 3, {"", 0, 5, 3}, true));
}

// B5: no monmap rule. A monitor that has applied another monmap than the
// daemon holds must not say YES, and the daemon must not count a YES given
// for another monmap epoch.
TEST(TsoLeaseBuggy, B5_MonmapEpochRule) {
  EXPECT_FALSE(monitor_says_yes(view(2, "d1", 7, 2000), 4, {"d1", 7, 2, 3}, true));

  DaemonLease l = active_daemon(2, 2000, 0, kMons3, 3);
  // Answers to keepalives that carried monmap epoch 2 (sent before we
  // adopted 3): forged as YES, they must not count.
  for (const auto& m : {"a", "b", "c"}) {
    Answer a = yes_answer(l, m, 100, 110);
    a.req.monmap_epoch = 2;
    l.on_answer(a);
  }
  EXPECT_EQ(0u, l.yes_count());
  EXPECT_FALSE(l.deadline());
}

// ------------------------------------------------------------ R3 deadline

TEST(TsoLeaseDaemon, NoLeaseWithoutMajority) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 100, 105));
  EXPECT_FALSE(l.lease_valid(110));
  EXPECT_FALSE(l.holds_majority(110));
  l.on_answer(yes_answer(l, "b", 100, 106));
  EXPECT_TRUE(l.lease_valid(110));
  EXPECT_TRUE(l.holds_majority(110));
}

TEST(TsoLeaseDaemon, NoAnswersFromOutsideTheMonmap) {
  DaemonLease l = active_daemon(1, 2000, 0);
  Answer a = yes_answer(l, "a", 100, 105);
  a.mon = "z";  // a removed monitor that keeps running
  l.on_answer(a);
  a.mon = "y";
  l.on_answer(a);
  EXPECT_EQ(0u, l.yes_count());
  EXPECT_FALSE(l.lease_valid(110));
}

// B3: the deadline must come from the m-th most recent YES (m = majority),
// not from the most recent one.
TEST(TsoLeaseBuggy, B3_MthMostRecentYes) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 100, 101));
  l.on_answer(yes_answer(l, "b", 200, 201));
  l.on_answer(yes_answer(l, "c", 900, 901));  // only c keeps answering
  ASSERT_TRUE(l.deadline());
  EXPECT_EQ(200 + safe_ttl_ms(2000), *l.deadline());
  EXPECT_FALSE(l.lease_valid(200 + safe_ttl_ms(2000)));
  EXPECT_TRUE(l.lease_valid(200 + safe_ttl_ms(2000) - 1));
}

// B4: the deadline counts from the SEND time of the keepalive, not from
// the receive time of its answer.
TEST(TsoLeaseBuggy, B4_SendTimeNotReceiveTime) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 100, 1500));  // answers held back for 1.4 s
  l.on_answer(yes_answer(l, "b", 100, 1500));
  ASSERT_TRUE(l.deadline());
  EXPECT_EQ(100 + safe_ttl_ms(2000), *l.deadline());
  EXPECT_FALSE(l.lease_valid(100 + safe_ttl_ms(2000)));
}

TEST(TsoLeaseDaemon, LatestSendTimePerMonitorAndReorderedAnswers) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 500, 510));
  l.on_answer(yes_answer(l, "a", 300, 520));  // an older keepalive answered late
  l.on_answer(yes_answer(l, "b", 400, 530));
  ASSERT_EQ(500u, l.yes_send().at("a"));
  EXPECT_EQ(400 + safe_ttl_ms(2000), *l.deadline());
}

TEST(TsoLeaseDaemon, SafeTtlKeepsTheMargin) {
  EXPECT_EQ(1600u, safe_ttl_ms(2000));
  EXPECT_EQ(2400u, safe_ttl_ms(3000));
  EXPECT_EQ(20000u, safe_ttl_ms(25000));
  EXPECT_EQ(300u, safe_ttl_ms(500));
  for (uint64_t ttl : {500u, 1000u, 2000u, 25000u, 120000u}) {
    EXPECT_LT(safe_ttl_ms(ttl), ttl);
  }
}

TEST(TsoLeaseDaemon, TtlOnlyGrowsWithinTheEpochAndComesFromTheMap) {
  DaemonLease l = active_daemon(1, 2000, 0);
  EXPECT_EQ(2000u, l.ttl_ms());
  l.observe_map(view(1, "d1", 7, 5000), 10);
  EXPECT_EQ(5000u, l.ttl_ms());
  l.observe_map(view(1, "d1", 7, 1000), 20);  // an older applied map
  EXPECT_EQ(5000u, l.ttl_ms());
}

TEST(TsoLeaseDaemon, NoYesCountedForAnotherEpochOrWhenNotActive) {
  DaemonLease s("d2", 9, true);  // a standby
  s.observe_monmap(1, kMons3);
  s.observe_map(view(1, "d1", 7, 2000), 0);
  EXPECT_FALSE(s.active());
  EXPECT_FALSE(s.wants_keepalives());

  DaemonLease l = active_daemon(3, 2000, 0);
  Answer a = yes_answer(l, "a", 100, 101);
  a.req.epoch = 2;  // an answer to a keepalive of our previous epoch
  l.on_answer(a);
  a.mon = "b";
  l.on_answer(a);
  EXPECT_EQ(0u, l.yes_count());
}

// -------------------------------------------------------- R5 quarantine

// B1: the successor must not serve as soon as it has a YES majority.
TEST(TsoLeaseBuggy, B1_WaitQwaitAfterMajority) {
  DaemonLease l = active_daemon(2, 2000, 2000);
  l.on_answer(yes_answer(l, "a", 100, 110));
  auto e = l.on_answer(yes_answer(l, "b", 100, 120));
  EXPECT_TRUE(e.majority_completed);
  EXPECT_TRUE(l.holds_majority(120));
  EXPECT_FALSE(l.lease_valid(120));
  EXPECT_FALSE(l.lease_valid(120 + 2000 - 1));
  // keep the deadline ahead of the quarantine
  l.on_answer(yes_answer(l, "a", 1900, 1910));
  l.on_answer(yes_answer(l, "b", 1900, 1910));
  EXPECT_TRUE(l.lease_valid(120 + 2000));
  ASSERT_TRUE(l.quarantine_end());
  EXPECT_EQ(2120u, *l.quarantine_end());
}

// B2: the quarantine counts from the receive time of the answer that first
// completed a YES majority, not from when the daemon learned of its epoch.
TEST(TsoLeaseBuggy, B2_WaitFromMajorityNotFromLearning) {
  DaemonLease l("d1", 7, true);
  l.observe_monmap(1, kMons3);
  l.observe_map(view(2, "d1", 7, 2000, 2000), /*learned at*/ 0);
  ASSERT_TRUE(l.active());
  // The monitors apply epoch 2 late: the first majority arrives at 1500.
  l.on_answer(yes_answer(l, "a", 1400, 1450));
  l.on_answer(yes_answer(l, "b", 1400, 1500));
  l.on_answer(yes_answer(l, "a", 2000, 2010));
  l.on_answer(yes_answer(l, "b", 2000, 2010));
  EXPECT_FALSE(l.lease_valid(2000)) << "learned + qwait has passed, majority + qwait has not";
  EXPECT_FALSE(l.lease_valid(3499));
  l.on_answer(yes_answer(l, "a", 3000, 3010));
  l.on_answer(yes_answer(l, "b", 3000, 3010));
  EXPECT_TRUE(l.lease_valid(3500));
}

TEST(TsoLeaseDaemon, QuarantineNotRestartedByLaterMajorities) {
  DaemonLease l = active_daemon(2, 2000, 1000);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 120));
  l.on_answer(yes_answer(l, "c", 900, 950));
  l.on_answer(yes_answer(l, "a", 900, 960));
  EXPECT_EQ(1120u, *l.quarantine_end());
  EXPECT_TRUE(l.lease_valid(1120));
}

// ------------------------------------------------------ leader: R5 qwait

TEST(TsoLeaseLeader, FirstEpochHasNoQuarantine) {
  DomainView none;
  EXPECT_EQ(0u, successor_qwait(none));
  EXPECT_EQ(0u, successor_qwait(view(0, "", 0, 25000)));
}

TEST(TsoLeaseLeader, QwaitRule) {
  // not done: every epoch since the last one known dead may still hold a lease
  EXPECT_EQ(3000u, successor_qwait(view(4, "d1", 7, 2000, 3000, false)));
  EXPECT_EQ(5000u, successor_qwait(view(4, "d1", 7, 5000, 3000, false)));
  // done: only the epoch itself
  EXPECT_EQ(2000u, successor_qwait(view(4, "d1", 7, 2000, 3000, true)));
  // a zero qwait of the epoch counts as done
  EXPECT_EQ(2000u, successor_qwait(view(4, "d1", 7, 2000, 0, false)));
}

// B8: `lease_ttl_ms` 10 -> 1 while the old active is cut off; the first
// successor dies inside its quarantine; the next successor must still wait
// the old active's TTL (qwait = max(ttl, qwait), not ttl of the
// predecessor alone).
TEST(TsoLeaseBuggy, B8_QwaitChainsThroughAQuarantine) {
  DomainView e1 = view(1, "d0", 1, /*ttl*/ 10000, 0, false);
  const uint64_t q2 = successor_qwait(e1);
  EXPECT_EQ(10000u, q2);
  DomainView e2 = view(2, "d1", 1, /*ttl, shrunk*/ 1000, q2, /*died inside quarantine*/ false);
  const uint64_t q3 = successor_qwait(e2);
  EXPECT_EQ(10000u, q3) << "the old active of epoch 1 may still hold its lease";
  DomainView e3 = view(3, "d1", 2, 1000, q3, false);
  EXPECT_EQ(10000u, successor_qwait(e3));
  // once an active reports its quarantine over, the chain ends
  e3.quarantine_done = true;
  EXPECT_EQ(1000u, successor_qwait(e3));
}

// ------------------------------------------------------- leader: R6 yield

TEST(TsoLeaseLeader, ReportsOnlyForCurrentEpochAndInstance) {
  const DomainView cur = view(5, "d1", 7, 2000, 2000);
  EXPECT_TRUE(report_is_current(cur, "d1", 7, 5));
  EXPECT_FALSE(report_is_current(cur, "d1", 7, 4));
  EXPECT_FALSE(report_is_current(cur, "d1", 7, 6));
  EXPECT_FALSE(report_is_current(cur, "d1", 8, 5));
  EXPECT_FALSE(report_is_current(cur, "d2", 7, 5));
  EXPECT_FALSE(report_is_current(view(5, "", 0, 2000), "", 0, 5));
  EXPECT_FALSE(report_is_current(view(0, "d1", 7, 2000), "d1", 7, 0));
}

TEST(TsoLeaseLeader, YieldWithDoneSkipsTheQuarantine) {
  EXPECT_EQ(0u, successor_qwait_after_yield(view(5, "d1", 7, 2000, 2000), "d1", 7, 5, true));
  EXPECT_EQ(0u, successor_qwait_after_yield(view(5, "d1", 7, 2000, 0), "d1", 7, 5, false));
}

// B7: a yield sent inside the yielder's own quarantine must not let its
// successor skip the quarantine: an older active may still hold a lease.
TEST(TsoLeaseBuggy, B7_YieldInsideQuarantineDoesNotSkip) {
  EXPECT_EQ(3000u, successor_qwait_after_yield(view(5, "d1", 7, 2000, 3000), "d1", 7, 5, false));
  // and the daemon reports `done` only once its quarantine is over
  DaemonLease l = active_daemon(5, 2000, 3000);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 120));
  EXPECT_FALSE(l.quarantine_done(120));
  EXPECT_FALSE(l.quarantine_done(3119));
  EXPECT_TRUE(l.quarantine_done(3120));
  DaemonLease never = active_daemon(5, 2000, 0);
  EXPECT_FALSE(never.quarantine_done(1000000)) << "no majority yet: no quarantine done";
}

// ------------------------------------------------- leader: liveness (R4)

TEST(TsoLeaseLeader, ActiveDeclaredDeadAfterGraceWithoutValidKeepalive) {
  ActiveLiveness lv;
  EXPECT_FALSE(lv.expired(3, "d1", 7, 2000, 1000)) << "first look counts as heard";
  EXPECT_FALSE(lv.expired(3, "d1", 7, 2000, 2999));
  EXPECT_TRUE(lv.expired(3, "d1", 7, 2000, 3000));
  lv.heard(3, "d1", 7, 2500);
  EXPECT_FALSE(lv.expired(3, "d1", 7, 2000, 4499));
  EXPECT_TRUE(lv.expired(3, "d1", 7, 2000, 4500));
  // a new epoch starts over
  EXPECT_FALSE(lv.expired(4, "d2", 9, 2000, 10000));
  EXPECT_FALSE(lv.expired(4, "d2", 9, 2000, 11999));
  EXPECT_TRUE(lv.expired(4, "d2", 9, 2000, 12000));
  // keepalives of another epoch or instance do not count
  lv.heard(3, "d1", 7, 11000);
  EXPECT_FALSE(lv.expired(4, "d2", 9, 2000, 13000));
  EXPECT_TRUE(lv.expired(4, "d2", 9, 2000, 15000));
}

TEST(TsoLeaseLeader, MonitorStallRestartsTheGrace) {
  ActiveLiveness lv;
  lv.heard(3, "d1", 7, 1000);
  lv.restart_from(9000);
  EXPECT_FALSE(lv.expired(3, "d1", 7, 2000, 10000));
  EXPECT_TRUE(lv.expired(3, "d1", 7, 2000, 11000));
  ASSERT_TRUE(lv.expiry(2000));
  EXPECT_EQ(11000u, *lv.expiry(2000));
}

// ----------------------------------------------- R3 monmap changes (R7)

TEST(TsoLeaseDaemon, NewerMonmapClearsYesKeepsDeadlineFloor) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 110));
  const uint64_t dl = *l.deadline();
  ASSERT_TRUE(l.lease_valid(200));
  // a fourth monitor joins: answers carry monmap 2
  Answer a = answer(l, "a", 300, 310, view(1, "d1", 7, 2000), 2, {"a", "b", "c", "d"});
  EXPECT_FALSE(a.yes);
  auto e = l.on_answer(a);
  EXPECT_TRUE(e.monmap_adopted);
  EXPECT_EQ(2u, l.monmap_epoch());
  EXPECT_EQ(0u, l.yes_count());
  EXPECT_EQ(3u, l.need());
  ASSERT_TRUE(l.deadline());
  EXPECT_EQ(dl, *l.deadline()) << "goal (d): no gap on a monmap change";
  EXPECT_TRUE(l.lease_valid(320));
  // the new majority moves the deadline forward again
  l.on_answer(yes_answer(l, "a", 400, 410));
  l.on_answer(yes_answer(l, "b", 400, 410));
  EXPECT_EQ(dl, *l.deadline()) << "two of four is no majority";
  l.on_answer(yes_answer(l, "d", 400, 410));
  EXPECT_EQ(400 + safe_ttl_ms(2000), *l.deadline());
}

TEST(TsoLeaseDaemon, DeadlineNeverMovesBackWithinAnEpoch) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 1000, 1010));
  l.on_answer(yes_answer(l, "b", 1000, 1010));
  const uint64_t dl = *l.deadline();
  // a new monmap whose first YES majority was sent earlier than the floor's
  l.observe_monmap(2, {"a", "b", "c", "d", "e"});
  l.on_answer(yes_answer(l, "c", 500, 1100));
  l.on_answer(yes_answer(l, "d", 500, 1100));
  l.on_answer(yes_answer(l, "e", 500, 1100));
  EXPECT_EQ(dl, *l.deadline());
}

TEST(TsoLeaseDaemon, OlderMonmapIgnored) {
  DaemonLease l = active_daemon(1, 2000, 0, kMons3, 5);
  auto e = l.observe_monmap(4, {"a", "b"});
  EXPECT_FALSE(e.monmap_adopted);
  EXPECT_EQ(5u, l.monmap_epoch());
  EXPECT_EQ(3u, l.members().size());
}

// B9b: YESes of two monmaps must never count together. 5 monitors; the
// active reaches only a and b (2 of 5, no lease). An answer brings monmap
// {a, b, c} (two removals) together with a newer epoch: counting the old
// YESes of a and b against the new monmap would be a false majority.
TEST(TsoLeaseBuggy, B9b_NoYesAcrossMonmaps) {
  DaemonLease l = active_daemon(1, 2000, 0, kMons5, 1, /*step_down*/ false);
  // a lease at first (a, b, c), then only a and b keep answering
  l.on_answer(yes_answer(l, "a", 50, 60));
  l.on_answer(yes_answer(l, "b", 50, 60));
  l.on_answer(yes_answer(l, "c", 50, 60));
  ASSERT_TRUE(l.lease_valid(100));
  l.on_answer(yes_answer(l, "a", 1700, 1705));
  l.on_answer(yes_answer(l, "b", 1700, 1705));
  ASSERT_FALSE(l.lease_valid(1710)) << "2 of 5 recent YESes: the lease ran out at 1650";
  Answer a = answer(l, "a", 1700, 1710, view(2, "d2", 9, 2000, 2000), 3, kMons3);
  auto e = l.on_answer(a);
  EXPECT_TRUE(e.monmap_adopted);
  EXPECT_FALSE(e.deferred_epoch) << "no lease: the newer epoch must be adopted, not deferred";
  EXPECT_TRUE(e.epoch_adopted);
  EXPECT_TRUE(e.left_active);
  EXPECT_FALSE(l.active());
  EXPECT_FALSE(l.lease_valid(1710));
}

// B6: a monitor's applied TSO map never goes backwards (a restart, or a
// store sync, must not bring back an older version).
TEST(TsoLeaseBuggy, B6_AppliedStateNeverGoesBack) {
  EXPECT_TRUE(applied_version_may_advance(0, 1));
  EXPECT_TRUE(applied_version_may_advance(10, 11));
  EXPECT_TRUE(applied_version_may_advance(10, 15));
  EXPECT_FALSE(applied_version_may_advance(10, 10));
  EXPECT_FALSE(applied_version_may_advance(10, 9));
  EXPECT_FALSE(applied_version_may_advance(10, 0));
}

// One answer carrying a newer monmap and a newer epoch while the lease is
// valid: the monmap is adopted (floor kept), then with step-down the epoch
// is adopted (we stop); without step-down it is deferred to our deadline.
TEST(TsoLeaseDaemon, NewerMonmapAndNewerEpochInOneAnswer) {
  for (bool step_down : {true, false}) {
    DaemonLease l = active_daemon(1, 2000, 0, kMons3, 1, step_down);
    l.on_answer(yes_answer(l, "a", 100, 110));
    l.on_answer(yes_answer(l, "b", 100, 110));
    const uint64_t dl = *l.deadline();
    ASSERT_TRUE(l.lease_valid(200));
    Answer a = answer(l, "c", 200, 210, view(2, "d2", 9, 2000, 2000), 2, {"a", "b", "c", "d"});
    auto e = l.on_answer(a);
    EXPECT_TRUE(e.monmap_adopted);
    EXPECT_EQ(2u, l.monmap_epoch());
    if (step_down) {
      EXPECT_TRUE(e.epoch_adopted);
      EXPECT_TRUE(e.left_active);
      EXPECT_FALSE(l.lease_valid(210));
      EXPECT_FALSE(l.floor_ms()) << "an epoch change clears the floor";
    } else {
      EXPECT_TRUE(e.deferred_epoch);
      EXPECT_FALSE(e.epoch_adopted);
      EXPECT_TRUE(l.lease_valid(210));
      EXPECT_EQ(dl, *l.deadline());
      EXPECT_TRUE(l.tick(dl - 1).epoch_adopted == false);
      auto t = l.tick(dl);
      EXPECT_TRUE(t.epoch_adopted);
      EXPECT_TRUE(t.left_active);
      EXPECT_EQ(2u, l.epoch());
      EXPECT_FALSE(l.active());
    }
  }
}

// B9a: the floor never outlives its epoch.
TEST(TsoLeaseBuggy, B9a_FloorClearedOnEpochChange) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 110));
  l.observe_monmap(2, {"a", "b", "c", "d"});
  ASSERT_TRUE(l.floor_ms());
  // the same daemon becomes the active of a later epoch (after a restart of
  // nothing: cleared and promoted again)
  l.observe_map(view(3, "d1", 7, 2000, 2000), 300);
  EXPECT_TRUE(l.active());
  EXPECT_FALSE(l.floor_ms());
  EXPECT_FALSE(l.deadline());
  EXPECT_FALSE(l.holds_majority(310));
}

// ------------------------------------------------------- step-down / misc

TEST(TsoLeaseDaemon, StepDownStopsAtOnceOnNewerEpoch) {
  DaemonLease l = active_daemon(1, 2000, 0, kMons3, 1, true);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 110));
  ASSERT_TRUE(l.lease_valid(120));
  auto e = l.observe_map(view(2, "d2", 9, 2000, 2000), 130);
  EXPECT_TRUE(e.left_active);
  EXPECT_FALSE(l.lease_valid(130));
}

TEST(TsoLeaseDaemon, WithoutStepDownServesUntilOwnDeadline) {
  DaemonLease l = active_daemon(1, 2000, 0, kMons3, 1, false);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 110));
  const uint64_t dl = *l.deadline();
  auto e = l.observe_map(view(2, "d2", 9, 2000, 2000), 130);
  EXPECT_TRUE(e.deferred_epoch);
  EXPECT_TRUE(l.lease_valid(130));
  // NO answers (the monitors have applied epoch 2) do not extend the lease
  Answer no = answer(l, "c", 500, 510, view(2, "d2", 9, 2000, 2000), 1, kMons3);
  EXPECT_FALSE(no.yes);
  l.on_answer(no);
  EXPECT_EQ(dl, *l.deadline());
  // a newer epoch still: the newest is kept
  l.observe_map(view(3, "d3", 4, 2000, 2000), 600);
  auto t = l.tick(dl);
  EXPECT_TRUE(t.epoch_adopted);
  EXPECT_EQ(3u, l.epoch());
}

TEST(TsoLeaseDaemon, ClearedActiveStepsDown) {
  DaemonLease l = active_daemon(1, 2000, 0, kMons3, 1, true);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 110));
  auto e = l.observe_map(view(1, "", 0, 2000), 120);
  EXPECT_TRUE(e.left_active);
  EXPECT_FALSE(l.lease_valid(130));
  DaemonLease n = active_daemon(1, 2000, 0, kMons3, 1, false);
  n.on_answer(yes_answer(n, "a", 100, 110));
  n.on_answer(yes_answer(n, "b", 100, 110));
  n.observe_map(view(1, "", 0, 2000), 120);
  EXPECT_TRUE(n.lease_valid(130));
}

TEST(TsoLeaseDaemon, DrainAndFence) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 110));
  DomainView d = view(1, "d1", 7, 2000);
  d.draining = true;
  auto e = l.observe_map(d, 120);
  EXPECT_TRUE(e.drain);
  l.fence();
  EXPECT_FALSE(l.lease_valid(130));
  EXPECT_FALSE(l.holds_majority(130));
  EXPECT_FALSE(l.observe_map(d, 140).drain) << "fenced: drain reported once";
  // a fenced daemon counts no more YESes
  l.on_answer(yes_answer(l, "c", 150, 160));
  EXPECT_EQ(2u, l.yes_count());
}

TEST(TsoLeaseDaemon, NewEpochForSameDaemonStartsOver) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 110));
  auto e = l.observe_map(view(2, "d1", 7, 3000, 2000), 150);
  EXPECT_TRUE(e.epoch_adopted);
  EXPECT_TRUE(e.left_active);
  EXPECT_TRUE(e.became_active);
  EXPECT_EQ(0u, l.yes_count());
  EXPECT_EQ(3000u, l.ttl_ms());
  EXPECT_EQ(2000u, l.qwait_ms());
  EXPECT_FALSE(l.lease_valid(160));
}

TEST(TsoLeaseDaemon, BeaconRepliesCarryNoYes) {
  DaemonLease l = active_daemon(1, 2000, 0);
  Answer a = yes_answer(l, "a", 100, 110);
  a.keepalive = false;
  l.on_answer(a);
  a.mon = "b";
  l.on_answer(a);
  EXPECT_EQ(0u, l.yes_count());
}

// ------------------------------------------------- review fixes (F1..F15)

// F1: a yield that does not name the current epoch never shortens the
// quarantine. The instance yielded epoch 5 (done), was made active again in
// epoch 7 with qwait 0, and its old yield is delivered a second time
// (MonClient re-sends a command when it changes monitors): it ends epoch 7
// like a failure, with the full qwait.
TEST(TsoLeaseReview, F1_StaleYieldKeepsTheQuarantine) {
  const DomainView e7 = view(7, "d1", 7, 2000, /*qwait*/ 0);
  EXPECT_EQ(successor_qwait(e7), successor_qwait_after_yield(e7, "d1", 7, 5, true));
  EXPECT_EQ(2000u, successor_qwait_after_yield(e7, "d1", 7, 5, true));
  EXPECT_EQ(2000u, successor_qwait_after_yield(e7, "d1", 7, 5, false));
  EXPECT_EQ(2000u, successor_qwait_after_yield(e7, "d1", 7, 0, false))
      << "a yield of a daemon stopped before it learned its epoch names none";
  // a yield naming the current epoch: skip iff done or qwait == 0
  EXPECT_EQ(0u, successor_qwait_after_yield(e7, "d1", 7, 7, false));
  EXPECT_EQ(0u, successor_qwait_after_yield(view(7, "d1", 7, 2000, 3000), "d1", 7, 7, true));
  EXPECT_EQ(3000u, successor_qwait_after_yield(view(7, "d1", 7, 2000, 3000), "d1", 7, 7, false));
  // another instance or member never skips
  EXPECT_EQ(2000u, successor_qwait_after_yield(e7, "d1", 8, 7, true));
  EXPECT_EQ(2000u, successor_qwait_after_yield(e7, "d2", 7, 7, true));
}

// F3: the quarantine starts at the latest receive time among the YESes that
// formed the first majority, also when the answers are handed to the lease
// out of receive order (two poller threads).
TEST(TsoLeaseReview, F3_QuarantineFromLatestReceiveTime) {
  DaemonLease l = active_daemon(2, 2000, 1000);
  l.on_answer(yes_answer(l, "b", 100, 400));  // received later, handled first
  auto e = l.on_answer(yes_answer(l, "a", 100, 150));
  EXPECT_TRUE(e.majority_completed);
  ASSERT_TRUE(l.quarantine_end());
  EXPECT_EQ(1400u, *l.quarantine_end());
  l.on_answer(yes_answer(l, "a", 1300, 1310));
  l.on_answer(yes_answer(l, "b", 1300, 1310));
  EXPECT_FALSE(l.lease_valid(1399));
  EXPECT_TRUE(l.lease_valid(1400));
  // in order it is the receive time of the completing answer
  DaemonLease m = active_daemon(2, 2000, 1000);
  m.on_answer(yes_answer(m, "a", 100, 150));
  m.on_answer(yes_answer(m, "b", 100, 400));
  EXPECT_EQ(1400u, *m.quarantine_end());
}

// F4: once stopping, no answer may unfence the lease, not even one that
// makes this instance the active of a newer epoch.
TEST(TsoLeaseReview, F4_ShutdownIsTerminal) {
  DaemonLease l = active_daemon(1, 2000, 0);
  l.on_answer(yes_answer(l, "a", 100, 110));
  l.on_answer(yes_answer(l, "b", 100, 110));
  ASSERT_TRUE(l.lease_valid(120));
  l.shutdown();
  EXPECT_FALSE(l.lease_valid(130));
  auto e = l.observe_map(view(2, "d1", 7, 2000, 0), 140);
  EXPECT_TRUE(e.epoch_adopted);
  EXPECT_TRUE(l.active());
  EXPECT_TRUE(l.fenced());
  l.on_answer(yes_answer(l, "a", 150, 160));
  l.on_answer(yes_answer(l, "b", 150, 160));
  EXPECT_FALSE(l.lease_valid(170));
  EXPECT_FALSE(l.holds_majority(170));
}

// F5: a monitor answers NO, saying why, until it has been in a quorum with
// Paxos active since its process started, even if its map names the epoch.
TEST(TsoLeaseReview, F5_NoUntilInQuorum) {
  const DomainView st = view(5, "d1", 7, 2000);
  const KeepaliveRequest r{"d1", 7, 5, 3};
  EXPECT_FALSE(monitor_says_yes(st, 3, r, false));
  ASSERT_NE(nullptr, keepalive_no_reason(st, 3, r, false));
  EXPECT_STREQ("not_in_quorum_yet", keepalive_no_reason(st, 3, r, false));
  EXPECT_TRUE(monitor_says_yes(st, 3, r, true));
  EXPECT_EQ(nullptr, keepalive_no_reason(st, 3, r, true));
  EXPECT_STREQ("monmap_epoch", keepalive_no_reason(st, 4, r, true));
  EXPECT_STREQ("epoch", keepalive_no_reason(view(6, "d1", 7, 2000), 3, r, true));
  EXPECT_STREQ("not_active", keepalive_no_reason(view(5, "d2", 7, 2000), 3, r, true));
  EXPECT_STREQ("no_domain", keepalive_no_reason(DomainView{}, 3, r, true));
}

// F6: a check that runs late (the monitor lock was held for longer than the
// grace) does not count the time it was late by as silence: the keepalives
// queued behind it were sent. A dead active still expires after one grace of
// listened-to silence.
TEST(TsoLeaseReview, F6_LateCheckIsNotSilence) {
  ActiveLiveness lv;
  lv.heard(3, "d1", 7, 1000);
  // the monitor stalls from 1100 to 4100; the check due at 1100 runs at 4100
  lv.not_listening(3000);
  EXPECT_FALSE(lv.expired(3, "d1", 7, 2000, 4100));
  // nothing heard afterwards: dead after 2000 ms of listened-to silence
  EXPECT_FALSE(lv.expired(3, "d1", 7, 2000, 5999));
  EXPECT_TRUE(lv.expired(3, "d1", 7, 2000, 6000));
  // the queued keepalives arrive after the check
  ActiveLiveness lv2;
  lv2.heard(3, "d1", 7, 1000);
  lv2.not_listening(3000);
  lv2.heard(3, "d1", 7, 4101);
  EXPECT_FALSE(lv2.expired(3, "d1", 7, 2000, 6000));
  EXPECT_TRUE(lv2.expired(3, "d1", 7, 2000, 6101));
}

// F7: a monitor that has just become leader waits min(grace, ttl / 2)
// before it declares an active dead, however long its own record says the
// active has been silent.
TEST(TsoLeaseReview, F7_NewLeaderWaits) {
  EXPECT_EQ(1000u, new_leader_wait_ms(2000, 2000));
  EXPECT_EQ(2000u, new_leader_wait_ms(2000, 25000));
  EXPECT_FALSE(leader_declares_dead(/*silence*/ 60000, 2000, 2000, /*leading for*/ 0));
  EXPECT_FALSE(leader_declares_dead(60000, 2000, 2000, 999));
  EXPECT_TRUE(leader_declares_dead(60000, 2000, 2000, 1000));
  EXPECT_FALSE(leader_declares_dead(1999, 2000, 2000, 60000)) << "the grace itself still counts";
  EXPECT_TRUE(leader_declares_dead(2000, 2000, 2000, 60000));
}

// F12: what an answer says about the domain (address, authentication) is
// taken only from the newest map version: a lagging monitor's answer of the
// same epoch must not turn the requirement off again.
TEST(TsoLeaseReview, F12_NewestMapVersionOnly) {
  NewestMap nm;
  EXPECT_TRUE(nm.advance(10));   // auth_required = true at version 10
  EXPECT_FALSE(nm.advance(9));   // lagging monitor, same epoch, auth_required = false
  EXPECT_TRUE(nm.advance(10));   // the same version again
  EXPECT_TRUE(nm.advance(11));
  EXPECT_EQ(11u, nm.newest());
}

// F13: a keepalive answer counts only if it names the monitor asked.
TEST(TsoLeaseReview, F13_AnswerMustNameTheMonitorAsked) {
  EXPECT_TRUE(answer_names_monitor("a", "a"));
  EXPECT_FALSE(answer_names_monitor("a", "b"));
  EXPECT_FALSE(answer_names_monitor("a", "")) << "an answer without mon_name does not count";
}

// F15: per-domain monitor state of removed domains is dropped.
TEST(TsoLeaseReview, F15_PruneRemovedDomains) {
  std::map<std::string, ActiveLiveness> heard;
  heard["x"].heard(1, "d1", 7, 10);
  heard["gone"].heard(1, "d1", 7, 10);
  const std::set<std::string> exists = {"x"};
  prune_absent(heard, [&](const std::string& d) { return exists.count(d) > 0; });
  EXPECT_EQ(1u, heard.size());
  EXPECT_EQ(1u, heard.count("x"));
}
