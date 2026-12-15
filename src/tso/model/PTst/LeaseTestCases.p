/*
 * Majority-lease ("tso keepalive" to every monitor) test cases.
 * Fixed protocol scenarios, paired buggy variants B1..B8, positive scenarios.
 */

fun LF(at: int, kind: tFK, arg: int): tFault {
  return (at = at, kind = kind, arg = arg);
}

// Old active partitioned from the monitors (still serving clients), wrong
// promotions, leader loss, a monitor down and far behind, crash, drain, SIGTERM.
fun ScnChaos(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(2, FK_PARTITION, 0));
  f += (sizeof(f), LF(3, FK_PROMOTE, 0));
  f += (sizeof(f), LF(4, FK_MON_ISOLATE, 2));
  f += (sizeof(f), LF(4, FK_SET_TTL, 5));         // grows the current epoch's TTL
  f += (sizeof(f), LF(5, FK_LEADER_LOSS, 0));
  f += (sizeof(f), LF(6, FK_MON_CRASH, 1));
  f += (sizeof(f), LF(8, FK_LEADER_UP, 0));
  f += (sizeof(f), LF(9, FK_PROMOTE, 0));
  f += (sizeof(f), LF(10, FK_HEAL, 0));
  f += (sizeof(f), LF(11, FK_MON_RESTART, 1));
  f += (sizeof(f), LF(11, FK_CRASH, 1));
  f += (sizeof(f), LF(11, FK_SET_TTL, 2));        // shrinks it for later epochs
  f += (sizeof(f), LF(12, FK_DRAIN, 0));
  f += (sizeof(f), LF(12, FK_MON_REJOIN, 2));
  f += (sizeof(f), LF(13, FK_RESTART, 1));
  f += (sizeof(f), LF(14, FK_YIELD, 2));
  f += (sizeof(f), LF(15, FK_PROMOTE, 0));
  return f;
}

// Perfectly healthy active, repeatedly and wrongly replaced (R4).
fun ScnWrongPromote(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(3, FK_PROMOTE, 0));
  f += (sizeof(f), LF(6, FK_PROMOTE, 0));
  f += (sizeof(f), LF(9, FK_PROMOTE, 0));
  f += (sizeof(f), LF(12, FK_PROMOTE, 0));
  return f;
}

// R7: 3 -> 4 -> 5 monitors, then a removal whose victim keeps running, with a
// partitioned old active and a monitor that stays far behind (lazyApply + down).
fun ScnMembership(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(2, FK_MON_ADD, 3));
  f += (sizeof(f), LF(2, FK_PARTITION, 0));
  f += (sizeof(f), LF(3, FK_MON_ADD, 4));
  f += (sizeof(f), LF(4, FK_MON_ISOLATE, 0));
  f += (sizeof(f), LF(4, FK_PROMOTE, 0));
  f += (sizeof(f), LF(5, FK_MON_CRASH, 2));
  f += (sizeof(f), LF(6, FK_MON_REMOVE, 1));
  f += (sizeof(f), LF(7, FK_PROMOTE, 0));
  f += (sizeof(f), LF(9, FK_HEAL, 0));
  f += (sizeof(f), LF(9, FK_MON_REJOIN, 0));
  f += (sizeof(f), LF(10, FK_MON_RESTART, 2));
  f += (sizeof(f), LF(11, FK_MON_REMOVE, 0));
  f += (sizeof(f), LF(12, FK_PROMOTE, 0));
  return f;
}

// R6: SIGTERM yields and the two-phase drain, including a yield during the
// yielder's own quarantine while an older active is still serving.
fun ScnGraceful(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(2, FK_PARTITION, 0));
  f += (sizeof(f), LF(3, FK_PROMOTE, 0));
  f += (sizeof(f), LF(5, FK_YIELD, -1));       // the new active yields inside its quarantine
  f += (sizeof(f), LF(7, FK_RESTART, 1));
  f += (sizeof(f), LF(7, FK_RESTART, 2));
  f += (sizeof(f), LF(12, FK_HEAL, 0));
  f += (sizeof(f), LF(13, FK_PROMOTE, 0));
  f += (sizeof(f), LF(16, FK_DRAIN, 0));
  f += (sizeof(f), LF(20, FK_YIELD, -1));
  return f;
}

// lease_ttl_ms shrinks while an old active with the long TTL is cut off, and the
// first successor dies inside its quarantine.
fun ScnTtlChain(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(1, FK_SET_TTL, 1));
  f += (sizeof(f), LF(3, FK_PARTITION, 0));
  f += (sizeof(f), LF(3, FK_PROMOTE, 0));
  f += (sizeof(f), LF(5, FK_CRASH, 1));
  f += (sizeof(f), LF(5, FK_CRASH, 2));
  f += (sizeof(f), LF(5, FK_RESTART, 1));
  f += (sizeof(f), LF(5, FK_RESTART, 2));
  f += (sizeof(f), LF(7, FK_PROMOTE, 0));
  return f;
}

fun ScnZombiePromote(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(2, FK_PARTITION, 0));
  f += (sizeof(f), LF(3, FK_PROMOTE, 0));
  return f;
}

// 3 -> 4 -> 5 monitors while the old active's monmap subscription is stalled;
// then the two original monitors 0 and 1 are cut off from the leader (after, or
// while, applying the new monmaps) and stop applying.
fun ScnTwoAdds(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(1, FK_MMSUB_FREEZE, 0));
  f += (sizeof(f), LF(1, FK_MON_ADD, 3));
  f += (sizeof(f), LF(2, FK_MON_ADD, 4));
  f += (sizeof(f), LF(4, FK_MON_ISOLATE, 0));
  f += (sizeof(f), LF(4, FK_MON_ISOLATE, 1));
  f += (sizeof(f), LF(5, FK_PROMOTE, 0));
  f += (sizeof(f), LF(13, FK_MON_REJOIN, 0));
  f += (sizeof(f), LF(13, FK_MON_REJOIN, 1));
  f += (sizeof(f), LF(14, FK_MMSUB_THAW, 0));
  f += (sizeof(f), LF(17, FK_PROMOTE, 0));
  return f;
}

// Healthy old active; a minority (monitor 2) cut off from the leader keeps
// answering from its old applied map across a promotion; the quorum monitors
// apply the promotion at their own pace (lazyApply).
fun ScnLagPromote(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(2, FK_MON_ISOLATE, 2));
  f += (sizeof(f), LF(3, FK_PROMOTE, 0));
  f += (sizeof(f), LF(12, FK_MON_REJOIN, 2));
  f += (sizeof(f), LF(15, FK_PROMOTE, 0));
  return f;
}

// The old active cannot reach monitor 2 (the one that will stay current) and is
// cut off from all monitors while the successor takes over; monitors 0 and 1
// then restart (B6: from an older copy of their applied state) and the old
// active reconnects.
fun ScnMonRestart(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(2, FK_CUT_LINK, 2));
  f += (sizeof(f), LF(3, FK_PROMOTE, 0));
  f += (sizeof(f), LF(4, FK_PARTITION, 0));
  f += (sizeof(f), LF(10, FK_MON_CRASH, 0));
  f += (sizeof(f), LF(10, FK_MON_CRASH, 1));
  f += (sizeof(f), LF(11, FK_MON_RESTART, 0));
  f += (sizeof(f), LF(11, FK_MON_RESTART, 1));
  f += (sizeof(f), LF(11, FK_HEAL, 0));
  f += (sizeof(f), LF(17, FK_PROMOTE, 0));
  return f;
}

// 5 -> 4 -> 3 monitors. From tick 2 the old active 0 reaches only monitors 0
// and 1 (a minority of five), and monitor 1 is cut off from the leader and keeps
// answering from its old map. A successor is promoted, then 3 and 4 are
// removed, which needs monitor 0 (applying lazily). Run with lazyMonmap = false:
// a reply carrying both the new monmap and the new epoch is applied monmap
// first, and with stepDown = false the daemon defers the epoch while its lease
// is valid. Counting the old-monmap YESes of 0 and 1 against {0,1,2} (B9b)
// makes that lease valid.
fun ScnShrink(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(2, FK_CUT_LINK, 2));
  f += (sizeof(f), LF(2, FK_CUT_LINK, 3));
  f += (sizeof(f), LF(2, FK_CUT_LINK, 4));
  f += (sizeof(f), LF(2, FK_MON_ISOLATE, 1));
  f += (sizeof(f), LF(3, FK_PROMOTE, 0));
  f += (sizeof(f), LF(4, FK_MON_REMOVE, 3));
  f += (sizeof(f), LF(4, FK_MON_REMOVE, 4));
  f += (sizeof(f), LF(12, FK_MON_REJOIN, 1));
  f += (sizeof(f), LF(12, FK_HEAL_LINK, 2));
  f += (sizeof(f), LF(14, FK_PROMOTE, 0));
  return f;
}

// ---------------- fixed protocol ----------------
machine T_LeaseFixedChaos {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.ticks = 22;
    new LDriver((cfg = c, faults = ScnChaos()));
  } }
}

machine T_LeaseFixedWrongPromote {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    new LDriver((cfg = c, faults = ScnWrongPromote()));
  } }
}

machine T_LeaseFixedMembership {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.numMons = 5;
    c.ticks = 20;
    new LDriver((cfg = c, faults = ScnMembership()));
  } }
}

machine T_LeaseFixedLagPromote {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    new LDriver((cfg = c, faults = ScnLagPromote()));
  } }
}

machine T_LeaseFixedZombiePromote {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    new LDriver((cfg = c, faults = ScnZombiePromote()));
  } }
}

machine T_LeaseFixedTwoAdds {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.numMons = 5;
    new LDriver((cfg = c, faults = ScnTwoAdds()));
  } }
}

machine T_LeaseFixedGraceful {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.ttl = 8;
    c.ticks = 24;
    new LDriver((cfg = c, faults = ScnGraceful()));
  } }
}

machine T_LeaseFixedTtlChain {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.ttl = 10;
    c.jitter = false;
    c.ticks = 20;
    new LDriver((cfg = c, faults = ScnTtlChain()));
  } }
}

machine T_LeaseFixedMonRestart {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    new LDriver((cfg = c, faults = ScnMonRestart()));
  } }
}

// Reduced configuration for exhaustive (PEx) exploration.
machine T_LeaseFixedSmall {
  start state Init { entry {
    var c: tLeaseCfg;
    var f: seq[tFault];
    c = LFixedCfg();
    c.numDaemons = 2;
    c.numClients = 1;
    c.clientOps = 3;
    c.ticks = 6;
    c.ttl = 2;
    c.window = 3;
    c.jitter = false;
    c.lazyMonmap = false;
    f += (sizeof(f), LF(2, FK_PARTITION, 0));
    f += (sizeof(f), LF(2, FK_PROMOTE, 0));
    new LDriver((cfg = c, faults = f));
  } }
}

// Same fixed scenarios with step-down disabled: an old active keeps serving
// its epoch until its own deadline even after it learned of a newer epoch.
machine T_LeaseFixedChaosNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.ticks = 22;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnChaos()));
  } }
}

machine T_LeaseFixedWrongPromoteNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnWrongPromote()));
  } }
}

machine T_LeaseFixedMembershipNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.numMons = 5;
    c.ticks = 20;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnMembership()));
  } }
}

machine T_LeaseFixedLagPromoteNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnLagPromote()));
  } }
}

machine T_LeaseFixedZombiePromoteNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnZombiePromote()));
  } }
}

machine T_LeaseFixedTwoAddsNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.numMons = 5;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnTwoAdds()));
  } }
}

machine T_LeaseFixedGracefulNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.stepDown = false;
    c.ttl = 8;
    c.ticks = 24;
    new LDriver((cfg = c, faults = ScnGraceful()));
  } }
}

machine T_LeaseFixedTtlChainNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.ttl = 10;
    c.jitter = false;
    c.ticks = 20;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnTtlChain()));
  } }
}

machine T_LeaseFixedMonRestartNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnMonRestart()));
  } }
}

machine T_LeaseFixedSmallNSD {
  start state Init { entry {
    var c: tLeaseCfg;
    var f: seq[tFault];
    c = LFixedCfg();
    c.numDaemons = 2;
    c.numClients = 1;
    c.clientOps = 3;
    c.ticks = 6;
    c.ttl = 2;
    c.window = 3;
    c.jitter = false;
    c.lazyMonmap = false;
    f += (sizeof(f), LF(2, FK_PARTITION, 0));
    f += (sizeof(f), LF(2, FK_PROMOTE, 0));
    c.stepDown = false;
    new LDriver((cfg = c, faults = f));
  } }
}

// Tiny configuration for exhaustive PEx DFS: 2 daemons, 3 monitors, 2 clients.
// A promotion, then the old active is cut off from the monitors (but not from
// its client); step-down disabled.
fun LTinyCfg(): tLeaseCfg {
  var c: tLeaseCfg;
  c = LFixedCfg();
  c.numDaemons = 2;
  c.numClients = 2;
  c.clientOps = 3;
  c.ticks = 6;
  c.ttl = 3;
  c.window = 8;
  c.jitter = false;
  c.lazyMonmap = false;
  c.netReorder = false;
  c.stepDown = false;
  return c;
}

fun ScnTiny(): seq[tFault] {
  var f: seq[tFault];
  f += (sizeof(f), LF(2, FK_PROMOTE, 0));
  f += (sizeof(f), LF(3, FK_PARTITION, 0));
  return f;
}

machine T_LeaseTinyFixed {
  start state Init { entry {
    new LDriver((cfg = LTinyCfg(), faults = ScnTiny()));
  } }
}

machine T_LeaseTinyB1 {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LTinyCfg();
    c.quarantineMode = 1;
    new LDriver((cfg = c, faults = ScnTiny()));
  } }
}

// ---------------- buggy variants ----------------
machine T_LeaseB1NoWait {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.quarantineMode = 1;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnLagPromote()));
  } }
}

machine T_LeaseB2WaitFromLearn {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.quarantineMode = 2;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnLagPromote()));
  } }
}

machine T_LeaseB3MostRecentYes {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.countMinority = true;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnLagPromote()));
  } }
}

machine T_LeaseB4RecvTime {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.useRecvTime = true;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnLagPromote()));
  } }
}

machine T_LeaseB5NoMonmapRule {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.noMonmapRule = true;
    c.numMons = 5;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnTwoAdds()));
  } }
}

machine T_LeaseB6LossyMonRestart {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.lossyMonRestart = true;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnMonRestart()));
  } }
}

machine T_LeaseB7SkipAfterQuarantineYield {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.alwaysSkipOnYield = true;
    c.stepDown = false;
    c.ttl = 8;
    c.ticks = 24;
    new LDriver((cfg = c, faults = ScnGraceful()));
  } }
}

machine T_LeaseB8PredTtlOnly {
  start state Init { entry {
    var c: tLeaseCfg;
    c = LFixedCfg();
    c.predTtlOnly = true;
    c.ttl = 10;
    c.jitter = false;
    c.ticks = 20;
    c.stepDown = false;
    new LDriver((cfg = c, faults = ScnTtlChain()));
  } }
}

// ---------------- positive scenarios (bounded delay rounds) ----------------
fun LSyncCfg(): tLeaseCfg {
  var c: tLeaseCfg;
  c = LFixedCfg();
  c.sync = true;
  c.jitter = false;
  c.netReorder = false;
  c.lazyApply = false;
  c.lazyMonmap = false;
  c.ticks = 16;
  c.clientOps = 40;
  return c;
}

machine T_LeasePosLeaderGone {
  start state Init { entry {
    var c: tLeaseCfg;
    var f: seq[tFault];
    c = LSyncCfg();
    c.goal = 1;
    c.window = 60;
    f += (sizeof(f), LF(3, FK_LEADER_LOSS, 0));
    f += (sizeof(f), LF(4, FK_MON_CRASH, 2));
    new LDriver((cfg = c, faults = f));
  } }
}

machine T_LeasePosCrashPromote {
  start state Init { entry {
    var c: tLeaseCfg;
    var f: seq[tFault];
    c = LSyncCfg();
    c.goal = 2;
    f += (sizeof(f), LF(4, FK_CRASH, 0));
    f += (sizeof(f), LF(5, FK_PROMOTE, 0));
    new LDriver((cfg = c, faults = f));
  } }
}

machine T_LeasePosWrongPromote {
  start state Init { entry {
    var c: tLeaseCfg;
    var f: seq[tFault];
    c = LSyncCfg();
    c.goal = 3;
    f += (sizeof(f), LF(4, FK_PROMOTE, 0));
    new LDriver((cfg = c, faults = f));
  } }
}

// Negative controls for the positive goals (must FAIL on the goal assertion):
// only a minority of monitors answers / nobody promotes after the crash.
machine T_LeaseCtlMinorityAnswers {
  start state Init { entry {
    var c: tLeaseCfg;
    var f: seq[tFault];
    c = LSyncCfg();
    c.goal = 1;
    c.window = 60;
    f += (sizeof(f), LF(3, FK_LEADER_LOSS, 0));
    f += (sizeof(f), LF(4, FK_MON_CRASH, 2));
    f += (sizeof(f), LF(4, FK_MON_CRASH, 1));
    new LDriver((cfg = c, faults = f));
  } }
}

machine T_LeaseCtlNoPromote {
  start state Init { entry {
    var c: tLeaseCfg;
    var f: seq[tFault];
    c = LSyncCfg();
    c.goal = 2;
    f += (sizeof(f), LF(4, FK_CRASH, 0));
    new LDriver((cfg = c, faults = f));
  } }
}

// ---------------- deadline floor across monmap changes ----------------
// keepDeadlineFloor: on adopting a newer monmap the daemon clears its YES set
// but keeps the deadline it already had as a floor; a newer TSO epoch clears
// everything. scn: 0 Chaos, 1 Membership, 2 LagPromote, 3 ZombiePromote, 4 TwoAdds,
// 5 Shrink.
fun LFloorRun(scn: int, stepDown: bool, variant: int) {
  var c: tLeaseCfg;
  var f: seq[tFault];
  c = LFixedCfg();
  c.keepDeadlineFloor = true;
  c.stepDown = stepDown;
  if (variant == 1) {
    c.floorAcrossEpoch = true;
  } else if (variant == 2) {
    c.mixMonmapYes = true;
  }
  if (scn == 0) {
    f = ScnChaos();
  } else if (scn == 1) {
    c.numMons = 5;
    c.ticks = 20;
    f = ScnMembership();
  } else if (scn == 2) {
    f = ScnLagPromote();
  } else if (scn == 3) {
    f = ScnZombiePromote();
  } else if (scn == 4) {
    c.numMons = 5;
    f = ScnTwoAdds();
  } else {
    c.numMons = 5;
    c.numInitMembers = 5;
    c.lazyMonmap = false;
    f = ScnShrink();
  }
  new LDriver((cfg = c, faults = f));
}

machine T_LeaseFloorChaos { start state Init { entry { LFloorRun(0, true, 0); } } }
machine T_LeaseFloorMembership { start state Init { entry { LFloorRun(1, true, 0); } } }
machine T_LeaseFloorLagPromote { start state Init { entry { LFloorRun(2, true, 0); } } }
machine T_LeaseFloorZombiePromote { start state Init { entry { LFloorRun(3, true, 0); } } }
machine T_LeaseFloorTwoAdds { start state Init { entry { LFloorRun(4, true, 0); } } }
machine T_LeaseFloorChaosNSD { start state Init { entry { LFloorRun(0, false, 0); } } }
machine T_LeaseFloorMembershipNSD { start state Init { entry { LFloorRun(1, false, 0); } } }
machine T_LeaseFloorLagPromoteNSD { start state Init { entry { LFloorRun(2, false, 0); } } }
machine T_LeaseFloorZombiePromoteNSD { start state Init { entry { LFloorRun(3, false, 0); } } }
machine T_LeaseFloorTwoAddsNSD { start state Init { entry { LFloorRun(4, false, 0); } } }
// B9a: floor also kept across a TSO epoch change. B9b: YES set not cleared on a
// monmap change (YESes of two monmap epochs counted together).
machine T_LeaseFloorShrink { start state Init { entry { LFloorRun(5, true, 0); } } }
machine T_LeaseFloorShrinkNSD { start state Init { entry { LFloorRun(5, false, 0); } } }
machine T_LeaseB9bMixMonmapYesShrink { start state Init { entry { LFloorRun(5, false, 2); } } }
machine T_LeaseB9aFloorAcrossEpochMembership { start state Init { entry { LFloorRun(1, false, 1); } } }
machine T_LeaseB9aFloorAcrossEpochChaos { start state Init { entry { LFloorRun(0, false, 1); } } }
machine T_LeaseB9bMixMonmapYesTwoAdds { start state Init { entry { LFloorRun(4, false, 2); } } }
machine T_LeaseB9bMixMonmapYesMembership { start state Init { entry { LFloorRun(1, false, 2); } } }

// goal (d): active 0 holds a valid lease at every tick through a single-member
// monmap change (3 -> 4 monitors at tick 4). The control (old behaviour,
// keepDeadlineFloor = false) must FAIL on the goal assertion.
fun LNoGapRun(floor: bool) {
  var c: tLeaseCfg;
  var f: seq[tFault];
  c = LSyncCfg();
  c.goal = 4;
  c.window = 60;
  c.numMons = 4;
  c.keepDeadlineFloor = floor;
  f += (sizeof(f), LF(4, FK_MON_ADD, 3));
  new LDriver((cfg = c, faults = f));
}
machine T_LeasePosNoGapMonAdd { start state Init { entry { LNoGapRun(true); } } }
machine T_LeaseCtlGapMonAdd { start state Init { entry { LNoGapRun(false); } } }

module LeaseSystem = { LLog, LMon, LHost, LClient, LTicker, LDriver };

test tcLeaseFixedChaos [main=T_LeaseFixedChaos]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedChaos });
test tcLeaseFixedWrongPromote [main=T_LeaseFixedWrongPromote]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedWrongPromote });
test tcLeaseFixedMembership [main=T_LeaseFixedMembership]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedMembership });
test tcLeaseFixedLagPromote [main=T_LeaseFixedLagPromote]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedLagPromote });
test tcLeaseFixedZombiePromote [main=T_LeaseFixedZombiePromote]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedZombiePromote });
test tcLeaseFixedTwoAdds [main=T_LeaseFixedTwoAdds]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedTwoAdds });
test tcLeaseFixedGraceful [main=T_LeaseFixedGraceful]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedGraceful });
test tcLeaseFixedTtlChain [main=T_LeaseFixedTtlChain]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedTtlChain });
test tcLeaseFixedMonRestart [main=T_LeaseFixedMonRestart]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedMonRestart });
test tcLeaseFixedSmall [main=T_LeaseFixedSmall]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedSmall });

test tcLeaseBuggyB1NoWait [main=T_LeaseB1NoWait]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB1NoWait });
test tcLeaseBuggyB2WaitFromLearn [main=T_LeaseB2WaitFromLearn]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB2WaitFromLearn });
test tcLeaseBuggyB3MostRecentYes [main=T_LeaseB3MostRecentYes]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB3MostRecentYes });
test tcLeaseBuggyB4RecvTime [main=T_LeaseB4RecvTime]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB4RecvTime });
test tcLeaseBuggyB5NoMonmapRule [main=T_LeaseB5NoMonmapRule]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB5NoMonmapRule });
test tcLeaseBuggyB6LossyMonRestart [main=T_LeaseB6LossyMonRestart]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB6LossyMonRestart });
test tcLeaseBuggyB7SkipAfterQuarantineYield [main=T_LeaseB7SkipAfterQuarantineYield]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB7SkipAfterQuarantineYield });
test tcLeaseBuggyB8PredTtlOnly [main=T_LeaseB8PredTtlOnly]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB8PredTtlOnly });

// Same buggy variants checked against the four original specs only, to show
// that ExternalConsistencySpec (client-visible) catches them too.
test tcLeaseECBuggyB1NoWait [main=T_LeaseB1NoWait]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union LeaseSystem, { T_LeaseB1NoWait });
test tcLeaseECBuggyB2WaitFromLearn [main=T_LeaseB2WaitFromLearn]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union LeaseSystem, { T_LeaseB2WaitFromLearn });
test tcLeaseECBuggyB3MostRecentYes [main=T_LeaseB3MostRecentYes]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union LeaseSystem, { T_LeaseB3MostRecentYes });
test tcLeaseECBuggyB4RecvTime [main=T_LeaseB4RecvTime]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union LeaseSystem, { T_LeaseB4RecvTime });
test tcLeaseECBuggyB5NoMonmapRule [main=T_LeaseB5NoMonmapRule]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union LeaseSystem, { T_LeaseB5NoMonmapRule });
test tcLeaseECBuggyB6LossyMonRestart [main=T_LeaseB6LossyMonRestart]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union LeaseSystem, { T_LeaseB6LossyMonRestart });
test tcLeaseECBuggyB7SkipAfterQuarantineYield [main=T_LeaseB7SkipAfterQuarantineYield]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union LeaseSystem, { T_LeaseB7SkipAfterQuarantineYield });
test tcLeaseECBuggyB8PredTtlOnly [main=T_LeaseB8PredTtlOnly]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union LeaseSystem, { T_LeaseB8PredTtlOnly });

test tcLeasePosLeaderGone [main=T_LeasePosLeaderGone]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeasePosLeaderGone });
test tcLeasePosCrashPromote [main=T_LeasePosCrashPromote]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeasePosCrashPromote });
test tcLeasePosWrongPromote [main=T_LeasePosWrongPromote]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeasePosWrongPromote });
test tcLeaseCtlMinorityAnswers [main=T_LeaseCtlMinorityAnswers]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseCtlMinorityAnswers });
test tcLeaseCtlNoPromote [main=T_LeaseCtlNoPromote]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseCtlNoPromote });

test tcLeaseNSDChaos [main=T_LeaseFixedChaosNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedChaosNSD });
test tcLeaseNSDWrongPromote [main=T_LeaseFixedWrongPromoteNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedWrongPromoteNSD });
test tcLeaseNSDMembership [main=T_LeaseFixedMembershipNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedMembershipNSD });
test tcLeaseNSDLagPromote [main=T_LeaseFixedLagPromoteNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedLagPromoteNSD });
test tcLeaseNSDZombiePromote [main=T_LeaseFixedZombiePromoteNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedZombiePromoteNSD });
test tcLeaseNSDTwoAdds [main=T_LeaseFixedTwoAddsNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedTwoAddsNSD });
test tcLeaseNSDGraceful [main=T_LeaseFixedGracefulNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedGracefulNSD });
test tcLeaseNSDTtlChain [main=T_LeaseFixedTtlChainNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedTtlChainNSD });
test tcLeaseNSDMonRestart [main=T_LeaseFixedMonRestartNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedMonRestartNSD });
test tcLeaseNSDSmall [main=T_LeaseFixedSmallNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFixedSmallNSD });

test tcLeaseTinyFixed [main=T_LeaseTinyFixed]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseTinyFixed });
test tcLeaseTinyBuggyB1 [main=T_LeaseTinyB1]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseTinyB1 });

test tcLeaseFloorChaos [main=T_LeaseFloorChaos]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorChaos });
test tcLeaseFloorMembership [main=T_LeaseFloorMembership]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorMembership });
test tcLeaseFloorLagPromote [main=T_LeaseFloorLagPromote]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorLagPromote });
test tcLeaseFloorZombiePromote [main=T_LeaseFloorZombiePromote]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorZombiePromote });
test tcLeaseFloorTwoAdds [main=T_LeaseFloorTwoAdds]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorTwoAdds });
test tcLeaseFloorNSDChaos [main=T_LeaseFloorChaosNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorChaosNSD });
test tcLeaseFloorNSDMembership [main=T_LeaseFloorMembershipNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorMembershipNSD });
test tcLeaseFloorNSDLagPromote [main=T_LeaseFloorLagPromoteNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorLagPromoteNSD });
test tcLeaseFloorNSDZombiePromote [main=T_LeaseFloorZombiePromoteNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorZombiePromoteNSD });
test tcLeaseFloorNSDTwoAdds [main=T_LeaseFloorTwoAddsNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorTwoAddsNSD });
test tcLeaseBuggyB9aFloorAcrossEpochMembership [main=T_LeaseB9aFloorAcrossEpochMembership]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB9aFloorAcrossEpochMembership });
test tcLeaseBuggyB9aFloorAcrossEpochChaos [main=T_LeaseB9aFloorAcrossEpochChaos]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB9aFloorAcrossEpochChaos });
test tcLeaseBuggyB9bMixMonmapYesTwoAdds [main=T_LeaseB9bMixMonmapYesTwoAdds]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB9bMixMonmapYesTwoAdds });
test tcLeaseBuggyB9bMixMonmapYesMembership [main=T_LeaseB9bMixMonmapYesMembership]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB9bMixMonmapYesMembership });
test tcLeasePosNoGapMonAdd [main=T_LeasePosNoGapMonAdd]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeasePosNoGapMonAdd });
test tcLeaseCtlGapMonAdd [main=T_LeaseCtlGapMonAdd]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseCtlGapMonAdd });
test tcLeaseFloorShrink [main=T_LeaseFloorShrink]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorShrink });
test tcLeaseFloorNSDShrink [main=T_LeaseFloorShrinkNSD]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseFloorShrinkNSD });
test tcLeaseBuggyB9bMixMonmapYesShrink [main=T_LeaseB9bMixMonmapYesShrink]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec, EpochServingOrderSpec
  in (union LeaseSystem, { T_LeaseB9bMixMonmapYesShrink });
