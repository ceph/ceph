# Formal P Model of Ceph MON-Coordinated TSO (`TSOMonitor` / `librados-tso`)

This directory contains the formal [P](https://p-org.github.io/P/) specification
and PChecker model-checking suite verifying the safety and strict real-time
linearizability of Ceph's MON-dictated Timestamp Oracle (`TSOMonitor` /
`PAXOS_TSO`, `rados::tso::Server`, and `rados::tso::Client`).

## Safety Specifications (`PSpec/SafetySpecs.p`)

1. **`UniqueTimestampsSpec`**: No timestamp `ts` is ever issued twice across any
   combination of servers, epochs, zombie stalls, rapid same-ID restarts,
   live same-ID duplicate daemons, standby TTL shrink attempts, graceful
   `SIGTERM` yields, or administrative failovers.
2. **`DisjointWindowsSpec`**: Every new MON epoch `e' > e` grants a strictly
   disjoint window `[base_ts, upper_ts)` with `base_ts >= max_prior_upper_ts`,
   and same-epoch window extensions belong exclusively to the active leader of
   that epoch.
3. **`PerClientMonotonicSpec`**: Every individual client observes strictly
   increasing timestamps (for both `alloc_ts` and `alloc_read_ts`) and
   non-decreasing leader epochs, rejecting stale zombie replies.
4. **`ExternalConsistencySpec`**: Cross-client real-time linearizability
   (Herlihy & Wing external consistency) — if *any* client `A` completes
   `alloc_ts() -> t_A` (or `alloc_read_ts()`) strictly before client `B` invokes
   `alloc_ts() -> t_B` (or `alloc_read_ts()`), then `t_B > t_A` must hold
   unconditionally.

## Paired Fault-Injection & Verification Suite (`PTst/TestCases.p`)

| Test Case | Protocol Variant | Expected Result |
|---|---|---|
| `tcBuggyUnboundedZombie` | Omits hard RAM `next_ts < upper_ts` fence | **Caught** (`UniqueTimestampsSpec` / duplicate ts) |
| `tcBuggySameIdRestart` | Omits `instance_id` fencing on same-ID restart | **Caught** (`UniqueTimestampsSpec` / window reuse) |
| `tcBuggyStaleExtend` | Omits `req_epoch == epoch` check on `extend` | **Caught** (`DisjointWindowsSpec` / window overlap) |
| `tcBuggyAdminFailOverlap` | Promotes standby immediately on `tso fail` without two-phase drain | **Caught** (`ExternalConsistencySpec` / cross-client stale ts) |
| `tcBuggyUnfencedZombieLease` | Omits local monotonic `safe_ttl < lease_ttl_ms` expiry fence | **Caught** (`ExternalConsistencySpec` / cross-client stale ts) |
| `tcBuggyStandbyShrinkTtl` | Allows standby beacon to shrink `lease_ttl_ms` mid-epoch | **Caught** (`ExternalConsistencySpec` / premature eviction) |
| `tcBuggySameIdLiveTakeover` | Promotes live duplicate `instance_id` sharing `member_id` without waiting for lease | **Caught** (`ExternalConsistencySpec` / live dual-leader overlap) |
| `tcBuggyReadTsEquality` | Client accepts `read_ts >= call_floor` instead of strict `>` | **Caught** (`PerClientMonotonicSpec` / `ExternalConsistencySpec`) |
| `tcFixedCrashZombieRestart` | Production protocol under zombie + crash-restart + live duplicate + TTL shrink + read-ts | **PASS** (0 bugs across 5,000 PCT-3 schedules, all 4 specs) |
| `tcFixedFullFaultMatrix` | Production protocol under all fault classes + two-phase drain + read-ts | **PASS** (0 bugs across 5,000 PCT-3 schedules, all 4 specs) |

## Running PChecker

```bash
cd src/tso/model
p compile
for tc in tcBuggyUnboundedZombie tcBuggySameIdRestart tcBuggyStaleExtend \
          tcBuggyAdminFailOverlap tcBuggyUnfencedZombieLease \
          tcBuggyStandbyShrinkTtl tcBuggySameIdLiveTakeover tcBuggyReadTsEquality; do
  p check -tc "$tc" -i 300 --sch-pct 3
done
p check -tc tcFixedCrashZombieRestart -i 5000 --sch-pct 3
p check -tc tcFixedFullFaultMatrix -i 5000 --sch-pct 3
```

The legacy tests above model today's leader-held lease (no clock; lease expiry
is a causally ordered event). They are unchanged and still pass/fail as listed.
`tcBuggyUnfencedZombieLease` is marginal at `-i 300`: with four PCT-3 seeds it
was caught at schedules 34, 111 and 146 and missed once, so use `-i 1000`.

# Majority-lease proposal ("tso keepalive" to every monitor)

`PSrc/Lease*.p` and `PTst/LeaseTestCases.p` model a proposed replacement for
the leader-held lease, so that a dead active can be replaced without waiting
out a monitor election. The legacy model cannot express it: it has no notion
of time, so it cannot distinguish a keepalive's send time from the receive
time of its answer, or express message delay against a TTL.

## Model structure

| Machine | Represents |
|---|---|
| `LLog` | The committed Paxos log plus the (abstract) leader. Commits version v+1 only while there is a leader and a majority of the monmap in force at v has applied v. Promotes a nondeterministically chosen daemon at any time (R4), and handles yields, drains, extensions, `lease_ttl_ms` changes and one-at-a-time monmap changes. |
| `LMon` x N | One monitor replica: applies committed versions in order, durably, at its own pace (`lazyApply`), and answers keepalives and status requests from its applied state whether or not there is a leader. Faults: crash/restart, cut off from the leader (`FK_MON_ISOLATE`: keeps answering, stops applying), removal from the monmap while it keeps running. |
| `LHost` | All `ceph-tso` daemons **and the global discrete clock `now`**. Keeping them in one machine makes "check `now < deadline`, then issue a timestamp" atomic, which is the assumption "the active never serves after its own deadline". Daemons only compare instants of this one clock (drift-free duration measurement). Answers can be held back and delivered later in any order (`netReorder`), so receive time is unrelated to send time. Faults: crash, restart with a new instance id, SIGTERM, full partition from the monitors (still reachable by clients), single daemon-to-monitor link cuts, stalled monmap subscription. |
| `LClient` x 3 | `rados::tso::Client`: at most one request per tick, follows redirects, otherwise asks a random (possibly stale or down) monitor for the active; rejects older-epoch or non-increasing replies. |
| `LTicker` | Advances the clock and fires the scenario's faults (with `jitter`, anywhere in `[at, at+3)`). The next tick is sent only after the host consumed the previous one, then the clock idles for 0-4 scheduling steps. With `sync` it runs bounded-delay rounds (every message of a round is delivered before the next tick); only the positive scenarios use that. |

`stepDown` switches the existing daemon behaviour "an active that learns of a
newer epoch stops at once". The lease argument does not rely on it, so every
fixed scenario is checked both with it (`tcLeaseFixed*`) and without it
(`tcLeaseNSD*`, where an old active keeps serving its epoch until its own
deadline). The buggy variants run without it; with it, most lease bugs are
masked whenever the old active can still hear any up-to-date monitor.

## Protocol as modelled (fixed variant)

* **R1** Every tick each live daemon that is not partitioned sends `keepalive(epoch, instance, monmap epoch, send time)` to every monitor of the monmap it holds.
* **R2** A monitor answers YES iff its *applied* map has `epoch > 0`, that epoch and instance as the active, and its applied monmap epoch equals the request's. Every answer carries the applied map and monmap.
* **R3** Per monitor, the daemon keeps the latest **send** time of a keepalive answered YES for exactly its current (epoch, instance, monmap epoch). Adopting a newer monmap clears that set. Deadline = (m-th most recent of those send times, members of its monmap only, m = majority of that monmap) + the epoch's TTL. The TTL only grows within an epoch, and the daemon uses the largest value it has seen for its epoch.
* **R4** The leader commits epoch E+1 for any registered daemon, at any time.
* **R5 (changed)** The active of E+1 may serve from (receive time of the answer that first completed a YES majority) + `qwait(E+1)`. `qwait` is committed by the leader with the epoch: `qwait(E+1) = max(ttl(E), qwait(E))`, or `ttl(E)` alone once the active of E has reported (in an extension request) that it completed its quarantine. It is 0 after a graceful hand-over (R6) and for the first epoch.
* **R6 (made precise)** SIGTERM and drain: the active fences itself, then sends `yield(epoch, instance, done)`, where `done` means its own quarantine was complete. The leader lets the successor skip the quarantine (`qwait = 0`) iff `done` or `qwait(E) == 0`. A yield for a non-current epoch or instance is ignored.
* **R7** The monmap changes one member at a time through the same log. A removed monitor keeps running and answering from whatever it last applied.
* Unchanged: disjoint windows per epoch, extension by a leader commit (current epoch and instance only), the hard `next_ts < upper_ts` fence, instance-id fencing, clients.

## Specifications

The four specs above, plus:

5. **`EpochServingOrderSpec`**: once any timestamp of epoch e' has been issued, no timestamp of an epoch e < e' is issued afterwards. This is the lease's goal stated directly. `ExternalConsistencySpec` only notices an overlap when a client completes on the new epoch and another then invokes and lands on the old active.

## Test cases (`PTst/LeaseTestCases.p`)

Scenarios (fault timelines): **Chaos** (old active partitioned, wrong promotions, leader loss, a monitor down and another cut off from the leader, TTL grown then shrunk, crash, restart, drain, SIGTERM); **WrongPromote** (healthy active replaced four times); **Membership** (3 -> 4 -> 5 monitors, two removals whose victims keep running, monitor crash, a monitor cut off from the leader, partitioned old active); **LagPromote** (one monitor cut off from the leader keeps saying YES to the old epoch across a promotion); **ZombiePromote**; **TwoAdds** (3 -> 4 -> 5 with the old active's monmap subscription stalled and the two original monitors cut off from the leader); **Graceful** (the new active SIGTERMed inside its own quarantine while an older active is partitioned, then drain, then SIGTERM); **TtlChain** (`lease_ttl_ms` 10 -> 1 while the old active is partitioned, and the first successor dies inside its quarantine); **MonRestart** (old active cut off from the current monitor, monitors restart, old active reconnects); **Small**/**Tiny** (reduced configurations).

| Test case | Variant | Expected result |
|---|---|---|
| `tcLeaseFixed{Chaos,WrongPromote,Membership,LagPromote,ZombiePromote,TwoAdds,Graceful,TtlChain,MonRestart,Small}` | Fixed protocol, step-down on | **PASS**, all 5 specs |
| `tcLeaseNSD{same ten}` | Fixed protocol, step-down off | **PASS**, all 5 specs |
| `tcLeaseTinyFixed` | Fixed, 2 daemons / 3 monitors / 2 clients / 6 ticks (PEx target) | **PASS** |
| `tcLeaseBuggyB1NoWait` (LagPromote) | B1: successor serves as soon as it has a YES majority | **Caught** (`EpochServingOrderSpec`) |
| `tcLeaseBuggyB2WaitFromLearn` (LagPromote) | B2: successor waits TTL from when it learned of its promotion | **Caught** (`EpochServingOrderSpec`) |
| `tcLeaseBuggyB3MostRecentYes` (LagPromote) | B3: deadline from the most recent YES instead of the m-th most recent | **Caught** (`EpochServingOrderSpec`) |
| `tcLeaseBuggyB4RecvTime` (LagPromote) | B4: deadline from answer receive time instead of keepalive send time | **Caught** (`EpochServingOrderSpec`) |
| `tcLeaseBuggyB5NoMonmapRule` (TwoAdds) | B5: no monmap-epoch rule; the daemon counts against its own (subscription) monmap | **Caught** (`EpochServingOrderSpec`; use PCT) |
| `tcLeaseBuggyB6LossyMonRestart` (MonRestart) | B6: a restarted monitor comes back with an older applied state | **Caught** (`EpochServingOrderSpec`) |
| `tcLeaseBuggyB7SkipAfterQuarantineYield` (Graceful) | B7: any yield lets the successor skip the quarantine | **Caught** (`EpochServingOrderSpec`) |
| `tcLeaseBuggyB8PredTtlOnly` (TtlChain) | B8: R5 literally, `qwait(E+1) = ttl(E)` | **Caught** (`EpochServingOrderSpec`; use PCT) |
| `tcLeaseECBuggyB1..B8` | Same eight variants, checked against the original four specs only | **Caught** (`ExternalConsistencySpec`) |
| `tcLeaseTinyBuggyB1` | B1 in the tiny configuration | **Caught** (C# random, PEx random) |
| `tcLeasePosLeaderGone` | (a) leader lost, no commit, one monitor down: the active keeps its lease and keeps serving | **PASS** (goal asserted at the end) |
| `tcLeasePosCrashPromote` | (b) active crashes, leader promotes: a successor serves | **PASS** (goal asserted) |
| `tcLeasePosWrongPromote` | (c) healthy active wrongly replaced: no overlap, and the successor serves | **PASS** (goal asserted) |
| `tcLeaseCtlMinorityAnswers` | Control for (a): two of three monitors down | **Caught** (goal (a) assertion) |
| `tcLeaseCtlNoPromote` | Control for (b): nobody promotes | **Caught** (goal (b) assertion) |

`-tc` matches by prefix, which is why the EC-only twins are called `tcLeaseECBuggy*` rather than `tcLeaseBuggy*_EC`.

## Results

Schedules to the first counterexample (single runs, so treat these as orders
of magnitude; `5spec` = all five specs, `EC` = the original four only):

| Variant | Scenario | 5spec, random | EC-only | Spec that fires |
|---|---|---|---|---|
| B1 no wait | LagPromote | 51 | 454 | `EpochServingOrderSpec` / `ExternalConsistencySpec` |
| B2 wait from learn time | LagPromote | 298 | 94 | same |
| B3 most recent YES | LagPromote | 3 | 25 | same |
| B4 receive time | LagPromote | 13 | 197 | same |
| B5 no monmap rule | TwoAdds | 3,113 (PCT-3: 235) | 1,632 | same |
| B6 monitor loses applied state | MonRestart | 1-2 | 21 | same |
| B7 skip after a yield inside quarantine | Graceful | 534 | 362 | same |
| B8 `qwait = ttl(predecessor)` | TtlChain | 1,253 (PCT-3: 2,515) | 5,083 (PCT-3: 369) | same |

B8 counterexample (TTL in ticks; `lease_ttl_ms` 10 -> 1):
t1 commit TTL=1 for future epochs; t3 old active 0 (epoch 1, TTL 10) is cut
off from the monitors but keeps serving its client; leader promotes daemon 1
(epoch 2, TTL 1, qwait 10); t5 daemon 1 crashes inside its quarantine and
restarts as a new instance; t7 leader promotes it again (epoch 3) with
qwait = ttl(epoch 2) = 1; t11 daemon 1 serves ts 81 and 82 in epoch 3; daemon 0's
last YES majority was sent at about t2, so its lease runs to about t12, and it
then issues ts 6 in epoch 1. With `qwait(E+1) = max(ttl(E), qwait(E))` the
successor would have waited 10 ticks.

Fixed protocol, C# checker, 0 bugs in every run (each run asserts all five specs;
the positive tests also assert their goal at the end):

| Strategy | Schedules |
|---|---|
| `--sch-random` (1,500 per test) | 36,000 |
| `--sch-pct 3` (1,500) | 36,000 |
| `--sch-pct 10` (800) | 19,200 |
| `--sch-fairpct 5` (500) | 12,000 |
| `--sch-pos` (500) | 12,000 |
| `--sch-feedback` (300) | 7,200 |
| **Total** over 24 tests (10 `tcLeaseFixed*`, 10 `tcLeaseNSD*`, `tcLeaseTinyFixed`, 3 positive) | **122,400** |

PEx (`p compile --mode pex`, 30 minutes each, 1 thread):

| Target | Strategy | Result |
|---|---|---|
| `tcLeaseTinyFixed` (2 daemons, 3 monitors, 2 clients, 6 ticks, TTL 3) | DFS | 0 bugs; 25.9 M schedules, 7.27 M distinct states; **not exhaustive** ("partially correct with 207 choices remaining") |
| `tcLeaseFixedSmall` | random | 0 bugs; 21.3 M schedules, 10.4 M distinct states; not exhaustive |
| `tcLeaseTinyBuggyB1` | random | caught after 248 k schedules (25 s); DFS did not reach it in 120 s |

### Deadline floor across a monmap change (`keepDeadlineFloor`)

Optional; the default (`false`) is the old behaviour, so every test above is
unchanged. With the flag set, a daemon that adopts a newer monmap clears its
YES set but first saves its current deadline as a floor:
`deadline = max(floor, deadline from the YES set under the new monmap)`.
Adopting a newer TSO epoch, a crash and a restart clear the floor. The floor
is computed with the old member set, before `members` changes, and YESes of two
monmap epochs are never counted together.

| Test | What | Result |
|---|---|---|
| `tcLeaseFloor{Chaos,Membership,LagPromote,ZombiePromote,TwoAdds,Shrink}` | Fixed protocol + floor, step-down on | 0 bugs, 1,000 random + 1,000 PCT-3 each |
| `tcLeaseFloorNSD{same}` | Same, step-down off | 0 bugs, 1,000 random + 1,000 PCT-3 each |
| `tcLeasePosNoGapMonAdd` | Goal (d), `sync`: 3 -> 4 monitors at tick 4; once active 0 holds a lease it holds one at every later tick | Holds (500 random) |
| `tcLeaseCtlGapMonAdd` | Same without the floor (old behaviour) | **Fails** goal (d) on schedule 1: one tick without a lease |
| `tcLeaseBuggyB9bMixMonmapYesShrink` | B9b: YES set not cleared on a monmap change, so old-monmap YESes count toward the new majority | **Caught** by `EpochServingOrderSpec` (random: schedules 1,633 and 2,334; PCT-3: not in 3,000) |
| `tcLeaseBuggyB9bMixMonmapYes{TwoAdds,Membership}` | B9b on scenarios that only add monitors or remove one | Not caught (5,000 random each) |
| `tcLeaseBuggyB9aFloorAcrossEpoch{Membership,Chaos}` | B9a: floor also kept across an epoch change | Not caught (5,000 random each) |

Total for the floor variant: 24,000 schedules, 0 bugs.

B9b needs a shrinking monmap: the active (`Shrink`, 5 monitors) reaches only
monitors 0 and 1 and so has no lease (2 of 5). Monitor 1 is cut off from the
leader and keeps answering YES from its old map. A successor is promoted and
monitors 3 and 4 are removed. Monitor 0 applies all three versions at once, so
its answer brings the new monmap and the new epoch together. The daemon adopts
the monmap first, counts the old YESes of 0 and 1 as a majority of {0,1,2},
defers the epoch because its lease now looks valid, and issues a timestamp in
epoch 1 after the successor served in epoch 2. Adding monitors cannot cause
this, because an old majority's deadline is a valid bound anyway. That is the
same argument the floor relies on.

B9a is not a real bug in this model. A floor is only set while the daemon is
active, and a promotion never re-elects the current instance. So a daemon that
keeps the floor across an epoch change can only use it again as the active of
a later epoch. By then the floor has passed: that epoch's quarantine waits at
least `max(ttl, qwait)` from a majority received after the floor was computed.
It is still pointless to keep it.

### What this does not cover

* No proof. DFS did not finish even on the tiny configuration, so everything is bounded random/PCT exploration: at most 3 daemons, 5 monitors, 3 clients, 24 ticks, one domain, TTL of 1-10 ticks.
* Clocks are perfect: no rate drift, no suspended clock. Every daemon reads the same global clock.
* The leader is abstract. Commit needs a leader and a majority of the current monmap that has acknowledged applying the previous version, which over-approximates Ceph (any majority, not the elected quorum). Elections, proposal numbers and uncommitted-value recovery are not modelled.
* A monitor's queue is FIFO, so keepalives and commits reach a monitor in send order. Apply lag comes from `lazyApply` and isolation, not from reordering. Answers to daemons can be held back and reordered. Messages are lost only through partitions and link cuts.
* Live duplicate daemons with the same id, `alloc_read_ts`, and mixed old/new daemon versions are not in the lease model (the legacy model covers the first two).
* The goal assertions of the positive scenarios run under bounded-delay rounds (`sync`). Liveness under arbitrary delay is not claimed.


## Running

```bash
cd src/tso/model
p compile
# buggy variants (each stops at its first counterexample)
for b in B1NoWait B2WaitFromLearn B3MostRecentYes B4RecvTime B5NoMonmapRule \
         B6LossyMonRestart B7SkipAfterQuarantineYield B8PredTtlOnly; do
  p check -tc tcLeaseBuggy$b -i 10000 --sch-pct 3
  p check -tc tcLeaseECBuggy$b -i 10000 --sch-pct 3
done
# fixed protocol, positive scenarios and controls
for t in Chaos WrongPromote Membership LagPromote ZombiePromote TwoAdds Graceful \
         TtlChain MonRestart Small; do
  p check -tc tcLeaseFixed$t -i 1500 --sch-pct 3
  p check -tc tcLeaseNSD$t -i 1500 --sch-pct 3
done
for t in tcLeasePosLeaderGone tcLeasePosCrashPromote tcLeasePosWrongPromote \
         tcLeaseCtlMinorityAnswers tcLeaseCtlNoPromote; do
  p check -tc $t -i 500 --sch-random
done
# deadline floor across monmap changes
for t in Chaos Membership LagPromote ZombiePromote TwoAdds Shrink; do
  p check -tc tcLeaseFloor$t -i 1000 --sch-pct 3
  p check -tc tcLeaseFloorNSD$t -i 1000 --sch-random
done
p check -tc tcLeasePosNoGapMonAdd -i 500 --sch-random
p check -tc tcLeaseCtlGapMonAdd -i 500 --sch-random          # must fail
p check -tc tcLeaseBuggyB9bMixMonmapYesShrink -i 10000 --sch-random
# PEx (needs Maven on PATH; it downloads io.github.p-org:pex)
p compile --mode pex
java -jar PGenerated/PEx/target/RadosTso-jar-with-dependencies.jar \
  -tc tcLeaseTinyFixed -st dfs -t 1800 -s 1000000000
```
