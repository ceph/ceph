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
