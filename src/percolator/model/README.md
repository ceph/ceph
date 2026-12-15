# Formal P Specification for Ceph Multi-RADOS Percolator (`cls_percolator` + `librados-percolator`)

This directory contains an executable [P language](https://p-org.github.io/P/) formal
specification and PChecker verification suite for Ceph's Multi-RADOS Percolator
transaction protocol (`cls_percolator` + `librados-percolator` + `librados-tso`).

## Architecture Modeled
- `PSrc/TsoOracle.p`: Linearizable `librados-tso` service supporting `alloc_ts()`,
  `alloc_ts_batch(K)` (for bounded `max_commit_ts`), and `alloc_read_ts()`.
- `PSrc/OsdShard.p`: `cls_percolator` OSD object shards with lock records, MVCC write
  logs (`PUT`, `ROLLBACK`, `overlapped_rollback`), peering-interval-tagged Concurrency
  Manager `(pgInterval, syncedInterval, maxTs)`, and `-ENOENT` fresh-object semantics.
- `PSrc/Coordinator.p`: Concurrent multi-shard bank writers (2PC, TiKV Async Commit, 1PC,
  mid-commit crashes, overlapped rollbacks, delayed prewrites) and Snapshot Isolation
  readers (forward and reverse shard read order) running full lock recovery.
- `PSpec/SafetySpecs.p`: Three global safety invariants:
  1. `ConservationAndAtomicitySpec` — Every Snapshot Isolation read observes
     `val0 + val1 == 200` (proving Atomicity, Snapshot Isolation, Overlapped Rollback
     preservation, and peering-interval `max_ts` safety).
  2. `ExternalConsistencySpec` — Herlihy–Wing real-time linearizability (`read_ts >=
     commit_ts` for every write transaction completed before the read invoked).
  3. `NoSplitBrainDecisionSpec` — No transaction `start_ts` may ever commit on one shard
     and roll back on another.

## Test Matrix (Paired Buggy vs. Production)

| Test Case | Protocol Variant / Fault Injected | Expected |
|---|---|---|
| `tcBuggyNoMaxTsOnRead` | Omits `cm_update_max_ts()` on `get()` | **Caught** (`ConservationAndAtomicitySpec`) |
| `tcBuggyNoIntervalGuard` | Naive `max_ts > 0` check across A→B→A peering interval change | **Caught** (`ConservationAndAtomicitySpec`) |
| `tcBuggyUnboundedAsyncCommit` | Omits `max_commit_ts` TSO bound on Async Commit | **Caught** (`ExternalConsistencySpec`) |
| `tcBuggyClobberOverlappedRollback` | Rollback overwrites committed write at `commit_ts == start_ts` | **Caught** (`ConservationAndAtomicitySpec`) |
| `tcBuggySkipRollbackTombstone` | Omits rollback tombstone, allowing late prewrite to commit | **Caught** (`NoSplitBrainDecisionSpec`) |
| `tcBuggyNonAsyncSecondaryRollback` | Rolls back `STATUS_NON_ASYNC_LOCK` secondary without primary re-check | **Caught** (`NoSplitBrainDecisionSpec` / `ConservationAndAtomicitySpec`) |
| `tcFixedFullFaultMatrix` | Production protocol: peering flips + crashes + reverse readers (5,000 PCT-3) | **0 bugs** |
| `tcFixedNonAsyncAndOverlapped` | Production protocol: M5 partial fallback + overlapped rollback (5,000 PCT-3) | **0 bugs** |
| `tcFixedMaxCommitTsBound` | Production protocol: bounded `max_commit_ts` defense (5,000 PCT-3) | **0 bugs** |
| `tcFixed1pcAndFreshObj` | Production protocol: 1PC + M4 `-ENOENT` fresh-object + `auto_sync_after_fallback` + late-prewrite tombstone fencing (5,000 PCT-3) | **0 bugs** |

## Running PChecker

```bash
cd src/percolator/model
p compile
p check -tc tcFixedFullFaultMatrix -s 5000 --sch-pct 3
p check -tc tcFixedNonAsyncAndOverlapped -s 5000 --sch-pct 3
p check -tc tcFixedMaxCommitTsBound -s 5000 --sch-pct 3
p check -tc tcFixed1pcAndFreshObj -s 5000 --sch-pct 3
```
