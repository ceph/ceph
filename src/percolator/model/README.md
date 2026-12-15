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

## Multi-key object model: atomic ADD, versionstamped keys and a counter-based sequence (proposals)

`OsdShard` holds one value per shard. The proposed features are about several keys in
one object (a counter next to index entries, log entries next to both), so they are
modelled with a second, multi-key object model. It does not change the machines and
tests above.

- `PSrc/KvTypes.p`: configuration (production rules and bug switches), records, events.
- `PSrc/KvObject.p`: one RADOS object running `cls_percolator`. Every key has its own
  lock slot, MVCC write records (PUT, DELETE, ROLLBACK, LOCK, overlapped-rollback flag)
  and directory listing. There is one Concurrency Manager per object. The handlers
  follow `cls_percolator.cc`: the prewrite validation walk, idempotent retries, CM and
  `max_commit_ts` fallback, the 1PC branch and locks; then commit / `apply_commit_locked_key`,
  rollback, get, scan (pass 1 lock check over the prefix, pass 2 directory),
  `check_txn_status`, `check_secondary_locks`, `resolve_lock`, `sync_max_ts` and `gc`.
  It also implements the three proposals:
  - **ADD** (proposal A). The write-write conflict check is skipped for the key, but the
    walk still looks for its own commit and for rollback records. After the idempotency
    checks, the newest data version (whatever its commit_ts) plus delta becomes an
    ordinary PUT. `min_commit_ts` (2PC and Async Commit) and the 1PC commit_ts are raised
    above that version.
  - **VSTAMP** (proposal B). The lock is on a per-transaction placeholder inside the log
    prefix. Whoever applies the commit (committer, `resolve_lock`, 1PC branch) writes a
    LOCK-type record under the placeholder and the PUT under
    `prefix 'c' hex(commit_ts) hex(start_ts) suffix`.
  - **SEQ_APPEND** (proposal C, see below). One mutation on the sequence key asks for `k`
    entries; the OSD numbers them after the newest sequence value at prewrite.
  - **Prewrite GC fence** (new, from the counterexamples). A transaction is refused when
    its start_ts is too old by the clock (`STATUS_TXN_TOO_OLD`, 18; the age limit is
    abstracted as a floor that the GC driver raises to the safe point before GC) or at or
    below the object's stored safe point (`STATUS_BELOW_GC_SAFE_POINT`, 17). The refusal
    is decided first by the stored safe point, then by age (`fenceAgeFirst` is the other
    order). `gcFencePos` places the fence:
    - 0: at the top of the handler, before any lookup (the phase-1 rule);
    - 1: own-trace lookup first (`prewrite_own_trace`: lock, commit or rollback record of
      the transaction on any key of the op); refuse only without a trace; with a trace
      Phase A's normal answers; a backstop before Phase B (the GC package's rule);
    - 2 (production rule of this model): as 1, but below the fence the answer comes from
      the traces alone: an own commit record anywhere answers committed with its
      commit_ts, else an own rollback record answers `ROLLBACK_EXISTS`, else own locks on
      every key answer the idempotent OK, else -EINVAL. Phase A's conflict checks never
      run below the fence;
    - 3 (bug): a key with a trace is taken as done and the other keys are written.
- `PSrc/KvClient.p`: the client side.
  - `KvWriter`: prewrite the primary object first, commit_ts, commit the primary, then
    the secondaries. Crash points: after the primary prewrite, after the primary commit,
    and after all prewrites. It can also stall before the commit.
  - `KvResolver`: `resolve_blocking_lock`, with a nondeterministic lock TTL expiry.
  - `KvDup`: a duplicate prewrite delivered at an arbitrary later time.
  - `KvBankReader`.
  - `KvLogConsumer`: tails the log from a cursor; after a complete scan at `r` the
    cursor becomes `prefix 'c' hex(r) ffff...`.
  - `KvSeqConsumer` (proposal C): per poll, read_ts `r`; the sequence key, the trim key
    and the stats counters at `r` through ordinary gets (which resolve locks); then the
    entries `(from, n]` at `r` in one call that does not look at locks. A tailing
    consumer reads from `max(cursor, trim)` and moves its cursor to `n`; a snapshot reader
    reads `(trim, n]`.
  - `KvSeqTrimmer` (proposal C): commits `TRIM = min(consumer cursors)` in a transaction.
  - `KvGcDriver`: once every client is done it optionally runs GC the way the real tool
    must: it raises the age floor to the safe point on every object, resolves every lock
    at or below the safe point (`scan_locks` + `resolve_lock`, GC phase one), then runs
    `gc`. It can wait for duplicate prewrites to be answered, then starts a final
    reader/consumer. A final reader that cannot read a key (a lock nobody can resolve)
    fails with `WEDGED KEY`.
- `PSpec/KvSpecs.p`:
  1. `KvKeyHistorySpec`: every served get returns the value implied by the committed
     PUT / DELETE / ADD intents with commit_ts <= read_ts. These are computed from what
     clients asked for, not from what was stored. Data versions of a key are written in
     strictly increasing commit_ts order (no ties). A transaction writes a key at most
     once. No version appears at or below the read_ts of a read already served.
  2. `KvLogSpec`: a completed scan at `r` returns exactly the committed, undeleted entries
     with commit_ts <= `r` after its cursor. No entry appears at or below the read_ts of a
     completed scan (nothing behind a cursor). Each transaction appends at most one entry,
     and no two transactions share a final key. After every complete tail scan at `r`, a
     consumer has received each entry with commit_ts <= `r` (unless deleted at or below
     `r`) exactly once.
  3. `KvBankSpec`: `a + b + c == 200` and `count + aux ==` the number of transfers visible
     (atomicity of a counter ADD with the transfer).
  4. `KvLogSnapshotSpec`: the shard counter equals the number of visible log entries
     (atomicity of an entry with its transaction's other writes).
  5. `TxnSingleCommitTsSpec`: a transaction commits every key at one commit_ts.
  6. `KvRetryAnswerSpec`: a duplicate or re-executed prewrite never tells the client a
     wrong outcome. Committed answers (`ONE_PC_COMMITTED`, `ALREADY_COMMITTED`) only for a
     transaction that committed, at that commit_ts. Answers the client takes as a definite
     abort (`WRITE_CONFLICT`, `ROLLBACK_EXISTS`, and `TXN_TOO_OLD` from the primary's
     object) only for a transaction that never commits.
  7. `KvSeqSpec` (proposal C):
     - numbers: an entry number is committed at most once, and every number a prewrite
       reply gives a transaction is the same one its entries carry;
     - dense: a completed read at `r` that returned sequence value `n` returns every entry
       in `(from, n]`, each committed at or below `r`, with its value;
     - stable: no entry numbered `<= n` is committed after that read, and no entry
       numbered `> n` has commit_ts `<= r`;
     - once: a tailing consumer receives each number once and is never trimmed past.

  Every Kv test also asserts the original `NoSplitBrainDecisionSpec`,
  `ExternalConsistencySpec` and `ConservationAndAtomicitySpec`. Inside `KvObject`, a
  model assertion checks the invariant the "raise above base" rule relies on: while the
  CM is synced, `max_ts` is at least every commit_ts in the object.

### Proposal C: counter-based sequence

Layout on the shard object: a sequence key (`SeqKey`), a trim key (`TrimKey`), entry keys
`prefix + fixed-width hex(seq)` (`EntryKey(n)`), and separate stats counters (ADD keys in
the same transaction).

- Numbering. `SEQ_APPEND(seq key, k)` behaves like an ADD on the sequence key (no
  write-write conflict, the walk still finds the transaction's own commit and rollback
  records, a foreign lock on the sequence key blocks). At prewrite the OSD takes the
  newest sequence value `n0` (whatever its commit_ts), numbers the entries `n0+1 .. n0+k`
  and makes `n0+k` the key's new value. `min_commit_ts` / the 1PC commit_ts is raised
  above that version, as for ADD. The prewrite reply carries the first number.
- Entries (`seqMode`). The OSD class implements mode 1 (see doc/dev/percolator.rst,
  "Sequence log"), and `FixedKvCfg` sets it, so every `tcKvSeqFixed*` case and every
  `tcKvSeqBuggy*` variant except `EntriesSeparate` (mode 2) and `SharedLock` (mode 0, see the
  buggy table) runs in mode 1.
  - 0 (rejected): entry keys get no lock. The sequence key's lock record carries
    `seq_first`, `count` and the entry values. Whatever commits that lock (the client's
    commit, `resolve_lock`, the 1PC branch) writes the entries at the same commit_ts in the
    same call. Rolling it back leaves nothing on any entry key. A resolver that knows only
    the primary's list (which names the sequence key) can find, check, commit and roll
    back everything: `check_secondary_locks`, `check_txn_status`, `resolve_lock`, commit
    and rollback name the sequence key only. Rejected because a reader that gets or scans
    entry keys without reading the sequence key first can see an entry appear at a
    timestamp it already read (`tcKvSeqMode0EntryReaders`).
  - 1 (production rule): entry keys get locks of their own in the same prewrite op. Every op
    that commits or rolls back the sequence key's lock does the entries in the same call,
    and an op that names an entry key acts on its sequence key instead. A model assertion
    checks point (c): an entry lock's `min_commit_ts` never exceeds the commit_ts the
    sequence key commits at.
  - 2 (bug): as 1, but a resolver commits or rolls back the sequence key alone, and an
    entry lock waits for whoever trips over it.
- Idempotency. A retry that finds its own lock answers with the lock's number. After
  commit, it answers with the number derived from its own commit record on the sequence
  key (value - k + 1). After rollback it gets `ROLLBACK_EXISTS`. Below the GC fence it gets
  the fence's answer.
- Consumer. The sequence key at `r` comes from an ordinary get (lock check, `max_ts`
  update), then the entries `(cursor, n]` at `r`, with no lock check and no lock pass
  over the prefix.
- Trim. `TRIM` is an ordinary MVCC key, committed by a transaction at `c`. GC physically
  removes every version of the entries `<= TRIM` visible at the safe point. Reads below
  the safe point are refused (`read_refusal`, also added to the model's get). A read at
  `r` reports the entries `<= TRIM@r` as trimmed.
- Mixed versions (`seqOldOsdAfterPeering`). After an interval change the object is served
  by an OSD without `SEQ_APPEND`: it rejects the mutation (-EINVAL), and it commits a
  sequence lock written by a new OSD as a plain PUT of the sequence key. The class makes
  this impossible rather than safe: group locks are stored in a form older code cannot
  decode (`LockRecord` compat 2), so an old OSD fails on them instead of committing one
  key of a group. That guard itself is not modelled.
- Not modelled: the registry record (`R:<sequence key>`, layout check and its life
  cycle), the client-side refusals, vector ADD (`n` elements are one value to every rule).

### Kv test matrix

Production protocol with the proposed features: each **0 bugs** case was run for 12,000
random plus 12,000 PCT-3 schedules, and every spec must hold. Each case that expects a
spec violation was found with PCT-3 within a few hundred schedules, most of them within
40; the number depends on the seed (the two interval-guard cases took the most, between
77 and 210 in two runs).

| Test Case | What it exercises | Expected |
|---|---|---|
| `tcKvAddFixedMix` | ADD under 1PC, 2PC and Async Commit. RMW transfer with an ADD counter. A->B->A interval change (1PC/Async fall back to 2PC, auto sync). A 2PC ADD writer stalls before commit, so readers push its `min_commit_ts`, it gets `COMMIT_TS_EXPIRED` and takes a new TSO timestamp | **0 bugs** |
| `tcKvAddFixedPutDelete` | ADD next to ordinary read-modify-write PUT and DELETE transactions on the same counter key (the conflict check still protects them) | **0 bugs** |
| `tcKvAddFixedFaults` | Async Commit crash after all prewrites (a resolver finishes the ADD) and after the primary prewrite. 2PC crash after the primary commit and after the prewrite. TTL expiry. Duplicate prewrites after commit / rollback / during the lock. Interval change | **0 bugs** |
| `tcKvAddFixedGcDup` | Duplicate ADD-only 1PC prewrite delivered after MVCC GC removed its commit record (fenced by the GC safe point) | **0 bugs** |
| `tcKvAddFixedGcRetry` | Retried 1PC prewrite after GC: its own record survives on some keys and is gone on others (under a newer PUT, or under an ADD). The fence must answer "committed" from the surviving trace | **0 bugs** |
| `tcKvLogFixedMix` | 1PC, Async Commit and 2PC log writers (placeholder primary and secondary), interval change on the log object, tailing consumer | **0 bugs** |
| `tcKvLogFixedFaults` | Log writers crashing at every crash point, resolvers applying the commit, duplicate prewrites | **0 bugs** |
| `tcKvLogFixedTrim` | Trimmers delete log entries (and decrement the counter) while the consumer tails | **0 bugs** |
| `tcKvLogFixedCollide` | Log writers that share no key, so their computed commit_ts coincide | **0 bugs** |
| `tcKvLogFixedGcDup` | Duplicate log-only 1PC prewrite delivered after MVCC GC removed its commit marker | **0 bugs** |
| `tcKvSeqFixedMix` | C: 1PC, Async Commit (sequence key is the primary) and 2PC (primary on the other object) appenders, a two-entry appender, an interval change on the shard (1PC/Async fall back to 2PC), a tailing consumer, a final snapshot reader | **0 bugs** |
| `tcKvSeqFixedFaults` | C: Async Commit crash after all prewrites (a resolver commits the sequence lock and so the entries); 2PC crash after all prewrites (rolled back, the number is taken by the next appender); a stalled 2PC appender whose commit_ts the consumer pushes; duplicates on own lock, after commit, after rollback | **0 bugs** |
| `tcKvSeqFixedTrim` | C: trim to the consumer's cursor, a snapshot reader racing the trim and GC, GC purging the trimmed entries | **0 bugs** |
| `tcKvSeqFixedGcDup` | C: duplicate sequence-only 1PC prewrite delivered after GC | **0 bugs** |
| `tcKvSeqFixedDisjoint` | C: appenders that share nothing but the sequence key | **0 bugs** |
| `tcKvSeqEntryLocksEntryReaders` | C (mode 1) with 2PC (stalled), Async Commit and 1PC appenders and two readers that scan the entry prefix and get the next entry key at their own read_ts without reading the sequence key, twice each (repeatable read) | **0 bugs** |

(The `tcKvSeqFixed*` cases above run in mode 1. The former `tcKvSeqEntryLocksMix` and
`tcKvSeqEntryLocksFaults`, mode 1 on scenarios 20 and 21, are now `tcKvSeqFixedMix` and
`tcKvSeqFixedFaults` and were removed.)

Buggy variants: each must be caught.

| Test Case | Variant | Caught by |
|---|---|---|
| `tcKvAddBuggyBaseAtStart` | ADD base is the version visible at start_ts, not the newest | `KvKeyHistorySpec` (lost update) |
| `tcKvAddBuggyReapplyOnRetry` | An idempotent prewrite retry that finds its own lock adds the delta again | `KvKeyHistorySpec` |
| `tcKvAddBuggySkipWalk` | ADD skips the whole write-record walk (no own-commit / rollback detection) | `KvKeyHistorySpec` (double apply) or `NoSplitBrainDecisionSpec` |
| `tcKvAddBuggySharedLocks` | An ADD does not wait for another ADD's lock (two ADD locks on one key) | `KvKeyHistorySpec` (key order / lost update) |
| `tcKvAddBuggyNoGcFence` | No GC fence: a duplicate ADD-only prewrite after GC re-applies, or re-locks a committed transaction | `NoSplitBrainDecisionSpec` / `KvKeyHistorySpec` |
| `tcKvAddBuggyNoRaise` / `tcKvAddBuggyNoRaiseFaults` | min_commit_ts / 1PC commit_ts not raised above the base version | **Not caught, by design**: while the CM is synced `max_ts` already covers every committed version (asserted), and a 2PC commit_ts comes from the TSO after the base committed. The raise is defence in depth |
| `tcKvAddBuggyNoIntervalGuard` / `tcKvAddBuggyNoRaiseNoIntervalGuard` | The existing naive interval check, with and without the raise | Caught (`KvKeyHistorySpec`). With the raise it is an unstable read; without it, the counter's versions also go out of commit_ts order (an ADD at 16 written after a version at 24). The raise does not rescue a broken CM |
| `tcKvLogBuggyPlaceholderOutsidePrefix` | Scan pass 1 does not cover the placeholders | `KvLogSpec` (entry behind cursor) |
| `tcKvLogBuggyLockPassAfterCursor` | Scan pass 1 only checks keys after `start_after` (placeholders sort before the final keys) | `KvLogSpec` |
| `tcKvLogBuggyNoStartTsInKey` | Final key without start_ts | `KvKeyHistorySpec` / `KvLogSpec` (two transactions, one key) |
| `tcKvLogBuggyNoCommitMarker` | No LOCK record under the placeholder at commit | `NoSplitBrainDecisionSpec` (a resolver rolls back a committed transaction) / `KvLogSpec` (duplicate) |
| `tcKvLogBuggyNoMaxTsOnRead` | Existing bug: get/scan do not update `max_ts` (1PC log writers) | `KvLogSpec` / `KvKeyHistorySpec` |
| `tcKvLogBuggyLockOnlyPlaceholder` | Placeholder lock typed `LOCK_ONLY`, which `lock_blocks_read` ignores | `KvLogSpec` |
| `tcKvLogBuggyNoGcFence` | No GC fence for a log-only transaction | `NoSplitBrainDecisionSpec` / `KvLogSpec` |
| `tcKvLogBuggyCursorAhead` | Consumer cursor from a timestamp taken after the scan instead of the scan's read_ts | `KvLogSpec` (consumer misses an entry) |
| `tcKvAddFenceTopGcRetry` | The phase-1 fence position (refuse before any lookup) with the age limit | `KvRetryAnswerSpec`: a committed transaction's retry is answered `TXN_TOO_OLD`, a definite abort for the client |
| `tcKvAddBuggyFenceTraceAnswersConflict` | The GC package's position (`gcFencePos` 1): with a trace, Phase A answers | `KvRetryAnswerSpec`: own record kept on `a`, collected on `c` under a newer PUT, so the retry gets `WRITE_CONFLICT` for a committed transaction |
| `tcKvAddBuggyFenceTraceWritesRest` | A trace on one key lets the handler write the other keys | `WEDGED KEY`: the lock written below the safe point can never commit (its `min_commit_ts` is above the commit_ts) and blocks the key |
| `tcKvAddBuggyFenceAgeFirst` | Refusal says `TXN_TOO_OLD` before looking at the stored safe point | `KvRetryAnswerSpec`: a transaction whose records GC collected is reported as never prewritten |
| `tcKvSeqMode0EntryReaders` | C `seqMode` 0 with the same entry-key readers: entry keys of an in-flight 2PC or Async Commit appender carry no lock | `KvKeyHistorySpec` (an entry appears at commit_ts <= the read_ts of a served read). Mode 0 is safe only for readers that read the sequence key first |
| `tcKvSeqBuggyEntriesSeparate` | `seqMode` 2: a resolver commits the sequence key and leaves the entry locks | `KvSeqSpec` (gap) |
| `tcKvSeqBuggyBaseAtStart` | Number from the sequence value visible at start_ts | `KvSeqSpec` (number reused) |
| `tcKvSeqBuggySharedLock` | A sequence prewrite does not wait for a foreign sequence lock; run in `seqMode` 0. In mode 1 the entry locks serialize appenders on their own: a second appender computes the same first number and meets the first appender's entry lock, so the variant is not observable there (0 bugs in 20,000 PCT-3 and 20,000 random schedules) | `KvKeyHistorySpec` (key order on the sequence key) |
| `tcKvSeqBuggyReassignOnRetry` | A retry on its own lock numbers the entries afresh | `KvSeqSpec` (number changed) |
| `tcKvSeqBuggyOldOsd` | After an interval change an old OSD commits a sequence lock as a plain PUT | `KvSeqSpec` (gap) |
| `tcKvSeqBuggyPurgeEarly` | Trimmed entries removed at once instead of by GC at the safe point | `KvSeqSpec` (gap seen by a snapshot reader older than the trim) |
| `tcKvSeqBuggyNoMaxTsOnRead` | get does not update `max_ts` (1PC appenders) | `KvKeyHistorySpec` (unstable read of the sequence key) |
| `tcKvSeqBuggyNoGcFence` | No GC fence for a sequence-only transaction | `KvSeqSpec` (the duplicate appends again under a new number) |

```bash
p check -tc tcKvAddFixedMix -s 12000 --sch-random
p check -tc tcKvAddFixedMix -s 12000 --sch-pct 3
```

`-tc` selects every test case whose name starts with the argument, so
`-tc tcKvAddBuggyNoRaise` also runs `...NoRaiseFaults` and `...NoRaiseNoIntervalGuard`.

What this model leaves out: a scan is one complete call (no paging, no `lock_cursor`);
the directory marker (`K:` latest_data_cts) is not modelled, but versions are checked to
arrive in commit_ts order, which is what it relies on; large values (`D:` records) and
value encoding are not modelled; lock TTL is a nondeterministic choice of the resolver;
GC runs only once all clients are done (as the safe point requires), and the clock-based
age limit is a floor raised to the safe point just before GC (no clock skew, no object
removed and recreated, which loses the stored safe point); `-E2BIG` from a long walk is not
modelled; for proposal C the sequence key, entries and trim key are on one object, a
transaction appends to one sequence, the entry range read is one call, trimming past a
consumer's cursor is only asserted against (no variant does it), and lock TTL / backoff
timing (how long a blocked appender waits) is not measured; at most two objects and five
writers per scenario.
The 1PC bound: the TSO's `alloc_ts_batch` window is modelled (`AllocBatch(4)` gives
`max_commit_ts`), and the OSD falls back to 2PC when `calc_min_ts > max_commit_ts`.
`oneBoundRefuse` selects the refusal. With 1, a single-object 1PC prewrite carries
`refuseBound` and the OSD answers 27 with no state change when the bound is the only
reason to leave 1PC; the writer reserves a new window and sends the prewrite again (at
most three times, then without the flag), and it also takes a new window after every lock
wait. With 0 the writer never asks and the OSD falls back to 2PC (a client with
`one_pc_bound_retries = 0`, or one from before the refusal). `FixedKvCfg` uses 3: every
writer chooses 0 or 1 when it is created, so each case above explores the refusal, the
fall-back, and clients of both kinds next to each other. Running every writer with 1
would leave the fall-back on the bound unexplored, and it hides one bug outright: the
three `...BuggyNoGcFence` cases need a duplicated prewrite to reach the place where the
fence is missing, and a duplicate that asks for the refusal is refused over the bound
first (after GC the object's max_ts is above the window the original was sent with).
With 1 for every writer none of the three is found in 3,000 schedules; they pin 0 and
are found within 50. `ExternalConsistencySpec` (every snapshot taken after a commit is
acknowledged reads at or above its commit_ts) is asserted in every case.
For proposal A the C++ class adds refusals that write nothing and need no model: a base
that is not 8 bytes (`STATUS_ADD_BAD_BASE`), int64 overflow (`STATUS_ADD_OVERFLOW`), an ADD
mutation with an existence assertion or a delta that is not 8 bytes (`-EINVAL`; the model
has no assertions). How the computed values reach the client (inline in the prewrite reply
for up to three ADD keys, else the read-only `txn_values`) is not modelled; the values
come from the transaction's own lock or commit record, which the model's idempotent
answers already use.
