// Multi-key object model (KvObject) used to study proposed cls_percolator features:
//   Proposal A: ADD(key, delta) mutations (atomic add without write-write conflicts).
//   Proposal B: versionstamped keys (a commit-ordered log: the final key embeds commit_ts).
//   Proposal C: a counter-based sequence (a dense log: a sequence key and entry keys
//               prefix + hex(seq) numbered by the OSD at prewrite).
// Unlike OsdShard (one value per shard), a KvObject holds many keys, each with its own
// lock slot, MVCC write records and directory listing, and one per-object Concurrency
// Manager, which is how cls_percolator lays out an object.

type tKvCfg = (
  // ---- existing protocol guards (true = production behaviour) ----
  updateMaxTsOnRead: bool,     // get/scan call cm_update_max_ts(read_ts)
  enforceIntervalGuard: bool,  // Async Commit / 1PC only in an explicitly synced PG interval
  // ---- Proposal A: ADD ----
  addBaseNewest: bool,         // base = newest data version (false, bug: version visible at start_ts)
  addRaiseMinCommit: bool,     // min_commit_ts / 1PC commit_ts raised above the base version
  addReapplyOnOwnLock: bool,   // bug: idempotent retry that finds its own lock adds delta again
  addSkipWalk: bool,           // bug: ADD skips the whole write-record walk (own commit / rollback)
  addSharedLocks: bool,        // bug: an ADD prewrite does not wait for a foreign ADD lock
  prewriteGcFence: bool,       // new rule: prewrite refuses start_ts <= gc_safe_point
  gcFencePos: int,             // where the fence acts (only with prewriteGcFence):
                               //   0 top of the handler, before any lookup (phase-1 rule)
                               //   1 own-trace lookup first, refuse only without a trace; with a
                               //     trace the normal Phase A answers, backstop before Phase B
                               //     (the GC package's rule)
                               //   2 as 1, but below the fence the answer comes from the traces
                               //     alone (commit > rollback > all own locks), never from
                               //     Phase A's conflict checks
                               //   3 bug: keys with a trace are taken as done and the handler
                               //     goes on to write the other keys (no backstop)
  fenceAgeFirst: bool,         // refusal status when start_ts is both too old by the clock and
                               // at or below the object's safe point: true (the GC package)
                               // TXN_TOO_OLD (18), false BELOW_GC_SAFE_POINT (17)
  // ---- Proposal B: versionstamped keys ----
  vsLockScope: int,            // scan pass 1 scope: 0 whole prefix, 1 (bug) final keys only,
                               // 2 (bug) only keys after start_after
  vsStartTsInKey: bool,        // final key = prefix c hex(commit_ts) hex(start_ts) suffix
  vsCommitMarker: bool,        // LOCK-type write record under the placeholder at commit
  vsBlockingLockType: bool,    // placeholder lock blocks reads (false, bug: typed LOCK_ONLY)
  vsCursorAhead: bool,         // bug: consumer cursor from a timestamp taken after the scan
  // ---- Proposal C: counter-based sequence ----
  seqMode: int,                // 0 entries ride in the sequence key's lock and are written by
                               //   the commit of that key (no lock on an entry key)
                               // 1 entry keys get their own locks at prewrite; every op that
                               //   commits or rolls back the sequence key's lock does the
                               //   entries in the same op
                               // 2 bug: as 1, but a resolver acts on the sequence key alone and
                               //   an entry lock is left to whoever trips over it
  seqBaseAtStart: bool,        // bug: number from the sequence value visible at start_ts
  seqSharedLock: bool,         // bug: a sequence prewrite does not wait for a foreign sequence lock
  seqReassignOnRetry: bool,    // bug: a retry that finds its own lock numbers the entries afresh
  seqOldOsdAfterPeering: bool, // bug (mixed versions): after an interval change the object is
                               //   served by an OSD that commits a sequence lock as a plain PUT
  seqPurgeEarly: bool,         // bug: trimming removes entries at once, not via GC at the safe point
  // ---- 1PC bound refusal (single-object 1PC under contention) ----
  oneBoundRefuse: int          // 0 today: a 1PC prewrite over max_commit_ts falls back to 2PC and the
                               //   client keeps its window across lock waits
                               // 1 the client asks the OSD to refuse instead (status 27, nothing
                               //   written) and retries with a fresh window (at most 3 times, then
                               //   falls back), and takes a fresh window after every lock wait
                               // 3 each writer is 0 or 1, chosen by the checker (the fixed
                               //   configuration: both kinds of client exist, and the fall-back
                               //   path stays reachable). The NoGcFence variants use 0: a
                               //   duplicate that asks for the refusal is refused over the bound
                               //   after GC and never reaches the missing fence
);

type tKeyRef = (obj: int, key: int);

// Mutation kinds: 1 = PUT, 2 = DELETE, 5 = ADD (val is the delta),
//                 6 = VSTAMP (key is the placeholder, val the log entry value),
//                 7 = SEQ_APPEND (key is the sequence key, val the number of entries k;
//                     entry i's value is EntryVal(start_ts, i))
type tMut = (key: int, kind: int, val: int);

// Lock types (cls_percolator LockType): 1 = PUT, 2 = DELETE, 3 = LOCK_ONLY, 6 = VSTAMP.
// ghostKind / ghostArg are model-only: what the client asked for (1 PUT, 2 DELETE, 5 ADD,
// 6 VSTAMP) so the specs can compute the intended value independently of the stored one.
type tLock = (
  startTs: int,
  primary: tKeyRef,
  useAsync: bool,
  minCommitTs: int,
  lockType: int,
  val: int,
  isVs: bool,
  secondaries: seq[tKeyRef],
  ghostKind: int,
  ghostArg: int,
  seqFirst: int,    // Proposal C, sequence key's lock: first number of its entries (0: none)
  seqCount: int,    //   and how many
  entryOf: int      // Proposal C, seqMode 1/2: an entry key's lock names its sequence key
);

// Write types: 1 = PUT, 2 = DELETE, 3 = ROLLBACK, 4 = LOCK
type tWRec = (startTs: int, wtype: int, val: int, overlapped: bool);

type tLockInfo = (startTs: int, primary: tKeyRef, useAsync: bool);

type tKvPrewriteReq = (
  replyTo: machine,
  startTs: int,
  primary: tKeyRef,
  muts: seq[tMut],
  useAsync: bool,
  tryOnePc: bool,
  minCommitTs: int,
  maxCommitTs: int,
  secondaries: seq[tKeyRef],
  refuseBound: bool            // 1PC only: refuse (27) rather than fall back over max_commit_ts
);

// Status codes as in cls_percolator_types.h; 99 = -EINVAL.
event eKvPrewrite: tKvPrewriteReq;
event eKvPrewriteReply: (
  obj: int, status: int, minCommitTs: int, commitTs: int, fellBack: bool,
  curInterval: int, lockedKey: int, lk: tLockInfo, seqFirst: int
);
event eKvCommit: (replyTo: machine, startTs: int, commitTs: int, keyList: seq[int]);
event eKvCommitReply: (obj: int, status: int, commitTs: int);
event eKvRollback: (replyTo: machine, startTs: int, keyList: seq[int]);
event eKvRollbackReply: (obj: int, status: int, existingCts: int);
event eKvGet: (replyTo: machine, readTs: int, key: int);
event eKvGetReply: (obj: int, status: int, val: int, lockedKey: int, lk: tLockInfo);
// Scan of the log prefix (every key >= 1000) after startAfter.
event eKvScan: (replyTo: machine, readTs: int, startAfter: int);
event eKvScanReply: (obj: int, status: int, items: seq[int], lockedKey: int, lk: tLockInfo);
event eKvCheckTxnStatus: (
  replyTo: machine, key: int, startTs: int, callerTs: int, fallback2pc: bool, expired: bool
);
event eKvCheckTxnStatusReply: (
  status: int, commitTs: int, minCommitTs: int, asyncLock: bool, secondaries: seq[tKeyRef]
);
event eKvCheckSecondary: (replyTo: machine, key: int, startTs: int);
event eKvCheckSecondaryReply: (status: int, commitTs: int, minCommitTs: int);
event eKvResolveLock: (replyTo: machine, key: int, startTs: int, commitTs: int);
event eKvResolveLockReply: (status: int, existingCts: int);
event eKvSyncMaxTs: (replyTo: machine, newMaxTs: int, expectedInterval: int);
event eKvSyncMaxTsReply: int;
event eKvGc: (replyTo: machine, safePoint: int);
event eKvGcReply: int;
// The clock-based age limit, abstracted: from here on every start_ts <= floor is too old
// (osd_percolator_max_txn_age; a safe point is only accepted once it is that old).
event eKvAgeFloor: (replyTo: machine, floor: int);
event eKvAgeFloorReply: int;
// scan_locks: the locks of this object with start_ts <= maxStartTs (GC phase one).
event eKvScanLocks: (replyTo: machine, maxStartTs: int);
event eKvScanLocksReply: (obj: int, found: seq[(key: int, lk: tLockInfo)]);

// Proposal C: read the entries with numbers in (fromNum, toNum] visible at readTs, in one
// call (no lock check: see README). Status 0 ok, 17 refused below the GC safe point.
event eKvSeqRange: (replyTo: machine, readTs: int, fromNum: int, toNum: int);
event eKvSeqRangeReply: (obj: int, status: int, items: map[int, int]);
// Proposal C: a plain read of the entry prefix that never looks at the sequence key:
// any lock on an entry key that blocks readTs is reported (status 1, like a scan's pass 1),
// otherwise the values of entries 1..maxNum at readTs (0: absent). Status 17 below the
// GC safe point.
event eKvEntryScan: (replyTo: machine, readTs: int, maxNum: int);
event eKvEntryScanReply: (obj: int, status: int, vals: seq[int], lockedKey: int, lk: tLockInfo);

// Bug variant seqPurgeEarly only: physical removal of entries <= upTo right away.
event eKvSeqPurge: (replyTo: machine, upTo: int);
event eKvSeqPurgeReply: int;

// Client-side helper events
event eKvResolveDone: int;   // 0 resolved, 1 try again later, 2 unrecoverable
event eKvTxnDone: int;
event eKvDupDone: int;   // a duplicate prewrite got its answer
event eKvSeqCursor: int; // Proposal C: a consumer's final cursor, for the trimmer

// ---- Spec events ----
// A data version (PUT / DELETE, or the PUT an ADD turned into) written on a key.
event eSpecKvVersion: (obj: int, key: int, cts: int, startTs: int, kind: int, arg: int);
// A get served without a blocking lock.
event eSpecKvRead: (obj: int, key: int, readTs: int, val: int);
// A versionstamped entry written under its final key.
event eSpecLogAppend: (startTs: int, cts: int, fkey: int);
// A completed scan of the log range.
event eSpecLogScan: (readTs: int, startAfter: int, fkeys: seq[int]);
// A consumer's tail scan from its cursor completed (consumer-level completeness).
event eSpecLogTail: (consumer: int, readTs: int, fkeys: seq[int]);
// Bank snapshot: a + b + c == 200 and count + aux == number of transfers.
event eSpecKvBank: (readTs: int, a: int, b: int, c: int, count: int, aux: int);
// Log snapshot: the per-shard counter equals the number of visible log entries.
// A duplicate / re-executed prewrite's answer, as the client would read it.
event eSpecKvRetryAnswer: (startTs: int, obj: int, primary: bool, status: int, commitTs: int);
event eSpecLogSnapshot: (readTs: int, count: int, entries: int);
// Proposal C: an entry written (committed) under its number.
event eSpecSeqEntry: (num: int, cts: int, startTs: int, val: int);
// Proposal C: the first number a prewrite reply gave a transaction.
event eSpecSeqNumber: (startTs: int, first: int, count: int);
// Proposal C: a completed read of the sequence at readTs: sequence value n, trim point
// trimTo (TRIM key at readTs), entries (fromNum, n] returned in items. tailing: a consumer
// whose fromNum is its cursor (else a snapshot reader, fromNum = trimTo).
event eSpecSeqPoll: (consumer: int, tailing: bool, readTs: int, cursor: int, trimTo: int, n: int,
                     items: map[int, int]);

// ---- Key layout ----
// Ordinary keys are < 1000. The log prefix is every key >= 1000:
//   placeholder  prefix 'p' hex(start_ts)                  -> 1000 + start_ts
//   final key    prefix 'c' hex(commit_ts) hex(start_ts)   -> 100000 + commit_ts * 1000 + start_ts
// Placeholders sort before final keys, as with a placeholder tag that sorts before 'c'.
fun PlaceholderKey(startTs: int): int {
  return 1000 + startTs;
}

fun FinalKey(commitTs: int, startTs: int, withStartTs: bool): int {
  if (withStartTs) {
    return 100000 + commitTs * 1000 + startTs;
  }
  return 100000 + commitTs * 1000;
}

// The consumer's cursor after a complete scan at readTs: prefix 'c' hex(readTs) ffff...
fun CursorAfter(readTs: int): int {
  return 100000 + readTs * 1000 + 999;
}

fun IsLogKey(k: int): bool {
  return k >= 1000;
}

fun IsFinalKey(k: int): bool {
  return k >= 100000;
}

// Proposal C key layout: sequence key, trim key, entry keys prefix + hex(seq).
fun SeqKey(): int {
  return 60;
}

fun TrimKey(): int {
  return 61;
}

fun EntryKey(num: int): int {
  return 5000000 + num;
}

fun IsEntryKey(k: int): bool {
  return k > 5000000;
}

fun EntryNum(k: int): int {
  return k - 5000000;
}

fun EntryVal(startTs: int, i: int): int {
  return startTs * 10 + i;
}
