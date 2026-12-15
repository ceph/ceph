// One RADOS object running cls_percolator, with several OMAP keys.
// Follows src/cls/percolator/cls_percolator.cc function by function:
//   prewrite      -> cls_percolator_prewrite (validation walk, idempotency, CM / bound
//                    fallback, 1PC branch, lock writing) plus the proposed ADD and VSTAMP
//                    mutations
//   commit        -> cls_percolator_commit / apply_commit_locked_key
//   rollback      -> cls_percolator_rollback / do_rollback_key (overlapped rollback)
//   get / scan    -> cls_percolator_get / cls_percolator_scan (pass 1 lock check, pass 2)
//   check_txn_status, check_secondary_locks, resolve_lock, sync_max_ts, gc
// Abstractions: one OSD call is one atomic event handler; a scan is one complete call
// (no paging); lock TTL expiry is decided by the caller (nondeterministically).

machine KvObject {
  var objId: int;
  var cfg: tKvCfg;
  var objExists: bool;
  var pgInterval: int;
  var syncedInterval: int;
  var maxTs: int;
  // At most one lock per key, except in the addSharedLocks bug variant.
  var locks: map[int, seq[tLock]];
  var writes: map[int, map[int, tWRec]];
  var gcSafePoint: int;
  var ageFloor: int;          // clock age limit (model): start_ts <= ageFloor is too old
  var replySeqFirst: int;     // Proposal C: number to put in the next prewrite reply
  var oldOsd: bool;           // Proposal C, mixed versions: served by an OSD without SEQ_APPEND

  // ---------------- Concurrency Manager ----------------
  fun IsCmSynced(): bool {
    if (cfg.enforceIntervalGuard) {
      return syncedInterval == pgInterval && pgInterval > 0;
    }
    return maxTs > 0;
  }

  fun UpdateMaxTs(ts: int) {
    if (cfg.enforceIntervalGuard && syncedInterval != 0 && syncedInterval != pgInterval) {
      syncedInterval = 0;
      maxTs = 0;
    }
    if (ts > maxTs) {
      maxTs = ts;
    }
  }

  // ---------------- record helpers ----------------
  fun Recs(key: int): map[int, tWRec] {
    var empty: map[int, tWRec];
    if (key in writes) {
      return writes[key];
    }
    return empty;
  }

  fun PutRec(key: int, cts: int, rec: tWRec) {
    var m: map[int, tWRec];
    m = Recs(key);
    m[cts] = rec;
    writes[key] = m;
  }

  // Commit timestamps of `key` in descending order (visit_writes_desc).
  fun SortedDesc(key: int): seq[int] {
    var m: map[int, tWRec];
    var ks: seq[int];
    var out: seq[int];
    var used: set[int];
    var i: int;
    var best: int;
    var found: bool;
    m = Recs(key);
    ks = keys(m);
    while (sizeof(out) < sizeof(ks)) {
      found = false;
      best = 0;
      i = 0;
      while (i < sizeof(ks)) {
        if (!(ks[i] in used) && (!found || ks[i] > best)) {
          best = ks[i];
          found = true;
        }
        i = i + 1;
      }
      used += (best);
      out += (sizeof(out), best);
    }
    return out;
  }

  // find_txn_write_record: 0 = none, 1 = committed (cts), 2 = rolled back
  fun FindTxn(key: int, startTs: int): (kind: int, cts: int) {
    var ds: seq[int];
    var m: map[int, tWRec];
    var i: int;
    var cts: int;
    var w: tWRec;
    m = Recs(key);
    ds = SortedDesc(key);
    i = 0;
    while (i < sizeof(ds)) {
      cts = ds[i];
      if (cts < startTs) {
        return (kind = 0, cts = 0);
      }
      w = m[cts];
      if (w.startTs == startTs) {
        if (w.wtype == 3) {
          return (kind = 2, cts = 0);
        }
        return (kind = 1, cts = cts);
      }
      if (cts == startTs && w.overlapped) {
        return (kind = 2, cts = 0);
      }
      i = i + 1;
    }
    return (kind = 0, cts = 0);
  }

  // prewrite_own_trace over every key of the op: how many keys carry the transaction's
  // lock or its commit / rollback record, and what those records say.
  fun OwnTraces(muts: seq[tMut], startTs: int): (n: int, nLock: int, commitTs: int, rolledBack: bool, traced: set[int]) {
    var out: (n: int, nLock: int, commitTs: int, rolledBack: bool, traced: set[int]);
    var i: int;
    var k: int;
    var f: (kind: int, cts: int);
    i = 0;
    while (i < sizeof(muts)) {
      k = muts[i].key;
      i = i + 1;
      if (OwnLockIdx(k, startTs) >= 0) {
        out.n = out.n + 1;
        out.nLock = out.nLock + 1;
        out.traced += (k);
        continue;
      }
      f = FindTxn(k, startTs);
      if (f.kind == 1) {
        out.n = out.n + 1;
        out.commitTs = f.cts;
        out.traced += (k);
      } else if (f.kind == 2) {
        out.n = out.n + 1;
        out.rolledBack = true;
        out.traced += (k);
      }
    }
    return out;
  }

  // Newest data version (PUT / DELETE) with cts <= bound (bound < 0: no bound).
  fun NewestData(key: int, bound: int): (found: bool, cts: int, val: int) {
    var ds: seq[int];
    var m: map[int, tWRec];
    var i: int;
    var w: tWRec;
    m = Recs(key);
    ds = SortedDesc(key);
    i = 0;
    while (i < sizeof(ds)) {
      w = m[ds[i]];
      if ((bound < 0 || ds[i] <= bound) && (w.wtype == 1 || w.wtype == 2)) {
        if (w.wtype == 2) {
          return (found = true, cts = ds[i], val = 0);
        }
        return (found = true, cts = ds[i], val = w.val);
      }
      i = i + 1;
    }
    return (found = false, cts = 0, val = 0);
  }

  // Model invariant behind Proposal A's "raise above base": while the CM is synced,
  // max_ts is at least every commit_ts of every key of this object.
  fun AssertCmCoversCommits() {
    var ks: seq[int];
    var i: int;
    var nd: (found: bool, cts: int, val: int);
    ks = keys(writes);
    i = 0;
    while (i < sizeof(ks)) {
      nd = NewestData(ks[i], -1);
      assert !nd.found || nd.cts <= maxTs,
        format("CM INVARIANT: obj {0} synced with max_ts={1} below committed version {2} of key {3}",
               objId, maxTs, nd.cts, ks[i]);
      i = i + 1;
    }
  }

  // ---------------- lock helpers ----------------
  fun LocksOf(key: int): seq[tLock] {
    var empty: seq[tLock];
    if (key in locks) {
      return locks[key];
    }
    return empty;
  }

  fun OwnLockIdx(key: int, startTs: int): int {
    var ls: seq[tLock];
    var i: int;
    ls = LocksOf(key);
    i = 0;
    while (i < sizeof(ls)) {
      if (ls[i].startTs == startTs) {
        return i;
      }
      i = i + 1;
    }
    return -1;
  }

  fun ForeignLockIdx(key: int, startTs: int): int {
    var ls: seq[tLock];
    var i: int;
    ls = LocksOf(key);
    i = 0;
    while (i < sizeof(ls)) {
      if (ls[i].startTs != startTs) {
        return i;
      }
      i = i + 1;
    }
    return -1;
  }

  fun RemoveLock(key: int, startTs: int) {
    var ls: seq[tLock];
    var idx: int;
    idx = OwnLockIdx(key, startTs);
    if (idx < 0) {
      return;
    }
    ls = locks[key];
    ls -= (idx);
    if (sizeof(ls) == 0) {
      locks -= (key);
    } else {
      locks[key] = ls;
    }
  }

  fun SetLock(key: int, lk: tLock) {
    var ls: seq[tLock];
    var idx: int;
    ls = LocksOf(key);
    idx = OwnLockIdx(key, lk.startTs);
    if (idx >= 0) {
      ls[idx] = lk;
    } else {
      ls += (sizeof(ls), lk);
    }
    locks[key] = ls;
  }

  fun LockBlocksRead(lk: tLock, readTs: int): bool {
    if (lk.lockType == 3) {
      return false;
    }
    if (lk.minCommitTs > 0 && readTs < lk.minCommitTs) {
      return false;
    }
    return lk.startTs <= readTs;
  }

  fun InfoOf(lk: tLock): tLockInfo {
    return (startTs = lk.startTs, primary = lk.primary, useAsync = lk.useAsync);
  }

  fun NoLock(): tLockInfo {
    return (startTs = 0, primary = (obj = 0, key = 0), useAsync = false);
  }

  // ---------------- writes ----------------
  // Writes a data record and tells the specs what the client intended.
  fun WriteData(key: int, cts: int, startTs: int, wtype: int, val: int, ghostKind: int, ghostArg: int) {
    var overlap: bool;
    var m: map[int, tWRec];
    overlap = false;
    m = Recs(key);
    if (cts in m && m[cts].wtype == 3) {
      overlap = true;
    }
    PutRec(key, cts, (startTs = startTs, wtype = wtype, val = val, overlapped = overlap));
    announce eSpecKvVersion, (obj = objId, key = key, cts = cts, startTs = startTs,
                              kind = ghostKind, arg = ghostArg);
  }

  // Applies a committed mutation at commitTs (shared by the 1PC branch and
  // apply_commit_locked_key). lk carries the lock (or, for 1PC, the would-be lock).
  // entries (Proposal C, sequence key's lock only): 0 the sequence key alone, 1 write the
  // entries the lock record carries, 2 commit the entry keys' own locks.
  fun ApplyCommit(key: int, lk: tLock, commitTs: int, entries: int) {
    var overlap: bool;
    var m: map[int, tWRec];
    var fk: int;
    var i: int;
    if (lk.seqCount > 0) {
      // Proposal C: the sequence key takes its new value (an ADD of k for the specs) ...
      WriteData(key, commitTs, lk.startTs, 1, lk.val, 5, lk.seqCount);
      if (oldOsd) {
        // BUG variant (mixed versions): an OSD without SEQ_APPEND reads the lock as a PUT.
      } else if (entries == 1) {
        // ... and the entries are written with it, at the same commit_ts.
        i = 0;
        while (i < lk.seqCount) {
          WriteData(EntryKey(lk.seqFirst + i), commitTs, lk.startTs, 1, EntryVal(lk.startTs, i), 1,
                    EntryVal(lk.startTs, i));
          announce eSpecSeqEntry, (num = lk.seqFirst + i, cts = commitTs, startTs = lk.startTs,
                                   val = EntryVal(lk.startTs, i));
          i = i + 1;
        }
      } else if (entries == 2) {
        CommitEntryLocks(lk, commitTs);
      }
    } else if (lk.isVs) {
      // Proposal B: commit marker under the placeholder + PUT under the final key.
      if (cfg.vsCommitMarker) {
        overlap = false;
        m = Recs(key);
        if (commitTs in m && m[commitTs].wtype == 3) {
          overlap = true;
        }
        PutRec(key, commitTs, (startTs = lk.startTs, wtype = 4, val = 0, overlapped = overlap));
      }
      fk = FinalKey(commitTs, lk.startTs, cfg.vsStartTsInKey);
      WriteData(fk, commitTs, lk.startTs, 1, lk.val, 1, lk.val);
      announce eSpecLogAppend, (startTs = lk.startTs, cts = commitTs, fkey = fk);
    } else if (lk.lockType == 3) {
      overlap = false;
      m = Recs(key);
      if (commitTs in m && m[commitTs].wtype == 3) {
        overlap = true;
      }
      PutRec(key, commitTs, (startTs = lk.startTs, wtype = 4, val = 0, overlapped = overlap));
    } else if (lk.lockType == 2) {
      WriteData(key, commitTs, lk.startTs, 2, 0, 2, 0);
    } else {
      WriteData(key, commitTs, lk.startTs, 1, lk.val, lk.ghostKind, lk.ghostArg);
      if (lk.entryOf > 0) {
        announce eSpecSeqEntry, (num = EntryNum(key), cts = commitTs, startTs = lk.startTs, val = lk.val);
      }
    }
    announce eSpecShardCommit, (startTs = lk.startTs, shardId = objId, commitTs = commitTs, val = lk.val);
  }

  // Proposal C (seqMode 1/2): commit the entry keys' locks of a sequence key's lock.
  fun CommitEntryLocks(lk: tLock, commitTs: int) {
    var i: int;
    var ek: int;
    var idx: int;
    var elk: tLock;
    i = 0;
    while (i < lk.seqCount) {
      ek = EntryKey(lk.seqFirst + i);
      i = i + 1;
      idx = OwnLockIdx(ek, lk.startTs);
      if (idx < 0) {
        continue;
      }
      elk = locks[ek][idx];
      // (c): an entry lock is written by the same prewrite op as the sequence key's lock and
      // never pushed on its own, so its min_commit_ts never exceeds the commit_ts.
      assert elk.minCommitTs <= commitTs,
        format("ENTRY MIN_COMMIT_TS: entry {0} of txn {1} needs {2} > commit_ts {3}",
               EntryNum(ek), lk.startTs, elk.minCommitTs, commitTs);
      RemoveLock(ek, lk.startTs);
      WriteData(ek, commitTs, lk.startTs, 1, elk.val, 1, elk.val);
      announce eSpecSeqEntry, (num = EntryNum(ek), cts = commitTs, startTs = lk.startTs, val = elk.val);
    }
  }

  // do_rollback_key; withEntries (Proposal C, seqMode 1/2): a sequence key's lock takes its
  // entry keys' locks with it (rollback records on them too).
  fun DoRollback(key: int, startTs: int, withEntries: bool): int {
    var idx: int;
    var lk: tLock;
    var i: int;
    var ex: int;
    idx = OwnLockIdx(key, startTs);
    if (withEntries && idx >= 0) {
      lk = locks[key][idx];
      if (lk.seqCount > 0 && FindTxn(key, startTs).kind != 1) {
        i = 0;
        while (i < lk.seqCount) {
          if (OwnLockIdx(EntryKey(lk.seqFirst + i), startTs) >= 0) {
            ex = DoRollbackKey(EntryKey(lk.seqFirst + i), startTs);
          }
          i = i + 1;
        }
      }
    }
    return DoRollbackKey(key, startTs);
  }

  fun DoRollbackKey(key: int, startTs: int): int {
    var f: (kind: int, cts: int);
    var m: map[int, tWRec];
    var at: tWRec;
    f = FindTxn(key, startTs);
    if (f.kind == 1) {
      return f.cts;
    }
    RemoveLock(key, startTs);
    m = Recs(key);
    if (startTs in m) {
      at = m[startTs];
      if (at.wtype == 3 && at.startTs == startTs) {
        announce eSpecTxnRolledBack, (startTs = startTs, shardId = objId);
        return 0;
      }
      if (at.wtype != 3) {
        if (!at.overlapped) {
          at.overlapped = true;
          PutRec(key, startTs, at);
        }
        announce eSpecTxnRolledBack, (startTs = startTs, shardId = objId);
        return 0;
      }
    }
    PutRec(key, startTs, (startTs = startTs, wtype = 3, val = 0, overlapped = false));
    announce eSpecTxnRolledBack, (startTs = startTs, shardId = objId);
    return 0;
  }

  // do_commit_key: (status, cts)
  fun DoCommitKey(key: int, startTs: int, commitTs: int): (status: int, cts: int) {
    var idx: int;
    var lk: tLock;
    var f: (kind: int, cts: int);
    idx = OwnLockIdx(key, startTs);
    if (idx < 0) {
      f = FindTxn(key, startTs);
      if (f.kind == 2) {
        return (status = 8, cts = 0);
      }
      if (f.kind == 1) {
        return (status = 7, cts = f.cts);
      }
      return (status = 9, cts = 0);
    }
    lk = locks[key][idx];
    if (lk.minCommitTs > 0 && commitTs < lk.minCommitTs) {
      return (status = 16, cts = lk.minCommitTs);
    }
    RemoveLock(key, startTs);
    ApplyCommit(key, lk, commitTs, ResolverEntries());
    UpdateMaxTs(commitTs);
    return (status = 0, cts = commitTs);
  }

  // Proposal C: what a resolver's commit of a sequence key's lock does with the entries.
  fun ResolverEntries(): int {
    if (cfg.seqMode == 0) {
      return 1;
    }
    if (cfg.seqMode == 1) {
      return 2;
    }
    return 0;
  }

  fun ClientEntries(): int {
    if (cfg.seqMode == 0) {
      return 1;
    }
    return 2;
  }

  // Proposal C, seqMode 1: an op naming an entry key acts on its sequence key (and so on
  // every entry) instead.
  fun SeqRedirect(key: int, startTs: int): int {
    var idx: int;
    if (cfg.seqMode != 1) {
      return key;
    }
    idx = OwnLockIdx(key, startTs);
    if (idx >= 0 && locks[key][idx].entryOf > 0) {
      return locks[key][idx].entryOf;
    }
    return key;
  }

  // Proposal C: the number an idempotent prewrite answer carries: from the own lock on the
  // sequence key, else from the own commit record (new value - k + 1).
  fun SeqFirstOf(muts: seq[tMut], startTs: int): int {
    var i: int;
    var idx: int;
    var f: (kind: int, cts: int);
    i = 0;
    while (i < sizeof(muts)) {
      if (muts[i].kind == 7) {
        idx = OwnLockIdx(muts[i].key, startTs);
        if (idx >= 0) {
          return locks[muts[i].key][idx].seqFirst;
        }
        f = FindTxn(muts[i].key, startTs);
        if (f.kind == 1) {
          return writes[muts[i].key][f.cts].val - muts[i].val + 1;
        }
      }
      i = i + 1;
    }
    return 0;
  }

  fun ReplyPrewrite(req: tKvPrewriteReq, status: int, minCts: int, cts: int, fellBack: bool,
                    curInterval: int, lockedKey: int, lk: tLockInfo) {
    send req.replyTo, eKvPrewriteReply, (
      obj = objId, status = status, minCommitTs = minCts, commitTs = cts, fellBack = fellBack,
      curInterval = curInterval, lockedKey = lockedKey, lk = lk, seqFirst = replySeqFirst
    );
  }

  // Physical removal of every version of the entries numbered <= upTo.
  fun PurgeEntries(upTo: int): bool {
    var ks: seq[int];
    var i: int;
    var removedAny: bool;
    removedAny = false;
    ks = keys(writes);
    i = 0;
    while (i < sizeof(ks)) {
      if (IsEntryKey(ks[i]) && EntryNum(ks[i]) <= upTo && !(ks[i] in locks)) {
        writes -= (ks[i]);
        removedAny = true;
      }
      i = i + 1;
    }
    return removedAny;
  }

  start state Ready {
    entry (init: (objId: int, cfg: tKvCfg, initExists: bool, initVals: map[int, int])) {
      var ks: seq[int];
      var i: int;
      objId = init.objId;
      cfg = init.cfg;
      objExists = init.initExists;
      pgInterval = 1;
      gcSafePoint = 0;
      if (objExists) {
        syncedInterval = 1;
        maxTs = 5;
      } else {
        syncedInterval = 0;
        maxTs = 0;
      }
      ks = keys(init.initVals);
      i = 0;
      while (i < sizeof(ks)) {
        WriteData(ks[i], 1, 1, 1, init.initVals[ks[i]], 1, init.initVals[ks[i]]);
        i = i + 1;
      }
    }

    on eOsdPeeringEvent do (wipeRam: bool) {
      pgInterval = pgInterval + 1;
      if (cfg.seqOldOsdAfterPeering) {
        oldOsd = true;
      }
      if (wipeRam) {
        syncedInterval = 0;
        maxTs = 0;
      } else {
        // A->B->A primary transfer leaving stale RAM behind.
        maxTs = 5;
      }
    }

    on eKvSyncMaxTs do (req: (replyTo: machine, newMaxTs: int, expectedInterval: int)) {
      if (!objExists) {
        send req.replyTo, eKvSyncMaxTsReply, 11;
        return;
      }
      if (req.expectedInterval > 0 && req.expectedInterval != pgInterval) {
        send req.replyTo, eKvSyncMaxTsReply, 15;
        return;
      }
      if (req.newMaxTs > 0) {
        if (syncedInterval != 0 && syncedInterval != pgInterval) {
          maxTs = 0;
        }
        syncedInterval = pgInterval;
        if (req.newMaxTs > maxTs) {
          maxTs = req.newMaxTs;
        }
      }
      send req.replyTo, eKvSyncMaxTsReply, 0;
    }

    on eKvPrewrite do (req: tKvPrewriteReq) {
      var synced: bool;
      var curMax: int;
      var curIntervalRep: int;
      var i: int;
      var j: int;
      var mut: tMut;
      var oi: int;
      var fi: int;
      var flk: tLock;
      var olk: tLock;
      var f: (kind: int, cts: int);
      var ownLocked: int;
      var ownCommitted: int;
      var ownCts: int;
      var ownLockMaxMin: int;
      var ownAnyNonAsync: bool;
      var ds: seq[int];
      var m: map[int, tWRec];
      var w: tWRec;
      var cts: int;
      var foundRollback: bool;
      var foundOwn: bool;
      var foundWw: bool;
      var stop: bool;
      var calcMin: int;
      var baseRaise: int;
      var nd: (found: bool, cts: int, val: int);
      var results: map[int, int];
      var doAsync: bool;
      var do1pc: bool;
      var fellBack: bool;
      var lk: tLock;
      var effMin: int;
      var lockType: int;
      var isVs: bool;
      var noSecs: seq[tKeyRef];
      var belowFence: bool;
      var refusal: int;
      var tr: (n: int, nLock: int, commitTs: int, rolledBack: bool, traced: set[int]);
      var seqFirsts: map[int, int];
      var ek: int;

      synced = IsCmSynced();
      // Proposal C: an idempotent answer carries the number already taken (0: none).
      replySeqFirst = SeqFirstOf(req.muts, req.startTs);
      if (oldOsd) {
        i = 0;
        while (i < sizeof(req.muts)) {
          if (req.muts[i].kind == 7) {
            // An OSD that does not know SEQ_APPEND rejects the op (-EINVAL).
            ReplyPrewrite(req, 99, 0, 0, false, 0, 0, NoLock());
            return;
          }
          i = i + 1;
        }
      }
      curMax = maxTs;
      // M4 fresh-object guard
      if (!objExists) {
        synced = false;
        curMax = 0;
      }
      objExists = true;
      curIntervalRep = 0;
      if (!synced) {
        curIntervalRep = pgInterval;
      }

      // New rule (deviation from the proposals): a transaction whose start_ts is at or
      // below the GC safe point may have lost its own commit / rollback record here.
      // prewrite_refusal: too old by the clock (18) or at / below the safe point (17).
      refusal = 0;
      if (cfg.prewriteGcFence) {
        if (cfg.fenceAgeFirst) {
          if (req.startTs <= ageFloor) {
            refusal = 18;
          } else if (req.startTs <= gcSafePoint) {
            refusal = 17;
          }
        } else {
          if (req.startTs <= gcSafePoint) {
            refusal = 17;
          } else if (req.startTs <= ageFloor) {
            refusal = 18;
          }
        }
      }
      belowFence = refusal != 0;
      if (belowFence && cfg.gcFencePos == 0) {
        ReplyPrewrite(req, refusal, 0, 0, false, curIntervalRep, 0, NoLock());
        return;
      }
      if (belowFence) {
        // prewrite_own_trace: the transaction's lock, commit or rollback record on removedAny key.
        tr = OwnTraces(req.muts, req.startTs);
        if (tr.n == 0) {
          ReplyPrewrite(req, refusal, 0, 0, false, curIntervalRep, 0, NoLock());
          return;
        }
        if (cfg.gcFencePos == 2) {
          // The traces decide; Phase A's conflict checks presume an op that never ran.
          if (tr.commitTs > 0) {
            if (req.tryOnePc) {
              ReplyPrewrite(req, 6, tr.commitTs, tr.commitTs, false, curIntervalRep, 0, NoLock());
            } else {
              ReplyPrewrite(req, 7, tr.commitTs, tr.commitTs, false, curIntervalRep, 0, NoLock());
            }
            return;
          }
          if (tr.rolledBack) {
            ReplyPrewrite(req, 5, 0, 0, false, curIntervalRep, 0, NoLock());
            return;
          }
          if (tr.nLock < sizeof(req.muts)) {
            ReplyPrewrite(req, 99, 0, 0, false, curIntervalRep, 0, NoLock());
            return;
          }
          // own lock on every key: Phase A returns the idempotent OK below
        }
        if (cfg.gcFencePos == 3) {
          // BUG variant: a key with a trace counts as done; the rest are written.
          i = 0;
          while (i < sizeof(req.muts)) {
            if (req.muts[i].key in tr.traced) {
              req.muts -= (i);
            } else {
              i = i + 1;
            }
          }
          if (sizeof(req.muts) == 0) {
            ReplyPrewrite(req, 7, tr.commitTs, tr.commitTs, false, curIntervalRep, 0, NoLock());
            return;
          }
        }
      }

      // Phase A: validate every mutation.
      ownLocked = 0;
      ownCommitted = 0;
      ownCts = 0;
      ownLockMaxMin = 0;
      ownAnyNonAsync = false;
      i = 0;
      while (i < sizeof(req.muts)) {
        mut = req.muts[i];
        i = i + 1;
        oi = OwnLockIdx(mut.key, req.startTs);
        if (oi >= 0) {
          olk = locks[mut.key][oi];
          ownLocked = ownLocked + 1;
          if (olk.minCommitTs > ownLockMaxMin) {
            ownLockMaxMin = olk.minCommitTs;
          }
          if ((req.useAsync && !olk.useAsync) || req.tryOnePc) {
            ownAnyNonAsync = true;
          }
          if (cfg.seqReassignOnRetry && mut.kind == 7) {
            // BUG variant: the retry numbers its entries after the value its own lock holds.
            olk.seqFirst = olk.val + 1;
            olk.val = olk.val + mut.val;
            SetLock(mut.key, olk);
            replySeqFirst = olk.seqFirst;
          }
          if (cfg.addReapplyOnOwnLock && mut.kind == 5) {
            // BUG variant: the retry recomputes "newest + delta" counting its own lock.
            olk.val = olk.val + mut.val;
            olk.ghostArg = olk.ghostArg;
            SetLock(mut.key, olk);
          }
          continue;
        }
        fi = ForeignLockIdx(mut.key, req.startTs);
        if (fi >= 0) {
          flk = locks[mut.key][fi];
          if (!(cfg.addSharedLocks && mut.kind == 5 && flk.ghostKind == 5) &&
              !(cfg.seqSharedLock && mut.kind == 7 && flk.ghostKind == 7)) {
            f = FindTxn(mut.key, req.startTs);
            if (f.kind == 2) {
              ReplyPrewrite(req, 5, 0, 0, false, curIntervalRep, mut.key, NoLock());
              return;
            }
            if (f.kind == 1) {
              ownCommitted = ownCommitted + 1;
              ownCts = f.cts;
              continue;
            }
            ReplyPrewrite(req, 1, 0, 0, false, curIntervalRep, mut.key, InfoOf(flk));
            return;
          }
        }
        if (mut.kind == 5 && cfg.addSkipWalk) {
          // BUG variant: no write-write conflict to look for, so the walk is skipped.
          continue;
        }
        foundRollback = false;
        foundOwn = false;
        foundWw = false;
        m = Recs(mut.key);
        ds = SortedDesc(mut.key);
        j = 0;
        stop = false;
        while (j < sizeof(ds) && !stop) {
          cts = ds[j];
          j = j + 1;
          if (cts < req.startTs) {
            stop = true;
          } else {
            w = m[cts];
            if (w.wtype == 3 && w.startTs == req.startTs) {
              foundRollback = true;
              stop = true;
            } else if (cts == req.startTs && w.overlapped) {
              foundRollback = true;
              stop = true;
            } else if (w.wtype != 3) {
              if (w.startTs == req.startTs) {
                foundOwn = true;
                ownCts = cts;
                stop = true;
              } else {
                foundWw = true;
              }
            }
          }
        }
        if (foundRollback) {
          ReplyPrewrite(req, 5, 0, 0, false, curIntervalRep, mut.key, NoLock());
          return;
        }
        if (foundOwn) {
          ownCommitted = ownCommitted + 1;
          continue;
        }
        // Proposal A: an ADD key tolerates versions committed after start_ts; so does
        // Proposal C's sequence key.
        if (foundWw && mut.kind != 5 && mut.kind != 7) {
          ReplyPrewrite(req, 2, 0, 0, false, curIntervalRep, mut.key, NoLock());
          return;
        }
      }

      if (ownCommitted == sizeof(req.muts) && ownCts > 0) {
        if (req.tryOnePc) {
          ReplyPrewrite(req, 6, ownCts, ownCts, false, curIntervalRep, 0, NoLock());
        } else {
          ReplyPrewrite(req, 7, ownCts, ownCts, false, curIntervalRep, 0, NoLock());
        }
        return;
      }
      if (ownCommitted > 0) {
        ReplyPrewrite(req, 7, ownCts, ownCts, false, curIntervalRep, 0, NoLock());
        return;
      }
      if (ownLocked == sizeof(req.muts)) {
        ReplyPrewrite(req, 0, ownLockMaxMin, 0, ownAnyNonAsync, curIntervalRep, 0, NoLock());
        return;
      }
      if (ownLocked > 0) {
        ReplyPrewrite(req, 99, 0, 0, false, curIntervalRep, 0, NoLock());
        return;
      }

      // Backstop: a refused transaction with a trace returned above; nothing below the
      // fence may reach the write phase (the BUG variant 3 has no backstop).
      if (belowFence && cfg.gcFencePos != 3) {
        ReplyPrewrite(req, 17, 0, 0, false, curIntervalRep, 0, NoLock());
        return;
      }

      // Proposal A: turn each ADD into the PUT of base + delta.
      baseRaise = 0;
      i = 0;
      while (i < sizeof(req.muts)) {
        mut = req.muts[i];
        i = i + 1;
        if (mut.kind == 5) {
          if (cfg.addBaseNewest) {
            nd = NewestData(mut.key, -1);
          } else {
            nd = NewestData(mut.key, req.startTs);
          }
          results[mut.key] = nd.val + mut.val;
          if (cfg.addRaiseMinCommit && nd.found && nd.cts + 1 > baseRaise) {
            baseRaise = nd.cts + 1;
          }
        } else if (mut.kind == 7) {
          // Proposal C: the OSD numbers the entries after the newest sequence value.
          if (cfg.seqBaseAtStart) {
            nd = NewestData(mut.key, req.startTs);
          } else {
            nd = NewestData(mut.key, -1);
          }
          results[mut.key] = nd.val + mut.val;
          seqFirsts[mut.key] = nd.val + 1;
          if (cfg.addRaiseMinCommit && nd.found && nd.cts + 1 > baseRaise) {
            baseRaise = nd.cts + 1;
          }
          if (cfg.seqMode >= 1) {
            // entry keys get locks of their own: one left on a reused number blocks
            j = 0;
            while (j < mut.val) {
              ek = EntryKey(nd.val + 1 + j);
              fi = ForeignLockIdx(ek, req.startTs);
              if (fi >= 0) {
                ReplyPrewrite(req, 1, 0, 0, false, curIntervalRep, ek, InfoOf(locks[ek][fi]));
                return;
              }
              j = j + 1;
            }
          }
        }
      }

      // Phase B: min_commit_ts from the Concurrency Manager.
      calcMin = req.startTs + 1;
      if (req.minCommitTs > calcMin) {
        calcMin = req.minCommitTs;
      }
      if (curMax + 1 > calcMin) {
        calcMin = curMax + 1;
      }
      if (baseRaise > calcMin) {
        calcMin = baseRaise;
      }
      doAsync = req.useAsync;
      do1pc = req.tryOnePc;
      fellBack = false;
      if ((doAsync || do1pc) && !synced) {
        doAsync = false;
        do1pc = false;
        fellBack = true;
      }
      if (do1pc && req.refuseBound && req.maxCommitTs > 0 && calcMin > req.maxCommitTs) {
        // Refused instead of falling back: nothing written, no results.
        replySeqFirst = 0;
        ReplyPrewrite(req, 27, 0, 0, false, curIntervalRep, 0, NoLock());
        return;
      }
      if ((doAsync || do1pc) && (req.maxCommitTs == 0 || calcMin > req.maxCommitTs)) {
        doAsync = false;
        do1pc = false;
        fellBack = true;
      }
      if ((doAsync || do1pc) && cfg.enforceIntervalGuard) {
        AssertCmCoversCommits();
      }

      // Phase C: 1PC commit or locks.
      if (do1pc) {
        i = 0;
        while (i < sizeof(req.muts)) {
          mut = req.muts[i];
          i = i + 1;
          lk = (startTs = req.startTs, primary = req.primary, useAsync = false, minCommitTs = 0,
                lockType = 1, val = mut.val, isVs = (mut.kind == 6), secondaries = noSecs,
                ghostKind = mut.kind, ghostArg = mut.val, seqFirst = 0, seqCount = 0, entryOf = 0);
          if (mut.kind == 2) {
            lk.lockType = 2;
          } else if (mut.kind == 5) {
            lk.val = results[mut.key];
          } else if (mut.kind == 7) {
            lk.val = results[mut.key];
            lk.seqFirst = seqFirsts[mut.key];
            lk.seqCount = mut.val;
            replySeqFirst = lk.seqFirst;
          }
          ApplyCommit(mut.key, lk, calcMin, 1);
        }
        UpdateMaxTs(calcMin);
        ReplyPrewrite(req, 6, calcMin, calcMin, false, curIntervalRep, 0, NoLock());
        return;
      }

      if (doAsync) {
        effMin = calcMin;
      } else {
        effMin = req.startTs + 1;
        if (req.minCommitTs > effMin) {
          effMin = req.minCommitTs;
        }
        if (baseRaise > effMin) {
          effMin = baseRaise;
        }
      }
      i = 0;
      while (i < sizeof(req.muts)) {
        mut = req.muts[i];
        i = i + 1;
        lockType = 1;
        isVs = false;
        if (mut.kind == 2) {
          lockType = 2;
        } else if (mut.kind == 6) {
          isVs = true;
          if (cfg.vsBlockingLockType) {
            lockType = 6;
          } else {
            lockType = 3;
          }
        }
        lk = (startTs = req.startTs, primary = req.primary, useAsync = doAsync, minCommitTs = effMin,
              lockType = lockType, val = mut.val, isVs = isVs, secondaries = noSecs,
              ghostKind = mut.kind, ghostArg = mut.val, seqFirst = 0, seqCount = 0, entryOf = 0);
        if (mut.kind == 5) {
          lk.val = results[mut.key];
        } else if (mut.kind == 7) {
          lk.val = results[mut.key];
          lk.seqFirst = seqFirsts[mut.key];
          lk.seqCount = mut.val;
          replySeqFirst = lk.seqFirst;
          if (cfg.seqMode >= 1) {
            j = 0;
            while (j < mut.val) {
              SetLock(EntryKey(lk.seqFirst + j),
                      (startTs = req.startTs, primary = req.primary, useAsync = doAsync,
                       minCommitTs = effMin, lockType = 1, val = EntryVal(req.startTs, j), isVs = false,
                       secondaries = noSecs, ghostKind = 1, ghostArg = EntryVal(req.startTs, j),
                       seqFirst = 0, seqCount = 0, entryOf = mut.key));
              j = j + 1;
            }
          }
        }
        if (doAsync && mut.key == req.primary.key && objId == req.primary.obj) {
          lk.secondaries = req.secondaries;
        }
        SetLock(mut.key, lk);
      }
      if (doAsync) {
        UpdateMaxTs(calcMin);
      }
      ReplyPrewrite(req, 0, effMin, 0, fellBack, curIntervalRep, 0, NoLock());
    }

    on eKvCommit do (req: (replyTo: machine, startTs: int, commitTs: int, keyList: seq[int])) {
      var i: int;
      var k: int;
      var idx: int;
      var f: (kind: int, cts: int);
      var eff: int;
      var observed: int;
      var lockedKeys: seq[int];
      var lks: seq[tLock];
      var maxReq: int;
      eff = req.commitTs;
      observed = 0;
      i = 0;
      while (i < sizeof(req.keyList)) {
        k = req.keyList[i];
        i = i + 1;
        idx = OwnLockIdx(k, req.startTs);
        if (idx >= 0) {
          lockedKeys += (sizeof(lockedKeys), k);
          lks += (sizeof(lks), locks[k][idx]);
          continue;
        }
        f = FindTxn(k, req.startTs);
        if (f.kind == 1) {
          assert observed == 0 || observed == f.cts,
            format("txn {0} committed at two commit_ts on obj {1}", req.startTs, objId);
          observed = f.cts;
          eff = f.cts;
          continue;
        }
        if (f.kind == 2) {
          send req.replyTo, eKvCommitReply, (obj = objId, status = 8, commitTs = 0);
        } else {
          send req.replyTo, eKvCommitReply, (obj = objId, status = 9, commitTs = 0);
        }
        return;
      }
      maxReq = 0;
      i = 0;
      while (i < sizeof(lks)) {
        if (lks[i].minCommitTs > eff && lks[i].minCommitTs > maxReq) {
          maxReq = lks[i].minCommitTs;
        }
        i = i + 1;
      }
      if (maxReq > 0) {
        send req.replyTo, eKvCommitReply, (obj = objId, status = 16, commitTs = maxReq);
        return;
      }
      i = 0;
      while (i < sizeof(lks)) {
        RemoveLock(lockedKeys[i], req.startTs);
        ApplyCommit(lockedKeys[i], lks[i], eff, ClientEntries());
        i = i + 1;
      }
      if (sizeof(lks) > 0) {
        UpdateMaxTs(eff);
        send req.replyTo, eKvCommitReply, (obj = objId, status = 0, commitTs = eff);
      } else {
        send req.replyTo, eKvCommitReply, (obj = objId, status = 7, commitTs = eff);
      }
    }

    on eKvRollback do (req: (replyTo: machine, startTs: int, keyList: seq[int])) {
      var i: int;
      var f: (kind: int, cts: int);
      var ex: int;
      i = 0;
      while (i < sizeof(req.keyList)) {
        f = FindTxn(req.keyList[i], req.startTs);
        if (f.kind == 1) {
          send req.replyTo, eKvRollbackReply, (obj = objId, status = 7, existingCts = f.cts);
          return;
        }
        i = i + 1;
      }
      i = 0;
      while (i < sizeof(req.keyList)) {
        ex = DoRollback(req.keyList[i], req.startTs, cfg.seqMode >= 1);
        i = i + 1;
      }
      send req.replyTo, eKvRollbackReply, (obj = objId, status = 0, existingCts = 0);
    }

    on eKvGet do (req: (replyTo: machine, readTs: int, key: int)) {
      var ls: seq[tLock];
      var i: int;
      var nd: (found: bool, cts: int, val: int);
      if (!objExists) {
        // -ENOENT short-circuit: no class call, no max_ts update.
        announce eSpecKvRead, (obj = objId, key = req.key, readTs = req.readTs, val = 0);
        send req.replyTo, eKvGetReply, (obj = objId, status = 11, val = 0, lockedKey = 0, lk = NoLock());
        return;
      }
      if (req.readTs < gcSafePoint) {
        // read_refusal: GC may have removed versions this read would need
        send req.replyTo, eKvGetReply, (obj = objId, status = 17, val = 0, lockedKey = 0, lk = NoLock());
        return;
      }
      if (cfg.updateMaxTsOnRead) {
        UpdateMaxTs(req.readTs);
      }
      ls = LocksOf(req.key);
      i = 0;
      while (i < sizeof(ls)) {
        if (LockBlocksRead(ls[i], req.readTs)) {
          send req.replyTo, eKvGetReply, (obj = objId, status = 1, val = 0, lockedKey = req.key,
                                          lk = InfoOf(ls[i]));
          return;
        }
        i = i + 1;
      }
      nd = NewestData(req.key, req.readTs);
      announce eSpecKvRead, (obj = objId, key = req.key, readTs = req.readTs, val = nd.val);
      if (nd.found) {
        send req.replyTo, eKvGetReply, (obj = objId, status = 10, val = nd.val, lockedKey = 0, lk = NoLock());
      } else {
        send req.replyTo, eKvGetReply, (obj = objId, status = 11, val = 0, lockedKey = 0, lk = NoLock());
      }
    }

    // Proposal C: the entries numbered in (fromNum, toNum] visible at readTs. No lock check:
    // the caller read the sequence key at readTs first (see README).
    on eKvSeqRange do (req: (replyTo: machine, readTs: int, fromNum: int, toNum: int)) {
      var items: map[int, int];
      var n: int;
      var nd: (found: bool, cts: int, val: int);
      if (req.readTs < gcSafePoint) {
        // read_refusal: below the safe point history may be gone
        send req.replyTo, eKvSeqRangeReply, (obj = objId, status = 17, items = items);
        return;
      }
      if (cfg.updateMaxTsOnRead) {
        UpdateMaxTs(req.readTs);
      }
      n = req.fromNum + 1;
      while (n <= req.toNum) {
        nd = NewestData(EntryKey(n), req.readTs);
        if (nd.found && writes[EntryKey(n)][nd.cts].wtype == 1) {
          items[n] = nd.val;
        }
        n = n + 1;
      }
      send req.replyTo, eKvSeqRangeReply, (obj = objId, status = 0, items = items);
    }

    on eKvEntryScan do (req: (replyTo: machine, readTs: int, maxNum: int)) {
      var vals: seq[int];
      var ks: seq[int];
      var ls: seq[tLock];
      var i: int;
      var j: int;
      var nd: (found: bool, cts: int, val: int);
      if (req.readTs < gcSafePoint) {
        send req.replyTo, eKvEntryScanReply, (obj = objId, status = 17, vals = vals, lockedKey = 0, lk = NoLock());
        return;
      }
      if (cfg.updateMaxTsOnRead) {
        UpdateMaxTs(req.readTs);
      }
      // pass 1: every lock on a key of the entry prefix
      ks = keys(locks);
      i = 0;
      while (i < sizeof(ks)) {
        if (IsEntryKey(ks[i])) {
          ls = locks[ks[i]];
          j = 0;
          while (j < sizeof(ls)) {
            if (LockBlocksRead(ls[j], req.readTs)) {
              send req.replyTo, eKvEntryScanReply, (obj = objId, status = 1, vals = vals, lockedKey = ks[i],
                                                    lk = InfoOf(ls[j]));
              return;
            }
            j = j + 1;
          }
        }
        i = i + 1;
      }
      // pass 2: the entries' values at readTs, each one a served read for the specs
      i = 1;
      while (i <= req.maxNum) {
        nd = NewestData(EntryKey(i), req.readTs);
        vals += (sizeof(vals), nd.val);
        announce eSpecKvRead, (obj = objId, key = EntryKey(i), readTs = req.readTs, val = nd.val);
        i = i + 1;
      }
      send req.replyTo, eKvEntryScanReply, (obj = objId, status = 0, vals = vals, lockedKey = 0, lk = NoLock());
    }

    on eKvSeqPurge do (req: (replyTo: machine, upTo: int)) {
      var removedAny: bool;
      removedAny = PurgeEntries(req.upTo);
      send req.replyTo, eKvSeqPurgeReply, 0;
    }

    on eKvScan do (req: (replyTo: machine, readTs: int, startAfter: int)) {
      var lkeys: seq[int];
      var wkeys: seq[int];
      var ls: seq[tLock];
      var i: int;
      var j: int;
      var k: int;
      var inScope: bool;
      var items: seq[int];
      var nd: (found: bool, cts: int, val: int);
      var m: map[int, tWRec];
      if (!objExists) {
        announce eSpecLogScan, (readTs = req.readTs, startAfter = req.startAfter, fkeys = items);
        send req.replyTo, eKvScanReply, (obj = objId, status = 0, items = items, lockedKey = 0, lk = NoLock());
        return;
      }
      if (cfg.updateMaxTsOnRead) {
        UpdateMaxTs(req.readTs);
      }
      // Pass 1: every lock on a key with the scanned prefix.
      lkeys = keys(locks);
      i = 0;
      while (i < sizeof(lkeys)) {
        k = lkeys[i];
        i = i + 1;
        if (cfg.vsLockScope == 1) {
          inScope = IsFinalKey(k);
        } else if (cfg.vsLockScope == 2) {
          inScope = IsLogKey(k) && k > req.startAfter;
        } else {
          inScope = IsLogKey(k);
        }
        if (inScope) {
          ls = locks[k];
          j = 0;
          while (j < sizeof(ls)) {
            if (LockBlocksRead(ls[j], req.readTs)) {
              send req.replyTo, eKvScanReply, (obj = objId, status = 1, items = items, lockedKey = k,
                                               lk = InfoOf(ls[j]));
              return;
            }
            j = j + 1;
          }
        }
      }
      // Pass 2: directory entries after startAfter.
      wkeys = keys(writes);
      i = 0;
      while (i < sizeof(wkeys)) {
        k = wkeys[i];
        i = i + 1;
        if (IsLogKey(k) && k > req.startAfter) {
          nd = NewestData(k, req.readTs);
          m = writes[k];
          if (nd.found && m[nd.cts].wtype == 1) {
            items += (sizeof(items), k);
          }
        }
      }
      announce eSpecLogScan, (readTs = req.readTs, startAfter = req.startAfter, fkeys = items);
      send req.replyTo, eKvScanReply, (obj = objId, status = 0, items = items, lockedKey = 0, lk = NoLock());
    }

    on eKvCheckTxnStatus do (req: (
      replyTo: machine, key: int, startTs: int, callerTs: int, fallback2pc: bool, expired: bool
    )) {
      var idx: int;
      var lk: tLock;
      var treat2pc: bool;
      var ex: int;
      var f: (kind: int, cts: int);
      var noSecs: seq[tKeyRef];
      idx = OwnLockIdx(req.key, req.startTs);
      if (idx >= 0) {
        lk = locks[req.key][idx];
        treat2pc = !lk.useAsync || req.fallback2pc;
        if (req.expired && treat2pc) {
          ex = DoRollback(req.key, req.startTs, cfg.seqMode == 1);
          if (ex > 0) {
            send req.replyTo, eKvCheckTxnStatusReply, (status = 12, commitTs = ex, minCommitTs = 0,
                                                        asyncLock = false, secondaries = noSecs);
          } else {
            send req.replyTo, eKvCheckTxnStatusReply, (status = 8, commitTs = 0, minCommitTs = 0,
                                                        asyncLock = false, secondaries = noSecs);
          }
          return;
        }
        if (treat2pc && req.callerTs > 0 && lk.minCommitTs < req.callerTs + 1) {
          lk.minCommitTs = req.callerTs + 1;
        }
        if (req.fallback2pc && lk.useAsync) {
          lk.useAsync = false;
        }
        SetLock(req.key, lk);
        send req.replyTo, eKvCheckTxnStatusReply, (status = 1, commitTs = 0, minCommitTs = lk.minCommitTs,
                                                    asyncLock = !treat2pc, secondaries = lk.secondaries);
        return;
      }
      f = FindTxn(req.key, req.startTs);
      if (f.kind == 1) {
        send req.replyTo, eKvCheckTxnStatusReply, (status = 12, commitTs = f.cts, minCommitTs = 0,
                                                    asyncLock = false, secondaries = noSecs);
        return;
      }
      if (f.kind == 2) {
        send req.replyTo, eKvCheckTxnStatusReply, (status = 8, commitTs = 0, minCommitTs = 0,
                                                    asyncLock = false, secondaries = noSecs);
        return;
      }
      if (req.startTs <= gcSafePoint) {
        send req.replyTo, eKvCheckTxnStatusReply, (status = 17, commitTs = 0, minCommitTs = 0,
                                                    asyncLock = false, secondaries = noSecs);
        return;
      }
      ex = DoRollback(req.key, req.startTs, cfg.seqMode == 1);
      send req.replyTo, eKvCheckTxnStatusReply, (status = 8, commitTs = 0, minCommitTs = 0,
                                                  asyncLock = false, secondaries = noSecs);
    }

    on eKvCheckSecondary do (req: (replyTo: machine, key: int, startTs: int)) {
      var idx: int;
      var lk: tLock;
      var f: (kind: int, cts: int);
      var ex: int;
      idx = OwnLockIdx(req.key, req.startTs);
      if (idx >= 0) {
        lk = locks[req.key][idx];
        if (!lk.useAsync) {
          send req.replyTo, eKvCheckSecondaryReply, (status = 14, commitTs = 0, minCommitTs = 0);
          return;
        }
        send req.replyTo, eKvCheckSecondaryReply, (status = 1, commitTs = 0, minCommitTs = lk.minCommitTs);
        return;
      }
      f = FindTxn(req.key, req.startTs);
      if (f.kind == 1) {
        send req.replyTo, eKvCheckSecondaryReply, (status = 12, commitTs = f.cts, minCommitTs = 0);
        return;
      }
      if (f.kind == 2) {
        send req.replyTo, eKvCheckSecondaryReply, (status = 8, commitTs = 0, minCommitTs = 0);
        return;
      }
      if (req.startTs <= gcSafePoint) {
        send req.replyTo, eKvCheckSecondaryReply, (status = 17, commitTs = 0, minCommitTs = 0);
        return;
      }
      ex = DoRollback(req.key, req.startTs, cfg.seqMode == 1);
      send req.replyTo, eKvCheckSecondaryReply, (status = 13, commitTs = 0, minCommitTs = 0);
    }

    on eKvResolveLock do (req: (replyTo: machine, key: int, startTs: int, commitTs: int)) {
      var res: (status: int, cts: int);
      var ex: int;
      var k: int;
      k = SeqRedirect(req.key, req.startTs);
      if (req.commitTs > 0) {
        res = DoCommitKey(k, req.startTs, req.commitTs);
        send req.replyTo, eKvResolveLockReply, (status = res.status, existingCts = res.cts);
        return;
      }
      ex = DoRollback(k, req.startTs, cfg.seqMode == 1);
      if (ex > 0) {
        send req.replyTo, eKvResolveLockReply, (status = 7, existingCts = ex);
      } else {
        send req.replyTo, eKvResolveLockReply, (status = 0, existingCts = 0);
      }
    }

    // cls_percolator_gc on every key, preceded by scan_locks' cm_update_max_ts(safe_point).
    on eKvAgeFloor do (req: (replyTo: machine, floor: int)) {
      if (req.floor > ageFloor) {
        ageFloor = req.floor;
      }
      send req.replyTo, eKvAgeFloorReply, 0;
    }

    on eKvScanLocks do (req: (replyTo: machine, maxStartTs: int)) {
      var found: seq[(key: int, lk: tLockInfo)];
      var ks: seq[int];
      var ls: seq[tLock];
      var i: int;
      var j: int;
      ks = keys(locks);
      i = 0;
      while (i < sizeof(ks)) {
        ls = locks[ks[i]];
        j = 0;
        while (j < sizeof(ls)) {
          if (ls[j].startTs <= req.maxStartTs) {
            found += (sizeof(found), (key = ks[i], lk = InfoOf(ls[j])));
          }
          j = j + 1;
        }
        i = i + 1;
      }
      send req.replyTo, eKvScanLocksReply, (obj = objId, found = found);
    }

    on eKvGc do (req: (replyTo: machine, safePoint: int)) {
      var ks: seq[int];
      var ls: seq[tLock];
      var i: int;
      var j: int;
      var k: int;
      var skip: bool;
      var ds: seq[int];
      var m: map[int, tWRec];
      var w: tWRec;
      var sawData: bool;
      var removed: bool;
      var anyRemoved: bool;
      var nd: (found: bool, cts: int, val: int);
      UpdateMaxTs(req.safePoint);
      anyRemoved = false;
      ks = keys(writes);
      i = 0;
      while (i < sizeof(ks)) {
        k = ks[i];
        i = i + 1;
        skip = false;
        ls = LocksOf(k);
        j = 0;
        while (j < sizeof(ls)) {
          if (ls[j].startTs <= req.safePoint) {
            skip = true;
          }
          j = j + 1;
        }
        if (!skip) {
          m = writes[k];
          ds = SortedDesc(k);
          sawData = false;
          j = 0;
          while (j < sizeof(ds)) {
            if (ds[j] <= req.safePoint) {
              w = m[ds[j]];
              removed = true;
              if (!sawData && (w.wtype == 1 || w.wtype == 2)) {
                sawData = true;
                // keep the newest PUT at/below the safe point; a terminal DELETE goes
                removed = (w.wtype == 2);
              }
              if (removed) {
                m -= (ds[j]);
                anyRemoved = true;
              }
            }
            j = j + 1;
          }
          if (sizeof(m) == 0) {
            writes -= (k);
          } else {
            writes[k] = m;
          }
        }
      }
      // Proposal C: entries at or below the trim point visible at the safe point go for good.
      nd = NewestData(TrimKey(), req.safePoint);
      if (nd.found && nd.val > 0 && PurgeEntries(nd.val)) {
        anyRemoved = true;
      }
      if (anyRemoved && req.safePoint > gcSafePoint) {
        gcSafePoint = req.safePoint;
      }
      send req.replyTo, eKvGcReply, 0;
    }
  }
}
