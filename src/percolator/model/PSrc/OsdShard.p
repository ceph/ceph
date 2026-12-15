// RADOS OSD Object Shard implementing cls_percolator MVCC + Concurrency Manager.
// Models:
//   - Lock record (primary/secondary, async commit metadata, min_commit_ts)
//   - MVCC Write log (PUT, ROLLBACK, Overlapped Rollback flag)
//   - Peering-interval-tagged Concurrency Manager (pgInterval, syncedInterval, maxTs)
//   - Fresh-object -ENOENT short-circuit (does not update maxTs until object exists)

machine OsdShard {
  var shardId: int;
  var cfg: tPercolatorCfg;
  var objExists: bool;
  var pgInterval: int;
  var syncedInterval: int;
  var maxTs: int;

  var hasLock: bool;
  var lockStartTs: int;
  var lockPrimaryShard: int;
  var lockUseAsync: bool;
  var lockMinCommitTs: int;
  var lockVal: int;

  var writes: map[int, tWriteRec];

  fun IsCmSynced(): bool {
    if (cfg.enforceIntervalGuard) {
      return syncedInterval == pgInterval && pgInterval > 0;
    } else {
      // Buggy naive check: treats any maxTs > 0 (e.g. from stale RAM or reads) as synced!
      return maxTs > 0;
    }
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

  fun FindTxnCommitTs(startTs: int): int {
    var cts: int;
    var w: tWriteRec;
    var ks: seq[int];
    var i: int;
    ks = keys(writes);
    i = 0;
    while (i < sizeof(ks)) {
      cts = ks[i];
      w = writes[cts];
      if (w.writeType == 1 && w.startTs == startTs) {
        return cts;
      }
      i = i + 1;
    }
    return 0;
  }

  fun IsTxnRolledBack(startTs: int): bool {
    var w: tWriteRec;
    if (startTs in writes) {
      w = writes[startTs];
      if (w.writeType == 3 && w.startTs == startTs) {
        return true;
      }
      if (w.overlappedRollback) {
        return true;
      }
    }
    return false;
  }

  fun HasWriteConflict(startTs: int): bool {
    var cts: int;
    var w: tWriteRec;
    var ks: seq[int];
    var i: int;
    ks = keys(writes);
    i = 0;
    while (i < sizeof(ks)) {
      cts = ks[i];
      w = writes[cts];
      if (cts >= startTs && w.writeType == 1 && w.startTs != startTs) {
        return true;
      }
      i = i + 1;
    }
    return false;
  }

  fun DoRollback(startTs: int): int {
    var existingCts: int;
    var atTs: tWriteRec;
    existingCts = FindTxnCommitTs(startTs);
    if (existingCts > 0) {
      return existingCts;
    }
    if (hasLock && lockStartTs == startTs) {
      hasLock = false;
      lockStartTs = 0;
    }
    if (!cfg.writeRollbackTombstone) {
      announce eSpecTxnRolledBack, (startTs = startTs, shardId = shardId);
      return 0;
    }
    if (startTs in writes) {
      atTs = writes[startTs];
      if (atTs.writeType == 1) {
        if (cfg.protectOverlappedRollback) {
          writes[startTs] = (
            startTs = atTs.startTs,
            writeType = atTs.writeType,
            val = atTs.val,
            overlappedRollback = true
          );
          announce eSpecTxnRolledBack, (startTs = startTs, shardId = shardId);
          return 0;
        }
        // Buggy variant: overwrites committed WriteRecord at commit_ts == start_ts!
      }
    }
    writes[startTs] = (
      startTs = startTs,
      writeType = 3,
      val = 0,
      overlappedRollback = false
    );
    announce eSpecTxnRolledBack, (startTs = startTs, shardId = shardId);
    return 0;
  }

  fun DoCommit(startTs: int, commitTs: int): (status: int, cts: int) {
    var existingCts: int;
    var overlap: bool;
    var ex: tWriteRec;
    if (!hasLock || lockStartTs != startTs) {
      if (IsTxnRolledBack(startTs)) {
        return (status = 8, cts = 0);
      }
      existingCts = FindTxnCommitTs(startTs);
      if (existingCts > 0) {
        return (status = 7, cts = existingCts);
      }
      return (status = 9, cts = 0);
    }
    overlap = false;
    if (commitTs in writes) {
      ex = writes[commitTs];
      if (ex.writeType == 3) {
        overlap = true;
      }
    }
    hasLock = false;
    lockStartTs = 0;
    writes[commitTs] = (
      startTs = startTs,
      writeType = 1,
      val = lockVal,
      overlappedRollback = overlap
    );
    UpdateMaxTs(commitTs);
    announce eSpecShardCommit, (startTs = startTs, shardId = shardId, commitTs = commitTs, val = lockVal);
    return (status = 0, cts = commitTs);
  }

  start state Ready {
    entry (init: (shardId: int, cfg: tPercolatorCfg, initExists: bool, initVal: int, initSynced: bool)) {
      shardId = init.shardId;
      cfg = init.cfg;
      objExists = init.initExists;
      pgInterval = 1;
      hasLock = false;
      lockStartTs = 0;
      lockPrimaryShard = 0;
      lockUseAsync = false;
      lockMinCommitTs = 0;
      lockVal = 0;
      if (init.initExists) {
        writes[1] = (startTs = 1, writeType = 1, val = init.initVal, overlappedRollback = false);
        if (init.initSynced) {
          syncedInterval = 1;
          maxTs = 5;
        } else {
          syncedInterval = 0;
          maxTs = 0;
        }
      } else {
        syncedInterval = 0;
        maxTs = 0;
      }
    }

    on eOsdPeeringEvent do (wipeRam: bool) {
      pgInterval = pgInterval + 1;
      if (wipeRam) {
        syncedInterval = 0;
        maxTs = 0;
      } else {
        // M2 A->B->A primary transfer: PG briefly moved to Primary B (which served a read
        // without updating A's RAM), then moved back to A with stale RAM maxTs=5!
        // In the fixed model, pgInterval != syncedInterval forces 2PC until re-synced.
        maxTs = 5;
      }
    }

    on eSyncMaxTs do (req: (replyTo: machine, newMaxTs: int, expectedInterval: int)) {
      if (!objExists) {
        send req.replyTo, eSyncMaxTsReply, (shardId = shardId, status = 11, curInterval = pgInterval);
        return;
      }
      if (req.expectedInterval > 0 && req.expectedInterval != pgInterval) {
        send req.replyTo, eSyncMaxTsReply, (shardId = shardId, status = 15, curInterval = pgInterval);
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
      send req.replyTo, eSyncMaxTsReply, (shardId = shardId, status = 0, curInterval = pgInterval);
    }

    on ePrewrite do (req: (
      replyTo: machine,
      startTs: int,
      primaryShard: int,
      val: int,
      useAsync: bool,
      tryOnePc: bool,
      minCommitTs: int,
      maxCommitTs: int
    )) {
      var existingCts: int;
      var idemSt: int;
      var calcMin: int;
      var doAsync: bool;
      var do1pc: bool;
      var fellBack: bool;
      var overlap: bool;
      var ex: tWriteRec;
      objExists = true;

      if (hasLock) {
        if (lockStartTs == req.startTs) {
          send req.replyTo, ePrewriteReply, (
            shardId = shardId,
            status = 0,
            minCommitTs = lockMinCommitTs,
            commitTs = 0,
            fellBack2pc = !lockUseAsync && (req.useAsync || req.tryOnePc),
            lockStartTs = 0,
            lockPrimaryShard = 0,
            lockUseAsync = false,
            curInterval = pgInterval
          );
          return;
        }
        send req.replyTo, ePrewriteReply, (
          shardId = shardId,
          status = 1,
          minCommitTs = 0,
          commitTs = 0,
          fellBack2pc = false,
          lockStartTs = lockStartTs,
          lockPrimaryShard = lockPrimaryShard,
          lockUseAsync = lockUseAsync,
          curInterval = pgInterval
        );
        return;
      }

      if (IsTxnRolledBack(req.startTs)) {
        send req.replyTo, ePrewriteReply, (
          shardId = shardId, status = 5, minCommitTs = 0, commitTs = 0,
          fellBack2pc = false, lockStartTs = 0, lockPrimaryShard = 0,
          lockUseAsync = false, curInterval = pgInterval
        );
        return;
      }

      existingCts = FindTxnCommitTs(req.startTs);
      if (existingCts > 0) {
        if (req.tryOnePc) {
          idemSt = 6;
        } else {
          idemSt = 7;
        }
        send req.replyTo, ePrewriteReply, (
          shardId = shardId,
          status = idemSt,
          minCommitTs = existingCts,
          commitTs = existingCts,
          fellBack2pc = false,
          lockStartTs = 0,
          lockPrimaryShard = 0,
          lockUseAsync = false,
          curInterval = pgInterval
        );
        return;
      }

      if (HasWriteConflict(req.startTs)) {
        send req.replyTo, ePrewriteReply, (
          shardId = shardId, status = 2, minCommitTs = 0, commitTs = 0,
          fellBack2pc = false, lockStartTs = 0, lockPrimaryShard = 0,
          lockUseAsync = false, curInterval = pgInterval
        );
        return;
      }

      calcMin = req.startTs + 1;
      if (req.minCommitTs > calcMin) {
        calcMin = req.minCommitTs;
      }
      if (maxTs + 1 > calcMin) {
        calcMin = maxTs + 1;
      }

      doAsync = req.useAsync;
      do1pc = req.tryOnePc;
      fellBack = false;

      if ((doAsync || do1pc) && !IsCmSynced()) {
        doAsync = false;
        do1pc = false;
        fellBack = true;
      }

      if ((doAsync || do1pc) && cfg.enforceMaxCommitTsBound &&
          (req.maxCommitTs == 0 || calcMin > req.maxCommitTs)) {
        doAsync = false;
        do1pc = false;
        fellBack = true;
      }

      if (do1pc) {
        overlap = false;
        if (calcMin in writes) {
          ex = writes[calcMin];
          if (ex.writeType == 3) {
            overlap = true;
          }
        }
        writes[calcMin] = (
          startTs = req.startTs,
          writeType = 1,
          val = req.val,
          overlappedRollback = overlap
        );
        UpdateMaxTs(calcMin);
        announce eSpecShardCommit, (startTs = req.startTs, shardId = shardId, commitTs = calcMin, val = req.val);
        send req.replyTo, ePrewriteReply, (
          shardId = shardId, status = 6, minCommitTs = calcMin, commitTs = calcMin,
          fellBack2pc = false, lockStartTs = 0, lockPrimaryShard = 0,
          lockUseAsync = false, curInterval = pgInterval
        );
        return;
      }

      hasLock = true;
      lockStartTs = req.startTs;
      lockPrimaryShard = req.primaryShard;
      lockUseAsync = doAsync;
      if (doAsync) {
        lockMinCommitTs = calcMin;
        UpdateMaxTs(calcMin);
      } else {
        lockMinCommitTs = req.startTs + 1;
        if (req.minCommitTs > lockMinCommitTs) {
          lockMinCommitTs = req.minCommitTs;
        }
      }
      lockVal = req.val;

      send req.replyTo, ePrewriteReply, (
        shardId = shardId, status = 0, minCommitTs = lockMinCommitTs, commitTs = 0,
        fellBack2pc = fellBack, lockStartTs = 0, lockPrimaryShard = 0,
        lockUseAsync = false, curInterval = pgInterval
      );
    }

    on eCommit do (req: (replyTo: machine, startTs: int, commitTs: int)) {
      var res: (status: int, cts: int);
      res = DoCommit(req.startTs, req.commitTs);
      send req.replyTo, eCommitReply, (shardId = shardId, status = res.status, commitTs = res.cts);
    }

    on eRollback do (req: (replyTo: machine, startTs: int)) {
      var exCts: int;
      exCts = DoRollback(req.startTs);
      if (exCts > 0) {
        send req.replyTo, eRollbackReply, (shardId = shardId, status = 7, existingCommitTs = exCts);
      } else {
        send req.replyTo, eRollbackReply, (shardId = shardId, status = 0, existingCommitTs = 0);
      }
    }

    on eGet do (req: (replyTo: machine, readTs: int)) {
      var bestCts: int;
      var bestVal: int;
      var found: bool;
      var getSt: int;
      var ks: seq[int];
      var i: int;
      var cts: int;
      var w: tWriteRec;

      // Faithful Ceph OSD -ENOENT short-circuit: missing object returns NOT_FOUND
      // (balance 0) WITHOUT calling cls_percolator_get and WITHOUT updating maxTs (M4 scenario!).
      if (!objExists) {
        send req.replyTo, eGetReply, (
          shardId = shardId, status = 11, val = 0, commitTs = 0,
          lockStartTs = 0, lockPrimaryShard = 0, lockUseAsync = false
        );
        return;
      }

      if (cfg.updateMaxTsOnRead) {
        UpdateMaxTs(req.readTs);
      }

      if (hasLock) {
        if (!(lockMinCommitTs > 0 && req.readTs < lockMinCommitTs) &&
            lockStartTs <= req.readTs) {
          send req.replyTo, eGetReply, (
            shardId = shardId, status = 1, val = 0, commitTs = 0,
            lockStartTs = lockStartTs, lockPrimaryShard = lockPrimaryShard,
            lockUseAsync = lockUseAsync
          );
          return;
        }
      }

      bestCts = 0;
      bestVal = 0;
      found = false;
      ks = keys(writes);
      i = 0;
      while (i < sizeof(ks)) {
        cts = ks[i];
        w = writes[cts];
        if (cts <= req.readTs && w.writeType == 1 && cts >= bestCts) {
          bestCts = cts;
          bestVal = w.val;
          found = true;
        }
        i = i + 1;
      }

      if (found) {
        getSt = 10;
      } else {
        getSt = 11;
      }
      send req.replyTo, eGetReply, (
        shardId = shardId, status = getSt, val = bestVal, commitTs = bestCts,
        lockStartTs = 0, lockPrimaryShard = 0, lockUseAsync = false
      );
    }

    on eCheckTxnStatus do (req: (
      replyTo: machine, startTs: int, callerStartTs: int, fallback2pc: bool, forceExpire: bool
    )) {
      var exCts: int;
      var treatAs2pc: bool;
      if (hasLock && lockStartTs == req.startTs) {
        treatAs2pc = !lockUseAsync || req.fallback2pc;
        if (req.forceExpire && treatAs2pc) {
          exCts = DoRollback(req.startTs);
          if (exCts > 0) {
            send req.replyTo, eCheckTxnStatusReply, (
              status = 12, commitTs = exCts, minCommitTs = 0, useAsync = false, expired = true
            );
          } else {
            send req.replyTo, eCheckTxnStatusReply, (
              status = 8, commitTs = 0, minCommitTs = 0, useAsync = false, expired = true
            );
          }
          return;
        }
        if (treatAs2pc && req.callerStartTs > 0 && lockMinCommitTs < req.callerStartTs + 1) {
          lockMinCommitTs = req.callerStartTs + 1;
        }
        if (req.fallback2pc) {
          lockUseAsync = false;
        }
        send req.replyTo, eCheckTxnStatusReply, (
          status = 1, commitTs = 0, minCommitTs = lockMinCommitTs,
          useAsync = lockUseAsync, expired = req.forceExpire
        );
        return;
      }

      exCts = FindTxnCommitTs(req.startTs);
      if (exCts > 0) {
        send req.replyTo, eCheckTxnStatusReply, (
          status = 12, commitTs = exCts, minCommitTs = 0, useAsync = false, expired = false
        );
        return;
      }
      if (IsTxnRolledBack(req.startTs)) {
        send req.replyTo, eCheckTxnStatusReply, (
          status = 8, commitTs = 0, minCommitTs = 0, useAsync = false, expired = false
        );
        return;
      }
      // Missing primary: write rollback tombstone to fence late prewrite
      exCts = DoRollback(req.startTs);
      send req.replyTo, eCheckTxnStatusReply, (
        status = 8, commitTs = 0, minCommitTs = 0, useAsync = false, expired = false
      );
    }

    on eCheckSecondaryLock do (req: (replyTo: machine, startTs: int)) {
      var exCts: int;
      if (hasLock && lockStartTs == req.startTs) {
        if (!lockUseAsync) {
          if (cfg.checkNonAsyncSecondary) {
            send req.replyTo, eCheckSecondaryLockReply, (
              shardId = shardId, status = 14, commitTs = 0, minCommitTs = 0
            );
            return;
          }
          // Buggy M5 variant: treats non-async secondary as missing and rolls it back!
          exCts = DoRollback(req.startTs);
          send req.replyTo, eCheckSecondaryLockReply, (
            shardId = shardId, status = 13, commitTs = 0, minCommitTs = 0
          );
          return;
        }
        send req.replyTo, eCheckSecondaryLockReply, (
          shardId = shardId, status = 1, commitTs = 0, minCommitTs = lockMinCommitTs
        );
        return;
      }
      exCts = FindTxnCommitTs(req.startTs);
      if (exCts > 0) {
        send req.replyTo, eCheckSecondaryLockReply, (
          shardId = shardId, status = 12, commitTs = exCts, minCommitTs = 0
        );
        return;
      }
      if (IsTxnRolledBack(req.startTs)) {
        send req.replyTo, eCheckSecondaryLockReply, (
          shardId = shardId, status = 8, commitTs = 0, minCommitTs = 0
        );
        return;
      }
      exCts = DoRollback(req.startTs);
      send req.replyTo, eCheckSecondaryLockReply, (
        shardId = shardId, status = 13, commitTs = 0, minCommitTs = 0
      );
    }

    on eResolveLock do (req: (replyTo: machine, startTs: int, commitTs: int)) {
      var res: (status: int, cts: int);
      var exCts: int;
      var rbSt: int;
      if (req.commitTs > 0) {
        res = DoCommit(req.startTs, req.commitTs);
        send req.replyTo, eResolveLockReply, (shardId = shardId, status = res.status);
      } else {
        exCts = DoRollback(req.startTs);
        if (exCts > 0) {
          rbSt = 7;
        } else {
          rbSt = 0;
        }
        send req.replyTo, eResolveLockReply, (shardId = shardId, status = rbSt);
      }
    }
  }
}
