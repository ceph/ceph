// librados-percolator client side for the KvObject model (src/percolator/PercolatorClient.cc):
//   KvWriter      Txn::commit: prewrite the primary object first, then the other object,
//                 commit_ts (Async Commit: max min_commit_ts; otherwise TSO), commit the
//                 primary, then the secondaries best effort; auto sync after a PG-interval
//                 fallback. Crash points: 1 after the primary object's prewrite, 2 after
//                 the primary commit, 3 after every prewrite and before any commit;
//                 4 is no crash but a stall between choosing commit_ts and committing.
//   KvResolver    resolve_blocking_lock (check_txn_status, Async Commit recovery through
//                 check_secondary_locks, STATUS_NON_ASYNC_LOCK -> fallback_2pc, resolve_lock).
//                 Lock TTL expiry is a nondeterministic choice of the resolver.
//   KvDup         a duplicate of a prewrite request delivered at an arbitrary later time
//                 (client retry with the same start_ts whose original already took effect).
//   KvBankReader  snapshot reader of the bank keys.
//   KvLogConsumer tails the versionstamped log: scan from a cursor at a fresh read_ts, then
//                 cursor = prefix 'c' hex(read_ts) ffff....
//   KvGcDriver    runs MVCC GC once every registered client is done.

// Bank keys: a = (0,1), count = (0,3), c = (0,4), aux = (0,5), b = (1,2)
// Log keys:  per-shard counter lcount = (0,21), index entry of writer i = (0,30+i),
//            other-object key x = (1,22), placeholder / final keys on object 0;
//            writers that share no key: own counter (0,40+i), own key (1,50+i).

machine KvResolver {
  var objs: seq[machine];

  fun DoResolve(blocked: tKeyRef, lk: tLockInfo, callerTs: int, forceExpire: bool): int {
    var fallback: bool;
    var round: int;
    var expired: bool;
    var st: int;
    var repCts: int;
    var repMin: int;
    var repAsync: bool;
    var secs: seq[tKeyRef];
    var cts: int;
    var maxMin: int;
    var allPresent: bool;
    var nonAsync: bool;
    var already: int;
    var i: int;
    var sst: int;
    var sCts: int;
    var sMin: int;
    var rst: int;
    var rEx: int;
    var decision: int;
    var listed: bool;
    var isPrimary: bool;
    fallback = false;
    round = 0;
    isPrimary = (blocked.obj == lk.primary.obj && blocked.key == lk.primary.key);
    while (round < 2) {
      round = round + 1;
      expired = forceExpire || $;
      send objs[lk.primary.obj], eKvCheckTxnStatus, (
        replyTo = this, key = lk.primary.key, startTs = lk.startTs, callerTs = callerTs,
        fallback2pc = fallback, expired = expired
      );
      receive {
        case eKvCheckTxnStatusReply: (rep: (
          status: int, commitTs: int, minCommitTs: int, asyncLock: bool, secondaries: seq[tKeyRef]
        )) {
          st = rep.status;
          repCts = rep.commitTs;
          repMin = rep.minCommitTs;
          repAsync = rep.asyncLock;
          secs = rep.secondaries;
        }
      }
      if (st == 17) {
        return 2;
      }
      if (st == 12) {
        cts = repCts;
      } else if (st == 8) {
        cts = 0;
      } else if (st == 1) {
        if (!(!fallback && repAsync && expired)) {
          return 1; // live lock: back off
        }
        // Async Commit recovery from the secondaries.
        maxMin = repMin;
        allPresent = true;
        nonAsync = false;
        already = 0;
        i = 0;
        while (i < sizeof(secs) && allPresent && !nonAsync && already == 0) {
          send objs[secs[i].obj], eKvCheckSecondary, (replyTo = this, key = secs[i].key, startTs = lk.startTs);
          receive {
            case eKvCheckSecondaryReply: (srep: (status: int, commitTs: int, minCommitTs: int)) {
              sst = srep.status;
              sCts = srep.commitTs;
              sMin = srep.minCommitTs;
            }
          }
          if (sst == 14) {
            nonAsync = true;
          } else if (sst == 12) {
            already = sCts;
          } else if (sst == 1) {
            if (sMin > maxMin) {
              maxMin = sMin;
            }
          } else if (sst == 17) {
            return 2;
          } else {
            allPresent = false;
          }
          i = i + 1;
        }
        if (nonAsync) {
          fallback = true;
          continue;
        }
        if (already > 0) {
          decision = already;
        } else if (allPresent) {
          decision = maxMin;
        } else {
          decision = 0;
        }
        send objs[lk.primary.obj], eKvResolveLock, (
          replyTo = this, key = lk.primary.key, startTs = lk.startTs, commitTs = decision
        );
        receive {
          case eKvResolveLockReply: (rr: (status: int, existingCts: int)) {
            rst = rr.status;
            rEx = rr.existingCts;
          }
        }
        if (rst == 8) {
          decision = 0;
        } else if (rst == 7 && rEx > 0) {
          decision = rEx;
        } else if (rst != 0) {
          return 1;
        }
        listed = isPrimary;
        i = 0;
        while (i < sizeof(secs)) {
          if (secs[i].obj == blocked.obj && secs[i].key == blocked.key) {
            listed = true;
          }
          send objs[secs[i].obj], eKvResolveLock, (
            replyTo = this, key = secs[i].key, startTs = lk.startTs, commitTs = decision
          );
          receive {
            case eKvResolveLockReply: (r1: (status: int, existingCts: int)) {}
          }
          i = i + 1;
        }
        if (!listed) {
          send objs[blocked.obj], eKvResolveLock, (
            replyTo = this, key = blocked.key, startTs = lk.startTs, commitTs = decision
          );
          receive {
            case eKvResolveLockReply: (r2: (status: int, existingCts: int)) {}
          }
        }
        return 0;
      } else {
        return 1;
      }
      if (isPrimary) {
        return 0;
      }
      send objs[blocked.obj], eKvResolveLock, (
        replyTo = this, key = blocked.key, startTs = lk.startTs, commitTs = cts
      );
      receive {
        case eKvResolveLockReply: (r3: (status: int, existingCts: int)) {
          rst = r3.status;
        }
      }
      if (rst == 16) {
        return 1;
      }
      return 0;
    }
    return 1;
  }

  start state Run {
    entry (req: (replyTo: machine, objs: seq[machine], blocked: tKeyRef, lk: tLockInfo,
                 callerTs: int, forceExpire: bool)) {
      var res: int;
      objs = req.objs;
      res = DoResolve(req.blocked, req.lk, req.callerTs, req.forceExpire);
      send req.replyTo, eKvResolveDone, res;
    }
  }
}

machine KvDup {
  var startTs: int;
  var primaryObj: int;
  var notify: machine;
  start state Send {
    entry (p: (target: machine, req: tKvPrewriteReq, notify: machine)) {
      var r: tKvPrewriteReq;
      r = p.req;
      r.replyTo = this;
      startTs = r.startTs;
      primaryObj = r.primary.obj;
      notify = p.notify;
      send p.target, eKvPrewrite, r;
      goto Done;
    }
  }
  // The answer is what a client would read had the original reply been lost and the
  // op re-executed (librados resend after an interval change, an explicit retry).
  state Done {
    on eKvPrewriteReply do (rep: (obj: int, status: int, minCommitTs: int, commitTs: int,
                                  fellBack: bool, curInterval: int, lockedKey: int, lk: tLockInfo,
                                  seqFirst: int)) {
      if ((rep.status == 0 || rep.status == 6 || rep.status == 7) && rep.seqFirst > 0) {
        announce eSpecSeqNumber, (startTs = startTs, first = rep.seqFirst, count = 0);
      }
      announce eSpecKvRetryAnswer, (startTs = startTs, obj = rep.obj, primary = (rep.obj == primaryObj),
                                    status = rep.status, commitTs = rep.commitTs);
      if (notify != default(machine)) {
        send notify, eKvDupDone, startTs;
      }
    }
  }
}

machine KvWriter {
  var id: int;
  var tso: machine;
  var objs: seq[machine];
  var kind: int;
  var fast: bool;
  var crashPoint: int;
  var dupPrewrite: bool;
  var dupNotify: machine;
  var boundMode: int;
  var startTs: int;
  var muts: map[int, seq[tMut]];
  var order: seq[int];
  var syncNeed: map[int, int];

  fun AllocTs(minTs: int): int {
    var ts: int;
    send tso, eTsoAllocTs, (replyTo = this, minTs = minTs);
    receive {
      case eTsoReply: (tr: (ts: int, maxTs: int)) {
        ts = tr.ts;
      }
    }
    return ts;
  }

  fun AllocBatch(n: int): int {
    var mx: int;
    send tso, eTsoAllocBatch, (replyTo = this, count = n);
    receive {
      case eTsoReply: (tr: (ts: int, maxTs: int)) {
        mx = tr.maxTs;
      }
    }
    return mx;
  }

  fun Resolve(o: int, key: int, lk: tLockInfo, callerTs: int, force: bool): int {
    var res: int;
    new KvResolver((replyTo = this, objs = objs, blocked = (obj = o, key = key), lk = lk,
                    callerTs = callerTs, forceExpire = force));
    receive {
      case eKvResolveDone: (st: int) {
        res = st;
      }
    }
    return res;
  }

  fun ReadKey(o: int, key: int): (ok: bool, val: int) {
    var tries: int;
    var ok: bool;
    var v: int;
    var st: int;
    var lkKey: int;
    var lk: tLockInfo;
    var rr: int;
    tries = 0;
    ok = false;
    v = 0;
    while (tries < 4 && !ok) {
      send objs[o], eKvGet, (replyTo = this, readTs = startTs, key = key);
      receive {
        case eKvGetReply: (rep: (obj: int, status: int, val: int, lockedKey: int, lk: tLockInfo)) {
          st = rep.status;
          v = rep.val;
          lkKey = rep.lockedKey;
          lk = rep.lk;
        }
      }
      if (st == 10 || st == 11) {
        ok = true;
      } else if (st == 1) {
        rr = Resolve(o, lkKey, lk, startTs, tries >= 2);
      }
      tries = tries + 1;
    }
    return (ok = ok, val = v);
  }

  fun ScanLog(): (ok: bool, items: seq[int]) {
    var tries: int;
    var ok: bool;
    var st: int;
    var items: seq[int];
    var lkKey: int;
    var lk: tLockInfo;
    var rr: int;
    tries = 0;
    ok = false;
    while (tries < 4 && !ok) {
      send objs[0], eKvScan, (replyTo = this, readTs = startTs, startAfter = 99999);
      receive {
        case eKvScanReply: (rep: (obj: int, status: int, items: seq[int], lockedKey: int, lk: tLockInfo)) {
          st = rep.status;
          items = rep.items;
          lkKey = rep.lockedKey;
          lk = rep.lk;
        }
      }
      if (st == 0) {
        ok = true;
      } else {
        rr = Resolve(0, lkKey, lk, startTs, tries >= 2);
      }
      tries = tries + 1;
    }
    return (ok = ok, items = items);
  }

  fun AddMut(o: int, key: int, k: int, v: int) {
    var s: seq[tMut];
    if (!(o in muts)) {
      order += (sizeof(order), o);
      muts[o] = s;
    }
    s = muts[o];
    s += (sizeof(s), (key = key, kind = k, val = v));
    muts[o] = s;
  }

  // Proposal C: entries the sequence mutation on object o appends (0: none).
  fun SeqCountOf(o: int): int {
    var i: int;
    i = 0;
    while (i < sizeof(muts[o])) {
      if (muts[o][i].kind == 7) {
        return muts[o][i].val;
      }
      i = i + 1;
    }
    return 0;
  }

  fun KeysOf(o: int): seq[int] {
    var out: seq[int];
    var i: int;
    i = 0;
    while (i < sizeof(muts[o])) {
      out += (sizeof(out), muts[o][i].key);
      i = i + 1;
    }
    return out;
  }

  // Builds the mutations; false if a read failed (the transaction gives up).
  fun Plan(): bool {
    var a: (ok: bool, val: int);
    var b: (ok: bool, val: int);
    var c: (ok: bool, val: int);
    var cnt: (ok: bool, val: int);
    var aux: (ok: bool, val: int);
    var sc: (ok: bool, items: seq[int]);
    if (kind == 1) {
      // cross-object transfer a -> b (read-modify-write), count ADD 1
      a = ReadKey(0, 1);
      b = ReadKey(1, 2);
      if (!a.ok || !b.ok) { return false; }
      AddMut(0, 1, 1, a.val - 10);
      AddMut(0, 3, 5, 1);
      AddMut(1, 2, 1, b.val + 10);
    } else if (kind == 2) {
      // cross-object transfer with ADD on every key
      AddMut(0, 1, 5, -10);
      AddMut(0, 3, 5, 1);
      AddMut(1, 2, 5, 10);
    } else if (kind == 3) {
      // cross-object transfer, count by read-modify-write PUT (conflict-checked)
      a = ReadKey(0, 1);
      b = ReadKey(1, 2);
      cnt = ReadKey(0, 3);
      if (!a.ok || !b.ok || !cnt.ok) { return false; }
      AddMut(0, 1, 1, a.val - 10);
      AddMut(0, 3, 1, cnt.val + 1);
      AddMut(1, 2, 1, b.val + 10);
    } else if (kind == 4) {
      // single-object transfer a -> c (read-modify-write), count ADD 1
      a = ReadKey(0, 1);
      c = ReadKey(0, 4);
      if (!a.ok || !c.ok) { return false; }
      AddMut(0, 1, 1, a.val - 10);
      AddMut(0, 4, 1, c.val + 10);
      AddMut(0, 3, 5, 1);
    } else if (kind == 5) {
      // single-object transfer a -> c with ADD on every key
      AddMut(0, 1, 5, -10);
      AddMut(0, 4, 5, 10);
      AddMut(0, 3, 5, 1);
    } else if (kind == 6) {
      // rebase: DELETE count, aux += count (keeps count + aux)
      cnt = ReadKey(0, 3);
      aux = ReadKey(0, 5);
      if (!cnt.ok || !aux.ok) { return false; }
      AddMut(0, 3, 2, 0);
      AddMut(0, 5, 1, aux.val + cnt.val);
    } else if (kind == 7) {
      // ADD-only single-object transaction
      AddMut(0, 3, 5, 1);
      AddMut(0, 5, 5, -1);
    } else if (kind == 18) {
      // rewrite c with its own value (a write-write conflict on c, invariants kept)
      c = ReadKey(0, 4);
      if (!c.ok) { return false; }
      AddMut(0, 4, 1, c.val);
    } else if (kind == 10) {
      // RGW-like Put on one index shard: index entry, stats ADD, log entry
      AddMut(0, 30 + id, 1, startTs);
      AddMut(0, 21, 5, 1);
      AddMut(0, PlaceholderKey(startTs), 6, startTs);
    } else if (kind == 11) {
      // log entry + stats on object 0 (primary), another key on object 1
      AddMut(0, PlaceholderKey(startTs), 6, startTs);
      AddMut(0, 21, 5, 1);
      AddMut(1, 22, 1, startTs);
    } else if (kind == 12) {
      // same, primary on object 1
      AddMut(1, 22, 1, startTs);
      AddMut(0, PlaceholderKey(startTs), 6, startTs);
      AddMut(0, 21, 5, 1);
    } else if (kind == 13) {
      // trim: delete the oldest visible log entry, stats ADD -1
      sc = ScanLog();
      if (!sc.ok || sizeof(sc.items) == 0) { return false; }
      AddMut(0, sc.items[0], 2, 0);
      AddMut(0, 21, 5, -1);
    } else if (kind == 15) {
      // log entry on object 0 (primary) and keys of its own only: own counter, own key on object 1
      AddMut(0, PlaceholderKey(startTs), 6, startTs);
      AddMut(0, 40 + id, 5, 1);
      AddMut(1, 50 + id, 1, startTs);
    } else if (kind == 16) {
      // same, primary on object 1
      AddMut(1, 50 + id, 1, startTs);
      AddMut(0, PlaceholderKey(startTs), 6, startTs);
      AddMut(0, 40 + id, 5, 1);
    } else if (kind == 17) {
      // single-object log writer touching only keys of its own
      AddMut(0, 30 + id, 1, startTs);
      AddMut(0, 40 + id, 5, 1);
      AddMut(0, PlaceholderKey(startTs), 6, startTs);
    } else if (kind == 20) {
      // Proposal C, RGW-like Put on one index shard: index entry, stats ADD, one log entry
      AddMut(0, 30 + id, 1, startTs);
      AddMut(0, 21, 5, 1);
      AddMut(0, SeqKey(), 7, 1);
    } else if (kind == 21) {
      // Proposal C, cross-object: sequence key (primary) + stats on object 0, a key on object 1
      AddMut(0, SeqKey(), 7, 1);
      AddMut(0, 21, 5, 1);
      AddMut(1, 22, 1, startTs);
    } else if (kind == 22) {
      // Proposal C, cross-object with the primary on object 1
      AddMut(1, 22, 1, startTs);
      AddMut(0, SeqKey(), 7, 1);
      AddMut(0, 21, 5, 1);
    } else if (kind == 24) {
      // Proposal C, an appender sharing nothing but the sequence key: an entry and a counter
      // of its own on object 0, its own key on object 1 (primary)
      AddMut(1, 50 + id, 1, startTs);
      AddMut(0, SeqKey(), 7, 1);
      AddMut(0, 40 + id, 5, 1);
    } else if (kind == 23) {
      // Proposal C, two entries in one transaction
      AddMut(0, SeqKey(), 7, 2);
      AddMut(0, 21, 5, 2);
    } else if (kind == 14) {
      // log entry + stats only (no ordinary key that could fence a duplicate)
      AddMut(0, 21, 5, 1);
      AddMut(0, PlaceholderKey(startTs), 6, startTs);
    }
    return true;
  }

  fun Rollback(o: int) {
    send objs[o], eKvRollback, (replyTo = this, startTs = startTs, keyList = KeysOf(o));
    receive {
      case eKvRollbackReply: (rr: (obj: int, status: int, existingCts: int)) {}
    }
  }

  fun RunTxn() {
    var single: bool;
    var useAsync: bool;
    var try1pc: bool;
    var maxCommitTs: int;
    var minCommit: int;
    var fellBack: bool;
    var primary: tKeyRef;
    var secs: seq[tKeyRef];
    var i: int;
    var j: int;
    var o: int;
    var ok: bool;
    var tries: int;
    var req: tKvPrewriteReq;
    var st: int;
    var repMin: int;
    var repCts: int;
    var repFell: bool;
    var repInt: int;
    var repKey: int;
    var repLk: tLockInfo;
    var commitTs: int;
    var rr: int;
    var done: bool;
    var syncTs: int;
    var sk: seq[int];
    var boundTries: int;

    startTs = AllocTs(0);
    if (!Plan()) {
      return;
    }
    single = sizeof(order) == 1;
    useAsync = fast && !single;
    try1pc = fast && single;
    maxCommitTs = 0;
    if (fast) {
      maxCommitTs = AllocBatch(4);
    }
    primary = (obj = order[0], key = muts[order[0]][0].key);
    i = 0;
    while (i < sizeof(order)) {
      o = order[i];
      j = 0;
      while (j < sizeof(muts[o])) {
        if (!(o == primary.obj && muts[o][j].key == primary.key)) {
          secs += (sizeof(secs), (obj = o, key = muts[o][j].key));
        }
        j = j + 1;
      }
      i = i + 1;
    }
    minCommit = startTs + 1;
    fellBack = false;

    // Prewrite: primary object first, then the other one.
    i = 0;
    while (i < sizeof(order)) {
      o = order[i];
      ok = false;
      tries = 0;
      while (!ok && tries < 3) {
        req = (replyTo = this, startTs = startTs, primary = primary, muts = muts[o],
               useAsync = useAsync && !fellBack, tryOnePc = try1pc && !fellBack,
               minCommitTs = minCommit, maxCommitTs = maxCommitTs, secondaries = secs,
               refuseBound = try1pc && !fellBack && boundMode > 0 && boundTries < 3);
        if (dupPrewrite && tries == 0) {
          new KvDup((target = objs[o], req = req, notify = dupNotify));
        }
        send objs[o], eKvPrewrite, req;
        receive {
          case eKvPrewriteReply: (rep: (
            obj: int, status: int, minCommitTs: int, commitTs: int, fellBack: bool,
            curInterval: int, lockedKey: int, lk: tLockInfo, seqFirst: int
          )) {
            st = rep.status;
            if ((st == 0 || st == 6 || st == 7) && rep.seqFirst > 0) {
              announce eSpecSeqNumber, (startTs = startTs, first = rep.seqFirst, count = SeqCountOf(o));
            }
            repMin = rep.minCommitTs;
            repCts = rep.commitTs;
            repFell = rep.fellBack;
            repInt = rep.curInterval;
            repKey = rep.lockedKey;
            repLk = rep.lk;
          }
        }
        if (repInt > 0) {
          syncNeed[o] = repInt;
        }
        if (st == 6) {
          announce eSpecWriteComplete, (startTs = startTs, commitTs = repCts);
          return;
        }
        if (st == 0 || st == 7) {
          ok = true;
          if (repMin > minCommit) {
            minCommit = repMin;
          }
          if (repFell) {
            fellBack = true;
          }
        } else if (st == 27) {
          // 1PC refused over the bound: nothing written; again with a fresh window
          // (the bug variant keeps the stale one). Does not use up a try.
          boundTries = boundTries + 1;
          if (boundMode == 1) {
            maxCommitTs = AllocBatch(4);
          }
          tries = tries - 1;
        } else if (st == 1) {
          rr = Resolve(o, repKey, repLk, startTs, tries >= 1);
          if (boundMode > 0 && fast) {
            // a fresh window after every lock wait
            maxCommitTs = AllocBatch(4);
          }
        } else {
          tries = 3;
        }
        tries = tries + 1;
      }
      if (!ok) {
        j = 0;
        while (j < i) {
          Rollback(order[j]);
          j = j + 1;
        }
        return;
      }
      if (i == 0 && crashPoint == 1) {
        return;
      }
      i = i + 1;
    }
    if (crashPoint == 3) {
      // crash once every prewrite is durable, before any commit
      return;
    }

    // commit_ts
    if (useAsync && !fellBack && minCommit <= maxCommitTs) {
      commitTs = minCommit;
    } else {
      commitTs = AllocTs(minCommit - 1);
    }
    if (crashPoint == 4) {
      // stall between choosing commit_ts and committing (lets readers push min_commit_ts)
      syncTs = AllocTs(0);
      syncTs = AllocTs(0);
    }

    // Commit the primary object.
    done = false;
    tries = 0;
    while (!done && tries < 3) {
      send objs[order[0]], eKvCommit, (replyTo = this, startTs = startTs, commitTs = commitTs,
                                       keyList = KeysOf(order[0]));
      receive {
        case eKvCommitReply: (cr: (obj: int, status: int, commitTs: int)) {
          st = cr.status;
          repCts = cr.commitTs;
        }
      }
      if (st == 0 || st == 7) {
        commitTs = repCts;
        done = true;
      } else if (st == 16) {
        commitTs = AllocTs(repCts - 1);
      } else {
        i = 1;
        while (i < sizeof(order)) {
          Rollback(order[i]);
          i = i + 1;
        }
        return;
      }
      tries = tries + 1;
    }
    if (!done) {
      return;
    }
    announce eSpecWriteComplete, (startTs = startTs, commitTs = commitTs);
    if (crashPoint == 2) {
      return;
    }
    i = 1;
    while (i < sizeof(order)) {
      send objs[order[i]], eKvCommit, (replyTo = this, startTs = startTs, commitTs = commitTs,
                                       keyList = KeysOf(order[i]));
      receive {
        case eKvCommitReply: (cr2: (obj: int, status: int, commitTs: int)) {}
      }
      i = i + 1;
    }
    // auto_sync_after_fallback
    sk = keys(syncNeed);
    i = 0;
    while (i < sizeof(sk)) {
      syncTs = AllocTs(0);
      send objs[sk[i]], eKvSyncMaxTs, (replyTo = this, newMaxTs = syncTs, expectedInterval = syncNeed[sk[i]]);
      receive {
        case eKvSyncMaxTsReply: (sr: int) {}
      }
      i = i + 1;
    }
  }

  start state Run {
    entry (init: (id: int, tso: machine, objs: seq[machine], kind: int, fast: bool,
                  crashPoint: int, dupPrewrite: bool, notify: machine, boundMode: int)) {
      boundMode = init.boundMode;
      id = init.id;
      tso = init.tso;
      objs = init.objs;
      kind = init.kind;
      fast = init.fast;
      crashPoint = init.crashPoint;
      dupPrewrite = init.dupPrewrite;
      dupNotify = init.notify;
      RunTxn();
      if (init.notify != default(machine)) {
        send init.notify, eKvTxnDone, id;
      }
    }
  }
}

machine KvBankReader {
  var tso: machine;
  var objs: seq[machine];
  var readTs: int;

  fun ReadKey(o: int, key: int): (ok: bool, val: int) {
    var tries: int;
    var ok: bool;
    var v: int;
    var st: int;
    var lkKey: int;
    var lk: tLockInfo;
    var rr: int;
    tries = 0;
    ok = false;
    v = 0;
    while (tries < 5 && !ok) {
      send objs[o], eKvGet, (replyTo = this, readTs = readTs, key = key);
      receive {
        case eKvGetReply: (rep: (obj: int, status: int, val: int, lockedKey: int, lk: tLockInfo)) {
          st = rep.status;
          v = rep.val;
          lkKey = rep.lockedKey;
          lk = rep.lk;
        }
      }
      if (st == 10 || st == 11) {
        ok = true;
      } else if (st == 1) {
        new KvResolver((replyTo = this, objs = objs, blocked = (obj = o, key = lkKey), lk = lk,
                        callerTs = readTs, forceExpire = tries >= 2));
        receive {
          case eKvResolveDone: (rs: int) {}
        }
      }
      tries = tries + 1;
    }
    return (ok = ok, val = v);
  }

  start state Run {
    entry (init: (readerId: int, tso: machine, objs: seq[machine], reverse: bool, notify: machine)) {
      var a: (ok: bool, val: int);
      var b: (ok: bool, val: int);
      var c: (ok: bool, val: int);
      var cnt: (ok: bool, val: int);
      var aux: (ok: bool, val: int);
      tso = init.tso;
      objs = init.objs;
      announce eSpecSnapshotReadBegin, init.readerId;
      send tso, eTsoAllocReadTs, this;
      receive {
        case eTsoReply: (tr: (ts: int, maxTs: int)) {
          readTs = tr.ts;
        }
      }
      if (init.reverse) {
        b = ReadKey(1, 2);
        aux = ReadKey(0, 5);
        cnt = ReadKey(0, 3);
        c = ReadKey(0, 4);
        a = ReadKey(0, 1);
      } else {
        a = ReadKey(0, 1);
        c = ReadKey(0, 4);
        cnt = ReadKey(0, 3);
        aux = ReadKey(0, 5);
        b = ReadKey(1, 2);
      }
      // The final reader (id 9) starts after every client has finished and forces lock
      // expiry: a lock it cannot resolve has wedged its key for good.
      if (init.readerId == 9 && !(a.ok && b.ok && c.ok && cnt.ok && aux.ok)) {
        assert false, format("WEDGED KEY: final reader at {0} could not read a={1} c={2} count={3} aux={4} b={5}",
                             readTs, a.ok, c.ok, cnt.ok, aux.ok, b.ok);
      }
      if (a.ok && b.ok && c.ok && cnt.ok && aux.ok) {
        announce eSpecKvBank, (readTs = readTs, a = a.val, b = b.val, c = c.val,
                               count = cnt.val, aux = aux.val);
        announce eSpecSnapshotReadDone, (readerId = init.readerId, readTs = readTs,
                                         val0 = a.val + c.val, val1 = b.val);
      }
      if (init.notify != default(machine)) {
        send init.notify, eKvTxnDone, init.readerId;
      }
    }
  }
}

machine KvLogConsumer {
  var tso: machine;
  var objs: seq[machine];
  var readTs: int;

  fun Resolve(o: int, key: int, lk: tLockInfo, force: bool) {
    new KvResolver((replyTo = this, objs = objs, blocked = (obj = o, key = key), lk = lk,
                    callerTs = readTs, forceExpire = force));
    receive {
      case eKvResolveDone: (rs: int) {}
    }
  }

  fun Scan(startAfter: int): (ok: bool, items: seq[int]) {
    var tries: int;
    var ok: bool;
    var st: int;
    var items: seq[int];
    var lkKey: int;
    var lk: tLockInfo;
    tries = 0;
    ok = false;
    while (tries < 5 && !ok) {
      send objs[0], eKvScan, (replyTo = this, readTs = readTs, startAfter = startAfter);
      receive {
        case eKvScanReply: (rep: (obj: int, status: int, items: seq[int], lockedKey: int, lk: tLockInfo)) {
          st = rep.status;
          items = rep.items;
          lkKey = rep.lockedKey;
          lk = rep.lk;
        }
      }
      if (st == 0) {
        ok = true;
      } else {
        Resolve(0, lkKey, lk, tries >= 2);
      }
      tries = tries + 1;
    }
    return (ok = ok, items = items);
  }

  fun ReadCount(ck: tKeyRef): (ok: bool, val: int) {
    var tries: int;
    var ok: bool;
    var v: int;
    var st: int;
    var lkKey: int;
    var lk: tLockInfo;
    tries = 0;
    ok = false;
    v = 0;
    while (tries < 5 && !ok) {
      send objs[ck.obj], eKvGet, (replyTo = this, readTs = readTs, key = ck.key);
      receive {
        case eKvGetReply: (rep: (obj: int, status: int, val: int, lockedKey: int, lk: tLockInfo)) {
          st = rep.status;
          v = rep.val;
          lkKey = rep.lockedKey;
          lk = rep.lk;
        }
      }
      if (st == 10 || st == 11) {
        ok = true;
      } else {
        Resolve(ck.obj, lkKey, lk, tries >= 2);
      }
      tries = tries + 1;
    }
    return (ok = ok, val = v);
  }

  start state Run {
    entry (init: (id: int, tso: machine, objs: seq[machine], polls: int, countKeys: seq[tKeyRef],
                  cursorAhead: bool, notify: machine)) {
      var cursor: int;
      var n: int;
      var tail: (ok: bool, items: seq[int]);
      var full: (ok: bool, items: seq[int]);
      var cnt: (ok: bool, val: int);
      var total: int;
      var allOk: bool;
      var i: int;
      tso = init.tso;
      objs = init.objs;
      // start after prefix 'c' - 1: the placeholders sort before the final keys
      cursor = 99999;
      n = 0;
      while (n < init.polls) {
        n = n + 1;
        send tso, eTsoAllocReadTs, this;
        receive {
          case eTsoReply: (tr: (ts: int, maxTs: int)) {
            readTs = tr.ts;
          }
        }
        tail = Scan(cursor);
        if (tail.ok) {
          announce eSpecLogTail, (consumer = init.id, readTs = readTs, fkeys = tail.items);
          if (init.cursorAhead) {
            // BUG variant: "now" after the scan instead of the scan's read_ts
            send tso, eTsoAllocReadTs, this;
            receive {
              case eTsoReply: (tr2: (ts: int, maxTs: int)) {
                cursor = CursorAfter(tr2.ts);
              }
            }
          } else {
            cursor = CursorAfter(readTs);
          }
        }
        full = Scan(99999);
        total = 0;
        allOk = true;
        i = 0;
        while (i < sizeof(init.countKeys)) {
          cnt = ReadCount(init.countKeys[i]);
          allOk = allOk && cnt.ok;
          total = total + cnt.val;
          i = i + 1;
        }
        if (full.ok && allOk) {
          announce eSpecLogSnapshot, (readTs = readTs, count = total, entries = sizeof(full.items));
        }
      }
      if (init.notify != default(machine)) {
        send init.notify, eKvTxnDone, init.id;
      }
    }
  }
}

// Waits until `waitFor` clients are done, then (if runGc) runs GC on every object at a
// fresh safe point (no transaction or reader is active any more), then starts the
// follow-up reader / consumer, which reads everything the clients left behind (and
// resolves the locks of crashed writers).
machine KvGcDriver {
  var dups: int;

  // Every receive also counts the answers of duplicate prewrites (KvDup), which can
  // arrive at any time.
  fun WaitAck(ev: int): int {
    var got: bool;
    var v: int;
    got = false;
    while (!got) {
      receive {
        case eKvDupDone: (x: int) { dups = dups + 1; }
        case eTsoReply: (tr: (ts: int, maxTs: int)) { assert ev == 1; v = tr.ts; got = true; }
        case eKvAgeFloorReply: (x: int) { assert ev == 2; got = true; }
        case eKvGcReply: (x: int) { assert ev == 3; got = true; }
        case eKvResolveDone: (x: int) { assert ev == 4; got = true; }
      }
    }
    return v;
  }

  // GC phase one (PercolatorClient::resolve_locks): resolve every lock at or below the
  // safe point, forcing expiry, until scan_locks finds none.
  fun ResolveBelow(tso: machine, objs: seq[machine], sp: int) {
    var o: int;
    var round: int;
    var i: int;
    var found: seq[(key: int, lk: tLockInfo)];
    var got: bool;
    o = 0;
    while (o < sizeof(objs)) {
      round = 0;
      while (round < 4) {
        send objs[o], eKvScanLocks, (replyTo = this, maxStartTs = sp);
        got = false;
        while (!got) {
          receive {
            case eKvDupDone: (x: int) { dups = dups + 1; }
            case eKvScanLocksReply: (rep: (obj: int, found: seq[(key: int, lk: tLockInfo)])) {
              found = rep.found;
              got = true;
            }
          }
        }
        if (sizeof(found) == 0) {
          round = 4;
        } else {
          i = 0;
          while (i < sizeof(found)) {
            new KvResolver((replyTo = this, objs = objs, blocked = (obj = o, key = found[i].key),
                            lk = found[i].lk, callerTs = sp, forceExpire = true));
            WaitAck(4);
            i = i + 1;
          }
          round = round + 1;
        }
      }
      o = o + 1;
    }
  }

  start state Run {
    entry (init: (tso: machine, objs: seq[machine], waitFor: int, runGc: bool, waitDups: int,
                  bankReaderAfter: bool, consumerAfter: bool, seqAfter: bool, countKeys: seq[tKeyRef])) {
      var n: int;
      var sp: int;
      var i: int;
      var none: machine;
      n = 0;
      while (n < init.waitFor) {
        receive {
          case eKvTxnDone: (x: int) { n = n + 1; }
          case eKvDupDone: (x: int) { dups = dups + 1; }
        }
      }
      send init.tso, eTsoAllocReadTs, this;
      sp = WaitAck(1);
      if (init.runGc) {
        // The safe point is old enough that every start_ts at or below it is too old by
        // the clock (osd_percolator_max_txn_age); then GC phase one, then the removal.
        i = 0;
        while (i < sizeof(init.objs)) {
          send init.objs[i], eKvAgeFloor, (replyTo = this, floor = sp);
          WaitAck(2);
          i = i + 1;
        }
        ResolveBelow(init.tso, init.objs, sp);
        i = 0;
        while (i < sizeof(init.objs)) {
          send init.objs[i], eKvGc, (replyTo = this, safePoint = sp);
          WaitAck(3);
          i = i + 1;
        }
      }
      // optionally hold the final readers until the duplicates have been answered
      while (dups < init.waitDups) {
        receive {
          case eKvDupDone: (x: int) { dups = dups + 1; }
        }
      }
      if (init.bankReaderAfter) {
        new KvBankReader((readerId = 9, tso = init.tso, objs = init.objs, reverse = false, notify = none));
      }
      if (init.consumerAfter) {
        new KvLogConsumer((id = 9, tso = init.tso, objs = init.objs, polls = 2, countKeys = init.countKeys,
                           cursorAhead = false, notify = none));
      }
      if (init.seqAfter) {
        new KvSeqConsumer((id = 9, tso = init.tso, objs = init.objs, polls = 1, tailing = false,
                           countKeys = init.countKeys, cursorTo = none, notify = none));
      }
    }
    ignore eKvDupDone;
  }
}

// Proposal C consumer. Each poll: read_ts r; the sequence key at r (n), the trim key at r
// (t) and the stats counter at r, through ordinary gets that resolve locks; then the entries
// (from, n] at r in one call that does not look at locks. A tailing consumer reads from
// max(cursor, t) and moves its cursor to n; a snapshot reader reads (t, n].
machine KvSeqConsumer {
  var tso: machine;
  var objs: seq[machine];
  var readTs: int;

  fun ReadKey(key: int): (ok: bool, val: int) {
    var tries: int;
    var ok: bool;
    var v: int;
    var st: int;
    var lkKey: int;
    var lk: tLockInfo;
    tries = 0;
    ok = false;
    v = 0;
    while (tries < 5 && !ok) {
      send objs[0], eKvGet, (replyTo = this, readTs = readTs, key = key);
      receive {
        case eKvGetReply: (rep: (obj: int, status: int, val: int, lockedKey: int, lk: tLockInfo)) {
          st = rep.status;
          v = rep.val;
          lkKey = rep.lockedKey;
          lk = rep.lk;
        }
      }
      if (st == 10 || st == 11) {
        ok = true;
      } else if (st == 1) {
        new KvResolver((replyTo = this, objs = objs, blocked = (obj = 0, key = lkKey), lk = lk,
                        callerTs = readTs, forceExpire = tries >= 2));
        receive {
          case eKvResolveDone: (rs: int) {}
        }
      }
      tries = tries + 1;
    }
    return (ok = ok, val = v);
  }

  start state Run {
    entry (init: (id: int, tso: machine, objs: seq[machine], polls: int, tailing: bool,
                  countKeys: seq[tKeyRef], cursorTo: machine, notify: machine)) {
      var p: int;
      var cursor: int;
      var n: (ok: bool, val: int);
      var t: (ok: bool, val: int);
      var cnt: (ok: bool, val: int);
      var from: int;
      var st: int;
      var items: map[int, int];
      var c: int;
      var one: (ok: bool, val: int);
      tso = init.tso;
      objs = init.objs;
      cursor = 0;
      p = 0;
      while (p < init.polls) {
        p = p + 1;
        send tso, eTsoAllocReadTs, this;
        receive {
          case eTsoReply: (tr: (ts: int, maxTs: int)) {
            readTs = tr.ts;
          }
        }
        n = ReadKey(SeqKey());
        t = ReadKey(TrimKey());
        // the stats counters (the shard counter and any per-writer ones) add up to n
        cnt = (ok = true, val = 0);
        c = 0;
        while (c < sizeof(init.countKeys)) {
          one = ReadKey(init.countKeys[c].key);
          cnt.ok = cnt.ok && one.ok;
          cnt.val = cnt.val + one.val;
          c = c + 1;
        }
        if (init.id == 9 && !(n.ok && t.ok && cnt.ok)) {
          assert false, format("WEDGED KEY: final sequence reader at {0} could not read seq={1} trim={2} count={3}",
                               readTs, n.ok, t.ok, cnt.ok);
        }
        if (n.ok && t.ok && cnt.ok) {
          from = t.val;
          if (init.tailing && cursor > from) {
            from = cursor;
          }
          send objs[0], eKvSeqRange, (replyTo = this, readTs = readTs, fromNum = from, toNum = n.val);
          receive {
            case eKvSeqRangeReply: (rr: (obj: int, status: int, items: map[int, int])) {
              st = rr.status;
              items = rr.items;
            }
          }
          if (st == 0) {
            announce eSpecSeqPoll, (consumer = init.id, tailing = init.tailing, readTs = readTs,
                                    cursor = cursor, trimTo = t.val, n = n.val, items = items);
            announce eSpecLogSnapshot, (readTs = readTs, count = cnt.val, entries = n.val);
            if (init.tailing) {
              cursor = n.val;
            }
          }
        }
      }
      if (init.cursorTo != default(machine)) {
        send init.cursorTo, eKvSeqCursor, cursor;
      }
      if (init.notify != default(machine)) {
        send init.notify, eKvTxnDone, init.id;
      }
    }
  }
}

// Proposal C trimmer: waits for the consumers' cursors and commits TRIM = min(cursors) in a
// 2PC transaction of its own. The entries go physically at the next GC whose safe point is
// at or above that commit (or at once, in the seqPurgeEarly bug variant).
machine KvSeqTrimmer {
  start state Run {
    entry (init: (tso: machine, objs: seq[machine], consumers: int, purgeEarly: bool, notify: machine)) {
      var k: int;
      var upTo: int;
      var startTs: int;
      var commitTs: int;
      var st: int;
      var muts: seq[tMut];
      var noSecs: seq[tKeyRef];
      var keyList: seq[int];
      upTo = -1;
      k = 0;
      while (k < init.consumers) {
        receive {
          case eKvSeqCursor: (c: int) {
            if (upTo < 0 || c < upTo) {
              upTo = c;
            }
          }
        }
        k = k + 1;
      }
      if (upTo > 0) {
        send init.tso, eTsoAllocTs, (replyTo = this, minTs = 0);
        receive { case eTsoReply: (tr: (ts: int, maxTs: int)) { startTs = tr.ts; } }
        muts += (0, (key = TrimKey(), kind = 1, val = upTo));
        keyList += (0, TrimKey());
        send init.objs[0], eKvPrewrite, (replyTo = this, startTs = startTs, primary = (obj = 0, key = TrimKey()),
                                          muts = muts, useAsync = false, tryOnePc = false,
                                          minCommitTs = startTs + 1, maxCommitTs = 0, secondaries = noSecs,
                                          refuseBound = false);
        receive {
          case eKvPrewriteReply: (rep: (obj: int, status: int, minCommitTs: int, commitTs: int,
                                        fellBack: bool, curInterval: int, lockedKey: int, lk: tLockInfo,
                                        seqFirst: int)) {
            st = rep.status;
          }
        }
        if (st == 0) {
          send init.tso, eTsoAllocTs, (replyTo = this, minTs = startTs);
          receive { case eTsoReply: (tr2: (ts: int, maxTs: int)) { commitTs = tr2.ts; } }
          send init.objs[0], eKvCommit, (replyTo = this, startTs = startTs, commitTs = commitTs, keyList = keyList);
          receive { case eKvCommitReply: (cr: (obj: int, status: int, commitTs: int)) { st = cr.status; } }
          if (st == 0 && init.purgeEarly) {
            send init.objs[0], eKvSeqPurge, (replyTo = this, upTo = upTo);
            receive { case eKvSeqPurgeReply: (x: int) {} }
          }
        }
      }
      if (init.notify != default(machine)) {
        send init.notify, eKvTxnDone, 99;
      }
    }
  }
}

// Proposal C, coordinator's check: a reader of the entry keys that never reads the sequence
// key. At one read_ts it scans the entry prefix (lock pass over the prefix, then values),
// gets the next entry key after the last one it saw, then does both again and requires the
// same answers (repeatable read). Every served value is checked by KvKeyHistorySpec.
machine KvEntryReader {
  var tso: machine;
  var objs: seq[machine];
  var readTs: int;

  fun Resolve(key: int, lk: tLockInfo, force: bool) {
    new KvResolver((replyTo = this, objs = objs, blocked = (obj = 0, key = key), lk = lk,
                    callerTs = readTs, forceExpire = force));
    receive { case eKvResolveDone: (rs: int) {} }
  }

  fun Scan(maxNum: int): (ok: bool, vals: seq[int]) {
    var tries: int;
    var st: int;
    var vals: seq[int];
    var lkKey: int;
    var lk: tLockInfo;
    tries = 0;
    while (tries < 5) {
      send objs[0], eKvEntryScan, (replyTo = this, readTs = readTs, maxNum = maxNum);
      receive {
        case eKvEntryScanReply: (rep: (obj: int, status: int, vals: seq[int], lockedKey: int, lk: tLockInfo)) {
          st = rep.status; vals = rep.vals; lkKey = rep.lockedKey; lk = rep.lk;
        }
      }
      if (st == 0) {
        return (ok = true, vals = vals);
      }
      if (st != 1) {
        return (ok = false, vals = vals);
      }
      Resolve(lkKey, lk, tries >= 2);
      tries = tries + 1;
    }
    return (ok = false, vals = vals);
  }

  fun Get(key: int): (ok: bool, val: int) {
    var tries: int;
    var st: int;
    var v: int;
    var lkKey: int;
    var lk: tLockInfo;
    tries = 0;
    while (tries < 5) {
      send objs[0], eKvGet, (replyTo = this, readTs = readTs, key = key);
      receive {
        case eKvGetReply: (rep: (obj: int, status: int, val: int, lockedKey: int, lk: tLockInfo)) {
          st = rep.status; v = rep.val; lkKey = rep.lockedKey; lk = rep.lk;
        }
      }
      if (st == 10 || st == 11) {
        return (ok = true, val = v);
      }
      if (st != 1) {
        return (ok = false, val = v);
      }
      Resolve(lkKey, lk, tries >= 2);
      tries = tries + 1;
    }
    return (ok = false, val = v);
  }

  start state Run {
    entry (init: (tso: machine, objs: seq[machine], maxNum: int, notify: machine)) {
      var s1: (ok: bool, vals: seq[int]);
      var s2: (ok: bool, vals: seq[int]);
      var g1: (ok: bool, val: int);
      var g2: (ok: bool, val: int);
      var next: int;
      var i: int;
      tso = init.tso;
      objs = init.objs;
      send tso, eTsoAllocReadTs, this;
      receive { case eTsoReply: (tr: (ts: int, maxTs: int)) { readTs = tr.ts; } }
      s1 = Scan(init.maxNum);
      if (s1.ok) {
        next = 1;
        i = 0;
        while (i < sizeof(s1.vals)) {
          if (s1.vals[i] != 0) {
            next = i + 2;
          }
          i = i + 1;
        }
        g1 = Get(EntryKey(next));
        s2 = Scan(init.maxNum);
        g2 = Get(EntryKey(next));
        if (s2.ok && s2.vals != s1.vals) {
          assert false, format("NON-REPEATABLE READ: entry scan at {0} returned {1}, then {2}", readTs, s1.vals, s2.vals);
        }
        if (g1.ok && g2.ok && g1.val != g2.val) {
          assert false, format("NON-REPEATABLE READ: get of entry {0} at {1} returned {2}, then {3}",
                               next, readTs, g1.val, g2.val);
        }
      }
      if (init.notify != default(machine)) {
        send init.notify, eKvTxnDone, 77;
      }
    }
  }
}
