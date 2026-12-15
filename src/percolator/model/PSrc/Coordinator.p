// Percolator Bank Transfer Writer & Snapshot Reader Coordinators.
// Exercises 2-shard cross-PG transfers (Async Commit + 2PC fallback + crash recovery),
// 1-shard 1PC updates, overlapped rollback, late prewrites, and Snapshot Isolation reads.

machine BankWriter {
  var id: int;
  var tso: machine;
  var shard0: machine;
  var shard1: machine;
  var cfg: tPercolatorCfg;
  var delta: int;
  var useAsync: bool;
  var singleShard1pc: bool;
  var crashAfterPrimary: bool;
  var delayPrewriteForRollback: bool;

  var startTs: int;
  var maxCommitTs: int;
  var v0: int;
  var v1: int;
  var minCommitTs: int;
  var fellBack2pc: bool;
  var commitTs: int;
  var secInterval: int;

  fun ShardOf(sid: int): machine {
    if (sid == 0) {
      return shard0;
    }
    return shard1;
  }

  fun ResolveLockSync(blockedShard: int, lkStartTs: int, lkPrimary: int) {
    var fallback2pc: bool;
    var done: bool;
    var resolvedCts: int;
    var secShard: int;
    fallback2pc = false;
    done = false;
    while (!done) {
      send ShardOf(lkPrimary), eCheckTxnStatus, (
        replyTo = this,
        startTs = lkStartTs,
        callerStartTs = startTs,
        fallback2pc = fallback2pc,
        forceExpire = true
      );
      receive {
        case eCheckTxnStatusReply: (rep: (
          status: int, commitTs: int, minCommitTs: int, useAsync: bool, expired: bool
        )) {
          if (rep.status == 12) {
            resolvedCts = rep.commitTs;
            done = true;
          } else if (rep.status == 8) {
            resolvedCts = 0;
            done = true;
          } else if (rep.status == 1 && rep.useAsync && !fallback2pc) {
            if (lkPrimary == 0) {
              secShard = 1;
            } else {
              secShard = 0;
            }
            send ShardOf(secShard), eCheckSecondaryLock, (replyTo = this, startTs = lkStartTs);
            receive {
              case eCheckSecondaryLockReply: (srep: (
                shardId: int, status: int, commitTs: int, minCommitTs: int
              )) {
                if (srep.status == 14) {
                  // STATUS_NON_ASYNC_LOCK -> re-check primary with fallback2pc=true
                  fallback2pc = true;
                } else if (srep.status == 12) {
                  resolvedCts = srep.commitTs;
                  done = true;
                } else if (srep.status == 1) {
                  resolvedCts = rep.minCommitTs;
                  if (srep.minCommitTs > resolvedCts) {
                    resolvedCts = srep.minCommitTs;
                  }
                  done = true;
                } else {
                  resolvedCts = 0;
                  done = true;
                }
              }
            }
            if (done) {
              send ShardOf(lkPrimary), eResolveLock, (
                replyTo = this, startTs = lkStartTs, commitTs = resolvedCts
              );
              receive {
                case eResolveLockReply: (r0: (shardId: int, status: int)) {}
              }
              send ShardOf(secShard), eResolveLock, (
                replyTo = this, startTs = lkStartTs, commitTs = resolvedCts
              );
              receive {
                case eResolveLockReply: (r1: (shardId: int, status: int)) {}
              }
              return;
            }
          } else {
            return;
          }
        }
      }
    }
    if (blockedShard != lkPrimary) {
      send ShardOf(blockedShard), eResolveLock, (
        replyTo = this, startTs = lkStartTs, commitTs = resolvedCts
      );
      receive {
        case eResolveLockReply: (r2: (shardId: int, status: int)) {}
      }
    }
  }

  fun ReadShard(sid: int): int {
    var tries: int;
    var outVal: int;
    var got: bool;
    tries = 0;
    outVal = 100;
    got = false;
    while (tries < 4 && !got) {
      send ShardOf(sid), eGet, (replyTo = this, readTs = startTs);
      receive {
        case eGetReply: (rep: (
          shardId: int, status: int, val: int, commitTs: int,
          lockStartTs: int, lockPrimaryShard: int, lockUseAsync: bool
        )) {
          if (rep.status == 10 || rep.status == 11) {
            outVal = rep.val;
            got = true;
          } else if (rep.status == 1) {
            ResolveLockSync(sid, rep.lockStartTs, rep.lockPrimaryShard);
          }
        }
      }
      tries = tries + 1;
    }
    return outVal;
  }

  start state Run {
    entry (init: (
      id: int, tso: machine, shard0: machine, shard1: machine, cfg: tPercolatorCfg,
      delta: int, useAsync: bool, singleShard1pc: bool,
      crashAfterPrimary: bool, delayPrewriteForRollback: bool
    )) {
      var ok0: bool;
      var ok1: bool;
      var tries: int;
      var syncTs: int;
      id = init.id;
      tso = init.tso;
      shard0 = init.shard0;
      shard1 = init.shard1;
      cfg = init.cfg;
      delta = init.delta;
      useAsync = init.useAsync;
      singleShard1pc = init.singleShard1pc;
      crashAfterPrimary = init.crashAfterPrimary;
      delayPrewriteForRollback = init.delayPrewriteForRollback;

      // 1. Allocate start_ts
      send tso, eTsoAllocTs, (replyTo = this, minTs = 0);
      receive {
        case eTsoReply: (tr: (ts: int, maxTs: int)) {
          startTs = tr.ts;
        }
      }

      // Optional fault scenario: another client rolls back startTs before our prewrite arrives
      if (delayPrewriteForRollback) {
        send shard0, eCheckTxnStatus, (
          replyTo = this, startTs = startTs, callerStartTs = startTs + 1,
          fallback2pc = false, forceExpire = true
        );
        receive {
          case eCheckTxnStatusReply: (cr: (
            status: int, commitTs: int, minCommitTs: int, useAsync: bool, expired: bool
          )) {}
        }
      }

      // 2. Read current balances at startTs
      v0 = ReadShard(0);
      if (!singleShard1pc) {
        v1 = ReadShard(1);
      } else {
        v1 = 100;
      }

      // 3. Allocate max_commit_ts batch if Async Commit or 1PC
      maxCommitTs = 0;
      if (useAsync || singleShard1pc) {
        send tso, eTsoAllocBatch, (replyTo = this, count = 4);
        receive {
          case eTsoReply: (br: (ts: int, maxTs: int)) {
            maxCommitTs = br.maxTs;
          }
        }
      }

      // Single-shard 1PC path (self-transfer keeping sum constant, e.g. checking<->savings)
      if (singleShard1pc) {
        send shard0, ePrewrite, (
          replyTo = this, startTs = startTs, primaryShard = 0,
          val = v0, useAsync = false, tryOnePc = true,
          minCommitTs = startTs + 1, maxCommitTs = maxCommitTs
        );
        receive {
          case ePrewriteReply: (pr: (
            shardId: int, status: int, minCommitTs: int, commitTs: int,
            fellBack2pc: bool, lockStartTs: int, lockPrimaryShard: int,
            lockUseAsync: bool, curInterval: int
          )) {
            if (pr.status == 6) {
              announce eSpecWriteComplete, (startTs = startTs, commitTs = pr.commitTs);
              return;
            }
            if (pr.status == 0) {
              // Fell back to 2PC: commit primary
              send tso, eTsoAllocTs, (replyTo = this, minTs = pr.minCommitTs - 1);
              receive {
                case eTsoReply: (cr: (ts: int, maxTs: int)) { commitTs = cr.ts; }
              }
              send shard0, eCommit, (replyTo = this, startTs = startTs, commitTs = commitTs);
              receive {
                case eCommitReply: (cmr: (shardId: int, status: int, commitTs: int)) {
                  if (cmr.status == 0 || cmr.status == 7) {
                    announce eSpecWriteComplete, (startTs = startTs, commitTs = cmr.commitTs);
                  }
                }
              }
            }
          }
        }
        return;
      }

      // 4. Cross-shard bank transfer: shard0 -= delta, shard1 += delta
      minCommitTs = startTs + 1;
      fellBack2pc = false;
      ok0 = false;
      tries = 0;
      while (!ok0 && tries < 3) {
        send shard0, ePrewrite, (
          replyTo = this, startTs = startTs, primaryShard = 0,
          val = v0 - delta, useAsync = useAsync, tryOnePc = false,
          minCommitTs = minCommitTs, maxCommitTs = maxCommitTs
        );
        receive {
          case ePrewriteReply: (pr0: (
            shardId: int, status: int, minCommitTs: int, commitTs: int,
            fellBack2pc: bool, lockStartTs: int, lockPrimaryShard: int,
            lockUseAsync: bool, curInterval: int
          )) {
            if (pr0.status == 0) {
              ok0 = true;
              if (pr0.minCommitTs > minCommitTs) {
                minCommitTs = pr0.minCommitTs;
              }
              if (pr0.fellBack2pc) {
                fellBack2pc = true;
              }
            } else if (pr0.status == 1) {
              ResolveLockSync(0, pr0.lockStartTs, pr0.lockPrimaryShard);
            } else {
              return;
            }
          }
        }
        tries = tries + 1;
      }
      if (!ok0) {
        return;
      }

      // Optional crash right after primary prewrite (tests recovery!)
      if (crashAfterPrimary && !cfg.forceNonAsyncFallback) {
        return;
      }

      // 5. Secondary prewrite on shard1
      ok1 = false;
      tries = 0;
      while (!ok1 && tries < 3) {
        send shard1, ePrewrite, (
          replyTo = this, startTs = startTs, primaryShard = 0,
          val = v1 + delta, useAsync = (useAsync && !fellBack2pc), tryOnePc = false,
          minCommitTs = minCommitTs, maxCommitTs = maxCommitTs
        );
        receive {
          case ePrewriteReply: (pr1: (
            shardId: int, status: int, minCommitTs: int, commitTs: int,
            fellBack2pc: bool, lockStartTs: int, lockPrimaryShard: int,
            lockUseAsync: bool, curInterval: int
          )) {
            if (pr1.status == 0) {
              ok1 = true;
              if (pr1.minCommitTs > minCommitTs) {
                minCommitTs = pr1.minCommitTs;
              }
              if (pr1.fellBack2pc) {
                fellBack2pc = true;
                secInterval = pr1.curInterval;
              }
            } else if (pr1.status == 1) {
              ResolveLockSync(1, pr1.lockStartTs, pr1.lockPrimaryShard);
            } else {
              send shard0, eRollback, (replyTo = this, startTs = startTs);
              receive {
                case eRollbackReply: (rr: (shardId: int, status: int, existingCommitTs: int)) {}
              }
              return;
            }
          }
        }
        tries = tries + 1;
      }
      if (!ok1) {
        send shard0, eRollback, (replyTo = this, startTs = startTs);
        receive {
          case eRollbackReply: (rr: (shardId: int, status: int, existingCommitTs: int)) {}
        }
        return;
      }

      // 6. Phase 2 commit (Async Commit OR 2PC)
      if (useAsync && !fellBack2pc &&
          (!cfg.enforceMaxCommitTsBound || minCommitTs <= maxCommitTs)) {
        commitTs = minCommitTs;
      } else {
        send tso, eTsoAllocTs, (replyTo = this, minTs = minCommitTs - 1);
        receive {
          case eTsoReply: (cr: (ts: int, maxTs: int)) {
            commitTs = cr.ts;
          }
        }
      }

      // Commit primary
      send shard0, eCommit, (replyTo = this, startTs = startTs, commitTs = commitTs);
      receive {
        case eCommitReply: (cm0: (shardId: int, status: int, commitTs: int)) {
          if (cm0.status != 0 && cm0.status != 7) {
            send shard1, eRollback, (replyTo = this, startTs = startTs);
            receive {
              case eRollbackReply: (rr2: (shardId: int, status: int, existingCommitTs: int)) {}
            }
            return;
          }
          commitTs = cm0.commitTs;
        }
      }

      announce eSpecWriteComplete, (startTs = startTs, commitTs = commitTs);

      // Optional Overlapped Rollback: another txn whose start_ts == commitTs rolls back on shard0!
      if (cfg.forceOverlappedRollback) {
        send shard0, eRollback, (replyTo = this, startTs = commitTs);
        receive {
          case eRollbackReply: (orr: (shardId: int, status: int, existingCommitTs: int)) {}
        }
      }

      // Optional M5 crash: primary committed via 2PC while secondary still holds non-async lock
      if (cfg.forceNonAsyncFallback && crashAfterPrimary) {
        return;
      }

      // Commit secondary
      send shard1, eCommit, (replyTo = this, startTs = startTs, commitTs = commitTs);
      receive {
        case eCommitReply: (cm1: (shardId: int, status: int, commitTs: int)) {}
      }

      // Auto-sync secondary Concurrency Manager after unsynced PG interval fallback
      if (secInterval > 0) {
        send tso, eTsoAllocTs, (replyTo = this, minTs = 0);
        receive {
          case eTsoReply: (st: (ts: int, maxTs: int)) {
            syncTs = st.ts;
          }
        }
        send shard1, eSyncMaxTs, (replyTo = this, newMaxTs = syncTs, expectedInterval = secInterval);
        receive {
          case eSyncMaxTsReply: (sr: (shardId: int, status: int, curInterval: int)) {}
        }
      }
    }
  }
}

machine BankReader {
  var readerId: int;
  var tso: machine;
  var shard0: machine;
  var shard1: machine;
  var readTs: int;

  fun ShardOf(sid: int): machine {
    if (sid == 0) {
      return shard0;
    }
    return shard1;
  }

  fun ResolveLockSync(blockedShard: int, lkStartTs: int, lkPrimary: int) {
    var fallback2pc: bool;
    var done: bool;
    var resolvedCts: int;
    var secShard: int;
    fallback2pc = false;
    done = false;
    while (!done) {
      send ShardOf(lkPrimary), eCheckTxnStatus, (
        replyTo = this,
        startTs = lkStartTs,
        callerStartTs = readTs,
        fallback2pc = fallback2pc,
        forceExpire = true
      );
      receive {
        case eCheckTxnStatusReply: (rep: (
          status: int, commitTs: int, minCommitTs: int, useAsync: bool, expired: bool
        )) {
          if (rep.status == 12) {
            resolvedCts = rep.commitTs;
            done = true;
          } else if (rep.status == 8) {
            resolvedCts = 0;
            done = true;
          } else if (rep.status == 1 && rep.useAsync && !fallback2pc) {
            if (lkPrimary == 0) {
              secShard = 1;
            } else {
              secShard = 0;
            }
            send ShardOf(secShard), eCheckSecondaryLock, (replyTo = this, startTs = lkStartTs);
            receive {
              case eCheckSecondaryLockReply: (srep: (
                shardId: int, status: int, commitTs: int, minCommitTs: int
              )) {
                if (srep.status == 14) {
                  fallback2pc = true;
                } else if (srep.status == 12) {
                  resolvedCts = srep.commitTs;
                  done = true;
                } else if (srep.status == 1) {
                  resolvedCts = rep.minCommitTs;
                  if (srep.minCommitTs > resolvedCts) {
                    resolvedCts = srep.minCommitTs;
                  }
                  done = true;
                } else {
                  resolvedCts = 0;
                  done = true;
                }
              }
            }
            if (done) {
              send ShardOf(lkPrimary), eResolveLock, (
                replyTo = this, startTs = lkStartTs, commitTs = resolvedCts
              );
              receive {
                case eResolveLockReply: (r0: (shardId: int, status: int)) {}
              }
              send ShardOf(secShard), eResolveLock, (
                replyTo = this, startTs = lkStartTs, commitTs = resolvedCts
              );
              receive {
                case eResolveLockReply: (r1: (shardId: int, status: int)) {}
              }
              return;
            }
          } else {
            return;
          }
        }
      }
    }
    if (blockedShard != lkPrimary) {
      send ShardOf(blockedShard), eResolveLock, (
        replyTo = this, startTs = lkStartTs, commitTs = resolvedCts
      );
      receive {
        case eResolveLockReply: (r2: (shardId: int, status: int)) {}
      }
    }
  }

  fun ReadShard(sid: int): int {
    var tries: int;
    var outVal: int;
    var got: bool;
    tries = 0;
    outVal = 0;
    got = false;
    while (tries < 6 && !got) {
      send ShardOf(sid), eGet, (replyTo = this, readTs = readTs);
      receive {
        case eGetReply: (rep: (
          shardId: int, status: int, val: int, commitTs: int,
          lockStartTs: int, lockPrimaryShard: int, lockUseAsync: bool
        )) {
          if (rep.status == 10 || rep.status == 11) {
            outVal = rep.val;
            got = true;
          } else if (rep.status == 1) {
            ResolveLockSync(sid, rep.lockStartTs, rep.lockPrimaryShard);
          }
        }
      }
      tries = tries + 1;
    }
    assert got, "Reader failed to resolve lock";
    return outVal;
  }

  start state Run {
    entry (init: (readerId: int, tso: machine, shard0: machine, shard1: machine, reverseOrder: bool)) {
      var v0: int;
      var v1: int;
      readerId = init.readerId;
      tso = init.tso;
      shard0 = init.shard0;
      shard1 = init.shard1;

      announce eSpecSnapshotReadBegin, readerId;
      send tso, eTsoAllocReadTs, this;
      receive {
        case eTsoReply: (tr: (ts: int, maxTs: int)) {
          readTs = tr.ts;
        }
      }

      if (init.reverseOrder) {
        v1 = ReadShard(1);
        v0 = ReadShard(0);
      } else {
        v0 = ReadShard(0);
        v1 = ReadShard(1);
      }
      announce eSpecSnapshotReadDone, (readerId = readerId, readTs = readTs, val0 = v0, val1 = v1);
    }
  }
}
