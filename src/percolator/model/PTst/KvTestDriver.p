// Scenarios for the KvObject model (Proposal A: ADD, Proposal B: versionstamped log).

fun FixedKvCfg(): tKvCfg {
  return (
    updateMaxTsOnRead = true,
    enforceIntervalGuard = true,
    addBaseNewest = true,
    addRaiseMinCommit = true,
    addReapplyOnOwnLock = false,
    addSkipWalk = false,
    addSharedLocks = false,
    prewriteGcFence = true,
    gcFencePos = 2,
    fenceAgeFirst = false,
    vsLockScope = 0,
    vsStartTsInKey = true,
    vsCommitMarker = true,
    vsBlockingLockType = true,
    vsCursorAhead = false,
    // Proposal C as built: the sequence key's lock and its entry locks are one
    // group, resolved together (mode 1). Mode 0 (sequence lock only) is the
    // variant plain entry readers catch (tcKvSeqMode0EntryReaders).
    seqMode = 1,
    seqBaseAtStart = false,
    seqSharedLock = false,
    seqReassignOnRetry = false,
    seqOldOsdAfterPeering = false,
    seqPurgeEarly = false,
    oneBoundRefuse = 3
  );
}

machine KvDriver {
  var tso: machine;
  var objs: seq[machine];
  var countKeys: seq[tKeyRef];
  var cursorAhead: bool;
  var boundMode: int;

  fun SeqConsumer(id: int, polls: int, tailing: bool, cursorTo: machine, notify: machine) {
    new KvSeqConsumer((id = id, tso = tso, objs = objs, polls = polls, tailing = tailing,
                       countKeys = countKeys, cursorTo = cursorTo, notify = notify));
  }

  fun Writer(id: int, kind: int, fast: bool, crashPoint: int, dup: bool, notify: machine) {
    var m: int;
    m = boundMode;
    if (m == 3) {
      // Each writer is a client of its own: one that asks for the refusal, or one that
      // does not (one_pc_bound_retries = 0). Without it a 1PC prewrite over the bound
      // falls back to 2PC, which is also what a refusing client's fourth attempt does,
      // so both paths have to be explored in every case.
      m = choose(2);
    }
    new KvWriter((id = id, tso = tso, objs = objs, kind = kind, fast = fast,
                  crashPoint = crashPoint, dupPrewrite = dup, notify = notify,
                  boundMode = m));
  }

  fun Reader(id: int, reverse: bool, notify: machine) {
    new KvBankReader((readerId = id, tso = tso, objs = objs, reverse = reverse, notify = notify));
  }

  fun Consumer(id: int, polls: int, notify: machine) {
    new KvLogConsumer((id = id, tso = tso, objs = objs, polls = polls, countKeys = countKeys,
                       cursorAhead = cursorAhead, notify = notify));
  }

  start state Run {
    entry (init: (cfg: tKvCfg, scenario: int)) {
      var v0: map[int, int];
      var v1: map[int, int];
      var none: machine;
      var gc: machine;
      var fin: machine;
      var trimmer: machine;
      tso = new TsoOracle();
      cursorAhead = init.cfg.vsCursorAhead;
      boundMode = init.cfg.oneBoundRefuse;
      if (init.scenario >= 20) {
        // Proposal C shard: sequence key, trim key, stats counter on object 0; a key on object 1
        v0[SeqKey()] = 0;
        v0[TrimKey()] = 0;
        v0[21] = 0;
        v1[22] = 0;
      } else if (init.scenario <= 4 || init.scenario == 10 || init.scenario == 11) {
        // bank: a = 100, c = 0, count = 0, aux = 0 on object 0; b = 100 on object 1
        v0[1] = 100;
        v0[4] = 0;
        v0[3] = 0;
        v0[5] = 0;
        v1[2] = 100;
      } else {
        // log shard: counter on object 0, one key on object 1
        v0[21] = 0;
        v1[22] = 0;
      }
      // counters the log consumer adds up: the shard counter and the per-writer ones
      countKeys += (0, (obj = 0, key = 21));
      if (init.scenario == 6) {
        countKeys += (1, (obj = 0, key = 45));
      }
      if (init.scenario == 24) {
        countKeys += (1, (obj = 0, key = 41));
        countKeys += (2, (obj = 0, key = 42));
      }
      if (init.scenario == 9) {
        countKeys += (1, (obj = 0, key = 41));
        countKeys += (2, (obj = 0, key = 42));
        countKeys += (3, (obj = 0, key = 43));
        countKeys += (4, (obj = 0, key = 44));
        countKeys += (5, (obj = 0, key = 45));
      }
      objs += (0, new KvObject((objId = 0, cfg = init.cfg, initExists = true, initVals = v0)));
      objs += (1, new KvObject((objId = 1, cfg = init.cfg, initExists = true, initVals = v1)));

      if (init.scenario == 1) {
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 6, runGc = false, waitDups = 0,
                              bankReaderAfter = true, consumerAfter = false, seqAfter = false, countKeys = countKeys));
        // A: ADD under 1PC, 2PC and Async Commit with a PG interval change on object 0
        new PeeringInjector(objs[0]);
        Writer(1, 1, true, 0, false, fin);   // cross transfer, async, count ADD
        Writer(2, 2, false, 4, false, fin);  // cross transfer, 2PC, all ADD, stalls before commit
        Writer(3, 5, true, 0, false, fin);   // local transfer, 1PC, all ADD
        Writer(4, 4, true, 0, false, fin);   // local transfer, 1PC, RMW + count ADD
        Reader(1, false, fin);
        Reader(2, true, fin);
      } else if (init.scenario == 2) {
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 7, runGc = false, waitDups = 0,
                              bankReaderAfter = true, consumerAfter = false, seqAfter = false, countKeys = countKeys));
        // A: ADD next to ordinary PUT / DELETE transactions on the same counter key
        Writer(1, 3, false, 0, false, fin);  // cross transfer, 2PC, count by RMW PUT
        Writer(2, 5, true, 0, false, fin);   // local transfer, 1PC, all ADD
        Writer(3, 6, true, 0, false, fin);   // rebase: DELETE count, PUT aux (1PC)
        Writer(4, 2, true, 0, false, fin);   // cross transfer, async, all ADD
        Writer(5, 6, false, 0, false, fin);  // rebase, 2PC
        Reader(1, false, fin);
        Reader(2, true, fin);
      } else if (init.scenario == 3) {
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 7, runGc = false, waitDups = 0,
                              bankReaderAfter = true, consumerAfter = false, seqAfter = false, countKeys = countKeys));
        // A: crashes, third-party resolution with TTL expiry, duplicated prewrites
        new PeeringInjector(objs[1]);
        Writer(1, 2, true, 3, true, fin);    // async, all ADD, crash after all prewrites, dup
        Writer(2, 1, false, 2, true, fin);   // 2PC, crash after primary commit, dup
        Writer(3, 5, true, 0, true, fin);    // 1PC all ADD, dup
        Writer(4, 7, false, 1, true, fin);   // 2PC ADD-only, crash after prewrite, dup
        Writer(5, 2, true, 1, false, fin);   // async, all ADD, crash after primary prewrite
        Reader(1, false, fin);
        Reader(2, true, fin);
      } else if (init.scenario == 4) {
        // A: a duplicated ADD-only prewrite delivered after MVCC GC
        gc = new KvGcDriver((tso = tso, objs = objs, waitFor = 4, runGc = true, waitDups = 0, bankReaderAfter = true,
                             consumerAfter = false, seqAfter = false, countKeys = countKeys));
        Writer(1, 7, true, 0, true, gc);      // 1PC ADD-only, dup
        Writer(2, 7, true, 0, false, gc);     // 1PC ADD-only
        Writer(3, 5, true, 0, false, gc);     // 1PC transfer, all ADD
        Reader(1, false, gc);
      } else if (init.scenario == 5) {
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 5, runGc = false, waitDups = 0,
                              bankReaderAfter = false, consumerAfter = true, seqAfter = false, countKeys = countKeys));
        // B: 1PC, Async Commit and 2PC log writers, PG interval change, tailing consumer
        new PeeringInjector(objs[0]);
        Writer(1, 10, true, 0, false, fin);  // RGW-like Put, 1PC
        Writer(2, 11, true, 0, false, fin);  // cross-object, async
        Writer(3, 12, false, 0, false, fin); // cross-object, 2PC, primary on object 1
        Writer(4, 10, true, 0, false, fin);  // RGW-like Put, 1PC
        Consumer(1, 3, fin);
      } else if (init.scenario == 6) {
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 6, runGc = false, waitDups = 0,
                              bankReaderAfter = false, consumerAfter = true, seqAfter = false, countKeys = countKeys));
        // B: crashes, resolvers, duplicated prewrites
        Writer(1, 10, true, 0, true, fin);   // 1PC, dup
        Writer(2, 11, true, 3, true, fin);   // async, crash after all prewrites, dup
        Writer(3, 12, false, 2, true, fin);  // 2PC, crash after primary commit, dup
        Writer(4, 11, true, 2, false, fin);  // async, crash after primary commit
        Writer(5, 16, true, 1, false, fin);  // async, primary on object 1, crash after primary prewrite
        Consumer(1, 3, fin);
      } else if (init.scenario == 7) {
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 5, runGc = false, waitDups = 0,
                              bankReaderAfter = false, consumerAfter = true, seqAfter = false, countKeys = countKeys));
        // B: trimming while a consumer tails
        Writer(1, 10, true, 0, false, fin);
        Writer(2, 11, true, 0, false, fin);
        Writer(3, 13, true, 0, false, fin);  // trimmer (1PC)
        Writer(4, 13, false, 0, false, fin); // trimmer (2PC)
        Consumer(1, 3, fin);
      } else if (init.scenario == 9) {
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 6, runGc = false, waitDups = 0,
                              bankReaderAfter = false, consumerAfter = true, seqAfter = false, countKeys = countKeys));
        // B: log writers that share no key (so nothing serializes them) and whose
        // computed commit timestamps can coincide
        Writer(1, 17, true, 0, false, fin);  // single object, 1PC
        Writer(2, 15, true, 0, false, fin);  // cross-object, async, primary on object 0
        Writer(3, 16, true, 0, false, fin);  // cross-object, async, primary on object 1
        Writer(4, 17, true, 0, false, fin);  // single object, 1PC
        Writer(5, 15, false, 0, false, fin); // cross-object, 2PC
        Consumer(1, 2, fin);
      } else if (init.scenario == 10) {
        // A: a retried 1PC prewrite after MVCC GC, where its own record survives on some
        // keys (a, c newest) and not on others (count under W2's ADD, c under W3's PUT)
        gc = new KvGcDriver((tso = tso, objs = objs, waitFor = 3, runGc = true, waitDups = 1, bankReaderAfter = true,
                             consumerAfter = false, seqAfter = false, countKeys = countKeys));
        Writer(1, 4, true, 0, true, gc);      // 1PC local transfer a -> c + count ADD, dup
        Writer(2, 7, true, 0, false, gc);     // 1PC ADD-only (count, aux)
        Writer(3, 18, true, 0, false, gc);    // 1PC rewrite of c
      } else if (init.scenario == 11) {
        // as 10 without the rewrite of c: the retry's only lost record is the ADD on count
        gc = new KvGcDriver((tso = tso, objs = objs, waitFor = 2, runGc = true, waitDups = 1, bankReaderAfter = true,
                             consumerAfter = false, seqAfter = false, countKeys = countKeys));
        Writer(1, 4, true, 0, true, gc);      // 1PC local transfer a -> c + count ADD, dup
        Writer(2, 7, true, 0, false, gc);     // 1PC ADD-only (count, aux)
      } else if (init.scenario == 20) {
        // C: 1PC, Async Commit (sequence key primary), 2PC (primary on object 1), two-entry
        // writers, PG interval change on the shard, tailing consumer
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 5, runGc = false, waitDups = 0,
                              bankReaderAfter = false, consumerAfter = false, seqAfter = true, countKeys = countKeys));
        new PeeringInjector(objs[0]);
        Writer(1, 20, true, 0, false, fin);
        Writer(2, 21, true, 0, false, fin);
        Writer(3, 22, false, 0, false, fin);
        Writer(4, 23, true, 0, false, fin);
        SeqConsumer(1, 3, true, none, fin);
      } else if (init.scenario == 21) {
        // C: crashes after all prewrites (Async Commit recovery; 2PC rollback, so the number
        // is taken again), a stalled 2PC writer whose commit_ts gets pushed, duplicates
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 5, runGc = false, waitDups = 0,
                              bankReaderAfter = false, consumerAfter = false, seqAfter = true, countKeys = countKeys));
        Writer(1, 21, true, 3, false, fin);
        Writer(2, 22, false, 3, false, fin);
        Writer(3, 20, true, 0, true, fin);
        Writer(4, 21, false, 4, true, fin);
        SeqConsumer(1, 3, true, none, fin);
      } else if (init.scenario == 22) {
        // C: trimming below the consumer's cursor, a snapshot reader racing it, then GC
        gc = new KvGcDriver((tso = tso, objs = objs, waitFor = 5, runGc = true, waitDups = 0,
                             bankReaderAfter = false, consumerAfter = false, seqAfter = true, countKeys = countKeys));
        trimmer = new KvSeqTrimmer((tso = tso, objs = objs, consumers = 1, purgeEarly = init.cfg.seqPurgeEarly,
                                    notify = gc));
        Writer(1, 20, true, 0, false, gc);
        Writer(2, 23, true, 0, false, gc);
        Writer(3, 20, true, 0, false, gc);
        SeqConsumer(1, 2, true, trimmer, gc);
        SeqConsumer(2, 1, false, none, none);
      } else if (init.scenario == 23) {
        // C: a duplicated sequence-only prewrite (sequence key + counter, no ordinary key
        // that could keep a trace) delivered after MVCC GC
        gc = new KvGcDriver((tso = tso, objs = objs, waitFor = 3, runGc = true, waitDups = 1,
                             bankReaderAfter = false, consumerAfter = false, seqAfter = true, countKeys = countKeys));
        Writer(1, 23, true, 0, true, gc);
        Writer(2, 20, true, 0, false, gc);
        Writer(3, 23, true, 0, false, gc);
      } else if (init.scenario == 24) {
        // C: appenders that share only the sequence key (2PC, Async Commit, 1PC)
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 4, runGc = false, waitDups = 0,
                              bankReaderAfter = false, consumerAfter = false, seqAfter = true, countKeys = countKeys));
        Writer(1, 24, false, 0, false, fin);
        Writer(2, 24, true, 0, false, fin);
        Writer(3, 20, true, 0, false, fin);
        SeqConsumer(1, 2, true, none, fin);
      } else if (init.scenario == 25) {
        // C, coordinator's check: 2PC (stalled between commit_ts and commit, primary on the
        // shard and on the other object), Async Commit and 1PC appenders; two readers of the
        // entry keys that never read the sequence key
        fin = new KvGcDriver((tso = tso, objs = objs, waitFor = 6, runGc = false, waitDups = 0,
                              bankReaderAfter = false, consumerAfter = false, seqAfter = true, countKeys = countKeys));
        Writer(1, 21, false, 4, false, fin);
        Writer(2, 22, false, 0, false, fin);
        Writer(3, 21, true, 0, false, fin);
        Writer(4, 20, true, 0, false, fin);
        new KvEntryReader((tso = tso, objs = objs, maxNum = 5, notify = fin));
        new KvEntryReader((tso = tso, objs = objs, maxNum = 5, notify = fin));
      } else if (init.scenario == 8) {
        // B: a duplicated log-only prewrite delivered after MVCC GC
        gc = new KvGcDriver((tso = tso, objs = objs, waitFor = 3, runGc = true, waitDups = 0, bankReaderAfter = false,
                             consumerAfter = true, seqAfter = false, countKeys = countKeys));
        Writer(1, 14, true, 0, true, gc);     // 1PC log-only, dup
        Writer(2, 14, true, 0, false, gc);    // 1PC log-only
        Consumer(1, 1, gc);
      }
    }
  }
}

machine T_KvAddFixedMix { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 1)); } } }
machine T_KvAddFixedPutDelete { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 2)); } } }
machine T_KvAddFixedFaults { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 3)); } } }
machine T_KvAddFixedGcDup { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 4)); } } }
machine T_KvLogFixedMix { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 5)); } } }
machine T_KvLogFixedFaults { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 6)); } } }
machine T_KvLogFixedTrim { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 7)); } } }
machine T_KvLogFixedCollide { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 9)); } } }
machine T_KvAddFixedGcRetry { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 10)); } } }
machine T_KvAddFenceTopGcRetry {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.gcFencePos = 0;
    new KvDriver((cfg = c, scenario = 10)); } }
}
machine T_KvAddBuggyFenceTraceAnswersConflict {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.gcFencePos = 1;
    new KvDriver((cfg = c, scenario = 10)); } }
}
machine T_KvAddBuggyFenceTraceWritesRest {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.gcFencePos = 3;
    new KvDriver((cfg = c, scenario = 11)); } }
}
machine T_KvAddBuggyFenceAgeFirst {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.fenceAgeFirst = true;
    new KvDriver((cfg = c, scenario = 4)); } }
}
machine T_KvLogFixedGcDup { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 8)); } } }

machine T_KvAddBuggyBaseAtStart {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.addBaseNewest = false;
    new KvDriver((cfg = c, scenario = 1)); } }
}
machine T_KvAddBuggyNoRaise {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.addRaiseMinCommit = false;
    new KvDriver((cfg = c, scenario = 1)); } }
}
machine T_KvAddBuggyNoRaiseFaults {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.addRaiseMinCommit = false;
    new KvDriver((cfg = c, scenario = 3)); } }
}
machine T_KvAddBuggyReapplyOnRetry {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.addReapplyOnOwnLock = true;
    new KvDriver((cfg = c, scenario = 3)); } }
}
machine T_KvAddBuggySkipWalk {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.addSkipWalk = true;
    new KvDriver((cfg = c, scenario = 3)); } }
}
machine T_KvAddBuggySharedLocks {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.addSharedLocks = true;
    new KvDriver((cfg = c, scenario = 1)); } }
}
machine T_KvAddBuggyNoGcFence {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.prewriteGcFence = false; c.oneBoundRefuse = 0;
    new KvDriver((cfg = c, scenario = 4)); } }
}
machine T_KvLogBuggyPlaceholderOutsidePrefix {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.vsLockScope = 1;
    new KvDriver((cfg = c, scenario = 5)); } }
}
machine T_KvLogBuggyLockPassAfterCursor {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.vsLockScope = 2;
    new KvDriver((cfg = c, scenario = 5)); } }
}
machine T_KvLogBuggyNoStartTsInKey {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.vsStartTsInKey = false;
    new KvDriver((cfg = c, scenario = 9)); } }
}
machine T_KvLogBuggyNoCommitMarker {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.vsCommitMarker = false;
    new KvDriver((cfg = c, scenario = 6)); } }
}
machine T_KvLogBuggyNoMaxTsOnRead {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.updateMaxTsOnRead = false;
    new KvDriver((cfg = c, scenario = 5)); } }
}
machine T_KvLogBuggyLockOnlyPlaceholder {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.vsBlockingLockType = false;
    new KvDriver((cfg = c, scenario = 5)); } }
}
machine T_KvLogBuggyNoGcFence {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.prewriteGcFence = false; c.oneBoundRefuse = 0;
    new KvDriver((cfg = c, scenario = 8)); } }
}
machine T_KvAddBuggyNoIntervalGuard {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.enforceIntervalGuard = false;
    new KvDriver((cfg = c, scenario = 1)); } }
}
machine T_KvAddBuggyNoRaiseNoIntervalGuard {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.enforceIntervalGuard = false;
    c.addRaiseMinCommit = false; new KvDriver((cfg = c, scenario = 1)); } }
}
machine T_KvLogBuggyCursorAhead {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.vsCursorAhead = true;
    new KvDriver((cfg = c, scenario = 5)); } }
}

// Proposal C
machine T_KvSeqFixedMix {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); 
    new KvDriver((cfg = c, scenario = 20)); } }
}
machine T_KvSeqFixedFaults {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); 
    new KvDriver((cfg = c, scenario = 21)); } }
}
machine T_KvSeqFixedTrim {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); 
    new KvDriver((cfg = c, scenario = 22)); } }
}
machine T_KvSeqFixedGcDup {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); 
    new KvDriver((cfg = c, scenario = 23)); } }
}
machine T_KvSeqBuggyEntriesSeparate {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.seqMode = 2;
    new KvDriver((cfg = c, scenario = 21)); } }
}
machine T_KvSeqBuggyBaseAtStart {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.seqBaseAtStart = true;
    new KvDriver((cfg = c, scenario = 20)); } }
}
// Mode 0: in mode 1 the entry locks alone serialize appenders (a second
// appender computes the same first number and meets the first one's entry
// lock), so the variant is not observable there.
machine T_KvSeqBuggySharedLock {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.seqSharedLock = true; c.seqMode = 0;
    new KvDriver((cfg = c, scenario = 24)); } }
}
machine T_KvSeqFixedDisjoint { start state Init { entry { new KvDriver((cfg = FixedKvCfg(), scenario = 24)); } } }
machine T_KvSeqBuggyReassignOnRetry {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.seqReassignOnRetry = true;
    new KvDriver((cfg = c, scenario = 21)); } }
}
machine T_KvSeqBuggyOldOsd {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.seqOldOsdAfterPeering = true;
    new KvDriver((cfg = c, scenario = 20)); } }
}
machine T_KvSeqBuggyPurgeEarly {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.seqPurgeEarly = true;
    new KvDriver((cfg = c, scenario = 22)); } }
}
machine T_KvSeqBuggyNoMaxTsOnRead {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.updateMaxTsOnRead = false;
    new KvDriver((cfg = c, scenario = 20)); } }
}
machine T_KvSeqBuggyNoGcFence {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.prewriteGcFence = false; c.oneBoundRefuse = 0;
    new KvDriver((cfg = c, scenario = 23)); } }
}
machine T_KvSeqMode0EntryReaders {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.seqMode = 0;
    new KvDriver((cfg = c, scenario = 25)); } }
}
machine T_KvSeqEntryLocksEntryReaders {
  start state Init { entry { var c: tKvCfg; c = FixedKvCfg(); c.seqMode = 1;
    new KvDriver((cfg = c, scenario = 25)); } }
}
