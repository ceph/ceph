// Test drivers orchestrating concurrent writers, snapshot readers, peering interval changes,
// crashes, overlapped rollbacks, and delayed prewrites.

// Concurrent peering fault injector (simulates A->B->A PG interval flip mid-flight).
machine PeeringInjector {
  start state Run {
    entry (target: machine) {
      send target, eOsdPeeringEvent, false;
    }
  }
}

machine PercolatorDriver {
  start state Run {
    entry (cfg: tPercolatorCfg) {
      var tso: machine;
      var s0: machine;
      var s1: machine;
      var w1: machine;
      var w2: machine;
      var r1: machine;
      var r2: machine;
      var initExists1: bool;
      var initSynced1: bool;

      tso = new TsoOracle();
      initExists1 = true;
      initSynced1 = !cfg.forceNonAsyncFallback;

      s0 = new OsdShard((shardId = 0, cfg = cfg, initExists = true, initVal = 100, initSynced = true));
      s1 = new OsdShard((shardId = 1, cfg = cfg, initExists = initExists1, initVal = 100, initSynced = initSynced1));

      if (cfg.forceIntervalChange) {
        // Spawn concurrent A->B->A PG peering interval flip so it can interleave
        // BETWEEN a reader's get() and a writer's Async Commit prewrite()!
        new PeeringInjector(s1);
      }

      if (cfg.forceNonAsyncFallback) {
        w1 = new BankWriter((
          id = 1, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
          delta = 10, useAsync = true, singleShard1pc = false,
          crashAfterPrimary = true, delayPrewriteForRollback = false
        ));
        r1 = new BankReader((readerId = 1, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = false));
        return;
      }

      if (cfg.forceLatePrewriteAfterRollback) {
        w1 = new BankWriter((
          id = 1, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
          delta = 10, useAsync = false, singleShard1pc = false,
          crashAfterPrimary = false, delayPrewriteForRollback = true
        ));
        r1 = new BankReader((readerId = 1, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = false));
        return;
      }

      if (cfg.forceOverlappedRollback) {
        w1 = new BankWriter((
          id = 1, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
          delta = 10, useAsync = true, singleShard1pc = false,
          crashAfterPrimary = false, delayPrewriteForRollback = false
        ));
        r1 = new BankReader((readerId = 1, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = false));
        r2 = new BankReader((readerId = 2, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = true));
        return;
      }

      w1 = new BankWriter((
        id = 1, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
        delta = 10, useAsync = true, singleShard1pc = false,
        crashAfterPrimary = cfg.forceCrashRecovery, delayPrewriteForRollback = false
      ));
      w2 = new BankWriter((
        id = 2, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
        delta = 5, useAsync = true, singleShard1pc = false,
        crashAfterPrimary = false, delayPrewriteForRollback = false
      ));
      r1 = new BankReader((readerId = 1, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = false));
      r2 = new BankReader((readerId = 2, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = true));
    }
  }
}

// Dedicated driver exercising 1PC fast-path/fallback, M4 -ENOENT fresh-object
// creation (initExists1=false), auto_sync_after_fallback, and fixed late-prewrite
// rollback-tombstone fencing concurrently with peering and snapshot reads.
machine OnePcAndFreshObjDriver {
  start state Run {
    entry (cfg: tPercolatorCfg) {
      var tso: machine;
      var s0: machine;
      var s1: machine;

      tso = new TsoOracle();
      // Start with all 200 on shard0 and shard1 non-existent (M4 -ENOENT path)
      s0 = new OsdShard((shardId = 0, cfg = cfg, initExists = true, initVal = 200, initSynced = true));
      s1 = new OsdShard((shardId = 1, cfg = cfg, initExists = false, initVal = 0, initSynced = false));

      new PeeringInjector(s1);

      // w1: creates shard1 from -ENOENT via 2PC fallback + auto_sync_after_fallback
      new BankWriter((
        id = 1, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
        delta = 50, useAsync = true, singleShard1pc = false,
        crashAfterPrimary = false, delayPrewriteForRollback = false
      ));
      // w2: single-shard 1PC transaction on shard0
      new BankWriter((
        id = 2, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
        delta = 0, useAsync = false, singleShard1pc = true,
        crashAfterPrimary = false, delayPrewriteForRollback = false
      ));
      // w3: late-prewrite after rollback tombstone (verifies fixed tombstone fencing)
      new BankWriter((
        id = 3, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
        delta = 10, useAsync = false, singleShard1pc = false,
        crashAfterPrimary = false, delayPrewriteForRollback = true
      ));
      new BankReader((readerId = 1, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = false));
      new BankReader((readerId = 2, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = true));
    }
  }
}

machine UnboundedAsyncDriver {
  start state Run {
    entry (cfg: tPercolatorCfg) {
      var tso: machine;
      var s0: machine;
      var s1: machine;
      var w1: machine;
      var r1: machine;

      tso = new TsoOracle();
      s0 = new OsdShard((shardId = 0, cfg = cfg, initExists = true, initVal = 100, initSynced = true));
      s1 = new OsdShard((shardId = 1, cfg = cfg, initExists = true, initVal = 100, initSynced = true));

      send s0, eSyncMaxTs, (replyTo = this, newMaxTs = 500, expectedInterval = 1);
      receive {
        case eSyncMaxTsReply: (sr: (shardId: int, status: int, curInterval: int)) {}
      }

      w1 = new BankWriter((
        id = 1, tso = tso, shard0 = s0, shard1 = s1, cfg = cfg,
        delta = 10, useAsync = true, singleShard1pc = false,
        crashAfterPrimary = false, delayPrewriteForRollback = false
      ));
      r1 = new BankReader((readerId = 1, tso = tso, shard0 = s0, shard1 = s1, reverseOrder = false));
    }
  }
}

machine T_BuggyNoMaxTsOnRead {
  start state Init {
    entry {
      new PercolatorDriver((
        updateMaxTsOnRead = false, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = true,
        writeRollbackTombstone = true, checkNonAsyncSecondary = true,
        forceIntervalChange = false, forceCrashRecovery = false,
        forceOverlappedRollback = false, forceNonAsyncFallback = false,
        forceLatePrewriteAfterRollback = false
      ));
    }
  }
}

machine T_BuggyNoIntervalGuard {
  start state Init {
    entry {
      new PercolatorDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = false,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = true,
        writeRollbackTombstone = true, checkNonAsyncSecondary = true,
        forceIntervalChange = true, forceCrashRecovery = false,
        forceOverlappedRollback = false, forceNonAsyncFallback = false,
        forceLatePrewriteAfterRollback = false
      ));
    }
  }
}

machine T_BuggyUnboundedAsyncCommit {
  start state Init {
    entry {
      new UnboundedAsyncDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = false, protectOverlappedRollback = true,
        writeRollbackTombstone = true, checkNonAsyncSecondary = true,
        forceIntervalChange = false, forceCrashRecovery = false,
        forceOverlappedRollback = false, forceNonAsyncFallback = false,
        forceLatePrewriteAfterRollback = false
      ));
    }
  }
}

machine T_BuggyClobberOverlappedRollback {
  start state Init {
    entry {
      new PercolatorDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = false,
        writeRollbackTombstone = true, checkNonAsyncSecondary = true,
        forceIntervalChange = false, forceCrashRecovery = false,
        forceOverlappedRollback = true, forceNonAsyncFallback = false,
        forceLatePrewriteAfterRollback = false
      ));
    }
  }
}

machine T_BuggySkipRollbackTombstone {
  start state Init {
    entry {
      new PercolatorDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = true,
        writeRollbackTombstone = false, checkNonAsyncSecondary = true,
        forceIntervalChange = false, forceCrashRecovery = false,
        forceOverlappedRollback = false, forceNonAsyncFallback = false,
        forceLatePrewriteAfterRollback = true
      ));
    }
  }
}

machine T_BuggyNonAsyncSecondaryRollback {
  start state Init {
    entry {
      new PercolatorDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = true,
        writeRollbackTombstone = true, checkNonAsyncSecondary = false,
        forceIntervalChange = false, forceCrashRecovery = false,
        forceOverlappedRollback = false, forceNonAsyncFallback = true,
        forceLatePrewriteAfterRollback = false
      ));
    }
  }
}

machine T_FixedFullFaultMatrix {
  start state Init {
    entry {
      new PercolatorDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = true,
        writeRollbackTombstone = true, checkNonAsyncSecondary = true,
        forceIntervalChange = true, forceCrashRecovery = true,
        forceOverlappedRollback = false, forceNonAsyncFallback = false,
        forceLatePrewriteAfterRollback = false
      ));
    }
  }
}

machine T_FixedNonAsyncAndOverlapped {
  start state Init {
    entry {
      new PercolatorDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = true,
        writeRollbackTombstone = true, checkNonAsyncSecondary = true,
        forceIntervalChange = false, forceCrashRecovery = false,
        forceOverlappedRollback = true, forceNonAsyncFallback = true,
        forceLatePrewriteAfterRollback = false
      ));
    }
  }
}

machine T_FixedMaxCommitTsBound {
  start state Init {
    entry {
      new UnboundedAsyncDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = true,
        writeRollbackTombstone = true, checkNonAsyncSecondary = true,
        forceIntervalChange = false, forceCrashRecovery = false,
        forceOverlappedRollback = false, forceNonAsyncFallback = false,
        forceLatePrewriteAfterRollback = false
      ));
    }
  }
}

machine T_Fixed1pcAndFreshObj {
  start state Init {
    entry {
      new OnePcAndFreshObjDriver((
        updateMaxTsOnRead = true, enforceIntervalGuard = true,
        enforceMaxCommitTsBound = true, protectOverlappedRollback = true,
        writeRollbackTombstone = true, checkNonAsyncSecondary = true,
        forceIntervalChange = true, forceCrashRecovery = false,
        forceOverlappedRollback = false, forceNonAsyncFallback = false,
        forceLatePrewriteAfterRollback = true
      ));
    }
  }
}
