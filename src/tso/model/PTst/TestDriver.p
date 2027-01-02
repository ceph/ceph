/*
 * Test Drivers exercising:
 *  - zombie stalls with & without hard RAM window upper-bound fencing,
 *  - zombie stalls with & without local lease-expiry fencing (safe_ttl < lease_ttl_ms),
 *  - same-ID rapid crash-restarts & live same-ID duplicate daemons (P0-2),
 *  - standby lease_ttl_ms shrink attempts (P0-1),
 *  - stale window extensions,
 *  - alloc_read_ts strict monotonicity floor (P1-1),
 *  - graceful SIGTERM yields,
 *  - admin failovers (immediate buggy overlap vs. lease-safe two-phase drain->yield).
 */

machine TsoDriver {
  var mon: TSOMonitor;
  var servers: seq[TSOServer];
  var dupServer: TSOServer;
  var c0: TSOClient;
  var c1: TSOClient;

  start state Run {
    entry (p: (cfg: tConfig,
               injectZombie: bool,
               injectOverflow: bool,
               injectSameIdRestart: bool,
               injectLiveDupSameId: bool,
               injectStandbyShrinkTtl: bool,
               injectStaleExtend: bool,
               injectAdminFail: bool,
               injectYield: bool,
               mixReads: bool)) {
      mon = new TSOMonitor(p.cfg);
      servers += (0, new TSOServer((cfg = p.cfg, id = 0, initInst = 1, mon = mon)));
      servers += (1, new TSOServer((cfg = p.cfg, id = 1, initInst = 1, mon = mon)));
      servers += (2, new TSOServer((cfg = p.cfg, id = 2, initInst = 1, mon = mon)));

      if (p.injectLiveDupSameId) {
        // Spawn a second LIVE daemon accidentally sharing memberId=0 with distinct instId=100!
        dupServer = new TSOServer((cfg = p.cfg, id = 0, initInst = 100, mon = mon));
        servers += (3, dupServer);
      }

      c0 = new TSOClient((cfg = p.cfg, clientId = 0, mon = mon, servers = servers, initTarget = 0, ops = 4, mixReads = p.mixReads));
      c1 = new TSOClient((cfg = p.cfg, clientId = 1, mon = mon, servers = servers, initTarget = sizeof(servers) - 1, ops = 4, mixReads = p.mixReads));

      send c0, eClientStart;
      send c1, eClientStart;

      if (p.injectStandbyShrinkTtl) {
        // Standby sends a beacon advertising a tiny lease_ttl_ms=1 while active leader holds 25!
        send servers[1], eServerShrinkTtlBeacon, 1;
        send servers[2], eServerShrinkTtlBeacon, 1;
      }

      if (p.injectLiveDupSameId) {
        // Both live instances of memberId=0 keep sending heartbeats concurrently
        send servers[0], eServerTriggerBeacon, 0;
        send dupServer, eServerTriggerBeacon, 0;
      }

      if (p.injectZombie) {
        // Pause server 0; local safe_ttl expires causally BEFORE MON's longer lease_ttl_ms
        // (eServerLeaseExpire(true) fences server 0 first, then fires eMonTick for server 0),
        // then zombie wakes up after MON failed over!
        send servers[0], eServerZombiePause;
        send servers[0], eServerLeaseExpire, true;
        send servers[0], eServerZombieResume;
        if (p.injectOverflow) {
          // Force enough requests directly to zombie server 0 to overflow window=4 if unfenced
          send servers[0], eAllocReq, (clientId = 99, reqId = 9901, minTs = 0, isRead = false, replyTo = this);
          send servers[0], eAllocReq, (clientId = 99, reqId = 9902, minTs = 0, isRead = false, replyTo = this);
          send servers[0], eAllocReq, (clientId = 99, reqId = 9903, minTs = 0, isRead = false, replyTo = this);
          send servers[0], eAllocReq, (clientId = 99, reqId = 9904, minTs = 0, isRead = false, replyTo = this);
          send servers[0], eAllocReq, (clientId = 99, reqId = 9905, minTs = 0, isRead = false, replyTo = this);
        }
      }

      if (p.injectSameIdRestart) {
        // SIGKILL server 0 and immediately restart with SAME memberId=0
        send servers[0], eServerCrashRestart;
        send servers[0], eAllocReq, (clientId = 98, reqId = 9801, minTs = 0, isRead = false, replyTo = this);
      }

      if (p.injectStaleExtend) {
        // Server 0 fires EXTEND concurrently with lease expiry + MON failover
        send servers[0], eServerTriggerBeacon, 1;
        send servers[0], eServerLeaseExpire, true;
        send servers[0], eServerTriggerBeacon, 1;
      }

      if (p.injectAdminFail) {
        // Admin requests failover while active server is still live & serving.
        // Without two-phase drain, MON promotes standby immediately while old leader
        // keeps serving -> c0 & c1 observe cross-client real-time ordering violation!
        send mon, eAdminFail;
        send servers[0], eServerTriggerBeacon, 0;
        send servers[1], eServerTriggerBeacon, 0;
        send servers[2], eServerTriggerBeacon, 0;
      }

      if (p.injectYield) {
        // Graceful SIGTERM yield + window extend
        send servers[1], eServerTriggerBeacon, 2;
        send servers[2], eServerTriggerBeacon, 1;
      }
    }

    ignore eAllocResp;
  }
}

machine T_BuggyUnboundedZombie {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = false, useInstanceIdFencing = true, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = false,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = true, strictReadTsFloor = true),
        injectZombie = true, injectOverflow = true, injectSameIdRestart = false,
        injectLiveDupSameId = false, injectStandbyShrinkTtl = false, injectStaleExtend = false,
        injectAdminFail = false, injectYield = false, mixReads = false
      ));
    }
  }
}

machine T_BuggySameIdRestart {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = false, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = true,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = false, strictReadTsFloor = true),
        injectZombie = false, injectOverflow = false, injectSameIdRestart = true,
        injectLiveDupSameId = false, injectStandbyShrinkTtl = false, injectStaleExtend = false,
        injectAdminFail = false, injectYield = false, mixReads = false
      ));
    }
  }
}

machine T_BuggyStaleExtend {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = true, checkEpochOnExtend = false,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = true,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = true, strictReadTsFloor = true),
        injectZombie = false, injectOverflow = false, injectSameIdRestart = false,
        injectLiveDupSameId = false, injectStandbyShrinkTtl = false, injectStaleExtend = true,
        injectAdminFail = false, injectYield = false, mixReads = false
      ));
    }
  }
}

machine T_BuggyAdminFailOverlap {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = true, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = false, useLeaseExpiryFencing = true,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = true, strictReadTsFloor = true),
        injectZombie = false, injectOverflow = false, injectSameIdRestart = false,
        injectLiveDupSameId = false, injectStandbyShrinkTtl = false, injectStaleExtend = false,
        injectAdminFail = true, injectYield = false, mixReads = false
      ));
    }
  }
}

machine T_BuggyUnfencedZombieLease {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = true, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = false,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = true, strictReadTsFloor = true),
        injectZombie = true, injectOverflow = false, injectSameIdRestart = false,
        injectLiveDupSameId = false, injectStandbyShrinkTtl = false, injectStaleExtend = false,
        injectAdminFail = false, injectYield = false, mixReads = false
      ));
    }
  }
}

machine T_BuggyStandbyShrinkTtl {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = true, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = true,
               protectActiveLeaseTtl = false, fenceLiveDuplicateSameId = true, strictReadTsFloor = true),
        injectZombie = false, injectOverflow = false, injectSameIdRestart = false,
        injectLiveDupSameId = false, injectStandbyShrinkTtl = true, injectStaleExtend = false,
        injectAdminFail = false, injectYield = false, mixReads = false
      ));
    }
  }
}

machine T_BuggySameIdLiveTakeover {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = true, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = true,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = false, strictReadTsFloor = true),
        injectZombie = false, injectOverflow = false, injectSameIdRestart = false,
        injectLiveDupSameId = true, injectStandbyShrinkTtl = false, injectStaleExtend = false,
        injectAdminFail = false, injectYield = false, mixReads = false
      ));
    }
  }
}

machine T_BuggyReadTsEquality {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = true, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = true,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = true, strictReadTsFloor = false),
        injectZombie = false, injectOverflow = false, injectSameIdRestart = false,
        injectLiveDupSameId = false, injectStandbyShrinkTtl = false, injectStaleExtend = false,
        injectAdminFail = false, injectYield = false, mixReads = true
      ));
    }
  }
}

machine T_FixedCrashZombieRestart {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = true, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = true,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = true, strictReadTsFloor = true),
        injectZombie = true, injectOverflow = true, injectSameIdRestart = true,
        injectLiveDupSameId = true, injectStandbyShrinkTtl = true, injectStaleExtend = false,
        injectAdminFail = false, injectYield = false, mixReads = true
      ));
    }
  }
}

machine T_FixedFullFaultMatrix {
  start state Init {
    entry {
      new TsoDriver((
        cfg = (useDisjointWindows = true, useInstanceIdFencing = true, checkEpochOnExtend = true,
               enforceClientMonotonicity = true, useDrainOnAdminFail = true, useLeaseExpiryFencing = true,
               protectActiveLeaseTtl = true, fenceLiveDuplicateSameId = true, strictReadTsFloor = true),
        injectZombie = true, injectOverflow = true, injectSameIdRestart = true,
        injectLiveDupSameId = true, injectStandbyShrinkTtl = true, injectStaleExtend = true,
        injectAdminFail = true, injectYield = true, mixReads = true
      ));
    }
  }
}
