/*
 * TSO Server (rados::tso::Server / ceph-tso) model:
 * Maintains an isolated in-memory atomic counter bounded by [baseTs, myUpperTs)
 * and a local monotonic lease timer (safe_ttl < MON lease_ttl_ms, anchored to
 * send_start_ms via beaconSeq so delayed pre-pause replies cannot resurrect a lease).
 */

machine TSOServer {
  var cfg: tConfig;
  var myId: int;
  var instId: int;
  var mon: TSOMonitor;

  var isLeader: bool;
  var leaseLive: bool;
  var myEpoch: int;
  var nextTs: int;
  var myUpperTs: int;
  var knownActive: int;
  var paused: bool;
  var beaconSeq: int;
  var minValidSeq: int;

  fun sendBeaconWithTtl(action: int, reqEpoch: int, ttl: int) {
    beaconSeq = beaconSeq + 1;
    send mon, eBeacon, (
      memberId = myId,
      instId = instId,
      action = action,
      reqEpoch = reqEpoch,
      reqSeq = beaconSeq,
      leaseTtl = ttl,
      replyTo = this
    );
  }

  fun sendBeacon(action: int, reqEpoch: int) {
    sendBeaconWithTtl(action, reqEpoch, 25);
  }

  start state Running {
    entry (init: (cfg: tConfig, id: int, initInst: int, mon: TSOMonitor)) {
      cfg = init.cfg;
      myId = init.id;
      mon = init.mon;
      instId = init.initInst;
      isLeader = false;
      leaseLive = false;
      myEpoch = 0;
      nextTs = 0;
      myUpperTs = 0;
      knownActive = -1;
      paused = false;
      beaconSeq = 0;
      minValidSeq = 0;

      // Initial startup beacon
      sendBeacon(0, 0);
    }

    on eServerTriggerBeacon do (action: int) {
      if (paused) {
        return;
      }
      if (action == 2) {
        // Graceful shutdown: fence local serving BEFORE sending YIELD to MON
        isLeader = false;
        leaseLive = false;
        minValidSeq = beaconSeq + 1;
      }
      sendBeacon(action, myEpoch);
    }

    on eServerShrinkTtlBeacon do (ttl: int) {
      if (paused) {
        return;
      }
      sendBeaconWithTtl(0, myEpoch, ttl);
    }

    on eServerCrashRestart do {
      // SIGKILL wipes all RAM state; process restarts immediately with SAME myId
      // and a fresh instId (representing new rados instance_id + monotonic nonce).
      var deadEp: int;
      deadEp = myEpoch;
      instId = instId + 1;
      isLeader = false;
      leaseLive = false;
      myEpoch = 0;
      nextTs = 0;
      myUpperTs = 0;
      paused = false;
      minValidSeq = beaconSeq + 1;
      if (cfg.fenceLiveDuplicateSameId && deadEp > 0) {
        // After SIGKILL, dead instance stops heartbeating and MON lease_ttl_ms expires
        send mon, eMonTick, (expiredMember = myId, expiredEpoch = deadEp);
      }
      sendBeacon(0, 0);
    }

    on eServerZombiePause do {
      // Simulate GC/CPU stall or partition: node stops beaconing while keeping
      // its cached RAM leader state (isLeader, myEpoch, nextTs, myUpperTs).
      paused = true;
    }

    on eServerLeaseExpire do (triggerMonTick: bool) {
      // Local monotonic safe_ttl (< MON lease_ttl_ms) elapsed for this server's epoch.
      // Because new_deadline = send_start_ms + safe_ttl, any in-flight beacon sent
      // before this expiry (reqSeq <= beaconSeq) can never produce a live deadline.
      var expiredEp: int;
      expiredEp = myEpoch;
      if (cfg.useLeaseExpiryFencing) {
        leaseLive = false;
        isLeader = false;
        minValidSeq = beaconSeq + 1;
      }
      if (triggerMonTick && expiredEp > 0) {
        // Causally after local safe_ttl expired, MON's longer lease_ttl_ms elapses for (myId, expiredEp).
        send mon, eMonTick, (expiredMember = myId, expiredEpoch = expiredEp);
      }
    }

    on eServerZombieResume do {
      paused = false;
    }

    on eBeaconReply do (rep: (epoch: int, activeMember: int, activeInst: int, baseTs: int, upperTs: int, granted: bool, draining: bool, reqSeq: int)) {
      knownActive = rep.activeMember;
      if (cfg.useLeaseExpiryFencing && rep.reqSeq < minValidSeq) {
        // Stale delayed reply from before lease expiry or yield (send_start_ms + safe_ttl <= now)
        return;
      }
      if (rep.activeMember == myId && rep.activeInst == instId) {
        if (rep.draining) {
          // Two-phase admin drain: immediately fence local serving and send YIELD!
          isLeader = false;
          leaseLive = false;
          minValidSeq = beaconSeq + 1;
          if (!paused) {
            sendBeacon(2, myEpoch);
          }
          return;
        }
        if (rep.epoch > myEpoch) {
          // Promoted to a new epoch with fresh disjoint window
          myEpoch = rep.epoch;
          nextTs = rep.baseTs;
          myUpperTs = rep.upperTs;
          isLeader = true;
          leaseLive = true;
        } else if (rep.epoch == myEpoch && rep.upperTs > myUpperTs) {
          // Window extended in place without resetting nextTs
          myUpperTs = rep.upperTs;
          isLeader = true;
          leaseLive = true;
        } else if (rep.granted && !isLeader) {
          // Faulty restart path: MON re-granted same epoch/window to restarted instance
          myEpoch = rep.epoch;
          nextTs = rep.baseTs;
          myUpperTs = rep.upperTs;
          isLeader = true;
          leaseLive = true;
        } else if (rep.epoch == myEpoch && rep.granted) {
          leaseLive = true;
        }
      } else {
        if (rep.granted && !cfg.checkEpochOnExtend) {
          // Faulty stale extend reply accepted by demoted node
          myUpperTs = rep.upperTs;
          isLeader = true;
          leaseLive = true;
        } else {
          isLeader = false;
          leaseLive = false;
        }
      }
    }

    on eAllocReq do (req: (clientId: int, reqId: int, minTs: int, isRead: bool, replyTo: machine)) {
      var cand: int;
      if (!isLeader || (cfg.useLeaseExpiryFencing && !leaseLive)) {
        send req.replyTo, eAllocResp, (
          ok = false,
          reqId = req.reqId,
          ts = 0,
          epoch = myEpoch,
          redirectMember = knownActive
        );
        return;
      }

      if (req.isRead && !cfg.strictReadTsFloor && req.minTs > 0) {
        // Faulty read-ts equality case: stale/non-advancing read returns ts == minTs
        // to test whether TSOClient's >= floor check wrongly accepts read_ts == write_ts.
        cand = req.minTs;
        send req.replyTo, eAllocResp, (
          ok = true,
          reqId = req.reqId,
          ts = cand,
          epoch = myEpoch,
          redirectMember = myId
        );
        return;
      }

      cand = nextTs;
      if (req.minTs + 1 > cand) {
        cand = req.minTs + 1;
      }

      if (cfg.useDisjointWindows) {
        // Hard RAM fence: NEVER issue >= myUpperTs
        if (cand >= myUpperTs) {
          if (!paused) {
            sendBeacon(1, myEpoch);
          }
          send req.replyTo, eAllocResp, (
            ok = false,
            reqId = req.reqId,
            ts = 0,
            epoch = myEpoch,
            redirectMember = myId
          );
          return;
        }
      }

      // Issue timestamp from RAM counter (write or read-snapshot)
      nextTs = cand + 1;
      if (!req.isRead) {
        announce eSpecTsIssued, (
          clientId = req.clientId,
          memberId = myId,
          epoch = myEpoch,
          ts = cand
        );
      }
      send req.replyTo, eAllocResp, (
        ok = true,
        reqId = req.reqId,
        ts = cand,
        epoch = myEpoch,
        redirectMember = myId
      );
    }
  }
}
