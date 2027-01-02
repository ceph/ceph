/*
 * MON PaxosService (TSOMonitor / PAXOS_TSO) model:
 * Persists (epoch, activeMember, activeInst, baseTs, upperTs, savedUpperTs, drainingEpoch, leaseTtl)
 * via steady-state MON 2PC quorum commits and enforces strict lease mutual exclusion:
 *  - epoch e+1 is NEVER granted until epoch e's holder has explicitly yielded or its
 *    granted lease_ttl_ms has expired;
 *  - standby beacons cannot shrink lease_ttl_ms below the active leader's granted TTL;
 *  - conflicting live instance_id reusing an active member_id is rejected (-EEXIST)
 *    until the active instance yields or its lease_ttl_ms expires.
 */

machine TSOMonitor {
  var cfg: tConfig;
  var epoch: int;
  var activeMember: int;
  var activeInst: int;
  var activeInstLive: bool;
  var baseTs: int;
  var upperTs: int;
  var savedUpperTs: int;
  var drainingEpoch: int;
  var leaseTtl: int;
  var activeGrantedTtl: int;
  var standbys: map[int, int]; // memberId -> latest instId

  fun electNext(excludeMember: int) {
    var picked: int;
    var pickedInst: int;
    var k: int;
    picked = -1;
    pickedInst = -1;
    foreach (k in keys(standbys)) {
      if (k != excludeMember && picked == -1) {
        picked = k;
        pickedInst = standbys[k];
      }
    }
    drainingEpoch = 0;
    if (picked == -1) {
      activeMember = -1;
      activeInst = -1;
      activeInstLive = false;
      activeGrantedTtl = 0;
      return;
    }
    epoch = epoch + 1;
    activeMember = picked;
    activeInst = pickedInst;
    activeInstLive = true;
    activeGrantedTtl = leaseTtl;
    baseTs = savedUpperTs;
    upperTs = baseTs + 4;
    if (upperTs > savedUpperTs) {
      savedUpperTs = upperTs;
    }
    announce eSpecMonGrant, (
      epoch = epoch,
      memberId = activeMember,
      instId = activeInst,
      baseTs = baseTs,
      upperTs = upperTs
    );
  }

  start state Active {
    entry (c: tConfig) {
      cfg = c;
      epoch = 0;
      activeMember = -1;
      activeInst = -1;
      activeInstLive = false;
      baseTs = 0;
      upperTs = 0;
      savedUpperTs = 1;
      drainingEpoch = 0;
      leaseTtl = 25;
      activeGrantedTtl = 0;
    }

    on eGetStatus do (replyTo: machine) {
      send replyTo, eStatusResp, (epoch = epoch, activeMember = activeMember);
    }

    on eBeacon do (req: (memberId: int, instId: int, action: int, reqEpoch: int, reqSeq: int, leaseTtl: int, replyTo: machine)) {
      var granted: bool;
      var isDraining: bool;
      granted = false;

      // P0-1: Standby lease_ttl_ms mutation guard
      if (req.leaseTtl > 0 && req.leaseTtl != leaseTtl) {
        if (cfg.protectActiveLeaseTtl) {
          // Only allow lease_ttl_ms update when no active leader holds a longer lease
          if (activeMember == -1 || req.leaseTtl > leaseTtl) {
            leaseTtl = req.leaseTtl;
          }
        } else {
          // Faulty variant: standby unconditionally shrinks leaseTtl and immediately checks timeout!
          leaseTtl = req.leaseTtl;
          if (activeMember != -1 && req.memberId != activeMember && leaseTtl < activeGrantedTtl) {
            standbys[req.memberId] = req.instId;
            electNext(activeMember);
          }
        }
      }

      if (req.action == 2) {
        // Graceful YIELD (SIGTERM or response to draining=true):
        // Require exact (activeMember, activeInst) match before yielding or mutating standbys.
        if (req.memberId == activeMember && req.instId == activeInst) {
          activeInstLive = false;
          if (drainingEpoch != epoch) {
            standbys -= (req.memberId);
          }
          electNext(req.memberId);
        }
        send req.replyTo, eBeaconReply, (
          epoch = epoch,
          activeMember = activeMember,
          activeInst = activeInst,
          baseTs = baseTs,
          upperTs = upperTs,
          granted = false,
          draining = false,
          reqSeq = req.reqSeq
        );
        return;
      }

      // P0-2: Conflicting live same-ID instance guard (-EEXIST while activeInstLive)
      if (activeMember != -1 && req.memberId == activeMember && req.instId != activeInst) {
        if (cfg.fenceLiveDuplicateSameId && activeInstLive) {
          // Reject conflicting instance_id without renewing active lease or mutating standbys.
          send req.replyTo, eBeaconReply, (
            epoch = epoch,
            activeMember = activeMember,
            activeInst = activeInst,
            baseTs = baseTs,
            upperTs = upperTs,
            granted = false,
            draining = false,
            reqSeq = req.reqSeq
          );
          return;
        }
      }

      standbys[req.memberId] = req.instId;

      if (activeMember == -1) {
        // No leader yet -> elect this member immediately
        epoch = epoch + 1;
        activeMember = req.memberId;
        activeInst = req.instId;
        activeInstLive = true;
        activeGrantedTtl = leaseTtl;
        baseTs = savedUpperTs;
        upperTs = baseTs + 4;
        savedUpperTs = upperTs;
        drainingEpoch = 0;
        granted = true;
        announce eSpecMonGrant, (
          epoch = epoch,
          memberId = activeMember,
          instId = activeInst,
          baseTs = baseTs,
          upperTs = upperTs
        );
      } else if (req.memberId == activeMember) {
        if (req.instId != activeInst) {
          // Reached only when !fenceLiveDuplicateSameId (faulty live takeover or crash-restart without wait)
          if (cfg.useInstanceIdFencing) {
            epoch = epoch + 1;
            activeInst = req.instId;
            activeInstLive = true;
            activeGrantedTtl = leaseTtl;
            baseTs = savedUpperTs;
            upperTs = baseTs + 4;
            savedUpperTs = upperTs;
            drainingEpoch = 0;
            granted = true;
            announce eSpecMonGrant, (
              epoch = epoch,
              memberId = activeMember,
              instId = activeInst,
              baseTs = baseTs,
              upperTs = upperTs
            );
          } else {
            // Faulty variant: ignores instanceId change and re-grants same [baseTs, upperTs)
            activeInst = req.instId;
            activeInstLive = true;
            granted = true;
          }
        } else if (drainingEpoch == epoch) {
          // Admin drain requested for current epoch: do NOT renew/extend; tell leader to yield
          granted = false;
        } else if (req.action == 1) {
          // Active leader requests window extension
          if (!cfg.checkEpochOnExtend || req.reqEpoch == epoch) {
            if (!cfg.checkEpochOnExtend && req.reqEpoch < epoch) {
              // Faulty stale extend overlaps an already-advanced window
              upperTs = upperTs + 4;
              announce eSpecMonGrant, (
                epoch = req.reqEpoch,
                memberId = req.memberId,
                instId = req.instId,
                baseTs = baseTs,
                upperTs = upperTs
              );
              granted = true;
            } else {
              // Safe extension strictly advancing upperTs & savedUpperTs
              upperTs = savedUpperTs + 4;
              savedUpperTs = upperTs;
              granted = true;
              announce eSpecMonGrant, (
                epoch = epoch,
                memberId = activeMember,
                instId = activeInst,
                baseTs = baseTs,
                upperTs = upperTs
              );
            }
          }
        } else {
          // Keepalive heartbeat from current active instance (zero MON commit)
          granted = (req.reqEpoch == epoch);
        }
      } else if (req.action == 1 && !cfg.checkEpochOnExtend) {
        // Faulty variant: stale leader sent EXTEND before observing failover and MON
        // failed to check req.memberId == activeMember && req.reqEpoch == epoch.
        announce eSpecMonGrant, (
          epoch = req.reqEpoch,
          memberId = req.memberId,
          instId = req.instId,
          baseTs = baseTs,
          upperTs = upperTs
        );
        granted = true;
      }

      isDraining = (drainingEpoch == epoch && epoch > 0 &&
                    req.memberId == activeMember && req.instId == activeInst);
      send req.replyTo, eBeaconReply, (
        epoch = epoch,
        activeMember = activeMember,
        activeInst = activeInst,
        baseTs = baseTs,
        upperTs = upperTs,
        granted = granted,
        draining = isDraining,
        reqSeq = req.reqSeq
      );
    }

    on eMonTick do (ev: (expiredMember: int, expiredEpoch: int)) {
      // MON lease_ttl_ms elapsed specifically for (expiredMember, expiredEpoch):
      // fail over ONLY if that exact leader/epoch is still active!
      if (activeMember == ev.expiredMember && epoch == ev.expiredEpoch && activeMember != -1) {
        activeInstLive = false;
        electNext(activeMember);
      }
    }

    on eAdminFail do {
      if (activeMember != -1) {
        if (cfg.useDrainOnAdminFail) {
          // Lease-safe two-phase drain: mark epoch draining and wait for leader YIELD
          // (fast path) or lease_ttl_ms expiry (eMonTick fallback) before promoting standby.
          drainingEpoch = epoch;
        } else {
          // Faulty variant: promotes standby immediately while old leader still holds live lease!
          electNext(activeMember);
        }
      }
    }
  }
}
