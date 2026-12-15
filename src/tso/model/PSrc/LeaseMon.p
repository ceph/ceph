/*
 * Majority-lease model: monitor replicas (LMon) and the committed Paxos log (LLog).
 *
 * Abstraction of Ceph Paxos (see README for file:line references):
 *  - one committed log; every replica applies it in order, at its own pace,
 *    durably and monotonically (a restart keeps the applied state);
 *  - version v+1 is committed only while there is a leader and a majority of
 *    the monmap in force at version v has APPLIED version v;
 *  - committing does not mean any replica (the leader included) has applied
 *    the new version; replicas may lag arbitrarily, be down, or be removed
 *    from the monmap and keep running on their old applied state;
 *  - every replica answers keepalives from its applied state, with or without
 *    a leader, in or out of quorum (R1/R2).
 */

machine LMon {
  var cfg: tLeaseCfg;
  var id: int;
  var log: LLog;
  var applied: tMap;
  var history: seq[tMap];
  var pending: map[int, tMap];
  var down: bool;
  var isolated: bool;

  // A lazy replica decides once per opportunity whether to catch up; when it
  // does, it applies every committed version it has received, in order.
  fun tryApply(force: bool) {
    if (cfg.lazyApply && !force && $) {
      return;
    }
    while (!down && !isolated && ((applied.ver + 1) in pending)) {
      applied = pending[applied.ver + 1];
      pending -= (applied.ver);
      history += (sizeof(history), applied);
      send log, eLApplied, (mon = id, ver = applied.ver);
    }
  }

  start state Init {
    entry (p: (cfg: tLeaseCfg, id: int, log: LLog, init: tMap)) {
      cfg = p.cfg;
      id = p.id;
      log = p.log;
      applied = p.init;
      history += (0, applied);
      down = false;
      isolated = false;
      goto Serving;
    }
  }

  state Serving {
    on eLCommit do (m: tMap) {
      if (m.ver > applied.ver) {
        pending[m.ver] = m;
      }
      if (!cfg.lazyApply) {
        tryApply(false);
      }
    }

    on eLKeepalive do (k: (d: int, inst: int, epoch: int, mm: int, sendTime: int, replyTo: machine)) {
      var yes: bool;
      if (down) {
        return;
      }
      // R2: YES iff the APPLIED map names (epoch, instance) as the active and the
      // requester's monmap epoch equals the applied monmap epoch.
      yes = (applied.epoch > 0 && applied.epoch == k.epoch &&
             applied.active == k.d && applied.inst == k.inst &&
             (cfg.noMonmapRule || applied.mm == k.mm));
      send k.replyTo, eLKaReply, (mon = id, d = k.d, inst = k.inst, epoch = k.epoch, mm = k.mm,
                                  sendTime = k.sendTime, yes = yes, st = applied);
    }

    on eLSync do (t: machine) {
      if (!down) {
        tryApply(true);
      }
      send t, eLSyncAck;
    }

    on eLPoke do {
      if (!down) {
        tryApply(false);
      }
    }

    on eLStatusReq do (who: machine) {
      if (!down) {
        send who, eLStatusResp, (epoch = applied.epoch, active = applied.active);
      }
    }

    on eLFault do (f: tFault) {
      var k: int;
      var i: int;
      if (f.kind == FK_MON_ISOLATE) {
        isolated = true;
      } else if (f.kind == FK_MON_REJOIN) {
        isolated = false;
      } else if (f.kind == FK_MON_CRASH) {
        down = true;
      } else if (f.kind == FK_MON_RESTART) {
        down = false;
        if (cfg.lossyMonRestart && sizeof(history) > 1) {
          // B6: applied state lost / restored from an older copy. The newer
          // versions are re-learned from peers later (they go back to pending).
          k = choose(sizeof(history) - 1);
          i = sizeof(history) - 1;
          while (i > k) {
            pending[history[i].ver] = history[i];
            history -= (i);
            i = i - 1;
          }
          applied = history[k];
        }
      }
    }
  }
}

machine LLog {
  var cfg: tLeaseCfg;
  var hist: seq[tMap];
  var acked: map[int, int];
  var hasLeader: bool;
  var mons: seq[LMon];
  var registry: map[int, int];  // daemon id -> latest instance id
  var yields: seq[tDaemonReq];
  var extends: seq[tDaemonReq];
  var wantPromote: int;
  var wantDrain: bool;
  var wantTtl: int;
  var monOps: seq[tFault];

  fun cur(): tMap {
    return hist[sizeof(hist) - 1];
  }

  fun canCommit(): bool {
    var c: tMap;
    var m: int;
    var cnt: int;
    if (!hasLeader) {
      return false;
    }
    c = cur();
    cnt = 0;
    foreach (m in c.members) {
      if ((m in acked) && acked[m] >= c.ver) {
        cnt = cnt + 1;
      }
    }
    return cnt * 2 > sizeof(c.members);
  }

  fun nextVersion(): tMap {
    var n: tMap;
    n = cur();
    n.ver = n.ver + 1;
    return n;
  }

  fun commit(n: tMap, newMon: int) {
    var c: tMap;
    var m: int;
    var i: int;
    var dest: set[int];
    c = cur();
    hist += (sizeof(hist), n);
    dest = c.members;
    foreach (m in n.members) {
      dest += (m);
    }
    if (newMon >= 0) {
      // a new monitor syncs the whole history first
      i = 1;
      while (i < sizeof(hist) - 1) {
        send mons[newMon], eLCommit, hist[i];
        i = i + 1;
      }
    }
    foreach (m in dest) {
      send mons[m], eLCommit, n;
    }
  }

  fun promote(exclude: int, skip: bool): bool {
    var c: tMap;
    var n: tMap;
    var cands: seq[int];
    var d: int;
    var pick: int;
    c = cur();
    foreach (d in keys(registry)) {
      if (d != exclude && !(d == c.active && registry[d] == c.inst)) {
        cands += (sizeof(cands), d);
      }
    }
    if (sizeof(cands) == 0) {
      return false;
    }
    pick = cands[choose(sizeof(cands))];
    n = nextVersion();
    n.epoch = c.epoch + 1;
    n.active = pick;
    n.inst = registry[pick];
    n.base = c.saved;
    n.upper = n.base + cfg.window;
    n.saved = n.upper;
    n.ttl = c.cfgTtl;
    n.draining = false;
    n.olderDead = false;
    if (skip) {
      n.qwait = 0;
    } else if (cfg.predTtlOnly || c.olderDead) {
      n.qwait = c.ttl;
    } else {
      // every epoch since the last one known dead may still hold a lease
      n.qwait = LMaxi(c.ttl, c.qwait);
    }
    commit(n, -1);
    announce eSpecMonGrant, (epoch = n.epoch, memberId = n.active, instId = n.inst,
                             baseTs = n.base, upperTs = n.upper);
    return true;
  }

  fun commitOne(): bool {
    var r: tDaemonReq;
    var c: tMap;
    var n: tMap;
    var f: tFault;
    var skip: bool;
    c = cur();
    while (sizeof(yields) > 0) {
      r = yields[0];
      yields -= (0);
      if (r.epoch == c.epoch && r.d == c.active && r.inst == c.inst) {
        // R6: the yielder has fenced itself. Its successor may skip the
        // quarantine only if the yielder had nothing left to wait out.
        skip = cfg.alwaysSkipOnYield || r.done || c.qwait == 0;
        if (promote(r.d, skip)) {
          return true;
        }
      }
    }
    if (wantDrain) {
      wantDrain = false;
      if (c.active >= 0 && !c.draining) {
        n = nextVersion();
        n.draining = true;
        commit(n, -1);
        return true;
      }
    }
    if (wantTtl > 0) {
      n = nextVersion();
      n.cfgTtl = wantTtl;
      if (wantTtl > n.ttl) {
        n.ttl = wantTtl;   // active_lease_ttl_ms only ever grows within an epoch
      }
      wantTtl = 0;
      commit(n, -1);
      return true;
    }
    while (sizeof(monOps) > 0) {
      f = monOps[0];
      monOps -= (0);
      if (f.kind == FK_MON_ADD && !(f.arg in c.members)) {
        n = nextVersion();
        n.mm = c.mm + 1;
        n.members += (f.arg);
        commit(n, f.arg);
        return true;
      }
      if (f.kind == FK_MON_REMOVE && (f.arg in c.members) && sizeof(c.members) > 1) {
        n = nextVersion();
        n.mm = c.mm + 1;
        n.members -= (f.arg);
        commit(n, -1);
        return true;
      }
    }
    if (wantPromote > 0) {
      wantPromote = wantPromote - 1;
      if (promote(-1, false)) {
        return true;
      }
    }
    while (sizeof(extends) > 0) {
      r = extends[0];
      extends -= (0);
      if (r.epoch == c.epoch && r.d == c.active && r.inst == c.inst && !c.draining) {
        n = nextVersion();
        n.upper = c.saved + cfg.window;
        n.saved = n.upper;
        n.olderDead = c.olderDead || r.done;
        extends = default(seq[tDaemonReq]);   // one extension serves all queued duplicates
        commit(n, -1);
        announce eSpecMonGrant, (epoch = n.epoch, memberId = n.active, instId = n.inst,
                                 baseTs = n.base, upperTs = n.upper);
        return true;
      }
    }
    return false;
  }

  fun progress() {
    var did: bool;
    did = true;
    while (did && canCommit()) {
      did = commitOne();
    }
  }

  start state Init {
    entry (p: (cfg: tLeaseCfg, init: tMap)) {
      var d: int;
      var empty: tMap;
      cfg = p.cfg;
      hasLeader = true;
      hist += (0, empty);
      hist += (1, p.init);
      d = 0;
      while (d < cfg.numDaemons) {
        registry[d] = 1;
        d = d + 1;
      }
      foreach (d in p.init.members) {
        acked[d] = 1;
      }
      wantPromote = 0;
      wantDrain = false;
      wantTtl = 0;
      announce eSpecMonGrant, (epoch = p.init.epoch, memberId = p.init.active, instId = p.init.inst,
                               baseTs = p.init.base, upperTs = p.init.upper);
    }
    on eLInitMons do (ms: seq[LMon]) {
      mons = ms;
      goto Leading;
    }
    defer eLApplied, eLRegister, eLYield, eLExtend, eLFault, eLSync, eLPoke, eLStatusReq;
  }

  state Leading {
    on eLApplied do (a: (mon: int, ver: int)) {
      if (!(a.mon in acked) || acked[a.mon] < a.ver) {
        acked[a.mon] = a.ver;
      }
      progress();
    }
    on eLRegister do (r: (d: int, inst: int)) {
      registry[r.d] = r.inst;
    }
    on eLYield do (r: tDaemonReq) {
      yields += (sizeof(yields), r);
      progress();
    }
    on eLExtend do (r: tDaemonReq) {
      extends += (sizeof(extends), r);
      progress();
    }
    on eLFault do (f: tFault) {
      if (f.kind == FK_PROMOTE) {
        wantPromote = wantPromote + 1;
      } else if (f.kind == FK_LEADER_LOSS) {
        hasLeader = false;
      } else if (f.kind == FK_LEADER_UP) {
        hasLeader = true;
      } else if (f.kind == FK_DRAIN) {
        wantDrain = true;
      } else if (f.kind == FK_SET_TTL) {
        wantTtl = f.arg;
      } else if (f.kind == FK_MON_ADD || f.kind == FK_MON_REMOVE) {
        monOps += (sizeof(monOps), f);
      }
      progress();
    }
    on eLSync do (t: machine) {
      progress();
      send t, eLSyncAck;
    }
    on eLPoke do {
      progress();
    }
    on eLStatusReq do (who: machine) {
      send who, eLStatusResp, (epoch = cur().epoch, active = cur().active);
    }
  }
}
