/*
 * Majority-lease model: LHost = every ceph-tso daemon of the domain plus the
 * global clock `now`. Keeping the daemons and the clock in one machine is what
 * lets a daemon test "now < deadline" atomically with issuing a timestamp
 * (the assumption "the active never serves after its own deadline"). The
 * daemons still talk to the monitors only by messages; answers can be held
 * back and delivered in any order (netReorder), so a daemon's receive time of
 * an answer is unrelated to the time the monitor produced it.
 *
 *  R1  each tick every live, connected daemon sends a keepalive to every
 *      monitor of the monmap it holds;
 *  R3  per monitor, the latest SEND time of a keepalive answered YES at the
 *      daemon's (epoch, instance, monmap epoch); deadline = m-th most recent
 *      of those (members of that monmap only) + ttl;
 *  R5  the active of E may serve from (receive time of its first YES
 *      majority) + qwait, qwait committed by the leader with the epoch;
 *  R6  SIGTERM and drain: fence, then yield carrying "quarantine done".
 */

machine LHost {
  var cfg: tLeaseCfg;
  var mons: seq[LMon];
  var log: LLog;
  var now: int;

  var alive: map[int, bool];
  var partitioned: map[int, bool];
  var inst: map[int, int];
  var kEpoch: map[int, int];
  var knownActive: map[int, int];
  var isActive: map[int, bool];
  var fenced: map[int, bool];
  var nextTs: map[int, int];
  var upper: map[int, int];
  var ttl: map[int, int];
  var qwait: map[int, int];
  var majorityAt: map[int, int];
  var learnedAt: map[int, int];
  var mm: map[int, int];
  var members: map[int, set[int]];
  var yesSend: map[int, map[int, int]];
  var yesRecv: map[int, map[int, int]];
  var stash: seq[tKaReply];
  var seenMm: map[int, tMap];
  var deferredMap: map[int, tMap]; // !stepDown: newer epoch seen while still holding a lease
  var floorDl: map[int, int];      // keepDeadlineFloor: deadline kept across monmap changes
  var gapTicks: seq[int];          // goal 4: ticks at which active 0 had no valid lease
  var goal4Serving: bool;          // goal 4: active 0 has had a valid lease at some tick
  var cut: set[int];
  var mmFrozen: set[int];          // daemons whose monmap subscription is stalled               // d*10+m links that are down   // newest monmap seen in an answer, not yet adopted

  // positive-scenario bookkeeping
  var maxServedEpoch: int;
  var lastServe: map[int, int];
  var servedNewEpochBy: set[int];

  fun resetDaemon(d: int) {
    var empty: map[int, int];
    kEpoch[d] = 0;
    knownActive[d] = -1;
    isActive[d] = false;
    fenced[d] = false;
    nextTs[d] = 0;
    upper[d] = 0;
    ttl[d] = 0;
    qwait[d] = 0;
    majorityAt[d] = -1;
    learnedAt[d] = -1;
    floorDl[d] = -1;
    yesSend[d] = empty;
    yesRecv[d] = empty;
  }

  fun clearYes(d: int) {
    var empty: map[int, int];
    yesSend[d] = empty;
    yesRecv[d] = empty;
  }

  fun need(d: int): int {
    return sizeof(members[d]) / 2 + 1;
  }

  fun countYes(d: int): int {
    var m: int;
    var c: int;
    c = 0;
    foreach (m in members[d]) {
      if (m in yesSend[d]) {
        c = c + 1;
      }
    }
    return c;
  }

  fun deadline(d: int): int {
    var vals: seq[int];
    var src: map[int, int];
    var m: int;
    var n: int;
    var k: int;
    var i: int;
    var bi: int;
    if (cfg.useRecvTime) {
      src = yesRecv[d];
    } else {
      src = yesSend[d];
    }
    foreach (m in members[d]) {
      if (m in src) {
        vals += (sizeof(vals), src[m]);
      }
    }
    n = need(d);
    if (cfg.countMinority) {
      n = 1;
    }
    if (sizeof(members[d]) == 0 || sizeof(vals) < n) {
      return -1;
    }
    // drop the (n-1) most recent, then the most recent left is the n-th most recent
    k = 0;
    while (k < n) {
      bi = 0;
      i = 1;
      while (i < sizeof(vals)) {
        if (vals[i] > vals[bi]) {
          bi = i;
        }
        i = i + 1;
      }
      if (k == n - 1) {
        return vals[bi] + ttl[d];
      }
      vals -= (bi);
      k = k + 1;
    }
    return -1;
  }

  fun quarEnd(d: int): int {
    if (cfg.quarantineMode == 1) {
      return majorityAt[d];
    }
    if (cfg.quarantineMode == 2) {
      return learnedAt[d] + qwait[d];
    }
    return majorityAt[d] + qwait[d];
  }

  fun quarantineDone(d: int): bool {
    return majorityAt[d] >= 0 && now >= quarEnd(d);
  }

  fun effDeadline(d: int): int {
    var dl: int;
    dl = deadline(d);
    if (cfg.keepDeadlineFloor && floorDl[d] > dl) {
      dl = floorDl[d];
    }
    return dl;
  }

  fun leaseValid(d: int): bool {
    return alive[d] && isActive[d] && !fenced[d] && quarantineDone(d) && now < effDeadline(d);
  }

  fun fenceAndYield(d: int) {
    fenced[d] = true;
    if (!partitioned[d]) {
      send log, eLYield, (d = d, inst = inst[d], epoch = kEpoch[d], done = quarantineDone(d));
    }
  }

  fun handleReply(r: tKaReply) {
    var d: int;
    var s: map[int, int];
    d = r.d;
    if (!alive[d] || partitioned[d] || r.inst != inst[d] || ((d * 10 + r.mon) in cut)) {
      return;
    }
    // monmap catch-up. Fixed protocol: answers carry the monitor's monmap (R2), so
    // the daemon can always catch up from them (lazyMonmap: at a later tick).
    // B5: answers carry no monmap; seenMm then stands for the monclient
    // subscription, which FK_MMSUB_FREEZE can stall.
    if (r.st.mm > mm[d]) {
      if (cfg.lazyMonmap) {
        if (!(d in seenMm) || seenMm[d].mm < r.st.mm) {
          seenMm[d] = r.st;
        }
      } else {
        adoptMonmap(d, r.st);
      }
    }
    // TSO map catch-up
    if (r.st.epoch > kEpoch[d]) {
      if (!cfg.stepDown && leaseValid(d)) {
        if (!(d in deferredMap) || deferredMap[d].epoch < r.st.epoch) {
          deferredMap[d] = r.st;
        }
      } else {
        adoptEpoch(d, r.st);
      }
    } else if (r.st.epoch == kEpoch[d] && isActive[d] && r.st.active == d && r.st.inst == inst[d]) {
      if (r.st.upper > upper[d]) {
        upper[d] = r.st.upper;
      }
      if (r.st.ttl > ttl[d]) {
        ttl[d] = r.st.ttl;
      }
      if (r.st.draining && !fenced[d]) {
        fenceAndYield(d);   // two-phase drain, phase 2
      }
    }
    // R3: remember the latest SEND time of a keepalive answered YES for exactly
    // our (epoch, instance, monmap epoch).
    if (r.yes && isActive[d] && r.epoch == kEpoch[d] && (cfg.noMonmapRule || r.mm == mm[d])) {
      s = yesSend[d];
      if (!(r.mon in s) || s[r.mon] < r.sendTime) {
        s[r.mon] = r.sendTime;
      }
      yesSend[d] = s;
      s = yesRecv[d];
      s[r.mon] = now;
      yesRecv[d] = s;
      if (majorityAt[d] < 0 && countYes(d) >= need(d)) {
        majorityAt[d] = now;   // R5: quarantine counts from this receive time
      }
    }
  }

  fun newestActive(): int {
    var d: int;
    var best: int;
    best = -1;
    d = 0;
    while (d < cfg.numDaemons) {
      if (alive[d] && isActive[d] && !fenced[d] && !partitioned[d] && (best < 0 || kEpoch[d] > kEpoch[best])) {
        best = d;
      }
      d = d + 1;
    }
    return best;
  }

  fun adoptEpoch(d: int, st: tMap) {
    if (st.epoch <= kEpoch[d]) {
      return;
    }
    if (d in deferredMap) {
      deferredMap -= (d);
    }
    kEpoch[d] = st.epoch;
    knownActive[d] = st.active;
    clearYes(d);
    if (!cfg.floorAcrossEpoch) {
      floorDl[d] = -1;
    }
    majorityAt[d] = -1;
    fenced[d] = false;
    if (st.active == d && st.inst == inst[d]) {
      isActive[d] = true;
      nextTs[d] = st.base;
      upper[d] = st.upper;
      ttl[d] = st.ttl;
      qwait[d] = st.qwait;
      learnedAt[d] = now;
    } else {
      isActive[d] = false;
    }
  }

  fun adoptMonmap(d: int, st: tMap) {
    if (st.mm > mm[d]) {
      if (cfg.keepDeadlineFloor && isActive[d]) {
        floorDl[d] = effDeadline(d);   // computed under the old monmap, before clearing
      }
      mm[d] = st.mm;
      members[d] = st.members;
      if (!cfg.noMonmapRule && !cfg.mixMonmapYes) {
        clearYes(d);
      }
    }
  }

  fun flushStash() {
    var keep: seq[tKaReply];
    var i: int;
    i = 0;
    while (i < sizeof(stash)) {
      if ($) {
        handleReply(stash[i]);
      } else {
        keep += (sizeof(keep), stash[i]);
      }
      i = i + 1;
    }
    stash = keep;
  }

  start state Init {
    entry (p: (cfg: tLeaseCfg, mons: seq[LMon], log: LLog, init: tMap)) {
      var d: int;
      cfg = p.cfg;
      mons = p.mons;
      log = p.log;
      now = 0;
      maxServedEpoch = 0;
      d = 0;
      while (d < cfg.numDaemons) {
        alive[d] = true;
        partitioned[d] = false;
        inst[d] = 1;
        mm[d] = p.init.mm;
        members[d] = p.init.members;
        lastServe[d] = -1;
        resetDaemon(d);
        d = d + 1;
      }
      goto Running;
    }
  }

  state Running {
    on eLTick do (t: (t: int, ticker: machine, ack: bool)) {
      var d: int;
      var m: int;
      now = t.t;
      if (cfg.goal == 4) {
        if (leaseValid(0)) {
          goal4Serving = true;
        } else if (goal4Serving) {
          gapTicks += (sizeof(gapTicks), now);
        }
      }
      if (sizeof(stash) > 0) {
        flushStash();   // held answers are released at tick granularity
      }
      foreach (d in keys(seenMm)) {
        if (alive[d] && !(cfg.noMonmapRule && (d in mmFrozen)) && (!cfg.lazyMonmap || $)) {
          adoptMonmap(d, seenMm[d]);
          seenMm -= (d);
        }
      }
      foreach (d in keys(deferredMap)) {
        if (!leaseValid(d)) {
          adoptEpoch(d, deferredMap[d]);
        }
      }
      d = 0;
      while (d < cfg.numDaemons) {
        if (alive[d] && !partitioned[d]) {
          foreach (m in members[d]) {
            if (!((d * 10 + m) in cut)) {
              send mons[m], eLKeepalive, (d = d, inst = inst[d], epoch = kEpoch[d], mm = mm[d],
                                          sendTime = now, replyTo = this);
            }
          }
          if (leaseValid(d) && upper[d] - nextTs[d] <= 2) {
            send log, eLExtend, (d = d, inst = inst[d], epoch = kEpoch[d], done = true);
          }
        }
        d = d + 1;
      }
      if (t.ack) {
        send t.ticker, eLSyncAck;
      }
    }

    on eLKaReply do (r: tKaReply) {
      if (cfg.netReorder && $) {
        stash += (sizeof(stash), r);
      } else {
        handleReply(r);
      }
    }

    on eLAlloc do (req: (clientId: int, reqId: int, d: int, minTs: int, replyTo: machine)) {
      var d: int;
      var cand: int;
      var redirect: int;
      d = req.d;
      if (!leaseValid(d)) {
        redirect = -1;
        if (knownActive[d] != d) {
          redirect = knownActive[d];
        }
        send req.replyTo, eLAllocResp, (ok = false, reqId = req.reqId, ts = 0, epoch = kEpoch[d], redirect = redirect);
        return;
      }
      cand = nextTs[d];
      if (req.minTs + 1 > cand) {
        cand = req.minTs + 1;
      }
      if (cand >= upper[d]) {
        // hard next_ts < upper_ts fence; ask the leader for an extension
        if (!partitioned[d]) {
          send log, eLExtend, (d = d, inst = inst[d], epoch = kEpoch[d], done = true);
        }
        send req.replyTo, eLAllocResp, (ok = false, reqId = req.reqId, ts = 0, epoch = kEpoch[d], redirect = -1);
        return;
      }
      nextTs[d] = cand + 1;
      lastServe[d] = now;
      if (kEpoch[d] > maxServedEpoch) {
        maxServedEpoch = kEpoch[d];
      }
      if (kEpoch[d] >= 2) {
        servedNewEpochBy += (d);
      }
      announce eSpecTsIssued, (clientId = req.clientId, memberId = d, epoch = kEpoch[d], ts = cand);
      send req.replyTo, eLAllocResp, (ok = true, reqId = req.reqId, ts = cand, epoch = kEpoch[d], redirect = d);
    }

    on eLFault do (f: tFault) {
      var d: int;
      d = f.arg;
      if (f.kind == FK_PARTITION) {
        partitioned[d] = true;
      } else if (f.kind == FK_HEAL) {
        partitioned[d] = false;
      } else if (f.kind == FK_MMSUB_FREEZE) {
        mmFrozen += (d);
      } else if (f.kind == FK_MMSUB_THAW) {
        mmFrozen -= (d);
      } else if (f.kind == FK_CUT_LINK) {
        cut += (f.arg);
      } else if (f.kind == FK_HEAL_LINK) {
        cut -= (f.arg);
      } else if (f.kind == FK_CRASH) {
        alive[d] = false;
        resetDaemon(d);
        if (d in deferredMap) {
          deferredMap -= (d);
        }
      } else if (f.kind == FK_RESTART) {
        if (!alive[d]) {
          alive[d] = true;
          inst[d] = inst[d] + 1;
          resetDaemon(d);
          send log, eLRegister, (d = d, inst = inst[d]);
        }
      } else if (f.kind == FK_YIELD) {
        // SIGTERM: fence locally, yield, exit
        if (d < 0) {
          d = newestActive();
        }
        if (d >= 0 && alive[d]) {
          if (isActive[d] && !fenced[d]) {
            fenceAndYield(d);
          }
          alive[d] = false;
          resetDaemon(d);
          if (d in deferredMap) {
            deferredMap -= (d);
          }
        }
      }
    }

    on eLFinal do {
      if (cfg.goal == 1) {
        // (a) leader gone, no new commit, a majority still answers: the active keeps serving
        assert isActive[0] && kEpoch[0] == 1 && leaseValid(0),
          format("goal (a): active 0 lost its lease at t={0} (deadline={1}, epoch={2})", now, deadline(0), kEpoch[0]);
        assert lastServe[0] >= now - 2,
          format("goal (a): active 0 last served at t={0}, now={1}", lastServe[0], now);
      } else if (cfg.goal == 2) {
        // (b) the active crashed and the leader promoted: the successor does serve
        assert maxServedEpoch >= 2 && sizeof(servedNewEpochBy) > 0 && !(0 in servedNewEpochBy),
          format("goal (b): no successor served (maxServedEpoch={0})", maxServedEpoch);
      } else if (cfg.goal == 4) {
        assert goal4Serving && sizeof(gapTicks) == 0,
          format("goal (d): active 0 lost its lease after first holding it ({0} gap ticks, serving={1})", sizeof(gapTicks), goal4Serving);
      } else if (cfg.goal == 3) {
        // (c) wrongly promoted successor vs healthy old active: one of them ends up serving
        assert maxServedEpoch >= 2,
          format("goal (c): successor never served (maxServedEpoch={0})", maxServedEpoch);
      }
    }
  }
}
