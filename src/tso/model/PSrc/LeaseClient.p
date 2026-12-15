/*
 * Majority-lease model: client (rados::tso::Client). One request per tick at
 * most; follows redirects, otherwise asks the monitors (LLog status) for the
 * active; rejects replies from an older epoch than it has seen or with a
 * non-increasing ts, exactly like the legacy TSOClient.
 */

machine LClient {
  var cfg: tLeaseCfg;
  var clientId: int;
  var host: LHost;
  var log: LLog;
  var mons: seq[LMon];
  var target: int;
  var lastTs: int;
  var maxEpoch: int;
  var remaining: int;
  var curReq: int;
  var opOpen: bool;
  var outstanding: bool;

  fun act() {
    if (remaining <= 0 || outstanding) {
      return;
    }
    if (!opOpen) {
      opOpen = true;
      announce eSpecClientInvoke, clientId;
    }
    if (target < 0 || target >= cfg.numDaemons) {
      // ask some monitor (its applied map may be stale; a down one never answers,
      // so the query is simply repeated on the next tick)
      send mons[choose(sizeof(mons))], eLStatusReq, this;
    } else {
      outstanding = true;
      curReq = curReq + 1;
      send host, eLAlloc, (clientId = clientId, reqId = curReq, d = target, minTs = lastTs, replyTo = this);
    }
  }

  start state Init {
    entry (p: (cfg: tLeaseCfg, clientId: int, host: LHost, log: LLog, mons: seq[LMon], target: int)) {
      cfg = p.cfg;
      mons = p.mons;
      clientId = p.clientId;
      host = p.host;
      log = p.log;
      target = p.target;
      lastTs = 0;
      maxEpoch = 0;
      remaining = cfg.clientOps;
      curReq = 0;
      opOpen = false;
      outstanding = false;
      goto Running;
    }
  }

  state Running {
    on eLSync do (t: machine) {
      act();
      send t, eLSyncAck;
    }

    on eLPoke do {
      act();
    }

    on eLStatusResp do (st: (epoch: int, active: int)) {
      if (target >= 0) {
        return;
      }
      if (st.epoch > maxEpoch) {
        maxEpoch = st.epoch;
      }
      target = st.active;
    }

    on eLAllocResp do (rep: (ok: bool, reqId: int, ts: int, epoch: int, redirect: int)) {
      if (rep.reqId != curReq || !outstanding) {
        return;
      }
      outstanding = false;
      if (rep.ok) {
        if (rep.epoch < maxEpoch || rep.ts <= lastTs) {
          target = -1;   // stale zombie reply: refresh from the monitors
          return;
        }
        maxEpoch = rep.epoch;
        lastTs = rep.ts;
        remaining = remaining - 1;
        opOpen = false;
        announce eSpecClientAccepted, (clientId = clientId, epoch = rep.epoch, ts = rep.ts);
        announce eSpecClientComplete, (clientId = clientId, epoch = rep.epoch, ts = rep.ts);
      } else if (rep.redirect >= 0 && rep.redirect != target) {
        target = rep.redirect;
      } else if (rep.redirect != target && !$) {
        target = -1;   // otherwise retry the same daemon on the next tick
      }
    }
  }
}

/*
 * Ticker: advances the clock and fires the scenario's faults.
 *  sync=false: free-running; the scheduler interleaves ticks with everything else.
 *  sync=true:  bounded-delay rounds: tick the host, wait until it has sent its
 *              keepalives, then let every monitor, the log and every client take
 *              a step and wait for all of them; all answers of round t are thus
 *              delivered before tick t+1 (message delay < 1 tick).
 */
machine LTicker {
  var cfg: tLeaseCfg;
  var host: LHost;
  var log: LLog;
  var mons: seq[LMon];
  var clients: seq[LClient];
  var faults: seq[tFault];
  var fi: int;
  var tick: int;
  var acks: int;
  var idles: int;

  fun dispatch(f: tFault) {
    if (f.kind == FK_PARTITION || f.kind == FK_HEAL || f.kind == FK_CRASH ||
        f.kind == FK_RESTART || f.kind == FK_YIELD ||
        f.kind == FK_CUT_LINK || f.kind == FK_HEAL_LINK ||
        f.kind == FK_MMSUB_FREEZE || f.kind == FK_MMSUB_THAW) {
      send host, eLFault, f;
    } else if (f.kind == FK_MON_CRASH || f.kind == FK_MON_RESTART ||
               f.kind == FK_MON_ISOLATE || f.kind == FK_MON_REJOIN) {
      send mons[f.arg], eLFault, f;
    } else {
      send log, eLFault, f;
    }
  }

  fun fireFaults() {
    var go: bool;
    go = true;
    while (go && fi < sizeof(faults)) {
      if (tick < faults[fi].at) {
        go = false;
      } else if (cfg.jitter && tick < faults[fi].at + 3 && $) {
        go = false;
      } else {
        dispatch(faults[fi]);
        fi = fi + 1;
      }
    }
  }

  start state Init {
    entry (p: (cfg: tLeaseCfg, host: LHost, log: LLog, mons: seq[LMon], clients: seq[LClient], faults: seq[tFault])) {
      cfg = p.cfg;
      host = p.host;
      log = p.log;
      mons = p.mons;
      clients = p.clients;
      faults = p.faults;
      fi = 0;
      tick = 1;
      goto Round;
    }
  }

  state Round {
    entry {
      if (tick > cfg.ticks) {
        send host, eLFinal;
        goto Done;
      }
      fireFaults();
      send host, eLTick, (t = tick, ticker = this, ack = true);
      goto WaitHost;
    }
  }

  // The next tick is sent only after the host consumed this one, so ticks never
  // pile up in the host's FIFO queue ahead of monitor answers.
  state WaitHost {
    on eLSyncAck do {
      var i: int;
      if (cfg.sync) {
        acks = sizeof(mons) + 1 + sizeof(clients);
        i = 0;
        while (i < sizeof(mons)) {
          send mons[i], eLSync, this;
          i = i + 1;
        }
        send log, eLSync, this;
        i = 0;
        while (i < sizeof(clients)) {
          send clients[i], eLSync, this;
          i = i + 1;
        }
        goto WaitAll;
      }
      i = 0;
      while (i < sizeof(mons)) {
        send mons[i], eLPoke;
        i = i + 1;
      }
      send log, eLPoke;
      i = 0;
      while (i < sizeof(clients)) {
        send clients[i], eLPoke;
        i = i + 1;
      }
      goto Idle;
    }
  }

  // Free-running mode: let the clock stand still for a nondeterministic number
  // of scheduling steps (0..4) so that messages may be faster or slower than a tick.
  state Idle {
    entry {
      idles = 0;
      send this, eLStep;
    }
    on eLStep do {
      if (idles < 4 && $) {
        idles = idles + 1;
        send this, eLStep;
      } else {
        tick = tick + 1;
        goto Round;
      }
    }
  }

  state WaitAll {
    on eLSyncAck do {
      acks = acks - 1;
      if (acks == 0) {
        tick = tick + 1;
        goto Round;
      }
    }
  }

  state Done {
    ignore eLSyncAck, eLStep;
  }
}

machine LDriver {
  start state Run {
    entry (p: (cfg: tLeaseCfg, faults: seq[tFault])) {
      var init: tMap;
      var empty: tMap;
      var log: LLog;
      var host: LHost;
      var mons: seq[LMon];
      var clients: seq[LClient];
      var i: int;
      init = LInitialMap(p.cfg);
      log = new LLog((cfg = p.cfg, init = init));
      i = 0;
      while (i < p.cfg.numMons) {
        if (i in init.members) {
          mons += (i, new LMon((cfg = p.cfg, id = i, log = log, init = init)));
        } else {
          mons += (i, new LMon((cfg = p.cfg, id = i, log = log, init = empty)));
        }
        i = i + 1;
      }
      send log, eLInitMons, mons;
      host = new LHost((cfg = p.cfg, mons = mons, log = log, init = init));
      i = 0;
      while (i < p.cfg.numClients) {
        clients += (i, new LClient((cfg = p.cfg, clientId = i, host = host, log = log, mons = mons, target = i % p.cfg.numDaemons)));
        i = i + 1;
      }
      new LTicker((cfg = p.cfg, host = host, log = log, mons = mons, clients = clients, faults = p.faults));
    }
  }
}
