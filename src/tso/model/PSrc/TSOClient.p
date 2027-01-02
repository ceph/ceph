/*
 * TSO Client (rados::tso::Client) model:
 * Follows redirects, refreshes leader via MON status, mixes alloc_ts and alloc_read_ts,
 * and enforces per-client monotonic epoch/ts fencing against stale zombie replies.
 */

machine TSOClient {
  var cfg: tConfig;
  var clientId: int;
  var mon: TSOMonitor;
  var servers: seq[TSOServer];
  var targetIdx: int;
  var lastTs: int;
  var maxEpoch: int;
  var remainingOps: int;
  var retries: int;
  var opInFlight: bool;
  var curIsRead: bool;
  var curReqId: int;
  var mixReads: bool;

  fun sendNext() {
    if (remainingOps <= 0 || retries > 16) {
      return;
    }
    if (!opInFlight) {
      opInFlight = true;
      curIsRead = (mixReads && lastTs > 0 && (remainingOps % 2 == 1));
      announce eSpecClientInvoke, clientId;
    }
    if (targetIdx < 0 || targetIdx >= sizeof(servers)) {
      send mon, eGetStatus, this;
    } else {
      curReqId = curReqId + 1;
      send servers[targetIdx], eAllocReq, (
        clientId = clientId,
        reqId = curReqId,
        minTs = lastTs,
        isRead = curIsRead,
        replyTo = this
      );
    }
  }

  start state Idle {
    entry (init: (cfg: tConfig, clientId: int, mon: TSOMonitor, servers: seq[TSOServer], initTarget: int, ops: int, mixReads: bool)) {
      cfg = init.cfg;
      clientId = init.clientId;
      mon = init.mon;
      servers = init.servers;
      targetIdx = init.initTarget;
      lastTs = 0;
      maxEpoch = 0;
      remainingOps = init.ops;
      retries = 0;
      opInFlight = false;
      curIsRead = false;
      curReqId = 0;
      mixReads = init.mixReads;
    }

    on eClientStart do {
      goto Running;
    }
  }

  state Running {
    entry {
      sendNext();
    }

    on eStatusResp do (st: (epoch: int, activeMember: int)) {
      if (st.epoch > maxEpoch) {
        maxEpoch = st.epoch;
      }
      if (st.activeMember >= 0 && st.activeMember < sizeof(servers)) {
        targetIdx = st.activeMember;
      } else {
        targetIdx = (targetIdx + 1) % sizeof(servers);
      }
      retries = retries + 1;
      sendNext();
    }

    on eAllocResp do (rep: (ok: bool, reqId: int, ts: int, epoch: int, redirectMember: int)) {
      var monoFail: bool;
      // Models 64-bit UDP req_id nonce validation: discard stale/out-of-order datagrams
      if (rep.reqId != curReqId || !opInFlight) {
        return;
      }
      if (rep.ok) {
        if (curIsRead && !cfg.strictReadTsFloor) {
          // Faulty client check (P1-1): accepts rep.ts >= lastTs for alloc_read_ts
          monoFail = (rep.ts < lastTs);
        } else {
          monoFail = (rep.ts <= lastTs);
        }
        if (cfg.enforceClientMonotonicity && (rep.epoch < maxEpoch || monoFail)) {
          // Reject stale zombie reply from older epoch; refresh from MON
          retries = retries + 1;
          send mon, eGetStatus, this;
          return;
        }
        if (rep.epoch > maxEpoch) {
          maxEpoch = rep.epoch;
        }
        lastTs = rep.ts;
        remainingOps = remainingOps - 1;
        opInFlight = false;
        announce eSpecClientAccepted, (
          clientId = clientId,
          epoch = rep.epoch,
          ts = rep.ts
        );
        announce eSpecClientComplete, (
          clientId = clientId,
          epoch = rep.epoch,
          ts = rep.ts
        );
        sendNext();
      } else {
        retries = retries + 1;
        if (rep.redirectMember >= 0 && rep.redirectMember != targetIdx && rep.redirectMember < sizeof(servers)) {
          targetIdx = rep.redirectMember;
          sendNext();
        } else {
          send mon, eGetStatus, this;
        }
      }
    }
  }
}
