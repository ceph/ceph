/*
 * Majority-lease TSO protocol ("tso keepalive" to every monitor) -- types.
 *
 * Unlike the legacy model (TSOMonitor/TSOServer/TSOClient), which has no clock
 * and represents lease expiry as causally ordered events, this model has a
 * global discrete clock owned by LHost (all TSO daemons + the clock). Daemons
 * only ever compare instants of that one clock, which is equivalent to every
 * daemon measuring durations with a drift-free monotonic clock. Message delay
 * is modelled by the scheduler and (netReorder) by a host-side reorder buffer,
 * so "keepalive SEND time" and "answer RECEIVE time" are different instants.
 */

// One committed Paxos version as a replica applies it: TSO domain state + monmap.
type tMap = (
  ver: int,           // Paxos version (log index)
  epoch: int,         // TSO epoch
  active: int,        // active member id (-1 none)
  inst: int,          // active instance id
  base: int,
  upper: int,
  saved: int,         // saved_upper_ts high-water mark
  ttl: int,           // lease TTL of this epoch (only grows during the epoch)
  qwait: int,         // quarantine the active of this epoch must wait after its first YES majority
  olderDead: bool,    // active of this epoch reported it completed its quarantine
  draining: bool,     // two-phase admin drain requested for this epoch
  cfgTtl: int,        // configured lease_ttl_ms (applies to the next epoch; may shrink)
  mm: int,            // monmap epoch
  members: set[int]   // monmap members (monitor ids)
);

enum tFK {
  FK_PROMOTE,       // log: leader commits a new epoch with a nondeterministic new active (R4)
  FK_LEADER_LOSS,   // log: no leader, nothing commits
  FK_LEADER_UP,     // log: some leader again
  FK_DRAIN,         // log: `tso fail` two-phase drain
  FK_SET_TTL,       // log: `tso config lease_ttl_ms=arg`
  FK_MON_ADD,       // log: monmap += arg
  FK_MON_REMOVE,    // log: monmap -= arg (the removed monitor keeps running)
  FK_PARTITION,     // host: daemon arg cut off from all monitors (still reachable by clients)
  FK_HEAL,          // host
  FK_CRASH,         // host: SIGKILL daemon arg
  FK_RESTART,       // host: restart daemon arg with a new instance id
  FK_YIELD,         // host: SIGTERM daemon arg, or (arg < 0) whichever daemon is the newest active (fence, yield, exit)
  FK_MON_CRASH,     // monitor arg stops answering and applying
  FK_MON_RESTART,   // monitor arg restarts (B6: with lost/rolled-back applied state)
  FK_MON_ISOLATE,   // monitor arg cut off from the leader: keeps answering, stops applying
  FK_MON_REJOIN,    // monitor arg reachable again: catches up
  FK_CUT_LINK,      // host: cut the link daemon (arg/10) <-> monitor (arg%10)
  FK_HEAL_LINK,     // host: restore it
  FK_MMSUB_FREEZE,  // host: daemon arg's monmap subscription stalls (answers may still carry monmaps)
  FK_MMSUB_THAW
}

type tFault = (at: int, kind: tFK, arg: int);

type tLeaseCfg = (
  // ---- protocol variants (all false/0 = the fixed protocol) ----
  quarantineMode: int,     // 0: first-YES-majority receive time + qwait; 1: B1 no wait; 2: B2 wait from promotion learn time
  countMinority: bool,     // B3: deadline from the most recent YES instead of the m-th most recent
  useRecvTime: bool,       // B4: deadline from answer RECEIVE time instead of keepalive SEND time
  noMonmapRule: bool,      // B5: monitors ignore monmap epoch; daemons keep YES across monmap changes
  lossyMonRestart: bool,   // B6: a restarting monitor rolls back to an older applied version
  alwaysSkipOnYield: bool, // B7: any yield lets the successor skip the quarantine
  predTtlOnly: bool,       // B8: qwait(E+1) = ttl(E) (R5 literally) instead of max over the possibly-live chain
  keepDeadlineFloor: bool, // on adopting a newer monmap keep the current deadline as a floor (cleared on a new epoch)
  floorAcrossEpoch: bool,  // B9a: the floor also survives adopting a newer TSO epoch
  mixMonmapYes: bool,      // B9b: YES set not cleared on a monmap change (two monmap epochs counted together)
  stepDown: bool,          // an active that sees a newer epoch stops at once (true = today's daemon);
                           // false = it keeps serving its old epoch until its own lease deadline,
                           // which is what the lease argument alone must make safe
  // ---- environment ----
  sync: bool,              // bounded-delay rounds (every message of a round delivered before the next tick)
  jitter: bool,            // faults fire nondeterministically in [at, at+3)
  netReorder: bool,        // host may hold keepalive answers and deliver them later, in any order
  lazyApply: bool,         // monitors apply committed versions at nondeterministic points
  lazyMonmap: bool,        // daemons may postpone adopting a newer monmap
  numDaemons: int,
  numMons: int,            // monitor machines (ids 0..numMons-1)
  numInitMembers: int,     // initial monmap = {0..numInitMembers-1}
  ticks: int,
  ttl: int,
  window: int,
  clientOps: int,
  numClients: int,
  goal: int                // 0 none, 1 (a) leader gone, 2 (b) crash+promote, 3 (c) wrong promotion,
                           // 4 once active 0 holds a valid lease it holds one at every later tick
);

type tKaReply = (mon: int, d: int, inst: int, epoch: int, mm: int, sendTime: int, yes: bool, st: tMap);
type tDaemonReq = (d: int, inst: int, epoch: int, done: bool);

event eLCommit: tMap;
event eLApplied: (mon: int, ver: int);
event eLInitMons: seq[LMon];
event eLKeepalive: (d: int, inst: int, epoch: int, mm: int, sendTime: int, replyTo: machine);
event eLKaReply: tKaReply;
event eLRegister: (d: int, inst: int);
event eLYield: tDaemonReq;
event eLExtend: tDaemonReq;
event eLFault: tFault;
event eLTick: (t: int, ticker: machine, ack: bool);
event eLSync: machine;
event eLSyncAck;
event eLPoke;
event eLStep;
event eLFinal;
event eLStatusReq: machine;
event eLStatusResp: (epoch: int, active: int);
event eLAlloc: (clientId: int, reqId: int, d: int, minTs: int, replyTo: machine);
event eLAllocResp: (ok: bool, reqId: int, ts: int, epoch: int, redirect: int);

fun LMaxi(a: int, b: int): int {
  if (a > b) { return a; }
  return b;
}

fun LFixedCfg(): tLeaseCfg {
  return (
    quarantineMode = 0, countMinority = false, useRecvTime = false, noMonmapRule = false,
    lossyMonRestart = false, alwaysSkipOnYield = false, predTtlOnly = false, keepDeadlineFloor = false, floorAcrossEpoch = false,
    mixMonmapYes = false, stepDown = true,
    sync = false, jitter = true, netReorder = true, lazyApply = true, lazyMonmap = true,
    numDaemons = 3, numMons = 3, numInitMembers = 3, ticks = 22, ttl = 3, window = 40,
    clientOps = 40, numClients = 3, goal = 0
  );
}

fun LInitialMap(cfg: tLeaseCfg): tMap {
  var m: tMap;
  var i: int;
  m.ver = 1;
  m.epoch = 1;
  m.active = 0;
  m.inst = 1;
  m.base = 1;
  m.upper = 1 + cfg.window;
  m.saved = m.upper;
  m.ttl = cfg.ttl;
  m.qwait = 0;          // first epoch of the domain: nobody to wait for
  m.olderDead = true;
  m.draining = false;
  m.cfgTtl = cfg.ttl;
  m.mm = 1;
  i = 0;
  while (i < cfg.numInitMembers) {
    m.members += (i);
    i = i + 1;
  }
  return m;
}
