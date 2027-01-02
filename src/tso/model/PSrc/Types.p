/*
 * Formal P model of Ceph MON-dictated Timestamp Oracle (TSO) Election,
 * Lease-Fenced Two-Phase Failover, & Disjoint [base_ts, upper_ts) Window Protocol
 * (TSOMonitor / librados-tso).
 */

type tConfig = (
  useDisjointWindows: bool,
  useInstanceIdFencing: bool,
  checkEpochOnExtend: bool,
  enforceClientMonotonicity: bool,
  useDrainOnAdminFail: bool,
  useLeaseExpiryFencing: bool,
  protectActiveLeaseTtl: bool,
  fenceLiveDuplicateSameId: bool,
  strictReadTsFloor: bool
);

// Beacon action codes
// 0 = HEARTBEAT, 1 = EXTEND, 2 = YIELD

event eBeacon: (
  memberId: int,
  instId: int,
  action: int,
  reqEpoch: int,
  reqSeq: int,
  leaseTtl: int,
  replyTo: machine
);

event eBeaconReply: (
  epoch: int,
  activeMember: int,
  activeInst: int,
  baseTs: int,
  upperTs: int,
  granted: bool,
  draining: bool,
  reqSeq: int
);

event eMonTick: (expiredMember: int, expiredEpoch: int);
event eAdminFail;
event eGetStatus: machine;
event eStatusResp: (epoch: int, activeMember: int);

event eAllocReq: (
  clientId: int,
  reqId: int,
  minTs: int,
  isRead: bool,
  replyTo: machine
);

event eAllocResp: (
  ok: bool,
  reqId: int,
  ts: int,
  epoch: int,
  redirectMember: int
);

event eServerTriggerBeacon: int; // action: 0=HEARTBEAT, 1=EXTEND, 2=YIELD
event eServerShrinkTtlBeacon: int; // standby beacon requesting a smaller lease_ttl_ms
event eServerCrashRestart;       // SIGKILL + immediate restart with SAME memberId
event eServerZombiePause;        // Pause beacon loop while retaining RAM window
event eServerZombieResume;       // Resume after partition/pause
event eServerLeaseExpire: bool;  // Local safe_ttl (< MON lease_ttl_ms) elapsed; bool = trigger eMonTick

event eClientStart;

// Formal specification instrumentation events
event eSpecMonGrant: (
  epoch: int,
  memberId: int,
  instId: int,
  baseTs: int,
  upperTs: int
);

event eSpecTsIssued: (
  clientId: int,
  memberId: int,
  epoch: int,
  ts: int
);

event eSpecClientAccepted: (
  clientId: int,
  epoch: int,
  ts: int
);

// Cross-client real-time linearizability (external consistency) instrumentation
event eSpecClientInvoke: int; // clientId
event eSpecClientComplete: (
  clientId: int,
  epoch: int,
  ts: int
);
