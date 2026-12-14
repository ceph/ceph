// Types and events for the Ceph Multi-RADOS Percolator (cls_percolator + librados-percolator)
// formal model. Captures 2PC, TiKV Async Commit (with peering-interval-guarded Concurrency
// Manager max_ts and TSO max_commit_ts bounding), 1PC, Overlapped Rollback protection,
// rollback tombstones, and STATUS_NON_ASYNC_LOCK -> fallback_2pc=true crash recovery.

type tPercolatorCfg = (
  updateMaxTsOnRead: bool,
  enforceIntervalGuard: bool,
  enforceMaxCommitTsBound: bool,
  protectOverlappedRollback: bool,
  writeRollbackTombstone: bool,
  checkNonAsyncSecondary: bool,
  forceIntervalChange: bool,
  forceCrashRecovery: bool,
  forceOverlappedRollback: bool,
  forceNonAsyncFallback: bool,
  forceLatePrewriteAfterRollback: bool
);

// Write types matching cls_percolator_types.h
// 1 = PUT, 3 = ROLLBACK
type tWriteRec = (
  startTs: int,
  writeType: int,
  val: int,
  overlappedRollback: bool
);

// Status codes
// 0 = OK
// 1 = LOCKED
// 2 = WRITE_CONFLICT
// 5 = ROLLBACK_EXISTS
// 6 = ONE_PC_COMMITTED
// 7 = ALREADY_COMMITTED
// 8 = ROLLED_BACK
// 9 = LOCK_NOT_FOUND
// 10 = FOUND
// 11 = NOT_FOUND
// 12 = COMMITTED
// 13 = MISSING
// 14 = NON_ASYNC_LOCK

// ---- TSO Oracle events ----
event eTsoAllocTs: (replyTo: machine, minTs: int);
event eTsoAllocBatch: (replyTo: machine, count: int);
event eTsoAllocReadTs: machine;
event eTsoReply: (ts: int, maxTs: int);

// ---- OSD Shard (cls_percolator) events ----
event ePrewrite: (
  replyTo: machine,
  startTs: int,
  primaryShard: int,
  val: int,
  useAsync: bool,
  tryOnePc: bool,
  minCommitTs: int,
  maxCommitTs: int
);
event ePrewriteReply: (
  shardId: int,
  status: int,
  minCommitTs: int,
  commitTs: int,
  fellBack2pc: bool,
  lockStartTs: int,
  lockPrimaryShard: int,
  lockUseAsync: bool,
  curInterval: int
);

event eCommit: (replyTo: machine, startTs: int, commitTs: int);
event eCommitReply: (shardId: int, status: int, commitTs: int);

event eRollback: (replyTo: machine, startTs: int);
event eRollbackReply: (shardId: int, status: int, existingCommitTs: int);

event eGet: (replyTo: machine, readTs: int);
event eGetReply: (
  shardId: int,
  status: int,
  val: int,
  commitTs: int,
  lockStartTs: int,
  lockPrimaryShard: int,
  lockUseAsync: bool
);

event eCheckTxnStatus: (
  replyTo: machine,
  startTs: int,
  callerStartTs: int,
  fallback2pc: bool,
  forceExpire: bool
);
event eCheckTxnStatusReply: (
  status: int,
  commitTs: int,
  minCommitTs: int,
  useAsync: bool,
  expired: bool
);

event eCheckSecondaryLock: (replyTo: machine, startTs: int);
event eCheckSecondaryLockReply: (
  shardId: int,
  status: int,
  commitTs: int,
  minCommitTs: int
);

event eResolveLock: (replyTo: machine, startTs: int, commitTs: int);
event eResolveLockReply: (shardId: int, status: int);

event eSyncMaxTs: (replyTo: machine, newMaxTs: int, expectedInterval: int);
event eSyncMaxTsReply: (shardId: int, status: int, curInterval: int);

event eOsdPeeringEvent: bool;

// ---- Safety Monitor Spec Events ----
event eSpecTxnCommitted: (startTs: int, commitTs: int, shardMask: int);
event eSpecTxnRolledBack: (startTs: int, shardId: int);
event eSpecShardCommit: (startTs: int, shardId: int, commitTs: int, val: int);
event eSpecWriteComplete: (startTs: int, commitTs: int);
event eSpecSnapshotReadBegin: int;
event eSpecSnapshotReadDone: (readerId: int, readTs: int, val0: int, val1: int);
event eSpecTsoIssued: int;
