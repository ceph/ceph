// Types, configuration, and events for RGW Percolator-guarded Multipart Uploads.

enum MpuState {
  MPU_ABSENT,
  MPU_OPEN,
  MPU_COMPLETING,
  MPU_COMPLETED,
  MPU_ABORTED
}

enum OpStatus {
  ST_OK,
  ST_NO_SUCH_UPLOAD,
  ST_ALREADY_COMPLETED,
  ST_BUSY,
  ST_PRECONDITION_FAILED,
  ST_POST_HEAD_ERROR,
  ST_HEAD_CANCELED
}

type tTestConfig = (
  versioned: bool,
  enablePercolatorGuard: bool,
  buggyOverwriteCompleting: bool,
  buggyUnconditionalRevert: bool,
  buggyEarlyPartHistoryGc: bool,
  allowPartReupload: bool,
  allowHeadMutator: bool,
  allowPreconditionFail: bool,
  allowPostHeadCrash: bool,
  allowPostCompleteCrash: bool
);

type tMpuRecord = (
  mpuState: MpuState,
  tag: int,
  versionId: int,
  etag: int,
  selectedPartId: int
);

// --- Percolator Store RPCs ---
event ePercGetState: machine;
event ePercGetStateResp: tMpuRecord;

event ePercInit: machine;
event ePercInitResp: bool;

event ePercBeginComplete: (
  replyTo: machine,
  tag: int,
  versionId: int,
  etag: int,
  selectedPartId: int
);
event ePercBeginCompleteResp: (status: OpStatus, existing: tMpuRecord);

event ePercRevertCompleting: (replyTo: machine, tag: int);
event ePercRevertCompletingResp: bool;

event ePercTransitionComplete: (
  replyTo: machine,
  tag: int,
  versionId: int,
  etag: int,
  selectedPartId: int,
  writeObjMarker: bool
);
event ePercTransitionCompleteResp: (status: OpStatus, existing: tMpuRecord);

event ePercTransitionAbort: machine;
event ePercTransitionAbortResp: (status: OpStatus, existing: tMpuRecord);

// --- RADOS Cluster RPCs ---
event eRadosTryLock: (replyTo: machine, holder: int);
event eRadosTryLockResp: (status: OpStatus, cookie: int);

event eRadosUnlock: (replyTo: machine, cookie: int);
event eRadosUnlockResp: bool;

event eRadosExpireLock;

event eRadosListParts: machine;
event eRadosListPartsResp: (
  status: OpStatus,
  currentPartId: int,
  currentEtag: int,
  pastPartIds: set[int]
);

event eRadosReuploadPart: (replyTo: machine, newPartId: int, newEtag: int);
event eRadosReuploadPartResp: bool;

event eRadosWriteHead: (
  replyTo: machine,
  tag: int,
  versionId: int,
  etag: int,
  partId: int,
  allowPrecondFail: bool,
  allowPostHeadError: bool
);
event eRadosWriteHeadResp: (
  status: OpStatus,
  headWrittenOrAmbiguous: bool,
  headCanceled: bool
);

event eRadosProbeHead: (replyTo: machine, versionId: int);
event eRadosProbeHeadResp: (
  found: bool,
  tag: int,
  etag: int,
  partId: int
);

event eRadosGcParts: (replyTo: machine, partIds: set[int], reason: int);
event eRadosGcPartsResp: bool;

event eRadosDeleteMeta: (replyTo: machine, gcParts: bool, protectedParts: set[int]);
event eRadosDeleteMetaResp: bool;

event eRadosExternalOverwriteOrDelete: (replyTo: machine, isDelete: bool, targetVersion: int);
event eRadosExternalMutateResp: bool;

// --- Safety Specification Events ---
// headId uniquely identifies a live head object version (versionId for versioned,
// monotonically increasing generation id for unversioned overwrites).
event eSpecHeadPublished: (headId: int, partId: int);
event eSpecHeadRemoved: int;
event eSpecPartGc: (partId: int, fromHeadRemoval: bool, headId: int);

event eSpecCompleteSucceeded: (workerId: int, etag: int, versionId: int);
event eSpecAbortSucceeded: int;

// Worker kickoff
event eStartWorker: (
  workerId: int,
  cfg: tTestConfig,
  perc: machine,
  rados: machine,
  requestedEtag: int,
  retryAfter: bool
);
