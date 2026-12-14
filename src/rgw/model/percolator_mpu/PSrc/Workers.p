// Workers modeling RGWCompleteMultipart, RGWAbortMultipart, RGWLC, and
// concurrent external S3 operations (PutObject/DeleteObject/UploadPart).

machine CompleteWorker {
  var workerId: int;
  var cfg: tTestConfig;
  var perc: machine;
  var rados: machine;
  var reqEtag: int;
  var retryAfter: bool;
  var attempt: int;

  var myCookie: int;
  var myTag: int;
  var myVersionId: int;
  var selectedPartId: int;
  var listedEtag: int;
  var listedPastParts: set[int];
  var protectedParts: set[int];

  start state Init {
    on eStartWorker do (ev: (
      workerId: int,
      cfg: tTestConfig,
      perc: machine,
      rados: machine,
      requestedEtag: int,
      retryAfter: bool
    )) {
      workerId = ev.workerId;
      cfg = ev.cfg;
      perc = ev.perc;
      rados = ev.rados;
      reqEtag = ev.requestedEtag;
      retryAfter = ev.retryAfter;
      attempt = 0;
      goto RunAttempt;
    }
  }

  state RunAttempt {
    entry {
      var stRec: tMpuRecord;
      var lockResp: (status: OpStatus, cookie: int);
      var listResp: (status: OpStatus, currentPartId: int, currentEtag: int, pastPartIds: set[int]);
      var beginResp: (status: OpStatus, existing: tMpuRecord);
      var probeResp: (found: bool, tag: int, etag: int, partId: int);
      var writeResp: (status: OpStatus, headWrittenOrAmbiguous: bool, headCanceled: bool);
      var compResp: (status: OpStatus, existing: tMpuRecord);
      var gcSet: set[int];
      var pid: int;

      attempt = attempt + 1;
      myCookie = 0;
      myTag = workerId * 100 + attempt;
      myVersionId = 0;
      if (cfg.versioned) {
        myVersionId = workerId * 100 + attempt;
      }
      selectedPartId = 0;
      listedEtag = 0;
      listedPastParts = default(set[int]);
      protectedParts = default(set[int]);

      // 1. Fast durable status pre-check (read-only snapshot)
      if (cfg.enablePercolatorGuard) {
        send perc, ePercGetState, this;
        receive {
          case ePercGetStateResp: (r: tMpuRecord) {
            stRec = r;
          }
        }
        if (stRec.mpuState == MPU_ABORTED) {
          goto DoneOrRetry;
        }
        if (stRec.mpuState == MPU_COMPLETED) {
          if (stRec.etag == reqEtag) {
            announce eSpecCompleteSucceeded, (
              workerId = workerId,
              etag = stRec.etag,
              versionId = stRec.versionId
            );
          }
          goto DoneOrRetry;
        }
      }

      // 2. Acquire MPRadosSerializer lock on .meta
      send rados, eRadosTryLock, (replyTo = this, holder = workerId);
      receive {
        case eRadosTryLockResp: (r: (status: OpStatus, cookie: int)) {
          lockResp = r;
        }
      }
      if (lockResp.status == ST_NO_SUCH_UPLOAD) {
        if (cfg.enablePercolatorGuard) {
          send perc, ePercGetState, this;
          receive {
            case ePercGetStateResp: (r: tMpuRecord) {
              stRec = r;
            }
          }
          if (stRec.mpuState == MPU_COMPLETED && stRec.etag == reqEtag) {
            announce eSpecCompleteSucceeded, (
              workerId = workerId,
              etag = stRec.etag,
              versionId = stRec.versionId
            );
          }
        }
        goto DoneOrRetry;
      }
      if (lockResp.status != ST_OK) {
        goto DoneOrRetry;
      }
      myCookie = lockResp.cookie;

      // 3. List parts from .meta
      send rados, eRadosListParts, this;
      receive {
        case eRadosListPartsResp: (r: (
          status: OpStatus,
          currentPartId: int,
          currentEtag: int,
          pastPartIds: set[int]
        )) {
          listResp = r;
        }
      }
      if (listResp.status != ST_OK || listResp.currentEtag != reqEtag) {
        send rados, eRadosUnlock, (replyTo = this, cookie = myCookie);
        receive { case eRadosUnlockResp: (u: bool) {} }
        goto DoneOrRetry;
      }

      selectedPartId = listResp.currentPartId;
      listedEtag = listResp.currentEtag;
      listedPastParts = listResp.pastPartIds;
      protectedParts += (selectedPartId);

      // BUGGY VARIANT #4: GC part history BEFORE begin_complete!
      if (cfg.buggyEarlyPartHistoryGc && sizeof(listedPastParts) > 0) {
        send rados, eRadosGcParts, (replyTo = this, partIds = listedPastParts, reason = 1);
        receive { case eRadosGcPartsResp: (g: bool) {} }
      }

      // 4. Percolator OPEN -> COMPLETING guard (BEFORE write_meta!)
      if (cfg.enablePercolatorGuard) {
        send perc, ePercBeginComplete, (
          replyTo = this,
          tag = myTag,
          versionId = myVersionId,
          etag = listedEtag,
          selectedPartId = selectedPartId
        );
        receive {
          case ePercBeginCompleteResp: (r: (status: OpStatus, existing: tMpuRecord)) {
            beginResp = r;
          }
        }
        if (beginResp.status == ST_NO_SUCH_UPLOAD) {
          send rados, eRadosUnlock, (replyTo = this, cookie = myCookie);
          receive { case eRadosUnlockResp: (u: bool) {} }
          goto DoneOrRetry;
        }
        if (beginResp.status == ST_ALREADY_COMPLETED) {
          if (beginResp.existing.etag == listedEtag) {
            protectedParts = default(set[int]);
            protectedParts += (beginResp.existing.selectedPartId);
            send rados, eRadosDeleteMeta, (
              replyTo = this,
              gcParts = true,
              protectedParts = protectedParts
            );
            receive { case eRadosDeleteMetaResp: (d: bool) {} }
            announce eSpecCompleteSucceeded, (
              workerId = workerId,
              etag = beginResp.existing.etag,
              versionId = beginResp.existing.versionId
            );
          } else {
            send rados, eRadosUnlock, (replyTo = this, cookie = myCookie);
            receive { case eRadosUnlockResp: (u: bool) {} }
          }
          goto DoneOrRetry;
        }
        if (beginResp.status == ST_BUSY) {
          // Deterministic COMPLETING recovery: probe recorded target head!
          send rados, eRadosProbeHead, (
            replyTo = this,
            versionId = beginResp.existing.versionId
          );
          receive {
            case eRadosProbeHeadResp: (r: (found: bool, tag: int, etag: int, partId: int)) {
              probeResp = r;
            }
          }
          if (probeResp.found && probeResp.tag == beginResp.existing.tag) {
            // Prior attempt definitely wrote the head -> recover forward!
            send perc, ePercTransitionComplete, (
              replyTo = this,
              tag = beginResp.existing.tag,
              versionId = beginResp.existing.versionId,
              etag = beginResp.existing.etag,
              selectedPartId = beginResp.existing.selectedPartId,
              writeObjMarker = true
            );
            receive {
              case ePercTransitionCompleteResp: (r: (status: OpStatus, existing: tMpuRecord)) {
                compResp = r;
              }
            }
            if (compResp.status == ST_OK || compResp.status == ST_ALREADY_COMPLETED) {
              // Protect committed head's partId + recorded selectedPartId!
              protectedParts = default(set[int]);
              protectedParts += (probeResp.partId);
              protectedParts += (beginResp.existing.selectedPartId);
              if (beginResp.existing.etag == listedEtag) {
                send rados, eRadosDeleteMeta, (
                  replyTo = this,
                  gcParts = true,
                  protectedParts = protectedParts
                );
                receive { case eRadosDeleteMetaResp: (d: bool) {} }
                announce eSpecCompleteSucceeded, (
                  workerId = workerId,
                  etag = beginResp.existing.etag,
                  versionId = beginResp.existing.versionId
                );
                goto DoneOrRetry;
              }
            }
          }
          // Head not found or mismatch -> fail safe (do NOT write a duplicate head!)
          send rados, eRadosUnlock, (replyTo = this, cookie = myCookie);
          receive { case eRadosUnlockResp: (u: bool) {} }
          goto DoneOrRetry;
        }
      }

      // 5. Write target head object in RADOS (obj_op.write_meta)
      send rados, eRadosWriteHead, (
        replyTo = this,
        tag = myTag,
        versionId = myVersionId,
        etag = listedEtag,
        partId = selectedPartId,
        allowPrecondFail = cfg.allowPreconditionFail,
        allowPostHeadError = cfg.allowPostHeadCrash
      );
      receive {
        case eRadosWriteHeadResp: (r: (
          status: OpStatus,
          headWrittenOrAmbiguous: bool,
          headCanceled: bool
        )) {
          writeResp = r;
        }
      }

      if (writeResp.status != ST_OK) {
        if (cfg.enablePercolatorGuard) {
          // Safe revert ONLY when !headWrittenOrAmbiguous (unless buggyUnconditionalRevert!)
          if (!writeResp.headWrittenOrAmbiguous || cfg.buggyUnconditionalRevert) {
            send perc, ePercRevertCompleting, (replyTo = this, tag = myTag);
            receive { case ePercRevertCompletingResp: (rv: bool) {} }
          }
        }
        send rados, eRadosUnlock, (replyTo = this, cookie = myCookie);
        receive { case eRadosUnlockResp: (u: bool) {} }
        goto DoneOrRetry;
      }

      // 6. Optional simulated crash AFTER head write, BEFORE transition_complete & .meta delete!
      if (cfg.allowPostHeadCrash && $) {
        send rados, eRadosExpireLock;
        goto DoneOrRetry;
      }

      // 7. Flush deferred part-history GC now that we uniquely wrote the head
      if (!cfg.buggyEarlyPartHistoryGc && sizeof(listedPastParts) > 0) {
        gcSet = default(set[int]);
        foreach (pid in listedPastParts) {
          if (pid != selectedPartId) {
            gcSet += (pid);
          }
        }
        if (sizeof(gcSet) > 0) {
          send rados, eRadosGcParts, (replyTo = this, partIds = gcSet, reason = 2);
          receive { case eRadosGcPartsResp: (g: bool) {} }
        }
      }

      // 8. Finalize COMPLETING -> COMPLETED (+ perc.s3.obj.* if !headCanceled)
      if (cfg.enablePercolatorGuard) {
        send perc, ePercTransitionComplete, (
          replyTo = this,
          tag = myTag,
          versionId = myVersionId,
          etag = listedEtag,
          selectedPartId = selectedPartId,
          writeObjMarker = !writeResp.headCanceled
        );
        receive {
          case ePercTransitionCompleteResp: (r: (status: OpStatus, existing: tMpuRecord)) {
            compResp = r;
          }
        }
        if (compResp.status != ST_OK && compResp.status != ST_ALREADY_COMPLETED) {
          send rados, eRadosUnlock, (replyTo = this, cookie = myCookie);
          receive { case eRadosUnlockResp: (u: bool) {} }
          goto DoneOrRetry;
        }
      }

      // 9. If write_meta was canceled (another writer won head race), safely GC
      //    our unreferenced parts after checking live head doesn't reference them
      if (writeResp.headCanceled) {
        send rados, eRadosProbeHead, (replyTo = this, versionId = myVersionId);
        receive {
          case eRadosProbeHeadResp: (r: (found: bool, tag: int, etag: int, partId: int)) {
            probeResp = r;
          }
        }
        if (!probeResp.found || probeResp.partId != selectedPartId) {
          gcSet = default(set[int]);
          gcSet += (selectedPartId);
          send rados, eRadosGcParts, (replyTo = this, partIds = gcSet, reason = 3);
          receive { case eRadosGcPartsResp: (g: bool) {} }
        }
      }

      // 10. Optional simulated crash AFTER COMPLETED, BEFORE .meta delete!
      if (cfg.allowPostCompleteCrash && $) {
        announce eSpecCompleteSucceeded, (
          workerId = workerId,
          etag = listedEtag,
          versionId = myVersionId
        );
        send rados, eRadosExpireLock;
        goto DoneOrRetry;
      }

      // 11. Delete .meta + cleanup orphaned parts not in protectedParts
      send rados, eRadosDeleteMeta, (
        replyTo = this,
        gcParts = true,
        protectedParts = protectedParts
      );
      receive { case eRadosDeleteMetaResp: (d: bool) {} }

      announce eSpecCompleteSucceeded, (
        workerId = workerId,
        etag = listedEtag,
        versionId = myVersionId
      );
      goto DoneOrRetry;
    }
  }

  state DoneOrRetry {
    entry {
      if (retryAfter && attempt < 2) {
        goto RunAttempt;
      }
      goto Done;
    }
  }

  state Done {}
}

machine AbortWorker {
  var workerId: int;
  var cfg: tTestConfig;
  var perc: machine;
  var rados: machine;

  start state Init {
    on eStartWorker do (ev: (
      workerId: int,
      cfg: tTestConfig,
      perc: machine,
      rados: machine,
      requestedEtag: int,
      retryAfter: bool
    )) {
      workerId = ev.workerId;
      cfg = ev.cfg;
      perc = ev.perc;
      rados = ev.rados;
      goto RunAbort;
    }
  }

  state RunAbort {
    entry {
      var stRec: tMpuRecord;
      var lockResp: (status: OpStatus, cookie: int);
      var abortResp: (status: OpStatus, existing: tMpuRecord);
      var listResp: (status: OpStatus, currentPartId: int, currentEtag: int, pastPartIds: set[int]);
      var gcSet: set[int];

      // 1. Fast pre-check
      if (cfg.enablePercolatorGuard) {
        send perc, ePercGetState, this;
        receive {
          case ePercGetStateResp: (r: tMpuRecord) {
            stRec = r;
          }
        }
        if (stRec.mpuState == MPU_COMPLETED ||
            stRec.mpuState == MPU_ABORTED ||
            stRec.mpuState == MPU_COMPLETING) {
          goto Done;
        }
      }

      // 2. Acquire MPRadosSerializer lock on .meta
      send rados, eRadosTryLock, (replyTo = this, holder = workerId);
      receive {
        case eRadosTryLockResp: (r: (status: OpStatus, cookie: int)) {
          lockResp = r;
        }
      }
      if (lockResp.status != ST_OK) {
        goto Done;
      }

      // 3. Authoritative Percolator OPEN -> ABORTED transition BEFORE any GC!
      if (cfg.enablePercolatorGuard) {
        send perc, ePercTransitionAbort, this;
        receive {
          case ePercTransitionAbortResp: (r: (status: OpStatus, existing: tMpuRecord)) {
            abortResp = r;
          }
        }
        if (abortResp.status != ST_OK) {
          send rados, eRadosUnlock, (replyTo = this, cookie = lockResp.cookie);
          receive { case eRadosUnlockResp: (u: bool) {} }
          goto Done;
        }
      }

      // 4. List parts, GC all parts, and delete .meta
      send rados, eRadosListParts, this;
      receive {
        case eRadosListPartsResp: (r: (
          status: OpStatus,
          currentPartId: int,
          currentEtag: int,
          pastPartIds: set[int]
        )) {
          listResp = r;
        }
      }
      if (listResp.status == ST_OK) {
        gcSet = listResp.pastPartIds;
        gcSet += (listResp.currentPartId);
        send rados, eRadosGcParts, (replyTo = this, partIds = gcSet, reason = 4);
        receive { case eRadosGcPartsResp: (g: bool) {} }

        send rados, eRadosDeleteMeta, (
          replyTo = this,
          gcParts = false,
          protectedParts = default(set[int])
        );
        receive { case eRadosDeleteMetaResp: (d: bool) {} }

        announce eSpecAbortSucceeded, workerId;
      } else {
        send rados, eRadosUnlock, (replyTo = this, cookie = lockResp.cookie);
        receive { case eRadosUnlockResp: (u: bool) {} }
      }
      goto Done;
    }
  }

  state Done {}
}

machine LifecycleWorker {
  var workerId: int;
  var cfg: tTestConfig;
  var perc: machine;
  var rados: machine;

  start state Init {
    on eStartWorker do (ev: (
      workerId: int,
      cfg: tTestConfig,
      perc: machine,
      rados: machine,
      requestedEtag: int,
      retryAfter: bool
    )) {
      workerId = ev.workerId;
      cfg = ev.cfg;
      perc = ev.perc;
      rados = ev.rados;
      goto RunLc;
    }
  }

  state RunLc {
    entry {
      var stRec: tMpuRecord;
      var lockResp: (status: OpStatus, cookie: int);
      var abortResp: (status: OpStatus, existing: tMpuRecord);
      var listResp: (status: OpStatus, currentPartId: int, currentEtag: int, pastPartIds: set[int]);
      var gcSet: set[int];

      if (cfg.enablePercolatorGuard) {
        send perc, ePercGetState, this;
        receive {
          case ePercGetStateResp: (r: tMpuRecord) {
            stRec = r;
          }
        }
        if (stRec.mpuState == MPU_COMPLETING || stRec.mpuState == MPU_ABORTED) {
          goto Done;
        }
        if (stRec.mpuState == MPU_COMPLETED) {
          // Acquire lock to make sure no active Complete is running, then delete
          // ONLY stale .meta WITHOUT GCing any parts!
          send rados, eRadosTryLock, (replyTo = this, holder = workerId);
          receive {
            case eRadosTryLockResp: (r: (status: OpStatus, cookie: int)) {
              lockResp = r;
            }
          }
          if (lockResp.status == ST_OK) {
            send rados, eRadosDeleteMeta, (
              replyTo = this,
              gcParts = false,
              protectedParts = default(set[int])
            );
            receive { case eRadosDeleteMetaResp: (d: bool) {} }
          }
          goto Done;
        }
      }

      // Otherwise take lock and run guarded abort
      send rados, eRadosTryLock, (replyTo = this, holder = workerId);
      receive {
        case eRadosTryLockResp: (r: (status: OpStatus, cookie: int)) {
          lockResp = r;
        }
      }
      if (lockResp.status != ST_OK) {
        goto Done;
      }

      if (cfg.enablePercolatorGuard) {
        send perc, ePercTransitionAbort, this;
        receive {
          case ePercTransitionAbortResp: (r: (status: OpStatus, existing: tMpuRecord)) {
            abortResp = r;
          }
        }
        if (abortResp.status != ST_OK) {
          send rados, eRadosUnlock, (replyTo = this, cookie = lockResp.cookie);
          receive { case eRadosUnlockResp: (u: bool) {} }
          goto Done;
        }
      }

      send rados, eRadosListParts, this;
      receive {
        case eRadosListPartsResp: (r: (
          status: OpStatus,
          currentPartId: int,
          currentEtag: int,
          pastPartIds: set[int]
        )) {
          listResp = r;
        }
      }
      if (listResp.status == ST_OK) {
        gcSet = listResp.pastPartIds;
        gcSet += (listResp.currentPartId);
        send rados, eRadosGcParts, (replyTo = this, partIds = gcSet, reason = 5);
        receive { case eRadosGcPartsResp: (g: bool) {} }

        send rados, eRadosDeleteMeta, (
          replyTo = this,
          gcParts = false,
          protectedParts = default(set[int])
        );
        receive { case eRadosDeleteMetaResp: (d: bool) {} }

        announce eSpecAbortSucceeded, workerId;
      } else {
        send rados, eRadosUnlock, (replyTo = this, cookie = lockResp.cookie);
        receive { case eRadosUnlockResp: (u: bool) {} }
      }
      goto Done;
    }
  }

  state Done {}
}

machine ObjectMutatorWorker {
  var cfg: tTestConfig;
  var rados: machine;

  start state Init {
    on eStartWorker do (ev: (
      workerId: int,
      cfg: tTestConfig,
      perc: machine,
      rados: machine,
      requestedEtag: int,
      retryAfter: bool
    )) {
      cfg = ev.cfg;
      rados = ev.rados;
      goto Run;
    }
  }

  state Run {
    entry {
      // Optional part re-upload (creates a new part prefix and moves old prefix to past_prefixes)
      if (cfg.allowPartReupload && $) {
        // Re-upload part #1 with the SAME ETag (100) but a NEW part tail object (2)
        send rados, eRadosReuploadPart, (replyTo = this, newPartId = 2, newEtag = 100);
        receive { case eRadosReuploadPartResp: (r: bool) {} }
      }

      // Optional external PutObject overwrite or DeleteObject
      if (cfg.allowHeadMutator && $) {
        if ($) {
          send rados, eRadosExternalOverwriteOrDelete, (
            replyTo = this,
            isDelete = false,
            targetVersion = 900
          );
          receive { case eRadosExternalMutateResp: (r: bool) {} }
        } else {
          send rados, eRadosExternalOverwriteOrDelete, (
            replyTo = this,
            isDelete = true,
            targetVersion = 101 // matches CompleteWorker 1 attempt 1 versionId if versioned
          );
          receive { case eRadosExternalMutateResp: (r: bool) {} }
        }
      }
      goto Done;
    }
  }

  state Done {}
}
