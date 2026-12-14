// RADOS storage model: .meta object with expirable cls_lock lease, part tail
// objects (including re-uploaded past prefixes), head object(s) (versioned or
// unversioned), and GC deletion.

type tHeadObj = (
  headId: int,
  tag: int,
  etag: int,
  partId: int // 0 => regular non-MPU PutObject
);

machine RadosCluster {
  var cfg: tTestConfig;
  var metaExists: bool;
  var lockCookie: int; // 0 => unlocked
  var nextCookie: int;
  var nextHeadId: int;

  // Parts recorded in .meta OMAP (single part #1 with current + past prefixes)
  var currentPartId: int;
  var currentEtag: int;
  var pastPartIds: set[int];

  // Live head objects keyed by versionId (versionId == 0 for unversioned)
  var liveHeads: map[int, tHeadObj];

  start state Active {
    entry (c: tTestConfig) {
      cfg = c;
      metaExists = true;
      lockCookie = 0;
      nextCookie = 1;
      nextHeadId = 1;
      currentPartId = 1;
      currentEtag = 100;
    }

    on eRadosTryLock do (ev: (replyTo: machine, holder: int)) {
      if (!metaExists) {
        send ev.replyTo, eRadosTryLockResp, (status = ST_NO_SUCH_UPLOAD, cookie = 0);
      } else if (lockCookie != 0) {
        // Non-deterministically model cls_lock lease expiration under stall/crash!
        if ($) {
          lockCookie = nextCookie;
          nextCookie = nextCookie + 1;
          send ev.replyTo, eRadosTryLockResp, (status = ST_OK, cookie = lockCookie);
        } else {
          send ev.replyTo, eRadosTryLockResp, (status = ST_BUSY, cookie = 0);
        }
      } else {
        lockCookie = nextCookie;
        nextCookie = nextCookie + 1;
        send ev.replyTo, eRadosTryLockResp, (status = ST_OK, cookie = lockCookie);
      }
    }

    on eRadosUnlock do (ev: (replyTo: machine, cookie: int)) {
      // Unique lock cookie guarantees late unlock cannot clear another holder's lock!
      if (lockCookie == ev.cookie) {
        lockCookie = 0;
      }
      send ev.replyTo, eRadosUnlockResp, true;
    }

    on eRadosExpireLock do {
      lockCookie = 0;
    }

    on eRadosListParts do (replyTo: machine) {
      if (!metaExists) {
        send replyTo, eRadosListPartsResp, (
          status = ST_NO_SUCH_UPLOAD,
          currentPartId = 0,
          currentEtag = 0,
          pastPartIds = default(set[int])
        );
      } else {
        send replyTo, eRadosListPartsResp, (
          status = ST_OK,
          currentPartId = currentPartId,
          currentEtag = currentEtag,
          pastPartIds = pastPartIds
        );
      }
    }

    on eRadosReuploadPart do (ev: (replyTo: machine, newPartId: int, newEtag: int)) {
      if (metaExists) {
        pastPartIds += (currentPartId);
        currentPartId = ev.newPartId;
        currentEtag = ev.newEtag;
        send ev.replyTo, eRadosReuploadPartResp, true;
      } else {
        send ev.replyTo, eRadosReuploadPartResp, false;
      }
    }

    on eRadosWriteHead do (ev: (
      replyTo: machine,
      tag: int,
      versionId: int,
      etag: int,
      partId: int,
      allowPrecondFail: bool,
      allowPostHeadError: bool
    )) {
      var prevHead: tHeadObj;
      var newHead: tHeadObj;
      var verKey: int;

      verKey = 0;
      if (cfg.versioned) {
        verKey = ev.versionId;
      }

      // 1. Optional definite precondition rejection (e.g. If-None-Match: *)
      //    RADOS head object is NEVER mutated!
      if (ev.allowPrecondFail && $) {
        send ev.replyTo, eRadosWriteHeadResp, (
          status = ST_PRECONDITION_FAILED,
          headWrittenOrAmbiguous = false,
          headCanceled = false
        );
        return;
      }

      // 2. Optional unversioned head-race cancellation (meta.canceled = true):
      //    another writer won the head race, OSD rejected via cmpxattr, write_meta returns 0!
      if (!cfg.versioned && cfg.allowHeadMutator && (verKey in liveHeads) && $) {
        send ev.replyTo, eRadosWriteHeadResp, (
          status = ST_OK,
          headWrittenOrAmbiguous = false,
          headCanceled = true
        );
        return;
      }

      // 3. Atomic head write succeeds! If overwriting an existing unversioned head,
      //    complete_atomic_modification GCs the OLD head's parts cleanly.
      if (verKey in liveHeads) {
        prevHead = liveHeads[verKey];
        announce eSpecHeadRemoved, prevHead.headId;
        if (prevHead.partId != 0) {
          announce eSpecPartGc, (
            partId = prevHead.partId,
            fromHeadRemoval = true,
            headId = prevHead.headId
          );
        }
      }

      newHead = (
        headId = nextHeadId,
        tag = ev.tag,
        etag = ev.etag,
        partId = ev.partId
      );
      nextHeadId = nextHeadId + 1;
      liveHeads[verKey] = newHead;
      announce eSpecHeadPublished, (headId = newHead.headId, partId = newHead.partId);

      // 4. Optional post-head failure (e.g., index_op->complete / set_olh error or timeout):
      //    Head IS already written in RADOS, so headWrittenOrAmbiguous = true!
      if (ev.allowPostHeadError && $) {
        send ev.replyTo, eRadosWriteHeadResp, (
          status = ST_POST_HEAD_ERROR,
          headWrittenOrAmbiguous = true,
          headCanceled = false
        );
        return;
      }

      send ev.replyTo, eRadosWriteHeadResp, (
        status = ST_OK,
        headWrittenOrAmbiguous = true,
        headCanceled = false
      );
    }

    on eRadosProbeHead do (ev: (replyTo: machine, versionId: int)) {
      var verKey: int;
      var h: tHeadObj;
      verKey = 0;
      if (cfg.versioned) {
        verKey = ev.versionId;
      }
      if (verKey in liveHeads) {
        h = liveHeads[verKey];
        send ev.replyTo, eRadosProbeHeadResp, (
          found = true,
          tag = h.tag,
          etag = h.etag,
          partId = h.partId
        );
      } else {
        send ev.replyTo, eRadosProbeHeadResp, (
          found = false,
          tag = 0,
          etag = 0,
          partId = 0
        );
      }
    }

    on eRadosGcParts do (ev: (replyTo: machine, partIds: set[int], reason: int)) {
      var pid: int;
      foreach (pid in ev.partIds) {
        if (pid != 0) {
          announce eSpecPartGc, (partId = pid, fromHeadRemoval = false, headId = 0);
        }
      }
      send ev.replyTo, eRadosGcPartsResp, true;
    }

    on eRadosDeleteMeta do (ev: (replyTo: machine, gcParts: bool, protectedParts: set[int])) {
      var pid: int;
      if (metaExists) {
        if (ev.gcParts) {
          // cleanup_orphaned_parts: GC any part in .meta NOT in protectedParts!
          if (!(currentPartId in ev.protectedParts)) {
            announce eSpecPartGc, (partId = currentPartId, fromHeadRemoval = false, headId = 0);
          }
          foreach (pid in pastPartIds) {
            if (!(pid in ev.protectedParts)) {
              announce eSpecPartGc, (partId = pid, fromHeadRemoval = false, headId = 0);
            }
          }
        }
        metaExists = false;
        lockCookie = 0;
      }
      send ev.replyTo, eRadosDeleteMetaResp, true;
    }

    on eRadosExternalOverwriteOrDelete do (ev: (
      replyTo: machine,
      isDelete: bool,
      targetVersion: int
    )) {
      var verKey: int;
      var prevHead: tHeadObj;
      var newHead: tHeadObj;

      if (cfg.versioned) {
        verKey = ev.targetVersion;
      } else {
        verKey = 0;
      }

      if (ev.isDelete) {
        if (verKey in liveHeads) {
          prevHead = liveHeads[verKey];
          liveHeads -= (verKey);
          announce eSpecHeadRemoved, prevHead.headId;
          if (prevHead.partId != 0) {
            announce eSpecPartGc, (
              partId = prevHead.partId,
              fromHeadRemoval = true,
              headId = prevHead.headId
            );
          }
        }
      } else {
        // Non-MPU PutObject overwrite (creates new version if versioned, else overwrites key 0)
        if (!cfg.versioned && (verKey in liveHeads)) {
          prevHead = liveHeads[verKey];
          announce eSpecHeadRemoved, prevHead.headId;
          if (prevHead.partId != 0) {
            announce eSpecPartGc, (
              partId = prevHead.partId,
              fromHeadRemoval = true,
              headId = prevHead.headId
            );
          }
        }
        newHead = (headId = nextHeadId, tag = 9999, etag = 999, partId = 0);
        nextHeadId = nextHeadId + 1;
        liveHeads[verKey] = newHead;
        announce eSpecHeadPublished, (headId = newHead.headId, partId = 0);
      }

      send ev.replyTo, eRadosExternalMutateResp, true;
    }
  }
}
