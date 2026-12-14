// Linearizable Percolator coordination store modeling perc.s3.mpu.* and perc.s3.obj.*
// backed by cls_percolator + librados-tso (verified separately in src/percolator/model/).

machine PercolatorStore {
  var cfg: tTestConfig;
  var rec: tMpuRecord;
  var objMarkers: map[int, int]; // versionId -> tag

  start state Active {
    entry (c: tTestConfig) {
      cfg = c;
      rec = (mpuState = MPU_ABSENT, tag = 0, versionId = 0, etag = 0, selectedPartId = 0);
    }

    on ePercGetState do (replyTo: machine) {
      send replyTo, ePercGetStateResp, rec;
    }

    on ePercInit do (replyTo: machine) {
      if (rec.mpuState == MPU_ABSENT) {
        rec = (mpuState = MPU_OPEN, tag = 0, versionId = 0, etag = 0, selectedPartId = 0);
        send replyTo, ePercInitResp, true;
      } else if (rec.mpuState == MPU_OPEN) {
        send replyTo, ePercInitResp, true;
      } else {
        send replyTo, ePercInitResp, false;
      }
    }

    on ePercBeginComplete do (ev: (
      replyTo: machine,
      tag: int,
      versionId: int,
      etag: int,
      selectedPartId: int
    )) {
      if (rec.mpuState == MPU_ABORTED) {
        send ev.replyTo, ePercBeginCompleteResp, (status = ST_NO_SUCH_UPLOAD, existing = rec);
      } else if (rec.mpuState == MPU_COMPLETED) {
        send ev.replyTo, ePercBeginCompleteResp, (status = ST_ALREADY_COMPLETED, existing = rec);
      } else if (rec.mpuState == MPU_COMPLETING && !cfg.buggyOverwriteCompleting) {
        send ev.replyTo, ePercBeginCompleteResp, (status = ST_BUSY, existing = rec);
      } else {
        // ABSENT, OPEN, or buggy overwrite of COMPLETING
        rec = (
          mpuState = MPU_COMPLETING,
          tag = ev.tag,
          versionId = ev.versionId,
          etag = ev.etag,
          selectedPartId = ev.selectedPartId
        );
        send ev.replyTo, ePercBeginCompleteResp, (status = ST_OK, existing = rec);
      }
    }

    on ePercRevertCompleting do (ev: (replyTo: machine, tag: int)) {
      if (rec.mpuState == MPU_COMPLETING && rec.tag == ev.tag) {
        rec = (mpuState = MPU_OPEN, tag = 0, versionId = 0, etag = 0, selectedPartId = 0);
      }
      send ev.replyTo, ePercRevertCompletingResp, true;
    }

    on ePercTransitionComplete do (ev: (
      replyTo: machine,
      tag: int,
      versionId: int,
      etag: int,
      selectedPartId: int,
      writeObjMarker: bool
    )) {
      if (rec.mpuState == MPU_ABORTED) {
        send ev.replyTo, ePercTransitionCompleteResp, (status = ST_NO_SUCH_UPLOAD, existing = rec);
      } else if (rec.mpuState == MPU_COMPLETED) {
        send ev.replyTo, ePercTransitionCompleteResp, (status = ST_ALREADY_COMPLETED, existing = rec);
      } else if (rec.mpuState == MPU_COMPLETING && rec.tag != ev.tag) {
        send ev.replyTo, ePercTransitionCompleteResp, (status = ST_BUSY, existing = rec);
      } else {
        rec = (
          mpuState = MPU_COMPLETED,
          tag = ev.tag,
          versionId = ev.versionId,
          etag = ev.etag,
          selectedPartId = ev.selectedPartId
        );
        if (ev.writeObjMarker) {
          objMarkers[ev.versionId] = ev.tag;
        }
        send ev.replyTo, ePercTransitionCompleteResp, (status = ST_OK, existing = rec);
      }
    }

    on ePercTransitionAbort do (replyTo: machine) {
      if (rec.mpuState == MPU_COMPLETED) {
        send replyTo, ePercTransitionAbortResp, (status = ST_ALREADY_COMPLETED, existing = rec);
      } else if (rec.mpuState == MPU_ABORTED) {
        send replyTo, ePercTransitionAbortResp, (status = ST_NO_SUCH_UPLOAD, existing = rec);
      } else if (rec.mpuState == MPU_COMPLETING) {
        send replyTo, ePercTransitionAbortResp, (status = ST_BUSY, existing = rec);
      } else {
        rec = (mpuState = MPU_ABORTED, tag = 0, versionId = 0, etag = 0, selectedPartId = 0);
        send replyTo, ePercTransitionAbortResp, (status = ST_OK, existing = rec);
      }
    }
  }
}
