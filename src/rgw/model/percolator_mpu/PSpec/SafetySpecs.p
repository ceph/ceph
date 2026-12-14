// Global Safety Specifications for Percolator-Guarded RGW Multipart Uploads:
//   1. NoDataLossSpec: A part tail object referenced by ANY live head object
//      MUST NEVER be GC'd or deleted while that head object is still live.
//   2. NoDuplicatePartOwnershipSpec: Two distinct live head object versions
//      MUST NEVER reference the same un-refcounted multipart part tail object.
//   3. MutualExclusionAndIdempotencySpec: Complete and Abort can NEVER both
//      succeed for the same upload, and every successful Complete (including
//      idempotent retries after overwrite/delete) returns the EXACT same
//      (etag, versionId).

spec NoDataLossSpec observes eSpecHeadPublished, eSpecHeadRemoved, eSpecPartGc {
  // liveHeadPart[headId] = partId (0 if non-MPU object)
  var liveHeadPart: map[int, int];
  var gcedParts: set[int];

  start state Monitoring {
    on eSpecHeadPublished do (ev: (headId: int, partId: int)) {
      if (ev.partId != 0) {
        assert !(ev.partId in gcedParts),
          format("DATA LOSS: headId={0} published referencing ALREADY-GCd partId={1}!",
                 ev.headId, ev.partId);
      }
      liveHeadPart[ev.headId] = ev.partId;
    }

    on eSpecHeadRemoved do (headId: int) {
      if (headId in liveHeadPart) {
        liveHeadPart -= (headId);
      }
    }

    on eSpecPartGc do (ev: (partId: int, fromHeadRemoval: bool, headId: int)) {
      var h: int;
      // Check no currently live head object still references ev.partId!
      foreach (h in keys(liveHeadPart)) {
        assert liveHeadPart[h] != ev.partId,
          format("DATA LOSS: partId={0} was GCd (fromHeadRemoval={1}, srcHead={2}) while LIVE headId={3} still references it!",
                 ev.partId, ev.fromHeadRemoval, ev.headId, h);
      }
      gcedParts += (ev.partId);
    }
  }
}

spec NoDuplicatePartOwnershipSpec observes eSpecHeadPublished, eSpecHeadRemoved {
  var liveHeadPart: map[int, int];

  start state Monitoring {
    on eSpecHeadPublished do (ev: (headId: int, partId: int)) {
      var h: int;
      if (ev.partId != 0) {
        foreach (h in keys(liveHeadPart)) {
          assert liveHeadPart[h] != ev.partId,
            format("DUPLICATE PART OWNERSHIP: live headId={0} and new headId={1} both reference un-refcounted partId={2}!",
                   h, ev.headId, ev.partId);
        }
      }
      liveHeadPart[ev.headId] = ev.partId;
    }

    on eSpecHeadRemoved do (headId: int) {
      if (headId in liveHeadPart) {
        liveHeadPart -= (headId);
      }
    }
  }
}

spec MutualExclusionAndIdempotencySpec observes eSpecCompleteSucceeded, eSpecAbortSucceeded {
  var hasCompleted: bool;
  var completedEtag: int;
  var completedVersion: int;
  var hasAborted: bool;

  start state Monitoring {
    entry {
      hasCompleted = false;
      completedEtag = 0;
      completedVersion = 0;
      hasAborted = false;
    }

    on eSpecCompleteSucceeded do (ev: (workerId: int, etag: int, versionId: int)) {
      assert !hasAborted,
        format("MUTUAL EXCLUSION VIOLATION: Complete (worker={0}) succeeded after Abort already succeeded!",
               ev.workerId);
      if (hasCompleted) {
        assert ev.etag == completedEtag && ev.versionId == completedVersion,
          format("IDEMPOTENCY VIOLATION: Complete retry returned (etag={0}, ver={1}) != committed (etag={2}, ver={3})!",
                 ev.etag, ev.versionId, completedEtag, completedVersion);
      } else {
        hasCompleted = true;
        completedEtag = ev.etag;
        completedVersion = ev.versionId;
      }
    }

    on eSpecAbortSucceeded do (workerId: int) {
      assert !hasCompleted,
        format("MUTUAL EXCLUSION VIOLATION: Abort (worker={0}) succeeded after Complete already succeeded!",
               workerId);
      hasAborted = true;
    }
  }
}
