// Paired Buggy vs. Production PChecker Test Cases for RGW Percolator MPU Guard.

module RgwMpuSystem = {
  PercolatorStore, RadosCluster, CompleteWorker, AbortWorker,
  LifecycleWorker, ObjectMutatorWorker, BaseDriver
};

// 1. Buggy: Stock RGW without Percolator guard (crash after head write -> Abort/LC GCs live parts).
test tcBuggyNoPercolatorGuard [main = DriverBuggyNoPercolatorGuard]:
  assert NoDataLossSpec, NoDuplicatePartOwnershipSpec, MutualExclusionAndIdempotencySpec
  in (union RgwMpuSystem, { DriverBuggyNoPercolatorGuard });

// 2. Buggy: begin_complete overwrites COMPLETING instead of returning EBUSY + head recovery.
test tcBuggyOverwriteCompleting [main = DriverBuggyOverwriteCompleting]:
  assert NoDataLossSpec, NoDuplicatePartOwnershipSpec, MutualExclusionAndIdempotencySpec
  in (union RgwMpuSystem, { DriverBuggyOverwriteCompleting });

// 3. Buggy: Reverting COMPLETING -> OPEN after ambiguous post-head error lets Abort GC live parts.
test tcBuggyUnconditionalRevert [main = DriverBuggyUnconditionalRevert]:
  assert NoDataLossSpec, NoDuplicatePartOwnershipSpec, MutualExclusionAndIdempotencySpec
  in (union RgwMpuSystem, { DriverBuggyUnconditionalRevert });

// 4. Buggy: Running cleanup_part_history before begin_complete lets retried Complete GC live head's past prefix.
test tcBuggyEarlyPartHistoryGc [main = DriverBuggyEarlyPartHistoryGc]:
  assert NoDataLossSpec, NoDuplicatePartOwnershipSpec, MutualExclusionAndIdempotencySpec
  in (union RgwMpuSystem, { DriverBuggyEarlyPartHistoryGc });

// 5. Fixed: Unversioned bucket full fault matrix (crashes, lock expiry, head-race cancel, overwrite/delete, precondition revert, LC).
test tcFixedUnversionedFaultMatrix [main = DriverFixedUnversionedFaultMatrix]:
  assert NoDataLossSpec, NoDuplicatePartOwnershipSpec, MutualExclusionAndIdempotencySpec
  in (union RgwMpuSystem, { DriverFixedUnversionedFaultMatrix });

// 6. Fixed: Versioned bucket full fault matrix (crashes, forward recovery, version deletion, idempotent versionId).
test tcFixedVersionedFaultMatrix [main = DriverFixedVersionedFaultMatrix]:
  assert NoDataLossSpec, NoDuplicatePartOwnershipSpec, MutualExclusionAndIdempotencySpec
  in (union RgwMpuSystem, { DriverFixedVersionedFaultMatrix });

// 7. Fixed: Part re-upload (past_prefixes) + deferred part-history GC + post-head crash + cleanup_orphaned_parts.
test tcFixedPartReuploadMatrix [main = DriverFixedPartReuploadMatrix]:
  assert NoDataLossSpec, NoDuplicatePartOwnershipSpec, MutualExclusionAndIdempotencySpec
  in (union RgwMpuSystem, { DriverFixedPartReuploadMatrix });

// 8. Fixed: Combined versioned + part re-upload + external mutator + crashes + LC full matrix.
test tcFixedFullVersionedReuploadMatrix [main = DriverFixedFullVersionedReuploadMatrix]:
  assert NoDataLossSpec, NoDuplicatePartOwnershipSpec, MutualExclusionAndIdempotencySpec
  in (union RgwMpuSystem, { DriverFixedFullVersionedReuploadMatrix });
