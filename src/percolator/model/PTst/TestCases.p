module PercolatorSystem = {
  TsoOracle, OsdShard, BankWriter, BankReader, PeeringInjector,
  PercolatorDriver, UnboundedAsyncDriver, OnePcAndFreshObjDriver
};

// Faulty protocol variants (all 6 must be caught by formal safety specifications)
test tcBuggyNoMaxTsOnRead [main=T_BuggyNoMaxTsOnRead]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_BuggyNoMaxTsOnRead });

test tcBuggyNoIntervalGuard [main=T_BuggyNoIntervalGuard]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_BuggyNoIntervalGuard });

test tcBuggyUnboundedAsyncCommit [main=T_BuggyUnboundedAsyncCommit]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_BuggyUnboundedAsyncCommit });

test tcBuggyClobberOverlappedRollback [main=T_BuggyClobberOverlappedRollback]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_BuggyClobberOverlappedRollback });

test tcBuggySkipRollbackTombstone [main=T_BuggySkipRollbackTombstone]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_BuggySkipRollbackTombstone });

test tcBuggyNonAsyncSecondaryRollback [main=T_BuggyNonAsyncSecondaryRollback]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_BuggyNonAsyncSecondaryRollback });

// Production protocol variants (all 3 safety invariants must hold across all schedules)
test tcFixedFullFaultMatrix [main=T_FixedFullFaultMatrix]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_FixedFullFaultMatrix });

test tcFixedNonAsyncAndOverlapped [main=T_FixedNonAsyncAndOverlapped]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_FixedNonAsyncAndOverlapped });

test tcFixedMaxCommitTsBound [main=T_FixedMaxCommitTsBound]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_FixedMaxCommitTsBound });

test tcFixed1pcAndFreshObj [main=T_Fixed1pcAndFreshObj]:
  assert ConservationAndAtomicitySpec, ExternalConsistencySpec, NoSplitBrainDecisionSpec
  in (union PercolatorSystem, { T_Fixed1pcAndFreshObj });
