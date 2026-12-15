// Test cases for the KvObject model (Proposal A: ADD, Proposal B: versionstamped log).
// Every test asserts the three original specs plus the seven KvSpecs.

module KvSystem = {
  TsoOracle, KvObject, KvWriter, KvResolver, KvDup, KvBankReader, KvLogConsumer,
  KvSeqConsumer, KvSeqTrimmer, KvEntryReader, KvGcDriver, PeeringInjector, KvDriver
};

// Production protocol with the proposed features (all specs must hold)
test tcKvAddFixedMix [main=T_KvAddFixedMix]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddFixedMix });

test tcKvAddFixedPutDelete [main=T_KvAddFixedPutDelete]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddFixedPutDelete });

test tcKvAddFixedFaults [main=T_KvAddFixedFaults]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddFixedFaults });

test tcKvAddFixedGcDup [main=T_KvAddFixedGcDup]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddFixedGcDup });

test tcKvLogFixedMix [main=T_KvLogFixedMix]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogFixedMix });

test tcKvLogFixedFaults [main=T_KvLogFixedFaults]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogFixedFaults });

test tcKvLogFixedTrim [main=T_KvLogFixedTrim]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogFixedTrim });

test tcKvLogFixedCollide [main=T_KvLogFixedCollide]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogFixedCollide });

test tcKvLogFixedGcDup [main=T_KvLogFixedGcDup]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogFixedGcDup });

// Paired buggy variants (each must be caught)
test tcKvAddBuggyBaseAtStart [main=T_KvAddBuggyBaseAtStart]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyBaseAtStart });

test tcKvAddBuggyNoRaise [main=T_KvAddBuggyNoRaise]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyNoRaise });

test tcKvAddBuggyNoRaiseFaults [main=T_KvAddBuggyNoRaiseFaults]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyNoRaiseFaults });

test tcKvAddBuggyReapplyOnRetry [main=T_KvAddBuggyReapplyOnRetry]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyReapplyOnRetry });

test tcKvAddBuggySkipWalk [main=T_KvAddBuggySkipWalk]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggySkipWalk });

test tcKvAddBuggySharedLocks [main=T_KvAddBuggySharedLocks]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggySharedLocks });

test tcKvAddBuggyNoGcFence [main=T_KvAddBuggyNoGcFence]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyNoGcFence });

test tcKvLogBuggyPlaceholderOutsidePrefix [main=T_KvLogBuggyPlaceholderOutsidePrefix]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogBuggyPlaceholderOutsidePrefix });

test tcKvLogBuggyLockPassAfterCursor [main=T_KvLogBuggyLockPassAfterCursor]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogBuggyLockPassAfterCursor });

test tcKvLogBuggyNoStartTsInKey [main=T_KvLogBuggyNoStartTsInKey]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogBuggyNoStartTsInKey });

test tcKvLogBuggyNoCommitMarker [main=T_KvLogBuggyNoCommitMarker]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogBuggyNoCommitMarker });

test tcKvLogBuggyNoMaxTsOnRead [main=T_KvLogBuggyNoMaxTsOnRead]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogBuggyNoMaxTsOnRead });

test tcKvLogBuggyLockOnlyPlaceholder [main=T_KvLogBuggyLockOnlyPlaceholder]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogBuggyLockOnlyPlaceholder });

test tcKvLogBuggyNoGcFence [main=T_KvLogBuggyNoGcFence]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogBuggyNoGcFence });

test tcKvAddBuggyNoIntervalGuard [main=T_KvAddBuggyNoIntervalGuard]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyNoIntervalGuard });

test tcKvAddBuggyNoRaiseNoIntervalGuard [main=T_KvAddBuggyNoRaiseNoIntervalGuard]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyNoRaiseNoIntervalGuard });

test tcKvLogBuggyCursorAhead [main=T_KvLogBuggyCursorAhead]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvLogBuggyCursorAhead });

test tcKvAddFixedGcRetry [main=T_KvAddFixedGcRetry]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddFixedGcRetry });

test tcKvAddFenceTopGcRetry [main=T_KvAddFenceTopGcRetry]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddFenceTopGcRetry });

test tcKvAddBuggyFenceTraceAnswersConflict [main=T_KvAddBuggyFenceTraceAnswersConflict]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyFenceTraceAnswersConflict });

test tcKvAddBuggyFenceTraceWritesRest [main=T_KvAddBuggyFenceTraceWritesRest]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyFenceTraceWritesRest });

test tcKvAddBuggyFenceAgeFirst [main=T_KvAddBuggyFenceAgeFirst]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvAddBuggyFenceAgeFirst });

// Proposal C: counter-based sequence
test tcKvSeqFixedMix [main=T_KvSeqFixedMix]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqFixedMix });

test tcKvSeqFixedFaults [main=T_KvSeqFixedFaults]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqFixedFaults });

test tcKvSeqFixedTrim [main=T_KvSeqFixedTrim]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqFixedTrim });

test tcKvSeqFixedGcDup [main=T_KvSeqFixedGcDup]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqFixedGcDup });

test tcKvSeqEntryLocksMix [main=T_KvSeqEntryLocksMix]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqEntryLocksMix });

test tcKvSeqEntryLocksFaults [main=T_KvSeqEntryLocksFaults]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqEntryLocksFaults });

test tcKvSeqBuggyEntriesSeparate [main=T_KvSeqBuggyEntriesSeparate]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqBuggyEntriesSeparate });

test tcKvSeqBuggyBaseAtStart [main=T_KvSeqBuggyBaseAtStart]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqBuggyBaseAtStart });

test tcKvSeqBuggySharedLock [main=T_KvSeqBuggySharedLock]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqBuggySharedLock });

test tcKvSeqBuggyReassignOnRetry [main=T_KvSeqBuggyReassignOnRetry]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqBuggyReassignOnRetry });

test tcKvSeqBuggyOldOsd [main=T_KvSeqBuggyOldOsd]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqBuggyOldOsd });

test tcKvSeqBuggyPurgeEarly [main=T_KvSeqBuggyPurgeEarly]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqBuggyPurgeEarly });

test tcKvSeqBuggyNoMaxTsOnRead [main=T_KvSeqBuggyNoMaxTsOnRead]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqBuggyNoMaxTsOnRead });

test tcKvSeqBuggyNoGcFence [main=T_KvSeqBuggyNoGcFence]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqBuggyNoGcFence });

test tcKvSeqFixedDisjoint [main=T_KvSeqFixedDisjoint]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqFixedDisjoint });
test tcKvSeqMode0EntryReaders [main=T_KvSeqMode0EntryReaders]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqMode0EntryReaders });

test tcKvSeqEntryLocksEntryReaders [main=T_KvSeqEntryLocksEntryReaders]:
  assert NoSplitBrainDecisionSpec, ExternalConsistencySpec, ConservationAndAtomicitySpec,
  KvKeyHistorySpec, KvLogSpec, KvBankSpec, KvLogSnapshotSpec, TxnSingleCommitTsSpec, KvRetryAnswerSpec, KvSeqSpec
  in (union KvSystem, { T_KvSeqEntryLocksEntryReaders });

