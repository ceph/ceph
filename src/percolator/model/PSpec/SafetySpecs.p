// Formal Safety Specifications for Multi-RADOS Percolator:
//   1. ConservationAndAtomicitySpec: Every Snapshot Isolation bank read observes
//      val0 + val1 == 200 (proving Atomicity, Snapshot Isolation, Overlapped Rollback
//      preservation, and peering-interval max_ts safety).
//   2. ExternalConsistencySpec: Herlihy-Wing real-time linearizability — if any write
//      transaction completes at commitTs strictly before a Snapshot Read begins, then
//      that read's readTs >= commitTs (no Async Commit / 1PC future-commit drift!).
//   3. NoSplitBrainDecisionSpec: No transaction start_ts may ever both commit on one
//      shard and roll back on another (catches M5 STATUS_NON_ASYNC_LOCK & missing
//      rollback tombstones!).

spec ConservationAndAtomicitySpec observes eSpecSnapshotReadDone {
  start state Monitoring {
    on eSpecSnapshotReadDone do (ev: (readerId: int, readTs: int, val0: int, val1: int)) {
      assert ev.val0 + ev.val1 == 200,
        format("CONSERVATION/ATOMICITY VIOLATION at read_ts={0}: val0={1} + val1={2} != 200",
               ev.readTs, ev.val0, ev.val1);
    }
  }
}

spec ExternalConsistencySpec observes eSpecWriteComplete, eSpecSnapshotReadBegin, eSpecSnapshotReadDone {
  var maxCompletedCommitTs: int;
  var readerFloor: map[int, int];

  start state Monitoring {
    entry {
      maxCompletedCommitTs = 0;
    }

    on eSpecWriteComplete do (ev: (startTs: int, commitTs: int)) {
      if (ev.commitTs > maxCompletedCommitTs) {
        maxCompletedCommitTs = ev.commitTs;
      }
    }

    on eSpecSnapshotReadBegin do (readerId: int) {
      readerFloor[readerId] = maxCompletedCommitTs;
    }

    on eSpecSnapshotReadDone do (ev: (readerId: int, readTs: int, val0: int, val1: int)) {
      if (ev.readerId in readerFloor) {
        assert ev.readTs >= readerFloor[ev.readerId],
          format("EXTERNAL CONSISTENCY VIOLATION: reader {0} got readTs={1} < prior completed commitTs={2}",
                 ev.readerId, ev.readTs, readerFloor[ev.readerId]);
      }
    }
  }
}

spec NoSplitBrainDecisionSpec observes eSpecShardCommit, eSpecTxnRolledBack {
  var committedTxns: set[int];
  var rolledBackTxns: set[int];

  start state Monitoring {
    on eSpecShardCommit do (ev: (startTs: int, shardId: int, commitTs: int, val: int)) {
      assert !(ev.startTs in rolledBackTxns),
        format("SPLIT-BRAIN VIOLATION: txn startTs={0} committed on shard {1} after rollback!",
               ev.startTs, ev.shardId);
      committedTxns += (ev.startTs);
    }

    on eSpecTxnRolledBack do (ev: (startTs: int, shardId: int)) {
      assert !(ev.startTs in committedTxns),
        format("SPLIT-BRAIN VIOLATION: txn startTs={0} rolled back on shard {1} after commit!",
               ev.startTs, ev.shardId);
      rolledBackTxns += (ev.startTs);
    }
  }
}
