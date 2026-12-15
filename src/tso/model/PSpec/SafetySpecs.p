/*
 * Formal Safety Specifications for MON-dictated TSO (TSOMonitor / librados-tso):
 *  1. UniqueTimestampsSpec: No timestamp is EVER issued twice across all servers/epochs/faults.
 *  2. DisjointWindowsSpec: Every new epoch's granted [baseTs, upperTs) is strictly disjoint
 *     from all prior epochs' granted windows.
 *  3. PerClientMonotonicSpec: Every client observes strictly increasing ts and non-decreasing epoch.
 */

spec UniqueTimestampsSpec observes eSpecTsIssued {
  var issued: set[int];

  start state Monitoring {
    on eSpecTsIssued do (ev: (clientId: int, memberId: int, epoch: int, ts: int)) {
      assert !(ev.ts in issued),
        format("Duplicate timestamp ts={0} issued by member={1} epoch={2}", ev.ts, ev.memberId, ev.epoch);
      issued += (ev.ts);
    }
  }
}

spec DisjointWindowsSpec observes eSpecMonGrant {
  var maxEpoch: int;
  var maxUpper: int;
  var epochOwner: map[int, int];

  start state Monitoring {
    entry {
      maxEpoch = 0;
      maxUpper = 0;
    }

    on eSpecMonGrant do (g: (epoch: int, memberId: int, instId: int, baseTs: int, upperTs: int)) {
      assert g.baseTs < g.upperTs, "Invalid empty/inverted MON window";
      if (g.epoch < maxEpoch) {
        assert false,
          format("Window overlap: stale grant epoch={0} < maxEpoch={1} for member={2}", g.epoch, maxEpoch, g.memberId);
      }
      if (g.epoch > maxEpoch) {
        // Brand new epoch MUST start strictly at or above previous high-water upperTs
        assert g.baseTs >= maxUpper,
          format("Window overlap: new epoch={0} baseTs={1} < prev maxUpper={2}", g.epoch, g.baseTs, maxUpper);
        maxEpoch = g.epoch;
        epochOwner[g.epoch] = g.memberId;
      } else {
        // Same-epoch extension MUST belong to the exact same leader
        assert (g.epoch in epochOwner) && epochOwner[g.epoch] == g.memberId,
          format("Window overlap: split-brain grant in epoch={0} for member={1}", g.epoch, g.memberId);
      }
      if (g.upperTs > maxUpper) {
        maxUpper = g.upperTs;
      }
    }
  }
}

spec PerClientMonotonicSpec observes eSpecClientAccepted {
  var lastTsByClient: map[int, int];
  var lastEpochByClient: map[int, int];

  start state Monitoring {
    on eSpecClientAccepted do (ev: (clientId: int, epoch: int, ts: int)) {
      if (ev.clientId in lastTsByClient) {
        assert ev.ts > lastTsByClient[ev.clientId],
          format("Non-monotonic client ts: client={0} got {1} <= prev {2}", ev.clientId, ev.ts, lastTsByClient[ev.clientId]);
        assert ev.epoch >= lastEpochByClient[ev.clientId],
          format("Epoch regression: client={0} got epoch {1} < prev {2}", ev.clientId, ev.epoch, lastEpochByClient[ev.clientId]);
      }
      lastTsByClient[ev.clientId] = ev.ts;
      lastEpochByClient[ev.clientId] = ev.epoch;
    }
  }
}

/*
 * 4. ExternalConsistencySpec (Herlihy & Wing cross-client real-time linearizability):
 *    If ANY client A completes alloc_ts() -> t_A strictly BEFORE client B invokes
 *    alloc_ts() -> t_B, then t_B MUST be strictly greater than t_A.
 *    Concurrent (overlapping) operations across clients may linearize in either order.
 */
spec ExternalConsistencySpec observes eSpecClientInvoke, eSpecClientComplete {
  var maxCompletedTs: int;
  var invokeFloor: map[int, int];

  start state Monitoring {
    entry {
      maxCompletedTs = 0;
    }

    on eSpecClientInvoke do (clientId: int) {
      invokeFloor[clientId] = maxCompletedTs;
    }

    on eSpecClientComplete do (ev: (clientId: int, epoch: int, ts: int)) {
      var floor: int;
      floor = 0;
      if (ev.clientId in invokeFloor) {
        floor = invokeFloor[ev.clientId];
      }
      assert ev.ts > floor,
        format("External consistency violation: client={0} invoked after ts={1} completed, but got stale ts={2} (epoch={3})",
               ev.clientId, floor, ev.ts, ev.epoch);
      if (ev.ts > maxCompletedTs) {
        maxCompletedTs = ev.ts;
      }
    }
  }
}

/*
 * 5. EpochServingOrderSpec (majority-lease model only): the goal of the lease
 *    itself. Once any timestamp of epoch e' has been issued, no daemon issues a
 *    timestamp of an epoch e < e' (real-time order = schedule order). This is
 *    stronger than ExternalConsistencySpec, which needs a client to complete on
 *    the new epoch and another to invoke afterwards before it can notice.
 */
spec EpochServingOrderSpec observes eSpecTsIssued {
  var maxEpoch: int;
  var maxEpochMember: int;

  start state Monitoring {
    on eSpecTsIssued do (ev: (clientId: int, memberId: int, epoch: int, ts: int)) {
      assert ev.epoch >= maxEpoch,
        format("Lease overlap: member={0} issued ts={1} in epoch {2} after member={3} served epoch {4}",
               ev.memberId, ev.ts, ev.epoch, maxEpochMember, maxEpoch);
      if (ev.epoch > maxEpoch) {
        maxEpoch = ev.epoch;
        maxEpochMember = ev.memberId;
      }
    }
  }
}
