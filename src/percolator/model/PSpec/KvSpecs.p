// Safety specifications for the KvObject model (Proposals A and B).
//
// KvKeyHistorySpec   For every key, the value a snapshot read at read_ts returns is the
//                    value implied by the committed mutations with commit_ts <= read_ts,
//                    computed from what the clients asked for (PUT v, DELETE, ADD delta),
//                    not from what the object stored. Also: data versions of a key are
//                    written in strictly increasing commit_ts order (no ties), a
//                    transaction writes a key at most once, and no version appears at or
//                    below the read_ts of a read of that key that has already been served.
// KvLogSpec          (Proposal B) A completed scan at read_ts r returns exactly the entries
//                    committed with commit_ts <= r after its cursor, minus those deleted at
//                    or below r; no entry appears with commit_ts <= the read_ts of a
//                    completed scan; a transaction appends at most one entry; two
//                    transactions never share a final key; a tailing consumer has, after
//                    each complete tail scan at r, received every entry with
//                    commit_ts <= r not deleted at or below r, exactly once.
// KvBankSpec         Atomicity of transfers with their counter update:
//                    a + b + c == 200 and count + aux == number of transfers == (100 - a) / 10.
// KvLogSnapshotSpec  Atomicity of log entries with the other writes of their transaction:
//                    the shard counter equals the number of visible log entries.
// TxnSingleCommitTsSpec  A transaction commits every key at the same commit_ts.

type tKvHist = (cts: int, startTs: int, kind: int, arg: int);

spec KvKeyHistorySpec observes eSpecKvVersion, eSpecKvRead {
  var hist: map[int, seq[tKvHist]];
  var maxRead: map[int, int];

  start state Watching {
    on eSpecKvVersion do (ev: (obj: int, key: int, cts: int, startTs: int, kind: int, arg: int)) {
      var id: int;
      var h: seq[tKvHist];
      var i: int;
      id = ev.obj * 1000000 + ev.key;
      if (id in hist) {
        h = hist[id];
      }
      if (sizeof(h) > 0 && ev.cts <= h[sizeof(h) - 1].cts) {
        assert false,
          format("KEY ORDER VIOLATION: obj {0} key {1}: version at commit_ts {2} (txn {3}) written after version at commit_ts {4} (txn {5})",
                 ev.obj, ev.key, ev.cts, ev.startTs, h[sizeof(h) - 1].cts, h[sizeof(h) - 1].startTs);
      }
      i = 0;
      while (i < sizeof(h)) {
        assert h[i].startTs != ev.startTs,
          format("DOUBLE APPLY: txn {0} wrote obj {1} key {2} twice (commit_ts {3} and {4})",
                 ev.startTs, ev.obj, ev.key, h[i].cts, ev.cts);
        i = i + 1;
      }
      if (id in maxRead && ev.cts <= maxRead[id]) {
        assert false,
          format("UNSTABLE READ: obj {0} key {1}: version at commit_ts {2} (txn {3}) appeared after a read at read_ts {4} was served",
                 ev.obj, ev.key, ev.cts, ev.startTs, maxRead[id]);
      }
      h += (sizeof(h), (cts = ev.cts, startTs = ev.startTs, kind = ev.kind, arg = ev.arg));
      hist[id] = h;
    }

    on eSpecKvRead do (ev: (obj: int, key: int, readTs: int, val: int)) {
      var id: int;
      var h: seq[tKvHist];
      var i: int;
      var expected: int;
      id = ev.obj * 1000000 + ev.key;
      if (id in hist) {
        h = hist[id];
      }
      expected = 0;
      i = 0;
      while (i < sizeof(h) && h[i].cts <= ev.readTs) {
        if (h[i].kind == 5) {
          expected = expected + h[i].arg;
        } else if (h[i].kind == 2) {
          expected = 0;
        } else {
          expected = h[i].arg;
        }
        i = i + 1;
      }
      assert ev.val == expected,
        format("SNAPSHOT VALUE VIOLATION: obj {0} key {1} read at {2} returned {3}, committed history gives {4}",
               ev.obj, ev.key, ev.readTs, ev.val, expected);
      if (!(id in maxRead) || maxRead[id] < ev.readTs) {
        maxRead[id] = ev.readTs;
      }
    }
  }
}

spec KvLogSpec observes eSpecLogAppend, eSpecLogScan, eSpecKvVersion, eSpecLogTail {
  var seen: map[int, set[int]];
  var entryCts: map[int, int];
  var entryTxn: map[int, int];
  var appended: set[int];
  var deletedAt: map[int, int];
  var maxScanTs: int;

  start state Watching {
    entry {
      maxScanTs = 0;
    }

    on eSpecLogAppend do (ev: (startTs: int, cts: int, fkey: int)) {
      assert !(ev.startTs in appended),
        format("DUPLICATE LOG ENTRY: txn {0} appended a second entry (key {1}, commit_ts {2})",
               ev.startTs, ev.fkey, ev.cts);
      if (ev.fkey in entryCts) {
        assert false,
          format("LOG KEY COLLISION: txn {0} (commit_ts {1}) and txn {2} (commit_ts {3}) share final key {4}",
                 ev.startTs, ev.cts, entryTxn[ev.fkey], entryCts[ev.fkey], ev.fkey);
      }
      assert ev.cts > maxScanTs,
        format("LOG ENTRY BEHIND CURSOR: txn {0} appended at commit_ts {1} after a scan at read_ts {2} completed",
               ev.startTs, ev.cts, maxScanTs);
      appended += (ev.startTs);
      entryCts[ev.fkey] = ev.cts;
      entryTxn[ev.fkey] = ev.startTs;
    }

    on eSpecKvVersion do (ev: (obj: int, key: int, cts: int, startTs: int, kind: int, arg: int)) {
      if (ev.obj == 0 && IsFinalKey(ev.key) && ev.kind == 2) {
        deletedAt[ev.key] = ev.cts;
      }
    }

    on eSpecLogScan do (ev: (readTs: int, startAfter: int, fkeys: seq[int])) {
      var ks: seq[int];
      var i: int;
      var k: int;
      var expected: set[int];
      ks = keys(entryCts);
      i = 0;
      while (i < sizeof(ks)) {
        k = ks[i];
        if (k > ev.startAfter && entryCts[k] <= ev.readTs &&
            !(k in deletedAt && deletedAt[k] <= ev.readTs)) {
          expected += (k);
        }
        i = i + 1;
      }
      i = 0;
      while (i < sizeof(ev.fkeys)) {
        assert ev.fkeys[i] in expected,
          format("LOG SCAN VIOLATION: scan at read_ts {0} after {1} returned key {2} that is not a committed, undeleted entry at or below it",
                 ev.readTs, ev.startAfter, ev.fkeys[i]);
        i = i + 1;
      }
      assert sizeof(ev.fkeys) == sizeof(expected),
        format("LOG SCAN VIOLATION: scan at read_ts {0} after {1} returned {2} entries, expected {3}: {4}",
               ev.readTs, ev.startAfter, sizeof(ev.fkeys), sizeof(expected), expected);
      if (ev.readTs > maxScanTs) {
        maxScanTs = ev.readTs;
      }
    }

    on eSpecLogTail do (ev: (consumer: int, readTs: int, fkeys: seq[int])) {
      var got: set[int];
      var ks: seq[int];
      var i: int;
      var k: int;
      if (ev.consumer in seen) {
        got = seen[ev.consumer];
      }
      i = 0;
      while (i < sizeof(ev.fkeys)) {
        assert !(ev.fkeys[i] in got),
          format("LOG TAIL VIOLATION: consumer {0} received entry {1} twice", ev.consumer, ev.fkeys[i]);
        got += (ev.fkeys[i]);
        i = i + 1;
      }
      seen[ev.consumer] = got;
      ks = keys(entryCts);
      i = 0;
      while (i < sizeof(ks)) {
        k = ks[i];
        if (entryCts[k] <= ev.readTs && !(k in got) &&
            !(k in deletedAt && deletedAt[k] <= ev.readTs)) {
          assert false,
            format("LOG TAIL VIOLATION: consumer {0} after a complete tail scan at read_ts {1} never received entry {2} (commit_ts {3})",
                   ev.consumer, ev.readTs, k, entryCts[k]);
        }
        i = i + 1;
      }
    }
  }
}

spec KvBankSpec observes eSpecKvBank {
  start state Watching {
    on eSpecKvBank do (ev: (readTs: int, a: int, b: int, c: int, count: int, aux: int)) {
      assert ev.a + ev.b + ev.c == 200,
        format("BANK CONSERVATION VIOLATION at read_ts {0}: a={1} b={2} c={3}", ev.readTs, ev.a, ev.b, ev.c);
      assert (ev.count + ev.aux) * 10 == 100 - ev.a,
        format("COUNTER ATOMICITY VIOLATION at read_ts {0}: count={1} aux={2} but {3} transfers visible (a={4})",
               ev.readTs, ev.count, ev.aux, (100 - ev.a) / 10, ev.a);
    }
  }
}

spec KvLogSnapshotSpec observes eSpecLogSnapshot {
  start state Watching {
    on eSpecLogSnapshot do (ev: (readTs: int, count: int, entries: int)) {
      assert ev.count == ev.entries,
        format("LOG ATOMICITY VIOLATION at read_ts {0}: shard counter {1} but {2} log entries visible",
               ev.readTs, ev.count, ev.entries);
    }
  }
}

spec TxnSingleCommitTsSpec observes eSpecShardCommit {
  var cts: map[int, int];

  start state Watching {
    on eSpecShardCommit do (ev: (startTs: int, shardId: int, commitTs: int, val: int)) {
      if (ev.startTs in cts && cts[ev.startTs] != ev.commitTs) {
        assert false,
          format("COMMIT_TS SPLIT: txn {0} committed at {1} and at {2} (obj {3})",
                 ev.startTs, cts[ev.startTs], ev.commitTs, ev.shardId);
      }
      cts[ev.startTs] = ev.commitTs;
    }
  }
}

// A re-executed prewrite must not tell the client a wrong outcome: ONE_PC_COMMITTED /
// ALREADY_COMMITTED (6, 7) only for a transaction that committed, at that commit_ts;
// WRITE_CONFLICT / ROLLBACK_EXISTS (2, 5), which the client takes as a definite abort,
// only for a transaction that never commits; so is TXN_TOO_OLD (18) from the primary's
// object (the client reads it as "never prewrote the primary"). BELOW_GC_SAFE_POINT (17),
// LOCKED and errors leave the outcome unknown and claim nothing.
spec KvRetryAnswerSpec observes eSpecShardCommit, eSpecTxnRolledBack, eSpecKvRetryAnswer {
  var committed: map[int, int];
  var rolledBack: set[int];
  var claimedAbort: map[int, int];

  start state Watching {
    on eSpecShardCommit do (ev: (startTs: int, shardId: int, commitTs: int, val: int)) {
      if (ev.startTs in claimedAbort) {
        assert false,
          format("WRONG RETRY ANSWER: txn {0} was answered status {1} (abort) but commits at {2}",
                 ev.startTs, claimedAbort[ev.startTs], ev.commitTs);
      }
      committed[ev.startTs] = ev.commitTs;
    }
    on eSpecTxnRolledBack do (ev: (startTs: int, shardId: int)) {
      rolledBack += (ev.startTs);
    }
    on eSpecKvRetryAnswer do (ev: (startTs: int, obj: int, primary: bool, status: int, commitTs: int)) {
      if (ev.status == 6 || ev.status == 7) {
        if (!(ev.startTs in committed)) {
          assert false,
            format("WRONG RETRY ANSWER: txn {0} answered committed ({1}) on obj {2} but has not committed",
                   ev.startTs, ev.status, ev.obj);
        }
        if (committed[ev.startTs] != ev.commitTs) {
          assert false,
            format("WRONG RETRY ANSWER: txn {0} answered commit_ts {1}, committed at {2}",
                   ev.startTs, ev.commitTs, committed[ev.startTs]);
        }
      }
      if (ev.status == 2 || ev.status == 5 || (ev.status == 18 && ev.primary)) {
        if (ev.startTs in committed) {
          assert false,
            format("WRONG RETRY ANSWER: txn {0} answered status {1} (abort) on obj {2} but committed at {3}",
                   ev.startTs, ev.status, ev.obj, committed[ev.startTs]);
        }
        claimedAbort[ev.startTs] = ev.status;
      }
    }
  }
}

// Proposal C: the counter-based sequence.
//   numbers    an entry number is committed at most once (no reuse of a committed number);
//              every number a prewrite reply gave a transaction is the same one, and its
//              committed entries are numbered from it.
//   dense      a completed read at r that returned sequence value n returns every entry in
//              (from, n] (from = trim point for a snapshot reader, max(cursor, trim point)
//              for a tailing consumer), each committed at or below r, with its value.
//   stable     no entry numbered <= n is committed after such a read, and no entry numbered
//              > n has a commit_ts <= r.
//   once       a tailing consumer receives each number once and is never trimmed past.
spec KvSeqSpec observes eSpecSeqEntry, eSpecSeqNumber, eSpecSeqPoll {
  var entryCts: map[int, int];
  var entryTxn: map[int, int];
  var entryVal: map[int, int];
  var told: map[int, int];
  var pollTs: seq[int];
  var pollN: seq[int];
  var delivered: map[int, set[int]];

  start state Watching {
    on eSpecSeqEntry do (ev: (num: int, cts: int, startTs: int, val: int)) {
      var i: int;
      if (ev.num in entryCts) {
        assert false,
          format("SEQ NUMBER REUSED: entry {0} committed by txn {1} at {2} and by txn {3} at {4}",
                 ev.num, entryTxn[ev.num], entryCts[ev.num], ev.startTs, ev.cts);
      }
      i = 0;
      while (i < sizeof(pollTs)) {
        if (ev.num <= pollN[i]) {
          assert false,
            format("SEQ ENTRY BELOW COMPLETED READ: entry {0} (txn {1}) committed at {2} after a read at {3} returned sequence {4}",
                   ev.num, ev.startTs, ev.cts, pollTs[i], pollN[i]);
        }
        if (ev.cts <= pollTs[i]) {
          assert false,
            format("SEQ ENTRY ABOVE READ: entry {0} (txn {1}) committed at {2} <= read_ts {3}, which returned sequence {4}",
                   ev.num, ev.startTs, ev.cts, pollTs[i], pollN[i]);
        }
        i = i + 1;
      }
      if (ev.startTs in told && ev.num < told[ev.startTs]) {
        assert false,
          format("SEQ NUMBER MISMATCH: txn {0} was told number {1} but commits entry {2}",
                 ev.startTs, told[ev.startTs], ev.num);
      }
      entryCts[ev.num] = ev.cts;
      entryTxn[ev.num] = ev.startTs;
      entryVal[ev.num] = ev.val;
    }

    on eSpecSeqNumber do (ev: (startTs: int, first: int, count: int)) {
      var ks: seq[int];
      var i: int;
      if (ev.startTs in told && told[ev.startTs] != ev.first) {
        assert false,
          format("SEQ NUMBER CHANGED: txn {0} was told number {1}, now {2}",
                 ev.startTs, told[ev.startTs], ev.first);
      }
      told[ev.startTs] = ev.first;
      ks = keys(entryTxn);
      i = 0;
      while (i < sizeof(ks)) {
        if (entryTxn[ks[i]] == ev.startTs && ks[i] < ev.first) {
          assert false,
            format("SEQ NUMBER MISMATCH: txn {0} committed entry {1} but is told number {2}",
                   ev.startTs, ks[i], ev.first);
        }
        if (entryTxn[ks[i]] == ev.startTs && ev.count > 0 && ks[i] >= ev.first + ev.count) {
          assert false,
            format("SEQ NUMBER MISMATCH: txn {0} committed entry {1} outside [{2}, {2}+{3})",
                   ev.startTs, ks[i], ev.first, ev.count);
        }
        i = i + 1;
      }
    }

    on eSpecSeqPoll do (ev: (consumer: int, tailing: bool, readTs: int, cursor: int, trimTo: int, n: int,
                             items: map[int, int])) {
      var from: int;
      var num: int;
      var ks: seq[int];
      var i: int;
      var d: set[int];
      if (ev.tailing && ev.trimTo > ev.cursor) {
        assert false,
          format("SEQ TRIMMED PAST CURSOR: consumer {0} at cursor {1} finds the sequence trimmed to {2}",
                 ev.consumer, ev.cursor, ev.trimTo);
      }
      from = ev.trimTo;
      if (ev.tailing && ev.cursor > from) {
        from = ev.cursor;
      }
      num = from + 1;
      while (num <= ev.n) {
        if (!(num in entryCts)) {
          assert false,
            format("SEQ GAP: read at {0} returned sequence {1} but entry {2} is not committed",
                   ev.readTs, ev.n, num);
        }
        if (entryCts[num] > ev.readTs) {
          assert false,
            format("SEQ GAP: read at {0} returned sequence {1} but entry {2} commits later, at {3}",
                   ev.readTs, ev.n, num, entryCts[num]);
        }
        if (!(num in ev.items)) {
          assert false,
            format("SEQ GAP: read at {0} (sequence {1}, from {2}) is missing entry {3} committed at {4}",
                   ev.readTs, ev.n, from, num, entryCts[num]);
        }
        if (ev.items[num] != entryVal[num]) {
          assert false,
            format("SEQ ENTRY VALUE: entry {0} read as {1}, committed as {2}", num, ev.items[num], entryVal[num]);
        }
        num = num + 1;
      }
      ks = keys(entryCts);
      i = 0;
      while (i < sizeof(ks)) {
        if (ks[i] > ev.n && entryCts[ks[i]] <= ev.readTs) {
          assert false,
            format("SEQ ENTRY ABOVE READ: entry {0} committed at {1} <= read_ts {2}, which returned sequence {3}",
                   ks[i], entryCts[ks[i]], ev.readTs, ev.n);
        }
        i = i + 1;
      }
      if (ev.tailing) {
        if (ev.consumer in delivered) {
          d = delivered[ev.consumer];
        }
        ks = keys(ev.items);
        i = 0;
        while (i < sizeof(ks)) {
          if (ks[i] in d) {
            assert false, format("SEQ DUPLICATE DELIVERY: consumer {0} received entry {1} twice", ev.consumer, ks[i]);
          }
          d += (ks[i]);
          i = i + 1;
        }
        delivered[ev.consumer] = d;
      }
      pollTs += (sizeof(pollTs), ev.readTs);
      pollN += (sizeof(pollN), ev.n);
    }
  }
}
