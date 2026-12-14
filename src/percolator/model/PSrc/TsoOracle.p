// Linearizable librados-tso Oracle Machine.
// Models alloc_ts(), alloc_ts_batch(K), and shared-tick alloc_read_ts().

machine TsoOracle {
  var nextTs: int;

  start state Serving {
    entry {
      nextTs = 10;
    }

    on eTsoAllocTs do (req: (replyTo: machine, minTs: int)) {
      var ts: int;
      if (req.minTs >= nextTs) {
        ts = req.minTs + 1;
      } else {
        ts = nextTs;
      }
      nextTs = ts + 1;
      announce eSpecTsoIssued, ts;
      send req.replyTo, eTsoReply, (ts = ts, maxTs = ts);
    }

    on eTsoAllocBatch do (req: (replyTo: machine, count: int)) {
      var base: int;
      var k: int;
      k = req.count;
      if (k < 1) {
        k = 1;
      }
      base = nextTs;
      nextTs = base + k;
      announce eSpecTsoIssued, base + k - 1;
      send req.replyTo, eTsoReply, (ts = base, maxTs = base + k - 1);
    }

    on eTsoAllocReadTs do (replyTo: machine) {
      var ts: int;
      ts = nextTs;
      nextTs = ts + 1;
      announce eSpecTsoIssued, ts;
      send replyTo, eTsoReply, (ts = ts, maxTs = ts);
    }
  }
}
