// Test drivers orchestrating PercolatorStore, RadosCluster, and concurrent RGW workers.

machine BaseDriver {
  start state Run {
    entry (cfg: tTestConfig) {
      var perc: machine;
      var rados: machine;
      var c1: machine;
      var c2: machine;
      var a1: machine;
      var lc1: machine;
      var m1: machine;

      perc = new PercolatorStore(cfg);
      rados = new RadosCluster(cfg);

      if (cfg.enablePercolatorGuard) {
        send perc, ePercInit, this;
        receive { case ePercInitResp: (ok: bool) { assert ok; } }
      }

      c1 = new CompleteWorker();
      c2 = new CompleteWorker();
      a1 = new AbortWorker();
      lc1 = new LifecycleWorker();

      send c1, eStartWorker, (
        workerId = 1, cfg = cfg, perc = perc, rados = rados,
        requestedEtag = 100, retryAfter = true
      );
      send c2, eStartWorker, (
        workerId = 2, cfg = cfg, perc = perc, rados = rados,
        requestedEtag = 100, retryAfter = false
      );
      send a1, eStartWorker, (
        workerId = 3, cfg = cfg, perc = perc, rados = rados,
        requestedEtag = 100, retryAfter = false
      );
      send lc1, eStartWorker, (
        workerId = 4, cfg = cfg, perc = perc, rados = rados,
        requestedEtag = 100, retryAfter = false
      );

      if (cfg.allowPartReupload || cfg.allowHeadMutator) {
        m1 = new ObjectMutatorWorker();
        send m1, eStartWorker, (
          workerId = 5, cfg = cfg, perc = perc, rados = rados,
          requestedEtag = 100, retryAfter = false
        );
      }
    }
  }
}

// --- Buggy variant drivers ---

machine DriverBuggyNoPercolatorGuard {
  start state Init {
    entry {
      new BaseDriver((
        versioned = false,
        enablePercolatorGuard = false,
        buggyOverwriteCompleting = false,
        buggyUnconditionalRevert = false,
        buggyEarlyPartHistoryGc = false,
        allowPartReupload = false,
        allowHeadMutator = false,
        allowPreconditionFail = false,
        allowPostHeadCrash = true,
        allowPostCompleteCrash = true
      ));
    }
  }
}

machine DriverBuggyOverwriteCompleting {
  start state Init {
    entry {
      new BaseDriver((
        versioned = true,
        enablePercolatorGuard = true,
        buggyOverwriteCompleting = true,
        buggyUnconditionalRevert = false,
        buggyEarlyPartHistoryGc = false,
        allowPartReupload = false,
        allowHeadMutator = false,
        allowPreconditionFail = false,
        allowPostHeadCrash = true,
        allowPostCompleteCrash = false
      ));
    }
  }
}

machine DriverBuggyUnconditionalRevert {
  start state Init {
    entry {
      new BaseDriver((
        versioned = false,
        enablePercolatorGuard = true,
        buggyOverwriteCompleting = false,
        buggyUnconditionalRevert = true,
        buggyEarlyPartHistoryGc = false,
        allowPartReupload = false,
        allowHeadMutator = false,
        allowPreconditionFail = false,
        allowPostHeadCrash = true,
        allowPostCompleteCrash = false
      ));
    }
  }
}

machine DriverBuggyEarlyPartHistoryGc {
  start state Init {
    entry {
      new BaseDriver((
        versioned = false,
        enablePercolatorGuard = true,
        buggyOverwriteCompleting = false,
        buggyUnconditionalRevert = false,
        buggyEarlyPartHistoryGc = true,
        allowPartReupload = true,
        allowHeadMutator = false,
        allowPreconditionFail = false,
        allowPostHeadCrash = true,
        allowPostCompleteCrash = false
      ));
    }
  }
}

// --- Fixed production matrix drivers ---

machine DriverFixedUnversionedFaultMatrix {
  start state Init {
    entry {
      new BaseDriver((
        versioned = false,
        enablePercolatorGuard = true,
        buggyOverwriteCompleting = false,
        buggyUnconditionalRevert = false,
        buggyEarlyPartHistoryGc = false,
        allowPartReupload = false,
        allowHeadMutator = true,
        allowPreconditionFail = true,
        allowPostHeadCrash = true,
        allowPostCompleteCrash = true
      ));
    }
  }
}

machine DriverFixedVersionedFaultMatrix {
  start state Init {
    entry {
      new BaseDriver((
        versioned = true,
        enablePercolatorGuard = true,
        buggyOverwriteCompleting = false,
        buggyUnconditionalRevert = false,
        buggyEarlyPartHistoryGc = false,
        allowPartReupload = false,
        allowHeadMutator = true,
        allowPreconditionFail = true,
        allowPostHeadCrash = true,
        allowPostCompleteCrash = true
      ));
    }
  }
}

machine DriverFixedPartReuploadMatrix {
  start state Init {
    entry {
      new BaseDriver((
        versioned = false,
        enablePercolatorGuard = true,
        buggyOverwriteCompleting = false,
        buggyUnconditionalRevert = false,
        buggyEarlyPartHistoryGc = false,
        allowPartReupload = true,
        allowHeadMutator = false,
        allowPreconditionFail = true,
        allowPostHeadCrash = true,
        allowPostCompleteCrash = true
      ));
    }
  }
}

machine DriverFixedFullVersionedReuploadMatrix {
  start state Init {
    entry {
      new BaseDriver((
        versioned = true,
        enablePercolatorGuard = true,
        buggyOverwriteCompleting = false,
        buggyUnconditionalRevert = false,
        buggyEarlyPartHistoryGc = false,
        allowPartReupload = true,
        allowHeadMutator = true,
        allowPreconditionFail = true,
        allowPostHeadCrash = true,
        allowPostCompleteCrash = true
      ));
    }
  }
}
