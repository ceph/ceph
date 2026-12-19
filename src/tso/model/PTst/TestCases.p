module TsoSystem = { TSOMonitor, TSOServer, TSOClient, TsoDriver };

// Faulty protocol variants (must be caught by formal safety specifications)
test tcBuggyUnboundedZombie [main=T_BuggyUnboundedZombie]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_BuggyUnboundedZombie });

test tcBuggySameIdRestart [main=T_BuggySameIdRestart]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_BuggySameIdRestart });

test tcBuggyStaleExtend [main=T_BuggyStaleExtend]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_BuggyStaleExtend });

test tcBuggyAdminFailOverlap [main=T_BuggyAdminFailOverlap]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_BuggyAdminFailOverlap });

test tcBuggyUnfencedZombieLease [main=T_BuggyUnfencedZombieLease]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_BuggyUnfencedZombieLease });

test tcBuggyStandbyShrinkTtl [main=T_BuggyStandbyShrinkTtl]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_BuggyStandbyShrinkTtl });

test tcBuggySameIdLiveTakeover [main=T_BuggySameIdLiveTakeover]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_BuggySameIdLiveTakeover });

test tcBuggyReadTsEquality [main=T_BuggyReadTsEquality]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_BuggyReadTsEquality });

// Production protocol variants (all 4 safety invariants must hold across all schedules)
test tcFixedCrashZombieRestart [main=T_FixedCrashZombieRestart]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_FixedCrashZombieRestart });

test tcFixedFullFaultMatrix [main=T_FixedFullFaultMatrix]:
  assert UniqueTimestampsSpec, DisjointWindowsSpec, PerClientMonotonicSpec, ExternalConsistencySpec
  in (union TsoSystem, { T_FixedFullFaultMatrix });
