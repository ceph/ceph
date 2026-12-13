------------------------ MODULE MetadataAuthority ------------------------
EXTENDS FiniteSets, Integers, TLC

CONSTANTS RequestIds, MaxGeneration, MaxRevision, MaxTransition

ASSUME /\ IsFiniteSet(RequestIds)
       /\ RequestIds # {}
       /\ MaxGeneration >= 2
       /\ MaxRevision >= 1
       /\ MaxTransition >= 2

\* This model follows one bucket instance. Authority generations and migration
\* transition identities are independently monotonic.
Backends == {"rados", "foundationdb", "memory"}
Phases == {"stable", "copying", "fenced", "activating", "quarantined"}
Generations == 0..MaxGeneration
Revisions == 0..MaxRevision
Transitions == 0..MaxTransition

NoBackend == "none"
NoGeneration == -1
NoRevision == -1
NoTransition == -1

Request(id, backend, generation) ==
  [id |-> id, backend |-> backend, generation |-> generation]

RequestSet ==
  [id : RequestIds, backend : Backends, generation : Generations]

CommitSet ==
  [backend : Backends,
   generation : Generations,
   controlBackend : Backends,
   controlGeneration : Generations,
   phase : Phases,
   activeGeneration : Generations]

CutoverSet ==
  [fromBackend : Backends,
   toBackend : Backends,
   fromGeneration : Generations,
   toGeneration : Generations,
   transition : Transitions,
   supported : BOOLEAN,
   copyRevision : Revisions,
   sourceRevision : Revisions,
   preparedGeneration : Generations,
   preparedRevision : Revisions,
   preparedTransition : Transitions]

VARIABLES
  phase,
  authority,
  generation,
  target,
  targetGeneration,
  transition,
  fleetQuiesced,
  targetSupported,
  authorityRevision,
  copiedRevision,
  preparedGeneration,
  preparedRevision,
  preparedTransition,
  activeGeneration,
  inflight,
  committed,
  rejected,
  cutovers,
  bucketExists,
  coordinatorReady,
  evidenceConsistent,
  lastTransition

\* Durable protocol state, outstanding sink calls, and finite audit histories:
variables ==
  <<phase, authority, generation, target, targetGeneration, transition,
    fleetQuiesced, targetSupported, authorityRevision, copiedRevision,
    preparedGeneration, preparedRevision, preparedTransition,
    activeGeneration, inflight,
    committed, rejected, cutovers, bucketExists, coordinatorReady,
    evidenceConsistent, lastTransition>>

BackendPrepared(backend, expectedGeneration, expectedRevision,
                expectedTransition) ==
  /\ preparedGeneration[backend] = expectedGeneration
  /\ preparedRevision[backend] = expectedRevision
  /\ preparedTransition[backend] = expectedTransition

BackendActive(backend, expectedGeneration) ==
  activeGeneration[backend] = expectedGeneration

ActiveBackends ==
  {backend \in Backends : activeGeneration[backend] # NoGeneration}

\* Admission sees the RADOS control record. A final sink sees only its local
\* active generation; it cannot perform an atomic cross-store authority read.
Admissible ==
  /\ phase \in {"stable", "copying"}
  /\ ~fleetQuiesced
  /\ bucketExists
  /\ evidenceConsistent
  /\ BackendActive(authority, generation)

NoRequestWithId(id) ==
  \A request \in inflight : request.id # id

CanCommit(request) ==
  /\ bucketExists
  /\ BackendActive(request.backend, request.generation)

TypeOK ==
  /\ phase \in Phases
  /\ authority \in Backends
  /\ generation \in Generations
  /\ target \in Backends \cup {NoBackend}
  /\ targetGeneration \in Generations \cup {NoGeneration}
  /\ transition \in Transitions \cup {NoTransition}
  /\ fleetQuiesced \in BOOLEAN
  /\ targetSupported \in BOOLEAN
  /\ authorityRevision \in Revisions
  /\ copiedRevision \in Revisions \cup {NoRevision}
  /\ preparedGeneration \in
       [Backends -> Generations \cup {NoGeneration}]
  /\ preparedRevision \in [Backends -> Revisions \cup {NoRevision}]
  /\ preparedTransition \in
       [Backends -> Transitions \cup {NoTransition}]
  /\ activeGeneration \in [Backends -> Generations \cup {NoGeneration}]
  /\ inflight \subseteq RequestSet
  /\ committed \subseteq CommitSet
  /\ rejected \subseteq RequestSet
  /\ cutovers \subseteq CutoverSet
  /\ bucketExists \in BOOLEAN
  /\ coordinatorReady \in BOOLEAN
  /\ evidenceConsistent \in BOOLEAN
  /\ lastTransition \in Transitions \cup {NoTransition}

Init ==
  /\ phase = "stable"
  /\ authority = "rados"
  /\ generation = 0
  /\ target = NoBackend
  /\ targetGeneration = NoGeneration
  /\ transition = NoTransition
  /\ fleetQuiesced = FALSE
  /\ targetSupported = TRUE
  /\ authorityRevision = 0
  /\ copiedRevision = NoRevision
  /\ preparedGeneration =
       [backend \in Backends |-> IF backend = "rados" THEN 0 ELSE NoGeneration]
  /\ preparedRevision =
       [backend \in Backends |-> IF backend = "rados" THEN 0 ELSE NoRevision]
  /\ preparedTransition =
       [backend \in Backends |-> NoTransition]
  /\ activeGeneration =
       [backend \in Backends |-> IF backend = "rados" THEN 0 ELSE NoGeneration]
  /\ inflight = {}
  /\ committed = {}
  /\ rejected = {}
  /\ cutovers = {}
  /\ bucketExists = TRUE
  /\ coordinatorReady = TRUE
  /\ evidenceConsistent = TRUE
  /\ lastTransition = NoTransition

\* Authority remains at the source while an explicitly selected target is
\* copied:
BeginMigration(toBackend, supported) ==
  /\ phase = "stable"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ bucketExists
  /\ ~fleetQuiesced
  /\ generation < MaxGeneration
  /\ lastTransition < MaxTransition
  /\ target = NoBackend
  /\ toBackend \in Backends \ {authority}
  /\ BackendActive(authority, generation)
  /\ phase' = "copying"
  /\ target' = toBackend
  /\ targetGeneration' = generation + 1
  /\ transition' = lastTransition + 1
  /\ targetSupported' = supported
  /\ copiedRevision' = NoRevision
  /\ UNCHANGED <<authority, generation, fleetQuiesced, authorityRevision,
                 preparedGeneration, preparedRevision, preparedTransition,
                 activeGeneration,
                 inflight, committed, rejected, cutovers, bucketExists,
                 coordinatorReady, evidenceConsistent, lastTransition>>

\* Support plus a copied revision matching authority is the completeness proof:
CopyTarget ==
  /\ phase = "copying"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ BackendActive(authority, generation)
  /\ copiedRevision' = authorityRevision
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, preparedGeneration, preparedRevision,
                 preparedTransition,
                 activeGeneration, inflight, committed, rejected, cutovers,
                 bucketExists, coordinatorReady, evidenceConsistent,
                 lastTransition>>

QuiesceFleet ==
  /\ phase = "copying"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ ~fleetQuiesced
  /\ BackendActive(authority, generation)
  /\ fleetQuiesced' = TRUE
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, targetSupported, authorityRevision,
                 copiedRevision, preparedGeneration, preparedRevision,
                 preparedTransition,
                 activeGeneration, inflight, committed, rejected, cutovers,
                 bucketExists, coordinatorReady, evidenceConsistent,
                 lastTransition>>

PrepareTarget(known) ==
  /\ phase = "copying"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ fleetQuiesced
  /\ inflight = {}
  /\ targetSupported
  /\ copiedRevision = authorityRevision
  /\ BackendActive(authority, generation)
  /\ preparedGeneration' =
       [preparedGeneration EXCEPT ![target] = targetGeneration]
  /\ preparedRevision' =
       [preparedRevision EXCEPT ![target] = copiedRevision]
  /\ preparedTransition' =
       [preparedTransition EXCEPT ![target] = transition]
  /\ coordinatorReady' = known
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, activeGeneration,
                 inflight, committed, rejected, cutovers, bucketExists,
                 evidenceConsistent, lastTransition>>

\* Disable the source before transferring authority. A lost response leaves
\* enough durable state for recovery to observe whether deactivation happened.
DisableSource(known) ==
  /\ phase = "copying"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ fleetQuiesced
  /\ inflight = {}
  /\ targetSupported
  /\ copiedRevision = authorityRevision
  /\ BackendPrepared(
       target, targetGeneration, authorityRevision, transition)
  /\ BackendActive(authority, generation)
  /\ activeGeneration' =
       [activeGeneration EXCEPT ![authority] = NoGeneration]
  /\ coordinatorReady' = known
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, preparedGeneration,
                 preparedRevision, preparedTransition, inflight, committed,
                 rejected, cutovers,
                 bucketExists, evidenceConsistent, lastTransition>>

\* Before authority moves, an aborted cutover may restore the source:
RestoreSource(known) ==
  /\ phase = "copying"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ fleetQuiesced
  /\ inflight = {}
  /\ ActiveBackends = {}
  /\ activeGeneration' =
       [activeGeneration EXCEPT ![authority] = generation]
  /\ coordinatorReady' = known
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, preparedGeneration,
                 preparedRevision, preparedTransition, inflight, committed,
                 rejected, cutovers,
                 bucketExists, evidenceConsistent, lastTransition>>

MarkFenced ==
  /\ phase = "copying"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ fleetQuiesced
  /\ inflight = {}
  /\ targetSupported
  /\ copiedRevision = authorityRevision
  /\ BackendPrepared(
       target, targetGeneration, authorityRevision, transition)
  /\ ActiveBackends = {}
  /\ phase' = "fenced"
  /\ UNCHANGED <<authority, generation, target, targetGeneration, transition,
                 fleetQuiesced, targetSupported, authorityRevision,
                 copiedRevision, preparedGeneration, preparedRevision,
                 preparedTransition,
                 activeGeneration, inflight, committed, rejected, cutovers,
                 bucketExists, coordinatorReady, evidenceConsistent,
                 lastTransition>>

CancelFence ==
  /\ phase = "fenced"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ ActiveBackends = {}
  /\ phase' = "copying"
  /\ UNCHANGED <<authority, generation, target, targetGeneration, transition,
                 fleetQuiesced, targetSupported, authorityRevision,
                 copiedRevision, preparedGeneration, preparedRevision,
                 preparedTransition,
                 activeGeneration, inflight, committed, rejected, cutovers,
                 bucketExists, coordinatorReady, evidenceConsistent,
                 lastTransition>>

CutoverRecord ==
  [fromBackend |-> authority,
   toBackend |-> target,
   fromGeneration |-> generation,
   toGeneration |-> targetGeneration,
   transition |-> transition,
   supported |-> targetSupported,
   copyRevision |-> copiedRevision,
   sourceRevision |-> authorityRevision,
   preparedGeneration |-> preparedGeneration[target],
   preparedRevision |-> preparedRevision[target],
   preparedTransition |-> preparedTransition[target]]

\* This RADOS control-record step transfers ownership while both sinks are
\* inactive. Target activation follows as a separate backend-local operation.
CommitAuthority(known) ==
  /\ phase = "fenced"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ fleetQuiesced
  /\ inflight = {}
  /\ targetSupported
  /\ copiedRevision = authorityRevision
  /\ BackendPrepared(
       target, targetGeneration, authorityRevision, transition)
  /\ ActiveBackends = {}
  /\ phase' = "activating"
  /\ authority' = target
  /\ generation' = targetGeneration
  /\ lastTransition' = transition
  /\ cutovers' = cutovers \cup {CutoverRecord}
  /\ coordinatorReady' = known
  /\ UNCHANGED <<target, targetGeneration, transition, fleetQuiesced,
                 targetSupported, authorityRevision, copiedRevision,
                 preparedGeneration, preparedRevision, preparedTransition,
                 activeGeneration,
                 inflight, committed, rejected, bucketExists,
                 evidenceConsistent>>

ActivateAuthority(known) ==
  /\ phase = "activating"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ fleetQuiesced
  /\ BackendPrepared(
       authority, generation, authorityRevision, transition)
  /\ ActiveBackends = {}
  /\ activeGeneration' =
       [activeGeneration EXCEPT ![authority] = generation]
  /\ coordinatorReady' = known
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, preparedGeneration,
                 preparedRevision, preparedTransition, inflight, committed,
                 rejected, cutovers,
                 bucketExists, evidenceConsistent, lastTransition>>

CompleteCutover(known) ==
  /\ phase = "activating"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ fleetQuiesced
  /\ BackendActive(authority, generation)
  /\ phase' = "stable"
  /\ target' = NoBackend
  /\ targetGeneration' = NoGeneration
  /\ transition' = NoTransition
  /\ targetSupported' = TRUE
  /\ copiedRevision' = NoRevision
  /\ coordinatorReady' = known
  /\ UNCHANGED <<authority, generation, fleetQuiesced, authorityRevision,
                 preparedGeneration, preparedRevision, preparedTransition,
                 activeGeneration,
                 inflight, committed, rejected, cutovers, bucketExists,
                 evidenceConsistent, lastTransition>>

AbortMigration ==
  /\ phase = "copying"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ BackendActive(authority, generation)
  /\ activeGeneration[target] = NoGeneration
  /\ phase' = "stable"
  /\ target' = NoBackend
  /\ targetGeneration' = NoGeneration
  /\ transition' = NoTransition
  /\ fleetQuiesced' = FALSE
  /\ targetSupported' = TRUE
  /\ copiedRevision' = NoRevision
  /\ lastTransition' = transition
  /\ UNCHANGED <<authority, generation, authorityRevision,
                 preparedGeneration, preparedRevision, preparedTransition,
                 activeGeneration,
                 inflight, committed, rejected, cutovers, bucketExists,
                 coordinatorReady, evidenceConsistent>>

UnquiesceFleet ==
  /\ phase = "stable"
  /\ coordinatorReady
  /\ evidenceConsistent
  /\ fleetQuiesced
  /\ BackendActive(authority, generation)
  /\ fleetQuiesced' = FALSE
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, targetSupported, authorityRevision,
                 copiedRevision, preparedGeneration, preparedRevision,
                 preparedTransition,
                 activeGeneration, inflight, committed, rejected, cutovers,
                 bucketExists, coordinatorReady, evidenceConsistent,
                 lastTransition>>

\* Arbitrary delivery represents work admitted by a stale caller. The final
\* sink, rather than admission alone, must reject a stale backend or generation.
DeliverMutation(id, backend, requestedGeneration) ==
  /\ bucketExists
  /\ NoRequestWithId(id)
  /\ inflight' =
       inflight \cup {Request(id, backend, requestedGeneration)}
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, preparedGeneration,
                 preparedRevision, preparedTransition, activeGeneration,
                 committed, rejected,
                 cutovers, bucketExists, coordinatorReady,
                 evidenceConsistent, lastTransition>>

AdmitCurrentMutation(id) ==
  /\ Admissible
  /\ DeliverMutation(id, authority, generation)

CommitRecord(request) ==
  [backend |-> request.backend,
   generation |-> request.generation,
   controlBackend |-> authority,
   controlGeneration |-> generation,
   phase |-> phase,
   activeGeneration |-> activeGeneration[request.backend]]

CommitMutation(request) ==
  /\ request \in inflight
  /\ CanCommit(request)
  /\ authorityRevision < MaxRevision
  /\ inflight' = inflight \ {request}
  /\ committed' = committed \cup {CommitRecord(request)}
  /\ authorityRevision' = authorityRevision + 1
  /\ copiedRevision' =
       IF phase = "copying" THEN NoRevision ELSE copiedRevision
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 preparedGeneration, preparedRevision, preparedTransition,
                 activeGeneration,
                 rejected, cutovers, bucketExists, coordinatorReady,
                 evidenceConsistent, lastTransition>>

RejectMutation(request) ==
  /\ request \in inflight
  /\ ~CanCommit(request)
  /\ inflight' = inflight \ {request}
  /\ rejected' = rejected \cup {request}
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, preparedGeneration,
                 preparedRevision, preparedTransition, activeGeneration,
                 committed, cutovers,
                 bucketExists, coordinatorReady, evidenceConsistent,
                 lastTransition>>

Reshard ==
  /\ Admissible
  /\ authorityRevision < MaxRevision
  /\ authorityRevision' = authorityRevision + 1
  /\ copiedRevision' =
       IF phase = "copying" THEN NoRevision ELSE copiedRevision
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 preparedGeneration, preparedRevision, preparedTransition,
                 activeGeneration,
                 inflight, committed, rejected, cutovers, bucketExists,
                 coordinatorReady, evidenceConsistent, lastTransition>>

DeleteBucket ==
  /\ phase = "stable"
  /\ Admissible
  /\ inflight = {}
  /\ authorityRevision < MaxRevision
  /\ bucketExists' = FALSE
  /\ authorityRevision' = authorityRevision + 1
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported, copiedRevision,
                 preparedGeneration, preparedRevision, preparedTransition,
                 activeGeneration,
                 inflight, committed, rejected, cutovers, coordinatorReady,
                 evidenceConsistent, lastTransition>>

CrashCoordinator ==
  /\ coordinatorReady
  /\ coordinatorReady' = FALSE
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, preparedGeneration,
                 preparedRevision, preparedTransition, activeGeneration,
                 inflight, committed,
                 rejected, cutovers, bucketExists, evidenceConsistent,
                 lastTransition>>

RecoverCoordinator ==
  /\ ~coordinatorReady
  /\ phase # "quarantined"
  /\ coordinatorReady' = TRUE
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, preparedGeneration,
                 preparedRevision, preparedTransition, activeGeneration,
                 inflight, committed,
                 rejected, cutovers, bucketExists, evidenceConsistent,
                 lastTransition>>

\* Contradictory durable evidence first closes admission. Existing source work
\* may drain before the last locally active sink is disabled and quarantined.
ContradictEvidence ==
  /\ phase # "quarantined"
  /\ evidenceConsistent
  /\ evidenceConsistent' = FALSE
  /\ fleetQuiesced' = TRUE
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, targetSupported, authorityRevision,
                 copiedRevision, preparedGeneration, preparedRevision,
                 preparedTransition,
                 activeGeneration, inflight, committed, rejected, cutovers,
                 bucketExists, coordinatorReady, lastTransition>>

DisableForQuarantine ==
  /\ phase # "quarantined"
  /\ ~evidenceConsistent
  /\ inflight = {}
  /\ activeGeneration' =
       [backend \in Backends |-> NoGeneration]
  /\ UNCHANGED <<phase, authority, generation, target, targetGeneration,
                 transition, fleetQuiesced, targetSupported,
                 authorityRevision, copiedRevision, preparedGeneration,
                 preparedRevision, preparedTransition, inflight, committed,
                 rejected, cutovers,
                 bucketExists, coordinatorReady, evidenceConsistent,
                 lastTransition>>

EnterQuarantine ==
  /\ phase # "quarantined"
  /\ ~evidenceConsistent
  /\ ActiveBackends = {}
  /\ phase' = "quarantined"
  /\ coordinatorReady' = FALSE
  /\ UNCHANGED <<authority, generation, target, targetGeneration, transition,
                 fleetQuiesced, targetSupported, authorityRevision,
                 copiedRevision, preparedGeneration, preparedRevision,
                 preparedTransition,
                 activeGeneration, inflight, committed, rejected, cutovers,
                 bucketExists, evidenceConsistent, lastTransition>>

Next ==
  \/ \E backend \in Backends \ {authority} : BeginMigration(backend, TRUE)
  \/ \E backend \in Backends \ {authority} : BeginMigration(backend, FALSE)
  \/ CopyTarget
  \/ QuiesceFleet
  \/ PrepareTarget(TRUE)
  \/ PrepareTarget(FALSE)
  \/ DisableSource(TRUE)
  \/ DisableSource(FALSE)
  \/ RestoreSource(TRUE)
  \/ RestoreSource(FALSE)
  \/ MarkFenced
  \/ CancelFence
  \/ CommitAuthority(TRUE)
  \/ CommitAuthority(FALSE)
  \/ ActivateAuthority(TRUE)
  \/ ActivateAuthority(FALSE)
  \/ CompleteCutover(TRUE)
  \/ CompleteCutover(FALSE)
  \/ AbortMigration
  \/ UnquiesceFleet
  \/ \E id \in RequestIds : AdmitCurrentMutation(id)
  \/ \E id \in RequestIds, backend \in Backends,
       requestedGeneration \in Generations :
       DeliverMutation(id, backend, requestedGeneration)
  \/ \E request \in inflight : CommitMutation(request)
  \/ \E request \in inflight : RejectMutation(request)
  \/ Reshard
  \/ DeleteBucket
  \/ CrashCoordinator
  \/ RecoverCoordinator
  \/ ContradictEvidence
  \/ DisableForQuarantine
  \/ EnterQuarantine

Spec == Init /\ [][Next]_variables

MigrationShape ==
  /\ (phase = "stable" =>
        /\ target = NoBackend
        /\ targetGeneration = NoGeneration
        /\ transition = NoTransition)
  /\ (phase \in {"copying", "fenced"} =>
        /\ target \in Backends \ {authority}
        /\ targetGeneration = generation + 1
        /\ transition = lastTransition + 1)
  /\ (phase = "activating" =>
        /\ target = authority
        /\ targetGeneration = generation
        /\ transition = lastTransition)
  /\ (phase = "fenced" =>
        /\ fleetQuiesced
        /\ targetSupported
        /\ copiedRevision = authorityRevision
        /\ BackendPrepared(
             target, targetGeneration, authorityRevision, transition)
        /\ ActiveBackends = {})
  /\ (phase = "activating" =>
        /\ fleetQuiesced
        /\ preparedGeneration[authority] = generation
        /\ preparedRevision[authority] \in Revisions
        /\ preparedRevision[authority] <= authorityRevision
        /\ preparedTransition[authority] = transition
        /\ ActiveBackends \in {{}, {authority}})
  /\ (phase = "quarantined" =>
        /\ ~evidenceConsistent
        /\ ActiveBackends = {})

AtMostOneActiveBackend ==
  Cardinality(ActiveBackends) <= 1

ActiveBackendIsAuthority ==
  \A backend \in ActiveBackends :
    /\ backend = authority
    /\ activeGeneration[backend] = generation

ConsistentStableAuthorityIsActive ==
  (phase = "stable" /\ evidenceConsistent) =>
    BackendActive(authority, generation)

NoMisroutedCommit ==
  \A commit \in committed :
    /\ commit.generation = commit.controlGeneration
    /\ commit.activeGeneration = commit.generation
    /\ commit.phase # "quarantined"

NoIncompleteCutover ==
  \A cutover \in cutovers :
    /\ cutover.toBackend # cutover.fromBackend
    /\ cutover.toGeneration = cutover.fromGeneration + 1
    /\ cutover.supported
    /\ cutover.copyRevision = cutover.sourceRevision
    /\ cutover.preparedGeneration = cutover.toGeneration
    /\ cutover.preparedRevision = cutover.sourceRevision
    /\ cutover.preparedTransition = cutover.transition

NoFallback ==
  \A commit \in committed : commit.backend = commit.controlBackend

TransitionIdentityPreserved ==
  /\ (phase \in {"copying", "fenced"} =>
        transition = lastTransition + 1)
  /\ (phase = "activating" => transition = lastTransition)
  /\ \A cutover \in cutovers : cutover.transition <= lastTransition
  /\ \A first \in cutovers :
       \A second \in cutovers :
         first.transition = second.transition => first = second

ContradictionClosesAdmission ==
  ~evidenceConsistent =>
    /\ fleetQuiesced
    /\ ~Admissible

=============================================================================
