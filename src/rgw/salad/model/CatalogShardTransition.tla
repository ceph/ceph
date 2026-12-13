-------------------- MODULE CatalogShardTransition --------------------
EXTENDS Integers, FiniteSets, TLC

CONSTANTS Shards, InitialShards, MaxEpoch

ASSUME /\ Shards # {}
       /\ InitialShards # {}
       /\ InitialShards \subseteq Shards
       /\ MaxEpoch >= 2

NoGeneration == 0
OldGeneration == 1
NewGeneration == 2
Generations == {NoGeneration, OldGeneration, NewGeneration}
Phases == {"StableOld", "Disabling", "Fenced", "Activating", "StableNew"}
Epochs == 0..MaxEpoch

VARIABLES
  phase,
  quiesced,
  drained,
  present,
  active,
  backendEpoch,
  lockEpoch,
  latestEpoch

variables ==
  <<phase, quiesced, drained, present, active, backendEpoch,
    lockEpoch, latestEpoch>>

TypeOK ==
  /\ phase \in Phases
  /\ quiesced \in BOOLEAN
  /\ drained \in BOOLEAN
  /\ present \subseteq Shards
  /\ present # {}
  /\ active \in [Shards -> Generations]
  /\ backendEpoch \in [Shards -> Epochs]
  /\ lockEpoch \in Epochs
  /\ latestEpoch \in Epochs

Init ==
  /\ phase = "StableOld"
  /\ quiesced = FALSE
  /\ drained = FALSE
  /\ present = InitialShards
  /\ active = [s \in Shards |->
       IF s \in InitialShards THEN OldGeneration ELSE NoGeneration]
  /\ backendEpoch = [s \in Shards |-> 0]
  /\ lockEpoch = 0
  /\ latestEpoch = 0

Acquire ==
  /\ lockEpoch = 0
  /\ latestEpoch < MaxEpoch
  /\ lockEpoch' = latestEpoch + 1
  /\ latestEpoch' = latestEpoch + 1
  /\ UNCHANGED <<phase, quiesced, drained, present, active, backendEpoch>>

Expire ==
  /\ lockEpoch # 0
  /\ lockEpoch' = 0
  /\ UNCHANGED <<phase, quiesced, drained, present, active,
                 backendEpoch, latestEpoch>>

Quiesce ==
  /\ phase = "StableOld"
  /\ quiesced' = TRUE
  /\ UNCHANGED <<phase, drained, present, active, backendEpoch,
                 lockEpoch, latestEpoch>>

Drain ==
  /\ quiesced
  /\ drained' = TRUE
  /\ UNCHANGED <<phase, quiesced, present, active, backendEpoch,
                 lockEpoch, latestEpoch>>

BeginDisable ==
  /\ phase = "StableOld"
  /\ quiesced
  /\ drained
  /\ lockEpoch # 0
  /\ phase' = "Disabling"
  /\ UNCHANGED <<quiesced, drained, present, active, backendEpoch,
                 lockEpoch, latestEpoch>>

DisableShard(shard, epoch) ==
  /\ phase \in {"Disabling", "Fenced", "Activating", "StableNew"}
  /\ shard \in present
  /\ epoch \in 1..latestEpoch
  /\ epoch >= backendEpoch[shard]
  /\ active[shard] \in {OldGeneration, NoGeneration}
  /\ active' = [active EXCEPT ![shard] = NoGeneration]
  /\ backendEpoch' = [backendEpoch EXCEPT ![shard] = epoch]
  /\ UNCHANGED <<phase, quiesced, drained, present,
                 lockEpoch, latestEpoch>>

RecordFence ==
  /\ phase = "Disabling"
  /\ lockEpoch # 0
  /\ \A s \in present : active[s] = NoGeneration
  /\ phase' = "Fenced"
  /\ UNCHANGED <<quiesced, drained, present, active, backendEpoch,
                 lockEpoch, latestEpoch>>

BeginActivate ==
  /\ phase = "Fenced"
  /\ lockEpoch # 0
  /\ phase' = "Activating"
  /\ UNCHANGED <<quiesced, drained, present, active, backendEpoch,
                 lockEpoch, latestEpoch>>

ActivateShard(shard, epoch) ==
  /\ phase \in {"Activating", "StableNew"}
  /\ shard \in present
  /\ epoch \in 1..latestEpoch
  /\ epoch >= backendEpoch[shard]
  /\ active[shard] \in {NoGeneration, NewGeneration}
  /\ active' = [active EXCEPT ![shard] = NewGeneration]
  /\ backendEpoch' = [backendEpoch EXCEPT ![shard] = epoch]
  /\ UNCHANGED <<phase, quiesced, drained, present,
                 lockEpoch, latestEpoch>>

Complete ==
  /\ phase = "Activating"
  /\ lockEpoch # 0
  /\ \A s \in present : active[s] = NewGeneration
  /\ phase' = "StableNew"
  /\ quiesced' = FALSE
  /\ drained' = FALSE
  /\ UNCHANGED <<present, active, backendEpoch, lockEpoch, latestEpoch>>

\* Reshard is excluded while an administrative topology lock is held. It is
\* also rejected by the central binding while fenced or activating. If a lock
\* expires during disable fan-out, the new shard inherits the still-
\* authoritative old generation and must be disabled by the replacement
\* executor before it can record the central fence:
Reshard(shard) ==
  /\ lockEpoch = 0
  /\ shard \in Shards \ present
  /\ phase \in {"StableOld", "Disabling", "StableNew"}
  /\ present' = present \union {shard}
  /\ active' = [active EXCEPT ![shard] =
       IF phase = "StableNew" THEN NewGeneration ELSE OldGeneration]
  /\ backendEpoch' = [backendEpoch EXCEPT ![shard] = 0]
  /\ UNCHANGED <<phase, quiesced, drained, lockEpoch, latestEpoch>>

Next ==
  \/ Acquire
  \/ Expire
  \/ Quiesce
  \/ Drain
  \/ BeginDisable
  \/ RecordFence
  \/ BeginActivate
  \/ Complete
  \/ \E shard \in Shards, epoch \in Epochs :
       DisableShard(shard, epoch)
  \/ \E shard \in Shards, epoch \in Epochs :
       ActivateShard(shard, epoch)
  \/ \E shard \in Shards : Reshard(shard)

StableOldIsComplete ==
  phase = "StableOld" =>
    \A s \in present : active[s] = OldGeneration

StableNewIsComplete ==
  phase = "StableNew" =>
    \A s \in present : active[s] = NewGeneration

DisablingHasOnlyOldOrOff ==
  phase = "Disabling" =>
    \A s \in present : active[s] \in {OldGeneration, NoGeneration}

FenceHasNoActiveShard ==
  phase = "Fenced" =>
    \A s \in present : active[s] = NoGeneration

ActivatingHasOnlyNewOrOff ==
  phase = "Activating" =>
    \A s \in present : active[s] \in {NoGeneration, NewGeneration}

AbsentShardsAreOff ==
  \A s \in Shards \ present : active[s] = NoGeneration

PartialFanoutRemainsQuiesced ==
  phase \in {"Disabling", "Fenced", "Activating"} => quiesced /\ drained

BackendEpochsDoNotLead ==
  \A s \in Shards : backendEpoch[s] <= latestEpoch

Spec == Init /\ [][Next]_variables

=======================================================================
