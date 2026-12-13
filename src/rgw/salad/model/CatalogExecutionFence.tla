--------------------- MODULE CatalogExecutionFence ---------------------
EXTENDS Integers, TLC

CONSTANT MaxEpoch

ASSUME MaxEpoch >= 2

NoEpoch == 0
Epochs == 0..MaxEpoch
IssuedEpochs == 1..MaxEpoch

VARIABLES
  lockEpoch,
  latestEpoch,
  issuedEpochs,
  controlEpoch,
  previousControlEpoch,
  backendEpoch,
  previousBackendEpoch

variables ==
  <<lockEpoch, latestEpoch, issuedEpochs,
    controlEpoch, previousControlEpoch,
    backendEpoch, previousBackendEpoch>>

TypeOK ==
  /\ lockEpoch \in Epochs
  /\ latestEpoch \in Epochs
  /\ issuedEpochs \subseteq IssuedEpochs
  /\ controlEpoch \in Epochs
  /\ previousControlEpoch \in Epochs
  /\ backendEpoch \in Epochs
  /\ previousBackendEpoch \in Epochs

Init ==
  /\ lockEpoch = NoEpoch
  /\ latestEpoch = 0
  /\ issuedEpochs = {}
  /\ controlEpoch = 0
  /\ previousControlEpoch = 0
  /\ backendEpoch = 0
  /\ previousBackendEpoch = 0

Acquire ==
  /\ lockEpoch = NoEpoch
  /\ latestEpoch < MaxEpoch
  /\ latestEpoch' = latestEpoch + 1
  /\ lockEpoch' = latestEpoch'
  /\ issuedEpochs' = issuedEpochs \cup {latestEpoch'}
  /\ UNCHANGED <<controlEpoch, previousControlEpoch,
                 backendEpoch, previousBackendEpoch>>

Expire ==
  /\ lockEpoch # NoEpoch
  /\ lockEpoch' = NoEpoch
  /\ UNCHANGED <<latestEpoch, issuedEpochs,
                 controlEpoch, previousControlEpoch,
                 backendEpoch, previousBackendEpoch>>

Release(epoch) ==
  /\ lockEpoch = epoch
  /\ lockEpoch' = NoEpoch
  /\ UNCHANGED <<latestEpoch, issuedEpochs,
                 controlEpoch, previousControlEpoch,
                 backendEpoch, previousBackendEpoch>>

ControlCommit(epoch) ==
  /\ lockEpoch = epoch
  /\ previousControlEpoch' = controlEpoch
  /\ controlEpoch' = epoch
  /\ UNCHANGED <<lockEpoch, latestEpoch, issuedEpochs,
                 backendEpoch, previousBackendEpoch>>

BackendWrite(epoch) ==
  /\ epoch \in issuedEpochs
  /\ epoch >= backendEpoch
  /\ previousBackendEpoch' = backendEpoch
  /\ backendEpoch' = epoch
  /\ UNCHANGED <<lockEpoch, latestEpoch, issuedEpochs,
                 controlEpoch, previousControlEpoch>>

Next ==
  \/ Acquire
  \/ Expire
  \/ \E epoch \in IssuedEpochs : Release(epoch)
  \/ \E epoch \in IssuedEpochs : ControlCommit(epoch)
  \/ \E epoch \in IssuedEpochs : BackendWrite(epoch)

IssuedEpochsDoNotLead ==
  issuedEpochs \subseteq 1..latestEpoch

LockEpochDoesNotLead ==
  lockEpoch <= latestEpoch

ControlEpochDoesNotLead ==
  controlEpoch <= latestEpoch

BackendEpochDoesNotLead ==
  backendEpoch <= latestEpoch

ControlFencesNeverRegress ==
  previousControlEpoch <= controlEpoch

BackendFencesNeverRegress ==
  previousBackendEpoch <= backendEpoch

Spec == Init /\ [][Next]_variables

=======================================================================
