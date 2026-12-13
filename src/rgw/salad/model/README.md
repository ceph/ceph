# SALAD Authority Models

`CatalogExecutionFence.tla` isolates the distributed-executor rule used by the
production coordinator. Acquiring the per-bucket RADOS lock creates a strictly
new execution epoch. Backend transition receipts accept a newer epoch or the
same epoch's replay, but reject an older executor. The model allows an expired
executor to continue until its replacement reaches a backend; after that
backend records the replacement's epoch, the stale executor cannot change it.
Central commits require the current lock epoch. The model checks that issued,
lock, committed control, and backend epochs cannot lead the latest issued
execution epoch, and that successful control and backend fences never regress.
For finite checking, it renumbers possibly-gapped RADOS object versions into
the same compact monotonic order.

`CatalogShardTransition.tla` checks the concrete multi-shard consequence of
that fence. Disable and activation fan-out may stop after any shard and resume
under a replacement execution epoch. Every partial state remains externally
quiesced, the fenced state has no active shard, and stable authority is recorded
only after every shard accepts the same generation. Per-shard execution epochs
never regress, and the model admits late completions from any captured prior
epoch, so an old executor cannot undo a takeover. Reshard may
publish a new shard only while the administrative topology lock is absent. If
the lock expires during partial disable fan-out, that shard inherits the old
generation and the replacement executor must disable it before recording the
central fence. Fenced and activating control states reject reshard before it
can publish a new layout, so there is no corresponding partial-activation
topology change.

`MetadataAuthority.tla` is the executable safety model for the first
per-bucket object-catalog authority protocol. It deliberately models durable
protocol facts rather than the eventual C++ representation.

The model checks:

- at most one effective source, and one whenever ordinary admission is open;
- complete, supported target state before either direction of cutover;
- unique migration identities and preparation bound to the copied revision;
- quiescence, draining, and fencing around the first cutover implementation;
- final-sink rejection of delayed or stale-generation mutations;
- no automatic fallback after authority moves;
- idempotent recovery after known and indeterminate target preparation or
  control-record completion; and
- fail-closed quarantine on contradictory durable evidence.

The source and target never consult one imaginary cross-store transaction.
Target preparation does not activate it. The protocol quiesces admission,
drains work, disables the source in its own backend, records the fence,
transfers authority in the RADOS control record, and only then activates the
target locally. The source and target are deliberately unavailable between
source deactivation and target activation. That availability gap is the price
of a sound first cutover without a distributed transaction.

A backend's prepared record binds its transition and target generation to the
exact copied source revision. A late source mutation therefore requires
another copy and another preparation; an old receipt from an aborted or
retried transition cannot authorize the same target generation.

Arbitrary delivered mutations model work admitted by a stale caller. Ordinary
admission is disabled after the fleet is quiesced, but the final sink still
checks its locally active generation. Resharding advances the proof frontier and
invalidates an in-progress copy. Bucket deletion is admitted only in stable
authority state; an administrator must abort a migration before deletion.

Run TLC with the official TLA+ tools:

```console
java -XX:+UseParallelGC -jar /path/to/tla2tools.jar \
  -config MetadataAuthority.cfg MetadataAuthority.tla
```

Or use the SALAD check entry point from the repository root:

```console
SALAD_TLA2TOOLS_JAR=/path/to/tla2tools.jar \
  src/test/rgw/salad/run-rgw-salad-checks.sh --model
```

To run the focused execution-fence model directly:

```console
java -XX:+UseParallelGC -jar /path/to/tla2tools.jar \
  -config CatalogExecutionFence.cfg CatalogExecutionFence.tla
```

The checked finite configuration models three backends, two authority
transitions, three distinct migration attempts, and one source revision
advance. That is enough to exercise explicit target selection, consecutive
migrations, copy invalidation, and an aborted attempt without identity reuse.
Larger bounds increase coverage but do not replace review of the abstraction
itself.
