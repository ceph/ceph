# SALad Metadata Source Frontier

This document selects the source protocol introduced with projection schema 2.
Schema 5 retains it unchanged, adds the durable checksum attribute and derived
multipart part count, and canonicalizes native category-none delete markers.
The protocol covers one bucket instance at a time and does not depend on SAL
traversal, a live listing of bucket instances, or a physical cross-pool
snapshot.

## Selected Shape

The activation unit is one bucket instance. The operations in schema 5—object
listing, version listing, and current-object HEAD—have no cross-bucket
consistency requirement. Per-bucket activation therefore gives the smallest
correct failure domain, bounds every frontier by one index layout, and lets a
placement change or reshard rebuild only the affected bucket.

Bucket-instance metadata remains topology authority. A source epoch is an
immutable observation bound to:

- the bucket identity and the bucket-instance revision that declared this source
- the native bucket marker used to derive object-head names
- the zone-configuration revision used when resolving its placement pools
- the current index generation, kind, shard count, index pool, and shard
  object names
- every data pool permitted by that placement configuration
- the projection schema version

The source-epoch ledger does not choose native topology. Its revisions identify
source declarations, rather than every later metadata write. Versioning, quota,
request policy and attribute-only updates retain the source epoch and perform
no lifecycle I/O. A changed marker, layout or resolved pool membership makes
that source ineligible. Native RGW's conditional write remains the mutation
guard; the attachment trusts its result and its bucket snapshot.

Each admitted data-pool ID maps to exactly one name and namespace. Native
index completion records carry a pool ID, but no namespace, so a placement
which reuses one ID across namespaces cannot provide an unambiguous HEAD
witness and is rejected.

A stable epoch has one current normal index layout and no target layout or
active lifecycle transition. Indexless buckets are outside the current
listing slice. Projection schema 5 admits the only current native shard hash,
`Mod`; another hash is a new epoch-schema case rather than an implicit match.
A target layout is recorded by native bucket metadata, but it is deliberately
not admitted as a source member while resharding is in progress.

Partition identities use a logical ordinal and the exact native object name.
The old native `num_shards == 0` convention is one effective partition with
ordinal zero and the unsharded base object name; the internal `-1` routing
sentinel is not persisted as source topology.

Zone-wide activation was rejected because it would require an atomic catalog
that RGW does not have, couple unrelated bucket failures and rebuilds, and
make the active witness and frontier grow without helping a supported
operation. A future operational inventory may summarize independently active
buckets, but that summary is not serving authority.

| Activation unit | Correctness and cost |
| --- | --- |
| Zone generation | Needs an otherwise unnecessary atomic bucket catalog and a growing frontier; one failed or changed bucket blocks and rebuilds unrelated buckets. |
| Bucket instance | Matches every schema-5 consistency scope; bounds source state, FDB activation, recovery, and failure to one bucket. This is the selected unit. |
| Composed bucket frontiers | Can be added for a future cross-bucket operation without changing the bucket proof, but no current operation can justify its extra witness and read-admission policy. |

## Journal-First Cut

Each index shard has two monotonic orders:

- a work order assigned before an operation can first affect authoritative
  object-head or index state
- an event order assigned when its canonical index effect commits

Mutation, pending completion, version stage, repair, and administrative work
share the work order. A terminal work item either emits a full canonical
event, emits an explicit no-op, or durably invalidates the source epoch. This
unifies their closure rule instead of maintaining several unrelated notions
of “pending.” The work and event positions have different strong types in the
durable contract because neither order can be compared meaningfully with the
other.

A named cut is built as follows for every shard in the source epoch:

1. Atomically register an event-retention pin and record the current event
   position `L`. Trimming cannot pass `L` until the cut is released.
2. After every shard is pinned, scan the live authoritative index. Join only
   the selected current normal HEAD records; listing rows and delete markers
   are index-only.
3. After that shard's scan completes, record work barrier `W`. New work may
   continue and receives an order greater than `W`.
4. Close every work item through `W`. A canonical terminal result contributes
   its event; an unrepresentable result invalidates the epoch. Work after `W`
   cannot delay this cut.
5. Record event upper position `U`, then capture the contiguous event suffix
   `(L, U]`. Apply its full-state events after the baseline. Overlap is
   intentionally harmless.
6. Reject any failed index/head join and confirm the declared source membership.
   Atomically seal the ledger's immutable
   `{partition, L, W, U, page counts}` vector when every member is complete.

The scan must finish before `W` is sampled. This is what lets continuous
post-barrier traffic proceed without entering the cut. A partially pinned or
partially captured cut is never readable. Opening, sealing, invalidating,
beginning release, and retiring a named cut are idempotent; reopening the same
name returns its durable state rather than selecting new boundaries.

The final native-source observation and ledger seal are not a cross-object
RADOS transaction. A topology transition makes the old source ineligible for
activation or serving; an unrelated metadata revision does not. Native lifecycle
retention keeps its named partitions available until the cut releases them.

This protocol is preferable to pool snapshots for this slice. It uses the
canonical event stream to repair every live-scan overlap, works across the
head pools named by individual index entries, and does not create a global
RADOS snapshot or freeze writes. A wider snapshot cohort remains unjustified
until an operation requires one wall-clock view of multiple source members.

## Canonical Index/HEAD Join

Each current normal index entry carries an `rgw_bucket_entry_ver` pool and
RADOS epoch. The source:

1. validates that the pool is a member of the epoch's resolved data-pool set
2. reads the exact head from that pool with `assert_version(epoch)`
3. obtains the projected attributes and returned object version in that same
   read operation
4. checks the object identity and witness again before canonicalization

A zero version, unknown pool, missing head, assertion failure, or identity
mismatch never falls through to a newer head. It creates a durable unresolved
join. A suffix event closes that work only when it definitively replaces or
removes the same selected version. Otherwise the join invalidates the source
epoch and forces reconstruction. Delete markers do not have object heads and
therefore do not use this join.

An operation can race the join without corrupting the result. If the asserted
version is still readable, the baseline contains exactly that version and a
later event replaces it as needed. If it is no longer readable, the operation
was assigned work before changing the head; closure through `W` either
provides the superseding event or prevents sealing.

## Physical FDB Projection

Schema 5 uses three logical row families per bucket generation:

- one exact listing row or fallback disposition for every admitted version
- one current listing row or fallback disposition for every object name
- one inline current-HEAD record, delete-marker selection, or fallback
  disposition for every object name

There is no exact HEAD row for each noncurrent version and no current pointer
that requires a second FDB lookup. Version listing needs only index fields,
while exact-version HEAD is already a schema-5 fallback. When an unlink
promotes an older version, its canonical event must supply or durably schedule
the asserted HEAD join before the frontier can advance.

This layout minimizes baseline data-pool reads and FDB storage, makes current
HEAD a single-row read, and changes all views for one object name in one FDB
transaction. Its cost is an asserted point read when a previously noncurrent
version becomes current. Prejoining and retaining every noncurrent head would
pay that cost for every version even though the current slice cannot read
them.

## Durable Contract

[`metadata_source_cut.h`](include/operation/metadata_source_cut.h) defines the
storage-neutral values and transition checks. Physical RADOS snapshots,
object contexts, iterators, and SAL objects are absent from the contract.

An epoch contains the complete native topology observation. Cut progress is
stored separately per epoch partition so retries update bounded rows instead
of rewriting one growing manifest. Native source-work rows retain unresolved
operations until they publish, complete as no-ops, or invalidate the source. A
sealed frontier contains only its immutable token, cut and epoch identities,
schema, and ordered `{partition, L, W, U, page counts}` vector. An activation
witness will bind the FDB generation to that frontier token and the same native
revisions; readers do not reinterpret source internals.

The readiness predicate is the conjunction of:

```text
stable and matching bucket/placement authority
+ exact epoch partition membership
+ event retention established from every L
+ complete baseline scan
+ all source work through every W terminal
+ every event through every U captured contiguously
+ every required asserted-head join proved
+ no durable invalidation
```

A journal high-water position satisfies only one term of this expression.

## Safety Argument

Consider an admitted effect in one partition.

- If its canonical event commits at or before `L`, the later live scan
  observes it or a later state of the same key.
- If its work position is at or before `W` and its event follows `L`, closure
  makes its full canonical result appear through `U`, or invalidates the cut.
- If its work position follows `W`, it is outside the work frontier. A
  terminal event which happens to commit through `U` may safely be included;
  unfinished later work makes no claim on this cut.

The baseline may therefore contain an effect also present in the suffix, but
full-state upsert/remove events make that replay idempotent. A key inserted or
removed behind the scan cursor is still represented by its event. No effect
through the frontier can occur in neither baseline nor suffix.

The asserted join proves that every projected current HEAD belongs to the
index version that selected it. Unresolved joins prevent sealing. Source
transitions bracket native membership changes, and shard source bindings and
invalidation prevent combining different source histories. Lifecycle retention
preserves the members afterward; unrelated metadata revisions do not affect
this argument. Together these establish:

```text
sealed projection = complete bucket baseline + every admitted effect through
                    the per-partition frontier vector
```

No claim is made that different shards or unrelated object names represent
one wall-clock instant. All versions and views for one object name remain on
one shard and are applied atomically in FDB.

## Liveness Argument

With stable topology, finite scan pages, available storage, and eventual
terminal resolution of work through each captured `W`, the cut seals after a
finite amount of work. Traffic begun after `W` does not postpone it. Lost
responses repeat named, idempotent transitions and recover their committed
state.

An unjoinable head, noncanonical administrative mutation, or permanently
indeterminate pre-barrier operation does not wait forever: bounded recovery
records an invalidation and permits cleanup and a new epoch. Event retention
must apply backpressure rather than silently trim a pinned suffix.

## Topology Transitions

| Native transition | Source ordering and result |
| --- | --- |
| Bucket creation | Index shards and the bucket-instance authority are prepared in their native order. Until a stable per-bucket epoch is built, verified, and activated, requests use the authoritative path. No global inventory is needed for safety. |
| Bucket removal | Removal intent or loss of the bucket-instance authority makes its activation witness ineligible. Durable retirement state retains old epoch pins until cleanup; a recreated bucket has a different instance identity. |
| Placement/configuration change | A changed placement rule or resolved pool membership prevents new sealing and use of the old activation. Resolve pools again and build a new epoch. |
| Reshard target creation | The source lifecycle becomes changing and the topology phase becomes `resharding`. The old activation is ineligible and the partial target is not a source member. |
| Reshard copy/catch-up | No cut can open or seal while the target is transitional. Raw copy rows never enter the mutation suffix. |
| Reshard activation | The versioned bucket-instance write makes the completed target current. Its new stable revision names a new per-bucket epoch and partition set. |
| Old-index retirement | Retirement waits for every cut and generation retaining the old epoch. Its durable ledger entry outlives shard deletion and is removed only after all pins release. |
| Direct BI change or unjournaled repair | The operation participates in source work and emits canonically, or terminates with durable epoch invalidation. It cannot disappear behind a high-water mark. |

### Native authority and missing evidence

The native source makes the bucket-instance object in the zone's domain-root
pool authoritative. Its object id is `.bucket.meta.` followed by the bucket
instance metadata key, with the tenant separator normalized from `/` to `:`.
Reads return an `RGWObjVersionTracker`; writes and removals apply that tracker
to the RADOS operation. That native conditional write guards the mutation.
Foreground source completion uses the successfully written bucket snapshot;
it does not reread the bucket to validate the native write. Recovery loads the
bucket when it has no such snapshot. The local `zone_info.<zone-id>` object
supplies placement pools and the revision recorded with a source declaration.
Observation reads that object once, without a second bucket/zone validation
pass. Later metadata revisions preserve the declaration when source membership
is unchanged.

Native declarations name the user-visible head pool rather than every tail storage
class. Reopening an older declaration retains its registered pool set when the
currently required head is covered by numeric pool ID and namespace. Diagnostic
pool renames and unrelated tail-class additions do not retarget a declaration.
Request mutation admission separately compares the gateway's loaded placement
with the selected FDB generation's immutable placement. A bounded cache avoids
repeating that FDB lookup on cache hits; existing final generation fences remain.

The source audit gives the following ordering. “Completion evidence” below is
evidence SALad must add; observing a native object merely because it exists is
not enough.

| Transition | Native order and authoritative point | Capture consequence |
| --- | --- | --- |
| Ordinary creation | `RGWRados::create_bucket()` initializes all index shards, then writes the versioned bucket-instance object and entry point. The instance write is the first authoritative topology observation. | A matching completion record may be written after the instance write. Completion trusts the native write snapshot and binds initialized shards. |
| Metadata-sync creation | `RGWBucketInstanceMetadataHandler::put()` writes the bucket-instance object before `put_post()` initializes the index. | The instance can look stable while its shards do not yet exist. Captures must wait for explicit initialization-complete evidence bound to that exact instance version. |
| Reshard target creation | `init_target_layout()` creates the target shards first, then writes `target_index` and `InLogrecord` or `InProgress` to the bucket-instance object under its version guard. | Unannounced target objects are harmless because they are not source members. Once the metadata write commits, no capture may open or seal against that instance revision. |
| Reshard cancellation | Target cleanup occurs before a guarded bucket-instance write clears `target_index` and the resharding state. Cleanup errors can be nonfatal. | The new stable instance revision needs completion evidence; leftover target objects are not members and can be collected independently. |
| Reshard activation | After copy and catch-up, `commit_target_layout()` moves the target to `current_index`, clears the target and transition state, and commits one guarded bucket-instance write. | That write creates the only candidate stable topology. Its completion evidence must bind the new current generation and exact shard set. |
| Old-index retirement | `commit_reshard()` may retire the old index after activation and ignores cleanup errors. The SALad-enabled cleanup operation atomically refuses removal while source work or a capture pin remains. | Native cleanup defers while an old epoch is pinned. Durable release, rather than best-effort cleanup, authorizes retirement. |
| Bucket removal | The entry point is removed, then the bucket-instance object is removed with its version guard; ordinary index cleanup follows asynchronously and is best effort. Multisite may instead write a deleted instance revision. | Removal intent must be durable before the instance can disappear. Removal intent or a missing authority makes an activation ineligible, while retained epoch membership drives eventual shard cleanup. |
| Placement change | The bucket instance names a placement rule, while its pool mapping comes from the separately versioned zone-info object. | A capture binds its physical index and registered head sources. An unregistered head or changed index source prevents sealing or activation and requires a new epoch; unrelated configuration and tail-class changes preserve it. |

This rules out a tempting but incorrect shortcut: `resharding == None` is not
by itself proof of usable topology. Metadata-sync creation has exactly that
shape before index initialization finishes. The minimal extra lifecycle
record therefore names the bucket instance revision, placement revision,
current index generation, exact members, and whether native preparation
completed. It is evidence about native authority, not a second topology
catalog.

## Caller Interface

The native lifecycle service brackets creation, removal and changes to source
membership. The attachment bypasses it for ordinary metadata-only writes before
allocating a lifecycle or opening a pool. Reshard progress still joins its
pending transition. The operation identity must be durable, unique to that
logical change, and reused after a lost response:

```cpp
basic_metadata_source_lifecycle lifecycle {storage, native, scope, bucket};

if (const auto begun = lifecycle.begin_change(
      operation, intended_revision);
    !begun) {
  return report_lifecycle_failure(begun.error());
}

if (const auto changed = update_bucket_instance(); changed < 0) {
  return changed;
}

if (const auto stable = lifecycle.publish_stable(operation); !stable) {
  return report_lifecycle_failure(stable.error());
}
```

`publish_stable()` uses the native write's bucket snapshot, or loads native
state during recovery, and binds the initialized shards. Recording the intended
revision prevents recovery from mistaking an uncommitted write for a completed
update. Later metadata-only revisions in the same native version line are
accepted; the epoch retains the revision that declared the source. Foreground
removal trusts the successful native delete instead of checking absence again.
Foreground journal and shard operations use the caller's yield context through
existing RGW RADOS and shard-I/O adapters. A multi-write native transition uses `continue_change()` to
record each successive intended revision before its write while retaining one
logical operation identity. Creation uses `begin_creation()` before publishing
the new authority. Removal uses `begin_removal()` before deleting it and
`confirm_removal()` afterward. `recover()` inspects the durable phase and
performs at most one useful completion or exact-source retirement step, so a
worker can simply reschedule a nonterminal result. Native source observation
and retirement bound their fan-out to 128 concurrent shard operations; the
ledger retains a compact, exact native membership recipe until every member is
safely retired. The recipe distinguishes the unsharded native object from a
numbered one-shard layout and therefore does not grow with the shard count.
`open_epoch()` freshly materializes and verifies the complete ordered shard
list for capture; it never treats the ledger as native authority.

A zone-configuration-only revision change preserves the epoch when the resolved
source domain is unchanged. Changed membership makes `open_epoch()` fail closed
until a prepared source change or reconciliation publishes a new epoch. The
lifecycle service does not invent a topology transition from a zone scan. With SALad enabled, a normal-to-indexless transition is explicitly
rejected; existing indexless buckets remain outside the supported projection
schema rather than being treated as an empty source.

The service borrows its storage and native backend. It is safe to reconstruct
between calls. Reusing an operation identity for a different logical change is
an application error because an earlier committed result may be mistaken for
a replay. Cancellation prevents new work where possible; after an externally
visible retirement effect, recovery favors recording that effect over
pretending it did not happen. If a prepared native write fails before changing
authority, its original operation must be replayed or explicitly reconciled;
recovery cannot safely guess that an in-flight writer has been abandoned.

The caller works with a named verified capture, not with the state machine in
the next section. One bounded call creates or reopens the same durable capture
and advances it. A second bounded call records release intent before removing
any retention pin and can likewise be repeated after a lost response or
restart.

The intended ordinary shape is:

```cpp
const metadata_capture_name capture {
  .bucket = bucket,
  .name = request_id
};

const auto result = captures.advance(capture);
if (!result) {
  return report_capture_failure(result.error());
}

if (const auto frontier = result->frontier()) {
  consume_capture_pages(captures, capture, *frontier);
}
```

`advance()` returns promptly after one configured unit of useful work. A
nonterminal result means the owner should schedule it again; it does not mean
failure. The visible states are only `working`, `ready`, `invalidated`,
`releasing`, and `retired`. `ready` always carries the immutable frontier;
`invalidated` always carries an actionable reason. Storage unavailability,
malformed durable state, cancellation, and exhausted conflict retries are
reported as distinct failures rather than being folded into `working`.
`frontier()` and `invalidation_reason()` are allocation-free borrowed views
and must not outlive the progress value returned by `advance()`.

Only a `ready` capture exposes materialized pages. For each ordered partition,
the frontier gives the exact baseline and event-page counts. Baseline pages
start at an empty native cursor; event pages start at `L` and end at `U`:

```cpp
for (const auto& partition : frontier.partitions) {
  for (std::uint64_t page = 0; page < partition.baseline_pages; ++page) {
    apply(captures.read_baseline_page(
      capture, partition.partition.ordinal, page).value());
  }

  for (std::uint64_t page = 0; page < partition.event_pages; ++page) {
    apply(captures.read_event_page(
      capture, partition.partition.ordinal, page).value());
  }
}
```

Production consumers should translate the returned `std::expected` failures
rather than call `value()`; the compact example only shows the required page
order. A page is committed atomically with the cursor and count which consume
it. Reopening after a crash or lost response therefore reads the same page
once instead of skipping it or inventing a duplicate.

`release(capture)` is valid for any capture that was created successfully. It
turns an in-progress capture into a durable invalidated outcome, records
release intent, and removes bounded retention state until it reports
`retired`. This makes cancellation use the same recoverable cleanup path as a
completed capture. Binding the same name to another bucket is a conflicting
request; it never opens or overwrites the other capture.

The service owns backend references; the capture name and each result own
their values. Callers need not preserve a session object between attempts.
The public API does not expose the internal phases below, member cursors,
ledger keys, RADOS object names, or backend retry counters.

The coordinator stores its immutable epoch once, stores a frontier once when
the capture seals, and keeps each partition's progress in its own row. Its
frequently updated manifest therefore remains constant-sized as shard count
grows. Every manifest update advances a durable operation revision. After a
conflict or an indeterminate commit response, observing a newer revision ends
the current call instead of accidentally performing another unit of work.
Native partition operations may consequently be repeated after their effect;
backends must make them idempotent for the capture name and supplied durable
progress.

### Durable ledger boundary

The coordinator uses one versioned OMAP transaction domain for its own rows.
The exact RADOS object and pool remain an integration decision; they must not
be inferred from or stored in the public capture API.

| Row | Lifetime and update rule |
| --- | --- |
| `manifest` | Created with the epoch and updated on every coordinator transition under the enclosing object's version assertion. It contains only identity, phase, operation revision, and the next partition ordinal. |
| `epoch` | Written once with the manifest. It is immutable and binds the complete native authority observation and membership. |
| `partition/<ordinal>` | Written independently after one idempotent native partition operation. Its key and embedded member must agree. During release, even a missing row invokes named native release before an unpinned row is written: a pin may have committed just before its sidecar update was lost. |
| `baseline/<ordinal>/<page>` | An append-only canonical baseline page. It is written in the same object transaction that advances the partition's opaque native cursor and baseline counts. |
| `event/<ordinal>/<page>` | An append-only contiguous suffix page. It is written in the same object transaction that advances capture from its preceding event position. |
| `frontier` | Written once in the same transaction that seals the manifest. It is immutable and exists only for sealed history. |

Creation writes `manifest + epoch`; sealing writes `manifest + frontier`;
begin-release writes the manifest before any native pin is removed; each
member step writes `manifest + partition` and its page when one was produced;
retirement writes the manifest only after an exact scan proves every member
unpinned. A failed or indeterminate CAS never authorizes another useful unit
in the same call once rereading finds a newer operation revision.

The native shard boundary is separate and equally strict. Acquiring a member
must atomically add a capture-named retention pin and sample that shard's
event high-water mark. Outbox acknowledgement may trim through `L`, but never
past the least retained `L`. It scans event keys without retrieving unused event
values, stops before adjacent OMAP regions, and resolves capped-page lookahead
before staging removals. A cap that prevents even one lookahead key returns
`EAGAIN` instead of falsely reporting that no eligible records remain. Retention
records still supply the existing pin boundary. Releasing disables only that named pin and keeps
a released receipt until shard retirement. The receipt is necessary: an
`advance()` which observed the old coordinator phase may otherwise arrive
after release and recreate a pin behind the release cursor. Shard retirement
is a CLS operation which checks that no active retention pin or unfinished
source work remains and removes the shard, including released receipts, in the
same object transaction. A best-effort caller-side check would leave a race
between the check and removal.

Released receipts therefore accumulate on a long-lived shard until that shard
is retired. This is the deliberate safety side of the replay fence, not the
final collection policy. Any future bounded collection must first prove that
no durable capture coordinator can still issue the corresponding stale pin.

The lifecycle and capture rows belong to a dedicated, versioned
bucket-instance ledger in `domain_root`. The object is named from the stable
bucket-instance key and survives removal of the bucket-instance metadata. It
is not topology authority: a stable ledger observation only permits opening a
capture when native source state has the same layout, generation, pools and
members. Its recorded revisions identify the source declaration; metadata-only
updates do not require a new declaration. This keeps
capture contention local to one bucket and retains the exact membership needed
to finish cleanup after the native metadata is gone.

The ledger also supplies recovery discovery; recording retirement only on an
old shard is insufficient. Bucket deletion removes the bucket-instance object
before best-effort shard cleanup, and reshard activation can stop naming the
old generation before its ignored cleanup attempt. If either attempt is
blocked by a capture pin, no remaining native authority necessarily names the
shard for a later retry. Retirement intent must therefore be durable in the
bucket-instance ledger before the authority transition discards that
membership.

Putting these rows in the bucket-instance object's OMAP is not viable. A
nonexclusive bucket-instance update removes and recreates that object in one
RADOS operation, erasing its OMAP, and deletion erases the object altogether.
An xattr could share an ordinary update but would still lose the cleanup
record at deletion. The separate ledger adds work only to cold bucket-instance
metadata changes, not object request paths.

Lifecycle transitions use a conservative two-object protocol. Before a
topology-changing write or deletion, the ledger moves away from `stable` and
retains the last exact membership. After all new shards exist and the guarded
bucket-instance write succeeds, a fresh native observation may publish
`stable` evidence for that exact revision. Removal intent is durable before
the bucket-instance object is deleted; the ledger is retained until every old
shard has passed atomic pin-aware retirement. A crash can therefore delay a
transition but cannot turn incomplete native state into stable evidence or
lose the membership needed for retry. Captures repeat the native authority
check before sealing, so a capture which raced the first transition write is
invalidated rather than published.

A bounded recovery call lists at most the requested number, with a hard limit
of 128 lifecycle objects, from the dedicated namespace and advances each by
one completion or retirement step. Its cursor is opaque and restartable; this
is recovery discovery, not a topology catalog or request-path authority.

The coordinator keeps one thread-safe immutable-row cache entry. A cold or
restarted service reads and validates the complete epoch and, once present,
the complete frontier. Later bounded calls reread the mutable manifest and
current partition row but reuse those immutable values. The cache is keyed by
the complete capture identity, may evict on every other capture, and can never
grow with the number of captures. Writes and the frequently updated manifest
remain constant-sized with respect to shard count.

## Cut State Transitions

| From | Event | Required evidence | To |
| --- | --- | --- | --- |
| absent | create named cut | immutable epoch exists | `preparing` |
| `preparing` | begin capture | authority matches; every exact member has a retention pin and `L` | `capturing` |
| `capturing` | record progress | monotonic scan, work-closure, suffix, and join state | `capturing` |
| `capturing` | seal | the full readiness conjunction holds | `sealed` |
| `preparing` or `capturing` | irrecoverable source result | durable reason | `invalidated` |
| `sealed` | later proof failure | quarantine and durable reason; frontier is discarded | `invalidated` |
| `sealed` or `invalidated` | request release | terminal history is retained | `releasing` |
| `releasing` with sealed history | later proof failure | frontier is discarded; reason is retained | `releasing` |
| `releasing` | release one partition | the operation is idempotent | `releasing` |
| `releasing` | retire | every exact member reports its pin released | `retired` |

`sealed` and `invalidated` are terminal capture outcomes. `releasing` makes
cleanup intent durable before the first cross-partition pin is removed, so a
crash cannot strand retention behind a falsely retired cut. Retirement
preserves the outcome for audit. A topology change after a valid seal does not
rewrite history; it makes the old activation ineligible and places the change
beyond that frontier.

## Implemented Native Capture Boundary

The native RADOS backend obtains the exact stable epoch from the lifecycle
service, lists each authoritative index shard directly, performs only the
required asserted current-HEAD joins, closes tracked work through `W`, and
captures the contiguous suffix through `U`. Canonical pages, cursor progress,
and page counts share the per-bucket lifecycle ledger and its one optimistic
RADOS object; there is no second journal or SAL traversal. Native page work is
bounded by record and byte limits. An oversized indivisible canonical record,
an unresolved index entry, missing asserted HEAD evidence, a sequence gap, or
changed authority invalidates rather than weakening the proof.
