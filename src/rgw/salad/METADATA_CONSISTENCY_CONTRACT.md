# SALad Object-Metadata Consistency Contract

This document defines when a FoundationDB object-metadata generation is a
correct projection of authoritative RGW storage. It is a contract for the
narrow metadata-source slice; it does not define a replacement for every SAL
capability.

The fixed-frontier admission and continuous-convergence cores now exist. The
first RGW request attachment can serve current HEAD from an authoritative FDB
generation after the complete proof below succeeds; the route is startup-gated
and off by default while its live-system gate is completed.

## Projection Domain

Projection schema 5 covers ordered ordinary S3 ListObjects and
ListObjectVersions, including delete markers, and the narrow simple
current-object S3 HEAD path. Its executable admission and shaping policy is
[`operation/metadata_projection.h`](include/operation/metadata_projection.h).
The complete field rationale and producer audit are in
[`METADATA_MUTATION_TOPOLOGY_MAP.md`](METADATA_MUTATION_TOPOLOGY_MAP.md).

Only the empty object namespace, main-category normal rows, and delete markers
are projected. Native category-none delete markers are canonicalized as
main-category S3 rows. Hidden and synthetic index rows, internal namespaces,
and other internal non-main categories are omitted. Unordered listing and
exact-version HEAD fall back at request admission. Cloud-tier-category,
appendable, and restore-bearing list rows, and logical manifest, transformed,
cloud-tier, restore, or replication-bearing HEAD state, carry an explicit
fallback disposition instead of being partially served or silently omitted.

The selected physical projection has three logical row families:

- one exact listing row or fallback disposition per admitted version
- one current listing row or fallback disposition per object name
- one inline current-HEAD record, delete-marker selection, or fallback
  disposition per object name

Exact and current listing rows are derived from authoritative index entries. A
delete marker represents a non-existing logical version of kind
`delete_marker`; a removed version has no exact listing row. Normal listing
rows retain the identity, ordering, visibility, and response fields needed by
the selected S3 listing operations. Delete markers retain only their
applicable identity, ordering, modification-time, and ownership fields.

Bucket metadata revisions and object-catalog source revisions are distinct.
Metadata-only setters keep the declared source epoch, with no lifecycle I/O.
Native conditional writes provide their existing concurrency guard; completion
trusts the written bucket snapshot rather than validating the native write again.
Source layout and resolved pool membership changes still require lifecycle and
shard source transitions, as described in
[the source frontier](METADATA_SOURCE_FRONTIER.md).

Authoritative LIST and HEAD trust published metadata under this writer contract.
Reads retain decoding/schema checks, exact capture/state/proof binding, readable
phase and capability checks, and transaction-local authority/receipt agreement.
LIST retains representation, visibility, and query checks; HEAD retains its object
identity and authorized data-pool binding. Native data access still asserts the
exact storage pool/version. Reads do not repeat producer canonicalization,
migration-progress or topology audits, or physical-key/value consistency audits.
Those full validators remain at publication and maintenance boundaries; full
stored-state reporting/repair tooling remains future work.

Acknowledged attribute snapshots preserve the PG-version xattr actually stored
by the head operation. When native CLS generates that attribute, its opt-in
strict reply returns the same encoded eight bytes in the existing write RPC.
The final head acknowledgement epoch is distinct and remains the physical
version guard; it must not be substituted for the PG xattr or derived from it.
Caller-supplied PG values remain authoritative. An unusable required-reply
profile fails before head commit; missing output after an acknowledged commit
retains pending publication rather than cancelling the write.

Foreground completion submits an available published event directly to the FDB
apply transaction. That transaction checks active-generation authority before
accepting either a new mutation or its existing receipt. Committed-generation
receipt replay remains available independently for reconciliation after fencing.
No-event and gap recovery retain explicit progress observation. If collection
overtakes a source read, recovery retries only after observing strictly advanced
durable catalog progress; unchanged progress preserves the source error.

Native storage commit and confirmed catalog publication are distinct outcomes.
PUT, delete, and OLH completion retain `publication_pending` after native ACK
until the FDB apply confirms success. Publication failure returns a mutation
failure with an indeterminate catalog outcome; it cannot become HTTP success
through an optional post-commit error. Native commit remains known for cleanup,
quota accounting, and recovery, so cancellation and overwrite retries do not
repeat the committed native mutation. Source retention and collection follow
confirmed publication. A running RGW-owned recovery worker owns retention and
bounded event collection outside foreground acknowledgement. The FDB applied
position is the durable maintenance handoff; no request-local queue is needed.
Without a running worker, foreground completion retains one collection page.
Cleanup failures remain deferred; background and migration callers can retry
that cleanup independently. Collection honors every active consumer's retention
bound and reports whether another eligible page remains. Its time and page
budgets do not change the publication-before-success rule.

Ordinary enrolled FDB maintenance uses the catalog receipt's materialization;
it does not create a parallel independent projection. Preexisting independent
generations are retired through the same restartable release protocol, which
retires the FDB generation before releasing native capture pins. Retirement is
conditional on the observed native lifecycle phase and operation revision.
Explicit snapshots, migrations, and other capture consumers keep their own
retention bounds. Catalog transitions still require the quiesced compatible fleet.

Only a selected normal current version is joined to its matching object head.
That current-HEAD row combines the index entry with the exact asserted
object-head pool/version, storage fields, and projected attributes. Schema 5
does not pay the baseline reads or FDB storage needed for noncurrent HEAD
records; exact-version HEAD already uses authoritative fallback. The current
experimental exact-row/current-pointer implementation is therefore not the
selected production representation.

The projected attributes are arbitrary `user.rgw.x-amz-meta-*` user metadata
plus the enumerated authorization and simple-HEAD response attributes in the
map, including the durable checksum attribute. Internal attributes and
physical-layout manifests are canonicalized away. Schema 5 stores only the
derived multipart part count needed by metadata responses; user and SLO
manifests still reject the HEAD record. ObjectParts and ordinary current-object
GETs obtain their physical view from RADOS under the exact pool/version witness
selected by the metadata authority. One asserted operation obtains the layout,
mutation tags and optional complete head bytes. A witness mismatch fails
closed; RADOS is not consulted for metadata authority. Conditional GET and a
nonempty `rgw_extended_http_attrs` setting remain outside the schema-5 serve
domain because they change observable response semantics.

Baseline, mutation, verification, and serving must apply the same schema
version and canonicalizer. Test-owned comparison adapters are not themselves
the authoritative schema.

Listing and current-HEAD are independent materialized views. A transformed or
logical-manifest object can remain a valid ordinary listing row even though
its HEAD view requires fallback. Each view must distinguish a projected row,
an explicit fallback disposition, and true absence. A listing scan which
reaches a fallback row abandons its partial result and uses ordinary RGW; a
HEAD fallback is likewise not an object-not-found result.

For each admitted `object_name`, including its bucket instance, there is at
most one current selection. It is absent only when authoritative RGW state has
no current version. Otherwise the current listing and current-HEAD families
name the same version, including a delete marker, or carry the applicable
fallback disposition. They change with exact-listing visibility in one FDB
transaction. No second pointer lookup or independently readable current and
exact HEAD pair exists.

The source epoch must declare the complete topology and domain to which these
claims apply. Silence about a bucket, shard, namespace, or data pool is not
evidence that it contains no projected records. The selected per-bucket epoch,
journal-first cut, and asserted-join protocol are specified in
[`METADATA_SOURCE_FRONTIER.md`](METADATA_SOURCE_FRONTIER.md).

## Observable Guarantee

At a declared source frontier `F`, a serve-eligible generation is equivalent
to:

```text
one complete authoritative baseline for its declared domain
+ every in-domain mutation after each baseline cut through F
```

The baseline and mutation history may overlap. The implementation does not
promise physical exactly-once capture. It promises that stable identities and
ordering make every reread and replay harmless, while no committed effect in
the declared interval is omitted.

This guarantee has three local consistency scopes:

1. Each listing row describes one authoritative versioned index entry; a
   normal current-HEAD row joins that selected entry to exactly its asserted
   storage version and attributes.
2. Exact-listing visibility, current listing, and current HEAD change
   atomically for one object name.
3. A reshard or other topology transition preserves complete ownership of
   every affected object name; it cannot omit an old shard or expose a partial
   replacement set.

The current object-metadata operation does not require unrelated object names,
buckets, or pools to represent one wall-clock instant. A protocol may provide
that stronger property, but it must not force a global snapshot or global
write bottleneck unless another externally visible operation requires one.
Multiple records returned by a future operation may introduce a wider scope;
that operation must state it separately.

The per-record join can cross an index pool and an object data pool. Different
physical cut times are acceptable only when native versions or fences prove
that the joined fields belong to the same logical version and that ordered
replay covers the interval between the cuts.

## Frontier, Verification, And Activation

A source frontier is durable evidence that every in-domain mutation ordered at
or before it is either present in the source stream or represented by a
baseline whose cut includes it. It also identifies the source epoch and domain
to which that evidence applies. The frontier may be a vector of partition
positions; a scalar is sufficient only when a complete merge protocol has
already ordered every partition represented by it.

A journal high-water mark is only the greatest event already appended to that
journal. It is not a source frontier while a bucket-shard outbox can contain an
undrained event, an index completion can still be pending, or a repair path can
change authoritative state without publishing an event.

Generation state has four distinct meanings:

- **Materialized:** baseline pages and a contiguous mutation suffix have been
  applied transactionally.
- **Verified:** the generation byte-for-byte matched an isolated expected
  projection of the same named, immutable authoritative capture. The capture
  already proves its baseline and contiguous suffix through the frontier, so
  verification does not take a second live source snapshot.
- **Structurally active:** FDB names the generation and its state is internally
  usable. This is what the current active-generation pointer establishes.
- **Serve-eligible:** the generation is structurally active, covers a valid
  source frontier for the same epoch and domain, and satisfies the selected
  request read-admission policy.

Activation must atomically bind the selected generation to the frontier,
source epoch, and domain evidence used to authorize it. A reader must obtain a
consistent view of that activation witness and the generation state. Storing
only a generation name is insufficient for authoritative serving.

The verification pass rematerializes the sealed capture into a separate FDB
keyspace, then compares the three ordered row families as raw key/value bytes.
This detects missing, unexpected, corrupt, partial, and replay-damaged target
state without assuming a transaction across RADOS and FDB. It is independent
storage verification, not diverse-implementation verification: the projection
schema and its focused tests remain responsible for detecting a semantic bug
shared by both materialization passes.

Known reconciliation, incomplete topology, an active source fence, a missing
partition, a broken mutation sequence, or an invalid cross-pool join makes a
new frontier unavailable. It must therefore prevent new activation and
serve-eligibility. A mismatch quarantines the generation and removes its active
selection atomically. Recovery builds and verifies a new source epoch; merely
clearing the fault would permit replay across a known gap.

Re-verification may deliberately make an active generation temporarily
unavailable. That is a fail-closed availability choice, not a correctness
requirement; a later implementation may verify an isolated successor instead.

## Safety And Read Admission

Internal consistency and read eligibility are separate claims. A generation
can be a perfect projection through `F` and still lag mutations committed
after `F`.
Each use must select one of these roles explicitly:

- **Shadow:** compare and report only. Staleness cannot affect the response.
- **Advisory:** use FDB to find work, but validate any result that can authorize
  data or a negative response against authoritative state.
- **Authoritative:** serve only when one FDB snapshot covers an authoritative
  native barrier sampled after the request begins. If any required partition
  is open, invalidated, or ahead of FDB, use authoritative native fallback.
  A periodically refreshed frontier or wall-clock age alone does not prove
  that no newer write exists.

Negative results require the same or stronger admission proof as positive
results: an old `current_missing` must not hide a newly committed object.
Likewise, object bytes must be validated against the projected storage version
before metadata can authorize their use.

Test-owned shadow comparisons need only structural activation because they
never change a response. The authoritative current-HEAD adapter consumes the
full activation witness and uses the implemented native-barrier admission in
[`METADATA_READ_AND_RUNTIME_PLACEMENT.md`](METADATA_READ_AND_RUNTIME_PLACEMENT.md).
Source epochs, lifecycle-ledger roots, and FDB keys now include the Ceph
cluster FSID and RGW zone ID, so replicated bucket identities cannot share a
local frontier accidentally.

## Native Mutation Evidence

The closed audit is
[`METADATA_MUTATION_TOPOLOGY_MAP.md`](METADATA_MUTATION_TOPOLOGY_MAP.md).
Ordinary and versioned CLS paths provide useful local atomic events, but the
object head and bucket index remain separate RADOS transaction domains.
Pending completion, request-driven repair, admitted `remove_objs`, direct BI
administration, and topology changes can still escape the current event
stream. Each such path is assigned one required closure: a canonical atomic
event, durable frontier-blocking repair, source-epoch invalidation, or explicit
projection exclusion.

## Required Failure Behavior

- An acknowledged object head followed by unconfirmed index completion retains
  its pending index work and returns an indeterminate failure. It must not
  cancel captured work as a no-op, accept an index conflict as a superseded head
  write, or retry the head mutation. Open source work blocks the frontier until
  resolved or invalidated; retaining it does not establish automatic republication.
- Ordinary FDB source-work preparation requires the completion-capable CLS
  profile in the existing native prepare transaction. Unsupported profiles fail
  before the head/attribute operation is submitted, rather than first failing
  at completion after head commit. A reply budget below the 16-byte fixed
  response also fails prepare. This adds no capability RPC and does not
  precede every temporary upload-tail write. OLH head preparation and a
  module replacement between prepare and complete still require qualification.
- Foreground FDB ADD/DEL publication consumes the canonical native completion
  reply, rather than reconstructing the event from the submitted request or
  rereading the work receipt. A replay or insufficient full-event reply budget
  carries only the stored event position; catch-up reads the canonical event
  and publication must still confirm that frontier. The default OSD write-reply
  budget is 64 bytes, so event-read elimination is conditional. Foreground
  position-only replies fetch their one target event first; its application
  checks active authority and the contiguous frontier in the same transaction.
  Gaps retain range catch-up, and unavailable targets retain authoritative
  observation and recovery. Background catch-up retains observation first.
  Reply decoding occurs
  after native acknowledgement, so a malformed or missing reply is a publication
  failure with known native commit, never permission to cancel or rewrite the body.
  Versioned link/unlink and recovery retain their source lookup. Optional-history
  support is independent work; FDB still requires the durable journal.
- A lost response may repeat the whole producer, journal, or FDB transaction.
  The same token must mean the same logical effect, and replay must return the
  committed result without duplicating it.
- Captured normal OLH link/unlink work retains its native epoch across replay,
  including after event collection or while awaiting a metadata join. An older
  receipt without the result must not substitute the submitted or current OLH
  epoch. Opt-in canonical OLH replies represent this absence explicitly and
  distinguish it from zero, which suppresses native/FIFO logging. Their epoch
  prefix and canonical frame share one bounded write-reply budget. Epoch-only
  RGW fallback and pre-head capability remain unqualified compatibility work.
  Native prepare profile 17 can assign an identity-only OLH intent and requires
  the 25-byte canonical reply budget without creating a data-instance row.
  Later link/unlink consumes the same work position. Staged or finished work
  returns `-EALREADY` instead of admitting another head change. Matching open
  OLH intent can use native CANCEL only after definite non-submission/noncommit,
  persisting zero to suppress delayed replay. Staged and committed work reject
  cancellation. Wiring this useful intent
  before RGW head modification and qualifying its recovery remain required.
- A process crash after object-head commit but before outbox publication must
  leave durable work that republishes the canonical mutation, or durable
  evidence that prevents a source frontier.
- A live baseline may overlap publication. Capturing an event in both the
  baseline and suffix is harmless; capturing it in neither is forbidden.
- A staged version cannot appear as committed canonical metadata before its
  authoritative link operation completes.
- A source cut with partial topology, retention, baseline, work closure, or
  suffix capture is not readable. Creation, reopening, and release are
  restartable and idempotent.
- Out-of-band FDB writes invalidate verification. No writer other than the
  convergence protocol may mutate a generation or its verification keyspace.

## Examples

If overwrite `B` follows version `A` for one object name, a current lookup may
return the inline HEAD for `A`, or the inline HEAD for `B`. It may not combine
`B`'s index fields with `A`'s attributes or storage version. The current and
exact-listing changes commit with that inline row in one FDB transaction.

If bucket `x` is complete through one valid partition cut and unrelated bucket
`y` through a later cut, each may activate independently. This is correct when
each bucket's suffix is complete and no operation claims a cross-bucket
snapshot. A global physical snapshot would be an accidental stronger
guarantee.

If a bucket-shard outbox contains a committed event while the journal reports
sequence 500, catching FDB up to 500 does not make it current. Sequence 500 is
a journal frontier, not a source frontier.

If an outbox append or FDB commit succeeds and its reply is lost, retrying with
the same immutable token must recognize the committed effect. This is replay,
not evidence that the first commit failed.

## Implementation Gate

Authoritative serving requires the mutation and topology map to prove all of
the following:

1. Every row admitted by the projection-domain predicate has a baseline reader
   and every mutation has an atomic event, durable recovery, or fail-closed
   reconciliation signal.
2. Object-head/index joins are validated by native versions across every data
   and index pool used by the source epoch.
3. Bucket creation, deletion, placement change, reshard, repair, and direct
   administration cannot escape the declared topology and frontier.
4. The source can produce a true frontier, distinct from its journal
   high-water mark.
5. Activation persists that frontier and its epoch/domain evidence, and the
   serving path enforces the selected read-admission policy.
6. Failure injection and model tests cover every publication, cut, replay,
   topology, quarantine, and release boundary.

The current-HEAD route is limited to the domain for which these conditions are
implemented and tested. Other requests retain native handling until they pass
their own complete gate.
