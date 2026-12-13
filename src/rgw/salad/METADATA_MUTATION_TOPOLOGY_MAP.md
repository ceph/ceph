# SALad Metadata Mutation And Topology Map

This closes the source audit introduced with projection schema 2. Schema 5
retains the same topology and mutation coverage while adding the durable
checksum attribute and derived multipart part count and canonicalizing native
category-none delete markers. It records what the first authoritative
object-metadata slice means, which native RGW operations can change it, and
which conditions must prevent a source frontier. The Step 4 implementation now
supplies the per-shard producer, durable work, bounded repair, and invalidation
mechanisms. Source-cut capture begins in Step 5.

## Projection Schema 5

The executable policy is
[`operation/metadata_projection.h`](include/operation/metadata_projection.h).
One admission rule and one canonicalizer must be used by baseline capture,
mutation publication, comparison, verification, and any future authoritative
read. A value rejected by that policy is served by the ordinary RGW path.

The schema covers:

- ordered S3 ListObjects and ListObjectVersions requests in the empty object
  namespace
- normal main-category rows which exist and are current or noncurrent
- current and noncurrent delete markers, represented as non-existing logical
  versions
- current-object, simple S3 HEAD after its request and record feature gates

It excludes hidden or synthetic rows, internal namespaces, internal non-main
categories, unordered listing, and exact-version HEAD. Common prefixes are
query results derived from admitted rows, not stored source rows. Cloud-tier
category rows remain visible to ordinary RGW listing, so they produce fallback
dispositions instead of being omitted with the internal categories.

Schema 5 has two canonical views:

- A listing row is projected from every admitted index entry. Logical
  manifests and transformed objects remain listable when their index row is
  otherwise admitted. A visible row rejected for an unsupported listing
  feature, such as appendable or restore state, leaves an ordered fallback
  disposition; it is not silently omitted from a scan.
- A current-HEAD record is projected only when its request and joined head
  state pass the stricter metadata rule. An admitted listing row whose current
  head is not supported carries an explicit fallback disposition for HEAD.

An unsupported row or HEAD is not a miss. The FDB representation selected in
a later step must distinguish projected, fallback, and truly absent state for
each view. Otherwise a rejected list row could disappear from a result, or an
excluded transformed object could be returned as 404.

Canonical projected records contain only:

| View | Area | Retained fields | Reason |
| --- | --- | --- | --- |
| Listing and HEAD | Identity | tenant, bucket name and instance, object name and instance | Keys, version IDs, and bucket ownership |
| Listing and HEAD | Version state | current/noncurrent, normal/delete-marker, exists, versioned epoch | ListVersions ordering and current-selection correctness |
| Listing and HEAD | Listing | modification time and owner; logical and accounted size, ETag, and storage class for normal objects | S3 list and HEAD response fields |
| HEAD | Storage witness | object identity plus the object-head pool and RADOS version for normal objects | Canonical index/head join |
| HEAD | Authorization | `user.rgw.acl`, `user.rgw.x-amz-tagging` | Object policy and tag-based conditions |
| HEAD | Response | ETag, checksum, content type/language/disposition/encoding, cache control, Expires, storage class, robots tag, retention, and legal hold | Headers emitted by the admitted simple S3 HEAD path |
| HEAD | Multipart response | Derived completed-part count; physical part pages remain in RADOS | GetObjectAttributes without retaining the manifest blob in FDB |
| HEAD | User metadata | every `user.rgw.x-amz-meta-*` attribute | Open-ended S3 user metadata |

Delete markers retain identity, visibility, epoch, modification time, and
owner. Their normal-object size, ETag, storage class, and storage witness are
canonicalized away.

Internal version tokens, write tags, source-zone and PG fields, storage hints,
listing content type/user data, physical-layout manifests, and unenumerated
internal attributes are not part of schema 5. The multipart part count is
derived before the manifest is discarded. User and SLO manifests, the SLO
indicator, website redirects, compression, encryption, cloud-tier/restore,
replication response state, and appendable objects reject the HEAD view
instead of being partially projected. The independently admitted listing view
remains present.

The dynamic `rgw_extended_http_attrs` setting can expose otherwise internal
attributes as HTTP headers. A deployment with a nonempty value is not eligible
for schema-5 HEAD serving. It must fall back unless a later schema explicitly
binds the configured attribute set into activation.

The semantic schema version is distinct from the binary row encoding version.
Activation eventually must bind both; changing the domain or canonical fields
requires a new semantic version even when the byte encoding remains readable.
Test-owned comparison adapters remain independent of this production policy.

### Domain Transitions

Every ordered source event must describe enough state to make these FDB
changes atomically:

- admitted listing to admitted listing: replace the canonical listing row
- projected listing to fallback listing: replace its row with an ordered
  fallback disposition; a scan that reaches it falls back without returning a
  partial page
- rejected or hidden listing state: remove its projected row or fallback
  disposition only when ordinary S3 listing semantics would also omit it
- projected HEAD to fallback HEAD: remove the old HEAD record and store the
  fallback disposition while retaining the independently admitted listing row
- fallback HEAD to projected HEAD: replace the disposition with the canonical
  HEAD record
- deletion: remove the affected listing and HEAD state and select, clear, or
  mark fallback for the new current version

The native metadata event carries exact listing-row changes, fallback
dispositions, and current-view changes together. In particular, version
removal retains the versioned epoch required to remove its exact listing key,
even when no projected HEAD row exists.

## Canonical Cross-Pool Join

An ordinary bucket-index entry contains `rgw_bucket_entry_ver`, whose `pool`
and `epoch` name the object-head pool and RADOS object version. The canonical
normal row is formed as follows:

1. Read an admitted index version entry and retain its pool/version witness.
2. Read that exact object head from the recorded pool with
   `assert_version(epoch)` and fetch the projected attributes in the same
   RADOS read operation.
3. Canonicalize the joined record through the current projection schema.
4. Accept it only if the object identity and version witness still match.

A missing or reclaimed head, an unknown pool, version zero, or an assertion
mismatch is not permission to combine the index row with newer head state. An
ordered mutation may supersede the baseline row; otherwise the unresolved
join blocks the frontier and causes source-epoch invalidation and
reconstruction. Delete markers are canonical index-only records and do not
require an object head.

Normal completion already follows the important half of this rule in
`RGWRados::Bucket::UpdateIndex::complete()`: after the head operation, it
asserts the returned head epoch, reads its attributes and actual RADOS
version, and gives that rich record to the bucket-shard CLS completion. The
index row and outbox event are then one shard-object transaction. Schema-1
canonicalization belongs at the authoritative journal/convergence boundary;
the current comparison outbox still carries the experimental all-attribute
shape. The head write and shard completion are necessarily two RADOS
transactions, so durable recovery is still required between them.

## Mutation Closure

“Atomic” below means one native RADOS object transaction, not cross-pool
atomicity. The final column describes the closure implemented by the Step 4
native source work.

| Operation | Admitted effect | Authoritative objects | Native boundary and order | Existing outbox/recovery behavior | Failure window | Required closure |
| --- | --- | --- | --- | --- | --- | --- |
| Ordinary PUT or overwrite | Upsert listing and HEAD views and set current selection | Object head, then bucket-index shard | Head `rgw_rados_operate()` precedes `UpdateIndex::complete()`; the completion rereads the asserted head and atomically changes index plus outbox | A rich upsert is in the shard CLS operation; the source reader applies schema-5 shaping | Head may commit while completion is lost, rejected, or fails asynchronously; pending tag remains | Canonicalize the event, then let durable pending-index repair block the frontier until it emits the same completion or invalidates the source epoch |
| Unversioned delete | Remove listing and HEAD views and clear current selection | Object head, then bucket-index shard | Head delete precedes `complete_del()`; index removal plus outbox is one shard CLS operation | Timeout intentionally leaves pending state for later repair | Delete result or completion may be indeterminate; ordinary completion callback drops errors other than reshard-busy | Same durable pending-index closure as PUT; do not infer absence from a missing head alone |
| Versioned normal write | Upsert listing and HEAD versions, then select current version | Object head and bucket-index shard | Completion stages the rich upsert in the shard; link-OLH promotes it and publishes the resolved version epoch/current action in one later shard transaction | Staged event, receipt, and published event are idempotent by operation token | Crash can leave a stage awaiting link; direct repair must not bypass it | Add canonical listing/fallback mutations; pending stage blocks reshard and frontier until recovery completes or invalidates the epoch |
| Delete-marker creation/current link | Upsert delete-marker listing/HEAD state and possibly set current selection | Bucket-index shard | `bucket_index_link_olh()` supplies delete-marker listing data; CLS link and outbox share one operation | Exact epoch and current action are resolved inside CLS | Lost response is replay-safe by token, but an unresolved preceding operation can still remain | Extend the event with the canonical listing mutation; unresolved pending work blocks the frontier |
| Version unlink or removal | Remove listing and HEAD rows and select/clear/fallback the next current version | Bucket-index shard | `bucket_index_unlink_instance()` and its CLS operation compute the successor and outbox together | HEAD removal and current action are one ordered event; listing epoch is not carried explicitly | A fallback-only version may have no HEAD row from which FDB can recover the listing epoch; administrative raw-key removal also bypasses the path | Carry the removed version epoch and successor disposition in the canonical event; raw removal invalidates the source epoch |
| Projected attribute change | Replace the HEAD record or change its projected/fallback disposition | Object head, then bucket-index shard | `RGWRados::set_attrs()` writes xattrs, then calls ordinary index completion, which rereads the whole asserted head | Uses the ordinary rich upsert rather than an attribute delta | Process or async-completion failure after the head write leaves pending work; remove/set inputs alone are not a canonical record | Canonicalization must handle both directions across the HEAD boundary; durable repair emits the full outcome or invalidates the epoch |
| Multipart completion | Upsert the completed ordinary object; remove internal multipart rows and sometimes prior admitted rows | Completed head and bucket-index shard | Primary completion and `remove_objs` share a shard CLS operation | Only the primary target currently supplies a SALad event | Internal multipart rows are excluded, but any removed empty-namespace main row would be omitted from the event | Ignore excluded cleanup; if an admitted row is removed, publish its exact removal in the same CLS operation or invalidate the epoch |
| Opportunistic listing repair | Add, replace, or remove an admitted index row | Object head and bucket-index shard | `check_disk_state()` reconstructs pool/version and listing state; `rgw_dir_suggest_changes()` changes the shard | Suggestion completion is submitted asynchronously and deliberately ignored; no SALad event is emitted | Repair can commit without frontier-visible evidence | Replace request-driven best effort with bounded durable repair work; completion emits canonically or invalidates the epoch |
| Direct `bi_put` or bulk BI put | Arbitrary admitted row replacement | Bucket-index shard | Direct `bi_put`, `bi_put_entries`, and reshard copy write index keys | No per-row SALad event | Administrative/import writes can silently alter projection state | Reshard copy is topology-owned and excluded from mutation replay until activation; every other admitted direct write invalidates the source epoch unless made canonical |
| Direct index-key removal or shard purge | Remove admitted rows or an entire partition | Bucket-index shard or shard object | `remove_objs_from_index()`, `bi_remove()`, and admin unlink/purge bypass normal completion | No SALad event | FDB can retain rows indefinitely | Durably invalidate the source epoch before or atomically with the destructive change |
| Cancelled prepared update | No committed logical mutation | Bucket-index shard | CLS cancel resolves the pending tag | No data event is required | A failed or lost cancel leaves unresolved pending state | Pending work still blocks the frontier until repair proves cancellation or committed state |

Copy, multisite data sync, and lifecycle expiration reach the same ordinary
completion or deletion classes above. ACL, tag, retention, legal-hold, and
other projected attribute updates reach `RGWRados::set_attrs()`. They add call
sites, but not different native atomic boundaries or recovery classes.

Outbox acknowledgement removes transport rows only after the ordered event is
durably accepted by the journal. Receipts make request replay idempotent, but a
receipt is not a source-frontier condition: it proves one operation token, not
the absence of pending work elsewhere.

The native OLH link/unlink reply carries an eight-byte epoch. A positive value
identifies the operation to record in the FIFO log; explicit zero means the
native path intentionally omitted its index-log operation. Links skipped by
their modification-time condition and stale delete-marker unlinks return zero.
Captured work retains this result for replay after event collection. An older
receipt without a result remains unknown; an empty reply retains RGW's
compatibility submitted-epoch fallback.

Logging and catalog publication are independent outcomes. A conditional link
that omits logging can still publish staged version metadata. RGW skips only
FIFO staging and flushing on explicit zero, then continues catalog delivery.
Older RGW consumers do not recognize this suppression; mixed-version behavior
requires separate qualification.

The opt-in link-7 and unlink-5 request profiles require their own compatibility
versions, so older modules reject them. They return an optional native epoch
followed by the canonical completion frame: source disposition, event position,
and an event payload only when it fits the total per-operation reply budget.
A known result requires 25 bytes; an older receipt can explicitly omit the
epoch. Replay returns the stored position without rereading the event payload.
The existing request profiles and epoch-only responses remain unchanged.
This protocol is available to native CLS callers; RGW activation still requires
the corresponding pre-head admission and result-consumption integration.

Final OLH catalog acknowledgement resolves staged successor metadata through the
same native index-row and asserted-head join used by source repair. It borrows
the immutable placement cached for the request's admitted catalog generation,
reads the staged work once, and publishes under the existing native assertions.
A concurrent terminal result supplies its own recorded event position; delivery
never substitutes the submitted candidate or an assumed successor record.
Only ordinary version completion that deliberately continues into its OLH link
uses `allow_awaiting_join` to defer this step. An incomplete link, failed join, or
uncertain publication retains pending work and returns an error. Cancellation
and deadlines are checked between join operations, and native index/head join reads
use the request's yield context. Unknown physical-head recovery remains unfinished.

Opt-in source-resolution profile 2 returns the publication's authoritative work
position, event position, attempts, partition counters, and replay bit within
51 bytes. This removes the legacy helper's before/after network reads. Fresh and
replayed results come from the same native transaction; the submitted work's
position is not assumed to remain current. Native event/index assertions stay in
place. A known rejection can fall back to profile 1; an unknown RPC outcome retains
pending state without that retry. Invalidated source partitions reject the compact
healthy result before publication.

## Topology Closure

Bucket-instance metadata in the domain-root pool is the existing durable
record of `layout.current_index`, `target_index`, reshard state, and log
generations. Its object-version update is authoritative for that one bucket
instance. Metadata-log and sync-hint completion occur afterward and cannot be
treated as the same atomic topology event.

| Transition | Native evidence | Failure window | Step-3 obligation |
| --- | --- | --- | --- |
| Bucket-instance creation | Versioned domain-root system object, followed by metadata-log/sync completion | A live domain-root listing has no stable creation cut; the object write can succeed before the later completions | Bind creation to one source epoch and inventory ledger without requiring SAL traversal |
| Bucket-instance removal | Domain-root object deletion, followed by best-effort sync-hint cleanup | A concurrent live listing can miss the removed instance or retain it without ordered retirement evidence | Record retirement/invalidation durably before the instance disappears from the epoch |
| Placement or index-layout change | Versioned bucket-instance record | Data/index pool membership changes outside shard journals | Advance or invalidate the source epoch and retain enough old binding to finish or discard prior work |
| Reshard target creation | `init_target_layout()` creates target shards, then records target generation and `InLogrecord`/`InProgress` in bucket-instance metadata | Target shards may exist before metadata records them; cleanup errors are ignored | Treat an incomplete target as non-readable topology and make reopen/cleanup idempotent |
| Reshard copy and catch-up | Batched raw BI writes populate target; log-record mode catches concurrent changes; writes are later blocked | Bulk copy has no per-row SALad event and partial batches are visible on target | Keep target outside the active source domain until complete; prove catch-up and capture its final boundary |
| Reshard activation | `commit_target_layout()` atomically makes target current in the versioned bucket-instance object | Old/current shard journals and metadata activation are separate objects | Order one topology epoch transition after old drain and target completeness; never infer ownership from polling alone |
| Old-index retirement | Old shard objects are retained for logs or deleted after activation | Datalog notification and cleanup errors are nonfatal | Durable retirement evidence must outlive old shards and block collection until source consumers pass it |

`rgw_set_bucket_resharding()` rejects a shard with pending SALad events,
staged rows, or open source work. That is a useful local drain guard, not a
topology epoch: it does not cover bucket-instance creation/removal or all
shards as one durable transition.

## Durable Work Contract

Before its first authoritative effect, every participating shard operation
receives a monotonically ordered work record. Its token is a durable
idempotency key: replay may reuse it only for the identical logical operation,
and another operation must use another token. Terminal work records are kept
as replay receipts. Their collection and retention policy is deliberately
deferred until the source-cut lifetime is implemented.

A work item's attempt count records retry deferrals already persisted. The
attempt which reaches a terminal result is not another deferral and therefore
does not increment it. Missing or corrupt internal stage/work pairs fail
closed as a source health error; they are never interpreted as a no-op.

The existing bucket-instance lister is a live object listing over the
domain-root pool. It is suitable for reconciliation, but it cannot by itself
prove a complete source epoch under concurrent creation and deletion.

## Frontier-Blocking Conditions

A source frontier cannot be published while any member of its domain has:

- an unresolved prepared index update or indeterminate head/index completion
- an undrained SALad outbox event or versioned staged event
- durable repair work not yet completed, including a failed canonical join
- a direct administrative or repair invalidation at or after the source epoch
- an unrecorded or incomplete bucket-instance create, remove, placement, or
  layout transition
- a reshard target being created, copied, caught up, activated, or retired
  without topology-epoch evidence
- an index row whose recorded head pool/version cannot be read and matched
- a request/record configuration outside the supported projection schema,
  including a nonempty `rgw_extended_http_attrs` set for HEAD eligibility

Checking only outbox high-water marks is insufficient. The frontier is the
conjunction of ordered journal progress, repair closure, canonical-join
closure, and topology-epoch closure.

## SAL-Independent Native Shape

The resulting plumbing needs cohesive compile-time capabilities, not a new
driver hierarchy:

```text
stable S3 list or current-HEAD request
  -> projection-schema admission
  -> operation-specific listing/metadata capability
  -> native source epoch and topology capability
  -> native index-page, exact-head-witness, repair, and outbox capabilities
  -> isolated FDB convergence and verified activation
```

The native edge can be expressed by concrete services with operations such as
opening a named source epoch, enumerating its immutable partition membership,
reading an index page, reading an asserted head witness, consuming ordered
outbox pages, and recording repair or epoch invalidation. These operations use
SALad values and native RADOS identities; they neither accept SAL entity types
nor call back through SAL. Concepts should constrain the service algorithms at
their use sites, while outer process assembly selects concrete compositions.

Step 3 selects one bucket instance as the activation unit and native
bucket-instance metadata as topology authority. Its journal-first vector cut,
asserted cross-pool join, and durable representation are specified in
[`METADATA_SOURCE_FRONTIER.md`](METADATA_SOURCE_FRONTIER.md). The selected FDB
layout retains exact and current listing rows plus one inline current-HEAD row;
it does not join or retain noncurrent object heads for a request schema that
cannot read them.

## Source Anchors

The audit was closed against these native paths:

- ordinary completion and delete:
  `rgw_rados.cc::RGWRados::Bucket::UpdateIndex::{complete,complete_del}` and
  `RGWRados::cls_obj_complete_op`
- async failure and pending repair: `RGWIndexCompletionManager`,
  `RGWRados::check_disk_state`, and `cls_rgw.cc::rgw_dir_suggest_changes`
- attributes: `rgw_rados.cc::RGWRados::set_attrs`
- version transitions:
  `RGWRados::{bucket_index_link_olh,bucket_index_unlink_instance}` and their
  CLS link/unlink implementations
- direct administration:
  `RGWRados::{bi_put,bi_remove,remove_objs_from_index}`
- topology: `rgw_reshard.cc::{init_target_layout,commit_target_layout,
  commit_reshard}` and `svc_bucket_sobj.cc::{store,remove}_bucket_instance_info`
- drain guard: `cls_rgw.cc::salad_metadata_pending` and
  `rgw_set_bucket_resharding`
