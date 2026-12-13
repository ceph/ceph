# SALad Routing Architecture

This document records the incremental routing and migration phase. It does not
define the destination architecture. SALad ultimately replaces SAL's broad
architecture as well as its implementation; see
[`TARGET_ARCHITECTURE.md`](TARGET_ARCHITECTURE.md).

The first complete replacement checkpoint is the S3 account-root
`ListBuckets` route over authoritative RADOS metadata. Once that route is
admitted, it must not construct or invoke SAL Driver/User/backend objects or
return to SAL request serving. Shared RGW value and protocol algorithms may be
reused. SAL remains in unrelated request paths while SALad proves
one narrow end-to-end replacement at a time.

The route must be compatibility-capable, not compatibility-shaped. It must
preserve RGW/S3/Swift semantics where they matter, but it must not recreate the
current SAL pattern of one broad driver object that owns backend assembly,
object IO, bucket namespace, identity, lifecycle, sync, logging, notifications,
admin escape hatches, and filter forwarding.

## Feature Goals

The first feature goals are read-oriented because they exercise important RGW
semantics without requiring write execution, crash recovery, or background
service ownership on day one.

1. S3 account-root `ListBuckets` through a SAL-free RADOS path.
2. `ListObjects`, `ListObjectsV2`, and `ListVersions` through SALad.
3. Object metadata reads suitable for `HEAD`/stat-style paths.

`ListBuckets` is the first vertical-slice proof. It is deliberately small
enough to replace completely while still exercising authoritative backend
selection, bounded pagination, continuation, error propagation, RGW response
streaming, and process/reload lifetime.

`ListObjects` is the broader listing proof. It exercises ordered scans,
prefixes, markers, continuation, delimiter/common-prefix grouping, versions,
delete markers, null versions, namespace filtering, limits, truncation, and
protocol response mapping.

Object metadata reads are the next closest capability after listing. SALad
already has object identity, metadata records, attrs, conditions, and render
boundaries. A metadata read route can expand the new path without pulling in
byte streaming or write publishing yet.

Clean current-version `HEAD` requests can now route through SALad at RGW's
object-permission boundary. The RADOS integration reads object state directly,
shapes it through `attachment/rados/rgw_object_metadata.h`, and lets RGW
consume the same snapshot for ACL/tag policy and response fields without
constructing a SAL `ReadOp`. The native route receives the process-owned
`RGWRados` backend directly; the sole backend downcast is confined to the
disposable lifecycle attachment. Request shapes or metadata features that
still need ordinary SAL preparation fall back before serving. Both current
HEAD routes are chosen at this permission boundary: native RADOS may serve under
`rgw_salad_route_object_metadata`, while authoritative FDB has its own gates.
Comparison machinery remains test-owned.

## Non-Goals For The First Route

- Do not remove SAL from unrelated routes; a selected replacement route must
  nevertheless remain SAL-free after admission.
- Do not add another overly broad `Driver`.
- Do not route GET/PUT byte streaming yet.
- Do not route object writes/deletes from SALad until side effects, recovery,
  notification, sync/logging, bucket logging, and cleanup are explicit enough.
- Do not migrate entire identity, IAM, lifecycle, restore, sync, topic/pubsub,
  Lua, admin repair, or deep RADOS subsystems for the first route. Supply the
  narrow native identity/policy/rate capabilities required by its admitted
  serving contract. Lua script storage, update watches, and request hooks now
  compose with native serving; the existing VM and bytecode cache are shared.
  The background compiler also reads the native source directly. Its minimal
  source contract is raw script access and scoped VM path configuration.
  Other unsupported configured effects select SAL before admission.
- Do not make current bucket-index storage shape the destination architecture.

## Core Principle

SALad should beat SAL by reducing the amount of machinery required to answer a
specific request.

The established SAL path has accumulated a very broad responsibility surface.
A cache filter that only changes object reads still participates in forwarding
bucket logging, notification, lifecycle, Lua, multipart, quota, admin, sync,
and config behavior. SALad should avoid repeating that coupling by composing
only the capabilities needed for a request.

The new path should assemble only the capabilities needed by the route:

```text
RGW protocol request
  -> protocol adapter
  -> SALad operation request
  -> planner
  -> narrow execution capability
  -> SALad result page/record
  -> protocol response adapter
```

Each step has one job. Protocol code owns S3/Swift naming and response shape.
The operation core owns pure planning and page construction. Execution
capabilities own backend access. Background services stay outside unless the
route actually needs them.

### Backend Extension Seam

Backend variability is expressed per capability, not through a universal
driver. For `ListBuckets`, a statically constrained page source implements:

```cpp
std::expected<operation::bucket_listing_page, error_type>
read_page(const data::bucket_list_request& request);
```

RADOS is the first source. It borrows only the native RADOS handle, owner
object, tenant, and request yield needed for one page. The constrained
`read_bucket_listing_page()` call is compile-time dispatch and emits no generic
wrapper call. Runtime configuration remains at the outer RGW attachment, where
one concrete source is selected before the route is served.

Another authoritative store can supply the same cohesive capability while
retaining its native transaction, replay, snapshot, and error handling inside
its adapter. It need not join a central enum or inherit a virtual base. In
particular, any future FoundationDB source must use libfdb and preserve Ceph's
strong-consistency admission rules before returning a canonical page.

Where Ceph already has a useful internal helper, SALad should consume it
through a SALad wrapper. That keeps the code aligned with Ceph's internal
surface without making the operation core depend directly on every Ceph utility
header that happens to be convenient today.

## Capability Boundaries

The first routing path should use a small capability bundle, not a SAL driver:

```text
salad_routing_services
  bucket_namespace
  object_namespace
  object_metadata
  divergence_reporter
  route_metrics
```

The names above are architectural roles, not final C++ type names.

### Bucket Namespace

Responsible for account/bucket listing inputs:

- scan owner bucket records
- page buckets
- expose marker/limit behavior
- report scanned/emitted counts

Not responsible for:

- bucket create/remove/purge
- bucket stats repair
- quota refresh
- lifecycle or logging ownership

### Object Namespace

Responsible for object listing inputs:

- lower a SALad object-listing plan into an ordered scan
- feed `object_listing_scan_entry` or equivalent accessor/range records
- preserve scan order
- expose scanned/emitted counts and pushdown details

Not responsible for:

- object byte reads
- object writes/deletes
- multipart completion
- notification commit
- backend repair policy

### Object Metadata

Responsible for read-only metadata lookup:

- load object metadata/attrs by identity
- expose version/current state needed for `HEAD`/stat-like routes
- feed condition evaluation

Not responsible for:

- streaming object bytes
- mutating attrs
- publishing visibility
- cleanup or recovery execution

### Comparison Reporter

Responsible for migration and test comparison:

- record request shape
- compare RGW/SAL result fields with SALad result fields
- report object names, prefixes, versions, markers, truncation, and metadata
  differences
- rate-limit or sample logs so a comparison run cannot flood logs

### Route Metrics

Responsible for measuring scale behavior:

- route mode
- planning time
- scan time
- page construction time
- scanned rows
- emitted rows
- residual-filtered rows
- pushed bounds
- backend round trips
- allocation-sensitive counters where practical

Comparison runs must measure as well as compare. Performance claims are not
useful unless the route records enough data to distinguish SALad cost from RGW
startup, HTTP/XML overhead, backend latency, and fixture upload cost.

## Routing Modes

SALAD is built unconditionally in this branch. Remaining experimental request
routes are selected as one coherent profile:

```text
rgw_salad_profile = none
rgw_salad_fdb_cluster_file =
```

Set `rgw_salad_profile = ordinary-s3` to select every
supported ordinary S3 route as one unit. Each request still has a narrow
admission check and fails closed before mutation when its shape is unsupported.
The individual `rgw_salad_route_*` switches are development-only differential
controls. They are consulted only while the profile is `none` and cannot
subtract routes from `ordinary-s3`. Completed owner enumeration is independent
of these controls.

`direct-s3` selects the same supported route set and enrolls fresh S3 buckets in
the selected native catalog. Existing ordinary buckets retain their format. Native
DeleteBucket retires an empty catalog before withdrawing its entrypoint. This
profile still rejects operations outside its bounded unversioned contract.
Bucket-configuration reads reuse existing native IAM/ACL and response classes and do not
require the selected object catalog to be available. Bucket ACL, policy, tagging, and
public-access writes share the native attribute owner and preserve the SBv1 envelope.
These use native bucket control even when the object catalog is unavailable. A fresh
entrypoint check fences the retained identity; native CAS conflicts refresh that same
instance and its public-access restrictions. Other bound configuration writes
remain closed until their data-plane effects are implemented.
Bound CopyObject requests retain independent source and destination bindings. Source
ACL/policy/public-access and object tag facts are evaluated in a separate native permission
context, then the retained body enters the shared destination publication owner. The
native context owns only the required owner/scalar facts and borrows environment/identity;
request and replication adapters retain their own resource identity and lifetime duties. Source
and destination may use different catalog backends. Metadata/tag directives and source
conditions reuse canonical S3 parsing; destination conditions fence the authorized catalog
revision. Mixed ordinary/bound copies use the same permission and metadata decisions,
retaining the actual ordinary native reader or byte writer only on that side. Ordinary
conditional destinations retain their actual head epoch or an absence fence. Physical
source layout and generation attributes never become destination metadata. Unsupported
enclosing effects close before mutation; both-ordinary copies retain their existing
native/compatibility selection.
The observed destination format is retained; a missing selected binding is an error.
S3 PUT/COPY metadata projection is shared with the ordinary path. Known historical
request-control attributes are discarded, and unsupported representation checks follow
source authorization.
Object ACL/tagging reads and writes use the selected catalog snapshot and metadata CAS,
with shared native permission/parsing/response code and no physical attribute writer.

Durable catalog enrollment is independent of request-route selection. Enrolled
buckets consult their authority record and fail closed; un-enrolled buckets
retain the initial RADOS path without an authority-record read.

### Historical Shadow Mode

The initial production hooks ran SALad beside an authoritative SAL result.
They established safe call points, but duplicated backend work and obscured
the real serving boundary, so all production shadow hooks have been retired.
Comparison machinery remains test-owned.

### Serve

SALad exposes pure serving paths for admitted request families. When a feature
replacement is complete, its full SAL implementation is removed; conditional
SAL handling remains for other features and unported backplanes.

S3 account-root `ListBuckets` has a native owner-enumeration and response path.
RGW captures the native owner reader at storage lifecycle boundaries and selects
it once before listing preparation. The bound native capability is authoritative;
remaining-feature enable/profile/route controls cannot restore SAL enumeration.
The old owner-route option is a compatibility setting with no effect. Native pages use full
directory rows and owning continuations, avoiding SAL result wrappers and
bucket preparation. Backend errors remain final; pages and responses retain
their selected path across runtime configuration changes.

Swift account listing additionally requires native user metadata and site policy
names before it admits the native operation. Admission also checks ordinary RGW
identity and agreement between the metadata target and directory owner; other
forms retain their existing account preparation without switching the directory
back to SAL. Administrative and embedded consumers use the same native
enumeration capability while retaining unrelated operations. The RADOS SAL
compatibility entry delegates to this native engine; it has no second enumeration
implementation. Other providers remain outside this RADOS replacement.
These inner operation boundaries do not establish an entirely SAL-free incoming
HTTP request. The independent `attachment/request.h` entry selects before the
first per-request SAL call. Its first admitted feature is bodyless, signed S3
service-root GET listing with native persisted-local credentials/account/group
policies, identifiers, rate limits, counters, owner enumeration, response, and
completion. No SAL User is constructed or Driver called on that path. Existing
protocol classification, signature verification and policy algorithms are shared.
Runtime changes cannot replace its selected backend after admission.

The owner feature is implemented in `attachment/owner_listing.cc`; its operation
entry functions stay small. Fresh completion review must inspect the real hook
sites and final whole feature, not just the last diff. Compare a separately
selected pre-removal SAL artifact rather than retaining a complete SAL feature
path in the completed target.

The configured authentication order must include local authentication. Session tokens, system query
parameters, CORS Origin, transfer encoding, copy-source headers, external authentication, other entry
forms, and configured OPA/operation/usage logging remain on SAL serving
until their native counterparts exist. They are not skipped to manufacture a
native result. `serving route=native feature=list_buckets` identifies this full
entry; `owner-buckets route=native` alone still identifies only enumeration.
Pure comparison requires predeclared equivalent settings, every outcome, and
verification that no expected native request or required deferred effect enters
SAL. A mixed or fallback run must not be relabeled pure.

Beast obtains its connection context from the existing frontend owner and uses
the same native request-ID primitive as RADOS rather than calling SAL before
dispatch. Other providers retain their own ID behavior. The inactive route
returns before native request-state construction, preserving SAL bootstrap.

Supported ordered S3 XML `ListObjects`,
`ListObjectsV2`, and `ListVersions` requests enter through the native RADOS
attachment and use no SAL listing call after admission. Unsupported shapes
remain on the existing path before admission.

Serving should start only after independent comparison is clean for the chosen
request shape and the route has baseline metrics.

## Ordered KV Scan Contract

The object namespace path should be expressed in ordered KV terms:

```text
plan_object_listing(query)
  -> key interval query plus residual policy
  -> ordered scan source
  -> one object_listing_consumer across source windows
  -> owning response page
```

The synchronous `list_objects_into` and `list_objects_from_scan` entry points use
the same page consumer. FDB keeps each owning window alive while that consumer
observes and transfers its rows; it does not stage another canonical page first.
Projected rows decode directly into an owning listing observation, skipping unused
string payloads in the existing wire representation. Decode failures stop the local
attempt before its page is returned; they do not select another catalog authority.
The scan source must preserve ordering and must report what it could push down.
If a backend cannot push a bound or namespace predicate, the SALad residual
policy must still produce correct results.

The contract should stay backend-neutral. It should be implementable over:

- captured fixtures
- current bucket-index-shaped records
- canonical SALad KV metadata records
- FDB range scans
- RADOS/POSIX integration sources

## Destination KV Shape

The destination shape is canonical object metadata KV, not current bucket-index
dual updates. The ideal object metadata record should directly support common
listing scans:

- by bucket
- by namespace
- by object name
- by version/current visibility
- by marker and end marker
- by bounded object-name windows

Current bucket-index-shaped data may be bridged into this shape for comparison
and migration, but it should not define the new model.

## Reliability Requirements

SALad should make failure behavior easier to reason about than SAL.

For read-only routing:

- comparison must never change the served response
- SALad failures in comparison-only work must degrade to logging/metrics, not request
  failure
- reporting failures must also stay off the served response path
- serve mode must have a clear fallback policy for unsupported request shapes
- scan boundaries and continuation markers must be deterministic and testable

For future write routing:

- writes and deletes must produce explicit plans and effect families
- recovery behavior must distinguish committed, definitely-not-committed, and
  indeterminate outcomes
- cleanup, quota, expiry, metadata events, notifications, sync/logging, and
  bucket logging must be independently routable
- backend transaction boundaries must be visible in the adapter contract

Hidden side effects are not acceptable as the normal SALad design style.

The active FDB projection pipeline consumes sealed journal-first source cuts.
It materializes generation-isolated HEAD and listing indexes, verifies their
contents and source revision, and activates through explicit authority fences.
Receipts make retries idempotent; uncertain or inconsistent work fails closed
or is quarantined. Repair creates a new generation rather than changing an
image that is serving requests.

The source contract combines a bucket inventory, bounded reads, per-partition
cut positions, producer generations and durable event payloads. It does not
require physical pool snapshots or a scalar global journal. Read observations
are not publication events: an older request can finish after a newer mutation.

RGW's data log is a bucket-shard change notification rather than an object
mutation journal. The bucket bilog carries object operations, but ordering and
markers are local to independently advancing bucket-index shards, and its
payload is not a complete canonical metadata record. The authoritative
bucket-index operation now persists a normalized outbox event while the
mutation state is available. Complete add/delete and OLH link/unlink carry the
event in the same CLS transaction as the bucket-index change. Versioned
completion stages its full canonical record until OLH link chooses the exact
epoch and current transition; the link publishes that event and consumes the
stage atomically. Durable receipts make a replay of either operation return
success without publishing a second event.

The native producer drains claimable partition events into source lifecycle
work. Capture and worker services bound each invocation and retain restart
positions and ownership fences. The RADOS storage attachment supplies guarded
OMAP commits, exact row reads and bounded scans; the projection target owns its
FDB transaction and revision checks. Source retention and release remain
explicit durable operations.

The development gate must remain enabled until its staged and published rows
have drained. Direct bucket-index administration, including unprepared reindex
operations, does not emit outbox events. Its reconciliation policy and receipt
survival across resharding therefore fail closed in the source scheduler.

## Semantic Contract Checkpoints

Current RGW write, delete, list, and multipart paths expose contracts that
SALad must keep explicit before those paths can serve traffic:

- Listing sources own exact cursor resolution. The planner can describe marker,
  continuation, version, namespace, prefix, delimiter, and limit semantics, but
  a source or adapter that reads canonical KV rows must prove that the storage
  key and serialized record agree before it feeds the planner.
- Writes and deletes need visible mutation recovery. RGW-style prepare,
  complete, and cancel behavior maps naturally to SALad recovery intents, but
  adapters must distinguish committed, definitely-not-committed, and
  indeterminate outcomes.
- Delete-marker creation needs adapter-owned instance generation when versioning
  requires a new marker. The operation core can plan the requirement, but the
  execution layer owns the generated identifier and the retry boundary.
- Explicit version removal can require current-pointer repair. The adapter must
  provide enough ordered version candidates for the core to select the next
  visible current version or clear current state deterministically.
- Bucket-index repair is an observation-driven path. SALad should keep repair
  suggestions separate from ordinary listing so read routes do not hide repair
  side effects behind page construction.
- Object data, bucket-index state, bucket logging, change logs, notifications,
  metadata events, expiry, and storage cleanup are separate effect families.
  A future write route must route them independently even when one RGW request
  currently touches several of them.

## Multipart Inventory

Multipart support should be modeled only after these contracts are explicit:

- Initiation creates upload metadata, chooses an upload id, stores ACL, generic
  attrs, encryption state, tracing state, object-lock state, placement, and
  checksum policy, and keeps that metadata outside ordinary object versioning.
- UploadPart is a part write, not a visible object publish. Parts may update
  storage and hidden bucket-index rows, but object-change fanout waits for
  CompleteMultipartUpload.
- ListParts is an ordered upload-state read. It must support part markers,
  truncation, sorted and unsorted backing layouts, checksum metadata, and ACL
  policy decoding without publishing object effects.
- Completion is a locked transition from upload state to a visible object. It
  validates requested part numbers, etags, minimum sizes, checksums, placement,
  compression/encryption state, and conditions before publishing the final
  object and cleanup intent.
- Completion needs idempotence and race handling. If upload metadata is already
  gone, RGW attempts to recognize a previously completed upload; if part uploads
  race with metadata removal, cleanup can retry and remove orphaned parts.
- Abort is a locked cleanup transition. It removes upload metadata and parts,
  reports missing upload state as a protocol error, and should emit cleanup
  intent without object-change fanout.
- ListMultipartUploads is bucket upload-state listing, not object listing. It
  needs its own ordered source contract for upload ids, prefixes, delimiters,
  markers, and owner/protocol projection.

## Performance Requirements

SALad performance goals must be measurable at each checkpoint:

- fewer allocations in hot planning and page-building paths
- fewer backend round trips for common listings and metadata reads
- bounded/pushdown-friendly scans
- direct ordered-key scans instead of unnecessary full scans plus filtering
- no whole-driver filter wrappers for routes that use one capability
- no duplicate metadata/index updates in the destination design
- stable behavior for large buckets, deep prefixes, many common prefixes, and
  version-heavy buckets

## RGW Surface Reassessment

The closest RGW categories for a new SALad route are still read-side routes:

1. Bucket object listing.
   `RGWListBucket::execute()` lowers request parameters into
   `rgw::sal::Bucket::ListParams`, calls `bucket->list()`, then moves
   `ListResults` into the protocol response fields. This remains the best first
   replacement candidate because SALad already models prefixes, delimiters,
   markers, versions, truncation, and canonical ordered scans.
2. Account bucket listing.
   `RGWListBuckets_ObjStore_S3::execute()` admits the native SALAD owner-directory
   source when enabled and bound. An inactive or unavailable native route leaves
   the existing provider operation active. Admitted native backend failures are
   final. The common
   `RGWListBuckets::execute()` still serves existing Swift/library callers through
   SAL, including their statistics and streaming contracts, and serves S3 when
   the native route is inactive. Every existing caller must retain its behavior
   before its SAL08 entrypoint can be removed.
3. Object metadata reads.
   STAT-style GET preparation reaches `Object::ReadOp::prepare()`, then uses the
   prepared object state and cached attrs without streaming object bytes. SALad's
   current metadata source is close to this shape, provided conditions, attrs,
   and error projection stay at the adapter edge.

The broader RGW/SAL surface remains much larger than these routes. `Driver`,
`Bucket`, and `Object` also own or expose identity, object byte IO, writes,
deletes, multipart state, attrs mutation, bucket stats, usage, lifecycle,
restore, notification/topic behavior, metadata admin operations, bucket logging,
repair, placement, zone state, and object layout escape hatches. SALad should
not copy that shape. It should wrap the Ceph helpers it needs and expose only
the route capabilities used by a selected request.

The replacement path should therefore look like a narrow route, not a driver:

```text
RGW op edge
  -> SALad protocol adapter
  -> read-source capability bundle
  -> planner/page builder
  -> protocol response adapter
```

Historical shadow comparison was useful only when the SALad side read from an
independent backend-shaped source. The surviving tests use a test-owned memory
source; replacement confidence comes from the native RADOS routes and their
independently queried integration tests. Once a route serves, current RGW/SAL
remains the fallback for unsupported request shapes and for explicitly
configured failure policy. For S3 ListBuckets, admission selects one implementation
for the entire request. A native backend error never retries through SAL.

## Current Checkpoint And Next Review

Native ordinary S3 slices now include listing, object reads/writes/copy/delete,
multipart operations, tagging, legal hold and retention within their explicit
admission limits. Coverage is per operation family; a route selector does not
establish completeness for every request form. Bucket policy, ACL, encryption,
ownership, website and object-lock configuration writes now have shared native
request owners. Whole-request write/multipart admission, required enclosing
effects, and publication/cleanup race qualification remain separate obligations.

AbortMultipart and CompleteMultipart now enter through native request admission
for bounded S3 `DELETE ?uploadId` and `POST ?uploadId` requests. Async execution,
route selection, and backend capabilities are established before user or bucket
observation. The existing S3 owners authorize and invoke the native completion
or cleanup executor without SAL handles. Required bucket logging retains the
observed bucket and defers before Lua hooks; accepted executor failures are
terminal. Completion retains the existing body limit and payload verification before locking or publication;
the shared body reader now propagates the result of its existing verification call.
Native notification and encryption contexts borrow the authenticated local user
identity; enclosing provider-applied users keep precedence. Bounded object PUT
admission below reuses these contexts; AWS-chunked admission remains separate.

Quota preparation borrows the same applied or native authenticated user facts.
An exact user/account owner match reuses its observed quotas. Other owners are
read through native RADOS services for a retained native bucket, with lookup errors
remaining terminal. Global defaults come from the same period configuration used by
the RADOS quota service; bucket and owner overrides retain their existing precedence.
This prepares quota state without SAL handles and preserves the existing body,
quota-check, and publication ordering.

Plain PUT initialization reuses the S3 parameter parser and native write selection.
A selected native write prepares quotas directly when no dialect handler is present;
an enclosing handler retains its quota policy. A declined native write without a
provider returns unsupported while retaining the bucket observation. Initialization
does not consume the body or publish data. The early request owner admits bounded
local V4 object PUTs with ordinary Content-Length framing, including empty objects.
It uses the existing concrete S3 operation and invokes its initializer before opmask
and IAM checks. Unsupported query, streaming/trailer, copy, append, multipart-part,
RDMA, encryption and required enclosing contexts defer before request hooks or body
consumption. Accepted errors remain terminal. Streaming, payload authentication,
quota checks, storage completion and notification ordering stay in the existing executor.

Native PUT compression reads the selected placement's existing zone configuration.
Sync-policy selection forms provider references only on the enclosing path.
Data Lua uses the native script binding for retained native buckets when available,
including its package path and authenticated user facts; applied users retain
precedence. Script-read errors, missing scripts, downstream errors, filter ordering,
and the existing treatment of script execution errors retain their semantics.

S3 handlers and native write entry share one header preparation operation over
existing request fields. The native bucket stage prepares destination placement
and ObjectOwnership for initiation and PUT from its retained facts, using the RADOS
provider's zone placement predicate. Required logging, bucket encryption defaults,
and PUT's Swift versioning context defer before Lua.
Empty-body initiation enters through the existing S3 owner for requests without
explicit encryption. Grant headers share the
native object ACL resolver, reusing authenticated principal names and resolving
other canonical or email grantees through native RADOS services. Default and
canned policies retain their existing preparation. Encryption headers defer
before observations; bucket encryption policy and required logging defer with the bucket
observation retained, before hooks. The native executor receives the existing ACL, tags,
checksum, and retention preparation.

Native copy reuses the destination ACL and IAM policy decoded during request
preparation. Multipart initiation uses authenticated identity facts without a
SAL user projection; enclosing providers retain their applied-user semantics.
Successful completion and completed-upload retries propagate the selected
object size to request accounting as well as the native observation.

Multipart completion checks its renewed lease before publishing the assembled
object. Metadata retirement separately asserts the server lock and observed
class version. The pre-publication observation is not an atomic fence across
the upload metadata and destination object: lease loss during the destination
write can coexist with an acknowledged publication. Preserve that publication
outcome; a later cleanup error does not turn it into a known noncommit.

The authoritative metadata source uses the per-bucket journal-first protocol in
[`METADATA_SOURCE_FRONTIER.md`](METADATA_SOURCE_FRONTIER.md), with its producer
and topology coverage in
[`METADATA_MUTATION_TOPOLOGY_MAP.md`](METADATA_MUTATION_TOPOLOGY_MAP.md).
Authority-bound current HEAD is default-off and validates its inline row and
matching generation receipt in one FDB transaction. Sustained backend failure,
recovery and operating gates remain open.

The next proposal review should specify common contracts for selection,
observation ownership, admission, sessions, plans, outcomes and durable
transitions. Exercise them against the next ordinary S3 mutation and meaningful
streaming, backend-extension and background-work responsibilities. Show fewer
caller rules and concrete expected savings in backend observations, allocation,
copying or materialization. Complete-request performance must confirm the gains.

Superseded source experiments and supporting artifacts belong in Git history.
Keep the current contract and justified future abstractions in the active tree.
