# SALad Freshness And Runtime Placement

This document selects the read-admission proof and long-term worker placement
introduced with projection schema 2. Schema 5 retains both unchanged, adds the
durable checksum attribute and derived multipart part count, and canonicalizes
native category-none delete markers. It covers ordered ordinary S3
object/version listing and the narrow current-object metadata path.

The projection schema names the user-visible row domain. The internal durable
FDB state encoding has its own version.

## Decision

While RADOS remains authoritative, an ordinary S3 request may use an advisory
FDB projection only after proving that one FDB snapshot covers a native barrier
sampled after that request began. If the proof is unavailable, malformed,
invalidated, or behind, the request uses the native RGW path. Wall-clock age may
decide whether trying FDB is worthwhile; it is never correctness evidence.

An FDB-authoritative catalog uses a different steady-state proof. Every
successful visible RADOS object mutation synchronously applies its durable
ordered event to FDB before reporting catalog completion. A listing then checks
the central authority generation, matching FDB activation receipt, projection
state, and catalog rows in one transaction. It does not repeat the native
barrier proof belonging to the RADOS-authoritative projection path.

The current deployment uses one narrow, RGWRados-owned background thread. The
small request-time native-bound probe and FDB reader necessarily remain in the
RGW process. Durable RADOS work and FDB progress, rather than thread lifetime,
join those two sides. A separate service remains an option if measurements
later justify its operational cost.

The selected arrangement has three useful failure properties:

- a stopped worker makes requests fall back instead of making writes fail
- an unavailable FDB makes requests fall back instead of weakening read
  guarantees
- RADOS-authoritative writes have no synchronous dependency on FDB; an
  FDB-authoritative catalog deliberately commits its ordered FDB mutation
  before reporting catalog completion

The deployment-neutral convergence operations are the service core. Source
scope, fixed-frontier admission, bounded continuous convergence, and the RGW
background host now exist, along with initial bounded-operation health
counters. A startup-gated, default-off current-HEAD attachment now consumes
that proof and falls back before publication whenever it cannot do so.

## Native Obligation

RGW explicitly guarantees read-after-write consistency for object writes and
object reads, including HEAD and ListObjects. An object write uses a three-part
native protocol:

1. prepare a pending operation in the object's bucket-index shard
2. write or remove the object head
3. submit completion of the bucket-index operation, or cancel it if the head
   operation fails

Completion may remain asynchronous after the head operation succeeds. It
updates the index entry and the SALad source work/event state in the same
shard-object transaction. While it remains pending, native listing consults
the authoritative object head and can repair the index. Current HEAD reads the
object head and follows the OLH indirection for versioned objects. The native
listing is not a cross-shard point-in-time snapshot; independent shard reads
may observe concurrent operations at different instants.

This gives SALad the required ordering point. Preparing the index operation
creates source work before the object head can make the operation visible. A
later barrier therefore observes either that work still open, which forces
fallback, or its terminal state and canonical event. Direct or
unrepresentable changes atomically invalidate the source instead. A
high-water mark from an asynchronous copy alone would not give this property.

The implementation sources for these claims are:

- [`doc/dev/radosgw/bucket_index.rst`][bucket-index]
- `RGWRados::Object::Write::write_meta()` and
  `RGWRados::Bucket::UpdateIndex::complete()` in
  [`driver/rados/rgw_rados.cc`](../driver/rados/rgw_rados.cc)
- `RGWRados::Bucket::List::list_objects_ordered()` and
  `RGWRados::check_disk_state()` in the same file
- `RGWRados::Object::Read::prepare()` and `RGWRados::follow_olh()` in the same
  file
- `rgw_bucket_complete_op()` in
  [`cls/rgw/cls_rgw.cc`](../../cls/rgw/cls_rgw.cc)

## Request Admission Proof

The proof is per request and contains no clock comparison.

For each source partition, a native barrier contains:

- the current work high-water position
- the current event high-water position
- the source invalidation state

The corresponding FDB progress contains:

- the greatest work position proved terminal
- the greatest contiguous event position applied to that generation
- the exact source epoch and projection schema

The request first reads stable lifecycle evidence for the bucket. That evidence
identifies the source epoch, native bucket-instance and placement revisions,
index layout, pools, and members. Fresh native reads must still match the two
authority revisions; the ledger records authority but does not replace it.

The relevant partitions depend on the operation:

- current HEAD needs the one shard selected by the native object-name hash
- ordered object or version listing needs every shard in the bucket epoch

The request brackets the required partition probes with native authority
checks. It then reads the active witness, applied progress, and requested row
or page from one FDB snapshot.

FDB may serve only if all of the following hold:

1. The lifecycle is stable and names the same source scope and epoch as FDB.
2. Fresh bucket-instance and placement-configuration revisions equal the
   revisions in that epoch.
3. Every required native partition belongs to the epoch and is not
   invalidated.
4. For every required partition, FDB has closed work through at least the
   sampled work high-water position and applied events through at least the
   sampled event high-water position.
5. The active generation, schema, role, and row disposition are valid for the
   request.

Any other result is a fallback decision, not an object miss or a partial list.
The route must decide before changing response state.

For the initially sealed generation, the capture frontier already provides
the FDB work-closure and event positions. A write preparation advances native
work immediately, so the fixed generation becomes ineligible before a new
head/index result could be mistaken for current state. This permits a small
first serving implementation even before continuous tailing is complete,
although its fallback rate after mutations will be high.

### Why This Preserves Read-After-Write

Consider a relevant partition `p` and a mutation whose successful response
precedes the read request. Its source work was created before the authoritative
head changed, so its position cannot exceed the work high-water sampled after
the read begins. If completion is still pending, work is not closed through
the sampled position and the proof fails. Otherwise, the same shard
transaction made the work terminal and appended its canonical event no later
than the sampled event high-water.

The FDB predicate requires closed work and a contiguous applied event prefix
through both sampled positions. Therefore the same FDB snapshot that provides
the response includes that mutation or a later mutation of the same object.
An event beyond the sampled barrier may also be present; it belongs to an
operation concurrent with the read and is safe to observe.

Sampling different listing shards at different instants does not invent a
weaker cross-shard result than RGW already promises. Every sample occurs after
request admission and therefore covers all earlier successful mutations in
that shard. Schema 5 has no global point-in-time claim, and every version of
one object name belongs to one shard.

Work closure is checked separately from event application. An event high-water
position alone would ignore a prepared operation which changed object state
but has not yet published its terminal index result. Conservatively falling
back while such work remains open also preserves the native listing repair
behavior.

### Positive, Negative, And Paginated Results

The same proof governs hits and misses. In particular, a stale
`current_missing` row cannot hide an earlier successful create because that
create would advance the relevant native barrier. A stale positive cannot
survive an earlier successful overwrite or delete for the same reason.

Listing needs every partition because an omitted object can sort anywhere in
the requested page. A prefix, delimiter, or marker does not safely reduce the
shard set under the current hash layout. If any FDB row requests authoritative
fallback, the route discards the candidate page and invokes native listing.

Each paginated request receives its own barrier. As with native RGW listing,
the marker orders pages but does not create a snapshot lasting across client
requests.

### Source Scope And Multisite

The proof is local to one RGW zone and one Ceph cluster. Multisite propagates
changes asynchronously, so SALad cannot promise that a destination zone has a
source-zone mutation which has not yet arrived. Once a change is applied to
the local bucket index, it participates in the same local source barrier as an
ordinary operation.

The source epoch, activation witness, native lifecycle-ledger object root, and
FDB key root now include a stable source scope containing:

- the Ceph cluster FSID
- the RGW zone ID

This is a schema/keyspace change. Existing experimental generations are not
migrated into an authoritative role. Before using this unmerged development
schema with earlier SALad state, reset that state: remove the old lifecycle
ledger objects and short-capture retention records. Their former names do not
identify a cluster or zone and cannot be safely adopted. Old FDB generations
are likewise never selected by the scoped keyspace.

## Alternatives

| Policy | Correctness and operational tradeoff |
| --- | --- |
| Native barrier plus FDB snapshot, otherwise fallback | Preserves ordinary local RGW semantics for hits and misses without delaying writes on FDB. The target design adds small native probes to an FDB read and falls back whenever convergence lags. This is selected. |
| Causal/request mutation token | A resolved source token can prove that FDB covers a known write and can be a useful internal optimization. Ordinary S3 requests do not carry such a token, HTTP connections are not stable sessions, and another RGW may receive the next request. It cannot be the default consistency contract. |
| Synchronous FDB publication | Waiting for FDB before returning every successful mutation makes later FDB-only reads possible. It couples write latency and availability to FDB and requires replay-safe resolution of the native operation token. It is rejected for RADOS authority and required only after an explicit transition makes FDB authoritative. |
| Bounded wall-clock staleness with native fallback | A time bound can suppress an FDB attempt when measured lag is poor. It cannot prove the absence of a newer write and is unsafe by itself, especially for negative results. Use it only as a cost heuristic around the selected barrier proof. |
| Deliberately eventual FDB reads | This is cheap and may suit an explicitly separate advisory or eventual-consistency API. It must never silently replace ordinary S3 HEAD or listing semantics. The current shadow role is the safe form of this option. |

A causal token may later avoid some native probes for a request chain that
already owns the token. It still has to resolve to the source partition and
positions, and FDB must cover a contiguous prefix through those positions. The
token is an optimization of the selected proof, not another consistency model.

## Cost And Admission

For current HEAD, the strict proof requires lifecycle/authority validation,
one shard-state read, and one FDB snapshot. The attachment now opens a compact
lifecycle description, samples only the selected shard, then confirms native
authority and lifecycle state. After resolving the active generation, the FDB
transaction issues its four independent generation-evidence, partition-proof,
and candidate reads together. A native HEAD can still be only one object read
for an unversioned object, so FDB is not presumed faster.

For ordered listing, an FDB authority binding reads its backend-local active
generation, activation receipt, projection state, and ordered catalog rows in
one libfdb transaction. RADOS authority continues to use the native range and
repair machinery under its exact generation guard. The outer attachment
freezes one binding and never falls through to another backend after admission.

The number of probes is bounded by the epoch's already validated shard count
and uses the same bounded parallel-I/O policy as native capture. No cache of a
native barrier is correctness evidence unless every mutation can synchronously
invalidate that cache across every RGW. A lag/latency cache may skip an FDB
attempt, but it cannot authorize one.

## Runtime Placement

### In-Process RGW Worker

An in-process worker can reuse RGW's initialized RADOS handle, loaded site
configuration, logging, and credentials. It avoids a new executable and can
receive low-latency wakeup hints.

Those conveniences carry ownership costs. Backfill, verification, and FDB work
compete with front-end resources; worker faults and FDB lifetime share the
serving process; and every enabled RGW needs projection credentials. The
durable protocol makes duplicate scans safe, so correctness does not require a
new leader or coordination service.

The current narrow deployment therefore uses one config-gated,
RGWRados-owned `std::jthread`. Each turn discovers a bounded lifecycle page and
advances one bounded step per bucket. It uses no SAL object hierarchy and adds
no general scheduler; periodic authoritative rescans provide restart and later
mutation discovery.

One fixed-size accumulator publishes performance-counter gauges only after a
complete discovery pass. It retains no per-bucket shadow state. Counts describe
the last bounded operations, including lag, quarantine, cleanup debt, failure,
and schema incompatibility; they do not replace durable progress and cannot
authorize reads. Existing RGW service-map status updates replace one another,
so this isolated attachment does not add a competing status publisher.

The current rolling-version rule is deliberately fail-closed. The FDB active
pointer and proof identify the storage, source, projection, and frontier
schemas. Readers accept exactly the current worker tuple. A version-readable
unsupported schema leaves durable state untouched and reports a distinct
failure; an incompatible reader invokes no candidate read and falls back to
native RGW. Future storage layouts must preserve a version-readable envelope
or introduce one outside the versioned payload. No authoritative mixed-version
activation is permitted until deployment can prove universal reader support or
an explicit compatibility set is added and tested.

### Separate Worker Service

A separate service has more bootstrap work, but matches the durable protocol:

- durable lifecycle ledgers provide bucket discovery
- source work and outboxes provide recovery and scheduling authority
- named capture/convergence operations are replayable after process loss
- FDB transactions make duplicate workers safe, while a bounded claim can
  prevent waste without becoming correctness authority

It can use a dedicated CephX identity limited to the domain/zone metadata,
bucket index and admitted data pools, SALad ledgers, and source CLS methods it
needs. FDB credentials can likewise be independent of request-serving RGWs.
Backfill concurrency, memory, CPU, and FDB transaction budgets can scale
separately from gateways. A worker outage increases lag and fallback rate but
does not stop native reads or writes.

The cost is a new service lifecycle, packaging, configuration, health model,
and rolling-upgrade contract. Durable schemas must support a reader/worker
compatibility window, and a worker may activate only a schema all serving RGWs
advertise as readable. Optional RADOS notifications can wake work promptly,
but polling durable state remains the recovery path.

A separate service remains a future deployment option if measurements justify
the operational isolation. It would use Ceph's normal process bootstrap and
service-map reporting, but instantiate SALad's native RADOS and libfdb
capabilities directly rather than constructing a SAL driver or request
frontend.

### Shutdown And Failure Order

Request reads and background projection share one process-level FDB database
handle and network runtime. RGW first stops request admission and connections
according to the frontend policy, then stops and joins the projection thread
before finalizing RADOS. It releases the component-owned database handle after
storage closes; in-flight operations retain shared ownership. Standalone RGW
stops the process-global FDB network after `AppMain` teardown.

The worker first stops scheduling, then drains or cancels bounded calls. It
does not release durable capture or retention state merely because the process
is stopping; a successor must reopen the same named operation. RADOS and FDB
handles are released only after in-flight calls finish. Abandoning an owned
claim affects scheduling only and cannot make a generation serve-eligible.

The native owner tracks whether the projection worker is running. Foreground
publication delegates retention and event collection only while that worker is
available; startup failure or worker exit retains bounded foreground collection.
The worker clears this observation before its borrowed resources are destroyed,
and the owner joins it before destroying the observation. Maintenance resumes
from confirmed FDB progress, not a volatile queue of completed requests.

For a stable enrolled FDB bucket, that catalog generation is the ordinary S3
materialization owner. The host reuses its catalog authority observation to select
maintenance and retire any independent inventory projection. Retirement uses the
existing FDB-release then native-pin-release sequence, bound to the observed source
phase and operation revision. It neither creates a second projection nor bypasses
retention for another capture. Unregistered and shadow work retains the same driver.

Generation identity is a compact CAS-protected record in the native lifecycle
ledger: one monotonic current generation and a bounded list awaiting release.
It deliberately contains no capture or FDB progress. Duplicate workers
therefore converge on one name, restart finds cleanup work even while FDB is
unavailable, and an entry is removed only after bounded release reports that
the generation is retired.

## Small Attachment Boundary

The eventual request call point needs only stable SALad values and a narrow
result:

- bucket/source identity and the object or listing request
- a native read-bound capability
- an FDB metadata capability
- `served`, `fallback`, or an internal failure which maps to fallback before
  response output begins

SAL conversion ends at that call point. The read-bound operation must not take
or retain SAL `Driver`, `Bucket`, or `Object` types and must not call back into
SAL. Native fallback remains a separate outer route decision during migration.

The worker attachment needs Ceph/FDB bootstrap values, bounded scheduling, and
service health publication. It calls the existing capture/convergence service
with stable bucket and generation names. It does not need a universal driver,
REST state, authorization registry, or request objects.

## Step 8 Implementation Path

The reusable correctness core is kept separate from process and request
attachment. This makes the operations testable without turning the process
bootstrap into part of their architecture.

### Step 8A: Fixed-Frontier Serving Proof

1. Add the explicit `{cluster FSID, zone ID}` source scope to epochs,
   activation witnesses, lifecycle-ledger object roots, durable encodings, and
   FDB projection keys. Bump the affected schemas and rebuild shadow
   generations.
2. Add small storage-neutral read-bound request/result values. A
   requirement names the exact source scope/epoch and the request-relevant
   partition membership (one HEAD partition or every listing partition); a
   result carries sampled native work/event barriers or a fail-closed reason.
3. Add a SAL-independent RADOS read-bound capability. Given an already opened
   epoch, it freshly verifies the bucket and placement revisions and probes
   only the required shard state with bounded parallel operations. The current
   production HEAD composition still opens that epoch through the all-shard
   lifecycle path first; dedicated compact HEAD admission remains to be added.
4. Add FDB reads which obtain the active witness, fixed capture frontier, and
   candidate row/page from one libfdb transaction. Return fallback unless that
   snapshot covers the native barrier.
5. Add the narrow request-edge route without enabling it by default. Test
   positive and negative HEAD, list/version-list pages, fallback rows,
   unsupported shapes, lag, open work, invalidation, topology change, corrupt
   evidence, FDB failure, and races at the public route surface.
6. Check operation-level performance for regressions. Complete native and FDB
   request-path comparison requires the request attachment in Step 8C.

This core is implemented and is consumed by the default-off current-HEAD
attachment.

### Step 8B: Worker-Ready Continuous Core

1. Add a replay-safe rolling retention cursor for each active generation and
   partition. Advancement is monotonic and cannot recreate a released pin.
   Physical event collection is bounded and reports remaining backlog so a
   scheduler cannot mistake projection convergence for completed cleanup.
2. Close native work through a sampled work barrier, read the resulting
   contiguous events, apply each bounded group with libfdb transactors, and
   update the FDB applied position in the same transaction as its row changes.
   Advance native retention only after the FDB commit is known or recognized.
3. On crash, reread both sides and repeat. Event application is full-state and
   idempotent. Any source invalidation quarantines the generation and clears
   authoritative selection atomically.
4. Reuse the sealed-capture convergence operation to build and verify an
   isolated successor. Its activation transaction atomically replaces the
   prior selection only after authority validation; the deployment scheduler,
   not the operation core, decides when to run it.

This core is implemented as one bounded, repeatable partition operation. It
does not claim process ownership, scheduling, or serving enablement.

### Step 8C: Deployment And Enablement

1. Add the narrow RGWRados-owned background host with bounded per-bucket
   scheduling, graceful shutdown, and restart discovery from durable lifecycle
   ledgers. Keep the domain core deployment-neutral and do not add a general
   scheduler.
2. Add operational health, lag/fallback/quarantine metrics, and a rolling
   reader/worker schema-compatibility policy. The initial worker counters and
   exact-match, fail-closed schema rule are implemented; request fallback
   metrics and any coordinated compatibility window remain part of request
   attachment and rollout.
   A synchronized result is a completed sampled bound, not a subscription;
   durable discovery or wakeups must revisit a source after later mutations.
   Quarantined and superseded generations must also be driven through bounded
   release so they do not retain source history indefinitely.
3. The concrete capture-scoped HEAD, ListObjects, and ListObjectVersions
   readers are implemented. The first small request attachment can compare or
   authoritatively serve current HEAD and falls back before publishing
   candidate state. Object listing now dispatches one frozen RADOS or FDB
   authority binding, but no administrative path can yet select FDB authority.
4. Benchmark complete native and FDB candidate paths. Listing is the initial
   enablement candidate; keep authoritative HEAD default-off unless its
   measured result is worthwhile.
5. Run sustained RADOS-to-FDB, restart, lost-response, FDB outage, reshard,
   placement-change, multisite-local-apply, retention, and upgrade tests.

Only after the Step-8C and production-authority gates pass may an administrative
path enable FDB catalog authority. HEAD remains governed by its independent
measured admission decision.

[bucket-index]: ../../../doc/dev/radosgw/bucket_index.rst
