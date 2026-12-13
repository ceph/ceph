# RGW SALad

SALad is part of this branch's RGW implementation. It has no optional build
mode, global enable setting, or conditional-compilation flag.

Its reusable data machinery lives in [`../datum`](../datum/README.md), under
`ceph::salad::datum`, as a Ceph component with a C++23 pure core, optional native
C++26 facilities and neutral tests. RGW registers Datum alongside SALAD; both use Ceph's fmt choice.
SALAD composes Datum directly. RGW records, schema enrollment, keyspaces,
authority and backend adaptations remain in SALAD. Generic vocabulary is named
through Datum; there is no SALAD kernel or forwarding header layer.

Repeated RGW preparation and reporting live in
[`implementation`](implementation/README.md), using existing native Ceph mechanisms.

The destination architecture is defined in
[`TARGET_ARCHITECTURE.md`](TARGET_ARCHITECTURE.md). SALad replaces SAL's broad
architecture as well as its implementation; SAL is retained only as a
requirements inventory and temporary migration edge.

The incremental routing history is in
[`ROUTING_ARCHITECTURE.md`](ROUTING_ARCHITECTURE.md). It describes the additive
RGW path into SALad, the first feature goals, and the performance/reliability
constraints that keep SALad from becoming another overly broad SAL driver.
Its fallback routes are a deployment strategy, not the target architecture.
The observable contract that must be met before FDB can serve authoritative
object metadata is in
[`METADATA_CONSISTENCY_CONTRACT.md`](METADATA_CONSISTENCY_CONTRACT.md).
Projection schema 5 and its closed native producer/topology audit are in
[`METADATA_MUTATION_TOPOLOGY_MAP.md`](METADATA_MUTATION_TOPOLOGY_MAP.md).
The selected per-bucket journal-first protocol and durable source-cut contract
are in [`METADATA_SOURCE_FRONTIER.md`](METADATA_SOURCE_FRONTIER.md). They
define the native journal-first capture and projection design.
The experimental backend-owned unversioned mutation engine and the gates for
replacing native index publication are described in
[`NATIVE_INDEX_MUTATION.md`](NATIVE_INDEX_MUTATION.md). It has real RADOS and FDB
providers. Explicitly bound native profiles now serve bounded S3 GET/HEAD, PUT,
DELETE, CopyObject between bound catalogs, grouped DeleteObjects, object ACL/tagging,
HeadBucket, and ordered ListObjects v1/v2
through the selected catalog.
The same document describes the separate sealed-payload foundation: standard physical
references and ownership policy, typed frames, and a native RADOS capability that consumes
one immutable body and keeps uncertain creators ineligible for collection. Its bounded
physical tests do not establish HTTP activation. The separate direct catalog protocol now
provides atomic intent/publication/retirement/claim transactions for native RADOS and
asynchronous libfdb, with combined live FDB/RADOS qualification. Fresh enrollment
is available through the native owner. The `direct-s3` profile also selects native
CreateBucket and DeleteBucket for new buckets, while preserving existing ordinary
bucket formats. Bucket ACL, policy, tags, and public-access updates retain the native
binding and use conditional attribute writes. Full S3 activation remains incomplete;
mixed-format copy, remaining bucket controls, quotas, and streaming/collection require their own
correctness contracts.
FoundationDB integration rules and the current libfdb extension ledger are in
[`LIBFDB_BOUNDARY.md`](LIBFDB_BOUNDARY.md).
The earlier request read-admission proof, source scope, bounded
continuous-convergence core, and deployment placement analysis are in
[`METADATA_READ_AND_RUNTIME_PLACEMENT.md`](METADATA_READ_AND_RUNTIME_PLACEMENT.md).
The final authority-bound FDB HEAD route replaces that transitional dual-read
design: its backend transaction validates the durable generation receipt and
selected row without sampling RADOS metadata first.

The completed RADOS replacement slices include owner-bucket enumeration and
ordinary ordered S3 XML `ListObjects`, `ListObjectsV2`, and `ListVersions`, plus
S3 `GetBucketPolicyStatus`, `GetBucketVersioning`, `GetBucketLocation`, `GetBucketPolicy`,
`GetBucketEncryption`, `GetBucketOwnershipControls`, `GetBucketWebsite`,
`GetObjectLockConfiguration`, `GetBucketReplication`, `GetBucketAcl`,
`GetBucketTagging`, `GetPublicAccessBlock`, and ordinary `HeadBucket`.
They expose native request paths without SAL handles and use authoritative
native readers regardless of their old route switches. Other request services
and provider dispatch remain outside these selected slices. Object listing also
has an authority-bound FDB implementation and a replay-safe mutation path, but the
authority-management interface remains an explicitly quiesced experimental
operation. Other request families continue to use SAL until each earns its own
complete vertical slice. Object data remains in RADOS for every catalog
backend.

FDB catalog LIST and HEAD trust published metadata. Reads retain decoding and
schema checks, bind the capture to matching state and proof, and require a
readable generation and the requested capability in the transaction. LIST applies
visibility and query filters; HEAD retains object identity and data-pool binding.
Reads do not repeat producer canonicalization, migration-progress or topology
audits, or physical-key/value consistency audits. Full validation remains at
publication and in maintenance; full stored-state reporting/repair is future work.

Native bucket metadata setters also trust the native conditional write. Ordinary
metadata-only updates bypass the source lifecycle entirely, so changing versioning,
quota or bucket attributes does not rewrite the journal or rebind index shards.
Creation, removal, placement and index-layout changes retain source transitions.
Completion uses the native write snapshot; it does not reread bucket metadata or
repeat bucket/zone validation. Foreground journal and shard I/O yield through
RGW's existing native adapters. The detailed declaration and recovery rules are in
[the source frontier](METADATA_SOURCE_FRONTIER.md).

Native versioning, tagging, public-access, policy, ACL, encryption, ownership,
website, and object-lock mutations enter their typed `execute_native` operations
directly, including their supported removal operations.
Their S3 implementations contain no SAL bucket calls or retry fallback. Other
request entry points keep their provider-backed operations in `attachment/sal`;
the native dispatcher never enters those operations. Authentication and bucket
handoff after a declined native attempt also live in that attachment.

Native admission selects required enclosing logging effects from the observed
bucket attributes before accepting a request. Completion does not enter the SAL
logging helper for an unconfigured bucket or a Journal read. Requests requiring
Standard logging retain the enclosing request path and its logging delivery.

Current-index name markers already enforced by physical query bounds retain
bounded FDB streaming for continuation pages. Version and common-prefix cursors
retain their residual semantics and existing scan behavior.

## Display And Serialization

SALAD distinguishes diagnostic display from durable serialization. Include
`render/format.h` to format canonical values directly with either Ceph's
libfmt logging or the standard library:

```cpp
const data::object_version_record version = read_version();

ldpp_dout_fmt(dpp, 10, "object version: {}", version);
std::println("object version: {}", version);
```

Formatting only observes the value already in memory. It performs no backend
access, validation or hydration; untrusted text and binary data are escaped
and bounded, while attribute payloads and opaque user data are redacted by
default. The libfmt and standard-library adapters share the same sink-oriented
field implementation.

Canonical data is registered by `render/format.h`. Other public domains use
focused headers such as `render/catalog_authority.h`, so formatting a data
record does not pull unrelated backend or workflow machinery into its caller.
Borrowed operation views use the same interface without being copied or
hydrated:

```cpp
#include "render/object.h"

const operation::object_conditions_view conditions {
  .if_match = request_etag
};

ldpp_dout_fmt(dpp, 20, "object conditions: {}", conditions);
```

Sensitive payloads are explicit in the schema. For example, formatting an
`object_attr` names the attribute and reports the payload size as
`<redacted:N bytes>` without copying or exposing its bytes.

Only explicitly enrolled owning values model `datum::serializable`. Their
binary representation is independent of diagnostic spelling:

```cpp
#include "codec/zpp.h"

namespace datum = ceph::salad::datum;

static_assert(datum::render::displayable<data::object_version_record>);
static_assert(datum::serializable<data::object_version_record>);

const auto bytes = datum::to_bytes(version);
const auto decoded =
  datum::from_bytes<data::object_version_record>(bytes);
```

Datum reports malformed or trailing binary data as `std::system_error`.
SALAD's durable row and outbox decoding boundaries convert those in-memory codec
failures to malformed-state errors, separately from backend I/O failures.

Decoding establishes the representation, not a semantic proof. When a domain
requires admission, validate `decoded` and construct a new validated value;
validated proof carriers themselves are deliberately not serializable.

## Composition Through Datum

SALAD defines RGW meaning over Datum's data protocols. A listing plan composes
Datum byte intervals, typed residuals and controls; SALAD chooses the bucket,
namespace, version order, cursor interpretation and delimiter policy:

```cpp
#include <datum/interval/query.h>
#include "operation/listing.h"

namespace datum = ceph::salad::datum;

const auto plan = operation::plan_object_listing(query);
const auto intervals = datum::interval::observe_intervals(operation::scan(plan));
```

The FDB scan traverses this borrowed observation once while `plan` remains alive.
For repeated coverage traversal, retain it with `compile_intervals(expression)`;
reusing an expression alone does not cache its coverage. Compilation infers inline
storage when suitable; an explicit `<N>` imposes a hard output interval limit.
Pure `&`, `|`, `-`, `^` and `~` compose selections without changing their operands.
Current-name cursor clipping assigns strict intersections to a local owning selection.

The domain keyspace functions return `datum::key::encoded_key` and
`datum::key::byte_query`. Encodings and ordered geometry belong to Datum;
keyspace segments, revision interpretation and storage compatibility belong to
SALAD. Backend adapters translate those selections into RADOS or libfdb work.
Generic key diagnostics are available from `<datum/render/datum.h>`; SALAD's
`render/key.h` adds only its domain enrollment.

Datum also supplies record views, field lenses, recursive ownership checks,
checked schemas, bounded diagnostics and page traversal. Include its relevant
header directly. The [Datum guide](../datum/README.md) describes these protocols
and their limits. SALAD keeps explicit native projections where a generated
record view would introduce materialization or lose domain meaning.

SALAD uses the supplied vocabulary directly: the object-read session takes Datum's
`byte_extent`, and each native layout entry carries one `byte_mapping`. Checked `clip`
selects the requested logical bytes and advances their physical offset together. Native
manifest iteration remains lazy and input-only; it does not acquire forward-range or
stable-reference guarantees to fit `clip_view`. The signed inclusive HTTP range remains
a protocol value until it is normalized into the storage extent.

The listing plan is the composed Datum query itself, with SALAD residuals and controls;
there is no containing query record. Unresolved version cursors use `std::optional`.
Listing policy observations share one projection accessor for records, record views and
native scan rows. Source sinks need only those observations; canonical emission is required
when a sink asks for a canonical record. Synchronous projections and sinks are borrowed,
including mutable noncopyable callables passed through `std::ref`.
`object_listing_scan_entry<EntryT>` carries either bucket-index or version records through
one scan path, including FDB normalization. A scan source need not expose storage keys to
the page consumer; explicit range filtering requires them. Planning needs only cursor
resolution, while reading additionally requires a scan that can emit canonical records.
Cursor resolvers are borrowed and may maintain mutable state without being copied.
Datum visitation reports stop and consumed-row progress. Listing truncation and FDB
scan statistics derive from those results. The page consumer keeps its running
accepted-result count to enforce quotas after filtering and delimiter deduplication;
it needs a distinct next result before reporting truncation. `object_listing_consumer`
retains that state across backend windows and borrows its plan, accessor, and sinks;
all four must outlive it. `list_objects_into` uses the same consumer for one synchronous
range. Production FDB listing decodes each owned native window into this consumer and
moves accepted fields directly into final response rows, without an intermediate
candidate vector or a second policy pass. Sink exceptions preserve
earlier sink effects and propagate before another input row is fetched.
Native buffer observations use `<ceph-datum.h>` and `datum::copy` directly. The FDB leaf
adapter converts finite byte bounds, while SALAD retains row limits, delimiter grouping,
and catalog authority. Source-event ordering and duplicate detection share one standard
tuple projection rather than separate comparison logic.

Metadata reads share `operation::read_object_metadata(source, object)`, with an optional
owning projection as the final argument. An `object_name` selects the current object;
an `object_identity` selects an exact version. Each overload requires only that source
operation. A runtime `object_metadata_request` can select either key and requires both.

Diagnostic profiles specialize `datum::render::display_schema` and `display_projection`.
Wire profiles specialize the public `datum::binary_schema` and `binary_field_codec`;
checked aggregate hooks use `datum::checked_members`. SALAD enrolls its wire records in
`codec/zpp.h`, and codec operations live directly in `datum`. Standard formatting is opt-in through
`<datum/render/std_format.h>`, separately from the fmt adapter. No compatibility forwarding
headers or old public spellings are retained for migrated consumers.

An owning projection can outlive the observed record; it does not establish
immutable admission or authority. A decoded record is a candidate, and an
accepted traversal row is not a committed mutation. SALAD's validated values,
selected native observation, comparison witnesses and durable state machines
supply those separate guarantees. No native buffer, RGW record, backend policy
or execution framework belongs in Datum's pure core.

CMake keeps the C++23 request boundary in `rgw_salad_request`. Private SALAD
modules and tests link `rgw_salad_core`, which explicitly composes `datum::reflection`,
`datum::zpp`, and the native/render adapters. Generic key, interval, plan and page fixtures
live with Datum; SALAD retains domain keyspace and native integration coverage.

## Unit Tests

The normal SALad tests are standalone Catch2 tests. They do not start RGW and
do not require a running RGW process.

From a Ceph build directory, run the configured offline suites:

```sh
../src/test/rgw/salad/run-rgw-salad-checks.sh --build . --unit
```

`RGWObjManifest` remains the byte-compatible durable record required for old
objects and mixed-version clusters; operational construction and SALAD reads
use the object-layout mutator and accessor instead of its former generator.
The shared `rgw::object_layout::accessor` is an allocation-free borrowed input
range. It exposes normalized byte mappings, resolves object locations only
when requested, and rejects temporary manifests to prevent the most immediate
dangling-input mistake. It does not own a referenced manifest, which must
outlive its iterators. A location reference belongs to its iterator and should
not be retained across an increment.

An FDB read session retains its captured physical head and the numeric-pool I/O
context used to observe it. Layout traversal recognizes that head before resolving
native tail locations, and subsequent head reads reuse the same context. Neither a
changed placement rule nor a reused pool name can redirect its generation assertion.
Both directions of a physical version mismatch are stale observations. Before
response headers are sent, S3 object reads report these as `OperationAborted`
rather than an unmapped internal errno; later failures retain native stream-error handling.

The unit runner reads a CMake-generated manifest of configured SALAD and Datum
suites. Optional RADOS suites follow that configuration; live FDB tests require
`--fdb`. Retired or stale binaries are not discovered by directory scanning.

The source-cut model test can additionally use RapidCheck-generated histories.
Configure with `-DSALAD_ENABLE_RAPIDCHECK=ON` and set `rapidcheck_DIR` to an
installed RapidCheck CMake-package directory. RapidCheck remains test-only and
optional; it is not a SALad runtime dependency.

The first per-bucket object-catalog authority protocol has an executable TLA+
model under [`model`](model/README.md). It separates target preparation from
activation because RADOS and FDB cannot share an atomic authority check.
Its production control representation is intentionally smaller than the model.
Schema 4 stores bounded backend identities as data and records both ends of a
transition explicitly; stable, copying, fenced, and activating states do not
enumerate concrete backends. Authority records use schema 4 and prepared receipts use schema 3.
Superseded experimental schemas are rejected before decoding their bodies. An unknown but valid backend identity remains
inspectable, but execution fails closed until the composition layer registers
that backend. There is no runtime backend enum or virtual backend hierarchy:
the operation boundary dispatches once through its compile-time backend set,
then carries a typed generation binding into the selected implementation. The
deployment quiescence gate remains separate. The final storage operation must
still compare that binding with its backend-local active-generation record.

Until explicit enrollment, an absent control record means generation-zero
RADOS authority. Only genuine absence has that meaning: an unreadable,
truncated, unknown-schema, or structurally invalid record fails closed. The
RADOS integration samples this record once when creating bucket-index shards.
Un-enrolled buckets retain the existing initializer; enrolled buckets initialize
the index and its active generation atomically. This applies equally to new
layouts created by resharding.

`cls_rgw_bucket_salad_catalog_transition()` changes one shard from an expected
generation to an active generation or to the fenced state. Repeating a
completed transition succeeds, while a different current state returns
`-ESTALE`; corrupt state returns `-EIO`. A multi-shard caller must retain
partial success and repeat the same transition until every shard converges.
It must not roll successful shards back. Preparing an inactive target stores
the transition, generation, and exact source revision on every shard;
activation verifies that receipt in the same CLS operation which exposes the
generation. The request attachment freezes the resulting stable backend
binding once and dispatches to exactly one concrete listing implementation.
The narrow administrative interface is documented below.

The backend-neutral coordinator core advances at most one durable control
state per call. Source and target are distinct compile-time properties of its
one-way migration adapter and must match the durable transition; there is no
inference that the source is "the other" backend. Callers retry the same
transition identity after a crash or indeterminate result. Backend operations
must be idempotent for that identity. The administrative caller must hold the
external compatible-fleet mutation and topology quiescence before the first
coordinator call and through completion or abort. A copy is fenced only when
its revision matches the exact durable source revision returned after admitted
work drains; otherwise the coordinator records that a fresh copy is required.

The RADOS control adapter acquires a per-bucket distributed lock and uses the
resulting control-object version as a strictly increasing execution epoch.
Control updates assert that lock in the same RADOS operation. Every backend
operation also receives the epoch, and RADOS shard transitions reject an older
executor after a takeover reaches that shard. This closes the gap a lease alone
cannot: an expired worker may resume, but it cannot undo newer backend work.
The RADOS attachment can converge all physical shards in current, target, and
retained index layouts on one backend-local generation. After external
quiescence, the RADOS capture adapter repairs admitted source work and returns
a small durable capture identity only after sealing and revalidating its
complete frontier. This does not replace the fleet gate. The forward adapter
reuses the verified projection without selecting its old active pointer, and
FDB commits its prepared receipt and execution fence in one transaction. The
reverse adapter first converges every current native outbox partition to its
quiesced high-water mark in FDB, then confirms FDB's original RADOS source
revision before reactivating the retained image. Rebuilding a discarded or
stale RADOS image remains future work. The deliberately narrow administrative
interface below exposes the coordinator only under explicit fleet quiescence.

Ordinary object writes bind catalog authority once during index prepare.
RADOS authority carries that generation through prepare, completion, cancel,
and reshard retry into the native CLS operation. FDB authority still commits
the native RADOS index and durable outbox first, then synchronously applies the
canonical event to FDB under the frozen binding. If an older partition event is
missing, the attachment reads and applies the contiguous durable outbox prefix
before the requested event. FDB progress and per-event receipts make replays,
lost responses, competing projectors, and already-collected event payloads
idempotent. The existing multisite data-log notification is enqueued before an
FDB failure can return.

The native outbox converter admits each event's projected contents once. Runtime
FDB application trusts that result, retaining schema, bucket, ordering, size,
generation and replay checks without repeating producer canonicalization. Recovery
reads check positions while collecting already admitted events. Administrative
capture validation retains its full semantic checks. Version comparisons and key
construction borrow object identities; durable records continue to own them.

Data-pool namespaces are capture-wide. User-visible native mutations bind their
actual head and index placement to the selected FDB generation before mutation.
A bounded process-local cache retains immutable generation placement; a cache miss
reads its FDB receipt and placement once, while cache hits compare loaded native
placement without an additional RPC. The final backend generation checks remain.
An incompatible pool, namespace, marker, or index layout returns `ServiceUnavailable`.
Bound attribute mutations use their captured physical head rather than resolving
an unrelated configured data mapping. FDB reads continue to trust captured placement.

New native source declarations capture the bucket's head pool, independently of
tail storage classes. Adding an unused class, including another namespace in the
same RADOS pool, does not change that head source. Existing captures retain their
registered physical source set when it covers the current head. Numeric pool ID
and namespace define physical identity; pool renames preserve captured diagnostic
names and background I/O opens pools by ID. Replacing a physical source still needs
a coordinated source/catalog transition; no automatic payload migration is implied.

Ordinary native `PutObject` owns its notification reservation directly in the
request and captures the final object attributes before completion. Journal
logging remains before the storage commit. Only a committed write receipt
publishes standard logging and notification; a failed, indeterminate, or
accepted-but-superseded write instead releases the reservation through RAII.
An FDB publication failure after native commit remains a mutation failure with
an indeterminate catalog outcome. Native storage and its recovery work are
retained; the operation must not cancel or repeat the committed body write.
Source retention and collection follow confirmed catalog publication. When the
RGW-owned recovery worker is running, it owns this maintenance outside request
acknowledgement, using the durable FDB applied position rather than a per-request
queue. Without that worker, foreground completion retains one bounded collection
page. Cleanup failures remain deferred effects rather than failed publication.

An index completion error after the object head is acknowledged also retains
the pending index work, for both RADOS and FDB paths. It returns an indeterminate
mutation failure without canceling the captured attempt as a no-op or accepting
the index error as a superseded head write. Existing source recovery retries open
work; native pending-row repair can invalidate capture rather than claim that
the catalog is current. This does not complete journal-off or automatic open-work
republication support.

Foreground FDB ADD/DEL completion requests a canonical reply from the native
index transaction. It carries the source disposition and event position. When
the event fits the OSD per-op write reply budget, it shares the bytes already
encoded for OMAP. Otherwise it returns the position alone, and catalog catch-up
reads the canonical event. The default 64-byte budget generally requires this
fallback; direct delivery does not guarantee removal of the event read. Neither
path rereads the work receipt. A position-only foreground reply first fetches
its one canonical target event and applies it without an initial FDB frontier
observation. A publication gap retains range catch-up; a collected or unavailable
target retains frontier observation and recovery. These cases can require an
additional source read. Background catch-up keeps its frontier-first behavior.
Range reads cap their requested record count to the known source interval.
Replay also returns the stored position without
rereading the event just to return it. Catch-up can read additional missing
events when another writer or recovery has advanced the source. FDB OLH owners
use the prefixed canonical reply described below; direct legacy index callers
retain the work lookup. The ordinary requested reply requires
CLS completion wire version 15. Ordinary FDB source-work preparation requires
prepare profile 16 in that existing index RPC, so older modules reject the
operation before ordinary head or metadata commit. The OSD reply budget must
also fit the 16-byte fixed reply; smaller budgets fail this prepare. A budget
shrink before completion can fail it while retaining pending work. Temporary
upload tails may already have been staged. Capture-only and RADOS preparation
retain their previous wire profiles. Module changes between prepare and complete
during a mixed-version rollout require separate qualification.
The durable source history and cleanup remain in place, and FDB still requires
journaling. Direct completion delivery alone does not enable journal-off FDB.
Native data-head completion assembles its acknowledged attribute snapshot only
for visible journal records. Journal-off RADOS, hidden multipart records, and
nonvisible no-op records retain native completion without that map construction.
When the head write generates its PG-version xattr, the snapshot takes the exact
encoded value from that same write reply. The native CLS method stores the PG's
previous user version; the final head acknowledgement is a different version and
must not be substituted. The opt-in version-2/compatibility-2 request returns
eight bytes and rejects older producers or smaller reply budgets before the
atomic head write commits. Ordinary requests retain version-1 bytes and no
output. Caller-supplied PG attributes are preserved without another lookup.
A missing scalar after a successful head write retains pending publication;
it cannot cancel the committed head. This value does not replace the physical
object epoch used by data-access guards.

Versioned link/unlink request builders borrow their keys, tags, metadata, zone
trace, and optional SALAD outbox while encoding. They use the shared CLS Datum
write bindings without first copying those values into native request records.
The resulting message owns its bytes and preserves the existing native wire
format, timestamp precision, flags, and optional epoch reply. This request-side
change leaves versioned catalog publication and recovery behavior unchanged.

Captured normal OLH link/unlink outcomes retain their original epoch in the
durable source work receipt. Replay returns that epoch without reading current
OLH state or retained event data, including while the event awaits a metadata
join. Only work carrying this result uses native work version 3; other work
retains version 2 bytes. Older receipts without an epoch retain their empty
replay response rather than fabricate a result. Native conditional links and
stale delete-marker unlinks explicitly retain a zero result when they omit
index/FIFO logging; catalog publication remains independent of that outcome.
The opt-in link-7/unlink-5 CLS profiles return an optional epoch followed by
the canonical completion frame, sharing the encoded event when the total
reply budget permits it. The known-result minimum is 25 bytes, including the
epoch prefix. Older missing results remain unknown in this profile. The shared
catalog consumer borrows the frame after a caller-decoded prefix, without
copying it or decoding the epoch again. The enclosing FDB link/unlink owner uses
these profiles and supplies that borrowed frame to catalog delivery. Known epoch
zero suppresses FIFO logging without suppressing catalog delivery. Unknown older
epochs remain usable without a FIFO entry; configured FIFO logging fails closed
rather than invent the original epoch. Direct native index callers keep their
legacy profiles. Journal-off FDB remains unsupported.

Before reading or changing the physical OLH head, the enclosing operation admits
catalog authority and placement once. For FDB, native prepare profile 17 then
accepts captured LINK_OLH, LINK_OLH_DM, and UNLINK_INSTANCE identities with
`require_catalog_reply`. It requires a 25-byte reply budget and assigns durable
source work without a data-instance row or native pending-map entry. This useful
preparation adds one RPC to an FDB head attempt; RADOS keeps its existing path.
Older prepare implementations reject the strict compatibility floor before head
access. The private owner retains the exact source shard, outbox and operation
tag for completion, without resharding the intent into a different partition.
Prepare borrows that already-owned identity while encoding its message.

Each head attempt owns a matching native tag and pending timestamp. FDB generates
them before preparation; RADOS generates them after its head-state read. A known
pre-head failure closes the matching open intent with existing CANCEL before a
new tag can be admitted. Native head precondition failures may retry only after
that cancellation succeeds. String capacity is reused across these retries.
CANCEL preserves epoch zero so a delayed index replay remains a no-op. Timeout
or index failure after a head change retains the physical pending marker and
intent, without cancelling them or blindly submitting another head mutation.
Automatic repair of these uncertain head outcomes remains unfinished.

Prepare returns `-EALREADY` for staged or finished work. The owner resumes the
original index outcome without reading or modifying the physical head again.
A failed replay RPC retains an indeterminate outcome. An acknowledged index
mutation becomes publication-pending before reply decoding or FDB delivery can
fail; those errors cannot permit head cancellation or reexecution, even when
no caller outcome pointer was requested. A final successor metadata join reuses
the native asserted index/head reader with the generation's cached placement.
Already-read source work moves into the common resolver without another lookup;
the native publication or replay supplies the canonical event position. Intermediate
version completion still defers until its OLH link. A raced or incomplete join
retains pending publication, and cancellation and deadlines remain in force.
The later physical-instance deletion carries the native versioned-operation flag;
its no-op capture preserves the OLH owner's prior logical removal. The completion
guard requires both that flag and a native versioned row, and continues to reject
unrecorded changes to ordinary admitted rows.
Versioned attribute completion reads the native logical listing in its existing
index transaction, retains that listing's visibility, and refreshes its metadata
and storage revision with the instance row. Current HEAD receives the acknowledged
metadata; noncurrent versions update only their exact state. If OLH already
unlinked the listing, a late metadata completion does not recreate it or change
current selection. This adds a native listing read and write for these captured
metadata updates, without another gateway RPC; journal-off and newly staged data
writes keep their existing path.
A deferred join replaces its staged exact-state fields with the native index
facts it just read and asserted. Native capture and the joining client share the
same bounded exact-change update, so later metadata writes do not leave the
publication request using an older physical revision than its joined HEAD.
Metadata projection retains the native physical object tag as a read witness.
FDB-bound data reads use that acknowledged tag with native `append_atomic_test()`,
including for torrent metadata. Native SAL prefers this real tag and falls back to
the observed epoch when no tag exists. OLH-only bookkeeping can advance the physical epoch without
changing the logical data generation. A changed tag still rejects the cached
view; first conversion and bootstrap retain their separate admission constraints.
The read session stays lazy, and metadata-only HEAD does not construct one.
Older projections without the tag keep the epoch fence; null versions whose
physical epoch already advanced need a refreshed projection or a subsequent native write.
Attribute writes retain the same native tag guard, including after a successful
continuation; older tagless whole-head snapshots use their acknowledged epoch.
Projection also retains the acknowledged physical head size. Flat, non-null
attribute writes use that geometry and the native guard without rereading the
manifest; multipart, striped, and null-version layouts retain their native read.

Source publication profile 2 returns its native outcome in 51 bytes: partition
counters, work and event positions, attempt count, and replay status. The single
publication RPC uses the request's yield context and fits the default 64-byte
write-reply limit. Native assertions still validate the staged event and selected
index state. The client moves its owned work into the resulting transition and
encodes trusted mutation bytes without a validation-only domain conversion.
Legacy profile 1 retains its exact wire format. A rejected profile or insufficient
reply budget can use the existing three-RPC helper after a known atomic failure;
timeouts and other uncertain errors do not trigger that fallback. The compatibility
helper remains synchronous. Invalidated sources do not produce compact healthy
publication results, and independent minimal recovery is still unfinished.
Native work adapters consume the identity strings of owned replies and pages;
borrowed lvalues retain their contents. Receipt lookup, repair pages, and legacy
resolution transfer their already-owned fields without another string allocation.

Owned head attempts also skip the unused data-head reference setup at index
submission, for both backends. Direct index/admin callers retain their existing
pool-creation behavior because they do not carry that head-initialization proof.

When an ordinary S3 PutObject, DeleteObject, CopyObject, or multipart route is
enabled against the exact RADOS driver, request policy construction resolves
and retains the native destination-bucket record once. Admitted ordinary
PutObject, DeleteObject, CopyObject, ListMultipartUploads, ListParts,
multipart-initiation, UploadPart,
multipart-completion and multipart-abort requests consume that destination
record directly without constructing a SAL Bucket or Object. Unsupported
request shapes receive a compatibility Bucket hydrated from the same record
and perform no second destination-bucket read. PutObject and CopyObject quota admission consume the native record
and call the RADOS quota service directly. PutObject's decision to add
replication status asks the native bucket controller only whether the bucket
exports this object; the internal sync-policy handler does not escape the
attachment. Filter drivers and requests outside their selected route retain
their original SAL behavior.

ListMultipartUploads reads the hidden multipart namespace through the native
bucket index reader, filters part rows, and owns a flat page of key, upload-id,
owner and initiation-time fields. It constructs no SAL upload handles or marker
objects. Native and compatibility pages use one response renderer and advance
past common-prefix-only pages. Prefix/delimiter, key/upload-id markers, URL
encoding and bucket resource-tag IAM retain the native bucket observation.
This route shares the existing ordinary multipart admission limits; it does not
close multisite forms, coroutine-free completion/abort, Vault bucket keys, or
catalog-bound projected writes. Encoded replies use the shared URL renderer for
keys, prefixes, delimiters and key markers, and include EncodingType. One shared
native upload reader serves SALAD and the RADOS compatibility adapter. Key-only
requests seek from the logical key and apply an exclusive filtered-name bound
before counting uploads or grouping prefixes. The bound is borrowed for the
native call; the returned continuation remains a physical index cursor.
Logical key/same-key initiation ordering and complete logical pagination remain
protocol obligations; physical metadata ordering does not establish them. The
existing index may scan rejected same-key rows before finding an eligible result;
this correction does not claim bounded work independent of those rows.

ListParts derives the negotiated checksum algorithm and type from the already-read
upload information, alongside destination storage class. Upload negotiation is
one optional owned specification; individual parts retain their digest values.
The RADOS compatibility path uses the same body authority. Older checksum-bearing
upload bodies imply composite checksums; invalid stored algorithm numbers reject
before descriptor lookup. This adds no metadata read or durable wire field.

Multipart initiation, ListParts, completion and abort populate IAM conditions
from one native destination-object tag observation. This is distinct from the
selected upload metadata and its creation tags. The tag buffer retains ownership
after its read context dies; absent/deleted destinations supply no tag values.
Native read/decode errors are terminal before effects. FDB-authoritative or
FoundationDB-catalog tag policies reject pending a matched native observation.
Compatibility policy behavior stays at the edge. No SAL destination Bucket or
Object is constructed for admitted RADOS tag-policy forms.

Multipart initiation selects compatibility before Vault-managed SSE-S3
bucket-key effects. The admitted native path owns its
bucket/key and prepared ACL, tags, encryption, retention, legal hold, placement,
checksum and trace values through the exclusive MPU metadata write. It retries
only confirmed uncommitted upload-ID collisions; indeterminate errors are final,
and a confirmed commit retains a separate deferred-effect error. MPU metadata
stays outside the ordinary object catalog. Private contracts check the trusted
target boundary, and reflected compile-time checks cover the shared native
mutation-outcome projection used by the older write/copy/delete/MPU adapters.

UploadPart borrows encryption attributes from its retained native upload read
through streaming, and releases that borrow before its session dies. It creates
no ordinary-object version or notification. Unknown publication exceptions retain
potentially referenced stripes before returning an indeterminate result; confirmed
noncommit still cleans unpublished bytes. Reflected compile-time proofs exhaust
the boolean write/part and multipart request-admission domains.

Multipart completion selects compatibility when no coroutine context is
available. The admitted path retains native
target/version/trace values, reserves notifications before publication and captures
final attributes afterward. Replay observes one owned RADOS metadata snapshot,
preserves the selected version and keeps I/O failures final. Preparation has no
post-admission decline path. This retires the last multipart target feature payload
without changing the native completion engine or its multi-object semantics.

CopyObject freezes local native eligibility before authorization, notification
reservation or journal effects. Unsupported request/zone shapes and Vault-managed
bucket-key effects use compatibility; admitted preparation has no late decline or
feature payload. The native destination owns its key/version and trace, preserves
compression hints in its own context, and captures final destination attributes
for notifications. Native attribute capture replaces the previous snapshot; COPY
ignores request metadata in its notification as well as its stored attributes.
PutObject retains request metadata for reservation until its final attributes
are available. Both routes return the destination VersionId response header.
The transform-resolved logical size feeds notifications and logging, including
CBC/GCM encrypted copies. A scope guard preserves the native zero-copy publication
result through exceptions. An unknown exception is
indeterminate, while a confirmed publication keeps its deferred error. Reflection
exhausts all CopyObject feature states using the same generator as write and
multipart admission proofs, including all 256 copy feature combinations.
The native source owns the bucket values and one context containing its selected
head, attributes and manifest. Policy, transforms, execution, Lua and source
logging use that observation. A copy session borrows its stable state across
source-owner moves; bucket, object, context and backend cannot be supplied
independently. It retains no second source identity or observation. Decryption
constructs its owning source identity only when invoked. Source and destination
authorization and selection remain separate, including for self-copy. Unsupported
shapes choose compatibility before policy or effects, using retained bucket
values without a second source-bucket read.

Private C++26 reflection derives development route option names from the route
enum. Constant evaluation proves that route values are contiguous; runtime
lookup bounds-checks unknown values. Tests exercise every generated option
against Ceph configuration, with no duplicate handwritten route table.
Metadata conversion moves owned native map keys, and SALAD row lookup borrows
encoded key views. Multipart receipts use the bucket/key identity bridge without
constructing temporary native objects; temporary bucket identities move through
that bridge. Durable wire formats and native Ceph map interfaces stay stable.

Multipart abort selects compatibility when no coroutine context is available.
Admitted requests authorize the target
using values, then retain one renewing native metadata lock through cleanup.
Each lock has a distinct cookie; abort and completion metadata deletion assert
that cookie in the same RADOS operation. Known renewal failure stops further
abort cleanup, and only confirmed noncommit permits a revision-conflict retry.
The result has no post-admission decline path; uncertain failures are final.

The durable native outbox retains the input needed after a crash. A later
direct mutation on the same partition catches up its contiguous predecessor,
and the background host follows every centrally selected FDB catalog one
partition per scan. Thus an idle partition converges after restart without
weakening the generation or activation-receipt checks.

Un-enrolled buckets retain the existing asynchronous completion path without
an authority-record read. Native CLS completion remains
the only RADOS source writer: it commits the bucket-index outcome, source work,
and canonical outbox event together rather than maintaining a parallel index.

All current native RADOS catalog-mutation families now carry the same final-sink
generation guard, including versioned OLH, delete, repair, administration, and
reshard paths.
The administrator durably marks a bucket as catalog-enrolled before advancing
its authority away from the initial RADOS state. A compatible RGW therefore
consults that record and fails closed independently of local request-route
settings; un-enrolled buckets keep the zero-read compatibility path.
Enrollment still requires a quiesced, compatible RGW fleet because older RGWs
do not understand this marker.

Catalog enrollment uses bucket flag `0x100`; upstream vector buckets retain
`0x80` and cannot enter ordinary catalog enrollment. Older experimental SALAD
builds used `0x80` for enrollment. Persisted buckets enrolled by those builds
need an explicit offline metadata migration, verified against their authority
records, before using this revision. The flag alone cannot distinguish those
buckets from real vector buckets; automatic reinterpretation would be unsafe.
Ordinary buckets without experimental enrollment need no conversion.

## Experimental Catalog Authority Administration

Status is read-only and does not require quiescence:

```sh
radosgw-admin bucket catalog status --bucket BUCKET
```

Set `rgw_salad_catalog_store` to the desired store, then repeat `advance` with
one new, nonzero transition ID until status reports `stable`:

```sh
radosgw-admin bucket catalog advance --bucket BUCKET \
  --transition-id ID --confirm-fleet-quiesced
```

Each call advances at most one durable protocol state. Repeating the same call
after a lost response is safe. A reversible `copying` or `fenced` transition
can instead be unwound with `bucket catalog abort` and the same options.

`--confirm-fleet-quiesced` is an operator assertion, not an automatic fleet
barrier. Before the first mutating call, stop and drain every compatible RGW
which can access the bucket; keep them stopped through stable completion or
abort, and do not run another catalog or reshard administrator concurrently.
The command itself holds RGW's bucket-reshard lock and a fenced distributed
execution claim. Selecting FoundationDB additionally requires the enabled
native journal and projection host, a reachable cluster, and the same complete
FDB configuration on every RGW which will later serve the bucket.

Resharding is rejected while FoundationDB is authoritative. Return the catalog
to RADOS before changing its bucket-index layout.

When Ceph is configured with `-DWITH_RADOSGW_FDB=ON`, a running FoundationDB
service enables the additional real-backend parity and runtime-ownership tests:

```sh
./bin/unittest_rgw_salad_fdb
./bin/unittest_rgw_salad_fdb_runtime
```

The repository also provides an opt-in milestone checker. It keeps diagnostic
tools out of normal builds and tests while making the deeper checks
reproducible:

```sh
../src/test/rgw/salad/run-rgw-salad-checks.sh --build . --unit
../src/test/rgw/salad/run-rgw-salad-checks.sh --build . --all
```

`--strace` exposes accidental system or backend activity in the operation
tests, and `--heaptrack` records allocation behavior. Use
`--trace-test projection`, for example, to select another SALad test for those
two diagnostics. `--coverage` uses `gcovr` to report existing data from a
coverage-instrumented build; it does not change the build's compiler flags.
`--model` runs the authority model when `SALAD_TLA2TOOLS_JAR` names the official
TLA+ tools jar.

Outputs default to `BUILD/salad-checks`. Add `--fdb` only when a live
FoundationDB service is available. Set
`SALAD_RUNTIME_LIBRARY_PATH=/opt/gcc-latest/lib64` when an experimental GCC's
runtime is not installed in the system library path.

Coverage is deliberately scoped to the SALad test targets. Configure with
`-DSALAD_ENABLE_COVERAGE=ON`, build and run the relevant tests, then pass
`--coverage` to the checker to produce the `gcovr` report. This avoids turning
a focused SALad check into a coverage rebuild of all Ceph libraries.

`unittest_rgw_salad_rgw_bridge` checks the current RGW record-shape bridge. It
does not construct a SAL driver or start RGW.

Foreground source lookups, event recovery, retention advancement, and collection
borrow the request's yield context and use the native coroutine-aware RADOS bridge.
Background callers retain synchronous execution. Published-work lookup requests
the work and event without the staged repair record; repair still reads that record.
The hidden live source-execution test checks actual executor suspension, native
errors, write receipts, and staged-data selection against a disposable cluster:

```sh
SALAD_SOURCE_EXECUTION_CONF=/path/to/test-ceph.conf \
SALAD_SOURCE_EXECUTION_POOL=test.rgw.buckets.index \
  ./bin/unittest_rgw_salad_source_execution '[source-execution]'
```

Enable the supported ordinary S3 request surface as one coherent unit:

```text
rgw_salad_profile = ordinary-s3
```

Use `rgw_salad_profile = direct-s3` to enroll newly created S3 buckets in the
backend-owned unversioned catalog selected by `rgw_salad_catalog_store`. Existing
ordinary buckets keep their format. The bounded profile currently requires Lua to
be disabled, native RADOS authentication, and disabled operation/usage logging:

```text
rgw_salad_profile = direct-s3
rgw_salad_catalog_store = rados
rgw_lua_enable = false
```

For FoundationDB, select `foundationdb` and provide `rgw_salad_fdb_cluster_file`.
Object ACL and tagging reads/writes use the bound catalog and an authorized revision CAS.
Specific ETag mutation conditions also require permission to read the selected object.
Their ACL and object-tag facts are evaluated together, without leaking into enclosing
bucket or subsequent per-key decisions. Direct conditional PUT retains its authorized
catalog revision through publication. Ordinary unversioned native PUT carries the
observed physical head version into the existing atomic writer; versioned writes retain
their native OLH publication protocol. Unconditional mutations require no added read.
Bucket-configuration reads reuse the existing native IAM/ACL and response classes;
these reads do not require the selected object catalog to be available.
Bucket ACL PUT, policy PUT/DELETE, tagging PUT/DELETE, and public-access PUT/DELETE
share the existing S3 parsers, IAM decisions, and response classes. Their native
control owner writes attributes without serializing or replacing the SBv1 instance.
A fresh native entrypoint read fences the retained binding before each write; a
version conflict refreshes that same instance and preserves unrelated attributes.
ACL and policy retries recheck the refreshed bucket public-access restrictions.
Control writes remain available when the selected object catalog is unavailable.
CopyObject retains one source catalog observation and immutable body reference across
source authorization, conditions, and destination publication. RADOS and FDB bindings
can be selected independently for source and destination. Metadata and tag directives
are independent; the destination always receives its newly authorized ACL. Source
permissions use the source bucket's policy, account/public-access settings and object
tags in an independent native context. That context owns the retained owner and scalar
permission facts, without copying a native bucket record or retaining backend handles.
Conditional destination publication retains its authorized revision. Bounded local
copies also bridge ordinary and bound buckets: ordinary sources retain the native
head/manifest reader, and ordinary destinations use the native byte writer. A specific
destination ETag is authorized against the observed head and fenced by its actual
RADOS epoch; an observed absence retains a create-only publication condition.
Ordinary-to-ordinary copy retains its existing route. Unsupported source transforms
and destination notification, logging, versioning, encryption, lock, payer, or quota
effects are declined before mutation.
S3 PUT and COPY share user-metadata projection, so request controls are consumed
without becoming object attributes. Mixed reads discard known historical control
attributes while retaining the canonical ACL and tags. Representation support is
checked after source authorization.
Bucket control and physical bodies currently remain RADOS services for both catalog
bindings; this placement does not require RADOS object-index completion for FDB.
This experimental profile retains the bounded body and feature admission rules in
`NATIVE_INDEX_MUTATION.md`; full S3 activation remains incomplete.

The profile selects every supported route; each route still admits only the
request shapes whose semantics it implements. The default `none` profile
leaves the `rgw_salad_route_*` switches available for development tests and
SAL/SALad differential benchmarks for features still being migrated. Those
switches are ignored once a coherent profile is selected, so they cannot
partially disable it. The completed owner-enumeration and ordinary ordered
RADOS listing paths are independent of these selectors.
Comparing those features with their original SAL implementation requires an
independently pinned predecessor build.

The listing attachment freezes one per-bucket authority binding. A RADOS
binding passes the original listing parameters to native RADOS machinery and
guards the final index operation with that generation. An FDB binding reads
the matching active generation, activation receipt, projection state, and
catalog rows in one libfdb transaction. Both produce the same minimal
canonical result, which writes S3 XML directly without a SAL listing call or
`Formatter`.

Generation-bound RADOS pages use one `bucket_list_guarded` CLS method per shard.
It checks the same durable generation before entering the existing listing body,
within the same object read operation. Legacy callers without a binding retain
`bucket_list`; a generation-bound caller never falls back to it when an older OSD
lacks the guarded method. Page decoding and advance-and-retry outcomes are shared.

The profile includes ordinary local S3 bucket creation. The native attachment
performs the complete RADOS namespace lifecycle: it initializes the bucket
index, publishes the versioned instance and entrypoint metadata, links the
bucket into its owner's directory, and reconciles create/delete races. It also
reads account Public Access Block settings and enforces the owner's bucket
limit without a SAL driver call. System requests, Swift, metadata forwarding,
and ACL grant-header resolution remain on the existing path before any
mutation begins.

The profile also includes ordinary local S3 bucket deletion. An admitted
request checks the exact retained bucket for emptiness, removes its RADOS
namespace, and conditionally removes only that bucket instance from its
owner's directory. Requests which need metadata forwarding, multipart
abortion, lifecycle cleanup, notification cleanup, bucket-logging cleanup, or
external SSE-S3 key cleanup return to the existing path before mutation. A
failure after namespace removal is reported as a committed receipt rather
than inviting a second delete. This preserves the existing RADOS
entrypoint/owner-directory consistency boundary; it does not claim a
cross-object transaction that RADOS does not provide.

Ordinary S3 multi-object delete retains RGW's bounded concurrent dispatcher,
per-object authorization, object-lock checks, notifications, logging, and
streamed result, but each admitted member loads and mutates through the same
native, receipt-aware RADOS deletion engine as DeleteObject. Members remain
independent operations; the route does not imply batch atomicity. A member
whose native outcome may have committed never falls back to SAL.

Ordinary ordered RADOS S3 XML ListObjects V1, ListObjects V2, and ListVersions
have an early native request entry for bodyless persisted-local header V2/V4
authentication. It observes native bucket facts and reuses Ceph authentication,
IAM/ACL, account public-access rules, limits, scheduling, counters, and response
mechanisms without constructing a SAL Driver, User, or Bucket. Repeated
admission and native index reading live under `implementation`.
The fourteen selected bucket readers and four object attribute views use this
same entry and request vocabulary. Object views retain a single selected native
observation for ACL/tag authorization and their response, without a SAL Object.

The enclosing request owns one state and authenticated user observation. A late
decline for system or bucket-logging services transfers the verified local user
and any bucket facts into their normal SAL handles, preserving the standard
system-user applier without repeating authentication or metadata reads. Parsing
is retained too. Request-envelope errors complete directly. Native account
attributes are reused for same-account bucket public-access checks.
Enclosing operation and logging quotas reuse the verified native handoff's account record
when it matches the actual owner, while retaining quota enforcement and reads
for other owners and authentication paths. Route token checks borrow substrings from the current
configuration; the catalog session borrows native bucket metadata rather than
retaining a second identity snapshot.
Native user and bucket cache hits move their owned lookup snapshots into outputs;
the cache retains its protected records and existing invalidation behavior.

Owner and object XML share bounded output buffering. Large rows and backend
chunks flush within the buffer target, using Ceph's existing escaping. A failed
owner write preserves its errno and stops both publication and later page reads.
Owner formatter output checks the same body-write result, including JSON.

The default Lua setting is supported: native script storage and update watches
share Ceph's bytecode cache with the SAL Lua adapter. Existing Lua request
metatables receive the native user directly. Native VM path configuration holds
a shared lock against package reload without copying the path. The existing
background compiler reads native script storage directly and borrows its source
only while that source is alive. Reload stops the worker, drains watches, clears
old bindings and bytecode, then binds the replacement before restarting. Pre-request,
post-authorization, and post-request hooks retain their order, abort behavior,
and VM limits. Required enclosing services are selected before any hook runs.
OPA, operations logging, and usage logging remain separate effects. Other
authentication, Origin handling, system actors, bucket
logging, configured read redirects, website, cache, explicit-shard, unordered,
non-XML, and V2-version requests retain their enclosing services or modes.
Requests using those services still select native ordinary RADOS enumeration
where supported. Filtered providers retain their own dispatch. An admitted
native failure never falls back to SAL.

Internal and other-mode RADOS callers retain `Bucket::list` as a compatibility
entry into the same native index reader, preserving complete records,
predicates, namespaces, ordering, cursor mutation, and partial-error output.
Other providers and unrelated SAL features remain available.

S3 GetBucketVersioning is mandatory and owned entirely by
`attachment/s3/get_bucket_versioning`. Its old RGW operation and S3 subclass are
removed. Ordinary bodyless local-header V2/V4 GET enters before SAL preparation,
reuses one bucket observation, and publishes XML or JSON through the existing
Ceph response machinery. Other enclosing requests use the same SALAD operation.
The snapshot conversion is shared with PUT and uses retained `RGWBucketInfo`
values, without a SAL branch or backend-specific read dependency.

PutBucketVersioning is mandatory in `attachment/s3/put_bucket_metadata`.
Its former operation classes, XML wrapper and development switch are removed.
Ordinary local-header V2/V4 PUT enters before SAL preparation, verifies the
complete body with Ceph's authentication completer, and reuses one bucket snapshot.
Other enclosing services use the same owner with their prepared resources.
The core carries versioning state plus
the object-lock/MFA constraints needed by this operation; it does not expose
`RGWBucketInfo` or a SAL bucket. A pure planner
applies the protocol constraints, while the RADOS attachment commits against
the bucket's object version and revalidates after every raced refresh. Master
zone forwarding remains at the RGW request edge. Other configuration mutations
retain their separately selected implementations.

Bucket-level S3 Public Access Block is the second configuration slice. Its
GET is mandatory and owned by `attachment/s3/get_public_access_block`, with one
native decode from retained attributes and no attribute-map copy. Its legacy
operation and response wrapper are removed. DELETE is also mandatory, through
`attachment/s3/delete_bucket_metadata`; PUT is mandatory in
`attachment/s3/put_bucket_metadata`. Its old classes and route option are removed.
Both mutations use the existing native RADOS attachment when admitted. The operation
core represents only the four portable flags and optional presence. Ceph
attribute encoding, revision comparison, raced refresh, and retry remain
private to the RADOS attachment. S3 Control account-level configuration is
unchanged.

Bucket tagging is the third configuration slice. Ordinary S3
GetBucketTagging is mandatory and owned by `attachment/s3/get_bucket_tagging`.
It decodes once with Ceph's existing tag codec before response commitment, reusing
the request's tag map when IAM conditions also need it. The native S3 tag formatter
accepts that borrowed map without conversion. Its
old classes, encoded-buffer state, and discarded portable read projection are
removed. DeleteBucketTagging is mandatory in `attachment/s3/delete_bucket_metadata`;
PutBucketTagging is mandatory in `attachment/s3/put_bucket_metadata`, with its old
classes and route option removed. The mutation operation layer carries an owning ordered sequence of
key/value strings, including duplicate keys admitted by existing RGW behavior,
and distinguishes an absent configuration from a present empty tag set. XML
parsing, S3 limits, IAM policy, and response formatting remain at the RGW edge.
The RADOS attachment owns the existing encoding and revision-checked retry.

S3 GetBucketLocation is mandatory and owned entirely by
`attachment/s3/get_bucket_location`; its legacy operation classes and SAL zonegroup
lookup are removed. Ordinary bodyless local-header V2/V4 GET enters before SAL
preparation and reuses the retained bucket and native site/period zonegroups,
including remote-zonegroup queries without redirects. It borrows the API-name or
fallback ID rather than copying a zonegroup or constructing a SAL ZoneGroup.
Other enclosing requests use the same SALAD operation and existing Ceph response helpers.
The existing startup binding supplies POSIX/DBStore's fixed `default` location as
a process-owned native fact, preserving their provider semantics independently of
site configuration. The response borrows that value; it performs no SAL lookup.

Ordinary HeadBucket is mandatory and owned by `attachment/s3/head_bucket`; its
off switch and legacy no-statistics branch are removed. Native requests borrow
the authenticated user observation for owner-only quota headers, without a SAL
User or statistics read. Enclosing authentication services supply their existing
user through the operation's narrow adapter. `implementation/bucket_quota` renders
the shared quota headers for HeadBucket and the statistics response. The nonstandard
`read-stats` form, Swift statistics, and librgw retain their statistics operation.

S3 GetBucketAcl is mandatory and owned by `attachment/s3/get_bucket_acl`, using
the retained bucket ACL and authorization state without constructing a SAL Bucket.
Bucket handling is removed from the old ACL operation; its S3 GET/HEAD and Swift
bucket factories use SALAD. Swift's empty response is preserved without unused XML
construction. Object ACL handling remains separate. Current-object GetObjectAcl reuses
the authoritative metadata result and its attribute map, including object-tag
IAM conditions, without a SAL object read. Exact-version ACL uses the same
canonical exact-object request and native RADOS metadata source.

GetObjectTagging moves the encoded tag value from that same authoritative
current or exact metadata result into RGW's established S3 response. It
performs no second attribute read or map copy.

The same route serves ordinary S3 PutObjectTagging,
PutObjectLegalHold, PutObjectRetention and PutObjectAcl.
One native HEAD observation supplies ACL and tag policy, the selected version
and journal inputs. Its move-only object session retains the native context
and atomic comparison tag through the change. The observation's attributes
move back into that context before RADOS updates the head and catalog through
its existing attribute primitive. Encoded empty tag sets and attribute removal
remain distinct. Current, explicit and null versions use this path; conflicts
and mutation errors are final. Heads without a real comparison tag
select compatibility before any mutation. For an FDB-authoritative current object,
permission checks use the catalog projection. After authorization and parameter
validation, ordinary uncompressed whole-head objects seed the native writer from
the catalog snapshot and assert its physical object epoch in the write. Complex
layouts, multipart objects and explicit null versions still load the native layout
and attributes under that epoch. Both use the same native writer and catalog
publication. The writer receives an opened physical head reference bound to the
catalog's numeric pool, namespace, object and locator; placement changes cannot
redirect the epoch test to another object. A part-selected FDB session cannot use
its parent's witness for an attribute mutation. Native layout and private attributes
survive delta updates, and the
catalog's accounted size is retained for compressed or encrypted objects.
Missing or changed physical objects fail closed; no compatibility read substitutes
for that witness. A failed mutation consumes its session.
For explicit null versions, private reflection transfers every native state
field to the mutator's physical cache key, preserving the observation and moving
its attributes instead of rereading the head or maintaining a second field list.
Tagging, legal-hold, retention and object ACL updates share the retained metadata
owner, journal and native attribute mutator. Legal hold preserves object-tag IAM conditions,
lock-enabled bucket checks, XML validation and selected-version errors. It
changes only the legal-hold attribute; payload, ACL, tags, retention and version
identity remain intact. Retention checks its observed old mode and date before
the fenced mutation, preserving governance/compliance, shortening, future-date
and bypass rules without copying or rereading attributes. Object ACL updates
resolve user/account owners and canonical/email grantees through native RADOS
identity capabilities. XML and header parsing share their existing validation
with compatibility callers. Owner equivalence, grant limits, public-access and
ownership controls remain at the request edge. A rejected atomic generation
returns OperationAborted instead of reporting an unapplied ACL as successful.
Bucket ACL writes still use compatibility. Explicit-version FDB metadata requests
retain their existing unsupported boundary.

S3 GetBucketPolicyStatus projects the public-policy result from the IAM policy
and bucket ACL already retained for authorization. Ordinary bodyless bucket GET
`?policyStatus` enters before SAL request preparation, reusing native local header
V2/V4 authentication, one bucket observation, IAM/ACL authorization, Lua, scheduling,
rate admission, and the existing response. XML and JSON formatting use the same
operation. It adds no storage read, policy parser, or response model. The operation
is mandatory and has no development disable switch. SALAD owns the complete
operation in `attachment/s3/bucket_policy_status`: permission evaluation, projection,
and response. The legacy operation and S3 subclass have been removed; the S3
dispatcher constructs SALAD's operation directly. Requests requiring other
enclosing services retain their existing preparation and this same SALAD operation;
mixed subresources defer before native effects to preserve ordinary S3 dispatch.

S3 GetBucketPolicy is mandatory and owned by `attachment/s3/get_bucket_policy`.
Its legacy operation class and `rgw_salad_route_bucket_policy` switch are removed.
Ordinary bodyless local-header V2/V4 requests enter before SAL preparation; other
enclosing requests use the same operation. The response borrows the exact retained
policy bytes through completion, preserving whitespace, the root-owner permission
exception, remove-self-access behavior and administrator repair reads. It performs
no second storage read or attribute-map/policy-bufferlist copy. Policy PUT/DELETE
remain separate, unported operations.

S3 GetBucketEncryption and GetBucketOwnershipControls are mandatory operations in
`attachment/s3/get_bucket_encryption` and `attachment/s3/get_bucket_ownership_controls`.
Their prior operation classes, ObjStore/S3 wrappers, and development disable options
are removed. Ordinary bodyless local-header V2/V4 requests enter before SAL
preparation; required enclosing services use the same SALAD operations. Each decodes
its response once from the authoritative retained attributes, using Ceph's codecs,
IAM actions, missing/corrupt error mappings, and XML/JSON response helpers. Native
bucket-only admission does not decode object ownership for unused object ACL checks.
Neither GET constructs a SAL Bucket, rereads storage, or copies the attribute map.
Their PUT/DELETE operations and shared configuration codecs remain independent.

S3 GetBucketWebsite and GetObjectLockConfiguration are mandatory operations in
`attachment/s3/get_bucket_website` and `attachment/s3/get_bucket_object_lock`.
Their prior operation classes, wrappers, and development disable options are removed.
Ordinary bodyless local-header V2/V4 requests enter before SAL preparation; other
required enclosing services use the same SALAD operations. Both borrow the already
decoded authoritative bucket configuration without another record, attribute-map,
or response-model copy. Existing IAM actions/resource tags, missing flags, bucket
headers, and Ceph rendering are preserved, including their distinct XML namespaces.
The existing `rgw_enable_static_website` API gate remains; when enabled, its GET uses
SALAD. Website content serving and both features' mutations remain separate.

S3 GetBucketLogging is mandatory and owned by `attachment/s3/get_bucket_logging`.
Its old operation and disable option are removed. It decodes the native logging
configuration and optional modification time from the retained authoritative
attribute map, with no second bucket read or portable response model. The reader
and retained PUT/POST operations share only `implementation/bucket_logging`'s
query check. A malformed configuration fails before success output; malformed
optional timestamps do not hide an otherwise readable configuration.
Ordinary bodyless local-header requests enter before SAL preparation when no
configured enclosing logging service is needed. Configured log delivery retains
its existing admission/effects and invokes the same SALAD reader; migrating that
service is a separate responsibility. This reader does not claim pure serving
for requests still requiring those enclosing services.
Native reads on Journal-mode buckets emit no Standard record and stay on the
native request path. The logging mini-module uses Ceph's configuration decoder
to select that case; Standard delivery, configured mutations, and undecodable or
unknown configurations retain their enclosing preparation and error behavior.

S3 DeleteBucketTagging and DeletePublicAccessBlock are mandatory operations in
`attachment/s3/delete_bucket_metadata`. Their old classes, S3 wrapper and execution
bodies are removed. Ordinary bodyless local-header DELETE requests enter before
SAL handles, reuse one bucket observation, and retain native zone writeability,
operation masks, resource-tag IAM, scheduling, Lua, and rate admission. The existing
native writers compare bucket versions and reapply only the selected deletion
after a raced refresh. Missing attributes are idempotent and unrelated attributes
remain intact. Forwarding to the metadata master and the two existing 204 response
forms are retained. Other providers and enclosing services call the same SALAD
owners using their generic raced-write primitives. No SAL interface is added or
retired. PUT uses the same early boundary, retained bucket facts and native writers;
its body helper completes authentication before parsing or forwarding. Prepared
provider updates reapply one field against refreshed attributes, and versioning
rechecks object-lock/MFA constraints after races. Bucket configuration stays
in RADOS even when an object catalog uses FDB.

S3 bucket policy PUT/DELETE, ACL PUT, encryption PUT/DELETE, ownership PUT/DELETE,
website PUT/DELETE, and object-lock PUT share the typed owners in
`attachment/s3/bucket_configuration`. These ordinary local control requests enter
before SAL handles. They retain signature completion before parsing or mutation,
the existing IAM actions and policy-owner exception, public-access restrictions,
metadata-master forwarding, website limits, and object-lock/versioning rules.
Bucket ACL admission reads ownership only for the operation that needs it.
DeleteBucketEncryption now reaches its operation instead of the former early
unsupported-request rejection, and removes both encryption policy and key ID.

The request owns only its selected configuration change. Native persistence
borrows the bucket and attributes already observed by admission, compares their
native revision, and reapplies the change after a raced refresh. It does not copy
the whole attribute map into a separate patch. Ownership enforcement compares the
refreshed ACL, and object-lock enablement checks refreshed versioning. Unrelated
fields survive a retry; a failed native write remains terminal. Ordinary changes
perform no source lifecycle or projection work. Enclosing providers share parsing
and mutation rules through `attachment/sal/bucket_configuration`, retaining their
existing attribute-versus-info persistence methods. Swift's shared bucket ACL
operation remains separate.

The configuration gates exercise authenticated requests without a SAL Driver,
User, Bucket, or Object, plus provider conflict retries and native mutation rules:

```sh
./bin/unittest_rgw_native_request '[bucket-configuration]' --skip-benchmarks
./bin/unittest_rgw_salad_implementation '[bucket-configuration]' --skip-benchmarks
```

S3 DeleteObjectTagging is mandatory in `attachment/s3/delete_object_tagging`;
its former operation and S3 subclass are removed. Admitted bodyless local requests
prepare only the selected attribute facts and the native mutation session, before
SAL User/Bucket/Object creation. Current, exact and null identities, object-tag
IAM and missing-object privacy share the metadata observation. The fenced writer
and Journal preparation live in `implementation/object_mutation`, also used by
tag PUT, ACL, retention, legal hold and restore. A native request needs no SAL
Driver reference; configured delivery retains its enclosing service. The selected
identity is retained for Lua and logs, without a second metadata observation.
Other providers use the same operation and their generic attribute primitives.
An FDB-authoritative current object uses its version-asserted native mutation session;
deletion never substitutes stale RADOS state.

S3 GetBucketReplication is mandatory and owned by `attachment/s3/get_bucket_replication`.
Its prior class chain, owning read projection, and disable option are removed.
Ordinary bodyless local-header V2/V4 requests enter before SAL preparation; required
enclosing services use the same operation. It renders borrowed sync-policy pipes
directly, preserving group/pipe order, optional/filter shapes, native ARN formatting,
and local SiteConfig zone resolution. It builds no copied rule/tag/zone vectors or
response model. The retained PUT parser and DELETE share only the two group IDs
from `implementation/bucket_replication.h`; mutation responsibilities remain separate.

## Library Surface

The caller-facing capture operation advances one named bucket source in
bounded work units. The service opens and durably binds the stable native
epoch; callers reschedule the same name and do not manage shards, cursors, or
an internal phase machine:

```cpp
const operation::metadata_capture_name capture {
  .scope = source_scope,
  .bucket = bucket,
  .name = generation
};
const auto result = captures.advance(capture, cancellation);

if (!result) {
  report_capture_failure(result.error());
  return;
}

if (result->working()) {
  schedule(capture);
  return;
}

if (result->invalidated()) {
  rebuild_from_authority(capture, *result->invalidation_reason());
  return;
}

if (const auto frontier = result->frontier()) {
  consume_verified_frontier(*frontier);
}
```

The name is the replay identity: retrying after a lost response or restart
reopens the same durable work. Cancellation ends only the current bounded
call. A native `ready` result guarantees that canonical baseline rows, asserted
HEAD joins, ordered mutations, repair closure, and final authority agree. Its
frontier gives the exact page counts; read those immutable pages in partition
order before releasing the capture.

`operation/metadata_projection.h` defines projection-schema admission and
canonicalization for the first ordinary S3 list/version-list and simple
current-HEAD slice. It is SAL-independent. Unsupported request or record
shapes fall back; baseline, mutation, verification, and future serving must
all apply this one policy.

`operation/metadata_source_baseline.h` applies that policy to one native index
record. It requests a HEAD only for a projected current normal object, verifies
the exact asserted pool/version against the epoch, and produces projected,
omitted, fallback, or invalid-evidence outcomes without involving SAL types.
`integration/rados_metadata_capture.h` performs the bounded production capture
directly through native RADOS and CLS calls. It shares the lifecycle ledger,
materializes pages atomically with their progress, and never traverses SAL.

`operation/listing.h` is the public object-listing umbrella. It exposes listing
page, plan, and scan machinery without making callers know the current header
split.

`operation/listing.h`, `operation/metadata.h`, and
`operation/bucket_listing_page.h` define the narrow read-source contracts.
Sources may be separate services or one combined service; request code depends
only on the capability it consumes. `operation/read_source.h` contains their
shared backend-cost counters.

`<datum/traversal.h>` handles the separate problem of consuming an
entire fallible, cursor-driven sequence. `for_each_page()` keeps backend I/O
explicit, rejects an unchanged cursor before publishing that page, checks a
`std::stop_token` between pages, and can enforce a page budget without reading
ahead. Completion has no resume state; cancellation, an exhausted budget, and
a visitor-requested stop return the exact next state. With an `expected` reader,
a read failure carries that state and the number of pages already published.
Throwing readers return pages and traversal results directly; their exceptions
propagate through the same traversal loop:

```cpp
auto result = datum::traversal::for_each_page(
  std::string {},
  [&source](const auto& cursor) {
    return source.read_page(cursor);
  },
  [](const auto&, auto& page) {
    return page.complete
      ? std::nullopt
      : std::optional {std::move(page.next_cursor)};
  },
  [](auto page) {
    consume(std::move(page.records));
  }, {
    .cancellation = cancellation,
    .page_limit = 16
  });
```

The traversal is a statically composed algorithm rather than a range whose
iterator conceals I/O. Materialized page contents and listing scans remain
ordinary ranges and compose directly with standard views and algorithms.

The memory KV and non-authoritative FDB listing sources live with their tests in
`src/test/rgw/salad`. The FDB test source reuses the bounded scanning algorithms
in `integration/libfdb_listing.h`; production catalog reads retain authority
validation in their own transaction.

Metadata capabilities return owned records or owning projections. Borrowed
metadata views accept only lvalue records and remain valid for their owner's
lifetime. Consuming projections require `datum::owning_value`: scalar values,
supported owning containers, and recursively checked public aggregates qualify;
references and nested borrowed fields do not. Opaque types require an audited
`ownership_traits` specialization. The same contract covers the native fast path,
without adding an allocation or materializing a canonical record. The native
RADOS source retains its selected object state; authoritative FDB HEAD reads one
inline current-HEAD row under its generation and receipt proof.

### Native FDB Metadata Routes

The narrow current-object S3 HEAD attachment can consume an enrolled bucket's
active FoundationDB catalog generation. Its one FDB transaction validates the
backend-local active generation, matching activation receipt, current-HEAD
capability, projection state and proof, and the selected HEAD row or proved
absence. The process-local binding cache is only a hint; a stale generation is
rejected by that transaction.

The normal warm HEAD read fetches three records together: backend activation
(generation and receipt), projection evidence (state and proof), and HEAD. The
paired records use the private `0x8001` storage envelope; their nested domain
schemas and admission checks remain unchanged. libfdb decodes directly into
owning fields, and normal writes borrow the fields while encoding once.

Foreground mutation publication reads its replay receipt and backend activation
together, then reads the selected projection evidence and partition proof together.
Both groups use serializable reads in the publication transaction. An existing
mutation receipt still requires current authority and a matching partition proof
before foreground success. Committed recovery replay can use its durable receipt
after the generation has been fenced, without reading the current activation.

Readers also accept the earlier split records. Synchronous administrative
transactions promote them atomically, retaining the original read conflicts and
removing the separate receipt or proof only with publication of its replacement.
Read-only request transactions never perform migration. Proofs that fit separately
but exceed FoundationDB's value limit when combined remain external; their readers
fetch the proof in the same transaction. Quarantine without a proof remains valid.
Generation release erases both representations. Older binaries reject the paired
envelope, so a binary downgrade requires compatible state restoration or
reprojection. Existing authority-administration quiescence requirements still apply.

Current-HEAD authority is independent of listing authority. A prepared
generation advertises it only when verification found no unrepresentable HEAD
rows. If the selected store is RADOS, or an FDB listing generation does not
claim current-HEAD authority, the existing native RADOS HEAD path remains
authoritative. Once an FDB receipt does claim it, an unavailable, stale,
corrupt, timed-out, or response-incompatible FDB result fails the request. It
never falls back to possibly stale RADOS metadata.

The process-local catalog binding cache only avoids repeated reads of the
central authority record; it never proves authority. A selected RADOS binding
is checked against the generation stored on the requested object's bucket-index
shard before RGW performs its ordinary native HEAD/OLH resolution. A stale or
unavailable generation fails closed and invalidates that exact cache hint.
Catalog transitions require a quiesced compatible fleet, so the guard and the
following native object read cannot straddle a transition. An FDB binding is
instead validated with its capability and projection evidence in the same FDB
transaction which reads the projected HEAD. An FDB listing generation which
never claimed current-HEAD capability deliberately retains native RADOS HEAD
authority.

Object ACL, tagging, retention and legal-hold GETs (and object ACL HEAD) are
mandatory SALAD operations under `attachment/s3/get_object_metadata`. Their normal
S3 and Swift ACL factories contain only owner selection. Ordinary bodyless local
V2/V4 requests enter before SAL handles, borrow one bucket observation and own one
selected native object observation. Current, explicit and null identities retain
the existing native resolver and authority checks. Missing-name privacy, selected
ACL/tag IAM, object-name limits, delete-marker error headers, Lua facts and native
codecs remain intact. A failed admitted read never falls back into SAL.

The four compile-time specializations keep response state local. ACL needs no
attribute-map owner after its prepared ACL is decoded; other views move only their
selected native attribute or borrow it from an enclosing provider's prepared map. Tag IAM preparation is
reused, including a failed decode, without decoding successful tags twice. Lock
views do not prepare payloads or multipart inventories. Their attribute purpose
does not inherit HEAD's manifest/pending-replication response restrictions or
extended-HTTP-header requirements. These distinctions do not weaken catalog
authority, selected-identity or serialization checks.

Configured logging and other enclosing protocols/authentication retain their
service selection before effects and invoke these same operation owners. Standard
delivery uses the resolved native identity and size; Swift ACL retains its empty
response. Other providers borrow the object attributes their common permission
preparation already loaded; there is no second object read or retired view engine.
The shared bucket/object ACL responder preserves GET/HEAD framing.

`rgw_salad_route_object_metadata` remains independently selectable for unported
siblings such as full HEAD, Attributes, ACL updates and Restore. It cannot disable
the four view owners or the completed tagging, retention and legal-hold mutations.
These PUT owners live in `attachment/s3/put_object_metadata`; their old operation
classes and S3 wrappers are removed. Native requests verify their bounded body,
reuse the selected object observation, and commit through the existing fenced
mutation session. Retention preserves the existing date, governance, compliance
and bypass rules against that same observation. Bucket and object tag PUT share
one Ceph XML decoder with their distinct existing limits. Prepared provider
requests use the same owners and retain generic attribute/journal primitives.
Backend capabilities still differ: FDB current projection
only serves fields it retains, and exact native RADOS reads are distinct from an
FDB exact-metadata capability. No new FDB exact support is implied here.

An FDB-enabled build requires these gates for authoritative HEAD:

```text
rgw_salad_metadata_journal = true
rgw_salad_fdb_metadata_projection = true
rgw_salad_fdb_metadata_authoritative_head = true
rgw_salad_catalog_store = foundationdb
rgw_salad_fdb_metadata_read_timeout_msec = 50
rgw_salad_fdb_cluster_file = /path/to/fdb.cluster
```

The HEAD option is startup-only and default-off. `rgw_salad_catalog_store`
selects the desired migration target; it does not move authority by itself.
The native driver resolves the startup-only journal option after connecting,
including monitor configuration, and reuses that policy for mutations and repairs.
Journal capture remains independent of SALAD request routing; SALAD/RADOS does
not require it.
Use the catalog-authority administration procedure above to enroll a bucket
and advance one durable transition to FoundationDB. Deploy the capable binary
with the HEAD option enabled everywhere before enrollment, and keep the
compatible fleet quiesced for that transition as the administrative interface
requires. Reverse every FDB catalog-authority transition before disabling the
option or the native journal; configuration does not revoke durable authority.

The current projection canonicalizes ordinary physical-layout manifests away
and stores only the response-visible multipart part count. A GetObject or
ObjectParts request binds that authoritative metadata to the exact projected
RADOS pool and object version. One asserted RADOS operation supplies the
physical layout, mutation tags and, for a complete GET, the head bytes; striped
and multipart tails are then read through that frozen layout. Part-number
GetObject and HeadObject requests reuse this session, select the part's physical
manifest and response attributes, and verify its part count against the
authoritative projection before reading bytes. A size, version or part-count
mismatch fails closed rather than mixing FDB metadata with different object
bytes.
Logical/user/SLO manifests and transformed objects remain explicit HEAD-fallback
rows. Existing receipts from before the capability field decode conservatively
without current-HEAD authority.

An empty `rgw_salad_fdb_cluster_file` uses the FoundationDB client default. The
FDB options are startup-only. RGW shares one database handle and one
process-global FDB network between request reads and background projection.
The background worker is stopped and joined before RADOS is finalized; the FDB
network is shut down only after that finalization. Initialization failure is
logged and leaves the independent FDB source unavailable. A build without
`WITH_RADOSGW_FDB` accepts the configuration but logs that the requested source
is unavailable.

FDB-backed metadata is currently enabled only by the standalone RGW process,
which can stop FoundationDB's process-global network after all RGW users have
drained. Embedded `librgw` leaves the optional FDB routes disabled until its
host has an explicit process-runtime ownership API.

The bounded background projection interval is configured separately:

```text
rgw_salad_metadata_projection_interval_msec = 1000
```

The worker scans at most eight durable bucket lifecycles per turn and performs
one generation, partition, or release step for each. It rescans from the start
after every complete pass, so later mutations and newly created lifecycles are
eventually observed. Multiple RGW processes may repeat the same work safely;
durable object versions, exact generation identities, and idempotent backend
operations decide progress.

For an active FDB catalog, each visited source partition advances retention only
through confirmed FDB progress and drains eligible native event pages. Collection
stops when no eligible page remains, after 32 pages, or after a 25 ms budget checked
between native calls. Each page contains at most 128 events. Other capture pins
still bound eligibility; blocked history does not cause an immediate retry loop.
The next scan resumes from durable state, including after a process restart.
The interval and other scan work also affect drain capacity; these bounds are
not a hard timeout for a native call already in progress.

A stable enrolled FDB bucket uses the catalog receipt's generation as its only
ordinary S3 materialization. The same authority observation selects catalog
maintenance and retires any older independent `projection-N` generation through
the existing bounded release protocol. FDB retirement precedes native capture-pin
release; unrelated captures retain their own pins. Later scans do not allocate
another independent projection for that bucket. Unregistered and shadow projection
work continues through the same driver, and native lifecycle changes still retire
its independent generations.

Each complete pass updates `rgw_salad_metadata_projection` performance
counters for bounded-operation results: synchronized, lagging, cleanup,
quarantine, failure, and schema incompatibility. These are operational
observations, not authority evidence. Only the durable backend-local active
generation and matching receipt authorize a catalog read.

The same counter group reports `collection_pages`, `collection_yields`, and
`collection_failures`. A yield records a bounded turn with eligible events still
remaining; it is not an event count or proof that the entire source is drained.

Eligible authority-bound HEAD requests update the fixed-cardinality
`rgw.salad_fdb_head_*` counters. `attempt`, `served`, `fallback`, and `lat`
describe the complete catalog-selection/FDB attempt; the remaining counters
classify a failed attempt by its read failure or final response rejection.
Requests rejected by the cheap shape and configuration guards are not FDB
attempts and do not enter these counters.

The catalog HEAD and generation proof remain header-only.
`libfdb_metadata_runtime.cc` is deliberately a small process-lifetime,
listing, and mutation adapter. It keeps libfdb and zpp implementation headers
out of large RGW request-hook translation units. When it starts the process's
FDB client network, it sets `grv_batch_timeout=0` to avoid delaying sparse fresh
read-version requests for client batching. Transactions still obtain fresh read
versions and retain all authority checks. RGW does not enable FDB's internal
slow-task sampler; the runtime also sets `run_loop_profiling_interval=0` to avoid
its unused per-iteration `SIGPROF` masking. This client policy leaves server
profiling unchanged. GCC 17 uses zpp's C++26
structured-binding-pack path; the compatibility workaround applies only to
GCC 16. Reflection flags and C++26 syntax remain in SALAD's private targets;
the existing Ceph request callers compile as C++23.

Private aggregate wire hooks are checked declarations: reflection verifies
their approved direct member counts without retaining serializer bodies.
The explicit core codecs also check complete, nonduplicated field coverage;
their wire order remains an approved policy. Private borrowed views use
`std::optional<T&>`; capture views reject temporary owners. Internal
contracts enforce proven session bindings; input validation still reports
ordinary request failures. Container and parser simplifications require
measured performance evidence before adoption.

`publish_object_metadata()` is the low-level normalized publication
transaction. An exact request writes its canonical exact-version row. A current
request atomically writes both the exact row and its current pointer. It is
useful for direct source tests, but it is not a convergence protocol: a read
observation is not an ordered mutation and must not publish production state.

### Sealed-Capture Convergence

`operation/metadata_convergence_service.h` is the bounded caller interface for
the production-oriented path. It advances the named native capture, builds and
verifies an isolated FDB generation, rechecks native authority, and only then
publishes an activation witness. Call it again with the same request after a
yield, restart, or lost response:

```cpp
integration::libfdb_metadata_projection_target target {database};
operation::basic_metadata_convergence_service convergence {captures, target};
const operation::metadata_convergence_request request {
  .capture = {
    .scope = source_scope,
    .bucket = bucket,
    .name = generation
  },
  .role = operation::metadata_activation_role::shadow
};

const auto result = convergence.advance(request, cancellation);
if (!result) {
  report(result.error());
  return;
}

if (result->quarantined()) {
  report_verification_failure(*result);
  return;
}

if (!result->active()) {
  schedule(request);
  return;
}

const auto& witness = std::get<operation::metadata_convergence_active>(
  result->state).witness;
observe_shadow(witness);
```

The sealed capture is already the immutable authoritative cut. Verification
rematerializes those pages into an isolated expected FDB keyspace and compares
all three ordered row families as raw bytes. This detects missing, unexpected,
corrupt, partial, and replay-damaged target rows; it does not claim that two
different implementations independently interpreted the schema. Native
authority is checked again before activation. The role is explicit; even an
authoritative structural activation does not authorize serving unless the
request-time read-admission route succeeds.

Progress work units count the known materialization and rematerialization
capture pages. The bounded raw-FDB comparison follows those passes, but its
database page count is not known in advance; keep rescheduling until the state
is active or quarantined even when `remaining_units` has reached zero.

Cleanup is likewise restartable. Keep calling `convergence.release(request)`
until it reports `retired`; target rows and the active selection are removed
before the source retention pins are released.

### Worker Convergence And Read Admission

After a sealed generation is active, one call advances one partition by a
bounded amount. It first reconciles the native retention pin with durable FDB
progress, repairs at most one pending native work item, applies a contiguous
event prefix and its new position in one FDB transaction, and advances native
retention only after that commit is known:

```cpp
worker::basic_metadata_projection_worker projection {captures, target};
const auto generation = projection.advance_generation(request, cancellation);

if (!generation) {
  report(generation.error());
  return;
}

if (generation->quarantined()) {
  schedule_release(request);
  return;
}

const auto *active = std::get_if<operation::metadata_convergence_active>(
  &generation->state);

if (!active) {
  schedule_generation(request);
  return;
}

const auto progress = projection.advance_partition(
  active->witness, partition, cancellation);

if (!progress) {
  report(progress.error());
  return;
}

if (operation::metadata_continuous_status::quarantined == progress->status) {
  schedule_release(request);
  schedule_successor(request.capture);
  return;
}

schedule_partition(request, partition);
```

Each worker call is one bounded, restartable operation. The partition call
derives its continuous request from the activation witness, preventing the
caller from accidentally pairing a generation with another source epoch.
Scheduling and process lifetime remain outside this compile-time-composed
boundary. `release_generation()` performs one bounded cleanup step.

The native lifecycle ledger also owns one small projection inventory. It
allocates a monotonic current generation and remembers superseded generations
until cleanup finishes, without copying capture or FDB progress. The
process-neutral driver composes that inventory with the bounded worker:

```cpp
worker::basic_metadata_projection_driver work {inventory, projection, role};
const auto progress = work.advance(lifecycle, partition_round, catalog_owned, cancellation);

if (!progress) {
  report(progress.error());
  return;
}
```

One call advances one generation, partition, or release. Stable lifecycle
observations allocate or advance an independent generation unless the catalog
owns materialization; other phases retire it. Retirement checks the observed
native phase and operation revision in the inventory commit, so a stale worker
cannot retire work belonging to a changed source. A full release backlog drains
before the current generation is queued. `partition_round` selects one active
partition across repeated calls. The driver retains quarantined and superseded generations until an
active successor exists, and removes a pending release only after
`release_generation()` reports `retired`. Its exact-generation inventory
transitions make replay after a conflict or lost response safe. Source inspection
and retirement are one inventory operation rather than two native reads.

The source and target receive an immutable `validated::continuous_request`;
the target receives a `validated::continuous_update` that binds the returned
batch to that exact request. Backend implementations use `get()`, `request()`,
and `batch()` to inspect those values and do not repeat their complete semantic
validation.

Checked requests may be copied, but cannot be moved or reassigned after
construction. Dependent updates and bounds borrow their request for one
backend call and must not be retained beyond it.

Validated values are only in-process evidence. Serializing `get()` or reading
the value back from RADOS, CLS, or FDB ends that evidence, so decoded data must
cross a checked boundary again.

Crash recovery is the same call again: FDB progress is authoritative for what
committed, while the native retention cursor can only catch up to it. A
`source_pending` status means the source still has an open repair item or a
bounded collection backlog; it does not claim that application progress was
made during that call. Keep scheduling the partition until it reports
`synchronized`. That status covers the sampled bound; the deployment worker
must still revisit the durable source after later mutations and release
quarantined or superseded generations so they cannot pin history forever.

An `outcome_unknown` target failure does not establish whether its update committed.
`may_complete_later` additionally warns that the submitted operation might still
finish. Neither advances source retention or quarantines the generation by itself.
Resume by observing durable target progress and using the same receipts and fencing;
do not infer rollback from a timeout or cancellation. Detailed libfdb failure
diagnostics retain both the original cause and recovery failure. The shared
[libfdb boundary](LIBFDB_BOUNDARY.md) defines the request and administrative mappings.

The active FDB pointer advertises the durable storage schema, and its proof
names the source, projection, and frontier schemas. The current reader accepts
only the exact schema tuple written by the current worker. A version-readable
mismatch returns the distinct `schema_incompatible` result: workers preserve
the unrecognized state and request reads fall back before invoking the
candidate reader. Future layouts must keep the version readable before their
versioned payload is decoded. This implementation deliberately has no
mixed-schema activation window yet. An authoritative rollout must either prove
that every serving RGW accepts the new tuple before activation or add an
explicit tested compatibility set; silent downgrade or best-effort decoding
is forbidden.

An authority-bound HEAD does not resample RADOS lifecycle or partition state.
Mutation preserves the active generation before acknowledgement; the reader
therefore validates the durable receipt and selected row in one FDB snapshot.

The request reader decodes attributes directly into the owning native RGW map.
RADOS and FDB feed that same map to authorization and response consumers without
another attribute conversion. The native metadata field codec also encodes map
keys and fragmented values directly using the existing libfdb codec; its stored
HEAD representation is identical to the producer record. Producer snapshots and
prepared transaction buffers retain the ownership their persistence and replay
contracts require. Receipt decoding likewise consumes native bytes directly while
retaining schema validation and inactive-generation error priority.

```cpp
auto result = integration::libfdb_catalog_head_source {
  database, scope, binding, control
}.read(integration::data_pool_lookup::required, object);

if (!result.result) {
  use_native_head();
  return;
}

use_fdb_head(std::move(*result.result));
```

An empty `result.result` means the selected generation does not claim
current-HEAD authority. It is the only case in which this operation proceeds
to native HEAD; an exception after authority transfers is terminal. Native FDB
HEAD and listing reads preserve backend exceptions and diagnostics. Invalid input
throws `std::invalid_argument`; retry/cancellation/deadline/authority conditions
use `std::system_error` with an inspectable code. The RGW boundary translates
exceptions to request errno results once.

The concrete listing reader accepts the ordinary SALad request and performs
cursor resolution, its bounded scan, and proof admission in one FDB
transaction:

```cpp
const data::object_list_query listing {
  .bucket = bucket,
  .prefix = "photos/",
  .delimiter = "/",
  .limit = 1000
};
const auto result = integration::libfdb_catalog_listing_source {
  database, scope, binding, control
}.read_page(listing);
```

Version listing uses the same `read_page()` operation with `include_versions = true`.
Current and exact rows retain the canonical SALad index order inside the capture,
including descending epoch order for versions. A fallback row or an unresolvable
exact-version cursor fails the operation before any partial page is returned. An
error after FDB authority is selected does not restore native listing authority.

The native source protocol is per bucket instance. Its epoch binds exact
bucket and placement revisions and index membership. Each shard registers an
event-retention pin, scans the live index, closes its work barrier, captures the
contiguous event suffix and proves each required current-HEAD join before the
cut can seal. Physical pool snapshots and global journal sequences are absent.

Native bucket-index mutations publish atomic per-shard events. Versioned writes
stage their selected metadata until OLH chooses the current version and epoch.
`metadata_mutation.h` defines the payload values used by that native producer.
`metadata_source_storage.h` requires bounded row access and guarded atomic
commits; it does not require the earlier snapshot, global checkpoint or replay
interface. `rados_metadata_journal` supplies the native OMAP operations shared
by capture, lifecycle and the background projection host.

Capture, projection, verification, continuous catch-up and release use the same
journal-first source contract. Authority-bound FDB HEAD remains default-off.
An active FDB authority must be migrated back before its startup gate is disabled.
The remaining operational gates include sustained live crash/restart, lag,
handoff, recovery and load testing. Their model and fault coverage does not
replace those operating proofs.

`integration/libfdb_listing.h` supplies the bounded scanning algorithms used by
the authoritative catalog reader. Its shared page consumer stops at the first distinct
result beyond the requested limit; the native scanner skips completed delimiter groups
in encoded keyspace. Dense direct-object regions use bounded windows; long common prefixes
use one-row probes and prefix jumps. Backend differential tests reuse these
algorithms through a non-authoritative source kept entirely in test support. Only
that differential fixture collects candidate records for its independent page reader.

Projected LIST values use the checked read profile in `implementation/listing_codec.h`.
It follows the existing complete wire schema while skipping ownership of content type
and user data, which this response does not publish. The retained fields form a distinct
owning listing observation; it cannot be serialized or reused as complete metadata.
The bounded scan passes that observation directly to the common page consumer, including
version-cursor resolution. Discarded byte spans stay inside decoding while the native
window is alive. Input bounds, complete consumption, variant alternatives, and canonical
boolean bytes are checked before a row reaches the consumer. Stored formats and complete
HEAD metadata retain their existing fields.

`integration/` contains SAL-free native RADOS and FoundationDB machinery.
Existing RGW code meets it through focused `attachment/` adapters. Native
RADOS call-point adapters live under `attachment/rados/`, and provider fallback
adapters which necessarily accept `rgw::sal::*` live under `attachment/sal/`.
Shared owner protocol orchestration and its retained account-metadata operations
live in `attachment/owner_listing.cc`.

S3 account-root `ListBuckets`, Swift, administrative commands, statistics callers,
the web-identity existence probe, and library root readdir use the shared
owner-page operation in `integration/owner_buckets.h`. RADOS and D3N
construction capture native resources before filter wrapping and publish the
reader after successful initialization. A bound native reader is authoritative;
the controls for remaining SALAD features cannot restore SAL owner enumeration.
RADOS's public SAL compatibility entry forwards
to the same native operation instead of implementing a second enumerator.
Other backplanes retain their existing interfaces and implementations.
Requests and page traversals keep their selected capability and formatter;
native read errors remain final.

The native S3 operation uses only owner/tenant, bounds, count, and directory rows;
it does not prepare bucket objects or statistics. Its XML response uses the native
projection; other backplanes retain their formatter. Native Swift account
listing additionally reads account facts through the native user service and
policy names from the site snapshot. The optional owner-user reader is bound
beside the directory reader before filters, staged through reload, and cleared
before storage close. S3 listing never invokes it. These facts are retained through account
headers and response generation without SAL user or zone calls. Forms lacking
those native inputs retain their existing account preparation while still using
the bound native directory. Native account
metadata also requires an ordinary RGW identity and an explicit account target
that agrees with the directory owner, when supplied. Other identity/target forms
retain SAL preparation. Native account rows use the directory owner's tenant;
other account views retain their existing tenant contract. Existing enclosing
authentication, process services, and configured completion hooks remain SAL based
for these inner operation consumers. The independent serving entry below has a
separate, explicit admission contract.

`attachment/request.h` adds native request serving before the first request-time
SAL Driver call. Its first feature is signed S3 service-root GET `ListBuckets`
with no body or frontend prefix, including supported pagination and formatter
parameters. Native resources supply persisted-local credentials, account/group
policies, request identifiers, and rate configuration. Existing signature/time/
payload checks and value-based policy evaluation are reused. A native identity
borrows one owning metadata observation; no SAL User is constructed. Suspension,
operation masks, rate limiting, per-user counters, owner pages, response IO, and
completion use native facts. It is independent of the remaining-feature route
controls. Selection is frozen before this work; native errors
never retry through SAL.

The first serving entry requires local authentication in the configured engine order. It declines
session tokens, system query parameters, CORS Origin, transfer encoding, copy-source headers,
external authentication, other operations, and configurations requiring
OPA, operation logging, or usage logging before admission. Those requests retain
their existing handling; required hooks are never silently skipped. Native
equivalents for these configured contracts remain separate work. A run using
those SAL paths cannot qualify as pure native serving. Other features and
providers continue operating normally.

Lua remains enabled by default and uses the native script component on this
path. Compare the same optional-effect settings on both revisions; the defaults
for the remaining effects are:

```text
rgw_enable_ops_log = false
rgw_enable_usage_log = false
rgw_use_opa_authz = false
```

Debug level 30 records the full serving choice as `serving route=native
feature=list_buckets`, `feature=list_objects`, `feature=bucket_policy_status`,
`feature=get_bucket_versioning`, `feature=get_bucket_location`, `feature=get_bucket_policy`,
`feature=get_bucket_encryption`, `feature=get_bucket_ownership_controls`,
`feature=get_bucket_website`, `feature=get_bucket_object_lock`, `feature=get_bucket_replication`,
`feature=get_bucket_acl`, `feature=get_bucket_tagging`, `feature=get_public_access_block`,
`feature=head_bucket`, or `feature=get_bucket_logging`,
or `serving route=sal`. The older `owner-buckets route=`
message identifies enumeration only and does not establish serving purity.
Record every expected route and outcome; any SAL entry in an expected pure run
invalidates that qualification. Do not select favorable samples by filtering
fallbacks or failures. Native serving does not imply an entirely SAL-free binary
or migration of unrelated background or SAL operations.

Beast uses its process-owned context and the same native random-ID primitive as
the ordinary RADOS driver, avoiding SAL calls before dispatch. Other providers
retain their existing ID operation. Inactive and structurally unsupported routes
are checked before constructing native request state, avoiding duplicate SAL
bootstrap. Startup configuration/resource assembly may still use SAL.

Owner listing orchestration lives in `attachment/owner_listing.cc`; the calling
operation keeps only its entry functions. Debug level 30 records directory
selection as `owner-buckets route=native` or `owner-buckets route=sal` for other
backplanes. A completed feature's removed SAL implementation is not retained for
comparisons: select and record a separate pre-removal SAL revision/artifact.

Realm reload clears the old owner binding after frontend pause, stages retry
attempts privately, and publishes only the accepted driver's handle before
resume. Shutdown clears it after the context pool finishes and before storage
close. Library directory requests now acquire synchronous admission before driver
access and retain it through callbacks and request destruction. Background library
refresh uses the same gate. Pause drains admitted users; stop also rejects and
releases queued entrants. Same-thread callback reentry retains its admitted
generation, and ordinary readers can run concurrently. Component concurrency tests
and production compilation do not establish mounted-library/reload runtime
qualification. Other filesystem, continued-write, and automatic-reload behavior
retain their existing implementations.

Bucket-page backends meet SALad through the narrow
`operation::bucket_listing_page_source` contract. A source supplies
`read_page(request)` and returns `bucket_listing_page` or
`std::expected<bucket_listing_page, ErrorT>`. Object-page sources support the
same choice. Exceptions and result errors retain their backend vocabulary;
the source contract does not impose error wrapping.
`read_bucket_listing_page()` is a constrained function template, so the RADOS
source is called statically with no virtual dispatch, type erasure, registry,
or central backend enumeration. A later authoritative store adds its own
source and is selected at the outer RGW attachment; it does not change the
canonical request, result, response, or listing policy.

The native owner-directory reader and user/account directory resolution live in
`driver/rados/bucket_listing.cc`, compiled with the RADOS backend independently
of optional SALAD routing. They use the typed CLS/Datum protocol and return full
native rows and owning continuation without a SAL result-container overload.
Borrowed and owned CLS records share the native bucket conversion. The owned
path moves name, physical marker and instance strings with C++23 forwarding;
explicit pool names and namespaces use the existing native parser. Persisted
v7/v8 explicit placement survives the projection. Current policy-key records
remain distinct from metadata-derived placement rules. The CLS wire and Datum
protocol are unchanged.
Vector enumeration uses that same native reader with its separate directory
selector. The owning SAL statistics adapter remains in `driver/rados/buckets.cc`.
Truncated CLS pages must advance their cursor, and replies must respect the
requested row bound. Invalid pages return `-EIO` before adding their rows; rows
from earlier successful pages remain owned by the caller. Empty pages with an
advancing cursor remain valid because CLS can skip undecodable stored records.
The first nonempty page reserves its actual row count; subsequent short pages use
normal vector growth. Continuation ownership moves between requests rather than
copying each cursor again. Start and end markers may share the continuation output;
the aliased upper bound is saved before clearing it, while other upper bounds stay
borrowed.

The S3 page is a name/date projection. The native owner-directory reader
`rgwrados::buckets::list` produces full `RGWBucketEnt` rows and an owning
continuation. SALAD's `enrich_owner_buckets` selects cached rows, metadata only,
or live statistics through native bucket services. Metadata-only
enrichment supplies placement and modification time while preserving directory
identity, creation time, and cached counters; it does not read bucket-index stats.
Errors are returned with earlier successful row updates retained. Live enrichment
preserves the native batch service's partial-update/error behavior. The narrow
`integration/owner_bucket_metadata.h` contract and native backend implementation
are available wherever the RADOS owner reader is built. The RADOS SAL wrapper
retains its own cached/live-statistics contract using the native directory reader
and existing bucket controller, including its first-`ENOENT` suppression. SAL is
not required to implement SALAD's metadata-only detail mode. Vector-directory
selection, wire codecs, asynchronous owner statistics, and provider lifetimes stay
separate contracts. Existing Ceph callers invoke the owner-page boundary while
their surrounding statistics, maintenance, authentication, and callback operations
retain their established implementations. Backend interfaces remain available;
owner enumeration does not replace unrelated driver or SALAD capabilities.

Other storage providers retain their existing SAL owner-enumeration implementations
through the compatibility boundary. Their initialization, metadata, and native
listing interfaces remain separate from this RADOS capability replacement.

The served RADOS object-metadata path borrows request-owned `RGWObjState` and
projects directly into the RGW response. Canonical records are materialized
only for persistence, tests, and explicit comparison.

`plumbing/rgw_bridge.h` provides lightweight RGW-row shaping. FDB catalog
listing uses shared bounded scans; native RADOS metadata reads use narrow
observation and projection capabilities.

## Captured RGW Fixture Tests

The listing tests include captured RGW-shaped fixture data. These are still
ordinary unit tests: they replay known RGW responses and do not contact a live
RGW process.

```sh
./bin/unittest_rgw_salad_listing \
  "SALad captured RGW listing fixture matches delimiter pagination"
./bin/unittest_rgw_salad_listing \
  "SALad captured RGW listing fixture matches delimiter variants"
```

## Live RGW Demos

SALad does not currently have Catch2 unit tests that contact live RGW. Live RGW
demos must be built and run explicitly; they are not part of the normal SALad
test binaries or the default CTest path.

Use the wrapper in `src/test/rgw/salad/run-rgw-salad-live.sh` to run a selected
command against a disposable local RGW:

```sh
../src/test/rgw/salad/run-rgw-salad-live.sh -- \
  curl --fail --silent --show-error http://127.0.0.1:8000/
```

Run the wrapper from a Ceph build directory where `../src` points at the source
tree. The build directory must already contain the vstart/RGW runtime binaries,
including `ceph`, `ceph-authtool`, `ceph-conf`, `ceph-mon`, `ceph-osd`,
`radosgw-admin`, and `radosgw`. It also needs the built Python `rados` binding.
The wrapper checks for these dependencies and does not build them.

The wrapper starts RGW with:

```sh
MGR=0 MDS=0 RGW=1 ../src/vstart.sh --debug --new -x --localhost --bluestore
```

Set `RGW_SALAD_VSTART_DEBUG=0` for diagnostic runs that need to control debug
levels through config values such as `debug_rgw=30`; otherwise vstart's
`--debug` mode starts RGW with `--debug-rgw=20`.

It waits for `http://127.0.0.1:8000`, runs the command after `--`, and then
stops the cluster with:

```sh
../src/stop.sh
```

The stop step runs from an exit trap, so it is attempted even if the selected
test command fails.

The smaller Swift `ListBuckets` stats probe remains useful as a requirements
probe for account metadata and cached/live statistics. Bound native RADOS
enumeration is always used, independently of controls for remaining features.
Comparing the removed SAL implementation requires a separately recorded
pre-removal artifact. Directory selection alone does not establish an entirely
SAL-free incoming Swift authentication/process/completion path.

```sh
ninja -C build-gcc16 -j6 cython_rados radosgw-admin radosgw \
  rgw_salad_live_list_buckets_probe

cd build-gcc16
RGW_SALAD_BUCKETS=200 \
RGW_SALAD_BUCKET_LIST_REPEATS=20 \
RGW_SALAD_BUCKET_LIST_WARMUP=5 \
RGW_SALAD_METRICS_FILE=/tmp/salad-live-swift-list-buckets.md \
RGW_SALAD_VSTART_CONFIGS='rgw_swift_need_stats=true;'\
'rgw_user_max_buckets=2000' \
LD_LIBRARY_PATH=/opt/gcc-latest/lib64 \
  ./../src/test/rgw/salad/run-rgw-salad-live.sh -- \
  ./bin/rgw_salad_live_list_buckets_probe
```

The command after `--` does not need to come from the same build directory that
starts RGW. This is useful when one build has RGW/vstart runtime binaries and a
separate SALad build has a selected demo or test binary:

```sh
LD_LIBRARY_PATH=/opt/gcc-latest/lib64 \
  ../src/test/rgw/salad/run-rgw-salad-live.sh -- \
  /tmp/ceph-build-salad/bin/unittest_rgw_salad_listing \
  "SALad captured RGW listing fixture matches delimiter pagination"
```

The default-off DeleteObject route executes the authoritative native RADOS
mutation without a SAL `DeleteOp`. Its typed result distinguishes a known
failure, an indeterminate mutation, and a committed receipt. Only a receipt
authorizes notification and logging. A native commit with unconfirmed FDB
publication carries `publication_pending` and returns a mutation failure;
optional effects after confirmed publication remain on the committed receipt.
Recovery retains the native result without repeating a delete-marker mutation.
Requests requiring the multisite data-change log remain on SAL until
that log has durable post-commit recovery. Exercise the differential gate with:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_delete_object.py
```

The bucket-versioning gate checks mandatory native GET and PUT,
including initial, enabled, suspended, missing-bucket, object-lock, and concurrent
updates:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_bucket_versioning.py
```

The CreateBucket differential checks user and account-root creation,
same-owner retries, conflicting owners, bucket-limit enforcement,
owner-directory visibility, object-lock and ownership-control attributes, and
concurrent creation with identical and incompatible parameters:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_bucket_create.py
```

The DeleteBucket differential checks empty, missing, non-empty, pending
multipart, lifecycle, user/account-owner, concurrent delete, and recreation
behavior:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_bucket_delete.py
```

The public-access-block gate compares absent, PUT/GET, DELETE, missing-bucket,
enforcement, and concurrent-update behavior:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_bucket_public_access.py
```

The bucket-information gate checks mandatory native HeadBucket and GetBucketLocation,
including missing/unauthorized buckets and the separate `read-stats` extension:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_bucket_info.py
```

The bucket-tag gate additionally compares empty and duplicate-key tag sets and
tag-conditioned authorization:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_bucket_tags.py
```

The object-tagging gate compares tagged and untagged current objects, an
explicit-version request, missing and delete-marker objects, and unauthorized
access. It also checks current, explicit and null-version tag replacement and
removal, encoded empty sets, repeated deletes, invalid tags, missing-key privacy,
bucket/object tag policy conditions, unchanged payloads and journal records.
The native session unit injects storage errors and unwinds while checking the
retained version, attributes and atomic generation:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_object_tags.py
```

The object-lock metadata gate compares current and exact-version retention and
legal-hold state, absent attributes, buckets without object lock, missing
objects and versions, and unauthorized access. The handled path reuses the
authoritative object metadata and retained native bucket record; it performs
no second object read or attribute-map copy:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_object_lock_metadata.py
```

The legal-hold mutation gate compares SAL, the object-metadata route and the
ordinary-s3 profile, and observes native request admission in diagnostics. It
checks ON/OFF and repeated updates, current/old/null versions, missing-object
privacy, unlocked buckets, malformed XML and invalid status, object-tag policy,
unchanged payload/ACL/tags/retention/version count, and selected-version journal
records. The native session unit checks retained state and terminal storage
errors and unwinds for ACL, tag, legal-hold and retention attributes:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_object_legal_hold.py
```

The retention mutation gate uses the same three profiles and native admission
proof. It checks current/old/null identity, retained payload/ACL/tags/legal hold,
governance extension and shortening, both bypass header and IAM permission,
compliance extension and forbidden shortening/downgrade, mode changes, invalid
XML/mode/date, object-tag policy, missing-object privacy and versioned journal
records. These preserve Ceph's current retention rules:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_object_retention.py
```

The object ACL mutation gate compares the same three profiles. It checks native
admission for canned, email-header and account-owner XML forms; current/exact/null
versions; canonical/email/account grants; user/account owner equivalence; tag IAM;
public-access and ownership controls; grant limits and malformed requests;
missing-object privacy; preserved payload/tags/lock/version state; and selected-
version journal records. Bucket setup writes do not prove native bucket ACL writes.

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_object_acl.py
```

The object-attributes gate natively serves current and exact-version ETag,
object-size, storage-class and checksum requests from authoritative SALAD
metadata. Projection schema 5 retains the exact durable checksum attribute and
derived multipart part count, admits native category-none delete markers, and
canonicalizes them as main-category rows while discarding the physical
manifest blob.
Completed-multipart `ObjectParts` pages are read from the exact RADOS storage
witness selected by the metadata authority. The RADOS route reuses its loaded
manifest; the FDB route asserts the projected head pool and version before
using its layout. Unsupported requests decline before authority selection;
once durable authority is selected, an incompatible backend fails closed
instead of mixing metadata stores. The differential also covers missing
objects and versions, unauthorized access, checksum results and paginated
multipart parts:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_object_attributes.py
```

The bounded GetObject gate covers inline, striped, multipart, GET/HEAD
part-number, ranged, empty, missing and delete-marker objects as well as
cancellation, deadlines and concurrent overwrite. Part-number cases include
both completed parts, a missing part, and the compatible part-one request for
an ordinary object. With `RGW_SALAD_TEST_FDB_AUTHORITY=true`, the same test
advances its disposable bucket to FoundationDB authority and repeats the
supported byte reads against exact RADOS storage witnesses:

```sh
python3 ../src/test/rgw/salad/test_rgw_salad_bounded_get.py
```
