# SALad Target Architecture

SALad is intended to replace both SAL's implementation and its broad
architecture. SAL is useful as a requirements inventory and as a temporary
migration boundary; it is not the design specification for SALad.

The standing design question is:

> If SAL had never existed, which services and invariants would RGW need?

SALad must ultimately perform the functions required by RGW, but it has no
obligation to preserve SAL classes, method boundaries, ownership, object
lifetimes, or backend abstractions.

Implementation proceeds through operation-sized vertical slices. New
capabilities require a concrete external, durable, or native-storage obligation;
the target architecture does not justify speculative facilities merely because
a complete SAL replacement would eventually need them.

## Sources Of Obligation

A SALad capability is justified by one or more of:

- externally visible S3, Swift, administrative, or multisite behavior
- durable data formats and supported upgrade paths
- distributed consistency, recovery, and idempotency requirements
- operational requirements such as observability, repair, quota, and lifecycle
- measured performance or scalability needs

The existence of a SAL method is evidence that some work may be required. It
is not evidence that the method, class, or call graph should survive.
Inspect SAL only after identifying an external or durable obligation, and use
it to locate behavior and native storage effects. Discard its decomposition,
control flow, lifetime model, and abstractions before designing the SALad
capability.

## Architecture Rules

1. Core values, operation contracts, keyspaces, and backend contracts must not
   depend on SAL entities. Enforce this structurally: SALAD implementation and
   native backend code live in SALAD-owned source modules and build targets.
   SAL-dependent migration attachment has its own disposable target. Existing
   SAL and RGW implementation files contain only the narrow calls where the
   pipelines meet, not SALAD helpers or policy.
2. Compose cohesive capabilities for an operation instead of introducing a
   universal `Driver`, `Bucket`, or `Object` hierarchy.
3. Keep values separate from protocol policy, execution policy, and backend
   mechanics.
4. Express correctness in native backend terms. Use RADOS transactions,
   versions, snapshots, and CLS operations directly where they provide the
   needed guarantee. Use FoundationDB transactions, conflict ranges, replay
   rules, and other native mechanisms only through libfdb; extend libfdb when
   a reusable FoundationDB primitive is missing instead of calling `fdb_c`
   from SALad.
5. Make distributed workflows explicit durable state machines. Do not hide
   fencing, replay, resharding, retention, or recovery inside object wrappers.
6. Choose composition per capability. Runtime backend selection does not
   require every hot operation to use virtual dispatch or share one broad
   interface.
7. Keep migration adapters narrow, one-way, and disposable. They may translate
   an RGW request or native record into a SALad value, but SALad core must not
   call back through SAL.
8. Express the design meaningfully and efficiently in idiomatic modern C++26.
   Use types, type composition, dependent types and value-parameterized types,
   templates, concepts, reflection/metaprogramming and other
   mechanisms as needed to express capabilities, ownership, relationships,
   invariants, and valid state transitions. Prefer value/view semantics,
   sum/error types, RAII, ranges, and
   compile-time dispatch where they simplify composition or remove work.
   Judge these choices by semantic clarity, reuse, and total complexity and
   compile-time/runtime cost. C++26 is the baseline for new SALad machinery, not
   an optional path beside a duplicated compatibility implementation. GCC 17 is the
   current compiler, and useful standard extensions available there may be
   used without a fallback implementation; validate with current Clang where
   the required feature exists. Current and justified future requirements can
   motivate these mechanisms; each use must provide a concrete design benefit.
   Defer new language Contracts until a specific use demonstrates a material
   benefit over concepts, checked schemas and explicit validation.
   Exceptions are welcome, especially where they simplify code; apply them
   consistently across comparable interfaces and workflows. Keep the exception
   vocabulary small. Use `std::expected`, outcome types, or other mechanisms
   where appropriate, with simple error conditions easy for callers to detect.
   SALAD should be reasonable and user-friendly.
9. Make ownership, borrowing, allocation, and backend round trips visible in
   each hot-path contract. Dynamic dispatch, type erasure, shared ownership,
   and materialization require a specific lifetime or runtime-selection need.


One-to-one mappings from SAL classes or methods are an architectural warning.

## Datum Composition

Datum is the reusable data foundation in `ceph::salad::datum`. SALAD is its RGW
consumer: it composes the data mechanisms with request semantics, native storage
capabilities and durable workflows. Include Datum headers directly and keep its
vocabulary in Datum. Do not recreate a SALAD kernel, generic forwarding headers
or copies of the shared protocols.

| Datum mechanism | SALAD responsibility |
| --- | --- |
| Ordered domains, intervals and segmented keys | RGW identities, keyspaces, version order and cursor policy |
| Typed query composition | Pushdown selection, unresolved requirements, residuals and operation controls |
| Record views, member lenses and ownership checks | Observed native records, audited owner profiles and consuming projections |
| Const values retained after validation | RGW validators, admission rules and authority aliases |
| Explicit schemas, codecs and bounded diagnostics | Approved wire order, time representations, redaction and record enrollment |
| Range acceptance and cursor-driven page traversal | Backend reads, cancellation policy, admitted effects and durable progress |

A listing plan therefore contains a Datum query with SALAD residuals and
controls. A keyspace function returns a Datum encoded key or byte query.
An owning metadata projection satisfies Datum's ownership contract, while the
selected object identity, native comparison fence and authorization remain SALAD
contracts. Durable records enroll their chosen representation through Datum;
decoding never restores admission or a live authority witness.

The generic validated-value carrier belongs to Datum; SALAD supplies its catalog
and convergence predicates. In-memory listing rows use standard ranges algorithms
with a SALAD key projection, keeping sorting and lookup out of a separate facade.

Keep ownership, backing lifetime, immutability, admission and authority distinct.
Likewise, offering a row, accepting it, publishing a response and acknowledging
a storage commit are separate events. Use the narrow Datum protocol that fits
the boundary without wrapping every native record in a canonical object. Native
buffers, storage formats, I/O and execution policy stay in adapters.

The `rgw_salad_request` target carries only request-header visibility for existing
C++23 RGW callers. The private `rgw_salad_core` target composes Datum and propagates
C++26/reflection requirements only to its implementation consumers. Generic
mechanisms are tested with neutral Datum fixtures; SALAD tests their RGW meaning
and native integration.

This composition does not close the remaining modeled request families or
retire their SAL lifecycle dependencies. Their existing completion obligations
remain in force.

## Native Entry Path

Ordinary Swift GET and HEAD reuse the native metadata/data session used by S3.
Swift retains its frontend authorization, headers, conditions, and range handling.
Expiration reads the observed native delete-at attribute; an expired object returns
404 without requiring a SAL object-state projection. Part-number and Torrent query
arguments keep Swift's existing semantics; `uploadId` retains frontend lookup handling.
Internal authentication probes send a normal empty response. Logical manifests and other declined
service forms retain their existing compatibility behavior; successful compatibility
requests do not establish native coverage for those forms.

The implementation target is:

```text
RGW operation attachment
  -> stable SALad request values
  -> operation-specific capability composition
  -> native RADOS/CLS and FoundationDB mechanisms
```

The temporary attachment may live beside current daemon wiring, but the
authoritative SALad entry functions must not accept SAL `Driver`, `Bucket`, or
`Object` types, retain SAL objects, or call through SAL. Conversion ends at the
attachment. Everything after it is independently compilable new plumbing.
The dependency points inward: an attachment may depend on SALAD, while a SALAD
core or native target may not depend on the attachment or SAL. This must be
visible in the source layout and CMake target graph, not merely maintained by
review convention.

Runtime selection may choose a concrete capability composition at an outer
boundary. It must not impose virtual dispatch or a universal backend object on
the operation's hot path. A future feature should enter by adding a cohesive
capability and operation contract, not by enlarging a central driver.

Cloud reads use `rgw::cloud_tier::object_source`: an owned remote identity and a
borrowed connection. Its response borrows the caller's metadata outputs and
typed streaming consumer. Restore and lifecycle probes share target naming,
header decoding, and the read implementation; Restore's native fetch takes no
SAL object, driver callback, or lifecycle upload context. Content lengths are
checked before head publication. Restore retains the local ACL owner and binds
publication to the physical version from the same local metadata read, including
exact versions. A removed or replaced head cannot be recreated by a stale fetch.
Fetch completion, durable request admission, and notification delivery remain
separate acknowledgements.

`rgw::restore::restore_object` binds the native bucket, object context, selected
key, and tier configuration to that fetch. It reuses the context's decoded
manifest instead of requiring another attributes view or manifest decode.
The native operation owns the connection for the call; the SAL object only
projects its inputs at the attachment. Connection and remote-source construction
require neither a SAL object nor a SAL placement or zonegroup interface.

Restore queue values, persisted status/type enums, and attribute projections live
in `rgw_restore_types.h`, independently of SAL interfaces. Production RADOS
workers bind `process_restore_entry` once at service initialization. Entry
processing uses native bucket-instance lookup, the native object context,
borrowed tier configuration, and native notification reservations. The thread and version-1 queue attachment retain compatibility duties.
Opt-in durable admission persists a version-4 request in a separate queue namespace.
It freezes source identity, generation condition, tier policy, days, zone, and the
native raw head location and physical source epoch before Pending. Native operation tags bind admission and
publication to an attempt while retaining unique index transaction tags. The
physical head-version assertion fences publication. A worker can admit a prepared
request after frontend failure without transferring it to a replacement generation.
Activation requires capable native head mutators, quiesced Restore writers, and
drained version-1/version-2/version-3 queues; all four namespaces remain recoverable
with new admission disabled.

Native completion handling saves immutable, per-publication candidate payloads in
a private per-attempt Restore-pool journal before writing the data head. Native
notification codecs own event and destination policy. Backend success or an exact
published-tag observation confirms a candidate. Confirmed delivery no longer needs
the bucket or head, and awaits the actual persistent queue commit or synchronous
endpoint ACK. Delivery errors requeue source work while allowing later entries to proceed; stable
event IDs allow at-least-once replay.
Published data satisfies read-through waiters independently of event delivery.
Version-4 publication also atomically retains an attempt-bound proof on the raw
head. Native reset, deletion, OLH cleanup, and bucket purge preserve these proofs;
metadata projections and copied source attributes do not import them. A head with
only retained proofs is logically absent. Recovery uses the frozen raw location
and proof even after replacement or deletion. Acknowledgement clears private
payloads before version-checked proof removal and receipt reclamation. A bounded
dedicated-worker scan retries cleanup and removes unpublished stale candidates;
the frozen source epoch fences late re-admission. Live-head cleanup uses native
attribute/index publication, preserving the asserted HEAD witness and mtime; a
newer Pending owner defers cleanup. Logically absent heads need no index upsert.
Older version-3 receipts and
ambiguous candidates retain their conservative policy. B7 remains open for the
remaining operation and expiration obligations.

Experimental native multipart layout capture stores ordered completed part numbers,
logical byte sizes, and optional native checksums in a separate versioned attribute
before cloud transition replaces the physical manifest. The native vocabulary in
`rgw_multipart_layout.h` is shared by RADOS and SALAD readers. A selected logical
part retains the parent observation and generation witness; Datum's existing
`byte_extent`, `subextent`, and `clip` compose its relative read range with physical
stripes. Datum core has no upload or persistence policy. Metadata projections keep
the small part count and omit both physical manifests and the potentially large
logical layout. Capture defaults off, requires capable readers, and initially
rejects encrypted or compressed multipart sources. Existing cloud objects without
captured layout retain their previous behavior.

## Current Metadata Source

The native metadata-source core uses the per-bucket journal-first contract in
[`METADATA_SOURCE_FRONTIER.md`](METADATA_SOURCE_FRONTIER.md). Exact native bucket
and placement revisions bind its topology; shard work and event closure plus
asserted HEAD joins establish the frontier. The projection domain and producer
coverage are specified in
[`METADATA_MUTATION_TOPOLOGY_MAP.md`](METADATA_MUTATION_TOPOLOGY_MAP.md).

Capture, lifecycle, producer repair, projection, verification and continuous
catch-up compose narrow capabilities. SAL-facing discovery remains confined to
`attachment/sal/`. Native RADOS and FDB execution compile separately from that
attachment. Current HEAD authority is independent of listing authority and uses
an inline FDB row under the selected generation and receipt proof.

The active source has no physical-pool-snapshot protocol, global journal replay
counter or alternate normalized/denormalized FDB metadata store. Superseded
experimental authority formats are not supported persistence contracts. Their
history is available through version control.

The next design review must establish a common semantic vocabulary across
selection, observation ownership, admission, resource sessions, operation plans,
outcomes and durable transitions. Types and metaprogramming should remove
repeated mechanics while preserving domain policy and backend-native evidence.
Future streaming, positional I/O, loadable providers and background workflows
must exercise these contracts before they spread to more operation families.

Live crash/restart, lag, topology handoff, recovery, resource bounds and sustained
load remain required before authoritative FDB serving is production-ready.
Existing model/fault tests and local performance evidence have narrower scope.
Superior complete-operation performance remains an objective to demonstrate.

## Architectural Fitness Ledger

The architecture should remain capable of accommodating RGW's other required
functions without becoming another universal driver. This high-level ledger is
a fitness check, not the active implementation backlog:

- process assembly, configuration, lifetime, and health
- identity, users, accounts, authorization inputs, and ownership
- bucket metadata, namespace, index, quota, resharding, and placement
- object metadata, byte data, versioning, conditions, and atomic publication
- multipart upload and composition
- caching and invalidation
- notification, audit, usage, and bucket logging
- lifecycle, restore, transition, and tiering
- quota and rate enforcement
- realms, zones, topology, replication, and synchronization
- administrative inspection, repair, migration, and upgrade

Each ledger entry must name its external behavior, durable state, invariants,
failure model, and the smallest capabilities that would implement it before
work on that slice begins. Until then, do not build it speculatively. Compare
with existing SAL behavior only to find omissions, not to define its shape.
