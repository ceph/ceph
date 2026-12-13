# Backend-owned index mutation

The experimental native index engine gives RADOS and FoundationDB the same unversioned
logical mutation contract. It is a building block for a direct metadata write path. It is
not selected by an S3 profile and does not replace the existing native-index-to-FDB
publication protocol for enrolled buckets. Existing bucket indexes and projection
keyspaces retain their current meaning.

The public C++23 types live in `model/index_mutation.h` and use SALAD's existing
`data::object_listing_fields`, owning byte strings, and standard library values.
`operation/index_mutation.h` contains the pure per-name transition policy;
`operation/index_batch.h` declares the shared batch plan and write image.
`codec/index_mutation.h` exposes bounded owning-value encoding without importing native
RGW types. The implementation compiles the existing checked Datum codec privately in
C++26; its public headers and both provider interfaces remain C++23.

`cls/rgw/cls_rgw_salad_index.h` contains only the RADOS method handles and completion
shape. RADOS converts byte strings to native buffers at that transport edge and performs
one CLS transaction per batch through direct librados operations. FDB uses one public
libfdb transaction owner and directly decodes owning point-read results. Its target and independent test do not link RGW,
librados, CLS, or ceph-common. OpenSSL supplies the common digest implementation.
Neither provider asks the other backend to determine a logical outcome.

## Mutation and replay

A batch contains one nonzero catalog generation, one immutable operation token, and 1–64
distinct-name commands. Each command supplies a logical name, optional expected revision,
and optional replacement value. A replacement holds SALAD ordinary listing fields,
immutable physical locator, and encoded head metadata. An absent replacement deletes the
logical object. The physical payload must already be durably committed and immutable; this
engine does not write or verify payload bytes.

An absent expected revision means unconditional publication. A supplied revision requests
compare-and-publish; zero requires an unallocated name clock. Unconditional PUT therefore
needs no separate HEAD just to discover a revision. A successful fresh mutation increments
each affected name's revision, changes its listing row, and applies its accounting delta
atomically. Deletion retains a tombstone and revision, including across generation
changes. An old expected-zero create cannot resurrect a deleted name. Revision overflow
fails closed.

The batch token is unique within its catalog and generation. It binds the whole ordered
command sequence, including conditions and values. Each successful batch stores one
compact SHA-256 fingerprint receipt in the same transaction as its changes. The receipt
retains positive evidence even after later writes replace all the batch's affected names.
It does not duplicate full head metadata or store one receipt per object in a bulk
operation.

The fingerprint hashes a compact canonical projection of every command field. Opaque
metadata contributes its original length and SHA-256 digest. The same digest drives
metadata change detection, so the bytes are hashed once. Shared borrowed encoding sinks
keep the projection and transport field order aligned; projection size is converted back
to exact wire size for both command and transaction limits. Tests check empty, short and
large metadata boundaries.

Receipt admission checks the generation and command fingerprint before planning fresh
mutations. A matching receipt returns replay success without another revision or
accounting change. Reusing a token for different input is an error. In particular,
retrying an old unconditional A after a later B acknowledges A's original commit and
preserves B. Keeping only the latest name token would allow that retry to republish A and
is insufficient.

A stale generation fails even for a retained receipt. The batch commits all or none: a
revision conflict aborts the entire batch. No implicit splitting weakens that boundary.
The logical reply is one replay boolean in a 7-byte frame. RADOS returns an 11-byte
completion containing the logical reply and a known domain status, within Ceph's default
64-byte write-reply budget. Conditional success has revision `expected + 1`; unconditional
callers can observe the current revision separately. The receipt proves historical commit,
not that the batch is still current.

## Reconciliation and receipt reclamation

`observe_attempt(batch)` validates the same immutable request and returns its retained
receipt when present. A positive result proves that batch committed. Absence means no
retained receipt, and does not establish that an uncertain or possibly pending attempt
never committed. FDB failures preserve libfdb's structured commit knowledge, earlier
uncertainty and recovery causes. RADOS transport failures are reported as a standard
`runtime_error` with a nested cause, requiring reconciliation rather than an assumption of
abort. A positively received domain rejection is a known rejection; a transport error or
damaged reply does not establish abort.

`fence(previous, next)` advances the catalog generation monotonically. Every mutation
reads this fence in its transaction; an old generation cannot publish after the fence
takes effect. Retry input must keep its original generation and token. Refreshing a
generation does not turn an old uncertain operation into a new permitted mutation.

`prune_receipts(before_generation)` clears only generations strictly older than the
supplied bound, which cannot exceed the current generation. It cannot remove
current-generation receipts. The receipt key uses an ordered generation prefix, so
reclamation is one native range clear. A late old request remains fenced after its receipt
has been reclaimed. No elapsed-time assumption permits publication or reclamation.

Callers must retain receipts still needed to resolve outstanding uncertain operations.
Pruning protects publication ordering but does not manufacture historical outcome
knowledge. Generation rotation and an explicit reclamation policy bound receipt history;
this engine does not yet provide an S3 control-plane service that schedules those
operations. Name-clock compaction requires its own qualified generation and
outstanding-attempt policy and is not implemented.

## Storage and accounting

The v6 protocol has a framed generation descriptor, one small control record per allocated
name, an ordered listing row per live name, optional opaque metadata, batch
receipts, and four accounting totals per catalog partition. The control record holds
revision, generation, token, presence, prior sizes, physical identity, metadata length and
its SHA-256 digest. The listing entry is encoded once. There is no second full-head copy
of that entry.

Mutation reads only control records. The shared planner writes opaque metadata only when
its length or digest changes and clears it when it becomes empty or the object is deleted.
Equal metadata therefore causes no metadata write or clear. A head read reconstructs
control, listing and metadata from one native snapshot, checking sizes, metadata presence,
length and digest. These coherence checks do not constitute a full repair or canonical
catalog validator.

The record encoding and key suffixes are shared across providers. Frames and numeric
fields use explicit little-endian encoding. Decoding rejects noncanonical boolean and
optional-presence bytes before constructing boolean values. The RADOS initializer rejects existing native headers and nonempty indexes. FDB encodes catalog
labels as distinct structured segments under `native-index-v6`, so labels cannot overlap
each other or existing catalog keyspaces. New v6 CLS method names and strict frames reject
older servers and protocols. Existing v5 experimental artifacts remain historical inputs;
this interface does not reinterpret their stored rows or receipts.

Only ordinary unversioned Main listing fields are accepted. The value cannot represent
native pending operations, index flags, physical pool epochs, version instances, or
multipart descriptors. Native request adapters must reject unsupported operations before
constructing this contract; other listing categories are rejected by the shared policy.
Commands have a 90,000-byte encoded limit. The conservative 8,000,000-byte transaction
budget includes twice the encoded input, an 8 KiB allowance per command for old control and fixed overhead, repeated
name bytes, read/write key prefixes and accounting key costs. Oversized requests return an
error; external metadata chunks and transparent transaction splitting are not part of this
protocol.

Accounting tracks entry count, physical size, accounted size and 4 KiB-rounded
accounted size. Deltas come from the observed prior state, not from caller-supplied
adjustments. The shared planner aggregates all commands once, skipping unchanged totals.
RADOS reads and writes one packed counter record with the index and receipt. FDB issues at
most four fixed-width numeric atomic adds per batch, avoiding a shared read/write counter
conflict on every object. Counters use native unsigned 64-bit modular arithmetic.
Production overflow and quota admission policy still need qualification before these
counters can serve quota decisions.

The providers' `stats()` methods read all four totals in one native snapshot. Foreground
mutation never calls them. This diagnostic snapshot does not provide transactional quota
admission.

The shared write image is a generator consumed synchronously by each backend. Each row
owns its encoded control/listing bytes or borrows immutable opaque metadata. FDB uses
explicit public libfdb preencoded writes; views remain valid until each native operation
consumes them. Metadata digests use one bounded array and the write/clear plan uses
bitmasks. Owning point-read senders run concurrently and decode on the application
scheduler without staging their bytes in Ceph buffers.

The libfdb sender, deadline checks, and bounded two-worker scheduler are shared with the
existing RGW completion adapter. The new FDB provider's synchronous terminal boundary
uses the native sender's stop environment and has no RGW yield-context parameter. An
S3 attachment that needs coroutine suspension must compose at that edge rather than
putting gateway execution types back into the logical model.

RADOS clients validate and encode transport without computing an unused receipt
fingerprint. CLS performs authoritative preparation. FDB prepares the compact fingerprint
directly and does not construct or retain a full transport buffer.

The existing libfdb transaction owner retains control of retries, commit knowledge and
recovery. With an absolute deadline, the native timeout bounds retries and the separate
retry-count cap is disabled. Without a deadline, the existing nine-retry cap remains. Stop
requests and deadline checks still surround attempts and their continuations; no second
retry engine is introduced.

## S3 integration gates

A production direct-write mode must establish these contracts before replacing the current
publication path:

- Physical references must be explicit in the metadata schema. Logical version
  identity cannot silently double as an immutable payload address.
- Payload publication and orphan collection must share a durable protocol. The
  control record retains the old physical identity so retirement need not read
  the old opaque metadata. This identity is not itself a GC claim or reader pin. A
  collector's claim must conflict with publication; a late publisher cannot
  resurrect a payload after collection.
- Readers that captured an old physical reference need a lifetime or safe retry
  contract across replacement and collection.
- Native S3 conditions must be evaluated by the selected authority in the mutation
  transaction. Numeric compare-and-publish alone is not the complete ETag,
  existence, time, retention or legal-hold condition interface.
- Versioned writes, delete markers, OLH ordering, multipart completion and abort
  need backend-owned decisions.
- Quotas, statistics, lifecycle, multisite, notifications, admin tools and other
  native-index consumers must use the selected authority or be gated.
- Enrollment, generation fencing, crash recovery and reverse migration must
  reconstruct the required native image without silently discarding metadata.

Writing an immutable payload followed by one metadata publish transaction is the preferred
direction. Metadata-only edits can retain the physical reference. Mutable native-head
paths still need durable prewrite discovery and matching pending-writer/revision barriers.
Merely skipping native index completion would lose those recovery requirements.

## Sealed payload foundation

`model/payload.h` and `operation/payload.h` supply standard C++23 physical references,
immutable intents, ownership transitions, creator completions, and collection observations.
They are a separate prerequisite for direct publication; the v6 mutation engine does not
yet persist or transact these records. A field-shape check does not establish native
existence, catalog admission, or permission to collect a body.

Intent and ownership records are separate so a catalog can retain the immutable request
fingerprint while updating a small state. Fresh preparation permits one creation attempt;
finding an existing intent never grants another attempt. Publication requires prior
generation, intent, and receipt admission plus positive native creator completion.
Collection must conflict with publication and protect any current reference to the same
physical location, even if its content fields disagree. A claimed payload remains
uncollectable until the original creator is positively quiescent. Observing bytes or a
missing receipt does not establish that fact.

`integration/rados_payload.h` supplies the physical mechanism without SAL or RGW object
types. It duplicates and normalizes its native pool context into a dedicated namespace.
Its move-only prepared body owns one immutable byte snapshot, computes the content digest
once, and transfers ownership to one exclusive create containing both data and seal.
Moving the snapshot invalidates the source descriptor. Completion versions belong to
their individual operations, including concurrent requests. The native edge accepts an
optional yield context; the pure model and codec do not.

Reads compare the expected seal and fetch the entire bounded body in one native read,
then verify length and content before returning owning bytes. The initial body profile
is limited to 64 KiB; this is an experimental capability limit, not an S3 object limit.
Removal checks identity and a positively committed selected-catalog collection observation
with creator quiescence. Decoding a claim value alone does not confer authority. A native
write whose reply is uncertain retains that uncertainty even when its bytes can be read.
Unknown creators need a qualified fence or retained recovery work; automatic recovery and
streaming-reader lifetime are not supplied by this physical mechanism.

`codec/payload.h` uses distinct typed `SP` version-1 frames, complete-consumption checks,
bounded allocation, and explicit little-endian fields. It does not reinterpret v6 index
frames. Index, LIST, and payload inputs share Datum's `checked_record_input` representation
guard; their schemas, frames, and admission remain separate. Content hashing includes
empty bytes, while the existing empty-metadata fingerprint remains its v6 zero sentinel.

The pure and native payload tests have separate C++23 targets. Native qualification
exercises synchronous and yielding calls, identity mismatches, a lost acknowledgement
after a real create, delayed-creator collection blocking, and concurrent completion
versions. These establish the physical boundary, not an S3 route or an atomic catalog
publication protocol. The selected-backend transaction and HTTP enrollment remain
separate integration work.

## Direct catalog publication

`operation/publication.h` and `rgw_salad_publication` now implement a separate,
single-object direct catalog protocol. Native RADOS and asynchronous libfdb providers
persist its intent, ownership, outcomes, object images and accounting atomically.
The native fresh-bucket enrollment owner and bounded S3 integration are described
below. Bound profiles use this protocol for S3 PUT/DELETE; ordinary buckets retain
their existing request paths.

The initial profile admits full replacement and delete with an optional logical revision
CAS. It supports plain immutable bodies up to 64 KiB and rejects append/restore state,
duplicated content type/user data in L, and size/accounting mismatches. Complete HEAD
attributes remain in M. A revision CAS is an internal race fence, not an implementation
of every S3 conditional header. Unsupported conditions and features need request gates
before effects when this profile is enrolled.

| Step | Selected catalog | Physical storage |
|---|---|---|
| Prepare | Admit G/R; persist immutable I and prepared P | No body operation |
| Create | No metadata retry callback owns native body IO | One exclusive sealed create after a confirmed fresh preparation |
| Publish | Admit G/R, validate I/P and C; atomically update C/L/M, counters, R and new body ownership | Requires a positive creator completion |
| Collect | Atomically protect the current physical address and claim P; retain R | Remove only after a confirmed claim also proves creator quiescence |

G binds one generation and an exclusively assigned physical pool/namespace. I and P are
keyed by physical OID within that scope; retaining them prevents another token or
generation from reusing a collected address. R remains keyed by generation and request
token. I/P and receipt pruning, generation changes, body sharing and discovery of pending
recovery work are not provided by this initial interface. Unknown creators stay retained.
Finding body bytes or waiting longer does not prove their original RPC is quiescent.

The prepared request owns its L/M snapshot and caches the metadata hashes and full
mutation fingerprint before transaction retries. Preparation transmits only the immutable
intent; RADOS publication encodes nested mutation fields directly into one frame. It does
not build a second framed batch or duplicate the large metadata body. The CLS verifies
the full publication fingerprint against the admitted intent. The original v6 engine and
the direct profile use the same object write-image implementation; the v6 wrapper adds
its existing receipt, while the direct transaction adds its own outcome-aware receipt.
Each write-image profile creates one coroutine, with receipt selection made at compile time.

Generation admission precedes receipt interpretation. A matching successful R acknowledges
history before decoding current C or obsolete I/P, and emits no authority writes. A later
overwrite or collection cannot make a historical replay restore the old HEAD. Definite
CAS/revision exhaustion outcomes have durable negative receipts. A late positive creator
completion can update P's quiescence while retaining a cancellation outcome; it returns
that domain result normally so the ownership update commits. Throwing it from the FDB
transaction body would roll the update back.

Claims check receipt/ownership coherence and protect the same physical pool/namespace/OID
even if digest fields disagree. The client receives only compact status/ownership state,
combines it with its supplied immutable intent, and uses it after positive transaction
completion. Claims and publication conflict on C/P. A physical reference still reachable
from C cannot be claimed. Once C proves it unreachable, the claim retires P using its
original creator revision, then claims it in that same transaction. Logical metadata
revisions never replace that creator revision. Overwrite/delete no longer writes the old
P; old persisted retired ownership remains accepted. No shared physical body is admitted
by this single-name, unversioned profile. A future collector must inspect intents and C;
P.phase alone is not a reachability index. Older publishers may leave mismatched ownership
after a new metadata revision; receipt coherence rejects collection rather than removing
unproven bodies, so all publishers/collectors should use the updated ownership rule.

The libfdb provider supplies asynchronous tasks, grouped owned raw results, and native
preencoded/atomic mutations. Empty optional slots issue no dummy GETs. G/R decode before
obsolete rows, and the application scheduler owns decoding and planning. Transaction
uncertainty and cancellation retain the library's structured evidence; production methods
do not use `sync_wait`. The native provider uses one dedicated CLS transaction per metadata
operation in namespace `salad-direct-catalog-v1`, object `catalog/<identity>`. Initialization
uses exclusive creation and cannot adopt an existing empty object. RADOS replies fit its
64-byte write-reply budget. Catalog and payload edges share native context isolation,
yielding execution and per-operation completion handling, without SAL handles.

Snapshot HEAD reads join C/L/M, verify complete metadata coherence and the direct listing
profile, and validate the physical reference against G. Physical GET still checks the
whole bounded body before returning bytes. Selected LIST scans and coherent statistics
are available through the native owner. Statistics are not inferred from the ordinary
indexless layout. Wider statistics consumers and object-attribute mutations still need
integration.
A read racing collection must resolve missing bytes before sending headers; no streaming
reader pin protocol is claimed.

Activation requires fresh bucket binding, including native cluster identity and ownership
of its dedicated namespace, and a format older gateway binaries reject. It also requires
selected metadata authorization/CAS, the actual PUT/GET/HEAD/LIST/DELETE routes, and explicit
gates for consumers that still assume the native bucket index (including empty-bucket
deletion and background lifecycle/collection). An attribute toggle or a new CLS method
alone cannot meet those requirements.

Qualification uses the same persisted protocol cases for both real metadata providers.
It covers overwrite/delete, historical replay after collection, canceled and late creators,
CAS rejection, physical address reuse, and concurrent publication/claim races. RADOS tests
also exercise yielding calls and a lost metadata reply after actual commit. A combined
FDB/RADOS fixture uses real sealed bodies and retains an unknown native creation despite
readable bytes. The pure C++23 suite checks typed frames, HEAD/profile coherence and
physical-address protection. These are development correctness checks, not S3 throughput
or completed HTTP activation evidence.

## Fresh direct bucket enrollment

`model/direct_bucket.h` holds the standard C++23 binding: native cluster FSID,
tenant/name/instance, selected catalog backend, native metadata pool (or `-1` for
FDB), and the generation/physical pool/namespace descriptor. A domain-separated
SHA-256 of its immutable identity and storage selection determines both the catalog
identity and the suffix of `salad-direct-v1/<identity>`. The generation is excluded
from that stable identity. Changing a tenant, name, instance, cluster, backend, or
pool cannot alias another binding's physical namespace. A wire golden is checked
against independently encoded little-endian fields.

The private Datum codec encodes an `SBv1` envelope containing that binding, a native
record kind, and opaque ordinary native bytes. Native bucket information retains
its existing version24/compat4 encoding; entrypoints retain version10/compat8. The
direct owner explicitly qualifies those nested versions, rejects trailing bytes,
and validates the bounded profile. New native fields require qualification before
the profile accepts them. Ordinary bucket and entrypoint decoders reject the outer
envelope, including on gateways without this implementation. No global bucket-info
flag or ordinary encoding changes are needed.

`attachment/rados/direct_bucket.h` supplies a native enrollment owner and typed
lookup. Enrollment requires a single-zone configuration, indexless native layout,
disabled data sync, a nonempty owner, ordinary storage class, and no versioning,
object lock, quota, website, requester-pays, Swift versioning, resharding, index logs,
metadata search, or checksum policy. The instance admits only an optional matching
owner ACL; the entrypoint has no feature attributes. These are native persistence
requirements. An eventual HTTP/admin caller must additionally perform its owner,
bucket-limit, quota and operation-specific admission before calling this owner.

Enrollment checks existing native records before effects, then initializes the
selected G, exclusively writes the bound instance, exclusively publishes the bound
entrypoint, and links the native owner list. Replay uses the same fixed identity,
creation time and bytes; it compares existing records instead of overwriting them.
An existing ordinary instance is rejected even if its decoded metadata is cached.
After an instance or entrypoint exists, replay verifies G with a read-only provider
operation. It cannot silently recreate a missing catalog on a lost or misconfigured
backend. FDB verification uses a snapshot read and no commit.

Lookup reads both envelopes through the native raw SysObj cache, verifies the native
cluster and both bindings, and checks owner/creation-time agreement. It never puts
unwrapped information into the ordinary decoded `binfo_cache`, whose hits bypass
decoding. Native transport reads are bounded; ordinary records are declined before
direct decoding. Unsupported or malformed owned records fail without a native
fallback. Native metadata object addressing is shared with the ordinary bucket
service rather than duplicating its pool/key conventions.

The native link helper now returns entrypoint read errors before owner-directory
writes. Unlink reads and checks entrypoint ownership before removing that directory
entry when it updates the entrypoint. Metadata removal handlers likewise stop on
decode errors. Direct lookup retains its binding alongside native information;
callers must not pass unwrapped information into ordinary native object or bucket
operations that assume native index authority.

Failures after effects retain their fixed resources for reconciliation. An unknown
entrypoint observation retains the owner link; a positively observed withdrawal or
replacement permits the existing instance-conditional unlink. No failure path
deletes a catalog or immutable instance whose publication could have succeeded.
Unpublished resources from a creation race remain retained pending explicit cleanup.
Enrollment alone does not activate HTTP operations or implement existing-bucket
conversion, bucket deletion, background consumers, or unknown-creator recovery.

## Selected native object owner

`attachment/rados/direct_object.h` consumes the durable binding and a native
`librados::Rados` handle. It does not require `RGWRados`, SAL objects, native index
completion, projection state, or an object manifest. The native handle supplies the
local cluster identity and physical transport. FDB HEAD and DELETE operations do
not open a RADOS metadata or physical pool. RADOS metadata uses its selected catalog
pool; bounded physical body reads and creations use the bound data pool directly.

The common publication HEAD decoder can compare G with the expected bucket
descriptor in the same G/C/L/M observation. The selected owner always supplies that
descriptor. It consumes the coherent cell into listing fields, an owned physical
reference and native attributes, releasing encoded M and SP rather than retaining
duplicate object state. Missing objects preserve their revision, including a
tombstone revision; revision zero specifically means never allocated.

M uses an `SMv1` frame around the ordinary native attribute-map encoding, bounded
by the existing maximum catalog value size. Decoding checks framing, complete
consumption, map count, duplicate keys and nonempty NUL-free names. Binary values
are preserved. Decoded bufferlists share an owned allocation independent of the
encoded input. This codec transports attributes; the S3 edge must still construct
and check ACL, IAM, etag and response semantics against the listing fields.

PUT prepares one immutable publication snapshot, obtains selected-catalog creator
admission, attempts one sealed physical creation, and publishes only from its
positive completion. Historical receipts replay without another creation. An
existing pending intent without a positive completion returns indeterminate
`EINPROGRESS`; readable bytes never authorize creation or publication. If publication
fails after a positive creation, the error carries that completion so a caller can
retry publication with identical inputs. It must retain this evidence while
reconciling. No receipt is fabricated for an uncertain native creation.

DELETE requires an explicit observed revision and uses the selected metadata
transaction to remove its live reference. It preserves the tombstone clock. S3 conditional
headers still need their own translation; they are not internal CAS revisions.
The owner does not automatically collect retained or retired bodies, recover an
unknown creator, or pin readers. A GET caller must resolve a body lost to collection
and recheck authorization/conditions on a new HEAD before sending response headers.

The process runtime now lives at `attachment/fdb_metadata_runtime.h`, outside the
SAL attachment, with its own strict C++23 target. Selecting the FoundationDB catalog
allows DB startup with journal, projection and authoritative-head projection all
disabled. Those projection services retain their own eligibility gates. The host
must own the process-global FDB runtime; embedded hosts without that ownership do
not start it. Configuration selects runtime availability; durable bucket bindings
select authority and never fall back to RADOS when FDB is unavailable.

These native operations are an integration boundary, not completed S3 activation.
Actual fresh enrollment CLI/HTTP ownership, request/feature gates, ACL/IAM mapping,
bounded PUT/GET/HEAD/LIST/DELETE routing, selected stats/empty-bucket deletion and
background-consumer qualification remain necessary.

## Dependency qualification

The pure contract test and the FDB provider test have independent CMake targets. They
register with the normal test runner without the generic native test helper, which
otherwise adds librados and ceph-common automatically. The RADOS test alone links
librados and native buffer utilities; it injects a lost acknowledgement after an actual
CLS commit. Neither provider test links RGW.

Qualification covers historical A/B/A replay, changed token inputs, all-or-none batches,
CAS races, generation fences and pruning, revision overflow, accounting deltas, unchanged/
changed/empty/corrupt metadata, concurrent writers, and complete listing-field and binary
metadata round trips. The v6 reply is 7 bytes; the RADOS status/reply completion is
11 bytes, below the existing 64-byte native reply limit.


## Native S3 reads and bounded object mutation

The native request dispatcher recognizes a durable binding before preparing an ordinary
object path. Bound GET/HEAD, PUT, DELETE, HeadBucket, and ordered S3 XML ListObjects v1/v2
use that binding's selected metadata store. Missing runtime availability returns a service
error; it never selects another catalog. Ordinary buckets retain their existing routes.
The object routes require their corresponding `rgw_salad_route_get_object`,
`rgw_salad_route_put_object`, and `rgw_salad_route_delete_object` switches. These switches
permit routing; they do not enroll or convert a bucket.

`rgw_salad_catalog_store` selects the desired store for new explicit enrollments. It does
not change existing bindings. An FDB preference starts the metadata runtime automatically;
`rgw_salad_fdb_runtime=true` can keep existing FDB bindings available with a RADOS preference,
without enabling projection or authoritative projection HEAD. The embedding application
must still own the FDB process runtime. HeadBucket uses the native bucket anchor and bucket
ACL and does not require the object catalog to be available.

Bucket-configuration readers consume the same native bucket facts: location, ACL,
versioning status, policy/status, tagging, public access, encryption, ownership controls,
object lock, logging, replication, and website configuration. They reuse the existing
IAM/ACL checks and response classes without requiring the selected object catalog to be
available. Expected bucket ownership constrains the resource before root/admin permission
shortcuts. Configuration writes remain outside this profile; reading disabled versioning
or absent configuration does not enable those features. Website requests also retain the
existing `rgw_enable_static_website` admission rule.

Object ACL and tagging reads and writes consume a coherent selected C/L/M snapshot and
reuse the existing ACL/IAM, XML parsing and response classes. Desired tags are authenticated
and parsed before IAM evaluation, including both `s3:RequestObjectTag/<key>` and
`s3:RequestObjectTagKeys`; execution reuses that same parsed tag set. PUT, POST and
copy share this request-tag environment helper. Tagged uploads also require the
object-tagging permission before storing a body. Control requests validate a supplied
Content-MD5 before parsing or effects; PUT uses the same digest validator while reusing
its ETag digest. Other checksum modes remain closed for bound object metadata
operations rather than being silently ignored. A write carries the exact
binding, object name and logical revision that supplied authorization. A failed selected
mutation consumes that snapshot; another attempt requires a fresh authorization observation.
Metadata CAS uses
SCv1 tag9, reads only G/R/C serializably, and writes C/M/R. It retains the immutable body
reference and listing row, preserves Last-Modified/ETag and counters, and caches its request
and metadata fingerprints before retries. An intervening overwrite, metadata mutation or
delete causes a durable conflict; replay acknowledges history without restoring old M.
The native metadata result carries either a RADOS session or a selected catalog snapshot,
so selected FDB writes require no native object attribute operation or physical IoCtx.
Retained creator I/P/R records remain tied to physical creation through later metadata
revisions and collection. Versioned and object-lock metadata remain gated.

Object authorization consumes selected M attributes and the canonical S3 policy and response
helpers. PUT authenticates the entire bounded payload and checks Content-MD5 before admitting
an intent. Conditional headers distinguish object presence and ETag from the retained logical
revision, including tombstones. A positive body-creation receipt permits publication retry
with identical inputs; readable bytes never substitute for that receipt. DELETE withdraws the
selected body and preserves the tombstone clock. GET verifies the complete sealed body before
sending headers; a collection race rereads metadata and rechecks authorization and conditions.

`operation/publication_read.h` shares current-row pagination with the existing page consumer,
without requiring version ids or epochs from L. Both metadata providers seek over delimiter
groups and return only the requested response page plus logical lookahead. RADOS reads G and
bounded L windows inside one read-only CLS call, so concurrent mutations cannot change
the view between windows.
FDB retains G and every bounded window in one read-only transaction snapshot. The S3 edge
reuses the existing v1/v2 XML renderer, continuation semantics, and ListBucket authorization.
The direct profile caps a page at 1000 results and the typed native reply at 8 MB.
Version listings remain outside this unversioned direct profile.

Selected statistics validate G in the same observation as the counters. RADOS decodes its
framed A array; FDB groups G with the four raw little-endian atomic counters at A plus the
binary field byte. Both return object count, size, accounted size, and 4 KiB rounded size in
that order. Missing counters mean zero in an initialized catalog; an unavailable or mismatched
catalog cannot be interpreted as an empty bucket.

The working development profile requires `rgw_lua_enable = false`, native RADOS
credential authentication, and disabled operation/usage logging. Lua defaults on in RGW;
its request hooks and body-filter semantics still need qualification on this path. An FDB
catalog preference starts its runtime with the explicit cluster-file setting. Serving old
FDB bindings while preferring RADOS for new buckets requires `rgw_salad_fdb_runtime`.
The private fixture disables background threads for isolation; that is not an additional
profile requirement.

The explicit `direct-s3` profile enrolls fresh S3 CreateBucket requests in the selected
catalog, using native placement, permissions, and owner/account bucket limits. Retrying
creation repairs the same enrollment; existing ordinary buckets are never converted.
Unsupported index, namespace, object-lock, and topology requests fail before enrollment.

DeleteBucket checks ownership and retires G atomically with zero object count and an
empty L range. RADOS performs this in one CLS mutation; FDB reads G, the count, and L
serializably before replacing G with a distinctly typed retired descriptor. All admitted
publishers conflict with that retirement. Owner unlink is instance-conditional and precedes
version-guarded entrypoint removal, preserving a retry anchor until unlink succeeds.
The immutable native instance and catalog remain available for recovery.

Closed catalogs reject fresh work and cannot be reopened by enrollment. A prepared creator
may still finish physical I/O after retirement. Its positive completion records quiescence
and a durable negative receipt without restoring C, L, M, or accounting. An unknown creator
remains ineligible for collection even after a fencing claim. Retained intent and ownership
records permit safe reclamation after a proven positive completion; automatic collection
still requires its own driver.

Bucket ACL PUT, policy PUT/DELETE, tagging PUT/DELETE, and public-access PUT/DELETE
reuse the native S3 parsers, IAM checks, and responses. Their control owner borrows the
observed instance and its native version. It updates only attributes through the native
cache-aware system-object service, leaving the SBv1 data bytes and catalog binding intact.
Attribute removal and assignment share one conditional write; a presence-only policy flag
uses a nonempty encoding because that native service skips empty values.

All attribute families share the same mutation/retry loop. A conflict refreshes the fixed
binding through its own decoder and preserves unrelated attributes. ACL and policy changes
recheck public-access restrictions against each refreshed snapshot. A fresh native entrypoint
read verifies the retained binding, owner, and creation time before every write. Withdrawal
or replacement rejects the prepared request; deletion racing after that check can only leave
attributes on the retained old instance, without restoring an entrypoint, owner link, or G.
No object-catalog operation is needed. Control metadata remains in RADOS for both selected
catalogs and remains writable with the FDB runtime disabled. Other controls that change
bodies or immutable bucket fields remain closed until those effects are implemented.

CopyObject supports all four source/destination combinations between bound RADOS and
FDB catalogs within the same bounded unversioned profile. It retains one source head,
attribute map, and immutable physical reference. Source conditions apply to that exact
representation; a failed body read aborts rather than selecting another source after
authorization. The destination uses the existing scalar writer and publication owner,
including fixed replay identity and positive-creator-completion recovery. No ordinary
RADOS object-index completion is added to an FDB publication.

Source authorization has its own native permission context: source bucket and object
ACLs, bucket policy, bucket/account public-access restrictions, and object tag facts.
Object resource-tag conditions use only that object's tags. Missing-name privacy uses
ListBucket with the source bucket's own tags. Destination ACL, request tag facts, and
PutObject/PutObjectTagging checks stay separate. Specific destination ETag conditions
also require GetObject and retain the observed destination revision through publication.
Native permission state preserves all three bucket-ACL deferral modes; the full-control
mode cannot narrow to the recursive read mode through a boolean conversion. The native
permission context carries owner, requester-pays, ownership mode, access mask, public
access, and request facts directly. It borrows environment/identity, owns the retained
owner, and contains neither a bucket record nor a backend/context handle. Header/query
payer parsing stays in the request adapter; replication owns its resource bucket identity
outside the permission context.

The existing S3 parser and CopyObjectResult renderer provide COPY/REPLACE metadata,
independent COPY/REPLACE tagging, expected-source ownership, source ETag/time conditions,
and self-copy restrictions. The newly authorized destination ACL replaces the source
ACL. The copied bytes determine the new ETag and publication supplies the new mtime.
The same bounded profile bridges ordinary and bound buckets in both directions. An
ordinary source owns its native head/manifest observation and reads under its retained
generation test. A failed read aborts without reselecting the source. An ordinary
destination uses the existing native byte writer; its conditional authorization retains
the real RADOS head epoch, or a create-only condition for an observed absence. Ordinary
layout and generation attributes are filtered from COPY metadata. Unsupported source
transforms and destination notification, logging, encryption, versioning, lock, payer,
and quota effects close before mutation. Both-ordinary requests keep their existing
route. Source versions, streaming/multipart bodies, and other unsupported effects remain
closed.
S3 PUT and COPY use the same user-metadata projection in the ordinary and bound paths.
Known request controls left by older writers are filtered from ordinary source metadata;
canonical ACL and tag encodings remain authoritative. Unsupported representation checks
run after source authorization, preserving private-source error behavior.

This remains a bounded native profile, with 64 KiB immutable bodies. It does not yet provide
full S3 activation: remaining bucket controls, broader SDK/authentication and Lua
effects, multipart/streaming,
enabled quota accounting, and automatic body
collection remain separate work. Unsupported bound operations fail closed rather than
publishing an ordinary index or silently falling back.


## Grouped S3 DeleteObjects

The direct profile admits the established S3 XML envelope, up to 1000 positions, and
uses the existing Quiet and per-key response renderer. Duplicate keys start a new
transaction group so their distinct positions execute in order. Groups contain at most
64 unique names and fit the 100000-byte native frame limit. Malformed envelopes and
supplied checksum failures precede effects; the existing missing-MD5 policy is unchanged.

The common erase planner reads active G, a batch receipt R, and the selected C cells.
It records independent conflict, revision-exhaustion, and corrupt-cell masks, while
committing unrelated successful deletions. Missing objects succeed without advancing a
revision clock. Present objects become tombstones, L/M rows disappear, and the four
accounting deltas are combined. I/P ownership and physical bodies are untouched.

A durable receipt stores the full request fingerprint and exact historical outcome.
Replaying it cannot delete a replacement, rewrite accounting, or restore obsolete rows.
Retired G rejects fresh operations before receipt admission. An uncertain commit retains
its original operation identity; the HTTP consumer never retries it as a fresh delete.

RADOS applies each group in one RdWr CLS operation. FoundationDB uses the native runtime point-batch operation in one managed serializable
transaction and uses native sets, clears, and atomic counters. Standard C++23 records and an immutable prepared owner carry this
contract; the checked codec stays private. Typed SCv1 tags 10/11/12 identify erase
requests, replies, and receipts separately from the earlier scalar protocol.

Unconditional keys need bucket/IAM DeleteObject permission without a HEAD or object ACL
read. Conditional keys and tag-based policy extensions retain a coherent observation and
fence its C revision. Specific ETag comparisons additionally require GetObject permission.
Tag facts are scoped to each synchronous decision. Native request admission uses buffered
payload authentication, and errors before a streamed response finish their own headers.
The common publication suite and both live provider suites cover mixed outcomes, missing
revision limits, historical replay, counters, metadata-edited body reclamation, creator
races, cancellation, and lost acknowledgements.
