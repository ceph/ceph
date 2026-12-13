# Shared RGW mechanisms

This directory contains implementation helpers reused by SALAD operations.
They use native gateway values and existing Ceph services. They are not part of
SALAD's pure operation or data vocabulary.

The shared gateway vocabulary lives in `ceph::salad::domain::rgw`. Headers
provide `salad::domain::rgw` and `salad::rgw` as short spellings. Include the
relevant header and call it directly:

```cpp
salad::rgw::read_acl(dpp, attrs, owner, policy);
salad::rgw::override_rate_limit(dpp, attrs, limits);
```

Ceph's existing `rgw::IAM` and other native names remain usable alongside
these calls. `domain.h` selects the native namespace once for the implementation;
callers need no global qualification. Existing SALAD components import this
vocabulary through `domain::rgw`. The same binding preserves native lookup in
Datum adapters beneath the shared SALAD root.

- `policy.h` decodes ACLs (access control lists) and public access configuration
  and adds object or resource tags to an IAM (Identity and Access Management)
  environment. Attribute acquisition and the choice of authorization action
  remain with the caller. Missing ACLs use the supplied owner; corrupt ACLs fail.
  It also shares missing-object privacy and bucket/object ACL response framing,
  including HEAD's exact representation length and Swift's empty response.
  `authorize_bucket` prepares only policy-requested bucket resource tags before
  calling Ceph's permission decision. `prepare_bucket_iam_tags` exposes its
  optional decode status so GetBucketTagging can reuse both the parsed tags and
  any error in its response. Neither helper reads storage or creates SAL handles.
  Operation-specific root exceptions, missing-bucket checks, and actions stay at
  their call sites; operations without tag preparation retain that narrower path.
- The native `rgw_permissions.h` entry points evaluate a supplied resource permission
  context without requiring request-state, SAL, or RADOS types at that interface.
  Existing request adapters retain expected-owner checks and delegate account/root,
  cross-account, IAM and ACL decisions to the same implementation. Copy-source
  decisions carry the source bucket and public-access settings independently.
  Policy-condition inspection borrows identity/session policy spans instead of
  constructing optional owning vectors. Native ACL-deferral state retains its
  three-valued representation through request and independent-resource contexts. The
  final `permission_context` owns only the retained owner value and scalar permission
  facts, borrowing environment and identity. Request adapters resolve header/query
  payer precedence and configuration into those facts. Replication retains its bucket
  identity separately for resource names; no context copies `RGWBucketInfo`, requires
  a `CephContext`, or implements a virtual accessor hierarchy. Bounded mixed-format
  copy derives the common policy/metadata view from its retained source provider.
  Only an actual ordinary source or conditional destination owns a RADOS object
  context. Ordinary destinations use the existing native byte writer and retain
  the observed epoch or absence through conditional publication.
- `rgw_s3_metadata.h` supplies the shared mutable user-metadata projection for S3
  PUT/COPY consumers. Request authority stays in its original environment and
  specialized controls, without becoming persistent object attributes.
- `object_metadata.h` prepares object ACL and required IAM tags from one native
  selected observation. The four attribute views retain only their response inputs;
  other native readers and mutations reuse their existing owning metadata/session.
  Selected identity, size and time feed Lua and configured logging without a SAL
  Object. Enclosing providers can lend their already prepared map without copying
  it or issuing another read.
- `bucket_replication.h` names the two S3 policy groups shared by the GET projection
  and the existing PUT/DELETE mapping.
- `bucket_quota.h` renders owner-only user and bucket quota headers from observed
  native values, shared by ordinary HeadBucket and the separate statistics response.
- `rate_limit.h` applies an enabled local policy over supplied defaults. The
  existing limiter retains token accounting, and the caller selects anonymous
  overrides and performs admission. Invalid policy data returns `-EIO`.
- `counters.h` looks up existing counters from user, bucket, and tenant labels.
  The gateway process owns the caches and keys.
- `request_admission.h` authenticates bodyless persisted-local S3 requests using
  Ceph's existing signature and identity machinery. Owner and object listings
  share user/bucket rate admission, including token refunds. The observed user
  must outlive request state because the identity borrows its values.
  Its `retained_account` accessor exposes only verified native handoff facts;
  other authentication paths retain their existing account reads.
- `rados_object_index.h` reads the native index into borrowed caller storage.
  Catalog listing and compatibility consumers share its implementation while
  retaining full records, predicates, namespaces, shards and container capacity.
  Native catalog reads also borrow the request's bucket metadata, allowing
  native reshard refreshes without an intermediate owning bucket copy.
- `xml_output.h` coalesces owner and object listing XML into bounded fragments.
  Appending and Ceph escaping flush before the buffer can grow past its target,
  including within a backend page or a single large value. A throwing sink
  stops publication; destruction does not retry failed output.
- `diagnostics.h` reports an active exception without choosing its error policy.
  `mutation.h` distinguishes committed, uncommitted, and indeterminate outcomes
  and reports deferred effects separately from mutation failure.
- `rados_resources.h` observes bucket configuration, attributes, and modification
  time together. `rados_update.h` reapplies configuration changes after a raced
  conditional write. These retain the existing native integration vocabulary.
- `bucket_configuration.h` owns only the selected attribute, ownership, website,
  or object-lock change and applies it to the latest bucket snapshot. Tagging,
  public-access, and generic attribute writes share its attribute operation.
  `rados_update.h` composes mutation, persistence, and refresh callbacks; its
  ordinary adapter retains the native bucket refresh, while the direct control
  owner pins the SBv1 instance and updates only native attributes. It preserves
  unrelated attributes and checks required ownership/versioning conditions on
  replay. Attribute writers recheck bucket public-access restrictions after a
  conflicted refresh; the existing S3 checks retain account-level restrictions.
  Parsing, authorization, storage I/O, and error response framing stay with their
  existing request and native persistence boundaries.
- `object_metadata_value.h` owns the metadata observation with the same attribute
  map that native RADOS supplies. `object_metadata_codec.h` uses the existing
  libfdb codec to decode directly into that map and encode native fragments without
  an intermediate attribute vector or flattened payload. Stored HEAD bytes and
  the producer model are unchanged. Decoded payload views exist only during
  coding; the result owns exact-size native buffers through completion.
- `listing_codec.h` reads projected listing rows using the approved complete wire
  schemas, discarding unused content-type and user-data bytes without allocating
  their strings. Its owning result contains only listing observations; incomplete
  scratch metadata stays private. Bounded input, complete consumption, and checked
  boolean representations precede publication to the common page consumer.
- `publication.cc` plans atomic direct-catalog admission, object publication, outcomes and
  ownership retirement/collection over the existing index write image. Its C++26 typed
  codec is private; public prepared values and native provider boundaries remain C++23.
  It does not enroll buckets or activate an HTTP request path.
- `payload.cc` implements the distinct typed physical-reference frames and the
  immutable prepared-body snapshot. Its public contract is standard C++23; the
  checked Datum schema and codec remain private C++26. Payload, index, and LIST
  decoding reuse Datum's boolean representation guard while retaining separate
  wire formats and admission rules.

Helpers borrow their inputs for the call. No helper owns a request, service,
cache, scheduler, authentication engine, or replacement policy interpreter.
The existing gateway library targets compile them; they require no extra service
or library archive.

Native authentication retains account attributes alongside account identity and
policies. Bucket admission reuses those attributes when the bucket belongs to
that account; a different owner still requires its own account observation.
Native cache lookup still returns an owned snapshot under its lock. User and
bucket hit paths move that local snapshot into outputs instead of copying it
again. Cache insertion, invalidation, and refresh order remain with Ceph.
Enclosing quota preparation and bucket logging also reuse a verified native
handoff's account quota fields only when its ID matches the actual owner. Quota
enforcement and reads for other owners remain in the existing Ceph service.

The multipart upload-list owner calls the native logical RADOS page engine directly.
`multipart_uploads` adapts only already-prepared enclosing providers, preserving
transparent filter forwarding and non-RADOS raw markers through the generic
inventory operations that abort/cleanup also require. Its operation-specific SAL
virtual is removed; RadosBucket lends a native backend reference instead.
