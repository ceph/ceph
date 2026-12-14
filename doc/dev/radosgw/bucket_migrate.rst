=====================================================
Bucket Migration Between Independent Realms (Design)
=====================================================

:Status: Proposal, for discussion
:Tracker: https://tracker.ceph.com/issues/84353

Summary
=======

A new ``radosgw-admin bucket migrate`` command copies one bucket ``B`` (tenant
``T``) from a source realm S to a destination realm D that has **no multisite
relationship** with it. The copy is exact: version IDs, delete markers,
nanosecond mtimes, ETags, ACLs, object lock state and SSE-C ciphertext are
preserved.

- Runs only on D. **No code change or restart on S**, which can be Reef
  18.2.8 or later.
- Copies while S stays in service, then needs a **short write freeze** on S
  (reads stay up) for one final delta pass.
- Reuses the multisite fetch path (``fetch_remote_obj``) with four small,
  opt-in changes to shared code. New logic lives in ``rgw_bucket_migrate.cc``.

Problem
=======

Operators need to move single buckets between clusters that never shared a
realm (consolidation, hardware or release retirement, tenant moves, splitting
large clusters). Existing options fall short:

- **Multisite sync** needs one shared realm and period. two independent realms
  can't be joined, and sync is per zonegroup, not per bucket.
- **S3-level copy** (rclone, ``aws s3 sync``) loses version IDs and order,
  delete markers, exact mtimes, owners, object lock state, multipart ETags and
  SSE-C ciphertext.

RGW already has the pieces: ``fetch_remote_obj`` copies objects with version
ID, mtime and attributes. system-user listings expose ``RgwxMtime`` and
``VersionedEpoch``. metadata import writes foreign bucket metadata. Only
multisite can use them today, because ``fetch_remote_obj`` finds the source
through the shared period. This proposal lets ``radosgw-admin`` on D supply
the source connection itself.

Scope
=====

**In scope:** one bucket per run. versioned, unversioned and suspended
buckets. object lock, SSE-S3/KMS/C, compression, appendable objects. a
multi-zone D (migrated objects replicate like normal writes).

**Out of scope:** high-churn buckets whose change rate approaches the copy
rate (detected and refused). ongoing replication after cutover. creating
users, accounts or IAM entities (only checked). Swift-only features.
indexless buckets.

Requirements
============

IDs are referenced throughout the document.

**Scope and access**

- **S1** One bucket per run, identified by tenant and name.
- **S2** No code change or restart on S. S is used only through its S3 and
  admin REST APIs, as a system user.
- **S3** Runs from D, in ``radosgw-admin``.
- **I1** The owner MUST exist in D with the same ID (and account).
- **I2** Owner access keys MUST match, or the tool reports that clients need
  new credentials.
- **I3** Every ACL grantee, policy principal and object owner MUST exist in
  D. missing ones are reported and stop the run. With
  ``--drop-unresolved-grants`` the tool continues, never stores a grant to a
  missing identity, and reports each drop.
- **I5** The S credential MUST be a system user (needed for O6).

**Bucket metadata**

- **B1** Name, tenant, owner, creation time preserved.
- **B2** S's bucket ID re-checked every pass. a change (delete + recreate)
  stops the run.
- **B3** Versioning, object lock configuration and MFA flag preserved
  exactly.
- **B4** ACL, policy, CORS, tags, default encryption, website, public access
  block, request payment preserved. The freeze statement is never copied.
- **B5** Lifecycle, notifications and logging are held back and applied by
  ``final``, so D neither expires nor notifies on objects being copied.
- **B6** Objects are placed by D's policy, not S's storage class. D's shard
  count equals S's during migration. D may reshard after cutover.
- **B7** Sync policy, replication configuration, ``BUCKET_SUSPENDED`` and
  zonegroup are rewritten for D or dropped.
- **B8** Quotas SHOULD be preserved.
- **B9** Resharding of B, dynamic and live, MUST be blocked on S and D while
  migrating (see Blocking resharding per bucket). A reshard that happens
  anyway MUST be detected before any shard result is used, and MUST stop the
  run.

**Objects**

- **O1** Every version, the null version and every delete marker, with the
  same IDs and ``IsLatest`` order.
- **O2** mtime, ETag (incl. multipart), size, content headers, user metadata,
  tags, ACL, retention and legal hold preserved.
- **O3** Multipart part layout SHOULD be preserved (``?partNumber``,
  per-part checksums).
- **O4** SSE-S3/KMS keys must be available on D. SSE-C copied as ciphertext.
- **O5** Every storage class D's policy can choose MUST exist on D.
- **O6** mtime preserved at nanosecond precision.
- **O7** Objects written to D's index logs, so D's other zones replicate them.
- **O8** S's replication trace and status are not carried over.
- **O9** Pending multipart uploads are not copied. reported before ``final``.

**Process and verification**

- **P1** Bootstrap imports bucket metadata with D's bucket suspended.
- **P2** Fill and delta passes are repeatable while S is in service and catch
  new objects, overwrites, deletes and attribute-only changes, without reading
  any log on S.
- **P3** A failed or ENOENT source listing aborts the pass. it is never an
  empty bucket.
- **P4** Deletes on D only follow a **complete** listing of that shard on S.
- **P5** Resumable from per-shard markers. every operation idempotent.
- **P6** One runner per bucket via an expiring lock. a runner that lost it
  writes nothing more.
- **P7** The freeze makes only this bucket read-only on S. reads keep
  working.
- **P8** Before the final pass, wait out in-flight requests, and make sure
  no S gateway still uses a cached copy of the bucket without the freeze
  policy. This MUST NOT send writes to S.
- **P9** Order: final pass and checks, then held-back config (B5), then lift
  D's suspend flag.
- **P10** Rollback (unfreeze S) is possible until clients are repointed.
  writes on D after that can't be rolled back.
- **P11** Abort removes everything created on D and unfreezes S. resumable.
  refused once D is open to clients.
- **V1-V4** Compare every shard listing (V1), every version's attributes
  modulo the allowed differences (V2), optionally data checksums (V3), and
  bucket metadata (V4).
- **V5** Every failed object is recorded. ``final`` refuses while any remain.

**Non-functional**

- **N1** Listing/fetch concurrency and bandwidth to S are adjustable.
- **N2** Writes stop only for the final pass. reads stay up.
- **N3** Report change rate vs. copy rate. refuse to finish when passes don't
  converge.
- **N4** Progress, ETA, per-pass counts and JSON ``status``.
- **N5** No changes to S beyond the freeze. multisite in either realm
  undisturbed.
- **N6** ≥ 100 M versions and 512 shards, memory bounded by shard count.

Design overview
===============

The tool runs in ``radosgw-admin`` on D. It reads S **only via S3 and admin
REST** as a system user and writes D **directly through RADOS**, reusing the
multisite fetch path.

::

   init -> bootstrap -> fill -> delta* -> freeze -> drain+cache -> final
        -> [operator repoints clients] -> verify -> done

   abort:    from any step before final completes
   unfreeze: from freeze back to delta passes (rollback before cutover)

- **init**: preflight of identities, keys, grantees, KMS keys, storage
  classes, quota, pending uploads, and clock skew (S's ``Date`` header vs.
  D's clock, fixed limit 30 s). Reports every problem at once.
- **bootstrap**: import bucket metadata into D, **suspended**.
- **fill / delta**: bulk copy, then reconcile only shards changed since the
  last pass.
- **freeze**: make S read-only for B, drain, clear the bucket from every S
  gateway's cache (operator).
- **final**: last delta pass until stable, apply held-back config, open D.
- **verify**: full comparison after cutover against the still-frozen S.
  Deleting the source is left to the operator.

Two ideas keep this cheap and safe: change detection from index shard
counters, and per-shard listing.

Bucket stats
============

``radosgw-admin bucket stats``, and its REST form
``GET /admin/bucket?bucket=B&stats=true`` (system user), report a bucket's
instance metadata and index statistics. They read only the bucket instance
and each index shard's omap header, never the entries, so the cost depends
on the shard count, not the object count. The fields the tool uses:

+--------------------------+--------------------------------------------------+
| Field                    | Use                                              |
+==========================+==================================================+
| ``id``, ``marker``       | Bucket identity; checked every pass (B2).        |
+--------------------------+--------------------------------------------------+
| ``num_shards``,          | Index layout; a change means S resharded and     |
| ``index_generation``,    | stops the run (``SOURCE_RESHARDED``).            |
| ``reshard_status``       |                                                  |
+--------------------------+--------------------------------------------------+
| ``ver``                  | Per-shard header counters,                       |
|                          | ``"<shard>#<ver>,..."``; the basis of change     |
|                          | detection below.                                 |
+--------------------------+--------------------------------------------------+
| ``usage``                | Bucket-wide totals per category (``rgw.main``,   |
|                          | ``rgw.multimeta``, ...): object count and size,  |
|                          | used for progress and quota checks.              |
|                          | ``rgw.multimeta`` counts pending multipart       |
|                          | uploads (O9).                                    |
+--------------------------+--------------------------------------------------+
| ``versioning``,          | Cross-checked against the metadata read in       |
| ``object_lock_enabled``, | bootstrap.                                       |
| ``mfa_enabled``,         |                                                  |
| ``owner``                |                                                  |
+--------------------------+--------------------------------------------------+

``master_ver`` and ``max_marker`` relate to the bucket index log and are not
used.

Change detection
================

Each index shard's omap header (``rgw_bucket_dir_header``) has a ``ver``
field that ``write_bucket_header()`` in ``cls_rgw.cc`` increments on every
write. Every cls op that changes what a listing shows calls it **in the same
OSD op** as the entry change: ``rgw_bucket_complete_op`` (put, overwrite,
delete, multipart complete, lifecycle expiry, ``set_attrs``),
``rgw_bucket_link_olh``, ``rgw_bucket_unlink_instance``,
``rgw_dir_suggest_changes``, and the rebuild/reshard/bilog admin ops. So an
entry can't change without the counter moving.

- ``prepare_op`` doesn't move it, but prepared writes aren't listed until
  ``complete_op``, which does.
- Some ops move it without a visible change (multipart init/part/abort,
  cancels, ``bucket check --fix``). each costs one extra listing.
- Ops that don't move it don't change listings: ``clear_olh`` (hidden
  entries, always after ``unlink_instance``), ``suggest_changes`` removing an
  ``exists=false`` entry, ``trim_olh_log``, and ``bi_put`` (resharding is
  caught by the layout check).
- A gateway crash before ``complete_op`` leaves a pending entry. the next
  listing repairs it via ``suggest_changes``, so it is picked up one pass
  late.
- Attribute-only changes go through ``set_attrs()`` → prepare/complete, so
  they move the counter and bump mtime by 1 ns.

**Reading.** One bucket stats request returns every shard's counter
(``"ver": "0#1043,1#988,..."``).

**Algorithm.** Read shard *i*'s counter **before** listing it. save it once
the listing completes, together with any failed objects (see "Failed
objects are never lost" under Fill). Next pass, shards whose counter is
unchanged are Clean and skipped, after their failed objects are retried.
others are Dirty and relisted.
A write behind the cursor still shows as Dirty next pass. Passes compare
current state on both sides (level-triggered), so anything missed is found
later.

**Counters after a reshard.** A reshard doesn't renumber the existing
shards. It creates a **new set of index objects** under a new layout
generation, fills them from scratch, and then switches the bucket to them.
For example, resharding from 4 to 8 shards:

::

   before (generation 0, 4 shards)
     index objects:  .dir.<marker>.0  ...  .dir.<marker>.3
     bucket stats:   "num_shards": 4, "index_generation": 0,
                     "ver": "0#1043,1#988,2#1201,3#1017"

   after (generation 1, 8 shards)
     index objects:  .dir.<marker>.1.0  ...  .dir.<marker>.1.7
     bucket stats:   "num_shards": 8, "index_generation": 1,
                     "ver": "0#196,1#203,2#188,3#201,4#199,5#192,6#205,7#190"

(Values are illustrative.) A new shard's counter starts at 1 and adds 1 per
copy batch of ``rgw_reshard_batch_size`` (64) entries, so a shard holding
12,500 entries starts at about 1 + 12,500 / 64 ≈ 196. The old generation's
shards are no longer reported, and in a single-zone setup they are deleted.
This has three consequences:

1. **Old and new counters mean different things.** Shard *i* holds different
   keys after the reshard, and its counter starts from scratch.
2. **A false Clean is possible.** A new shard's counter could happen to equal
   the saved counter of the old shard with the same number. Comparing
   numbers alone would skip that shard and miss its changes. So every saved
   counter is stored **with its layout generation**, and a generation change
   makes every counter unknown.
3. **The shard count changes.** Shard *i* on S no longer holds the same keys
   as shard *i* on D, so comparing them would treat moved keys as D-only and
   delete them.

That is why resharding is blocked during migration (see Blocking
resharding per bucket), and why a reshard that happens anyway stops the
run.
