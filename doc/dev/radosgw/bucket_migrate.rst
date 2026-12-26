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
  migrating (see `Blocking resharding per bucket`_). A reshard that happens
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

That is why resharding is blocked during migration (see `Blocking
resharding per bucket`_), and why a reshard that happens anyway stops the
run.

Bootstrap
=========

1. Record D's bucket in the state **before** creating anything, so a crash
   resumes or cleans up exactly that bucket.
2. Read S's ``bucket`` and ``bucket.instance`` metadata and attributes.
3. Rewrite ``RGWBucketInfo``: D's zonegroup and placement. clear
   ``BUCKET_DATASYNC_DISABLED``, set ``BUCKET_SUSPENDED``. drop sync policy
   and replication config. keep versioning, object lock, MFA.
4. Move lifecycle, notifications and logging into the state (B5). strip the
   freeze statement. drop unresolvable grants.
5. Store with remote-import semantics under S's bucket ID and marker (index
   objects are named by ID, data by marker). D-generated IDs start with D's
   zone ID, so no collision. preflight refuses if it exists. First import
   resets the layout, so bootstrap then sets D's shard count to S's.
6. Link to the owner and record the instance version, to detect outside
   edits (``DEST_CHANGED``).
7. Take the reshard lock on D's bucket and record its cookie (see `Blocking
   resharding per bucket`_).

Listing and reconciliation
==========================

**Per-shard listing.** D is created with S's shard count, so shard *i* holds
the same keys on both sides. S is listed one shard per request with the
system header ``rgwx-shard-id`` (512× fewer index reads per page on a
512-shard bucket, and parallelisable). D is listed locally through cls.

**Comparing without HEAD or GET.** Each entry of a system listing already
carries what is needed to compare one version on both sides: version ID,
``VersionedEpoch``, ``IsLatest``, ETag, size, the delete-marker flag and
``RgwxMtime`` (ns). D's index entries hold the same values. So the tool
compares S's shard listing with D's shard entry by entry, and sends a GET
(the fetch) only for versions that differ. Attribute-only changes (ACL,
tags, retention, legal hold) move the mtime by 1 ns, so they show up in the
listing too. One page of 1000 entries replaces 1000 HEAD requests.

**Start of every pass:**

1. Re-read S's entrypoint and instance: ENOENT → ``SOURCE_GONE``, new bucket
   ID → ``SOURCE_CHANGED``.
2. If S's ``reshard_status`` isn't ``None``, or its shard count or layout
   generation differs from the saved ones, stop the run with
   ``SOURCE_RESHARDED`` (see `Detecting a reshard`_).
3. Re-sync bucket-level metadata to D before any object work.
4. Read counters, mark shards Clean or Dirty.

**Fill (first pass).** Copy everything. no comparison, no deletes. Listing
and fetching overlap through a bounded queue. *W* shards are listed at once
feeding *F* shared fetch workers. A failure only skips an object, never
deletes one.

**Failed objects are never lost.** Delta passes relist only Dirty shards, so
a shard saved as Clean would never be looked at again, and a failed object
in it would stay missing. Listing a whole shard again just to find one
failed object would be expensive, so the tool retries failed objects
directly and relists only when it must. This applies to every pass, not
only the fill.

When a shard's listing completes, the tool saves the counter it read before
the listing, **and** whether any fetch or delete in the shard failed. Each
failure is put on the failed list with its key and version ID. At the start
of the next pass:

+--------------------+-----------------------+-------------------------------+
| S's counter        | Failed objects        | What the tool does            |
+====================+=======================+===============================+
| Unchanged          | None                  | Clean: skip.                  |
+--------------------+-----------------------+-------------------------------+
| Unchanged          | All on the failed     | Retry just those objects      |
|                    | list                  | (fetch or delete by key and   |
|                    |                       | version ID). No listing. If   |
|                    |                       | all succeed, the shard is     |
|                    |                       | Clean.                        |
+--------------------+-----------------------+-------------------------------+
| Unchanged          | Some didn't fit on    | List the shard: the tool      |
|                    | the failed list (cap  | doesn't know which objects    |
|                    | ``max_failed_tracked``| failed.                       |
|                    | reached)              |                               |
+--------------------+-----------------------+-------------------------------+
| Changed            | Any                   | Dirty: list the shard.        |
+--------------------+-----------------------+-------------------------------+

Example: in pass N, S's shard 7 counter is 1050 (last saved value 1043). The
shard is listed, object X is missing on D, and its fetch fails. The tool
saves 1050 with "X failed". In pass N+1, S's counter is still 1050, so S
hasn't changed; the tool fetches X again and marks the shard Clean, without
listing it.

After a crash, the shard's listing didn't complete, so nothing new was
saved. The rerun resumes from the shard's frontier, which never moves past
an unfinished entry, and lists only the rest of the shard.

**A fetch that fails part-way on D.** ``fetch_remote_obj`` writes an object
on D in four steps, and the object becomes visible only at the last one:

1. **Data:** the body is streamed from S into tail objects. Nothing points
   to them yet.
2. **Index prepare:** a *pending* entry is added to the bucket index;
   listings don't show it.
3. **Head:** the head object is written in one atomic operation, with
   metadata, attributes and the manifest pointing to the tail.
4. **Index complete:** the entry becomes visible. For a versioned object,
   the current-version pointer (OLH) is then updated as a separate step.

What happens if the write stops at each step:

+-----------------+-----------------------------+-----------------------------+
| Stops           | With an error (D OSD error, | Process killed (SIGKILL,    |
|                 | ENOSPC, S connection        | node crash)                 |
|                 | dropped mid-body)           |                             |
+=================+=============================+=============================+
| During data (1) | The writer's destructor     | The tail objects are        |
|                 | (``~RadosWriter()``)        | **orphaned**: they use      |
|                 | deletes the tail objects    | space but are invisible.    |
|                 | written so far. The object  | The rerun re-fetches the    |
|                 | goes on the failed list.    | object under new tail       |
|                 |                             | names.                      |
+-----------------+-----------------------------+-----------------------------+
| After index     | The index operation is      | A pending entry with no     |
| prepare, before | cancelled and the tail      | head remains. The next      |
| head (2-3)      | deleted.                    | listing of the shard        |
|                 |                             | removes it                  |
|                 |                             | (``dir_suggest_changes``),  |
|                 |                             | so the object counts as     |
|                 |                             | missing and is fetched      |
|                 |                             | again.                      |
+-----------------+-----------------------------+-----------------------------+
| After head,     | The head is written, so the | The pending entry has a     |
| before index    | object is complete.         | complete head. The next     |
| complete (3-4)  |                             | listing makes it visible.   |
+-----------------+-----------------------------+-----------------------------+
| Versioned:      | The version exists, but D's | Same. The end-of-key        |
| after the       | current version may be      | current-version check in    |
| version, before | wrong.                      | the next pass re-fetches    |
| the OLH update  |                             | S's current version.        |
+-----------------+-----------------------------+-----------------------------+
| After the       |                             | The rerun re-fetches from   |
| write, before   |                             | the last frontier. Writing  |
| the checkpoint  |                             | the same version ID again   |
|                 |                             | replaces it; the old data   |
|                 |                             | goes to garbage collection. |
+-----------------+-----------------------------+-----------------------------+

So an object on D is either complete or missing and fetched again; it is
never half-written and visible. Two cases need more than this:

- **Orphaned tail objects** after a hard kill are in no index, so neither
  ``abort`` nor garbage collection removes them. This is the same leak as a
  gateway crash mid-upload; ``rgw-orphan-list`` finds them. Run it on D after
  a migration that was killed.
- **Corrupted data.** A body that ends early is caught by the size check. A
  body of the right size with wrong bytes is not. The tool enables
  ``rgw_sync_obj_etag_verify`` in its own process (``--no-verify-etag`` to
  turn it off): D computes the MD5 while writing and compares it with S's
  ETag, rebuilding multipart ETags from the source manifest. Encrypted
  objects are skipped because D never sees their plaintext. For those,
  ``verify --checksum`` (V3) is the check.

**Merge (delta passes).** The tool can't load a whole shard into memory, so
for each Dirty shard it reads S's and D's listings a page at a time and
compares them as it goes. The unit of comparison is one entry,
``(key, epoch, version ID)``, in index order. Within a key,
``get_list_index_key()`` sorts versions by epoch, newest first, then by
version ID, and D has the same order because fetches keep S's epoch.

1. **Read** one page from S and one page from D, starting at the saved
   frontier.
2. **Compare** entries in index order, but only as far as **both** pages
   reach: ``f = min(src.last_entry, dst.last_entry)``. Beyond ``f`` the tool
   hasn't seen the other side yet, so it can't tell whether an entry is
   missing there or just on the next page.
3. **Save** ``f`` as the shard's frontier. After a crash, the tool continues
   from there.
4. **Read the next page** on the side whose page is used up. The other
   side's remaining entries stay in memory and are compared next round.
5. **Repeat** until both listings have ended.

Example, with pages of three entries::

   Round 1   S page: a, b, c          D page: a, c, d
             both reach up to c  ->  compare a, b, c   (b is missing on D: fetch it)
             S is used up; d stays in memory
   Round 2   S page: d, e             D: d (left over), then D ends
             compare d, e            (e is missing on D: fetch it)
             both listings ended  ->  shard done

**Memory.** At any moment the tool holds at most the current page from each
side. A key with a million versions simply spans many pages and is handled
page by page, so memory doesn't depend on how many versions a key has.

**Layout check.** All of this assumes shard *i* holds the same keys on S and
D. If S resharded while the shard was being listed, shard *i* now contains
different keys, and the comparison may flag objects as missing that are only
in another shard. The tool therefore reads S's layout again **before each
batch of deletes** and after finishing the shard. If it changed, the shard's
pending deletes are dropped and the run stops with ``SOURCE_RESHARDED``.

**Reconciling entries** (versions matched by ID. null version is ``null``):

- Only on S → fetch at once with ``fetch_remote_obj`` (``copy_if_newer =
  false``, ``olh_epoch`` from ``VersionedEpoch``, no trace entry). Delete
  markers via ``RGWRemoveObjCR`` with ID, epoch and mtime.
- On both, ETag/size/``RgwxMtime``/delete-marker differ → fetch again. An
  empty ETag on S means unknown: HEAD and compare.
- On both, equal → skip.
- Only on D → **don't delete yet**: note it as a delete candidate (see
  below).

**Deletes wait until the key is finished.** RGW gives each version an
*epoch*, and within one key the listing shows versions sorted by epoch,
newest first. Normally a version has the same epoch on S and D, so both
lists are in the same order. But the epoch can change on S: in a bucket with
versioning suspended, overwriting an object replaces its ``null`` version and
gives it a new, higher epoch. After a client overwrites ``photo`` on S, the
``null`` version moves to the top of S's list, while on D it is still at its
old place::

   S:  photo null (5),  photo v2 (2),  photo v1 (1)
   D:  photo v2 (2),    photo v1 (1),  photo null (0)    <- still at the old place

Walking both lists from the top:

1. ``null`` is at the top of S but not at the top of D → copy it to D
   (correct: it has new content).
2. ``v2`` and ``v1`` are on both → nothing to do.
3. D still shows its old ``null`` entry and S has nothing left → it looks
   like "only on D".

Deleting at step 3 would delete the ``null`` version just copied in step 1,
and ``photo`` would lose its current content on D. So while going through a
key, the tool only **notes** delete candidates. When the key is finished on
both sides, it deletes a candidate only if that version ID **never appeared
on S** for this key, subject to the delete guards.

**Current version.** Also at the end of the key, the tool checks that the
same version is marked current (``IsLatest``) on S and D, and re-fetches S's
current version with its epoch if not. This needs only one entry per side,
not the key's versions.

**Limits.** The notes are almost always empty or tiny. If they grow past
``rgw_bucket_migrate_max_key_pending``, the tool stops noting and asks S
about each candidate directly (``HEAD ?versionId=``), deleting only on 404.
The notes live only in memory, so the saved frontier never moves past the
start of a key with notes; after a crash the tool re-reads that key.

**Paging rules** (each prevents skipping or wrongly deleting keys):

1. A shard ends only when ``IsTruncated`` is false.
2. Resume from ``NextKeyMarker``/``NextVersionIdMarker`` exactly. the null
   version's marker is literally ``null``.
3. Use ``encoding-type=url``. decode on receipt, encode on send.
4. A key has ended only when the next page starts with another key or the
   listing ends. Only the latest-version check and the pending deletes wait
   for this.
5. Compare entries in index order (key with the index comparator, then
   epoch descending, then version ID). Entries must strictly increase or the
   shard fails.
6. Errors and parse failures never mean end-of-listing: retry, then fail the
   shard.
7. Normalise: strip ETag quotes, use ``RgwxMtime`` (ns) not ``LastModified``,
   ignore ``StorageClass``.
8. A marker that doesn't move for two pages fails the shard (``NO_PROGRESS``).

**Delete guards:**

1. Delete only keys that have ended on both sides, at or below the
   frontier, where both sides are fully listed.
2. Stop a shard whose deletes in one pass exceed
   ``rgw_bucket_migrate_max_delete_pct``.
3. ENOENT on delete is success.
4. The internal delete path skips object lock checks, so the tool calls
   ``verify_object_lock()`` first (governance bypass allowed, as S could only
   have deleted with one). COMPLIANCE retention or legal hold → not deleted,
   added to the failed list, ``final`` blocked. D is suspended, so nothing
   races the check.

Blocking resharding per bucket
==============================

``rgw_dynamic_resharding`` is cluster-wide; there is no per-bucket switch.
But every reshard, dynamic or manual, goes through
``RGWBucketReshard::execute()``, which first takes an exclusive RADOS lock on
the bucket and skips the reshard if someone else holds it. Holding that lock
blocks resharding of one bucket, with no code change. It is the same on Reef,
Squid, Tentacle and main:

+----------------------+------------------------------------------------------+
| Pool / namespace     | The zone's ``reshard_pool`` (default                 |
|                      | ``<zone>.rgw.log``, namespace ``reshard``)           |
+----------------------+------------------------------------------------------+
| Object               | ``[<tenant>:]<bucket>:<bucket_id>``                  |
+----------------------+------------------------------------------------------+
| Lock name            | ``reshard_process``                                  |
+----------------------+------------------------------------------------------+

Live resharding (20.x and later) is blocked too: the lock is taken before
the bucket enters ``InLogrecord``. A reshard that is already running holds
the lock, so ``lock get`` fails with EBUSY.

**Check first.** ``reshard_status`` must be ``none``. A stuck live reshard is
cleaned up only by a later reshard or ``reshard cancel``, which both need the
lock; finish or cancel it before taking the lock.

**With radosgw-admin (new).** New ``radosgw-admin`` commands could wrap the lock,
so operators don't need the raw ``rados`` calls::

   radosgw-admin bucket reshard block   --bucket B [--tenant T]
   radosgw-admin bucket reshard unblock --bucket B [--tenant T]
   radosgw-admin bucket reshard block status --bucket B [--tenant T]

- ``block`` refuses unless ``reshard_status`` is ``none``, then takes the
  lock with no expiry and the fixed cookie ``reshard-block``. Running it
  again is a no-op.
- ``unblock`` finds the locker holding the ``reshard-block`` cookie with
  ``lock info`` and breaks it; the locker name differs per process, so a
  plain ``unlock`` from a new process wouldn't work.
- ``block status`` and ``bucket stats`` (new field ``"reshard_blocked"``)
  report whether the lock is held, which removes the "invisible lock"
  caveat below.

The commands use the same lock as older gateways, so they also protect a
bucket on a cluster whose gateways run an older release: only the
``radosgw-admin`` binary used must have them. The migration tool uses the
same code on D, with its own cookie.

**On S (operator, before** ``init`` **), in every zone of S's zonegroup.**
With a ``radosgw-admin`` that has the commands above, run ``bucket reshard
block``. Otherwise use ``rados`` directly::

   ID=$(radosgw-admin bucket stats --bucket B | jq -r .id)
   rados -p <zone>.rgw.log -N reshard lock get "B:$ID" reshard_process \
         --lock-type exclusive --lock-cookie bucket-migrate   # never expires
   rados -p <zone>.rgw.log -N reshard lock info "B:$ID" reshard_process
   # release when done (locker client.NNNN from 'lock info'):
   rados -p <zone>.rgw.log -N reshard lock break "B:$ID" reshard_process \
         client.NNNN --lock-cookie bucket-migrate

The tool reaches S only over REST and RGW has no REST call for this lock, so
``init`` can only check ``reshard_status`` and remind the operator.
Optionally, ``init --source-ceph-conf --source-keyring`` gives the tool
RADOS access to S's log pool, and it then handles the lock on S as on D.
This needs network access from D to S's monitors and OSDs.

**On D (tool).** The tool takes the lock at bootstrap with the cookie
``bucket-migrate-<state id>``, records it in the state, and releases it in
``final`` and ``abort``.

**Caveats.**

- The lock never expires. A forgotten lock means the bucket never reshards
  again; the runbook must release it on S, and the tool releases it on D.
  Without the new commands, nothing in ``bucket stats`` shows it.
- The reshard thread logs the "skipping" message for B on every cycle
  (``rgw_reshard_thread_interval``) while the lock is held.
- The lock name and object format are internal, not a supported interface.
  They are stable from Reef to main, but could change.

Detecting a reshard
===================

Blocking makes a reshard during migration rare, not impossible: the
operator may forget the lock on S, take it in only one zone, or break it,
and S may be upgraded to a release that changed the lock. An undetected
reshard would make the tool delete keys that only moved to another shard,
so detection is always on. It can be read from ``bucket stats`` where the counters returns ``num_shards``, ``index_generation`` and ``reshard_status``.

The state stores S's shard count and layout generation, and every saved
shard counter is stored with its generation. The tool compares them with S's
bucket stats:

- at the start of every pass;
- before each batch of deletes in a shard;
- after finishing each shard.

If ``reshard_status`` isn't ``none``, or the shard count or generation
differs, the tool drops the shard's pending deletes, saves its state and
stops with ``SOURCE_RESHARDED``. Nothing that relied on the old layout is
applied.

**Realigning.** Recovery is an explicit operator step:

1. Wait until S's reshard has finished (``reshard_status`` = ``none``), and
   take the lock on S again.
2. Run ``radosgw-admin bucket migrate realign --bucket B``. The tool
   reshards D's bucket in-process to S's new shard count
   (``RGWBucketReshard::execute()``, the code behind ``bucket reshard``,
   after releasing and re-taking its own lock on D), records the new layout
   in the state, and marks every shard Dirty with unknown counters.
3. Continue with ``run``. The first pass lists all of S once, because S's
   new shards have counters the tool hasn't seen.

D's bucket is suspended and the tool is its only writer, so D's reshard
needs no live mode. A multi-zone D needs the zonegroup ``resharding``
feature, and ``realign`` is refused while
``RGWBucketReshard::should_zone_reshard_now()`` refuses, because D's peers
haven't synced earlier log generations. ``realign`` is refused after
``final``.

Freeze, drain and cache
=======================

1. **Policy.** Save S's bucket policy and add, with the system credential and
   ``x-amz-confirm-remove-self-bucket-access``:

   .. code-block:: json

      { "Sid": "rgw-bucket-migrate-freeze", "Effect": "Deny", "Principal": "*",
        "Action": [ "s3:Put*", "s3:Delete*", "s3:AbortMultipartUpload" ],
        "Resource": [ "arn:aws:s3:::B", "arn:aws:s3:::B/*" ] }

2. **Lifecycle.** Save and remove S's lifecycle so S doesn't expire objects
   after the final pass.
3. **Inbound sync.** If S's zonegroup has several zones, the operator runs
   ``bucket sync disable`` on S first. the tool checks it.
4. **Drain.** Wait ``rgw_bucket_migrate_drain_seconds`` (≥ the longest
   expected upload), so requests that passed the policy check before the
   freeze have finished.
5. **Cache (operator).** The policy is stored in the bucket instance, which
   every S gateway caches. Writing the policy notifies all gateways of the
   zone to drop their copy, but a gateway that missed the notification keeps
   the old policy until ``rgw_cache_expiry_interval``. The tool doesn't send
   test writes to S to find out, since an accepted write would change the
   bucket. Instead, ``freeze`` prints the cache key, and the operator clears
   it on **every** S gateway through its admin socket::

      KEY=<zone>.rgw.meta+root+.bucket.meta.[<tenant>:]B:<bucket_id>
      ceph daemon <rgw.asok> cache list .bucket.meta.B:     # check: cached?
      ceph daemon <rgw.asok> cache erase "$KEY"             # drop it

   ``cache erase`` also drops the bucket-info entries derived from it, so
   the next request on that gateway reads the bucket, and the freeze
   policy, from RADOS. "Unable to find entry" means the gateway had no
   cached copy, which is fine. ``cache zap`` clears a gateway's whole cache
   instead. These commands exist on Reef and later.

   The operator confirms with ``final --source-caches-cleared``; ``final``
   refuses without it.

``unfreeze`` restores S's policy and lifecycle and returns to delta passes.

An explicit Deny is evaluated before ownership and ACLs, and ``*`` matches
every authenticated identity, so the freeze stops every S3 write **including
the owner's**, and the owner can't remove it (``s3:PutBucketPolicy`` and
``s3:DeleteBucketPolicy`` are covered). Writes that bypass bucket policy:
``admin``/``system`` users (operator responsibility. the tool needs this),
Swift metadata POST and bulk ops, and librgw/NFS attribute ops. The latter
still move the counters, so ``final`` won't finish until they stop.

Final, cutover and verification
===============================

``final`` runs from the frozen state:

1. Refuse unless the drain period has passed and ``--source-caches-cleared``
   is given.
2. Refuse if multipart uploads are pending, unless
   ``--discard-pending-uploads`` (they can't complete on S anyway).
3. Delta pass over Dirty shards. repeat until two consecutive counter reads
   match with no work between. A counter moving after the freeze means a write
   got through: report it and stop, so the operator can check the gateways
   again.
4. Refuse while any object or shard is Failed (V5).
5. Apply held-back config to D. check notification topics exist.
6. Clear ``BUCKET_SUSPENDED`` with a version-checked write. record
   ``cutover_at``. print repoint instructions. **S stays frozen.**
7. Release the reshard lock on D's bucket, so D can reshard freely. Remind
   the operator to release the lock on S once the source is no longer
   needed.

``verify --repair`` runs while clients use D, against the frozen S: V1, V2
(HEAD on S vs. D's attributes), V4, and optionally V3. If D's mismatched
version has an mtime after ``cutover_at``, a client wrote it: it is reported
as a conflict and **never overwritten**. Otherwise it is repaired from S.

Allowed differences: replication trace/status/timestamp (O8).
``source_zone``, ``pg_ver``. manifest, tail placement, storage class (B6).
``idtag``, ``tail_tag``. compression attributes (S sends decompressed data,
D recompresses per its placement).

**Rollback and abort.** Before repointing, ``unfreeze`` returns S to service.
D can be kept or removed with ``abort``. ``abort`` unfreezes S if needed,
records ``Aborting``, purges D's versions, index, instance and entrypoint,
releases D's reshard lock, then removes the state. it resumes after a crash
and is refused after cutover. After repointing there is no automatic
rollback. a reverse migration uses the same tool.

Placement
=========

A migrated object lands where a native upload to D would. An
``RGWFetchObjFilter`` subclass chooses D's placement target and storage class
from the object's size, whether it was multipart, and D's tier thresholds.
The head goes to the bucket's placement target. data in a different pool
goes to the tail, as with native uploads. If D selects tiers in Lua by
``Content-Length``, the thresholds must come from the same configuration. a
test compares the tool's choice with native uploads around each threshold.

State, locking and resume
=========================

The state is a status object, not a log entry: RGW's bilog, mdlog and
datalog serve replication and are trimmed. It follows the pattern of
multisite's ``bucket.sync-status.*`` objects.

**Key.** One object per bucket in D's zone log pool
(``zone_params.log_pool``), named ``bucket.migrate.<tenant>:<bucket>`` (via
``rgw_make_bucket_entry_name()``). It is keyed by tenant and name, not
bucket ID, because every later verb only gets ``--bucket`` and
``--tenant``.

**Layout.** Its size is bounded by the shard count (N6):

+-----------------------------+-----------------------------------------------+
| Part                        | Contents                                      |
+=============================+===============================================+
| Object data (one encoded    | Phase (``Init``, ``Bootstrapping``,           |
| header)                     | ``Bootstrapped``, ``Filling``, ``Syncing``,   |
|                             | ``Frozen``, ``Finalizing``, ``CutoverReady``, |
|                             | ``Verifying``, ``Done``, ``Aborting``). S's   |
|                             | and D's bucket identity (tenant, name, ID,    |
|                             | marker). source endpoint. D's last written    |
|                             | instance version. S's shard count, layout     |
|                             | generation. lock cookies on D (and on S, if   |
|                             | the tool has RADOS access there).             |
|                             | held-back configuration (D's lifecycle,       |
|                             | notifications, logging. S's original policy   |
|                             | and lifecycle). statistics and timestamps.    |
+-----------------------------+-----------------------------------------------+
| omap ``shard.NNNNN``        | Per shard: counter seen, resume frontier,     |
|                             | status (Clean, Dirty, InProgress, Failed),    |
|                             | failed-object count and whether the failed    |
|                             | list overflowed for this shard. A checkpoint  |
|                             | updates one key without rewriting the header. |
+-----------------------------+-----------------------------------------------+
| omap                        | Failed objects, capped at                     |
| ``failed.<key>\0<version>`` | ``max_failed_tracked``. the total is kept in  |
|                             | the header.                                   |
+-----------------------------+-----------------------------------------------+
| ``cls_version`` xattr       | Object version for checked writes.            |
+-----------------------------+-----------------------------------------------+

Each struct uses ``ENCODE_START``/``DECODE_FINISH`` and has ``dump()``, which
produces ``status --format json``.

**Creation by** ``init``. After preflight passes, ``init`` writes the state
in a single RADOS operation: an exclusive ``create`` (a second ``init`` on the
same bucket fails with ``-EEXIST``), ``cls_version_inc``, ``write_full`` of
the header with phase ``Init``, and ``omap_set`` of an initial entry per
shard (no counter seen, empty frontier). It goes through ``rgw_get_rados_ref()`` and
``rgw_rados_operate()``. Every later write adds ``cls_version_check`` (equal)
and ``cls_version_inc`` to the same operation.

**Credentials are never stored.** Anyone who can read the log pool could
read them. Only the endpoint is saved. every verb that contacts S (all
except ``status``) takes ``--source-cred-file`` again on each invocation.
Keeping the secret in the mon ``config-key`` store, with only a reference in
the state, is a possible alternative.

Operators can inspect the state directly::

   rados -p <zone>.rgw.log stat         bucket.migrate.<tenant>:<bucket>
   rados -p <zone>.rgw.log listomapkeys bucket.migrate.<tenant>:<bucket>

**Locking.** An exclusive ``cls_lock`` lease renewed by
``RGWContinuousLeaseCR``. every state write is ``cls_version``-checked, so a
runner paused past its lease fails and exits. **Checkpoints** every
``rgw_bucket_migrate_checkpoint_keys`` keys and at each shard end, using a
lowest-unfinished-key tracker like ``RGWBucketFullSyncMarkerTrack``. Re-fetches
rewrite the same version ID, so they are idempotent. Per-shard state is kept
separable so multiple runners per bucket can be added later if needed.

**Idempotency.** Every verb can be rerun after an error, a kill or a crash.
It reads the phase from the state and continues from there:

- ``init`` only reads until it creates the state in one operation. A rerun
  after success fails with ``-EEXIST`` and points to ``status`` or
  ``abort``.
- ``bootstrap`` records D's bucket in the state before creating it, so a
  rerun finishes that bucket instead of creating another.
- ``run`` resumes each shard from its saved frontier. Deleting a version
  that is already gone counts as done. A pass with no changes only reads
  the counters.
- ``freeze`` saves S's policy and lifecycle once and adds the Deny statement
  only if its ``Sid`` is missing. ``unfreeze`` restores what was saved.
- ``final`` clears ``BUCKET_SUSPENDED`` with a version-checked write. A
  rerun after cutover sees the phase and only reports.
- ``abort`` records ``Aborting`` first and continues after a crash.

**No version is copied twice.** A normal PUT to a versioned bucket gets a
new version ID, so two PUTs make two versions. The tool doesn't use that
path:

- ``fetch_remote_obj`` writes under **S's version ID**, as multisite does.
  Fetching ``photo`` version ``v2`` again rewrites ``photo``/``v2`` (same
  index entry, same head). no new version appears. Delete markers keep S's
  version ID too.
- The current version is chosen by S's epoch (``VersionedEpoch``). Linking
  a version again with the same or an older epoch doesn't change which
  version is current.
- In unversioned and suspended buckets the key's ``null`` version is
  overwritten in place.
- Versions that already match on D (version ID, ETag, size, mtime,
  delete-marker flag) are skipped, so a rerun fetches only what is missing
  or different.
- One runner per bucket, each shard listed once per pass, and each key in
  exactly one shard, so no two workers fetch the same version at once.

A repeated fetch only costs the transfer. the replaced data goes to D's
garbage collector.

Changes to existing code
========================

All additive. defaults keep the multisite path unchanged.

1. **Optional trace entry.** ``source_trace_entry`` in
   ``RGWFetchRemoteObjCR``/``RGWAsyncFetchRemoteObj`` becomes
   ``std::optional<rgw_zone_set_entry>``. ``std::nullopt`` takes the existing
   branch that strips replication attributes (O8).
2. **Fetch options** passed to ``fetch_remote_obj``:

   .. code-block:: cpp

      struct rgw_fetch_obj_opts {
        bool send_dst_zone_trace = true.    // false: omit rgwx-if-not-replicated-to
        bool keep_append_part_num = false.  // true: keep RGW_ATTR_APPEND_PART_NUM
      }.

   The first stops S from answering ``ERR_NOT_MODIFIED`` ("already
   replicated"). the second keeps appendable objects appendable.
3. **Ad hoc connections**, looked up by zone ID ``migrate-<uuid>``, existing
   only in the ``radosgw-admin`` process, never in the period.
   ``-EEXIST`` if the ID matches a real zone:

   .. code-block:: cpp

      int  RGWSI_Zone::add_adhoc_conn(const rgw_zone_id& id,
                                      std::unique_ptr<RGWRESTConn> conn).
      void RGWSI_Zone::remove_adhoc_conn(const rgw_zone_id& id).

4. **Configuration options** ``rgw_bucket_migrate_*``, each overridable by a
   CLI flag.
5. **Reshard block commands.** ``radosgw-admin bucket reshard
   block|unblock|block status``, and a ``reshard_blocked`` field in ``bucket
   stats``, built on the existing ``RGWBucketReshardLock`` (non-ephemeral, no
   expiry). Gateways are unchanged: they already skip a bucket whose reshard
   lock is held.

The reused write paths trust the source zone. the tool compensates:

- **Object lock** isn't checked on ``fetch_remote_obj``/``RGWRemoveObjCR`` →
  ``verify_object_lock()`` before every delete (delete guard 4).
- **Quota** isn't checked (usage is counted) → checked in preflight and
  before each fetch.
- **Sync-policy match** (main): ``RGWAsyncRemoveObj`` returns
  ``-ERR_PRECONDITION_FAILED`` unless the pipe matches → the tool builds a
  pipe matching every key.

Failure handling
================

Key scenarios not already covered above:

+---------------------------+-------------------------------------------------+
| Scenario                  | Handling                                        |
+===========================+=================================================+
| Listing fails, times out, | Retry, then mark Failed. nothing past the       |
| truncates or is malformed | frontier is decided. ``final`` refuses.         |
| mid-shard (would look     |                                                 |
| like D-only keys → **mass |                                                 |
| delete**)                 |                                                 |
+---------------------------+-------------------------------------------------+
| S bucket deleted, or      | ``SOURCE_GONE`` / ``SOURCE_CHANGED`` (ID        |
| recreated under the same  | checked every pass).                            |
| name                      |                                                 |
+---------------------------+-------------------------------------------------+
| S reshards (shard *i*     | Blocked by the reshard lock. If it happens      |
| holds other keys → **mass | anyway: layout checked at pass start, before    |
| delete**)                 | each batch of deletes and after each shard;     |
|                           | pending deletes dropped; stop with              |
|                           | ``SOURCE_RESHARDED``; operator runs ``realign``.|
+---------------------------+-------------------------------------------------+
| Live reshard on S         | Blocked by the same lock. If it happens anyway, |
| (``InLogrecord``)         | ``reshard_status`` other than ``none`` stops    |
| completes mid-listing,    | the run with ``SOURCE_RESHARDED``.              |
| with no client-visible    |                                                 |
| pause                     |                                                 |
+---------------------------+-------------------------------------------------+
| New shard counter equals  | Counters saved with their layout generation;    |
| an old saved counter      | a generation change makes all counters unknown. |
| after a reshard (**false  |                                                 |
| Clean**)                  |                                                 |
+---------------------------+-------------------------------------------------+
| DeleteObjectTagging on    | Still detected: the mtime differs from D's, so  |
| 18.2.8 resets the mtime   | the version is fetched again. D gets the same   |
| to the epoch (no read     | mtime as S, so the copy stays exact.            |
| before the write)         |                                                 |
+---------------------------+-------------------------------------------------+
| ``ERR_NOT_MODIFIED`` on   | Prevented by fetch options. treated as failure  |
| fetch (**silent skip**)   | if seen.                                        |
+---------------------------+-------------------------------------------------+
| Fetch or delete fails in  | Failed objects saved with the shard and retried |
| a shard that S doesn't    | directly at the start of the next pass. the     |
| change again (shard would | shard is listed again only if the failed list   |
| be marked Clean →         | overflowed.                                     |
| **object never copied**)  |                                                 |
+---------------------------+-------------------------------------------------+
| D pool full or S          | Circuit breakers stop with ``DEST_FULL`` /      |
| credential revoked        | ``AUTH``.                                       |
+---------------------------+-------------------------------------------------+
| Long upload or stale      | Drain, cache cleared on every S gateway by the  |
| cached policy across the  | operator, two stable counter reads.             |
| freeze                    |                                                 |
+---------------------------+-------------------------------------------------+
| Listing S repairs stale   | Accepted exception to N5: one extra listing.    |
| entries                   |                                                 |
| (``dir_suggest_changes``) |                                                 |
+---------------------------+-------------------------------------------------+

Each scenario gets a functional test.

CLI
===

::

   radosgw-admin bucket migrate init     --bucket B [--tenant T]
                                         --source-endpoint <url> --source-cred-file <path>
                                         [--placement-policy <file>]
                                         [--drop-unresolved-grants]
                                         [--source-ceph-conf <path> --source-keyring <path>]
   radosgw-admin bucket migrate run      --bucket B [--max-concurrent-shards W]
                                         [--max-concurrent-fetch F]
                                         [--bandwidth-limit BYTES/S]
                                         [--no-verify-etag]
   radosgw-admin bucket migrate freeze   --bucket B
   radosgw-admin bucket migrate unfreeze --bucket B
   radosgw-admin bucket migrate realign  --bucket B
   radosgw-admin bucket migrate final    --bucket B --source-caches-cleared
                                         [--discard-pending-uploads]
   radosgw-admin bucket migrate verify   --bucket B [--repair] [--attrs] [--sample N]
                                         [--checksum]
   radosgw-admin bucket migrate status   --bucket B [--format json]
   radosgw-admin bucket migrate abort    --bucket B [--yes-i-really-mean-it] [--force]

Credentials come only from credential files with mode 0600 and are never
stored. Every verb except ``status`` also takes ``--source-cred-file``,
omitted above. ``init`` stores the endpoint, so later verbs don't repeat
``--source-endpoint``.

Configuration options
=====================

All prefixed ``rgw_bucket_migrate_``:

+--------------------------+----------+---------------------------------------+
| Option                   | Default  | Meaning                               |
+==========================+==========+=======================================+
| ``list_concurrency``     | 16       | Shards listed at once (*W*)           |
+--------------------------+----------+---------------------------------------+
| ``fetch_concurrency``    | 32       | Fetch workers (*F*)                   |
+--------------------------+----------+---------------------------------------+
| ``queue_depth``          | 2000     | Queue between listers and fetchers    |
+--------------------------+----------+---------------------------------------+
| ``checkpoint_keys``      | 1000     | Keys between checkpoints              |
+--------------------------+----------+---------------------------------------+
| ``retries``              | 5        | Retries per remote call               |
+--------------------------+----------+---------------------------------------+
| ``lock_duration``        | 60 s     | Lease length                          |
+--------------------------+----------+---------------------------------------+
| ``drain_seconds``        | 900      | Wait after the freeze (≥ longest      |
|                          |          | expected upload)                      |
+--------------------------+----------+---------------------------------------+
| ``max_failed_tracked``   | 10000    | Failed objects kept by name           |
+--------------------------+----------+---------------------------------------+
| ``max_delete_pct``       | 5        | Delete guard, per shard and pass      |
+--------------------------+----------+---------------------------------------+
| ``breaker_errors``       | 50       | Consecutive same-class errors that    |
|                          |          | stop the run                          |
+--------------------------+----------+---------------------------------------+
| ``max_key_pending``      | 10000    | Most delete candidates held in memory |
|                          |          | for one key. above this, each         |
|                          |          | candidate is checked on S directly    |
+--------------------------+----------+---------------------------------------+



Testing
=======

- **Unit:** state encode/decode, placement thresholds, table-driven
  ``reconcile``, listers against a mocked server for the paging rules.
- **Shared code:** fetch without a trace entry writes no replication
  attributes. defaults leave multisite unchanged.
- **Functional:** two independent clusters (``mstart.sh``), boto3 tests in
  ``src/test/rgw/bucket_migrate/``, teuthology suite under ``qa/suites/rgw/``
  covering versioning states, multipart, appendable, SSE-S3/KMS/C, object
  lock, compression, tier thresholds.
- **Failure:** a fault-injecting proxy (drops, truncation, 5xx, delays) and
  ``kill -9`` at random points.
- **D multisite:** D's second zone matches the first after ``final``.
- **Scale:** ≥ 10 M versions, 512 shards, one key with 1 M versions.

Acceptance: with a client writing and deleting throughout, D equals S after
the freeze. random kills and reruns reach the same end state. D's second
zone matches the first.

Questions for upstream
======================

- **Q-U1** Besides ``admin``/``system`` users, Swift metadata POST and bulk
  ops, and librgw/NFS attribute ops, can anything else change a bucket that
  bucket policy doesn't stop?
- **Q-U2** Resharding one bucket is blocked by holding its internal
  ``reshard_process`` lock (see `Blocking resharding per bucket`_). Would
  upstream accept a supported per-bucket flag instead
  (``BUCKET_RESHARD_DISABLED``), or treat the lock as a stable interface?

Plan
====

+-----------+-----------------------------------------+-----------------------+
| Milestone | Content                                 | Depends on            |
+===========+=========================================+=======================+
| M1        | Shared-code changes                     |                       |
+-----------+-----------------------------------------+-----------------------+
| M2        | State, lease, preflight, bootstrap      |                       |
+-----------+-----------------------------------------+-----------------------+
| M3        | Placement                               | Open placement items  |
+-----------+-----------------------------------------+-----------------------+
| M4        | Fill, delta passes, change detection,   |                       |
|           | delete guards                           |                       |
+-----------+-----------------------------------------+-----------------------+
| M5        | Freeze, ``final``, ``unfreeze``,        |                       |
|           | ``abort``                               |                       |
+-----------+-----------------------------------------+-----------------------+
| M6        | Post-cutover verification and repair.   |                       |
|           | user docs                               |                       |
+-----------+-----------------------------------------+-----------------------+

Target: main, with a backport to Tentacle.
