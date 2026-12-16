.. _rgw-percolator-object-lc-olh:

============================================================================
 Percolator-Coordinated Object Data Path, Copy, OLH, Cloud Tier & Lifecycle
============================================================================

Ceph Object Gateway (RGW) can optionally coordinate object data-path writes,
head/tail ownership, copy operations, Object Logical Head (OLH) updates,
cloud tiering/restore, object rewrite, lifecycle processing, and object
expiration with multi-object ACID transactions powered by
:ref:`librados-percolator <librados-percolator>` (``cls_percolator``) and
:ref:`librados-tso <librados-tso>` (``ceph-tso`` / ``TSOMonitor``).

Overview & Problem Statement
============================

Across the RGW RADOS driver, several multi-object workflows span independent
RADOS objects (object head, tail/part data objects, bucket index shards, OLH
head objects, cloud targets, and object-expirer queues) without an atomic
cross-object transaction layer:

* **Head + Tail/Part Ownership Races (``#72098``, ``#74070``, ``#74065``,
  ``#72116``, ``#72102``, ``#74596``):** On ambiguous post-head failures
  (e.g., bucket-index linking errors, timeouts, or concurrent overwrites),
  writer destructors could reap tail objects that a committed head already
  referenced, or decrement cached bucket/user quota statistics for an
  unaccounted head. Similarly, multipart completion could GC overwritten part
  history before the target head committed, or lose bucket-index entries when
  pending entries expired after a durable head write.
* **Copy-onto-Itself UAF & Stale Clobber (``#75156``):** Resolving
  ``copy_itself`` before OLH resolution risked use-after-free and missed tail
  refcounting on versioning-suspended copy-self over a non-null version;
  uncoordinated copy-self could also overwrite a concurrent foreground ``PUT``.
* **Multi-Chunk ``UploadPartCopy`` Tearing (``#74588``):** Copying a multi-chunk
  source object without pinning source version/ETag and verifying snapshot
  stability across chunks could splice bytes from two different object versions.
* **Conditional Versioned ``PUT`` Races (``#72118``):** Concurrent
  ``If-None-Match: *`` or ``If-Match: <etag>`` requests on a versioned bucket
  could both observe the same prior version and commit duplicate winners.
* **Non-Monotonic OLH & Null-OLH TOCTOU (``#74317``):** Concurrent versioned
  writes and versioning-suspended null-version deletes could reorder OLH
  updates or delete a newly written null head during ``apply_olh_log()``
  processing.
* **Background Cloud Tier / Restore / Rewrite / Lifecycle / Expiration Races
  (``#73457``):** Background cloud transitions, restores, rewrites, lifecycle
  expirations, and Swift ``X-Delete-At`` expirations could clobber or delete a
  newer foreground ``PUT`` or bypass Object Lock retention / legal hold.

Enabling ``rgw_percolator_object_lc_olh`` introduces durable Percolator MVCC
coordination records in the Percolator coordination pool to linearize these
state transitions under Snapshot Isolation.

Coordination Records & State Machines
=====================================

For each coordinated object and write generation in bucket ``<bucket_id>``,
RGW maintains four classes of Percolator objects in the coordination pool
(``rgw_percolator_pool``, defaulting to the zone's ``control_pool``):

* ``perc.s3.obj.<bucket_id>.<oid>`` (keyed by normalized instance ``"null"`` or
  ``version_id``): stores encoded ``ObjCoordState`` (existence, delete-marker
  flag, cloud-tiered flag, ETag, storage class, instance, size, ``olh_epoch``).
  Foreground writes advance its Percolator ``commit_ts``; background transitions
  (cloud tier, restore, rewrite, lifecycle expiry/transition, copy-self,
  metadata modification, object expiry) take a snapshot timestamp before work
  begins and commit with ``explicit_start_ts`` so any intervening foreground
  mutation triggers a deterministic Percolator Write-Write conflict
  (``-ECANCELED``).
* ``perc.s3.olh.<bucket_id>.<oid>`` (keyed by ``"olh"``): tracks the active
  ``current_instance`` and strictly monotonic ``olh_epoch`` for versioned and
  versioning-suspended keys. Updated atomically alongside ``perc.s3.obj.*`` in
  a single multi-object Percolator transaction.
* ``perc.s3.objtx.<bucket_id>.<obj_key>`` (keyed by ``"state"`` and per-tag
  ``"tx:<head_tag>"``): tracks per-object write transactions through
  ``WRITING -> HEAD_COMMITTED -> BI_LINKED`` (or ``ABORTED``).
* ``perc.s3.tailgen.<bucket_id>.<tail_gen>`` (keyed by ``"state"``): tracks
  tail/part generation ownership through
  ``LIVE_WRITING -> COMMITTED_LIVE -> RETIRED_GC`` (or ``ABORTED_REAP``).

.. code-block:: text

   TailGen:  LIVE_WRITING ---> COMMITTED_LIVE ---> RETIRED_GC
                  |
                  +----------> ABORTED_REAP

   ObjTx:    WRITING --------> HEAD_COMMITTED ---> BI_LINKED
                  |
                  +----------> ABORTED

Key Guarantees
==============

1. **Atomic Head + Tail Ownership & Commit-Gated Reaping (``#72098``,
   ``#74070``, ``#74065``, ``#72116``, ``#72102``, ``#74596``):**
   ``RadosWriter``, ``AtomicObjectProcessor``, ``MultipartObjectProcessor``,
   ``AppendObjectProcessor``, ``RGWRados::copy_obj_data()``, and
   ``RadosMultipartUpload::complete()`` register each write's tail generation
   as ``LIVE_WRITING`` before writing tail objects, atomically commit
   ``HEAD_COMMITTED`` + ``COMMITTED_LIVE`` (retiring any displaced live
   tailgen to ``RETIRED_GC``) in one multi-object Percolator transaction once
   the head is durable, and mark ``BI_LINKED`` after bucket-index completion.
   Destructor cleanup consults ``objtx_should_reap_tails()`` (failing safe if
   the head committed or status is ambiguous), defers multipart
   ``history_chain`` GC until after head commit, verifies live-head overlap
   before deleting tails, uses the ``objtx_is_head_committed()`` oracle in
   ``RGWIndexCompletionManager`` to recover expired pending BI entries, and
   gates ``DeleteParams::update_quota_stats`` on ``head_accounted`` so failed
   or aborted part uploads never drive bucket or user quota statistics
   negative.
2. **Copy-onto-Itself UAF Fix & Snapshot Isolation (``#75156``):**
   ``RGWRados::copy_obj()`` resolves ``copy_itself`` against the post-OLH
   ``resolved_src`` instance (preventing use-after-free and ensuring tail
   refcounting on versioning-suspended copy-self over a non-null version) and
   guards unversioned copy-self under Percolator Snapshot Isolation so a
   concurrent foreground ``PUT`` aborts a stale copy rather than silently
   losing data.
3. **Multi-Chunk ``UploadPartCopy`` Source Pinning (``#74588``):**
   ``RGWPutObj::execute()`` / ``RGWCopyObj`` enforce ``CopySourceIfMatch``,
   pin the resolved source version/ETag after the first chunk, and verify the
   source's Percolator ``commit_ts`` before and after every chunk so concurrent
   overwrites abort cleanly instead of producing mixed-version bytes.
4. **Conditional Versioned ``PUT`` Atomicity (``#72118``):**
   ``If-None-Match: *`` and ``If-Match: <etag>`` on versioned buckets execute
   an atomic Percolator transaction across ``perc.s3.olh.*`` and
   ``perc.s3.obj.*``, guaranteeing linearizable single-winner semantics and
   returning ``412 PreconditionFailed`` to losing racers.
5. **Monotonic OLH Epochs (``#74317``) & Deferred Null-OLH TOCTOU Protection:**
   Versioned writes allocate strictly increasing ``olh_epoch`` values via
   ``commit_monotonic_olh_put()``. In ``apply_olh_log()``, null-version head
   removal is deferred until after the ``OLH_VER`` CAS succeeds inside an
   isolated ``RGWObjectCtx``, and ``clear_olh()`` / ``Delete::delete_obj()``
   guard deletions with OSD ``RGW_ATTR_ID_TAG`` checks so concurrent null
   ``PUT``s are never deleted by a stale log entry.
6. **Cloud Tiering, Restore, Rewrite, Lifecycle & Object Lock Expiry
   (``#73457``):**
   Cloud transitions (``transition_to_cloud()`` / ``write_cloud_tier()``),
   local storage-class transitions (``transition_obj()``), cloud restores
   (``restore_obj_from_cloud()``), rewrites (``rewrite_obj()``), metadata
   updates (``modify_obj_attrs()``), Lifecycle processing (``rgw_lc.cc``), and
   Swift object expiration (``handle_obj_expiry()``) validate against
   Percolator snapshots so concurrent foreground writes always win. Swift
   ``X-Delete-At`` / ``X-Delete-After`` requests violating Object Lock
   retention or Legal Hold are rejected with ``403`` at request time, and
   ``handle_obj_expiry()`` re-queues locked objects rather than deleting them.
7. **Fail-Closed Behavior:**
   When ``rgw_percolator_object_lc_olh`` is ``true``, RGW never silently
   bypasses coordination if ``ceph-tso`` or the Percolator coordination pool
   is unreachable; backend errors map to ``503 ServiceUnavailable`` and never
   collide with logical ``-ENOENT`` responses.

Prerequisites
=============

1. Deploy at least one (two or more recommended for HA) :ref:`ceph-tso
   <librados-tso>` daemon in the configured ``rgw_percolator_tso_domain``
   (default ``"default"``).
2. Ensure ``cls_percolator`` is loaded on OSDs (enabled by default in
   ``osd_class_load_list`` and ``osd_class_default_list``).
3. Ensure the RGW (and ``radosgw-admin``) client keyring has MON read access
   (``mon 'allow r'``) for ``librados-tso`` leader discovery and read/write
   access on the Percolator coordination pool (the zone's ``control_pool`` by
   default, or ``rgw_percolator_pool``). Replicated pools work out of the box;
   erasure-coded pools require ``allow_ec_overwrites=true`` and
   ``allow_ec_optimizations=true`` (``supports_omap=true``).

Configuration Options
=====================

.. confval:: rgw_percolator_object_lc_olh
.. confval:: rgw_percolator_tso_domain
.. confval:: rgw_percolator_pool
.. confval:: rgw_percolator_lock_ttl_ms
.. confval:: rgw_percolator_tso_failover_timeout_ms
.. confval:: rgw_percolator_tso_transport

Enabling Coordination
---------------------

Set the options on ``global`` (or on both ``client.rgw`` and ``client.admin``)
so that both ``radosgw`` daemons and ``radosgw-admin`` maintenance commands
(such as ``lc process``, ``object rewrite``, and ``objects expire``) share the
same Percolator configuration:

.. code-block:: bash

   ceph config set global rgw_percolator_object_lc_olh true
   ceph config set global rgw_percolator_tso_domain default
   # Optional: dedicate a separate RADOS pool instead of the zone control_pool
   ceph config set global rgw_percolator_pool rgw.percolator

Rolling Upgrades
----------------

``rgw_percolator_object_lc_olh`` is safe to enable on existing buckets and
objects. Objects created before coordination was enabled simply have no prior
``perc.s3.obj.*`` / ``perc.s3.olh.*`` / ``perc.s3.objtx.*`` records; the first
coordinated write, copy, transition, or OLH update lazily initializes the
corresponding Percolator records under Snapshot Isolation.

Testing
=======

Three live S3 / Swift / RADOS integration workunits exercise the full feature
matrix against a live Ceph cluster with ``ceph-tso`` and
``rgw_percolator_object_lc_olh = true``:

* ``qa/workunits/rgw/test_rgw_percolator_head_tail_commit.py``:
  Multi-stripe ``PUT`` and concurrent overwrite/reader stress with aggressive
  GC, multipart part-history overwrite and deferred GC ordering, large
  multipart ``CopyObject`` post-GC integrity, failed (``BadDigest``) and
  aborted ``UploadPart`` bucket/user quota accounting, and direct
  ``perc.s3.objtx.*`` / ``perc.s3.tailgen.*`` state-machine verification.
* ``qa/workunits/rgw/test_rgw_percolator_copy_olh.py``:
  Copy-onto-itself across unversioned, versioned, and versioning-suspended
  buckets (including concurrent ``PUT`` vs copy-self stress), multi-chunk
  ``UploadPartCopy`` with ``CopySourceIfMatch`` and concurrent source
  overwrites, concurrent versioned ``If-None-Match: *`` and ``If-Match`` CAS
  races, monotonic ``perc.s3.olh.*`` ``olh_epoch`` verification, and Swift
  ``X-Delete-At`` / ``X-Delete-After`` vs Object Lock retention & legal hold.
* ``qa/workunits/rgw/test_rgw_percolator_cloud_tier_lc.py``:
  Versioned and versioning-suspended OLH / null-version concurrency stress,
  Lifecycle expiration (unversioned concurrent overwrite + versioned
  ``NoncurrentVersionExpiration``), object copy / ``radosgw-admin object
  rewrite`` + concurrent foreground overwrite & tagging stress, and direct
  ``cls_percolator`` Write-Write conflict verification on ``perc.s3.obj.*``.
