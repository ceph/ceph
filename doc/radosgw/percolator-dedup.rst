.. _rgw-percolator-dedup:

=============================================
 Percolator-Coordinated Object Deduplication
=============================================

Ceph Object Gateway (RGW) can optionally coordinate :ref:`Full RGW Object Dedup
<radosgw-s3-dedup>` scan leases, slab lifecycles, and tail-sharing reference
counts using multi-object ACID transactions powered by
:ref:`librados-percolator <librados-percolator>` (``cls_percolator``) and
:ref:`librados-tso <librados-tso>` (``ceph-tso`` / ``TSOMonitor``).

Overview & Problem Statement
============================

Without transactional out-of-band coordination, RGW full object deduplication
faces three classes of correctness and data-safety hazards:

1. **Unsafe Dedup Pool Deletion (PR #74945):**
   Legacy dedup completion deleted the entire dedup RADOS pool via
   ``safe_pool_delete()`` / ``pool_delete()``. When the dedup pool is shared
   with other workloads or pre-provisioned by administrators, deleting the pool
   destroys unrelated non-slab objects.
2. **Stale Slab Leaks & Cross-Scan Clobbering (PR #75114):**
   Intermediate ``SLB.*`` slab objects left behind by crashed or aborted scans
   lacked leader-fenced ownership tracking, risking either unbounded slab
   accumulation or premature deletion of slabs belonging to an active scan.
3. **Tail-Sharing Races with Concurrent S3 Mutations & GC (PR #72579):**
   While deduplication computes strong BLAKE3 hashes, splits head objects,
   rewrites target manifests, and releases replaced tail objects, concurrent
   foreground ``PutObject``, ``CopyObject``, zero-copy metadata-replace
   self-copy (``modify_tail = false``), or ``DeleteObject`` followed by GC can
   race with dedup and silently corrupt or prematurely garbage-collect shared
   tail objects.

Enabling ``rgw_percolator_dedup`` introduces linearizable Percolator
coordination across dedup scans, slab registries, tail-share reference counts,
and S3 object mutation markers:

.. code-block:: text

   perc.dedup.cluster
     ├── meta:active_scan        -> PercolatorDedupScanRecord(scan_id, epoch, lease_expire_sec, active)
     └── slab:<SLB.XXX.XX.XXXX>  -> PercolatorDedupSlabRecord(slab_oid, scan_id, created_sec)

   perc.dedup.tail.<tail_oid_hash>
     ├── meta                    -> PercolatorDedupTailRecord(refcount, owners, deleted)
     └── owner:<bucket_id>:<oid>[:<instance>] -> "1"

   perc.s3.obj.<bucket_id>.<oid>
     └── <version_id | "null">   -> DedupObjCoordState(exists, delete_marker, ...) | tombstone

Coordination Model & Safety Properties
======================================

1. **Pool Preservation & Strict Slab Filtering (#74945):**
   Unsafe ``safe_pool_delete()`` / ``pool_delete()`` calls are unconditionally
   removed. Dedup cleanup removes only objects whose names match the exact
   15-character slab format ``SLB.%03X.%02X.%04X`` and whose
   ``rgw.dedup.attr.slab_epoch`` xattr does not belong to the active scan (or
   is absent on legacy untagged slabs). Non-slab objects and the dedup RADOS
   pool itself are never deleted.
2. **Leader-Fenced Scan Leases & Deterministic Stale-Slab Reaping (#75114):**
   Every scan atomically registers its active lease and monotonic epoch on
   ``perc.dedup.cluster["meta:active_scan"]``. Each slab written by
   ``store_slab()`` is atomically registered under ``slab:<slab_oid>`` (1PC
   fast path) and tagged with ``rgw.dedup.attr.slab_epoch``. Mid-scan slab
   removal unregisters processed slabs; scan abort marks ``active = false``
   while preserving slab entries; and scan startup / completion atomically
   reaps only slabs belonging to completed, aborted, or lease-expired scans
   without ever touching slabs owned by an unexpired active scan.
3. **Atomic Tail-Share Refcounts & Dedup/Mutate/Delete Mutual Exclusion (#72579):**
   Before hashing or splitting heads, dedup captures linearizable Snapshot
   Isolation timestamps for both source and target via ``librados-tso``
   ``alloc_read_ts()`` on ``perc.s3.obj.<bucket_id>.<oid>``. Foreground
   ``PutObject``, ``CopyObject``, zero-copy self-copy, and ``DeleteObject``
   atomically advance ``commit_ts`` (or write an MVCC tombstone) on
   ``perc.s3.obj.*``. Before modifying RADOS manifests, dedup commits a single
   multi-object Percolator transaction (TiKV Async Commit / 2PC) that
   atomically:

   * verifies both source and target are live and unmodified since their
     captured snapshot timestamps (aborting with ``-ECANCELED`` / ``-ENOENT``
     on any concurrent write, self-copy, or delete),
   * verifies every shared tail is non-deleted and increments its refcount +
     per-owner ``owner:<bucket_id>:<oid>[:<instance>]`` subkey under
     ``perc.dedup.tail.<hash>``, and
   * participates in the write set of both source and target ``perc.s3.obj.*``
     markers to enforce strict Snapshot Isolation write-write serialization.

   Replaced or deleted shared tails release their owner entry via
   ``dedup_release_tail()``, preserving shared tail objects while any live
   owner remains and rolling back Percolator ownership on any RADOS manifest
   failure.
4. **Exact-Mtime Self-Copy Guard:**
   In addition to ``ETAG``, ``ID_TAG``/``TAIL_TAG``, and ``BLAKE3`` xattr
   checks, ``init_cmp_pairs()`` enforces an exact high-precision mtime check
   (``cls_rgw_obj_check_mtime(..., CLS_RGW_CHECK_TIME_MTIME_EQ)``) on both
   source and target RADOS operations so zero-copy self-copy mutations that do
   not rotate tail tags are also rejected at the OSD layer.
5. **Fail-Closed Behavior:**
   When ``rgw_percolator_dedup`` is ``true``, backend/TSO/pool unavailability
   is mapped cleanly to ``-ERR_SERVICE_UNAVAILABLE`` (never colliding with
   logical ``-ENOENT`` or ``-ECANCELED``). Dedup scan registration, slab
   writes, stale-slab reaping, tail sharing, and tail release all fail closed
   rather than silently bypassing Percolator coordination.

Prerequisites
=============

1. Deploy at least one (two or more recommended for HA) :ref:`ceph-tso
   <librados-tso>` daemon in the configured ``rgw_percolator_tso_domain``
   (default ``"default"``).
2. Ensure ``cls_percolator`` is loaded on OSDs (enabled by default in
   ``osd_class_load_list`` and ``osd_class_default_list``).
3. Enable RGW dedup background threads (:confval:`rgw_enable_dedup_threads`).
4. Ensure RGW and ``radosgw-admin`` keyrings have MON read access
   (``mon 'allow r'``) for ``librados-tso`` leader discovery and read/write
   access on the Percolator coordination pool (the zone's ``control_pool`` by
   default, or ``rgw_percolator_pool``). Replicated pools work out of the box;
   erasure-coded pools require ``allow_ec_overwrites=true`` and
   ``allow_ec_optimizations=true`` (``supports_omap=true``).

Configuration Options
=====================

.. confval:: rgw_percolator_dedup
.. confval:: rgw_percolator_tso_domain
.. confval:: rgw_percolator_pool
.. confval:: rgw_percolator_lock_ttl_ms
.. confval:: rgw_percolator_tso_failover_timeout_ms
.. confval:: rgw_percolator_tso_transport

Enabling Percolator-Coordinated Deduplication
---------------------------------------------

.. code-block:: bash

   ceph config set client.rgw rgw_enable_dedup_threads true
   ceph config set client.rgw rgw_percolator_dedup true
   ceph config set client.rgw rgw_percolator_tso_domain default
   # Optional: also enable for radosgw-admin CLI commands (or set under global/client)
   ceph config set client rgw_percolator_dedup true
   # Optional: dedicate a separate RADOS pool instead of the zone control_pool
   ceph config set client.rgw rgw_percolator_pool rgw.percolator

Rolling Upgrades
----------------

Enabling ``rgw_percolator_dedup`` on clusters with existing objects or leftover
legacy slabs is safe:

* Untagged legacy ``SLB.*`` objects lacking ``rgw.dedup.attr.slab_epoch`` are
  cleanly removed during stale-slab sweeps while non-slab objects are untouched.
* Previously unshared or legacy tails without a ``perc.dedup.tail.*`` record
  allow normal ``cls_refcount`` cleanup when freed, and objects written before
  ``rgw_percolator_dedup`` was enabled are lazily initialized in
  ``perc.s3.obj.*`` on their first dedup or foreground mutation.

Testing
=======

* **Live Integration Workunit (``qa/workunits/rgw/test_rgw_percolator_dedup.py``):**
  Verifies end-to-end against a live RGW + ``ceph-tso`` cluster:

  * **Test 1 (#74945):** Dedup execution preserves the dedup/shared RADOS pool,
    keeps unrelated non-slab sentinel objects completely intact, populates
    ``perc.dedup.cluster``, and preserves deduplicated S3 object payloads.
  * **Test 2 (#75114):** Synthetic stale ``SLB.*`` slabs (simulating crashed or
    aborted scans) and newly generated scan slabs are deterministically reaped
    with zero leaked slabs while concurrent non-slab objects remain untouched.
  * **Test 3 (#72579):** Concurrent dedup execution racing with multi-threaded
    ``PutObject`` overwrites, cross-key ``CopyObject``, zero-copy
    ``MetadataDirective=REPLACE`` self-copies, and ``DeleteObject`` followed by
    immediate ``radosgw-admin gc process --include-all`` preserves exact bytes
    and SHA-256 digests on every surviving copy (both split-head and
    multi-stripe objects) while verifying ``perc.dedup.tail.*`` coordination
    records are active.
