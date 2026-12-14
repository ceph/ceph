.. _rgw-percolator-mpu:

=================================================
 Percolator-Guarded Multipart Upload Completions
=================================================

Ceph Object Gateway (RGW) can optionally guard S3 Multipart Upload (MPU) state
transitions with multi-object ACID transactions powered by
:ref:`librados-percolator <librados-percolator>` (``cls_percolator``) and
:ref:`librados-tso <librados-tso>` (``ceph-tso`` / ``TSOMonitor``).

Overview & Problem Statement
============================

Without a durable out-of-band state machine, RGW coordinates concurrent
``CompleteMultipartUpload``, ``AbortMultipartUpload``, and Lifecycle
``AbortIncompleteMultipartUpload`` operations primarily through a lease-based
``cls_lock`` on the multipart ``.meta`` object. Under failure conditions such
as:

* an RGW crash or network stall after writing the target head object and before
  deleting ``.meta`` (once the ``cls_lock`` lease expires),
* a post-head bucket-index or OLH failure leaving ``.meta`` behind, or
* a concurrent ``CompleteMultipartUpload`` retry racing with part re-uploads or
  version creation,

an ``AbortMultipartUpload`` or Lifecycle expiration pass can acquire the expired
``.meta`` lock and garbage-collect tail part objects that a live head object
still references, causing silent data loss. Additionally, once ``.meta`` is
deleted, idempotent ``CompleteMultipartUpload`` retries cannot reliably verify
the original upload if the target key was subsequently overwritten or deleted.

Enabling ``rgw_percolator_mpu_guard`` introduces a strictly linearizable,
durable Percolator state machine per upload:

.. code-block:: text

   ABSENT / OPEN  --->  COMPLETING(tag, version_id, etag, prefixes)  --->  COMPLETED (+ perc.s3.obj.*)
          |                  |
          |                  +---> OPEN  (ONLY on definite pre-write / precondition rejection)
          |
          +------------->  ABORTED

State Machine & Safety Properties
=================================

For every multipart upload ``(bucket_id, upload_id)``, RGW maintains:

* ``perc.s3.mpu.<bucket_id>.<upload_id>``: durable state (``OPEN``,
  ``COMPLETING``, ``COMPLETED``, ``ABORTED``) and encoded ``MpuStateRecord``
  carrying the unique completion ``tag`` (``RGW_ATTR_TAIL_TAG``), committed
  ``version_id``, multipart ``etag``, object ``size``, optional ``cksum``, and
  the compact set of selected part manifest prefixes.
* ``perc.s3.obj.<bucket_id>.<oid>``: completed head object marker keyed by
  ``version_id`` (or ``"null"`` for unversioned objects), committed atomically
  in the same multi-object Percolator transaction (TiKV Async Commit / 2PC) as
  the ``COMPLETING -> COMPLETED`` transition.

Key guarantees:

1. **Pre-Head Fencing (``OPEN -> COMPLETING``):**
   ``RadosMultipartUpload::complete()`` durably commits ``OPEN -> COMPLETING``
   before calling ``write_meta()`` on the target head object. Concurrent
   ``AbortMultipartUpload`` and Lifecycle ``AbortIncompleteMultipartUpload``
   atomically observe ``COMPLETING`` and refuse to GC parts (returning
   ``503 ServiceUnavailable`` / deferring LC).
2. **Deterministic Crash Recovery from ``COMPLETING``:**
   If a completion crashes or hits an ambiguous post-head error (e.g., bucket
   index or OLH failure) while in ``COMPLETING``, ``begin_complete()`` refuses
   to overwrite the existing ``COMPLETING`` intent (returning ``-EBUSY``). A
   retried ``CompleteMultipartUpload`` probes the exact recorded target head
   ``(bucket, oid, version_id)`` (with ``follow_olh = false``) for
   ``RGW_ATTR_TAIL_TAG == tag``. If present, it recovers forward
   ``COMPLETING -> COMPLETED``, restores ``processed_prefixes`` from the live
   head manifest so ``cleanup_orphaned_parts()`` never deletes live parts,
   deletes ``.meta``, and returns the exact original ``ETag`` and
   ``VersionId`` without ever creating a duplicate version.
3. **Safe Precondition Revert (``COMPLETING -> OPEN``):**
   Only when ``write_meta()`` proves the target RADOS head object was never
   mutated (e.g., ``If-None-Match: *`` or ``If-Match`` returning ``412
   PreconditionFailed``) does RGW revert ``COMPLETING(tag) -> OPEN``.
4. **Deferred Part-History GC:**
   When ``rgw_percolator_mpu_guard`` is enabled, GC of overwritten part
   prefixes (``past_prefixes``) is deferred until ``OPEN -> COMPLETING`` and
   the head write succeed, preventing a retried completion from GCing a prefix
   already referenced by an earlier crashed completion's head.
5. **Durable Idempotent Retries & Lifecycle Cleanup:**
   Read-only snapshots via ``librados-tso`` ``alloc_read_ts()`` serve
   idempotent ``CompleteMultipartUpload`` retries with exact ``ETag``,
   ``VersionId``, and checksum headers even after ``.meta`` is deleted and the
   target key is overwritten or deleted. Lifecycle expiration safely removes
   orphaned ``.meta`` objects for already-``COMPLETED`` uploads under
   ``cls_lock`` without ever GCing their parts.
6. **Fail-Closed Behavior:**
   When ``rgw_percolator_mpu_guard`` is ``true``, RGW never silently bypasses
   the guard if ``ceph-tso`` or the coordination pool is unreachable; requests
   fail closed with ``503 ServiceUnavailable`` without leaking ``.meta``
   uploads or mutating parts.

Prerequisites
=============

1. Deploy at least one (two or more recommended for HA) :ref:`ceph-tso
   <librados-tso>` daemon in the configured ``rgw_percolator_tso_domain``
   (default ``"default"``).
2. Ensure ``cls_percolator`` is loaded on OSDs (enabled by default in
   ``osd_class_load_list`` and ``osd_class_default_list``).
3. Ensure the RGW client keyring has MON read access (``mon 'allow r'``) for
   ``librados-tso`` leader discovery and read/write access on the Percolator
   coordination pool (the zone's ``control_pool`` by default, or
   ``rgw_percolator_pool``). Replicated pools work out of the box; erasure-coded
   pools require ``allow_ec_overwrites=true`` and
   ``allow_ec_optimizations=true`` (``supports_omap=true``).

Configuration Options
=====================

.. confval:: rgw_percolator_mpu_guard
.. confval:: rgw_percolator_tso_domain
.. confval:: rgw_percolator_pool
.. confval:: rgw_percolator_lock_ttl_ms
.. confval:: rgw_percolator_tso_failover_timeout_ms
.. confval:: rgw_percolator_tso_transport

Enabling the Guard
------------------

.. code-block:: bash

   ceph config set client.rgw rgw_percolator_mpu_guard true
   ceph config set client.rgw rgw_percolator_tso_domain default
   # Optional: dedicate a separate RADOS pool instead of the zone control_pool
   ceph config set client.rgw rgw_percolator_pool rgw.percolator

Rolling Upgrades
----------------

The guard is safe to enable on clusters with existing in-flight multipart
uploads. Uploads initiated before ``rgw_percolator_mpu_guard`` was enabled have
no prior ``perc.s3.mpu.*`` record (state ``ABSENT``); the first ``Complete`` or
``Abort`` atomically initializes and transitions the record through Percolator
using Snapshot Isolation first-committer-wins semantics.

Formal Verification & Testing
=============================

* **Formal P Model (``src/rgw/model/percolator_mpu/``):**
  Models ``PercolatorStore``, ``RadosCluster`` (expirable ``cls_lock``, part
  re-uploads, versioned/unversioned heads, head-race cancellation, post-head
  crashes), and concurrent ``Complete``/``Abort``/``Lifecycle``/mutator workers
  against ``NoDataLossSpec``, ``NoDuplicatePartOwnershipSpec``, and
  ``MutualExclusionAndIdempotencySpec``. Verified with PChecker: 4 buggy
  variants caught and 4 production matrices clean across 20,000 PCT-3
  schedules.
* **Live Integration Workunit (``qa/workunits/rgw/test_rgw_percolator_mpu.py``):**
  Exercises normal lifecycle, post-overwrite/delete idempotency, abort fencing,
  post-``COMPLETED`` stale-``.meta`` protection, injected post-head
  ``COMPLETING`` crash and forward recovery on unversioned and versioned
  buckets, ``If-None-Match: *`` revert, part re-upload ``past_prefixes``
  recovery, concurrent ``Complete`` vs ``Abort`` barrier stress races,
  Lifecycle ``AbortIncompleteMultipartUpload``, and live ``ceph-tso``
  ``SIGKILL`` failover.
