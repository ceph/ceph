.. _rgw-percolator-bucket-reshard:

=============================================================
 Percolator-Coordinated Bucket Lifecycle, Config & Resharding
=============================================================

Ceph Object Gateway (RGW) can optionally coordinate bucket lifecycle
operations, bucket configuration updates, dynamic/manual bucket index
resharding, and cross-bucket server-access logging source registries with
multi-object ACID transactions powered by
:ref:`librados-percolator <librados-percolator>` (``cls_percolator``) and
:ref:`librados-tso <librados-tso>` (``ceph-tso`` / ``TSOMonitor``).

Overview & Problem Statement
============================

Without multi-object ACID transactions, RGW stores bucket state across several
independent RADOS objects (bucket entrypoint, bucket instance metadata,
owner bucket directory, bucket index shards, and cross-bucket logging source
lists) coordinated via best-effort version checks and retry loops. Under
concurrency or crashes this allows several classes of anomalies:

* **Bucket lifecycle races:** concurrent ``CreateBucket`` requests can leave
  orphaned ``.bucket.meta.<bucket>:<id>`` instances or lose cross-owner
  ``BucketAlreadyExists`` errors; ``chown`` / ``relink`` updates across old
  owner, new owner, entrypoint, and instance are non-atomic; concurrent
  ``DeleteBucket`` vs reshard cutover can resurrect a deleted bucket.
* **Lost config updates & stale policy/state checks:** concurrent
  ``PutBucketVersioning``, ``PutBucketLifecycle``, ``DeleteBucketLifecycle``,
  ``PutBucketCors``, ``PutBucketPolicy``, and Swift container metadata updates
  can overwrite one another with request-start copies of ``bucket_attrs`` or
  bypass a concurrently enabled ``BlockPublicPolicy`` or Object Lock
  configuration (issues #74538, #73800, #73967, #74613).
* **Delete + recreate cross-rebind:** an in-flight bucket configuration update
  re-reading the bucket by name after the bucket was deleted and recreated by
  another owner can silently apply the old request to the new bucket instance
  (issue #74615).
* **Reshard generation ABA & orphaned shards:** if a failed reshard cleans up
  target generation ``G`` while a subsequent reshard reuses generation ``G``,
  the delayed ``clean_index(G)`` can delete a live generation's shards (issue
  #74686); mid-reshard bucket deletion can leave orphaned target shards or
  clobber ``bucket_info`` on ``-ENOENT`` refresh (issue #73997); and
  ``UpdateIndex::guard_reshard()`` retrying on ``-ENOENT`` without refreshing
  ``bucket_info`` can loop against stale ``binfo_cache`` entries.
* **Cross-bucket logging source write-skew:** concurrent ``PutBucketLogging``
  registrations targeting the same log bucket can lose sources or exceed
  ``max_sources`` via read-modify-write races (issue #74846).

Enabling ``rgw_percolator_bucket_reshard`` coordinates these transitions
through linearizable Snapshot Isolation multi-object transactions (1PC, TiKV
Async Commit, and 2PC).

Coordinated Objects & Safety Properties
=======================================

In the configured Percolator coordination pool (the zone's ``control_pool`` by
default, falling back to ``domain_root``, or overridden via
``rgw_percolator_pool``), RGW maintains five object families:

* ``perc.bucket.ep.<tenant>.<name>`` (key ``"ep"``): authoritative
  ``RGWBucketEntryPoint`` binding a bucket name to its active ``bucket_id`` and
  owner.
* ``perc.bucket.inst.<bucket_id>`` (key ``"inst"``): authoritative
  ``RGWBucketInfo`` (including index layout, versioning, Object Lock, quota,
  website config) and bucket attributes.
* ``perc.acct.buckets.<owner>`` (keys ``"b:<[tenant/]name>"``): owner bucket
  directory entries synchronized atomically with entrypoint/instance mutations.
* ``perc.bucket.reshard.<bucket_id>`` (key ``"gen"``): versioned reshard
  generation marker (``PercolatorReshardGenRecord`` v2) tracking
  ``current_gen``, ``target_gen``, ``reshard_state``, and a strictly monotonic
  ``next_gen``.
* ``perc.bucket.logsources.<log_bucket_id>`` (keys ``"meta:count"`` and
  ``"src:<source_bucket_key>"``): cross-bucket logging source registry enforcing
  ``max_sources`` with zero write-skew.

Key guarantees:

1. **Atomic Bucket Create, Delete, Chown & Relink:**
   ``RGWRados::create_bucket()`` atomically commits entrypoint
   (``AssertMode::NOT_EXISTS``), instance (``AssertMode::NOT_EXISTS``), owner
   directory entry, and initial reshard generation record in a single
   transaction before mirroring to legacy RADOS metadata, preventing orphaned
   instances and ensuring cross-owner ``CreateBucket`` races return ``409
   BucketAlreadyExists`` to the loser. ``RGWRados::delete_bucket()`` atomically
   tombstones all four records and returns any concurrently committed reshard
   layout so both old and target index shards are cleaned up.
   ``RadosBucket::chown()`` and ``RGWBucketAdminOp::link()`` atomically move
   ownership/name across both owners, entrypoint, and instance.
2. **Atomic Bucket Config Updates & Bucket-ID Guard (#74538, #73800, #74615, #73967, #74613):**
   ``atomic_modify_bucket_instance()`` and ``try_percolator_modify_bucket()``
   execute validation and mutation closures against the fresh committed
   snapshot on every retry, verify ``perc.bucket.ep`` is still alive and bound
   to the original ``bucket_id``, preserve concurrent reshard layout
   advancements, and commit both the verified entrypoint
   (``AssertMode::EXISTS`` via ``LOCK_PUT``) and ``perc.bucket.inst.<id>`` in
   one transaction. ``ScopedSkipBucketInstanceMirror`` prevents best-effort
   legacy mirroring from overwriting newer Percolator commits.
   ``RGWRados::try_refresh_bucket_info()`` is also guarded unconditionally
   against delete+recreate ``bucket_id`` mismatches (#74615).
3. **Atomic Reshard Cutover, Monotonic ``next_gen`` & ``guard_reshard`` Fix (#74686, #73997):**
   Before creating target index shards, ``init_target_layout()`` calls
   ``atomic_reshard_alloc_gen()`` to durably reserve a strictly monotonic
   generation from ``perc.bucket.reshard.<id>`` (``next_gen``), ensuring a
   reverted or crashed target generation is never reused. Each layout state
   transition (``init_target_layout``, ``change_reshard_state``,
   ``revert_target_layout``, ``commit_target_layout``) verifies entrypoint
   liveness, ``bucket_id``, ``current_gen``, ``reshard_state``, and
   ``target_index`` atomically via ``atomic_reshard_transition()``, aborting
   cleanly with ``-ENOENT`` on concurrent bucket deletion without resurrecting
   metadata. ``revert_target_layout()`` reverts metadata before deleting target
   shards, and copy-on-read + ``clean_index()`` cleanup on ``-ENOENT`` removes
   orphaned target shards cleanly. Unconditionally, ``guard_reshard()`` and
   ``block_while_resharding()`` refresh ``bucket_info`` on ``-ENOENT``
   (bypassing stale ``binfo_cache`` and fixing ``read_bucket_instance_info()``
   cache invalidation).
4. **Cross-Bucket Logging Source Registry (#74846):**
   ``update_bucket_logging_sources()`` atomically updates
   ``perc.bucket.logsources.<log_bucket_id>`` (``meta:count`` +
   ``src:<source_bucket_key>``), serializing concurrent registrations via MVCC
   write-write conflict on ``meta:count`` so ``max_sources`` is strictly
   enforced (returning ``-ENOSPC`` when full while keeping re-registration of
   an existing source idempotent), and synchronizes
   ``RGW_ATTR_BUCKET_LOGGING_SOURCES`` via ``try_percolator_modify_bucket()``.
5. **Fail-Closed Availability:**
   When ``rgw_percolator_bucket_reshard`` is ``true``, RGW never silently
   bypasses Percolator if ``ceph-tso`` or the coordination pool is unreachable.
   Backend and TSO errors (including missing TSO domain or pool ``-ENOENT``)
   are mapped to ``-ERR_SERVICE_UNAVAILABLE`` (HTTP ``503``) so backend outages
   never collide with logical ``-ENOENT`` (``404 NoSuchBucket``).

Prerequisites
=============

1. Deploy at least one (two or more recommended for HA) :ref:`ceph-tso
   <librados-tso>` daemon in the configured ``rgw_percolator_tso_domain``
   (default ``"default"``).
2. Ensure ``cls_percolator`` is loaded on OSDs (enabled by default in
   ``osd_class_load_list`` and ``osd_class_default_list``).
3. Ensure both ``radosgw`` and ``radosgw-admin`` client keyrings have MON read
   access (``mon 'allow r'``) for ``librados-tso`` leader discovery and
   read/write access on the Percolator coordination pool (the zone's
   ``control_pool`` by default, or ``rgw_percolator_pool``). Replicated pools
   work out of the box; erasure-coded pools require ``allow_ec_overwrites=true``
   and ``allow_ec_optimizations=true`` (``supports_omap=true``).

Configuration Options
=====================

.. confval:: rgw_percolator_bucket_reshard
.. confval:: rgw_percolator_tso_domain
.. confval:: rgw_percolator_pool
.. confval:: rgw_percolator_lock_ttl_ms
.. confval:: rgw_percolator_tso_failover_timeout_ms
.. confval:: rgw_percolator_tso_transport

Enabling the Feature
--------------------

Enable ``rgw_percolator_bucket_reshard`` for both ``radosgw`` and
``radosgw-admin`` (for example under ``client`` so administrative commands such
as ``radosgw-admin bucket reshard``, ``bucket chown``, ``bucket link``,
``bucket rm``, ``bucket stats``, and ``bucket logging flush`` participate in
the same Percolator transactions):

.. code-block:: bash

   ceph config set client rgw_percolator_bucket_reshard true
   ceph config set client rgw_percolator_tso_domain default
   # Optional: dedicate a separate RADOS pool instead of the zone control_pool
   ceph config set client rgw_percolator_pool rgw.percolator

Rolling Upgrades
----------------

Percolator reads distinguish three states for every key: ``FOUND`` (live
committed Percolator record), ``DELETED`` (authoritative committed
``WRITE_DELETE`` tombstone with ``commit_ts > 0``), and ``ABSENT`` (never
written in Percolator, ``commit_ts == 0``). Pre-upgrade buckets that have no
Percolator record yet return ``ABSENT`` and seamlessly fall back to legacy
RADOS metadata objects, while buckets created, modified, resharded, or deleted
after enabling ``rgw_percolator_bucket_reshard`` are served authoritatively
from linearizable read-only snapshots (``alloc_read_ts()``) and mirrored back
to legacy RADOS metadata.

Testing
=======

* **Bucket Lifecycle & Reshard Cutover Workunit
  (``qa/workunits/rgw/test_rgw_percolator_bucket_reshard.py``):**
  Exercises cross-owner and 8-way same-owner concurrent ``CreateBucket`` races,
  atomic ``bucket chown``, multi-generation reshard cutover with concurrent S3
  PUT writers (verifying ``guard_reshard`` refresh and zero lost objects),
  atomic delete + recreate-after-delete, and concurrent reshard vs S3
  ``DeleteBucket`` / ``bucket rm --purge-objects`` with zero resurrection or
  dangling Percolator locks.
* **Bucket Config, Monotonic ``next_gen`` & Logging Workunit
  (``qa/workunits/rgw/test_rgw_percolator_bucket_config_reshard.py``):**
  Exercises concurrent ``PutBucketVersioning``, ``PutBucketLifecycle``,
  ``DeleteBucketLifecycle``, ``PutBucketCors``, and ``PutBucketPolicy``
  updates, slow-body ``BlockPublicPolicy`` (#74538) and Object Lock vs
  ``SuspendVersioning`` (#74613) races, delete+recreate cross-rebind protection
  (#74615), fault-injected reshard revert monotonic ``next_gen`` advancement
  (#74686), mid-reshard bucket delete target-shard cleanup across all three
  reshard stages (#73997), and concurrent bucket logging source registration
  with atomic ``max_sources`` cap enforcement (#74846).
