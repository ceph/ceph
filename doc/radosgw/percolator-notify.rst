.. _rgw-percolator-notify:

====================================================
 Percolator-Backed Persistent Bucket Notifications
====================================================

Ceph Object Gateway (RGW) can optionally coordinate persistent bucket
notification two-phase commit (2PC) reservations with linearizable ACID
transactions powered by :ref:`librados-percolator <librados-percolator>`
(``cls_percolator``) and :ref:`librados-tso <librados-tso>` (``ceph-tso`` /
``TSOMonitor``).

Overview & Problem Statement
============================

For persistent S3 bucket notifications, RGW uses a two-phase protocol around
each object mutation:

1. ``publish_reserve()`` reserves capacity on the target persistent topic
   queue shard (default 4 KiB) before writing the object.
2. ``publish_commit()`` enqueues the encoded notification event upon success
   (re-reserving if the encoded event exceeds the initial reservation), or
   ``publish_abort()`` releases the reservation if the operation fails.

Without linearizable reservation accounting and inline reclamation, two
well-known failure modes can occur on persistent notification queues:

* **Reserved space leaks (``#72212``):** under high concurrency, aborted
  streaming uploads, or crash/retry paths, stale reservation accounting in
  ``cls_2pc_queue`` can drift or accumulate until reservations exhaust the
  128 MiB queue cap (causing ``503 SlowDown`` / ``-ERR_RATE_LIMITED``) even
  when the queue holds no live entries.
* **Expired reservation on long-running uploads (``#74862``):** if an upload
  lasts longer than ``stale_reservations_period`` (120 seconds), the periodic
  cleanup pass expires and removes its reservation while the upload is still
  in flight. When the upload completes and calls ``publish_commit()``, the
  asynchronous ``cls_2pc_queue_commit`` fails with ``-ENOENT`` and silently
  drops the notification.

Enabling ``rgw_percolator_notify`` layers a linearizable Percolator
reservation and accounting state machine over every persistent topic queue
shard alongside ``cls_2pc_queue``:

.. code-block:: text

   publish_reserve()  --->  res:<id> + reserved_size += bytes (inline expiry reap on full)
         |
         +--- publish_commit() --->  delete res:<id>, committed_size += actual_bytes
         |                           (or atomic reap + direct commit if already expired,
         |                            paired with sync cls_2pc_queue commit + re-reserve)
         |
         +--- publish_abort()  --->  idempotent delete res:<id>, saturating reserved_size -= bytes

State Layout & Safety Properties
================================

For every persistent notification queue shard ``<queue_shard_name>``, RGW
maintains a Percolator object in ``rgw_percolator_pool`` (defaulting to the
zone's ``control_pool``):

* **Object:** ``perc.notify.queue.<queue_shard_name>`` (SHA-256 hashed with
  prefix ``perc.notify.queue.h:`` if the shard name exceeds OSD object name
  limits)
* **Key ``meta:state``:** encoded ``PercolatorNotifyQueueState`` tracking
  ``reserved_size``, ``committed_size``, ``max_size``, and monotonic
  ``next_res_id``.
* **Key ``res:<res_id>``:** encoded ``PercolatorNotifyReservation`` tracking
  ``bytes``, ``expire_epoch_sec``, and ``topic_name``.

All write operations execute as single-object Percolator transactions
(1PC / Async Commit fast path) via ``rados::percolator::Client::run()`` and
always mutate ``meta:state`` with data writes (never ``LOCK_ONLY`` on the
primary key).

Key guarantees:

1. **Inline Expiry Reclamation & Zero-Drift Accounting (``#72212``):**
   Whenever ``reserved_size + committed_size + bytes > max_size`` during
   ``notify_atomic_reserve()`` (or for oversized commits), RGW atomically scans
   ``res:*``, deletes expired entries (``expire_epoch_sec <= now_sec``), and
   authoritatively recomputes ``reserved_size`` from the surviving live entries
   inside the same transaction—permanently eliminating reservation leaks.
   When Percolator confirms capacity, RGW also performs an inline
   ``cls_2pc_queue_expire_reservations`` retry if the underlying 2PC queue
   reports ``-ENOSPC``.
2. **Transparent Commit After Reservation Expiry (``#74862``):**
   In ``notify_atomic_commit()``, if ``res:<res_id>`` was already expired and
   reaped while a slow streaming or multipart upload was in flight, RGW
   atomically reaps any other expired entries, verifies capacity for
   ``actual_bytes``, and increments ``committed_size`` in a single transaction
   while signaling ``out_was_reaped = true``. In ``publish_commit()``, aged
   (``age > ttl / 2``) or reaped reservations perform a synchronous
   ``cls_2pc_queue_commit`` and transparently re-reserve on ``-ENOENT`` so no
   notification is dropped.
3. **Exact Idempotent Aborts & Compensation:**
   ``notify_atomic_abort()`` deletes ``res:<res_id>`` with saturating
   subtraction on ``reserved_size``; double-aborts or aborts after expiry or
   commit are clean no-ops. If a downstream ``cls_2pc_queue`` operation fails
   synchronously after a Percolator reserve or commit, RGW immediately
   compensates via ``abort()`` or ``dequeue()``.
4. **Queue Drain, Periodic Reap, and Topic Cleanup:**
   ``Manager::process_queue()`` atomically decrements ``committed_size`` when
   entries are delivered and removed (and accounts for migrated entries),
   ``Manager::cleanup_queue()`` periodically reaps expired Percolator
   reservations using ``rgw_percolator_notify_reservation_ttl_sec``, and
   ``remove_persistent_topic()`` removes ``meta:state`` and all ``res:*`` keys
   in bounded batches so topic recreation starts clean.
5. **Fail-Closed Behavior:**
   When ``rgw_percolator_notify`` is ``true``, RGW never silently bypasses
   Percolator coordination on persistent topics if ``ceph-tso`` or the
   coordination pool is unreachable; backend/TSO errors map to
   ``-ERR_SERVICE_UNAVAILABLE`` (HTTP ``503 ServiceUnavailable``) and never
   collide with logical queue capacity rejections (``-ENOSPC`` -> HTTP ``503
   SlowDown`` / ``-ERR_RATE_LIMITED``). Buckets without matching persistent
   notifications incur zero Percolator overhead.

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

.. confval:: rgw_percolator_notify
.. confval:: rgw_percolator_tso_domain
.. confval:: rgw_percolator_pool
.. confval:: rgw_percolator_lock_ttl_ms
.. confval:: rgw_percolator_tso_failover_timeout_ms
.. confval:: rgw_percolator_tso_transport
.. confval:: rgw_percolator_notify_reservation_ttl_sec
.. confval:: rgw_percolator_notify_max_queue_size

Enabling Percolator Notifications
---------------------------------

.. code-block:: bash

   ceph config set client.rgw rgw_percolator_notify true
   ceph config set client.rgw rgw_percolator_tso_domain default
   # Optional: dedicate a separate RADOS pool instead of the zone control_pool
   ceph config set client.rgw rgw_percolator_pool rgw.percolator
   # Optional: customize reservation TTL (default: 120 seconds)
   ceph config set client.rgw rgw_percolator_notify_reservation_ttl_sec 120

Rolling Upgrades
----------------

``rgw_percolator_notify`` is opt-in (default ``false``) and safe to enable on
clusters with existing persistent topics and in-flight uploads. Queue shards
that do not yet have a ``perc.notify.queue.*`` object initialize their
``meta:state`` record atomically on first reserve or commit, and any in-flight
upload reserved before the flag was enabled commits cleanly through the
direct-commit path.

Testing
=======

* **Live Integration Workunit (``qa/workunits/rgw/test_rgw_percolator_notify.py``):**
  Exercises a live RGW instance configured with ``rgw_percolator_notify=true``
  against an embedded HTTP push receiver:

  * **Test 1 (``#72212``):** concurrent valid PUTs interleaved with
    ``BadDigest`` (400), ``PreconditionFailed`` (412 via ``If-None-Match: *``),
    and abruptly truncated streaming PUTs, followed by large-metadata (>4 KiB)
    PUTs and concurrent DELETEs—verifying 100% delivery of valid events, zero
    spurious events from aborted/failed PUTs, and full topic queue drain to
    zero entries, zero bytes, and zero reservations.
  * **Test 2 (``#74862``):** delayed streaming PUTs (holding open past
    reservation aging/TTL) and multi-step multipart uploads (completed and
    aborted) interleaved with concurrent foreground PUTs and aborts—verifying
    transparent commit/re-reserve without lost notifications or leaked
    reservations.

  To exercise full post-TTL expiration and re-reservation rapidly during
  testing, lower ``rgw_percolator_notify_reservation_ttl_sec`` (for example to
  ``3`` seconds) and run:

  .. code-block:: bash

     RGW_NOTIFY_RESERVATION_TTL_SEC=3 \
       python3 qa/workunits/rgw/test_rgw_percolator_notify.py \
       --endpoint http://localhost:8000
