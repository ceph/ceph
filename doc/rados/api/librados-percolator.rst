.. _librados-percolator:

====================================================================
 librados-percolator (Multi-Object ACID Transactions over RADOS)
====================================================================

``librados-percolator`` provides linearly-ordered, ACID multi-object
Snapshot Isolation (SI) transactions across arbitrary RADOS objects,
placement groups, and pools.

It combines:

* **``cls_percolator``** — an in-OSD RADOS object class storing MVCC locks,
  writes, and values in per-object OMAP with a bounded in-memory Concurrency
  Manager and PG peering-interval guard,
* **``librados-tso``** — Ceph's MON-coordinated :ref:`Timestamp Oracle
  <librados-tso>` (``ceph-tso`` / ``TSOMonitor``) supplying linearly-ordered
  64-bit hybrid timestamps (``alloc_ts``, ``alloc_ts_batch``, and
  ``alloc_read_ts``), and
* **``librados-percolator.so.1``** — a public C++ (``<rados/librados_percolator.hpp>``)
  and C ABI (``<rados/librados_percolator.h>``) transaction coordinator linking
  strictly against ``librados.so.2`` and ``librados-tso.so.1`` with no private
  Ceph internal dependencies.

``cls_percolator`` is loaded by default on OSDs (in ``osd_class_load_list``
and ``osd_class_default_list``) and every mutating RPC reply fits in at most
37 bytes, working out-of-the-box under Ceph's default
``osd_max_write_op_reply_len`` (64 bytes) on both **replicated** and **OMAP-enabled
erasure-coded (EC)** pools.

Transaction Modes
=================

``librados-percolator`` automatically selects the fastest safe commit protocol
for each transaction, falling back cleanly when concurrency or PG peering
conditions require it:

.. list-table:: Comparison of ``librados-percolator`` Execution Modes
   :header-rows: 1
   :widths: 18 16 14 14 38

   * - Mode
     - Scope
     - OSD Write RTTs
     - TSO RPCs
     - When Used & Fallback Behavior
   * - **1PC (One-Phase Commit)**
     - Single RADOS object (1+ keys)
     - **1**
     - **2** (``start_ts``, ``max_commit_ts``)
     - Automatically chosen when all mutations target one ``(pool, oid)`` and ``allow_one_pc=true``. Commits atomically during ``prewrite`` without leaving locks. Falls back to 2PC if the object's Concurrency Manager is unsynced after PG peering or if ``min_commit_ts > max_commit_ts``.
   * - **TiKV Async Commit**
     - Multi-object / multi-PG / multi-pool
     - **2** (prewrite primary -> parallel secondaries; durable upon prewrite) + primary/secondary commit finalization
     - **2** (``start_ts``, ``max_commit_ts``)
     - Automatically chosen for multi-object writes when ``use_async_commit=true``. Prewrites primary then secondaries in parallel via ``aio_operate``; once all prewrites succeed with ``min_commit_ts <= max_commit_ts``, the transaction is durably committed at ``max(min_commit_ts)`` with zero post-prewrite TSO RTT, then finalizes primary and secondaries in parallel. Falls back to 2PC if any participant cannot guarantee ``min_commit_ts <= max_commit_ts`` or has an unsynced PG interval.
   * - **Classic Percolator 2PC**
     - Multi-object / multi-PG / multi-pool
     - **2** (prewrite primary -> parallel secondaries) + primary commit + parallel secondary commit
     - **2** (``start_ts``, ``commit_ts``)
     - Used for single-object writes when ``allow_one_pc=false``, multi-object writes when ``use_async_commit=false``, or on automatic fallback from 1PC/Async Commit. Prewrites primary then secondaries in parallel, allocates a fresh ``commit_ts`` from ``librados-tso``, commits primary (the atomic commit point), then commits secondaries in parallel.
   * - **Read-Only Snapshot**
     - Arbitrary keys/objects
     - **0**
     - **1** (shared ``alloc_read_ts``)
     - Opened via ``begin_read_only()``, ``snapshot_get()``, or ``snapshot_scan()``. Uses ``librados-tso``'s shared ``alloc_read_ts()`` (which shares one snapshot timestamp across concurrent readers) and rejects any mutating call with ``-EROFS``.

Isolation Semantics & Preconditions
===================================

* **External Consistency (Linearizable Snapshot Isolation):**
  If transaction ``T1`` finishes committing (in wall-clock time) before
  transaction ``T2`` begins, then ``T1.commit_ts < T2.start_ts`` and ``T2`` is
  guaranteed to observe all of ``T1``'s writes. Read-only snapshots via
  ``alloc_read_ts()`` enjoy the same External Consistency guarantee.
* **Atomic Visibility:**
  Readers either observe all writes of a multi-object transaction or none of
  them, even across OSD failures, PG peering, client crashes, and ``ceph-tso``
  failovers.
* **First-Committer-Wins (Write-Write Conflicts):**
  If two concurrent transactions attempt to modify the same ``(pool, oid, key)``,
  one succeeds and the other receives ``-ECANCELED`` (write-write conflict) and
  can retry cleanly using ``Client::run()`` (which only retries when
  ``stats().outcome == TxnOutcome::ABORTED``, never on ``TxnOutcome::UNKNOWN``).
* **Preventing Write Skew (``lock_key``):**
  Under Snapshot Isolation, two transactions reading overlapping keys and
  writing disjoint keys can race unless they explicitly materialize a conflict
  on a shared key. Call ``txn.lock_key(pool, oid, key)`` (equivalent to SQL
  ``SELECT ... FOR UPDATE``) on any read-only invariant key that must not be
  concurrently modified.
* **Atomic Key Preconditions (``AssertMode``):**
  Each ``put()``, ``put_str()``, or ``del()`` accepts an optional
  ``AssertMode`` checked atomically at ``prewrite`` time:

  * ``AssertMode::NONE`` — unconditional write.
  * ``AssertMode::NOT_EXISTS`` — fail with ``-EEXIST`` if a live version of the
    key already exists (atomic exclusive create / unique index insert).
  * ``AssertMode::EXISTS`` — fail with ``-ENOENT`` if the key does not currently
    exist (atomic update / delete-if-present).

Prerequisites
=============

1. **Active ``ceph-tso`` domain:**
   Start at least one (two or more for HA) :ref:`ceph-tso <librados-tso>`
   daemons in the configured ``tso_domain`` (default ``"default"``) and ensure
   your client user has read access to MON TSO status (``mon 'allow r'`` or
   ``mon 'profile tso'``) plus OSD pool read/write access.
2. **Pool configuration:**
   * **Replicated pools** work with default settings.
   * **Erasure-coded (EC) pools** require OMAP support enabled on the pool:

     .. code-block:: bash

        ceph osd pool set <ec-pool> allow_ec_overwrites true
        ceph osd pool set <ec-pool> allow_ec_optimizations true
        ceph osd pool get <ec-pool> supports_omap   # must report true

C++ API Usage
=============

Include ``<rados/librados_percolator.hpp>`` and link with
``-lrados-percolator -lrados-tso -lrados``.

Atomic Multi-Object Transfer with Automatic SI Retry
----------------------------------------------------

.. code-block:: cpp

   #include <iostream>
   #include <rados/librados.hpp>
   #include <rados/librados_percolator.hpp>

   using namespace rados::percolator;

   int transfer(librados::Rados& cluster, const std::string& pool,
                const std::string& from_oid, const std::string& to_oid,
                int64_t amount) {
     ClientConfig cfg;
     cfg.tso_domain = "default";
     Client cli(&cluster, cfg);

     TxnStats stats;
     int r = cli.run([&](Txn& txn) -> int {
       ceph::bufferlist from_bl, to_bl;
       bool from_found = false, to_found = false;

       int rc = txn.get(pool, from_oid, "balance", from_bl, from_found);
       if (rc < 0) return rc;
       rc = txn.get(pool, to_oid, "balance", to_bl, to_found);
       if (rc < 0) return rc;
       if (!from_found || !to_found) return -ENOENT;

       int64_t from_bal = std::stoll(from_bl.to_str());
       int64_t to_bal   = std::stoll(to_bl.to_str());
       if (from_bal < amount) return -EINVAL;

       ceph::bufferlist new_from, new_to;
       new_from.append(std::to_string(from_bal - amount));
       new_to.append(std::to_string(to_bal + amount));

       rc = txn.put(pool, from_oid, "balance", new_from);
       if (rc < 0) return rc;
       return txn.put(pool, to_oid, "balance", new_to);
     }, 32 /* max_retries */, TxnOptions{}, &stats);

     if (r == 0) {
       std::cout << "Committed start_ts=" << stats.start_ts
                 << " commit_ts=" << stats.commit_ts
                 << " 1pc=" << stats.used_one_pc
                 << " async=" << stats.used_async_commit << "\n";
     }
     return r;
   }

Read-Only Linearizable Snapshots
--------------------------------

Use ``begin_read_only()`` (or the one-shot helpers ``snapshot_get()`` /
``snapshot_scan()``) for consistent multi-object reads. Because read-only
transactions call ``librados-tso``'s shared ``alloc_read_ts()``, concurrent
readers do not consume unique write timestamps:

.. code-block:: cpp

   std::unique_ptr<Txn> rtxn;
   int r = cli.begin_read_only(rtxn);
   if (r == 0) {
     int64_t total = 0;
     for (const auto& oid : account_oids) {
       ceph::bufferlist val;
       bool found = false;
       r = rtxn->get(pool, oid, "balance", val, found);
       if (r < 0) break;
       if (found) total += std::stoll(val.to_str());
     }
   }

``Txn::scan()`` lists the keys of one object that start with a prefix, in key
order, at the transaction's snapshot. It returns at most ``max_items`` keys
(default 1,000) and reports through ``out_more`` whether the listing goes on;
continue with ``start_after`` set to the last key returned. A scan is never
shortened silently, whatever the number of keys, deleted keys or bytes
involved:

.. code-block:: cpp

   std::string after;
   bool more = true;
   while (more) {
     std::map<std::string, ceph::bufferlist> page;
     r = rtxn->scan(pool, oid, "acct/", page, 500, after, &more);
     if (r < 0) break;
     for (const auto& [key, val] : page) {
       // ...
       after = key;
     }
   }

``Client::snapshot_scan()`` is the one-shot form: it returns the first
``max_items`` keys and sets ``out_more``; to page through a larger listing at
a single snapshot, use ``begin_read_only()`` and ``Txn::scan()`` as above.

Explicit Mode Control & Sharing an External TSO Client
------------------------------------------------------

* Pass an existing ``rados::tso::Client*`` to ``Client(&rados, external_tso, cfg)``
  to share UDP sockets and leader discovery state across multiple subsystems.
* Set ``TxnOptions::use_async_commit = false`` and ``allow_one_pc = false`` to
  force classic 2PC on a specific transaction.
* Call ``cli.sync_object_max_ts(pool, oid)`` to proactively prime an object's
  Concurrency Manager after pool creation or PG recovery (this also happens
  automatically after any unsynced fallback when
  ``ClientConfig::auto_sync_after_fallback`` is ``true``).

MVCC Garbage Collection
-----------------------

Because ``cls_percolator`` retains historical MVCC versions in OMAP to serve
concurrent snapshots, applications with high key churn should periodically
collect them. A collection at ``safe_point`` has two phases, and the order is
part of the protocol:

1. **Resolve locks.** Call ``Client::resolve_locks(pool, oid, safe_point)`` on
   **every** object that transactions may have written. It commits or rolls
   back, as each transaction's primary key decides, every lock with
   ``start_ts <= safe_point``.
2. **Collect.** Only when phase 1 has succeeded everywhere, call
   ``Client::gc()`` or ``Client::gc_all()`` with the same ``safe_point``.

The commit record on a transaction's primary key is the only durable evidence
that the transaction committed, and ``gc()`` removes commit records. A lock
that a crashed coordinator left on another object can only be resolved while
that record exists, which is what phase 1 does.

``safe_point`` must be older than the ``start_ts`` of every transaction that
is still running, read-only or read-write. ``resolve_locks()`` returns
``-ETIMEDOUT`` when it keeps finding locks of live transactions at or below
the safe point: choose an older safe point, or wait, and do not collect.

.. code-block:: cpp

   uint64_t now_ts = 0;
   cli.tso_client()->alloc_read_ts(now_ts);
   // Keep about 10 minutes of history. The upper bits of a timestamp follow
   // the wall clock only loosely (each ceph-tso failover can move them ahead by
   // up to window_ms), so keep the horizon well above the longest transaction
   // plus a few failovers.
   const uint64_t retention = 600000ULL << 18;
   const uint64_t safe_point = (now_ts > retention) ? (now_ts - retention) : 0;

   // Phase 1: every transactional object, not only the ones collected below.
   for (const auto& oid : all_transactional_oids) {
     int r = cli.resolve_locks(pool, oid, safe_point);
     if (r < 0) return r;  // -ETIMEDOUT: safe point too recent; do not collect
   }

   // Phase 2
   GcStats gc_stats;
   cli.gc_all(pool, oid, "balance", safe_point, &gc_stats);

If the order is not kept, nothing is silently lost: each object remembers the
highest safe point it has been collected at, and a lock whose transaction can
no longer be traced (its primary key has neither a lock nor a record, at or
below that mark) is left in place. Reads and writes that meet such a lock fail
with ``-ENOTRECOVERABLE`` until an operator who knows the transaction's outcome
applies it (the ``resolve_lock`` class method).

``gc()`` caps each OSD op at 1,024 versions (returning ``has_more = true`` if
additional batches remain) and holds any terminal ``DELETE`` tombstone until
every older version has been removed so deleted keys can never be resurrected
by a partial GC pass.

C ABI Usage
===========

Include ``<rados/librados_percolator.h>`` and link with ``-lrados-percolator``.
The C ABI borrows the caller's connected ``rados_t`` handle without taking
ownership—``rados_percolator_client_destroy()`` leaves the caller's ``rados_t``
connected and usable:

.. code-block:: c

   #include <rados/librados.h>
   #include <rados/librados_percolator.h>
   #include <string.h>

   int example_c_txn(rados_t cluster, const char* pool) {
     rados_percolator_client_options_t copts;
     rados_percolator_client_options_init(&copts);
     copts.tso_domain = "default";

     rados_percolator_client_t cli = NULL;
     int r = rados_percolator_client_create(cluster, &copts, &cli);
     if (r < 0) return r;

     rados_percolator_txn_t txn = NULL;
     r = rados_percolator_txn_begin(cli, NULL, &txn);
     if (r == 0) {
       const char* v = "hello";
       r = rados_percolator_txn_put(txn, pool, "obj-a", "k1", v, strlen(v),
                                    RADOS_PERCOLATOR_ASSERT_NOT_EXISTS);
       if (r == 0) {
         r = rados_percolator_txn_commit(txn);
         if (r == 0) {
           rados_percolator_txn_stats_t st;
           memset(&st, 0, sizeof(st));
           st.struct_size = sizeof(st);
           rados_percolator_txn_get_stats(txn, &st);
         }
       }
       rados_percolator_txn_destroy(txn);
     }

     rados_percolator_client_destroy(cli);
     return r;
   }

Garbage collection through the C ABI follows the same two phases as in C++:
``rados_percolator_resolve_locks()`` on every transactional object, then
``rados_percolator_gc()``.

Error Codes
===========

* ``0`` — success (including ``commit()`` on an empty or read-only transaction).
* ``-ECANCELED`` — Snapshot Isolation write-write conflict or rolled-back
  transaction; safe to retry when ``stats().outcome == TxnOutcome::ABORTED``.
* ``-EEXIST`` — ``AssertMode::NOT_EXISTS`` precondition failed.
* ``-ENOENT`` — ``AssertMode::EXISTS`` precondition failed (or pool missing).
* ``-EROFS`` — mutating call (``put``, ``put_str``, ``del``, ``lock_key``) on a
  read-only snapshot transaction.
* ``-EFBIG`` — value length exceeds the 16 MiB per-key limit.
* ``-EINVAL`` — invalid parameter (empty key/oid/pool, invalid enum/struct size,
  unconnected handle, moved-from or already-finalized transaction).
* ``-ETIMEDOUT`` — lock resolution exceeded ``max_lock_resolve_attempts`` or
  ``librados-tso`` could not reach a leader within ``tso_failover_timeout_ms``.
  From ``resolve_locks()``: transactions at or below the safe point are still
  running.
* ``-ENOTRECOVERABLE`` — a lock belongs to a transaction whose outcome was
  garbage-collected before the lock was resolved (see *MVCC Garbage
  Collection*). The lock stays until an operator resolves it.
* ``-E2BIG`` — a read below a key's newest version had to pass more than
  65,536 rollback or lock records; read at a newer snapshot or collect the
  key's history.
