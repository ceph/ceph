.. _dev-percolator:

====================================================================
 Multi-Object Transactions (cls_percolator & librados-percolator)
====================================================================

This document describes the internal architecture, OMAP schema, concurrency
control invariants, wire protocol, and formal verification suite for Ceph's
Percolator multi-object transaction stack. For application usage and C/C++
examples, see :ref:`librados-percolator`.

Architecture Overview
=====================

The transaction stack is split cleanly into three layers with zero dependency
on internal RGW or ``libceph-common`` headers in the public client library:

1. **Timestamp Oracle (``librados-tso`` / ``ceph-tso`` / ``TSOMonitor``):**
   Supplies linearly-ordered 64-bit hybrid timestamps (``alloc_ts``,
   ``alloc_ts_batch``, and shared ``alloc_read_ts``) with strictly disjoint
   failover windows committed by ``ceph-mon``. See :ref:`dev-tso`.
2. **In-OSD Object Class (``src/cls/percolator/``):**
   ``libcls_percolator.so`` implements single-object atomic MVCC state
   transitions over RADOS OMAP, paired with a per-OSD bounded-LRU Concurrency
   Manager and a PG peering-interval hook (``cls_get_pg_interval``) wired into
   both Classic OSD (``src/osd/objclass.cc``) and Crimson OSD
   (``src/crimson/osd/objclass.cc``).
3. **Coordinator Library (``src/percolator/`` -> ``librados-percolator.so.1``):**
   Implements client-driven 1PC, TiKV-style Async Commit, classic 2PC,
   parallel secondary prewrite/commit/resolution via ``librados::AioCompletion``,
   and lock recovery. Shares wire types with ``cls_percolator`` through a
   self-contained versioned little-endian codec in
   ``src/cls/percolator/cls_percolator_types.h`` built strictly on public
   ``ceph::bufferlist``.

OMAP Key Layout
===============

Every transactional RADOS object stores its MVCC columns inside standard RADOS
OMAP (compatible with both BlueStore/MemStore replicated pools and OMAP-enabled
EC pools with ``allow_ec_overwrites=true`` and ``allow_ec_optimizations=true``):

.. code-block:: text

   K:<key>                                 -> 1-byte marker ("1") (directory index for prefix scan & GC)
   L:<8-hex-keylen>:<key>                  -> LockRecord (active transaction lock + optional short value <= 256 B)
   W:<8-hex-keylen>:<key>:<16-hex-~cts>    -> WriteRecord (PUT / DELETE / ROLLBACK / LOCK + start_ts + overlapped_rollback)
   D:<8-hex-keylen>:<key>:<16-hex-~sts>    -> raw value bytes (only when value.length() > 256 bytes)

Key design properties:

* **O(1) Newest-First Seek:**
  ``~ts`` (bitwise complement formatted as 16 lowercase hex digits) orders
  timestamps descending in RocksDB / OMAP lexicographic order. Point reads
  (``get``) seek directly to ``W:<len>:<key>:<~read_ts>`` in a single OMAP
  prefix lookup regardless of how many thousands of historical versions exist.
* **Prefix-Collision Freedom:**
  Encoding ``<8-hex-keylen>:`` before ``<key>`` guarantees that keys containing
  colons or prefixes of other keys can never alias each other's lock, write, or
  data ranges.
* **Short-Value Inlining:**
  Values ``<= 256`` bytes are stored inline inside ``LockRecord::short_value``
  and copied into ``WriteRecord::short_value`` on commit, eliminating the extra
  ``D:`` OMAP write and read for small metadata records.

Concurrency Manager & PG Peering-Interval Guard
===============================================

Both **1PC** and **TiKV Async Commit** compute a transaction's ``commit_ts``
directly on the OSD during ``prewrite`` as:

.. code-block:: text

   calc_min_ts = max(op.min_commit_ts, cm.max_ts + 1, op.start_ts + 1)

External Consistency requires that ``cm.max_ts`` on every participating object
reflect **every** prior snapshot read (``get`` / ``scan``) and commit served
for that object—otherwise a 1PC or Async Commit transaction could choose a
``commit_ts <= read_ts`` for a read that already returned ``NOT_FOUND``,
violating linearizability.

``cls_percolator`` enforces this across OSD restarts, memory pressure, and PG
peering (including A -> B -> A primary flaps) via three invariants:

1. **Unconditional Read ``max_ts`` Update:**
   Every ``get`` and ``scan`` updates ``cm.max_ts = max(cm.max_ts, read_ts)``
   *before* checking locks or versions—without marking the object as synced.
2. **PG Peering-Interval Guard (``cls_get_pg_interval``):**
   Each OSD maintains a 64-stripe bounded-LRU Concurrency Manager (capped at
   65,536 entries per OSD) keyed by ``(pool, nspace, oid, snap)``. Keying per
   object rather than per PG is required because RADOS short-circuits ``-ENOENT``
   reads before invoking ``cls_percolator_get``; keying per object guarantees
   that an object created after a missing read starts unsynced. Each entry
   records ``pg_seed`` and ``synced_interval`` from ``cls_get_pg_interval()``
   (the PG's ``info.history.same_interval_since``).

   If a PG undergoes peering (including A -> B -> A where OSD A becomes primary
   again with stale RAM), ``same_interval_since`` strictly increases, so
   ``entry.synced_interval != cur_interval`` detects the peering immediately
   and forces ``prewrite`` to fall back to classic 2PC until the client runs
   ``sync_max_ts`` with a fresh TSO timestamp. Evicting an entry under LRU
   pressure safely drops its synced bit and falls back to 2PC with zero safety
   loss.
3. **Bounded ``max_commit_ts`` via ``alloc_ts_batch``:**
   Before sending 1PC or Async Commit prewrites, ``PercolatorClient`` reserves
   a contiguous window ``[base, base + N - 1]`` (default ``N = 16``) via a
   single ``librados-tso`` ``alloc_ts_batch()`` UDP RPC and sets
   ``max_commit_ts = base + N - 1``. Because the TSO server atomically advances
   ``next_ts`` past ``max_commit_ts``, any subsequent transaction's ``start_ts``
   or ``read_ts`` is guaranteed ``> max_commit_ts``. If any OSD computes
   ``calc_min_ts > op.max_commit_ts``, it rejects Async Commit / 1PC on that
   participant and falls back to classic 2PC.

Recovery Safety Mechanisms
==========================

* **Primary vs. Secondary Async Commit Fallback (No Split-Brain):**
  If a secondary falls back to 2PC (``use_async_commit = false``) while the
  primary kept an Async Commit lock, a crashing coordinator could otherwise
  leave a lock resolver thinking the secondary is missing or non-async.
  ``check_secondary_locks`` returns ``STATUS_NON_ASYNC_LOCK`` whenever it finds
  a lock belonging to ``start_ts`` with ``use_async_commit == false``. Upon
  seeing ``STATUS_NON_ASYNC_LOCK``, the resolver re-invokes ``check_txn_status``
  on the primary with ``fallback_2pc = true``, which atomically forces the
  primary onto the classic 2PC commit/rollback path.
* **Overlapped Rollback Protection:**
  Because ``W:`` records are keyed by ``commit_ts`` (or ``start_ts`` for
  rollbacks), a rollback for transaction ``T2`` (``start_ts = S``) could land on
  the exact same timestamp slot as an unrelated committed transaction ``T1``
  whose ``commit_ts == S``. Instead of overwriting ``T1``'s ``WriteRecord``,
  ``cls_percolator`` sets ``overlapped_rollback = true`` on ``T1``'s existing
  ``WriteRecord`` and checks that flag during ``find_txn_write_record()`` and
  prewrite conflict checks.
* **Idempotent 1PC & Prewrite Retry (``WRITE_LOCK``-Aware):**
  ``LOCK_ONLY`` mutations write an explicit ``WRITE_LOCK`` commit record
  (skipped by snapshot reads and existence assertions) so primary/secondary
  recovery and idempotent retries remain unambiguous even when ``LOCK_ONLY``
  keys participate in multi-object or 1PC transactions. If a client's 1PC
  prewrite commits on the OSD but the reply is lost in flight, a retransmission
  scans past any newer commits down to ``start_ts`` and returns
  ``STATUS_ONE_PC_COMMITTED`` (or ``STATUS_ALREADY_COMMITTED`` for 2PC/Async)
  with the original ``commit_ts`` instead of raising a spurious self-conflict.
  Idempotent retries of live locks return existing lock metadata without
  mutating OMAP, preserving ``fallback_2pc`` and pushed ``min_commit_ts``.
* **Resurrection-Proof Multi-Batch GC:**
  ``cls_percolator_gc`` caps OMAP deletions at 1,024 write records per OSD op
  (returning ``has_more = true``) to avoid OSD op timeouts on deep histories.
  If the newest version at or below ``safe_point`` is a ``WRITE_DELETE``
  tombstone, GC retains that tombstone until ``!hit_limit`` (all older versions
  are gone), then deletes both the tombstone and the ``K:<key>`` directory
  entry. Active locks with ``lock.start_ts <= safe_point`` abort GC for that
  key to protect uncommitted writers.

Wire Protocol & Stock 64-Byte Returnvec Compatibility
=====================================================

Ceph's ``PrimaryLogPG`` caps ``OPERATION_RETURNVEC`` output buffers for
mutating OSD ops at ``osd_max_write_op_reply_len`` (default **64 bytes**) so
replies remain compact in the PG log.

``cls_percolator`` satisfies this limit unconditionally without requiring any
OSD configuration override:

* Every RPC performs full Phase-A validation *before* issuing any OMAP write.
  Conflict or error replies (which may carry a ``conflict_key`` or
  ``LockRecord``) leave ``ctx->op_t`` empty, so ``PrimaryLogPG`` does not cap
  their reply length.
* Every mutating reply omits optional conflict/lock payloads
  (``has_blocking_lock = false``, ``has_lock = false``), keeping all mutating
  reply sizes strictly ``<= 37`` bytes:

  * ``PrewriteReply`` (``STATUS_OK``): 37 bytes
  * ``CheckTxnStatusReply`` (rollback or 2PC bump): 32 bytes
  * ``SyncMaxTsReply``: 24 bytes
  * ``CheckSecondaryLocksReply``: 23 bytes
  * ``CommitReply`` (``STATUS_OK``): 19 bytes
  * ``RollbackReply`` / ``ResolveLockReply`` / ``GcReply``: 15 bytes
* ``LockRecord::for_conflict_reply()`` strips both ``short_value`` and
  ``secondaries`` from ``get``/``scan``/``prewrite`` conflict replies so
  uncommitted payloads are never leaked and conflict replies never amplify
  secondary lists. Crimson OSD's ``PG::run_executer`` is aligned with Classic
  OSD to enforce ``osd_max_write_op_reply_len`` across all subops post-execution
  whenever the compound request actually mutates state (``!txn.empty()``).

Formal Verification & Testing
=============================

Formal P Model (``src/percolator/model/``)
------------------------------------------

The state machines in ``cls_percolator`` and ``PercolatorClient`` are formally
modeled in `P <https://p-org.github.io/P/>`_ under ``src/percolator/model/``
with three safety specifications (``PSpec/SafetySpecs.p``):

1. ``ConservationAndAtomicitySpec`` — total balance conservation across
   concurrent multi-shard transfers and snapshot readers.
2. ``ExternalConsistencySpec`` — strict Herlihy–Wing real-time ordering across
   all committed transactions and read-only snapshots.
3. ``NoSplitBrainDecisionSpec`` — no transaction can ever observe both a
   committed and rolled-back decision across shards.

The suite includes **6 buggy regression cases** (each proven to trigger a
specification violation via PChecker) covering:

* missing ``max_ts`` update on read (``tcBuggyNoMaxTsOnRead``),
* missing PG peering-interval guard under A -> B -> A primary flap
  (``tcBuggyNoIntervalGuard``),
* unbounded Async Commit without ``max_commit_ts`` (``tcBuggyUnboundedAsyncCommit``),
* clobbering a committed record on overlapped rollback
  (``tcBuggyClobberOverlappedRollback``),
* omitting rollback tombstones on missing locks
  (``tcBuggySkipRollbackTombstone``), and
* ignoring ``STATUS_NON_ASYNC_LOCK`` during Async Commit recovery
  (``tcBuggyNonAsyncSecondaryRollback``),

paired with **4 full fixed matrices** (``tcFixedFullFaultMatrix``,
``tcFixedNonAsyncAndOverlapped``, ``tcFixedMaxCommitTsBound``, and
``tcFixed1pcAndFreshObj`` covering 1PC, M4 ``-ENOENT`` fresh-object creation,
``auto_sync_after_fallback``, and late-prewrite tombstone fencing) verified
clean across 5,000 PCT-3 schedules each.

Live Integration & Teuthology Suites
------------------------------------

* ``ceph_test_rados_percolator`` (``src/percolator/test_rados_percolator.cc``):
  11-test live protocol, crash recovery, overlapped rollback, deep-history GC,
  C ABI, wire-hardening, and adversarial regression suite.
* ``ceph_test_rados_percolator_bank`` (``src/percolator/test_rados_percolator_bank.cc``):
  256-account multi-PG bank workload mixing 1PC, Async Commit, and 2PC writers
  with ``alloc_read_ts()`` snapshot sum readers, JSONL operation logging, and
  an offline Herlihy–Wing External Consistency checker.
* ``qa/workunits/percolator/test_rados_percolator.py``:
  Self-contained harness validating replicated pools, 2+1 OMAP-enabled EC pools,
  and live ``ceph-tso`` ``SIGKILL`` failover mid-bank-workload.
* ``qa/suites/rados/percolator/`` and
  ``qa/suites/rados/thrash/workloads/percolator_bank.yaml``:
  Teuthology thrash suites combining ``thrashosds``, PG growth/shrink, and
  messenger failures across replicated and 2+1 EC pools.
