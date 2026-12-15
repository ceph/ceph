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
     - Automatically chosen when all mutations target one ``(pool, oid)`` and ``allow_one_pc=true``. Commits atomically during ``prewrite`` without leaving locks. Falls back to 2PC if the object's Concurrency Manager is unsynced after PG peering. If ``min_commit_ts > max_commit_ts`` the OSD refuses the prewrite (nothing written) and the client sends it again with a fresh ``max_commit_ts`` window, at most ``ClientConfig::one_pc_bound_retries`` times (default 3, counted in ``TxnStats::one_pc_bound_retries``), then falls back to 2PC. After waiting on another transaction's lock the client also takes a fresh window.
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
* **Atomic counters (``add``):**
  ``txn.add(pool, oid, key, delta)`` adds a signed 64-bit ``delta`` to a
  counter stored as 8 bytes, little-endian two's complement. The OSD adds it to
  the key's newest committed value when the transaction prewrites (a missing
  or deleted key counts as 0), so concurrent adds to one key never conflict:
  they serialize on the key and none of them aborts, while a ``put`` or
  ``del`` of the key in another transaction still conflicts with them as
  usual. Several operations on one key in a transaction fold: ``add`` after
  ``add`` sums the deltas, ``add`` after ``put(v)`` becomes ``put(v + delta)``
  (``v`` must be 8 bytes, else ``-EBADMSG``), ``add`` after ``del`` becomes
  ``put(delta)``, and ``put`` or ``del`` after ``add`` replaces it. A folded sum
  that overflows returns ``-ERANGE``. ``get`` of a key with a pending ``add``,
  and ``scan`` over one, return ``-EINPROGRESS``: its value is only known once
  the transaction commits. After a successful ``commit()``,
  ``txn.add_result(pool, oid, key, value)`` returns the value the add wrote.
  ``commit()`` fails with ``-EBADMSG`` if the committed value is not 8 bytes
  and with ``-ERANGE`` if the sum overflows; nothing is written and the
  outcome is ``ABORTED``. An ``add`` carries no ``AssertMode``. All OSDs must
  run a ``cls_percolator`` with atomic add. ``add`` on a key ``lock_key`` was called on
  (with nothing else buffered for it since), and ``lock_key`` on a key with a
  pending ``add``, return ``-EINVAL``: an add skips the write-write conflict
  check the lock asks for. (After a ``put`` or ``del`` the key is an ordinary
  write and both calls fold as described.) C:
  ``rados_percolator_txn_add()`` and ``rados_percolator_txn_add_result()``.

  .. code-block:: cpp

     std::unique_ptr<Txn> txn;
     cli.begin(txn);
     txn->add("pool", "stats", "requests", 1);
     if (txn->commit() == 0) {
       int64_t now = 0;
       txn->add_result("pool", "stats", "requests", now);
     }

  ``txn.add_vec(pool, oid, key, deltas)`` is the vector form: the key holds
  ``n`` int64 elements (``n x 8`` bytes, ``1 <= n <= 32``) and element ``i`` of
  ``deltas`` is added to element ``i``; a missing or deleted key counts as ``n``
  zeros. Folding is element-wise; a buffered ``add``, ``add_vec`` or ``put`` of
  another length on the key returns ``-EBADMSG``, an empty or longer delta
  ``-EINVAL``. ``commit()`` returns ``-EBADMSG`` when the committed value has
  another length and ``-ERANGE`` when any element overflows (nothing written).
  ``txn.add_result_vec(pool, oid, key, values)`` returns the ``n`` elements
  written; ``add_result`` on a vector key returns ``-EBADMSG``. ``add`` is
  ``add_vec`` with ``n = 1``. Older OSDs refuse ``n > 1`` at commit with
  ``-EINVAL``. C: ``rados_percolator_txn_add_vec()`` and
  ``rados_percolator_txn_add_result_vec()``.
* **Sequence logs (``append``):**
  A log on one object is a *sequence key* holding the last number ``n`` (an
  8-byte counter), entry ``s`` at key ``prefix`` + ``s`` as 16 lowercase hex
  digits, and an optional *trim key*. ``txn.append(pool, oid, seq_key, prefix,
  value, trim_key)`` buffers an entry; at commit the OSD numbers the
  transaction's entries for the log consecutively after the newest ``n``, in
  call order, and writes them with the sequence key, all or nothing.
  Appenders never conflict with each other (like ``add``) and the numbers of
  committed entries are dense: the numbers of a rolled-back append are taken
  by the next one. After ``commit()``, ``txn.append_result(pool, oid, seq_key,
  first, count)`` returns the numbers taken. The first append fixes the log's
  prefix and trim key on the object; an append naming others fails at commit
  with ``-EINVAL``, and so does the first append of a log that would share
  keys with another log on the object: equal or nested prefixes, a sequence
  or trim key under the other log's prefix, or a sequence or trim key equal
  to the other log's sequence or trim key. A ``put`` of a log's own trim key
  in the same transaction as an append to it is allowed. Within the transaction ``get`` / ``scan`` of the sequence
  key or the entries, and ``log_list`` / ``log_trim`` of the log, return
  ``-EINPROGRESS``; ``put``, ``del``, ``add`` and ``lock_key`` on them return
  ``-EINVAL``; more than 256 entries per log and transaction ``-E2BIG``.

  A consumer keeps a cursor and reads with ``txn.log_list(pool, oid, seq_key,
  after, max_items, entries, last, trimmed_through, &more)`` (or
  ``Client::snapshot_log_list()`` / ``snapshot_log_list_async()``): entries
  ``max(after, trimmed_through) + 1 .. last`` at the transaction's snapshot,
  in order, at most ``max_items``. Every number up to ``last`` is either
  returned or at or below ``trimmed_through``; a reader whose cursor is below
  the trim point has missed what was trimmed. The read waits for or resolves
  locks on the sequence and trim keys like ``get``. ``txn.log_trim(pool, oid,
  seq_key, through)`` moves the trim point (an ordinary ``put`` of the trim
  key; never backwards, ``-ERANGE`` past ``last``, ``-EINVAL`` if the log has
  no trim key); MVCC GC then removes the entries at or below it. A plain
  ``get`` or ``scan`` of entries above the trim point at the transaction's
  snapshot behaves as for any key; entries at or below it may disappear from
  a plain ``get`` or ``scan`` at any time once GC has run, even within one
  transaction, so read entries with ``log_list``.

  **Cost:** appenders of one log serialize on the sequence key's lock. In 1PC
  (a single-object transaction) the lock is not held across calls; a 2PC or
  Async Commit append, or a 1PC append that falls back to 2PC, holds it from
  prewrite to commit, and every other appender waits. Ordinary writes to the
  sequence key or entry keys from other transactions are not refused and
  break the log, and so does a write that moves the trim key backwards or
  past the last number (``log_trim`` refuses both; a plain ``put``, ``del`` or
  ``add`` of the trim key is not checked). All OSDs must run a ``cls_percolator`` with sequence logs
  before any client appends. C: ``rados_percolator_txn_append()``,
  ``rados_percolator_txn_append_result()``,
  ``rados_percolator_txn_log_list()`` (free with
  ``rados_percolator_log_list_free()``) and ``rados_percolator_txn_log_trim()``.

  .. code-block:: cpp

     // Producer: append and learn the number.
     uint64_t first = 0;
     uint32_t count = 0;
     cli.run([&](Txn& t) -> int {
       ceph::bufferlist ev;
       ev.append("created bucket b1");
       return t.append(pool, "events", "seq", "ev/", ev, "trim");
     }, [&](Txn& t) { t.append_result(pool, "events", "seq", first, count); });

     // Consumer: read after the cursor.
     LogListResult page;
     if (cli.snapshot_log_list(pool, "events", "seq", cursor, 100, page) == 0) {
       for (auto& e : page.entries) { /* e.seq, e.value */ cursor = e.seq; }
       cursor = std::max(cursor, page.trimmed_through);
     }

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

Results of the attempt that committed (``on_commit``)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``run()`` creates a new ``Txn`` for every attempt, so values that exist only
after commit (``add_result()``, ``add_result_vec()``, ``append_result()``) are
read in a second callable, ``run(body, on_commit, max_retries, opts,
out_stats)``. ``on_commit(Txn&)`` is called with the attempt that committed,
once, after its ``commit()`` (or, read-only, its body) returned 0; never for an
aborted attempt, never when the outcome is ``UNKNOWN``, never when ``run()``
returns an error. It runs on the calling thread after ``out_stats`` is filled;
an exception it throws propagates out of ``run()`` (the transaction stays
committed). The signatures without it are unchanged.

.. code-block:: cpp

   int64_t total = 0;
   int r = cli.run([&](Txn& t) { return t.add(pool, "stats", "requests", 1); },
                   [&](Txn& t) { t.add_result(pool, "stats", "requests", total); });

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

Non-Blocking Submission
-----------------------

Every call above blocks its thread: on OSD round trips, on back-off while it
waits for another transaction's lock, and on ``librados-tso``, which during a
timestamp-service failover retries for up to ``tso_failover_timeout_ms``
(30 seconds by default). A caller that runs on an event loop must not make
those calls on the loop's thread. For such callers the ``Client`` offers a
callback-based submission API:

.. code-block:: cpp

   // Asynchronous counterpart of run(): conflict retry, never retried once
   // the outcome is TxnOutcome::UNKNOWN.
   int Client::run_async(TxnBody body,                 // std::function<int(Txn&)>
                         TxnCompletion on_complete,    // void(int r, TxnStats)
                         int max_retries = 20,
                         TxnOptions opts = {});
   int Client::snapshot_get_async(const std::string& pool, const std::string& oid,
                                  const std::string& key,
                                  SnapshotGetCompletion on_complete);
                                  // void(int r, SnapshotGetResult)
   int Client::snapshot_scan_async(const std::string& pool, const std::string& oid,
                                   const std::string& prefix, uint32_t max_items,
                                   SnapshotScanCompletion on_complete);
                                   // void(int r, SnapshotScanResult)
   AsyncPoolStats Client::async_stats() const;

``SnapshotGetResult`` carries ``value``, ``found``, ``read_ts`` and
``commit_ts``; ``SnapshotScanResult`` carries ``items``, ``more`` and
``read_ts``: the out-parameters of the blocking calls. The completion of
``run_async(body, on_commit, on_complete, max_retries, opts)`` takes an
``on_commit`` (``TxnOnCommit``, see *Results of the attempt that committed*):
it runs on the worker thread that ran the committed attempt's body, with no
library lock held, before ``on_complete(0, stats)``; if it throws,
``on_complete`` gets ``-EIO`` with outcome ``COMMITTED``.

``run_async()`` receives what ``run()`` would have returned and stored in
``*out_stats``.

The calls follow the librados aio convention. They return at once. A negative
return means the request was **not** accepted and its completion will never
run:

* ``-EBUSY``: ``async_threads + async_queue_max`` requests are already
  outstanding (see below).
* ``-ESHUTDOWN``: the ``Client`` is being destroyed.
* ``-EINVAL``: empty body or completion.
* ``-EAGAIN``: no worker thread could be started.

On ``0`` the completion runs exactly once, on a library thread, never inside
the submitting call:

.. code-block:: cpp

   int r = cli.run_async(
       [pool](Txn& txn) -> int {          // runs on a library thread
         return txn.put_str(pool, "obj-a", "k", "v");
       },
       [](int r, TxnStats stats) {        // runs on a library thread, once
         // hand the result back to the caller's own event loop here
       });
   if (r < 0) {
     // not accepted (-EBUSY, -ESHUTDOWN, ...): the completion never runs
   }

With ``run_async()`` the body outlives the submitting call, so it must own
what it uses (capture by value or by ``shared_ptr``). The body and the
completion are stored in ``std::function``, so they must be copyable: wrap a
move-only capture, for example in a ``shared_ptr``.

Threading Model
~~~~~~~~~~~~~~~

* **Where the work runs.** Each ``Client`` owns a pool of at most
  ``ClientConfig::async_threads`` worker threads (default 16). A ``Client``
  that never submits asynchronously starts no thread; the first submissions
  start workers one at a time, as requests find no idle worker. The body, the
  whole commit protocol, lock back-off and every ``librados-tso`` call run on
  a worker, where blocking is acceptable. The completion runs on the worker
  that ran the request, right after it. Keep completions short: hand the
  result to the caller's own executor or queue and return.
* **What it does and does not give.** The submitting thread is never blocked,
  and a stuck timestamp service or a crashed coordinator's lock can tie up at
  most ``async_threads`` library threads, never the caller's. It does not
  make the transaction logic asynchronous: every request in progress occupies
  one worker for its whole duration, so **at most** ``async_threads``
  **requests are in progress at once**; the rest wait in the queue.
* **Bound.** At most ``async_threads + async_queue_max`` requests (default
  16 + 64) are outstanding: accepted, completion not yet started. Beyond that,
  submission fails at once with ``-EBUSY`` instead of building a backlog, for
  example while the timestamp service is down.
* **Queue timeout.** With ``ClientConfig::async_queue_timeout_ms`` set (0, the
  default, means no limit), a request that a worker picks up more than that
  long after it was accepted is completed with ``-ETIMEDOUT`` without running
  its body (``stats.outcome == ABORTED``); ``AsyncPoolStats::queue_timeouts``
  counts them. Requests already running are not interrupted.
* **The caller's context.** Inside the body, the caller's ``optional_yield``
  and anything else bound to the caller's executor must not be used, because
  the body runs on a library thread; blocking calls made there take
  ``null_yield``.
* **Re-entrancy.** A body or a completion may submit further requests; that
  never blocks. A body must not wait for a request it submitted itself: with
  every worker doing the same, nothing would be left to run it.
* **Exceptions.** If a body throws, the attempt is abandoned before commit
  (nothing is written) and the completion gets ``-EIO`` with
  ``stats.outcome == ABORTED``; the exception object is dropped. If the
  library itself throws, the completion gets ``-EIO`` with outcome
  ``UNKNOWN``. An exception thrown by a completion is caught and counted in
  ``AsyncPoolStats::completion_exceptions``; the worker carries on.
* **Destruction.** ``~Client()`` refuses new submissions with
  ``-ESHUTDOWN``, lets the requests in progress finish (their completions get
  their real result), completes every request still queued once with
  ``-ESHUTDOWN`` without running its body, and returns only after every
  completion has returned. It may therefore wait for as long as the slowest
  request in progress (up to ``tso_failover_timeout_ms`` during an outage).
  A completion may submit while the ``Client`` is being destroyed (it gets
  ``-ESHUTDOWN``) and may destroy the ``Client`` itself: the remaining queued
  requests are then completed with ``-ESHUTDOWN`` on that worker before the
  destructor returns, and the worker exits after the completion returns. A
  body must not destroy its ``Client``.
* **Timestamp service.** In UDP mode, ``librados-tso`` keeps one socket per
  calling thread; the fixed pool keeps their number bounded.

Sizing the pool: ``async_threads`` must cover the requests that are normally
in progress at once, about the request rate times the transaction latency
(2,000 transactions per second at 5 ms each keep 10 workers busy), with room
for requests that wait on locks. ``async_queue_max`` decides how long a
request may wait before callers are told ``-EBUSY``: during a timestamp-service
outage each request holds its worker for up to ``tso_failover_timeout_ms``, so
the last queued request completes after about
``(async_queue_max / async_threads + 1) * tso_failover_timeout_ms``. Keep the
queue a small multiple of the thread count, and set
``async_queue_timeout_ms`` to about the time after which callers give up (for
RGW, below the client request timeout), so that a backlog built up during an
outage is shed with ``-ETIMEDOUT`` instead of starting transactions nobody
waits for any more. ``async_stats()`` reports the
number of threads started, requests running and queued, and the counts of
accepted, rejected and completed requests.

Coroutine Callers (``optional_yield``)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Ceph's own Boost.Asio code (RGW) can use the in-tree, not installed, header
``src/percolator/percolator_async.h``:

.. code-block:: cpp

   #include "percolator/percolator_async.h"

   int r = rados::percolator::run(client, y, [&](Txn& txn) -> int {
     return txn.put_str(pool, oid, key, value);
   }, max_retries, opts, &stats);

   // With on_commit (runs where the body runs; its exception propagates):
   r = rados::percolator::run(client, y, body,
                              [&](Txn& txn) { txn.add_result(pool, oid, key, v); });

   r = rados::percolator::snapshot_get(client, y, pool, oid, key, bl, found);
   r = rados::percolator::snapshot_scan(client, y, pool, oid, prefix, items,
                                        max_items, &read_ts, &more);

With a yield context in ``y``, the request is submitted asynchronously and the
coroutine is suspended; it resumes on its own executor, and the pending
request holds work on that executor so its ``io_context`` does not run out of
work. With ``null_yield`` the blocking call is made. In both modes the
arguments, results and out-parameters are those of the blocking calls, a
body's exception propagates to the caller, and because the coroutine stays
suspended until the request is done, the body may capture the caller's locals
by reference. The body still runs on a library worker, not on the caller's
executor: it must not use ``y`` (pass ``null_yield`` to blocking calls made
in it), and like the completion it must be copyable. When the ``Client`` refuses the request (``-EBUSY``,
``-ESHUTDOWN``), the call returns that error. Cancellation is not supported.
The header also provides the Asio initiating functions ``async_run()``,
``async_snapshot_get()`` and ``async_snapshot_scan()`` for any completion
token.

The C ABI has no asynchronous counterpart.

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

``cls_percolator`` keeps old MVCC versions in OMAP to serve snapshots, so
applications with key churn must collect them periodically. Use
``Client::gc_run()`` (or the ``ceph-percolator-tool gc`` command, below), which
runs the whole procedure over complete pools:

.. code-block:: cpp

   GcRunOptions o;
   o.pools = {"accounts", "orders"};  // EVERY pool a transaction may span
   GcRunReport rep;
   int r = cli.gc_run(o, &rep);
   // r == 0: rep.objects_removed, rep.versions_removed, ...
   // r == -ERANGE: the safe point is too recent for the OSDs; nothing collected
   // other r < 0: pass 1 did not complete (nothing collected) or some objects
   //   failed in pass 2; rep.notes says why

Transaction age limit
~~~~~~~~~~~~~~~~~~~~~

GC is safe because no transaction may run for longer than
``osd_percolator_max_txn_age`` (``L``, default 3600 s). The OSDs enforce it on
their own clocks:

* a ``prewrite`` whose ``start_ts`` is older than ``L`` is refused, and the
  transaction is aborted (``-ESTALE``, ``TxnOutcome::ABORTED``; whatever was
  already prewritten is rolled back). A prewrite the transaction already made
  (its lock, commit or rollback record is there, e.g. ``commit()`` called
  again after a lost reply) is not refused: it gets its earlier answer. If GC
  may have collected the transaction's own records (``start_ts`` at or below
  the object's GC safe point, or older than the 24-hour removal horizon) the
  outcome cannot be told: ``-ESTALE`` with ``TxnOutcome::UNKNOWN``, which
  ``Client::run()`` does not retry;
* a ``get`` or ``scan`` whose snapshot is older than ``L`` is refused with
  ``-ESTALE``. When the object does not exist (no class method runs then) the
  client decides: it refuses snapshots older than 24 hours, or than its own
  ``osd_percolator_max_txn_age`` if that is smaller, using the larger of the
  timestamp's age on the wall clock and, for a timestamp it allocated itself,
  the time since it did;
* every form of GC (``gc``, ``gc_all``, ``gc_run``, ``scan_locks`` from
  ``gc_run``) is refused for a safe point younger than ``L`` plus
  ``osd_percolator_gc_safety_margin`` (``M``, default 300 s).

``Client::run()`` retries ``-ESTALE`` with a new timestamp. ``L`` is at most
86400 s. ``gc_run`` reads both options only to choose its safe point; if its
values are smaller than the OSDs', the OSDs refuse that safe point
(``-ERANGE``) and nothing is collected. ``M`` must cover the disagreement
between any two clocks involved: those of the OSDs, of the clients and the lead
of the TSO timeline over the wall clock (at most ``window_ms`` after a
failover). Raise ``L`` only after pausing GC for at least the increase: objects
GC has removed records from refuse older reads and writes by their
``G:safe_point``, but other objects have only the age limit to protect them.

What gc_run does
~~~~~~~~~~~~~~~~

1. Chooses the safe point: ``now - L - M - clock_slack_ms`` on the client's
   clock (also capped below the current TSO timestamp), or
   ``GcRunOptions::safe_point`` if given, which is checked the same way.
2. Pass 1 lists every object of every pool and resolves each lock with
   ``start_ts <= safe_point`` through the normal recovery path, without waiting
   for live transactions. A lock that cannot be resolved now lowers the
   *effective* safe point below its ``start_ts``.
3. Only if pass 1 saw every object, pass 2 lists the pools again and collects
   each object at the effective safe point (the ``gc_object`` class method,
   in bounded pages), then removes objects that collection has emptied
   (``remove_if_empty``). Objects without Percolator state are never changed,
   and an emptied object that also holds other data (bytes, xattrs, an OMAP
   header or other OMAP keys) is kept.

Per run, an object with nothing to collect costs a lock scan and one read-only
check per page of keys, and no write; an object with garbage additionally the
write that collects each page that has some, and one read to see whether it
is now empty (plus its removal, once the removal horizon allows it). Memory use is bounded by one listing
page and one key page per object; any
number of ``gc_run`` instances may run at once, also with transactions.
``GcRunOptions::dry_run`` changes nothing and reports what pass 2 would do (all
locks found count as unresolved). Pools must be listed completely: a
transaction whose lock sits in a pool that is not listed can be left
unrecoverable (``-ENOTRECOVERABLE``) by collecting its primary.

An emptied object is removed only once the newest safe point at which GC
removed anything from it is more than 25 hours old (a 24 hour horizon plus one
hour for clock disagreement); until then a run reports it in
``objects_kept_recent`` and a later run removes it. That keeps the answer to a
read of a missing object right whatever the client's configuration: a
snapshot younger than 24 hours that finds the object missing reads "not
found" correctly, an older one is refused with ``-ESTALE``. After removal, a
later transaction on the object starts like any new object (its first commit
uses 2PC). ``osd_percolator_debug_removal_horizon`` shortens the horizon for
tests only.

Command-line tool
~~~~~~~~~~~~~~~~~

.. code-block:: bash

   ceph-percolator-tool gc --pool accounts --pool orders [--domain D] \
       [--dry-run] [--keep-empty] [--safe-point TS] [--format json]

The tool (in ``ceph-common``) prints the ``GcRunReport`` and exits 0 on
success, 1 if collection failed or was refused, and 2 on a usage error.

Per-object primitives
~~~~~~~~~~~~~~~~~~~~~

``Client::resolve_locks(pool, oid, safe_point)``, ``Client::gc()`` and
``Client::gc_all()`` remain for applications that track their objects
themselves. They are subject to the same age limits (``-ERANGE`` for a safe
point too recent) and stamp each object they remove records from. The order is
part of the protocol:

1. **Resolve locks.** Call ``resolve_locks()`` on **every** object that
   transactions may have written. It commits or rolls back, as each
   transaction's primary key decides, every lock with
   ``start_ts <= safe_point``.
2. **Collect.** Only when phase 1 has succeeded everywhere, call ``gc()`` or
   ``gc_all()`` with the same ``safe_point``.

The commit record on a transaction's primary key is the only durable evidence
that the transaction committed, and ``gc()`` removes commit records. A lock
that a crashed coordinator left on another object can only be resolved while
that record exists, which is what phase 1 does. ``resolve_locks()`` returns
``-ETIMEDOUT`` when it keeps finding locks of live transactions at or below
the safe point: choose an older safe point, or wait, and do not collect.
These primitives never remove objects.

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

``rados_percolator_gc_run(cli, pools, num_pools, safe_point, dry_run, &report)``
is the C form of ``Client::gc_run()`` (``safe_point = 0`` chooses it
automatically; ``report`` may be ``NULL``). The per-object primitives follow
the same two phases as in C++: ``rados_percolator_resolve_locks()`` on every
transactional object, then ``rados_percolator_gc()``.

Error Codes
===========

* ``0`` — success (including ``commit()`` on an empty or read-only transaction).
* ``-ECANCELED`` — Snapshot Isolation write-write conflict or rolled-back
  transaction; safe to retry when ``stats().outcome == TxnOutcome::ABORTED``.
* ``-EEXIST`` — ``AssertMode::NOT_EXISTS`` precondition failed.
* ``-ENOENT`` — ``AssertMode::EXISTS`` precondition failed (or pool missing).
* ``-EINPROGRESS`` — ``get`` of a key with a pending ``add`` in the same
  transaction, or ``scan`` over one; ``get`` / ``scan`` of a log's keys,
  ``log_list`` or ``log_trim`` of a log after ``append`` to it.
* ``-EBADMSG`` — ``add`` / ``add_vec``: the key's value (buffered or committed)
  is not a counter of the delta's length; ``append``: the sequence key is not
  an 8-byte counter. From ``commit()`` the transaction is aborted.
* ``-ERANGE`` — ``add``: the counter would overflow int64 (buffered fold or
  at commit; from ``commit()`` the transaction is aborted); ``log_trim`` past
  the last number.
* ``-ENOTCONN`` — ``add_result`` / ``append_result`` before the transaction
  committed.
* ``-E2BIG`` — ``append``: more than 256 entries for one log in one
  transaction.
* ``-EIO`` — ``log_list``: an entry the log's numbers say must be there is
  missing (the log was written to outside ``append``).
* ``-EROFS`` — mutating call (``put``, ``put_str``, ``del``, ``add``, ``lock_key``) on a
  read-only snapshot transaction.
* ``-EFBIG`` — value length exceeds the 16 MiB per-key limit.
* ``-EINVAL`` — invalid parameter (empty key/oid/pool, invalid enum/struct size,
  unconnected handle, moved-from or already-finalized transaction); from
  ``commit()``: an ``append`` naming another prefix or trim key than the log's
  first append, the first ``append`` of a log whose layout conflicts with
  another log on the object, or appends to two such logs in one transaction
  (the prefixes are equal or nest; one log's sequence key or trim key is
  under the other's prefix; or one log's sequence key or trim key equals the
  other's sequence key or trim key), or a mutation an OSD does not know (an older OSD and a vector
  ``add`` or an ``append``).
* ``-ETIMEDOUT`` — lock resolution exceeded ``max_lock_resolve_attempts`` or
  ``librados-tso`` could not reach a leader within ``tso_failover_timeout_ms``.
  From ``resolve_locks()``: transactions at or below the safe point are still
  running.
* ``-ENOTRECOVERABLE`` — a lock belongs to a transaction whose outcome was
  garbage-collected before the lock was resolved (see *MVCC Garbage
  Collection*). The lock stays until an operator resolves it.
* ``-ESTALE`` — the transaction's timestamp is older than
  ``osd_percolator_max_txn_age``, a snapshot read is older than an object's
  GC safe point, or a snapshot older than 24 hours read an object that does
  not exist. The transaction is aborted (``Client::run()`` retries it),
  unless ``commit()`` reports ``TxnOutcome::UNKNOWN``: then a prewrite was
  refused at or below an object's GC safe point, where an earlier attempt may
  have committed, and it is not retried.
* ``-ERANGE`` — from GC: the safe point is younger than
  ``osd_percolator_max_txn_age`` plus ``osd_percolator_gc_safety_margin``.
  Nothing was collected.
* ``-E2BIG`` — a read below a key's newest version had to pass more than
  65,536 rollback or lock records; read at a newer snapshot or collect the
  key's history.
* ``-EBUSY`` — returned by an asynchronous submission when
  ``async_threads + async_queue_max`` requests are already outstanding; the
  request was not accepted.
* ``-ETIMEDOUT`` (asynchronous requests) — also the completion of a request
  that waited longer than ``async_queue_timeout_ms`` for a worker; its body
  never ran.
* ``-ESHUTDOWN`` — an asynchronous submission made while the ``Client`` is
  being destroyed (not accepted), or the completion of a request that was
  still queued when ``~Client()`` ran (its body never ran).
* ``-EIO`` — also the result of an asynchronous request whose body threw
  (outcome ``ABORTED``) or during which the library threw (outcome
  ``UNKNOWN``).
