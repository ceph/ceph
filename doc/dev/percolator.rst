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

   K:<key>                                 -> directory entry for prefix scan & GC; its value names the key's
                                              newest data version (commit_ts of the latest PUT / DELETE, 0 = none)
   L:<8-hex-keylen>:<key>                  -> LockRecord (active transaction lock + optional short value <= 256 B)
   W:<8-hex-keylen>:<key>:<16-hex-~cts>    -> WriteRecord (PUT / DELETE / ROLLBACK / LOCK + start_ts + overlapped_rollback)
   D:<8-hex-keylen>:<key>:<16-hex-~sts>    -> raw value bytes (only when value.length() > 256 bytes)
   G:safe_point                            -> highest safe point at which GC removed a record of this object
                                              (written only by a GC call that removes something)
   R:<sequence key>                        -> SeqRegistry of a sequence log (entry prefix, trim key); not
                                              versioned, see "Sequence log"

Key design properties:

* **Newest-First Seek:**
  ``~ts`` (bitwise complement formatted as 16 lowercase hex digits) orders
  timestamps descending in RocksDB / OMAP lexicographic order, so a seek to
  ``W:<len>:<key>:<~read_ts>`` lands on the newest record at or below
  ``read_ts`` however many versions exist.
* **Reads Do Not Walk Rollback Records:**
  The record a seek lands on need not be a version: every rolled-back
  transaction and every ``LOCK_ONLY`` commit leaves a ``W:`` record that
  carries no data, and a key that is contended or that keeps being locked can
  collect any number of them above its newest value. The ``K:`` entry therefore
  records the ``commit_ts`` of the key's newest ``PUT`` or ``DELETE``. Data
  versions of a key are committed in increasing ``commit_ts`` order (its lock,
  or the 1PC write-conflict check, serializes them), so the entry is simply
  overwritten by each of them; rollback and lock records only create it, with
  ``0``, when the key has none. ``get``, ``scan`` and the prewrite existence
  assertions read at or above the newest data version in the common case and
  fetch that version directly. Only a read *below* the newest data version (an
  old snapshot) walks records downwards, and gives up with ``-E2BIG`` after
  65,536 of them. A ``K:`` value written before this scheme (the single byte
  ``"1"``) means "unknown" and selects the walk; the next data commit of the
  key replaces it.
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
   pressure drops its synced bit, so the object falls back to 2PC until it is
   synced again. The entry's ``max_ts`` must survive the eviction, though:
   ``sync_max_ts`` only raises ``max_ts`` to the timestamp its client
   allocated *before* sending it, and a snapshot read with a later ``read_ts``
   may have been served, and its entry evicted, in the meantime. Each stripe
   therefore keeps the highest ``max_ts`` it has evicted
   (``CmStripe::evicted_max_ts``), and every entry created in that stripe
   starts from it. The floor is deliberately coarse: after an eviction, a
   read at an unusually high timestamp can hold the objects of its stripe
   (1/64 of the OSD's) on 2PC, by making ``calc_min_ts`` exceed
   ``max_commit_ts``, until the timeline has passed that timestamp.

   All of this presumes that snapshot reads run on the PG primary, where
   prewrites run. ``PercolatorClient`` sends ``get``, ``scan``, ``get_lock`` and
   ``scan_locks`` with ``OPERATION_ORDER_READS_WRITES``: the Objecter never
   redirects such an op to a replica, whereas a plain read follows the
   application's ``rados_replica_read_policy`` (balance / localize) and would
   raise ``max_ts`` on an OSD that no prewrite consults.
3. **Bounded ``max_commit_ts`` via ``alloc_ts_batch``:**
   Before sending 1PC or Async Commit prewrites, ``PercolatorClient`` reserves
   a contiguous window ``[base, base + N - 1]`` (default ``N = 16``) via a
   single ``librados-tso`` ``alloc_ts_batch()`` UDP RPC and sets
   ``max_commit_ts = base + N - 1``. Because the TSO server atomically advances
   ``next_ts`` past ``max_commit_ts``, any subsequent transaction's ``start_ts``
   or ``read_ts`` is guaranteed ``> max_commit_ts``. If any OSD computes
   ``calc_min_ts > op.max_commit_ts``, it rejects Async Commit / 1PC on that
   participant and falls back to classic 2PC.

   A 2PC fallback on a single-object transaction leaves a lock on what is
   often a hot key, and the writers that wait on it come back with windows
   that the commits made meanwhile have overtaken, so they fall back too and
   the next writers wait on their locks: under contention on one key most
   transactions left 1PC this way (measured with 16 writers adding to one
   counter: 74% fell back, nearly all right after a lock wait). Two rules
   break the loop:

   * **Refusal instead of fallback.** A 1PC prewrite may set
     ``refuse_one_pc_bound`` (``PrewriteOp`` struct_v 2). When the bound is the
     only reason not to commit in 1PC (the Concurrency Manager is synced) the
     OSD answers ``STATUS_ONE_PC_BOUND`` (27) and writes nothing, with no ADD
     results; the check sits where the bound check is, after every
     idempotent return and the age backstop. Nothing of the transaction
     exists yet, so the client reserves a new window and sends the prewrite
     again with the same ``start_ts``; after
     ``ClientConfig::one_pc_bound_retries`` refusals (default 3, 0 disables
     the flag) it sends it without the flag and falls back as before. An
     unsynced Concurrency Manager and the fresh-object guard fall back as
     before. The refusal changes nothing, so it adds no state to reason
     about; the P model's 1PC writers use it (``oneBoundRefuse``).
   * **A fresh window after a lock wait.** After any wait on, or resolution
     of, a lock (primary or secondary prewrite), the client reserves a new
     window before sending the prewrite again. The window only has to be
     allocated before the commit is acknowledged, which it is.

   A transaction that gives up after answers that left nothing on the
   primary (a refusal, a lock it waited on too long) reports ``ABORTED``
   without writing a rollback record. Nothing of it can appear later,
   because of how RADOS runs an op and how the class runs a prewrite:

   * The client takes only the reply to the latest attempt of an op. An
     earlier attempt that wrote is in the PG log, and the later attempt is
     answered from that entry (``OPERATION_RETURNVEC`` keeps the reply
     there) instead of being run again; an earlier attempt that wrote
     nothing left nothing.
   * An attempt addressed to an earlier interval is dropped by the OSD
     that receives it, and a write that an old primary still had in flight
     cannot complete once the new interval is active.
   * A prewrite writes all of its locks or none, and it answers from its
     own locks when it finds them. So an answer that says "nothing
     written" means that no attempt of that prewrite wrote anything.

   This holds for answers only. An op the client gave up waiting for
   (a client-side timeout) may still run: that outcome is ``UNKNOWN``.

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
* **GC Never Turns a Commit into a Rollback:**
  A lock resolver decides a transaction's fate from its primary key:
  ``check_txn_status`` and ``check_secondary_locks`` read "no lock and no
  write record for ``start_ts``" as "never committed", write a rollback
  record and have the transaction's other locks rolled back. GC removes
  commit records, so after GC the same picture can also mean "committed, and
  the record has been collected"; a secondary lock left behind by a
  coordinator that crashed between committing the primary and its secondaries
  would then be rolled back, undoing half of a committed transaction. Two
  things prevent that:

  * *Order.* Before collecting at ``safe_point``, resolve every lock with
    ``start_ts <= safe_point`` on every object that takes part in
    transactions (``Client::resolve_locks()``: the read-only ``scan_locks``
    method lists them, and each goes through the normal resolution path while
    the primary's record still exists). This is TiKV's GC procedure.
  * *Mark.* ``gc`` stores the highest safe point it has collected at in
    ``G:safe_point``. "No lock and no record" proves a rollback only for
    ``start_ts > G:safe_point``, because GC at safe point ``S`` removes only
    records with ``commit_ts <= S`` and every commit has
    ``commit_ts > start_ts``. At or below the mark both methods answer
    ``STATUS_TXN_PRUNED`` and write nothing; the client reports
    ``-ENOTRECOVERABLE`` and leaves the lock in place. That only happens when
    the order above was not followed (or a transaction older than the safe
    point was still running); an operator who knows the transaction's outcome
    can apply it with ``resolve_lock``.
* **Lock Age Is Bounded by the OSD's Own Clock:**
  ``check_txn_status`` compares a lock's TTL with the time since the lock was
  written. The caller's ``current_ts`` gives one estimate
  (``(current_ts >> 18) - (lock.start_ts >> 18)``), but the TSO timeline is not
  a clock: a failover moves it up to ``window_ms`` ahead of wall-clock time,
  and it then advances by one tick per allocation until the wall clock has
  caught up. The OSD therefore also measures the lock's age on its own clock
  and uses ``clamp(tso_elapsed, wall_elapsed - 1 s, wall_elapsed)``: a dead
  transaction's lock is released at most one second
  (``kLockTtlClockSkewMs``) after its TTL, and a jump of the timeline cannot
  expire a live transaction's lock early.

Garbage Collection, Transaction Age Limit & Object Removal
==========================================================

GC at safe point ``S`` removes the versions a snapshot at ``S`` or later does
not need, and the commit records lock resolution needs to decide transactions
with ``start_ts <= S``. It is safe only if no transaction with
``start_ts <= S`` or snapshot ``read_ts < S`` is still to act. Nothing used to
enforce that; now the OSDs do, with two options (``src/common/options/osd.yaml.in``):

* ``osd_percolator_max_txn_age`` (``L``, default 3600 s): the longest a
  transaction may run. ``prewrite`` refuses ``start_ts`` older than ``L``
  (``STATUS_TXN_TOO_OLD``; the client aborts the transaction, rolling back
  what it prewrote, with ``-ESTALE``, which ``Client::run()`` retries);
  ``get`` and ``scan`` refuse ``read_ts`` older than ``L``. See *Prewrite
  refusals and retries* for what a refused prewrite means.
* ``osd_percolator_gc_safety_margin`` (``M``, default 300 s): ``gc``,
  ``gc_object`` and ``scan_locks`` with ``check_safe_point`` refuse a safe
  point younger than ``L + M`` (``STATUS_SAFE_POINT_TOO_RECENT`` /
  ``-ERANGE``).

Ages compare the timestamp's physical part (``ts >> 18``, milliseconds) with
the OSD's wall clock. **Clock assumption:** any two of the clocks involved (the
OSDs', the clients' and the TSO timeline, which can lead the wall clock by up
to ``window_ms`` after a failover) disagree by less than ``M``. Then a safe
point some OSD accepts is older than ``L`` on every OSD, so every transaction
that could still act at or below it is refused. Clients use ``L`` and ``M``
only to pick a safe point (``gc_run``); a wrong client value there makes the
OSDs refuse the safe point, nothing worse. Object removal does not depend on
either option (see *Removal horizon*).

**Prewrite refusals and retries.** A prewrite that already took effect may be
sent again (``commit()`` retried after a lost reply, a 1PC commit whose reply
was lost). Such a retry writes nothing, so it is not refused: when the age
rules would refuse a prewrite, the class first looks on every key of the op
for a trace of the transaction itself (its lock, or its commit or rollback
record). With one, the answer comes from the trace over all keys, never from
the first key that shows a newer version or lock (below a safe point GC may
have collected the records of some keys and kept others): an own commit
record on any key gives ``ONE_PC_COMMITTED`` / ``ALREADY_COMMITTED`` with its
``commit_ts``; else an own rollback record ``ROLLBACK_EXISTS``; else own locks
on every key ``OK`` with their ``min_commit_ts``, on only some ``-EINVAL``. A
commit and a rollback record, or two commit timestamps, of one transaction on
one object cannot both be real (one op prewrites, and one commits, all keys of
an object) and give ``-EIO``. Nothing is written; a fence before the write
phase refuses anything else. Without a trace:

* ``STATUS_BELOW_GC_SAFE_POINT`` (checked first): ``start_ts <= G``; or
  ``start_ts`` is older than ``L`` and older than the removal horizon ``H``
  (the object may have been removed with the transaction's records and
  recreated since without ``G``; removal needs ``G`` to be ``H + A`` old, so
  a younger ``start_ts`` cannot have lost records that way); or the walk of a
  key's write records gave up (``-E2BIG``). GC may have collected the transaction's own records, so its
  outcome is unknown: the client reports ``TxnOutcome::UNKNOWN`` with
  ``-ESTALE``, whatever the rollback of its other objects answers.
* ``STATUS_TXN_TOO_OLD``: older than ``L``, younger than ``H``. ``start_ts``
  is above ``G``, so nothing of the transaction was collected here, and it
  left nothing: it never prewrote the object and now never will. A definite abort
  (``TxnOutcome::ABORTED``, ``-ESTALE``).

Reads are unaffected; ``commit``, ``rollback`` and lock resolution are not
subject to the age limit.

**Per-object stamp.** A GC call that removes records of an object (``gc``,
``gc_object``) raises the object's ``G:safe_point`` in the same op; a call that
removes nothing writes nothing. ``prewrite`` refuses ``start_ts <= G`` and
``get``/``scan`` refuse ``read_ts < G`` (``STATUS_BELOW_GC_SAFE_POINT``,
``-ESTALE``), and lock resolution answers ``STATUS_TXN_PRUNED`` at or below it.
Only an object that lost records needs this: a read below the safe point is
wrong only if a version it should see was removed, a prewrite at or below it
only if its own rollback record or a version its conflict check needs was
removed, and "no lock and no record" misleads only where a commit or
rollback record was removed. On objects that lost records, the stamp also
covers ``L`` raised at runtime: a transaction the new ``L`` would admit, but
that is older than a safe point GC has used there, is still refused. On
objects GC did not touch, only the age limit protects such a transaction,
which is why raising ``L`` by ``d`` requires pausing GC for ``d`` (see the API
docs); without the pause the failure is an orphaned lock that reports
``-ENOTRECOVERABLE``, not a wrong result. The stamp costs one extra OMAP get per
``prewrite``, ``get`` and ``scan``.

**Whole-object methods.** ``gc_object`` collects a range of an object's keys
(at most 1,024 keys and about 1,024 removed records per call; the client takes
the range from an OMAP key listing so that the reply, a write op's, stays 33
bytes regardless of key length). ``gc_object_check`` is the same call
registered read-only, as a dry run, whose reply (``GcObjectCheckReply``, not
size-limited) also carries the last key it examined and whether more follow.
``gc_run`` pages through an object with it and sends the write, for the range
the check covered, only if the check found something to remove, because even
a write-class op that changes nothing costs a replicated PG log entry
(``update_log_only``). The check may be
answered just before another GC run removes the same records, or just before
new garbage appears; neither matters: the write then removes nothing (and
stamps nothing), or the new garbage waits for the next run. ``remove_if_empty`` removes an object only if
it carries ``G:safe_point``, has no keys other than ``G:``, no OMAP header, no
data and no xattrs, and only once the removal horizon has passed (below);
otherwise it answers ``STATUS_NOT_EMPTY`` (Percolator records left),
``STATUS_FOREIGN_CONTENT`` or ``STATUS_EMPTY_TOO_RECENT``. Neither method stamps nor
removes an object without Percolator state (``STATUS_NOT_PERCOLATOR``: no valid
``G:``, and neither the first ``K:`` nor the first ``L:`` entry decodes as one
of ours). Removing an object marks its Concurrency Manager entry unsynced
(``max_ts`` is kept): a recreated object must not take the 1PC/Async Commit
path on the strength of a sync done for the removed one. A recreation through
``prewrite`` was already covered by the M4 fresh-object guard; a recreation by
a plain RADOS write or by a rollback record is not.

**Removal horizon.** A read of a missing object never reaches the class (the
OSD answers ``-ENOENT`` first), so no OSD can refuse a stale snapshot there,
and the client must decide alone whether "not found" is the right answer. It
must not depend on the client's copy of ``osd_percolator_max_txn_age``: that
copy can be larger than the OSDs' (an option named ``osd_*`` set for the OSDs
only, or raised later), and a snapshot that saw a value would then silently
read "not found". Removal therefore follows a compiled rule instead:

* ``H = 24 h`` (``kRemovalHorizonMs``) is the oldest snapshot for which a
  client answers "not found" for a missing object. The client refuses
  (``-ESTALE``) a ``NOT_FOUND`` from ``get``/``scan`` at a snapshot older than
  ``min(H, its osd_percolator_max_txn_age)``, measured once the reply is in, as
  the larger of the wall-clock age of ``ts >> 18`` and, for a timestamp it
  allocated, the steady-clock time since the allocation. A wrong client value
  can only make it stricter than ``H``. ``osd_percolator_max_txn_age`` has a
  maximum of 86400 s, so the OSDs' age limit never exceeds ``H`` either.
* ``G:safe_point`` is the highest safe point at which GC removed at least one
  record of the object: ``gc_key`` removes, on the ``gc`` and ``gc_object``
  paths, and only those calls write the record. (Records written by earlier
  code, which stamped every object it visited, are higher than that: merely
  conservative.)
* ``remove_if_empty`` removes an object only once its ``G:safe_point`` is at
  least ``H + A`` old on the OSD's clock, ``A = 1 h``
  (``kRemovalClockAllowanceMs``) being the allowance for client-vs-OSD clock
  disagreement; until then it answers ``STATUS_EMPTY_TOO_RECENT``, counted in
  ``GcRunReport::objects_kept_recent``. ``gc_run`` reads ``G:safe_point``
  with its emptiness check and does not send ``remove_if_empty`` while the
  answer can only be "too recent" by its own clock (the OSD decides for itself
  whenever it is asked). An object without the record is never removed.

Why that suffices: the visible content of a key ends with a ``DELETE``, and only
GC removes puts and tombstones. An empty object therefore had every key's last
tombstone (commit ``d``) removed by a GC run at a safe point ``>= d``, which
raised ``G:safe_point`` to at least ``d``. A snapshot that could still see
content in the object has ``read_ts < d <= G:safe_point``; at removal it is
older than ``H + A`` by the OSD's clock, hence older than ``H`` by any client
clock that is less than ``A`` off, and the client refuses it. New content can
only disappear through another collection, which raises ``G:safe_point``
again, so nothing resets it.

``osd_percolator_debug_removal_horizon`` (level dev, unsafe outside tests)
replaces ``H`` and ``A`` on the OSDs and ``H`` in clients, so tests need not wait
a day; it must be the same everywhere.

Other places that read absence as evidence:

* ``resolve_locks`` returns 0 on ``-ENOENT``: an object with no record has no
  locks to resolve, and an object GC removed held no locks (``remove_if_empty``
  requires that).
* ``sync_object_max_ts`` uses ``assert_exists``; on a removed object it fails
  with ``-ENOENT`` and changes nothing, and a later recreation starts unsynced.
* ``check_txn_status`` with ``rollback_if_not_exist`` on a removed primary
  writes a rollback record on a fresh object. That is sound for a lock with
  ``start_ts`` above every safe point the object was collected at, the only
  ones that can still exist: pass 1 resolved every lock at or below the safe
  point before the primary was collected, and a younger transaction's primary
  that is absent never committed (its commit record would have kept the
  object). It recreates the object without ``G:``, so a later
  ``check_txn_status`` for an older ``start_ts`` on it would no longer see
  ``STATUS_TXN_PRUNED``; such a transaction is older than ``L + M`` and refused
  at prewrite, and its locks were resolved in pass 1.

**gc_run.** ``Client::gc_run`` chooses ``S = now - L - M - slack`` (and below
the current TSO timestamp), checks that ``scan_locks`` accepts it, and in pass 1
lists every object of every given pool and resolves each lock at or below
``S`` without waiting. Locks it cannot resolve (live transactions, locator
objects, errors) lower the effective safe point below their ``start_ts``. Only
when pass 1 has examined every object does pass 2 run ``gc_object`` and then
``remove_if_empty`` on each object. A transaction that starts after pass 1
began is younger than ``S`` (``scan_locks`` would refuse ``S`` otherwise), so
its locks are above the safe point and survive pass 2. Concurrent runs are
safe: every step is a conditional OSD op.

Values that point at external resources
---------------------------------------

An application whose values name other objects (an RGW manifest naming tail
objects, say) needs to know when nobody can read a superseded value any more,
so that it can delete what the value pointed at. A version superseded at
commit timestamp ``c`` (the commit of the next version of the key, or of its
``DELETE``) can no longer be returned to any new read once ``c`` is older than
``osd_percolator_max_txn_age`` plus ``osd_percolator_gc_safety_margin`` (the
values in force) by the clock of any one OSD:

* only a snapshot with ``read_ts < c`` can return it, and that snapshot is then
  older than the age limit on every OSD (their clocks disagree by less than the
  margin); ``get`` and ``scan`` refuse it there before reading anything
  (``read_refusal`` in ``cls_percolator_get``/``cls_percolator_scan``), and an
  object GC has collected also refuses it by its ``G:safe_point``;
* if the object is missing, the client answers instead, and it refuses every
  snapshot older than ``min(H, its own age limit)``; the object can only be
  missing because GC removed it, ``H + A`` after its last collection (above).

This covers new reads only. A reader that already received the old value and
is still using what it points at has to be accounted for by the application,
as RGW's deferred deletion of tail objects does today.

Limitations: only the default namespace is listed; ``scan_locks`` on an object
whose OMAP holds a foreign ``L:`` key fails with ``-EIO`` and stops pass 1 for
that pool; locks on objects with a locator key are not resolved (they lower
the effective safe point instead).

Atomic add
==========

A prewrite mutation of type ``LOCK_ADD`` (4) carries a delta of ``n``
8-byte little-endian signed elements, ``1 <= n <= 32`` (``Txn::add`` is
``n = 1``, ``Txn::add_vec`` any ``n``). It is never stored: the OSD turns it
into an ordinary ``PUT`` of ``base + delta``, element by element, where
``base`` is the key's newest data version whatever its commit timestamp
(``n`` zeros if the key is missing or its newest version is a ``DELETE``). The
rules, and why each is needed (the P model in ``src/percolator/model`` checks
them for ``n = 1``; the elements of a vector are one value to every rule, so
nothing in them depends on ``n``; the test names are in its README):

* **No write-write conflict for the ADD key.** Phase A does not set
  ``found_ww_conflict`` for a version committed above ``start_ts``, because
  the base is that newer version, not the snapshot's. Concurrent adds to one
  key therefore never abort each other; they serialize on the key's lock (a
  2PC/Async Commit ADD waits for, or resolves, an earlier lock like any
  writer) or, in 1PC, on the OSD's op order. The walk itself still goes down
  to ``start_ts``, so the transaction's own commit or rollback record is
  found and a re-sent prewrite gets its earlier answer (the model's
  ``tcKvAddBuggySkipWalk`` drops this and is caught).
* **Computed only after every idempotent return.** A prewrite that finds the
  transaction's own lock, commit or rollback record answers from it and never
  recomputes ``base + delta``: the own lock and commit record hold the value
  the first prewrite computed, and the reply carries it. Recomputing on a
  retry after other adds committed would report (and, after a rollback by a
  resolver, could write) a different value (``tcKvAddBuggyReapplyOnRetry``).
* **The base is the newest version, not the one at ``start_ts``.** Reading at
  ``start_ts`` would lose every add committed between ``start_ts`` and the
  prewrite (``tcKvAddBuggyBaseAtStart``).
* **Locks stay exclusive.** The stored lock is an ordinary ``LOCK_PUT`` that
  holds the result, so every reader, resolver, ``check_txn_status``,
  ``commit``, ``rollback`` and GC path treats it as a PUT and needs no change.
  A shared ADD lock would let two adds compute from the same base
  (``tcKvAddBuggySharedLocks``).
* **commit_ts above the base version.** The lock's ``min_commit_ts``, the 1PC
  commit timestamp and the Async Commit ``min_commit_ts`` are raised to at
  least ``base_cts + 1``. While the Concurrency Manager is synced its
  ``max_ts`` is already at or above every commit timestamp on the object, so
  this is defence in depth; the model's ``tcKvAddBuggyNoRaise`` survives for
  that reason, and a 2PC commit timestamp comes from the TSO after the
  prewrite anyway.
* **Refusals write nothing.** A base of another length than the delta is
  answered ``STATUS_ADD_BAD_BASE`` (25, client ``-EBADMSG``) and an overflow
  of int64 in any element ``STATUS_ADD_OVERFLOW`` (26, client ``-ERANGE``),
  both naming the key in ``conflict_key``, before Phase C writes anything.
* **No assertions.** An ADD mutation with an ``assert_mode`` other than
  ``ASSERT_NONE``, or a delta that is not ``n x 8`` bytes with
  ``1 <= n <= 32``, is refused with ``-EINVAL``. An assertion is decided by the newest version below
  ``start_ts`` while the ADD's base is the newest version of all; rather than
  give the pair a meaning that differs between them, the combination is
  refused. (``Txn::add`` folded onto a ``put()`` that carried an assertion
  becomes a ``PUT`` and keeps it.)

The reply (``PrewriteReply`` struct_v 2) carries the computed values,
flattened in the order of the op's mutations (all ``n`` elements of an ADD;
the first number of a ``SEQ_APPEND``, see below), when there are at most three
values in all: 37 bytes + 1 + 8 per value, at most 62, inside
``osd_max_write_op_reply_len``. With more, the reply carries none and the
client reads them after commit with the read-only ``txn_values`` method, which
returns what the transaction's commit records hold. A re-sent prewrite answers
with the values of its own locks or commit records. The wire format is the
same as for scalar adds; an OSD without vector add refuses ``n > 1`` with
``-EINVAL`` (the length check), so vector adds need the same release gate as
any later mutation type.

A mutation type added after a release needs a release gate before clients send it.

Sequence log
============

A sequence log lives on one object: a *sequence key* holding the last number
``n`` as an 8-byte counter, entry ``s`` at the key ``prefix + hex16(s)`` (16
lowercase hex digits, so entry keys sort by number), and an optional *trim
key* holding the trim point as an 8-byte counter. All of them are ordinary MVCC
keys: ``get``, ``scan`` and GC see them like any other key.

Appending
---------

A prewrite mutation of type ``LOCK_SEQ_APPEND`` (5) names the sequence key and
carries the prefix, the trim key and ``k`` entry values (``1 <= k <= 256``) in
a ``PrewriteMutation`` struct_v 2 with compat 2: an OSD without sequence logs
fails to decode the op (``-EINVAL``). Like ``LOCK_ADD`` it is never stored. The
rules:

* **Like ADD on the sequence key.** No write-write conflict on the sequence
  key; the walk still goes down to ``start_ts`` for the transaction's own
  records; a foreign lock on it answers ``STATUS_LOCKED``; ``n0`` is the
  sequence key's newest value (0 if missing or deleted; not an 8-byte
  non-negative counter: ``STATUS_ADD_BAD_BASE``; ``n0 + k`` overflowing:
  ``STATUS_ADD_OVERFLOW``), computed only after every idempotent return; the
  commit timestamp is raised above ``n0``'s version; the 1PC bound refusal, the
  fresh ``max_commit_ts`` window after a lock wait and the GC fence apply
  unchanged.
* **Numbers.** The entries take ``n0+1 .. n0+k`` in order; the sequence key is
  written as ``n0+k``. Before anything is written every entry key is checked for
  another transaction's lock (``STATUS_LOCKED`` naming the entry key; nothing
  written).
* **Locks.** The sequence key gets a ``LOCK_PUT`` lock of ``n0+k`` that also
  names its entries (``seq_role`` ``SEQ_HEAD``, ``seq_first``, ``seq_count``,
  ``seq_prefix``), each entry key a ``LOCK_PUT`` lock of its value that names the
  sequence key (``SEQ_ENTRY``, ``seq_ref``). All are exclusive locks with the
  transaction's primary. In 1PC the same keys get commit records directly.
* **Retries** answer the same first number: from the sequence key's own lock
  (``seq_first``) or from its commit record (``value - k + 1``); after a
  rollback the answer is ``STATUS_ROLLBACK_EXISTS``. The numbers of a rolled
  back append are taken by the next append, so committed numbers are dense.
* **Other keys of the op** (those that are not appends) may not fall under
  the prefix, and two appends in one op to different logs may not have
  conflicting layouts (the rule under *The registry*); both are ``-EINVAL``.
  Neither the sequence key nor the trim key may fall under the log's own
  prefix. A ``PUT`` of a log's own trim key next to an append to that log is
  allowed: it is a trim in the same transaction.

The group rule
--------------

The sequence key's lock and its entry locks are one *group* and are resolved
together in one class call: ``commit``, ``rollback``, ``resolve_lock`` (commit
and rollback) and the expiry rollback of ``check_txn_status``. A call naming
any key of a group (``add_seq_group()``: an entry lock leads to its sequence
key, the sequence key's lock to all of its entries) acts on the whole group;
``commit`` and ``resolve_lock`` check every lock's ``min_commit_ts`` before
writing anything, ``rollback`` refuses the whole group if any key of it has
committed. Without the rule a crash or a resolver could commit the sequence
key and leave an entry locked or rolled back, and a reader of the log would
find a hole (the model's ``tcKvSeqBuggyEntriesSeparate``).

Not group-aware, and not needing to be:

* ``check_secondary_locks`` looks at the keys a transaction lists as its
  secondaries, which are the sequence keys (entry keys are never listed); a
  missing sequence lock means the whole group was never written.
* The ``min_commit_ts`` push of ``check_txn_status`` raises the primary lock
  only; entry locks keep the ``min_commit_ts`` they were written with, which
  is that of the sequence lock written in the same call, so every commit
  timestamp the group may get is at or above it (the model asserts this).
* ``get`` and ``scan`` treat entry locks as the ordinary ``PUT`` locks they
  are; resolving one resolves its group.

Stored group locks are ``LockRecord`` struct_v 2 with **compat 2**, so code
that does not know groups fails to decode them (``-EIO``) instead of resolving
one lock of a group alone. Every reply that carries a lock
(``for_conflict_reply()``, ``without_value()``) drops the group fields and is
encoded as struct_v 1. A stored lock of a type this code does not know is an
error (``-EIO``) in commit, rollback, ``resolve_lock`` and the expiry
rollback, never a guess. **Assumption:** no OSD of an older release ever
serves an object that holds group locks. Clients must not append until every
OSD runs a release with sequence logs (the release gate above); an object
whose PG later moves to an older OSD (a downgrade) has locks that OSD cannot
resolve, and its reads of those keys fail with ``-EIO`` until it is upgraded.

The registry
------------

The first appending prewrite of a sequence key writes ``R:<sequence key>``
(``SeqRegistry``: prefix, trim key) in the same call. A later append naming
another prefix or trim key is refused (``-EINVAL``).

Logs on one object may not share keys. Two distinct logs X and Y conflict
(``seq_layouts_conflict()``) if their prefixes are equal or one is a prefix
of the other; if X's sequence key or non-empty trim key falls under Y's
prefix, or the reverse; or if any of X's sequence and trim keys equals any of
Y's (empty trim keys ignored). Before it creates a registry record the
prewrite reads the object's other ``R:`` records and refuses the op with
``-EINVAL``, writing nothing, if the new log conflicts with any of them.
Without this a second log would number from 1 and write new versions over
the first log's committed entries, a shared trim key would trim both logs
(and GC would remove the other log's unread entries), and a trim key equal
to the other log's sequence key would move its counter; no lock check
notices any of it. Within one op the same function is applied to every pair
of appends to different logs, before anything is read, so a pair of new logs
in one op is refused the same way. A re-sent prewrite of the op that created
the record finds the record and is not checked again; one that finds it gone
(GC collected it) and an overlap is answered from its own trace if it has
one and is otherwise refused, never written. Ordinary keys written by other
transactions under a log's prefix are not checked (see *Not enforced*).

The record is not versioned:

* it survives the rollback of the append that wrote it (the next append must
  use the same layout);
* GC (``gc_object``) removes it once the sequence key has neither a directory
  entry nor a lock, so the next append starts afresh;
* it goes with the object when ``remove_if_empty`` removes it; a recreated
  object starts afresh. ``remove_if_empty`` and ``gc_run``'s emptiness check
  count ``R:`` as Percolator records, not foreign content.

Reading
-------

``log_read`` (read-only) answers for ``read_ts``: refused below the age limit
or the GC safe point like ``get``; raises the Concurrency Manager ``max_ts`` to
``read_ts``; a lock on the sequence or trim key that blocks a read at
``read_ts`` answers ``STATUS_LOCKED`` (the client resolves it as for ``get``);
then ``n`` and the trim point ``t`` at ``read_ts`` and the entries
``max(after, t) + 1 .. n``, at most ``max_items`` and about 16 MiB. The log is
*dense*: every number up to ``n`` is visible at ``read_ts`` or at or below
``t`` (an entry at or below ``n`` committed no later than the version of the
sequence key that says ``n``, and no lock can hold it). A missing one is
``-EIO``. Plain ``get`` and ``scan`` of entry keys are correct only above the trim
point: an entry above the trim point at the reader's snapshot behaves like
an ordinary key (a snapshot sees exactly the entries of the groups committed
at or below it). An entry at or below the trim point may disappear from a
plain ``get`` or ``scan`` at any time once GC has run, even within one
transaction at a fixed snapshot. Read entries with ``log_read``
(``Txn::log_list``), which never returns them.

Trimming and GC
---------------

``Txn::log_trim(through)`` reads ``n`` and ``t`` with ``log_read`` and buffers an
ordinary ``PUT`` of the trim key; ``through > n`` is ``-ERANGE``, ``through <= t``
a no-op, so the trim point never moves backwards (two concurrent trims
conflict on the trim key). ``gc_object`` reads every registry record of the
object, takes each log's trim point as of the safe point, and removes every
record of an entry key at or below it (instead of keeping its newest version)
when the key holds no lock and all its records are at or below the safe
point; the safe point is stamped as for any removal, so no read below it is
answered afterwards. This is the one place where GC changes what a read at
or above the safe point sees: a plain ``get`` or ``scan`` of a trimmed entry
key at such a snapshot returns the entry before GC and nothing after it, so
plain reads of trimmed entries are not repeatable. That is acceptable
because ``log_read`` never returns an entry at or below the trim point at its
read timestamp, and the trim point only grows, so no ``log_list`` result
changes; the P model's readers likewise only read entries above the trim
point.

Cost
----

Appenders serialize on the sequence key's lock, like adders of one counter.
In 1PC the lock is never held across calls: the prewrite commits. A 1PC
append that falls back to a lock (Concurrency Manager not synced, the bound
fallback once the refusal retries are used up, ``one_pc_bound_retries = 0``)
and every 2PC / Async Commit append hold it from prewrite to commit, and every
other appender of the log waits for it (and, if the holder dies, for its TTL).
Each append writes ``k + 1`` keys plus their records.

Not enforced
------------

Ordinary writes (``put``, ``del``, ``add``) to the sequence key or to an entry
key from other transactions are not refused by the OSD and break the log
(caller contract). The client library refuses them within a transaction that
appends to the log. Writes to the trim key are not checked either, except by
``log_trim`` (never backwards, never past ``n``): a trim point moved backwards
makes ``log_read`` meet entries GC has removed (``-EIO``), and one moved past
``n`` lets GC remove entries no consumer has read.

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
  (``has_blocking_lock = false``), keeping all mutating reply sizes strictly
  ``<= 37`` bytes. ``check_txn_status`` is a write-class method even when it
  changes nothing, and a write-class op that returns data is recorded in the
  PG log together with its reply, so its reply never carries the lock: an
  Async Commit lock is announced by the one-byte ``async_lock`` flag, and the
  resolver then fetches the lock's secondary list with the read-only
  ``get_lock`` method. (Returned inline, the lock would put a copy of up to
  4,096 secondary keys into the PG log with every status check.)

  * ``PrewriteReply`` (``STATUS_OK``): 37 bytes, + 1 + 8 per ADD element or
    sequence first number (at most three, 62 bytes)
  * ``CheckTxnStatusReply`` (rollback or 2PC bump): 32 bytes
  * ``SyncMaxTsReply``: 24 bytes
  * ``CheckSecondaryLocksReply``: 23 bytes
  * ``CommitReply`` (``STATUS_OK``): 19 bytes
  * ``GcObjectReply``: 33 bytes
  * ``RollbackReply`` / ``ResolveLockReply`` / ``GcReply``: 15 bytes
  * ``RemoveIfEmptyReply``: 7 bytes
* ``scan`` is resumable instead of all-or-nothing. One call returns at most
  4,096 keys and 16 MiB and examines at most 4,096 OMAP entries in each of its
  two passes (the check of the range for blocking locks, then the items);
  when it stops early it sets ``truncated`` and returns a cursor
  (``lock_cursor`` while the first pass is unfinished, ``resume_after`` once
  it is returning items). ``Txn::scan`` and ``Client::snapshot_scan`` follow the
  cursors, so a prefix with more live keys than one reply can hold, or with a
  long run of deleted keys, is still listed completely, and the caller's
  ``max_items`` limit is reported through ``out_more`` rather than by silently
  cutting the listing short.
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
  41-test live protocol (T30-T35: atomic add and the 1PC bound refusal; T36:
  vector add; T37: ``run()`` with ``on_commit``; T38-T41: sequence logs --
  numbering, the class side and group resolution, 16 concurrent appenders with
  a cursor consumer, a trimmer and a plain scan reader, trim and GC);
  29 earlier cases (T18-T29: transaction age limit, GC stamp,
  ``gc_run`` over two pools, object removal and recreation, the removal
  horizon, no writes to idle objects, retries of too-old prewrites), crash recovery, overlapped rollback, deep-history GC,
  C ABI, wire-hardening, and adversarial regression suite, including paged
  scans, lock resolution before GC, lock TTLs under a stalled or jumping
  timeline, the size of status replies, reads above 65,536 rollback records,
  and Concurrency Manager eviction.
* ``ceph_test_rados_percolator_bank`` (``src/percolator/test_rados_percolator_bank.cc``):
  256-account multi-PG bank workload mixing 1PC, Async Commit, and 2PC writers
  with ``alloc_read_ts()`` snapshot sum readers, JSONL operation logging, and
  an offline Herlihy–Wing External Consistency checker; ``--counters`` adds
  atomic counters, ``--log`` sequence logs (every transfer appends to a log per
  account and one global log; a follower replays the global log against the
  balances of the same snapshot and trims it).
* ``ceph_test_rados_percolator_async`` (``src/percolator/test_rados_percolator_async.cc``):
  the non-blocking API (``Client::run_async()`` and its worker pool, see
  ``PercolatorAsync.cc``) and the ``optional_yield`` adapter
  ``src/percolator/percolator_async.h``: concurrent transfers with
  exactly-once completions, submissions behind a live lock, ``-EBUSY``
  back-pressure, the queue timeout, ``~Client()`` with queued work, exceptions, re-entrant
  submission, a single-threaded ``io_context`` that keeps ticking while a
  coroutine waits on a lock, and an outage of the timestamp service (the test
  starts and kills its own ``ceph-tso``; ``--tso-bin``, ``--no-outage``).
* ``qa/workunits/percolator/test_rados_percolator.py``:
  Self-contained harness validating replicated pools, 2+1 OMAP-enabled EC pools,
  and live ``ceph-tso`` ``SIGKILL`` failover mid-bank-workload.
* ``qa/suites/rados/percolator/`` and
  ``qa/suites/rados/thrash/workloads/percolator_bank.yaml``:
  Teuthology thrash suites combining ``thrashosds``, PG growth/shrink, and
  messenger failures across replicated and 2+1 EC pools.
