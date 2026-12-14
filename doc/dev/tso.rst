.. _dev-tso:

=========================================================
 Timestamp Oracle (TSOMonitor, librados-tso, & ceph-tso)
=========================================================

This document describes the architecture, safety invariants, wire protocol,
and verification suite for Ceph's MON-coordinated Timestamp Oracle (TSO) and
sequence allocation service. For application usage, token semantics, and C/C++
API examples, see :ref:`librados-tso`.

Architecture Overview
=====================

Putting Ceph's MON quorum or OSD write path directly on the per-transaction
timestamp allocation hot path caps global throughput at thousands of ops/sec.
Instead, Ceph separates the **control plane** from the **data plane**:

1. **Control Plane (``TSOMonitor`` / ``PAXOS_TSO``):**
   A lightweight ``PaxosService`` inside ``ceph-mon`` manages per-domain
   membership, leader election, and persisted high-water bounds
   (``saved_upper_ts`` and ``saved_seq_upper``). Steady-state MON 2PC quorum
   commits (``OP_BEGIN`` / ``OP_ACCEPT`` / ``OP_COMMIT``) occur *only* on:

   * initial domain/member registration or metadata change,
   * leader election, failover, or graceful ``SIGTERM`` yield,
   * periodic window extensions (every ``tso_window_ms / 2``, default 15 s).

   Routine 500 ms keepalive beacons (``tso beacon action=heartbeat``) carry
   ``FLAG_NOAUDIT | FLAG_HIDDEN`` and update leader-only monotonic timestamps
   (``last_beacon``) in MON RAM with **zero** MON 2PC quorum commits and
   **zero** ``LogMonitor`` audit-log entries.

2. **Data Plane (``rados::tso::Server`` / ``ceph-tso``):**
   The MON-elected active leader serves hot-path allocations strictly from
   cache-line-isolated RAM atomics (``next_ts_`` and ``next_seq_``), hard-fenced
   by its committed ``[base_ts, upper_ts)`` and ``[seq_base, seq_upper)``
   windows and a local monotonic lease deadline ``lease_deadline_ms_``.
   Hot-path RPCs run over ``N`` dual-stack IPv4/IPv6 ``SO_REUSEPORT`` UDP
   ``recvmmsg()``/``sendmmsg()`` reactor threads (default ``N=4``, max ``32``)
   with a companion ``poll()`` TCP listener on the same bound port.

3. **Client Library (``librados-tso.so.1``):**
   ``rados::tso::Client`` and the C ABI ``rados_tso_client_t`` communicate with
   ``ceph-mon`` solely through public ``librados`` ``mon_command()`` calls
   (linking strictly against ``librados.so.2`` and system C/C++ libraries).

Safety Invariants and Fencing Mechanisms
========================================

Every safety property enforced in ``TSOMonitor.cc``, ``TsoServer.cc``, and
``TsoClient.cc`` corresponds directly to the formal P specifications in
``src/tso/model/PSpec/SafetySpecs.p``:

* **Strictly Disjoint Windows (``DisjointWindowsSpec``):**
  Whenever ``TSOMonitor`` promotes a leader to epoch ``e + 1``, it commits:

  .. code-block:: text

     base_ts  = max(saved_upper_ts, now_wall_ms() << 18)
     upper_ts = base_ts + (window_ms << 18)
     saved_upper_ts = upper_ts

  Because ``saved_upper_ts`` is persisted via MON 2PC before the grant reply is
  sent, no future epoch can ever overlap a prior epoch's window—even if a
  partitioned zombie leader wakes up after failover. ``tso beacon`` does not
  accept client-supplied ``min_ts``, and ``TsoServer`` rejects any
  ``req.min_ts >= upper_ts_`` with ``TSO_ERR_BAD_REQ`` so clients can never
  push a domain's timeline ahead of MON-committed windows.

* **Hard RAM Upper-Bound, Epoch & Lease Fence (``UniqueTimestampsSpec``):**
  ``TsoServer`` refuses to issue any timestamp ``>= upper_ts_``, after
  ``now_mono_ms() >= lease_deadline_ms_`` (re-checked after ``fetch_add``/CAS),
  or whenever ``req.expected_epoch > active_epoch_`` (rejecting with
  ``TSO_NOT_LEADER`` across UDP, TCP, and local allocation paths).
  ``lease_deadline_ms_`` is computed from the monotonic timestamp sampled
  *before* sending the MON beacon RPC so network RTT can never inflate a
  leader's local lease window.

* **Lease-Fenced Instance-ID Isolation on Same-ID Restart / Duplicate:**
  Each ``Server`` instance generates a unique 62-bit ``instance_id`` at boot,
  and MON tracks liveness per ``(domain, member_id, instance_id)``. A second
  process reusing an active or live ``member_id`` with a different
  ``instance_id`` is rejected with ``-EEXIST`` until the prior instance yields
  or its effective lease TTL expires, eliminating live duplicate overlap and
  epoch ping-pong before granting a fresh disjoint window at ``>= saved_upper_ts``.

* **Epoch-Guarded, Decoupled Window Extension:**
  ``tso beacon action=extend|extend_ts|extend_seq`` is honored only when
  ``member_id == active_id``, ``instance_id == active_instance_id``, and
  ``req_epoch == epoch``. Stale in-flight extension requests from a demoted
  leader are rejected. Hybrid timestamp (``extend_ts``) and monotonic sequence
  (``extend_seq``) windows extend independently so saturated ``alloc_seq``
  traffic cannot drift ``saved_upper_ts`` ahead of wall clock, and idle 30 s
  ``alloc_ts`` extensions do not consume sequence space.

* **Unconditionally Lease-Safe Two-Phase Admin Failover (``ExternalConsistencySpec``):**
  ``ceph tso fail [domain]`` never promotes a standby while the previous leader
  still holds a live local lease. Instead, ``TSOMonitor`` commits
  ``draining_epoch = epoch``, stops renewing the active leader's lease, and
  sets ``draining: true`` in beacon replies. A healthy active leader immediately
  fences its local RAM and responds with ``action=yield``, promoting a standby
  in ~150--250 ms with **zero** dual-leader overlap; a partitioned/hung leader
  falls over automatically once ``effective_active_lease_ttl_ms`` elapses
  (strictly after its shorter local ``safe_ttl`` has expired).

* **Graceful ``SIGTERM`` Yield:**
  On ``stop()``, ``Server`` clears ``active_epoch_``, ``upper_ts_``, and
  ``lease_deadline_ms_`` in RAM *before* sending ``tso beacon action=yield`` so
  a live standby takes over in ~110--140 ms with zero overlap.

* **MON Leader Failover Continuity:**
  Default ``tso_lease_ttl_ms = 25000`` (local ``safe_ttl = 20000`` ms) and
  ``tso_window_ms = 30000`` exceed measured 3-MON ``Elector`` + Paxos Phase 1
  recovery (~15 s) while staying below the ``30000`` ms default client
  ``failover_timeout_ms`` (so hard daemon crashes also recover without
  ``-ETIMEDOUT``). Operators who prefer faster hard crash-restart recovery over
  zero-stall MON elections may tune ``tso_lease_ttl_ms`` lower (for example
  5--10 s) alongside ``failover_timeout_ms``. In ``TSOMonitor::on_restart()``,
  ``synchronize_last_beacon()`` resets leader-RAM liveness timers to ``now`` so
  a newly elected MON leader does not falsely expire healthy TSO daemons;
  active TSO daemons continue serving out of their committed RAM windows with
  zero data-plane stall.

Multi-Core ``SO_REUSEPORT`` Linearizability
===========================================

Each UDP reactor thread drains up to ``VLEN = 64`` packets via ``recvmmsg()``,
samples wall/monotonic clocks once per batch, sums the requested counts
``S_i`` for ``TSO_OP_ALLOC_TS``, executes a single wait-free
``next_ts_.fetch_add(S_i, std::memory_order_acq_rel)`` (or CAS when physical
time ticks forward once per millisecond), slices ``[base, base + S_i)`` across
the packets, and transmits all replies in one ``sendmmsg()``.

This preserves strict real-time linearizability across all ``N`` threads even
with ``min_ts = 0``: if Client A completes ``alloc_ts() -> t1`` before Client B
invokes ``alloc_ts() -> t2``, Thread ``i``'s ``fetch_add`` has already retired
before ``sendmmsg()`` delivered ``t1`` to Client A, which happens-before
Client B's datagram enters any socket receive queue and is fetched by Thread
``j``. By C++ atomic modification order on ``next_ts_``, ``t2 > t1`` holds
unconditionally.

Hot atomics (``active_epoch_``/``upper_ts_``, ``next_ts_``, ``next_seq_``, and
metrics counters) are isolated on separate ``alignas(64)`` cache lines to
eliminate false sharing across reactor cores.

Wire Protocol (``src/tso/protocol.h``)
======================================

Both TCP and UDP share fixed-size explicit little-endian wire framing
(cross-architecture safe on big- and little-endian hosts) with magic
(``0x54534F31``, ``"TSO1"``) and protocol version (``1``):

* **TCP Request (``TsoRequest``, 32 bytes):**
  ``magic(4) | version(1) | op(1) | flags(2) | batch_size(4) | reserved(4) | expected_epoch(8) | min_ts(8)``.
* **UDP Request (``TsoUdpRequest``, 40 bytes):**
  ``TsoRequest(32) | req_id(8)``. The 64-bit per-thread ``req_id`` nonce allows
  clients to discard stale or reordered datagrams without TCP state.
* **TCP Response (``TsoResponse``, 40 bytes + optional redirect string):**
  ``magic(4) | version(1) | status(1) | redirect_len(2) | count(4) | reserved(4) | epoch(8) | base_val(8) | upper_val(8)``
  followed by ``redirect_len`` UTF-8 bytes of ``host:port`` / ``[ipv6]:port`` (capped at 256 bytes).
* **UDP Response (``TsoUdpResponse``, 48 bytes + optional redirect string):**
  ``TsoResponse(40) | req_id(8)`` followed by ``redirect_len`` bytes.

Opcodes: ``TSO_OP_ALLOC_TS (1)``, ``TSO_OP_ALLOC_SEQ (2)``,
``TSO_OP_PING (3)``, ``TSO_OP_ALLOC_READ_TS (4)``.

Status codes: ``TSO_OK (0)``, ``TSO_NOT_LEADER (1)``,
``TSO_LEASE_EXPIRED (2)``, ``TSO_WINDOW_EXHAUSTED (3)``,
``TSO_ERR_BAD_REQ (4)``, ``TSO_ERR_UNSUPPORTED_VERSION (5)``.

Per-packet HMAC is intentionally omitted on the internal cluster data plane
(matching Ceph's cluster-network trust boundary and TiKV/PD TSO) so reply
construction remains zero-copy; control-plane ``tso beacon``, ``tso config``,
``tso fail``, ``tso rm``, and ``tso status`` RPCs remain authenticated via CephX
on ``ceph-mon`` (with dedicated ``profile tso`` least-privilege daemon caps,
capability-based member ownership, ``FLAG_NOAUDIT`` on routine beacons, bounded
domain counts, and ``FEATURE_TSO`` rolling-upgrade quorum gating).
``TsoServer`` strictly rejects ``req.min_ts >= upper_ts_`` (closing client-side
timeline advancement) and ``req.expected_epoch > active_epoch_``, and TCP
connections enforce strict connection, buffer, and idle-timeout bounds.

Formal Verification and Testing
===============================

* **Formal P Model Suite (``src/tso/model/``):**
  Models ``TSOMonitor``, ``TSOServer``, and ``TSOClient`` in P and validates
  ``UniqueTimestampsSpec``, ``DisjointWindowsSpec``,
  ``PerClientMonotonicSpec``, and ``ExternalConsistencySpec`` (cross-client
  real-time linearizability) across eight intentionally faulty protocol variants
  (``tcBuggyUnboundedZombie``, ``tcBuggySameIdRestart``,
  ``tcBuggyStaleExtend``, ``tcBuggyAdminFailOverlap``,
  ``tcBuggyUnfencedZombieLease``, ``tcBuggyStandbyShrinkTtl``,
  ``tcBuggySameIdLiveTakeover``, and ``tcBuggyReadTsEquality``—all caught by
  PChecker) and two full-protocol fault matrices (``tcFixedCrashZombieRestart``
  and ``tcFixedFullFaultMatrix``—0 bugs across 5,000 PCT-3 schedules each). See
  ``src/tso/model/README.md``.
* **C++ / C ABI Test & Benchmark Harness (``src/tso/test_radostso.cc``):**
  Supports ``--mode=unit``, ``--mode=ipv6``, ``--mode=linearizability``
  (cross-socket ``min_ts=0`` handoffs), ``--mode=stress``, and ``--mode=bench``
  (multi-client ``--clients N`` throughput & percentile latency measurement).
* **Live Cluster Workunit (``qa/workunits/tso/test_rados_tso.py``):**
  End-to-end 9-test suite validating 3-daemon election, AdminSocket
  ``tso status``, multi-domain sharding, dual-stack IPv6 loopback, hard
  ``SIGKILL`` failover, rapid same-ID restart fencing, graceful ``SIGTERM``
  yield, admin ``ceph tso fail``, live 3-MON quorum leader ``SIGKILL``
  resilience, and 50,000-handoff cross-socket linearizability.
