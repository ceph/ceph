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
   in MON RAM with **zero** MON 2PC quorum commits and
   **zero** ``LogMonitor`` audit-log entries. ``Monitor::handle_command()``
   writes no audit entry for a ``FLAG_NOAUDIT`` command at any level and logs
   the command at debug level 20 instead of 0: an audit entry is a cluster-log
   entry that the ``LogMonitor`` commits through Paxos, so auditing the
   beacons would put a commit behind every keepalive after all. (A beacon that
   is refused for lack of capabilities is still audited.) The lease itself
   comes from ``tso keepalive``, which the active sends to every monitor and
   which each monitor answers alone, from its applied map, without a commit;
   no monitor vouches for a lease on its own, the leader included. See *The
   Majority Lease* below.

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
  accept client-supplied ``min_ts``. ``TsoServer`` answers ``TSO_ERR_BAD_REQ``
  to a ``req.min_ts`` at or above ``upper_ts_``, and to one that is 65,536
  ticks (a quarter of a millisecond of timeline) or more above
  ``max(next_ts_, now_wall_ms() << 18)``. A floor stands for a timestamp the
  caller has seen: one that is on the timeline already or, for a commit
  timestamp that an OSD derived, a few ticks past it. Without the second check
  any client could move ``next_ts_`` to just below ``upper_ts_``; every later
  timestamp would then lie up to ``window_ms`` ahead of wall-clock time, and
  the next window would be granted on top of that.

* **Hard RAM Upper-Bound, Epoch & Lease Fence (``UniqueTimestampsSpec``):**
  ``TsoServer`` refuses to issue any timestamp ``>= upper_ts_``, after
  ``now_mono_ms() >= lease_deadline_ms_`` (re-checked after ``fetch_add``/CAS),
  or whenever ``req.expected_epoch > active_epoch_`` (rejecting with
  ``TSO_NOT_LEADER`` across UDP, TCP, and local allocation paths).
  ``lease_deadline_ms_`` is computed from the ``CLOCK_BOOTTIME`` time sampled
  *before* sending each keepalive (rule R3 below), so network RTT can never
  inflate a leader's local lease window.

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
  sets ``draining: true`` in beacon and keepalive answers. A healthy active
  leader fences its lease and its serving threads and only then responds with
  ``action=yield``, promoting a standby in ~150--400 ms with **zero**
  dual-leader overlap; a partitioned/hung leader stops reporting a valid lease
  and is replaced after the keepalive grace, its successor waiting out the
  quarantine (rule R5 below).

* **Settings Belong to the Operator Once a Domain Exists:**
  The ``lease_ttl_ms``, ``window_ms`` and ``seq_window`` that a beacon carries
  (the daemon's command-line flags) are applied only when that beacon creates
  the domain. From then on only ``ceph tso config`` changes them, so a daemon
  that restarts, or that is the first to return to a domain without a leader,
  cannot put its flags back over the operator's values. The daemon takes its
  lease TTL and window sizes from the MON replies, not from its flags.

* **Removing a Domain Keeps Its Marks:**
  ``ceph tso rm`` deletes an idle domain but moves its ``epoch``,
  ``saved_upper_ts`` and ``saved_seq_upper`` into ``TSOMap::removed``. A domain
  that is created again under the same name starts from those marks: it never
  repeats a timestamp or a sequence number that may still be stored somewhere,
  and clients that are still running keep seeing a rising epoch.
  ``ceph tso rm <domain> --purge`` forgets the marks (also for a domain that
  is already removed). Removed names count towards the 256-domain limit until
  they are purged, and ``ceph tso status`` lists them under ``removed``.

* **Graceful ``SIGTERM`` Yield:**
  On ``stop()``, ``Server`` shuts its lease down for good (no answer
  arriving later can arm it again) and clears ``active_epoch_``,
  ``upper_ts_``, and ``lease_deadline_ms_`` in RAM *before* sending ``tso
  beacon action=yield`` so a live standby takes over in ~0.3--0.4 s with zero
  overlap, and without a quarantine when the yield qualifies (rule R6
  below).

* **The Majority Lease (``src/tso/lease.h``):**
  The active daemon holds its lease from a majority of monitors, not from the
  leader. It sends ``tso keepalive`` (a ``FLAG_NOAUDIT`` command, answered by
  the monitor it is sent to, under the monitor lock, from its applied map, in
  or out of quorum, never forwarded and without Paxos) to every monitor of the
  monmap it holds, one thread per monitor, every
  ``min(tso_heartbeat_ms, ttl / 4)``. Each thread has a cluster handle of its
  own whose monitor session is pinned to its monitor
  (``mon_client_target_rank``), and sends the command over that
  authenticated session (``Monitor::handle_command()`` answers it before any
  forwarding or Paxos dispatch). It is not sent as a tell command: a tell
  command opens a new connection and authenticates for every call, which
  takes a new ``global_id``, and a monitor assigns none while it is in an
  election (and none while its preallocated range is exhausted), so the
  keepalives would go unanswered by every monitor for the length of each
  election. (``ceph tell mon.X tso keepalive ...`` and the admin socket
  still answer it, for tests and diagnostics.) The rules, as checked in the P model
  (``src/tso/model/README.md``, "Majority-lease proposal"):

  * **R2, the monitor's answer.** YES iff the monitor's *applied* map has
    ``epoch > 0`` and exactly the request's epoch, member and instance as the
    active, its applied monmap epoch equals the request's, and the monitor
    process has been in a quorum with Paxos active at least once since it
    started. Until then it answers NO with ``keepalive_no_reason``
    ``not_in_quorum_yet``: a monitor whose store was emptied and synced from
    a lagging peer, or that restarted while the others were down, may hold an
    older state than one it answered from before (model variant B6). Every
    answer carries the applied domain state (``dump()``, never the keys) and
    the applied monmap (epoch and member names).
  * **R3, the deadline.** Per monitor the daemon keeps the latest *send* time
    of a keepalive answered YES for exactly its (epoch, instance, monmap
    epoch). Deadline = the m-th most recent of those (m = majority of its
    monmap) + ``safe_ttl`` (the TTL less ``max(200 ms, ttl / 5)``). Adopting a
    newer monmap clears that set and keeps the deadline as a floor; a newer
    epoch clears everything. YESes of two monmaps never count together. The
    clock is ``CLOCK_BOOTTIME``, which keeps counting through a suspend, and
    the check stays atomic with issuing, as before.
  * **R5, the quarantine.** The active of epoch E serves only from (the latest
    receive time among the YES answers that first formed a majority) +
    ``qwait(E)``. The leader commits ``qwait`` with the epoch:
    ``qwait(E+1) = quarantine_done(E) ? ttl(E) : max(ttl(E), qwait(E))``, 0
    for a domain's first epoch. ``quarantine_done`` is committed once the
    active reports (``tso beacon action=quarantine_done``) that its own
    quarantine is over. While it waits, the new active answers clients
    ``TSO_LEASE_EXPIRED`` (tagged in version 2), which they retry.
  * **R6, yield.** ``stop()`` and a drain fence the lease and the serving
    threads, and only then ask for ``tso beacon action=yield`` with ``done``
    (the yielder's own quarantine was over). The successor skips the
    quarantine iff the yield names the current epoch and instance and (it
    carries ``done`` or the epoch's ``qwait`` is 0). Any other yield of the
    active instance (one delivered again after the same instance was made
    active in a later epoch) ends the term with the full ``qwait``.
  * **The leader's part.** It no longer vouches for any lease, so it no longer
    waits for one before promoting: safety comes from the successor's
    quarantine. Every monitor records when it last heard the active report a
    valid lease, from the active's keepalives and from its beacons (both carry
    ``lease_valid``; a beacon is recorded in ``preprocess_command()``, also by
    a monitor that forwards it), so a newly elected leader already knows. The
    leader promotes a standby once the active has not been heard for
    ``mon_tso_keepalive_grace_ms`` (0: the TTL of the active's epoch), on
    ``tso fail``, or on a yield. Its silence check runs every
    ``clamp(grace / 8, 50 ms, 1 s)``, only while some domain has an active; a
    check that runs late (the timer and the keepalive handler both wait for
    the monitor lock) does not count the time it was late by as silence; and
    a monitor that has just become leader waits ``min(grace, ttl / 2)`` before
    it declares an active dead, however long its own record says the active
    has been silent.
  * **Monitor guarantees the argument needs.** A Paxos version commits only
    after every quorum member accepted it, and a peon accepts v+1 only after
    it applied v (see the NOTE in ``Paxos::handle_accept()``), so a majority
    has applied a promotion before anything later commits. A monitor's
    applied TSO map never moves back (``update_from_paxos()`` refuses an older
    version). Monmap changes are one member at a time.

  The safety argument: the successor's majority intersects every majority
  that vouched for an older epoch; each monitor of the intersection applied
  the promotion before it answered the successor, so every YES it gave the
  older active was sent before the successor's majority was received, and the
  older active's deadline (one ``safe_ttl`` after a send it counts) has
  passed ``ttl`` after that receive time. ``qwait`` carries this over chains
  of promotions in which an active died inside its own quarantine.

* **Monitor Elections and Failover Times:**
  A monitor election does nothing to a healthy active: the monitors answer
  keepalives from their applied maps in or out of quorum, so while a
  majority of them runs, the active keeps its lease through the election.
  What it cannot get without a leader is a window extension, which is a
  commit; it asks for one when half of ``tso_window_ms`` is left, so it
  serves through a leaderless time of up to ``tso_window_ms / 2`` (15 s by
  default) at the least. The new leader starts with what it recorded itself
  of the active's keepalives and beacons, and waits ``min(grace, ttl / 2)``
  before it trusts that record.

  With ``tso_lease_ttl_ms`` = 3000 (the default) and the grace at its
  default (the TTL), a daemon is replaced about ``grace + qwait`` = 2 x TTL
  after it dies: the leader promotes a standby once the active has not been
  heard for 3 s, and the standby serves 3 s after a majority answered it
  (measured: 5.9 to 6.1 s from ``SIGKILL`` to the first timestamp the
  successor serves on three monitors). A graceful stop or ``ceph tso fail``
  hands over without a quarantine (about 0.4 s measured). The daemon sends
  a keepalive to every monitor every ``min(tso_heartbeat_ms, ttl / 4)``
  (500 ms) and holds its lease for ``safe_ttl`` = 2.4 s after the send time
  of the m-th most recent YES, so it keeps serving through three keepalive
  rounds that no majority answers, and stops on the fourth.

* **Operator Notes:**

  * The active must reach a majority of the monitors (2 of 3, 3 of 5). An
    active that reaches only a minority stops serving within its TTL, even
    when the monitor it reaches is the leader, and is replaced.
  * A change of a domain's ``lease_ttl_ms`` applies from the next epoch (an
    increase also raises the current epoch's TTL at once; a decrease never
    shortens it). The first failover after lowering the TTL therefore still
    waits the old TTL (grace and quarantine both use the TTL of the epoch
    being replaced). ``ceph tso fail`` starts the next epoch through a yield,
    without a quarantine, and so applies the new TTL at once.
  * A monitor answers ``tso keepalive`` under its monitor lock. A
    long-running command on a monitor (a large ``ceph tell mon.X ...`` or an
    admin socket command that holds the lock) delays that monitor's answers
    by as long; the active does not mind one slow monitor while the others
    form a majority, but two slow monitors of three stop it after
    ``safe_ttl``.
  * The daemon keeps one authenticated session per monitor for its
    keepalives (one more cluster handle per monitor, with its own messenger
    threads), with every monitor of ``mon dump`` as its ``mon_host``; while
    it cannot open one, it falls back to tell commands, which authenticate for every
    call and so go unanswered during monitor elections (and while the
    monitors' range of global ids is exhausted, 3 to 4.6 s at a time when
    measured under a storm of new connections). With the default 3 s TTL the
    active then stops serving through every election that lasts longer than
    2.4 s.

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

Version 1 carries no authentication. A domain with ``auth_required`` (the
default for new domains) speaks version 2 instead; see *Wire Authentication*
below. Control-plane ``tso beacon``, ``tso config``, ``tso fail``, ``tso rm``,
``tso rotate-key``, ``tso client-key`` and ``tso status`` RPCs are
authenticated via CephX on ``ceph-mon`` (with dedicated ``profile tso``
least-privilege daemon caps, capability-based member ownership,
``FLAG_NOAUDIT`` on routine beacons, bounded domain counts, and
``FEATURE_TSO`` rolling-upgrade quorum gating).
``TsoServer`` rejects a ``req.min_ts`` that is at or above ``upper_ts_`` or
noticeably ahead of the timeline (see *Strictly Disjoint Windows* above) and
any ``req.expected_epoch > active_epoch_``, and TCP connections enforce strict
connection, buffer, and idle-timeout bounds.

Wire Authentication (version 2)
===============================

**Keys.** Each domain has a 32-byte domain key ``K_d`` taken from the
monitor's random source when the domain is created (or when
``auth_required`` is first set on a domain without a key) and on every
``tso rotate-key``. ``TSODomainState`` (encoding version 2; version 1 decodes
as "not required, no key") stores the current key and its id (starting at 1)
and the previous key and id. Only beacon replies carry ``K_d``
(``auth_key``, ``auth_prev_key``, hex); ``tso status``, the map dump and the
health and report output show only ``auth_required`` and ``auth_key_id``.
Every daemon of the domain gets ``K_d`` in its next beacon reply.

A client's key is ``K_c = HMAC-SHA256(K_d, "ceph-tso client key v1" || 0x00
|| le64(client_id))``, where ``client_id`` is the CephX global id of the
client's monitor session. ``tso client-key <domain>`` (``mon r``, hidden, not
audited, answered from the committed map by any monitor) derives ``K_c`` for
the global id of the session that asks, never for an id the caller names,
and returns ``client_id``, ``auth_key_id`` and ``client_key``. It refuses
(``EACCES``) a session without a global id, a forwarded session (the
forwarding monitor does not pass the id on), and sessions whose
``global_id_status`` is ``NONE`` (``auth_none`` and Kerberos, where the
client chooses its own id) or ``RECLAIM_INSECURE``. Daemons derive ``K_c``
from ``K_d`` and the ``client_id`` in the request; each UDP and TCP thread
caches derived keys (512 entries, direct-mapped, no lock, no allocation).

**Requests** (64 bytes, UDP and TCP): the 32-byte version 1 request with
``version = 2`` and ``reserved`` = key id, then ``req_id(8) | client_id(8) |
tag(16)``; ``tag`` = first 16 bytes of ``HMAC-SHA256(K_c, 'Q' || bytes 0..47)``.
The first ``req_id`` of every UDP socket and TCP connection is random, the
rest count up.

**Replies** (64 bytes + redirect): the 40-byte version 1 reply with
``version = 2`` and ``reserved`` = the daemon's *current* key id, then
``req_id(8) | tag(16)``, then ``redirect_len`` bytes; ``tag`` = first 16
bytes of ``HMAC-SHA256(K_c, 'R' || request op || bytes 0..47 || redirect)``
under the key the request used. Tags are compared in constant time. The
request op and ``req_id`` bind a reply to its request; the client id (through
``K_c``) binds it to the client.

**Daemon.** With ``auth_required``: a version 2 request under the current or
the previous key id with a valid tag is served; a bad tag (or a short or
malformed packet) is dropped on UDP and closes the connection on TCP
(``auth_bad_tag``); an unknown key id gets a reply with status
``TSO_ERR_KEY_UNKNOWN (6)``, tagged with ``K_c`` under the current key
(``auth_unknown_key``); a version 1 request gets
``TSO_ERR_UNSUPPORTED_VERSION`` in version 1 format (``auth_v1_refused``).
Without ``auth_required`` a version 2 request is refused the same way
(``auth_v2_refused``). Counters are per-thread slots with plain stores, like
``not_active_replies``. ``local_alloc_*`` calls are in-process and need no
authentication.

**Client.** The client learns ``auth_required`` and the key id from
``tso status`` and its key from ``tso client-key``; it never sends version 1
to a domain it knows requires authentication, and fails with ``-EACCES`` (or
the monitor's error) when it cannot get a key, retrying the monitor at most
once a second. It acts only on a verified version 2 reply that carries the
request id it expects. On UDP anything else is counted
(``auth_rejected_replies``) and ignored until the attempt times out; on TCP
the connection is closed. An unverified reply (a version 1 refusal, a
``KEY_UNKNOWN`` reply, which it cannot verify when its key is not the
daemon's, or a reply that fails the check) only prompts a re-read of the
domain state and key from the monitor, at most once a second. A verified
reply whose key id is newer than the client's makes it fetch the new key.

While the domain does not require authentication, the client also re-reads
the domain state from the monitor at least every
``ClientConfig::auth_off_recheck_ms`` (default 30 s, never more often than
once a second). A client that is already running when
``tso config <domain> --auth-required=true`` is committed therefore stops
accepting version 1 replies within that interval (plus one monitor round
trip), even if something between it and the daemon suppresses the daemon's
refusals and answers it in version 1. The C API uses the default.

That bound holds only for a client that can reach a monitor. The re-read is
an ordinary ``tso status`` command, which the monitors answer only while they
have a quorum: until it is answered, the one caller making it waits (without
limit unless ``rados_mon_op_timeout`` is set) and every other caller keeps
using version 1. A client whose monitor connection is blocked by whoever
forges the version 1 replies therefore stays on version 1 until the
connection returns. Where that matters, restart the clients that were running
before the switch.

**Rotation.** ``tso rotate-key <domain>`` (``tso rwx``, like ``tso fail``)
makes the current key the previous one and installs a new key. Daemons accept
both, so clients move to the new key without errors. Revoking a leaked key
takes **two** rotations: after one, the leaked key is still the previous key
and still accepted.

**Limits.** A holder of ``mon 'allow profile tso'`` can send a beacon and so
obtain ``K_d`` of any domain, and with it every client's ``K_c``: daemon keys
must be guarded like the daemons. A client's key authenticates its global
id, not its CephX entity: two sessions with the same global id share a key.
``K_d`` is in the monitor store (as the rest of the map) and in daemon memory.
``K_d`` (in beacon replies) and ``K_c`` (in ``tso client-key`` replies) travel
over the monitor connection and are confidential only if that connection is
encrypted: that is the default for monitor connections over msgr2
(``ms_mon_client_mode`` and ``ms_mon_service_mode`` prefer ``secure``), and
it is not the case over msgr1. The HMAC uses OpenSSL's low-level SHA-256
calls (deprecated in OpenSSL 3 and not routed through a FIPS provider),
chosen to avoid an allocation per packet.

**No feature bit.** No released monitor has ``FEATURE_TSO`` without this
change, so the map encoding change and the new commands need no new monitor
feature bit; the map still decodes encoding version 1.

Observability
=============

* **Health checks** (``TSO_DOWN``, ``TSO_INSUFFICIENT_STANDBY``; see
  :ref:`health-checks`) are computed by ``TSOMonitor::get_tso_health()`` from
  the TSO map alone and written by ``encode_pending()`` into the same
  transaction as the map. They do not use what a monitor records in RAM of the
  active's keepalives, which differs between monitors and which a new leader
  trusts only after a wait: the map already turns liveness into facts (the
  leader's silence check promotes a standby or clears ``active_id``; standbys
  are pruned after three TTLs). So the checks are the same on every monitor
  and across leader changes, need no grace of their own, and never cause a
  commit in the keepalive path. ``tick()`` proposes on its own only when the committed checks
  differ from those of the map, which happens after a change of
  ``mon_tso_standby_count_wanted``. The summaries carry no count: the monitor
  logs every summary change to the cluster log, which the LogMonitor commits,
  and domains come and go with their daemons; a change of the detail lines is
  not logged.
* **Perf counters** of ``ceph-tso`` (``tso`` section) are published by
  ``TsoDaemonMetrics`` (``src/tso/TsoDaemonMetrics.cc``) from
  ``Server::stats()`` once a second. The allocation path keeps its batch-level
  counters; refused requests are counted per batch in a per-thread, cache-line
  aligned slot with a plain store, and beacon, extension and transition
  counters by the beacon thread, so no request pays for a shared atomic
  increment it did not pay for before.
* **Refused beacons:** ``send_mon_beacon()`` records the error and the
  monitor's status string (``MonChannel::mon_command()`` passes it through);
  ``TsoDaemonMetrics`` logs it (first failure, change of error, then once a
  minute, and the recovery) and ``tso status`` on the admin socket shows it.
  The daemon sets no monitor command timeout (``rados_mon_op_timeout`` is 0),
  so a beacon sent without monitor quorum waits; ``beacon_sent_mono_ms_``
  marks the beacon in flight, and once it is older than the lease TTL the
  daemon holds, ``beacon_state`` is ``waiting`` and the wait is logged. This is
  reporting only: leases, timeouts and failover are unchanged.
* **Keepalives:** every answer to ``tso keepalive`` carries
  ``keepalive_yes``, ``keepalive_no_reason`` (``not_in_quorum_yet``,
  ``no_domain``, ``epoch``, ``not_active``, ``monmap_epoch``; empty for YES),
  the monitor's name, monmap epoch and members, ``lease_check_armed``
  (whether this monitor runs the leader's silence check now) and the applied
  domain state without keys. ``tso status`` on the daemon's admin socket
  shows the lease: the monmap epoch it holds, the YES count and the majority
  it needs, the per-monitor send time of the latest YES, ``qwait_ms``,
  ``quarantine_done`` and ``quarantine_remaining_ms``. The leader logs, at
  level 2, every active it declares dead, with the silence it measured and
  how long it had been leader.
* **Service map:** ``TsoDaemonMetrics`` registers the daemon as
  ``tso.<librados instance id>`` with ``service_daemon_register()`` and sends
  ``service_daemon_update_status()`` when its state (active/standby, epoch)
  changes. Both only record the data in the MgrClient, which sends it when a
  manager session exists.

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
  End-to-end 10-test suite validating 3-daemon election, AdminSocket
  ``tso status``, multi-domain sharding, dual-stack IPv6 loopback, hard
  ``SIGKILL`` failover, rapid same-ID restart fencing, graceful ``SIGTERM``
  yield, admin ``ceph tso fail``, live 3-MON quorum leader ``SIGKILL``
  resilience, 50,000-handoff cross-socket linearizability, and a set of
  hardening regressions (capabilities, spoofed and duplicate beacons, an audit
  log free of beacons, operator settings surviving a daemon restart, and
  ``tso rm`` keeping a domain's marks). With ``--test-mon-crash`` on three or
  more monitors it first splits the monitors with ``SIGSTOP``: T0a cuts the
  leader off from its peons, and the active, which then hears YES from a
  minority only, must stop serving within its safe TTL and serve again in the
  same epoch once a majority answers; T0b stops the leader and the active
  together, and the new leader must promote the standby within the grace
  after its election, the standby must wait out its quarantine, and the old
  active, resumed, must not serve a single request; T0c checks that the TSO
  health checks do not change across a leader change and the failover the
  new leader completes. R1 to R9 are one case per review fix of the
  majority lease that lives in monitor or daemon glue, and L1 to L8 cover
  the lease itself on three monitors (leader monitor killed, active killed,
  both, active stopped and resumed, a wrong promotion, an active that reaches
  only the leader, graceful yields inside and outside a quarantine, and a
  monmap change). The lease cases that are about safety run the daemons with
  ``--tso_step_down=false``, so a daemon that learns of a newer epoch does not
  stop early and hide a lease bug; a UDP probe then checks that no answer of
  an older epoch was sent after the first answer of a newer one.
  ``unittest_tso_lease`` checks the rules of ``src/tso/lease.h`` one by one. T11 covers the health checks (raise, clear,
  ``mon_tso_standby_count_wanted``, failovers without a change, ``tso rm``,
  no TSO commit in steady state), T12 the ``ceph-tso`` perf counters and T13
  the reporting of refused beacons (``EACCES``, ``EEXIST``).
