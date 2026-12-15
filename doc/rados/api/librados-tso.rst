.. _librados-tso:

================================================
 librados-tso (Timestamp Oracle & Sequence API)
================================================

``librados-tso`` is a high-throughput, linearly-ordered Timestamp Oracle (TSO)
and monotonic sequence client/server library backed by the Ceph Monitor
:ref:`TSOMonitor <dev-tso>` service (``PAXOS_TSO``).

It provides both a C++ API (``<rados/librados_tso.hpp>``) and a C ABI
(``<rados/librados_tso.h>``), and links strictly against public ``librados``
(``librados.so.2``) with no private Ceph internal dependencies.

Token Types and Bit Layouts
===========================

``librados-tso`` allocates three distinct classes of 64-bit monotonic tokens.
Choosing the right token type for each operation preserves logical counter
headroom and avoids subtle correctness pitfalls.

.. list-table:: Comparison of ``librados-tso`` Token Types
   :header-rows: 1
   :widths: 18 22 14 16 30

   * - API Call
     - Bit Layout (64-bit)
     - Globally Unique?
     - Gap-Free?
     - Primary Use Cases
   * - ``alloc_ts`` / ``alloc_ts_batch``
     - ``(physical_ms << 18) | logical``
     - **Yes**
     - No (advances with wall clock & failover windows)
     - Percolator / MVCC ``start_ts`` and ``commit_ts``, unique write versions, lock expiry timestamps.
   * - ``alloc_read_ts``
     - ``(physical_ms << 18) | logical``
     - **No** (intentionally shared per server batch)
     - No
     - Read-only MVCC snapshot reads where concurrent readers may safely share a linearizable snapshot timestamp.
   * - ``alloc_seq``
     - Flat unsigned 64-bit counter (starts at ``1``)
     - **Yes**
     - Contiguous within a batch; skips unused tail on failover
     - Corfu / zlog append-log indices, generation numbers, strictly increasing work IDs.

Hybrid Timestamps (``alloc_ts`` and ``alloc_ts_batch``)
-------------------------------------------------------

Hybrid timestamps use a 64-bit unsigned integer layout compatible with TiKV/PD:

.. code-block:: text

   63                                              18 17                 0
   +-------------------------------------------------+-------------------+
   |        physical_ms (46 bits, ms since 1970)     | logical (18 bits) |
   +-------------------------------------------------+-------------------+

* **Upper 46 bits (physical time):** milliseconds since the Unix epoch
  (``now_wall_ms() << 18``). Keeping bit 63 clear for signed 64-bit MON
  ``CephInt`` parameters (such as ``min_ts``) leaves 45 physical bits
  (~1,115 years, valid until year 3085).
* **Lower 18 bits (logical counter):** ``262,144`` timestamps per millisecond
  (**262.14M TSO/s** without drifting ahead of wall-clock time).
* **Behavior above 262.14M TSO/s:** The active server tracks ``next_ts`` as a
  flat 64-bit atomic counter fenced by its MON-committed window
  ``[base_ts, upper_ts)``. If sustained demand exceeds 262,144/ms, the 18-bit
  logical field carries cleanly into the upper physical-ms bits. Uniqueness and
  strict monotonicity are completely preserved, but ``ts >> 18`` will
  temporarily lead wall-clock time until demand drops below 262M/s.
* **Decoding physical time for lock TTLs / GC:**

  .. code-block:: cpp

     uint64_t approx_wall_ms(uint64_t ts) {
       return ts >> 18;
     }

  ``(now_ts >> 18) - (lock_ts >> 18)`` is an estimate of the time between two
  timestamps of the same domain, not a measurement. Each failover starts the
  new leader's window where the old one ended, up to ``window_ms`` ahead of
  wall-clock time, so the difference can jump by that much; and while the
  timeline is ahead of the wall clock it advances by one tick per allocation
  only, so the difference can stay near zero for just as long. Do not let a
  lock TTL or a GC horizon depend on it alone: bound it with a clock of your
  own, the way ``cls_percolator`` keeps a lock's age within one second of the
  OSD's own measurement.

* **When to use ``alloc_ts_batch``:**
  Use ``alloc_ts_batch(N, base_ts, count)`` (up to ``65,536`` per RPC) when a
  single caller owns a burst of writes—such as a bulk ingest pipeline or an
  in-memory transaction commit batch—and will immediately consume the returned
  contiguous range ``[base_ts, base_ts + count)``.

  .. warning::

     Do **not** hoard unused timestamps from ``alloc_ts_batch()`` in a
     long-lived client cache for future unrelated transactions. Issuing a
     pre-fetched timestamp ``t1`` to a transaction that starts *after* another
     client already committed at ``t2 > t1`` violates external consistency
     (real-time linearizability). Only batch timestamps for operations that have
     already arrived and are ready to linearize together.

Shared Read-Only Snapshot Timestamps (``alloc_read_ts``)
--------------------------------------------------------

``alloc_read_ts()`` returns a hybrid timestamp from the exact same timeline as
``alloc_ts()``, guaranteeing strict external consistency:

* Every write transaction that completed ``alloc_ts()`` before
  ``alloc_read_ts()`` was invoked has ``commit_ts < read_ts``.
* Every write transaction that invokes ``alloc_ts()`` after ``alloc_read_ts()``
  completes receives ``commit_ts > read_ts``.

Unlike ``alloc_ts()``, concurrent ``alloc_read_ts()`` requests that arrive
together in the same server ``recvmmsg()`` batch (up to 64 packets) share a
**single** logical tick.

* **Use ``alloc_read_ts()`` for:** read-only MVCC / Percolator snapshot reads,
  point-in-time listings, and consistent secondary reads.
* **Never use ``alloc_read_ts()`` for:** write locks, commit timestamps, MVCC
  write-column keys, or unique IDs—two concurrent callers may receive the exact
  same value.

Flat Monotonic Sequence Tokens (``alloc_seq``)
----------------------------------------------

``alloc_seq(out_base_seq, batch_size)`` allocates a contiguous block of
``batch_size`` strictly unique, strictly increasing unsigned 64-bit integers
from an independent MON-leased window ``[seq_base, seq_upper)`` (default
window size ``10,000,000,000``, matching the ``7.86B`` hybrid timestamp span
of ``tso_window_ms = 30000`` so even saturated hundreds-of-millions/s sequence
workloads commit to ``ceph-mon`` only once every ~20--30 s; tunable down to
``1,000`` via ``ceph tso config`` for low-QPS domains that prefer smaller
failover gaps). Sequence and hybrid timestamp windows extend independently
(``extend_seq`` vs. ``extend_ts``) so heavy ``alloc_seq`` traffic never drifts
``saved_upper_ts`` ahead of wall clock.

A single call grants at most ``65,536`` tokens (``rados::tso::kMaxAllocBatch``,
``RADOS_TSO_MAX_ALLOC_BATCH`` in C). Because ``alloc_seq`` reports no count --
on success the caller owns exactly ``[base_seq, base_seq + batch_size)`` -- a
larger ``batch_size`` is rejected with ``-EINVAL`` rather than truncated; split
bigger reservations into several calls. (``alloc_ts_batch`` instead clamps the
request and reports the granted size in ``out_count``.)

* **Contiguity vs. failover holes:** Tokens are dense and gap-free while a
  single leader serves within its window. After a leader crash, restart, or
  administrative failover, the newly elected leader starts at
  ``saved_seq_upper``, leaving an unused gap for the crashed leader's
  unallocated tail.
* **How to use effectively:** In Corfu/zlog-style append logs, writers append
  at their assigned ``seq`` and readers/trimming protocols must handle
  unwritten failover holes (for example, by sealing/filling holes past a trim
  or recovery boundary).

Effective Usage Patterns
========================

Client Lifecycle and Thread Safety
----------------------------------

* **Share one ``rados::tso::Client`` per process per domain.** Both C++
  ``rados::tso::Client`` and C ``rados_tso_client_t`` are fully thread-safe.
* In default UDP mode (``Transport::UDP``), each calling thread automatically
  maintains its own lock-free ``thread_local`` connected UDP socket. Sharing a
  single ``Client`` across worker threads incurs **zero** client mutexes on the
  hot path and deduplicates leader refreshes (single-flight, rate-limited to
  once per 25 ms during failover) so worker threads never storm ``ceph-mon``.
* **Avoid creating a ``Client`` per request.** Constructing a fresh client
  forces a cold ``tso status`` MON round-trip and socket setup on its first
  call.

Causal Handoffs with ``min_ts``
-------------------------------

The optional ``min_ts`` parameter guarantees the returned timestamp satisfies
``out_ts > min_ts`` (even if the active leader's local wall clock is behind
another host or if the caller received ``min_ts`` out-of-band).

* **Direct real-time ordering:** If Client A completes ``alloc_ts() -> t1``
  before Client B invokes ``alloc_ts() -> t2`` against the same domain,
  ``t2 > t1`` is guaranteed unconditionally even with ``min_ts = 0``.
* **Out-of-band causal dependencies:** If an operation observed a timestamp
  ``t_seen`` stored on an OSD object (for example, a Percolator lock's
  ``start_ts`` or ``max_ts``) and needs a commit timestamp strictly greater
  than ``t_seen``, pass ``min_ts = t_seen``:

  .. code-block:: cpp

     uint64_t commit_ts = 0;
     int r = client.alloc_ts(commit_ts, /*min_ts=*/std::max(start_ts, max_seen_ts));

* **A floor is a timestamp you have seen, not a way to skip ahead:** the
  server refuses (``-EINVAL``) a ``min_ts`` that is at or beyond its current
  window, or 65,536 ticks or more above the newest timestamp it could issue
  right now. Timestamps obtained from this domain, and commit timestamps that
  an OSD derived from them, are always accepted.

Horizontal Sharding with ``domain``
-----------------------------------

``TSOMonitor`` manages independent leaders and disjoint windows per named
``domain`` (default ``"default"``).

* **When to use multiple domains:** Distinct tenants, zones, or completely
  disjoint keyspaces can each run their own ``ceph-tso`` group under separate
  domain names (for example, ``zone-us-east`` and ``zone-eu-west``) to scale
  aggregate cluster TSO throughput horizontally.
* **Critical rule:** Timestamps from **different domains** are *not* globally
  ordered against one another. Every operation that reads or writes overlapping
  keys or participates in the same multi-object transaction **must** use the
  same ``domain``.

Choosing UDP vs. TCP Transport
------------------------------

* **``Transport::UDP`` (default):** Recommended for internal Ceph cluster
  networks. Uses 40-byte versioned datagrams with 64-bit ``req_id`` nonce
  validation, lock-free thread-local sockets, and multi-core ``SO_REUSEPORT``
  ``recvmmsg``/``sendmmsg`` batching on the server (~7--14 us P50, up to
  2.8M unbatched / 367M batched TSO/s).
* **``Transport::TCP``:** Recommended across lossy links or restrictive
  firewalls where UDP is blocked or dropped frequently. When
  ``ClientConfig::coalesce_tcp = true`` (default), concurrent threads sharing
  one ``Client`` automatically coalesce into a single batched TCP RPC.

Co-Located Embedding (Zero-Socket Fast Path)
--------------------------------------------

Services that want to avoid running standalone ``ceph-tso`` daemons can embed
``rados::tso::Server`` directly inside their own daemon processes and attach it
to their local ``rados::tso::Client``:

.. code-block:: cpp

   rados::tso::Server server(&rados, server_cfg);
   server.start();

   rados::tso::ClientConfig ccfg;
   ccfg.domain = server_cfg.domain;
   ccfg.local_server = &server;
   rados::tso::Client client(&rados, ccfg);

When the local process is the MON-elected leader for ``domain``, ``client``
allocates directly from ``server``'s in-process atomic counters with zero
sockets or syscalls. When the local process is a standby, ``client`` routes
transparently over UDP/TCP to the active peer.

Error Handling and Fallbacks
----------------------------

* ``-ENOENT``: No active TSO leader exists in ``domain`` on cold start (fails
  fast after ~100 ms across 3 status polls so callers can fall back cleanly,
  e.g., to an OSD-hosted fallback or abort).
* ``-ETIMEDOUT``: A leader failover or network partition lasted longer than
  ``failover_timeout_ms`` (default ``30000`` ms, far above the about 6 s,
  two lease TTLs of the default 3000 ms, that replacing a crashed daemon
  takes, so hard daemon crashes recover without ``-ETIMEDOUT``). Retry or surface a transient timeout to the caller.
* ``-EINVAL``: Invalid handle, null output pointer, or invalid arguments
  (including an ``alloc_seq`` batch above ``65,536`` and a ``min_ts`` that the
  leader refuses: see *Causal Handoffs with min_ts*).

Code Examples
=============

C++ Example (MVCC Write + Read-Only Snapshot + Sequence)
--------------------------------------------------------

Link with ``-lrados-tso -lrados -lpthread``.

.. code-block:: cpp

   #include <iostream>
   #include <rados/librados.hpp>
   #include <rados/librados_tso.hpp>

   int main() {
     librados::Rados rados;
     if (rados.init("admin") < 0 ||
         rados.conf_read_file("/etc/ceph/ceph.conf") < 0 ||
         rados.connect() < 0) {
       return 1;
     }

     // Share ONE long-lived Client across all worker threads in this process.
     rados::tso::ClientConfig cfg;
     cfg.domain = "default";
     cfg.transport = rados::tso::Transport::UDP;
     cfg.failover_timeout_ms = 30000;
     rados::tso::Client tso(&rados, cfg);

     // 1. Read-write transaction: allocate unique start_ts and commit_ts.
     uint64_t start_ts = 0, commit_ts = 0;
     if (tso.alloc_ts(start_ts) == 0) {
       // ... prewrite locks at start_ts ...
       if (tso.alloc_ts(commit_ts, /*min_ts=*/start_ts) == 0) {
         std::cout << "tx start=" << start_ts << " commit=" << commit_ts
                   << " (~wall_ms=" << (commit_ts >> 18) << ")\n";
       }
     }

     // 2. Read-only snapshot transaction: use shared alloc_read_ts().
     uint64_t read_ts = 0;
     if (tso.alloc_read_ts(read_ts) == 0) {
       std::cout << "snapshot read_ts=" << read_ts << "\n";
     }

     // 3. Append-log sequence batch: allocate 16 contiguous log positions.
     uint64_t base_seq = 0, epoch = 0;
     if (tso.alloc_seq(base_seq, /*batch_size=*/16, &epoch) == 0) {
       std::cout << "seq=[" << base_seq << ", " << (base_seq + 16)
                 << ") epoch=" << epoch << "\n";
     }

     rados.shutdown();
     return 0;
   }

C ABI Example
-------------

Link with ``-lrados-tso -lrados``.

.. code-block:: c

   #include <stdio.h>
   #include <rados/librados.h>
   #include <rados/librados_tso.h>

   int example_c_tso(rados_t cluster) {
     rados_tso_client_t cli = NULL;
     int r = rados_tso_client_create(cluster, "default", &cli);
     if (r < 0) {
       return r;
     }

     uint64_t ts = 0, read_ts = 0, base_seq = 0, epoch = 0;
     r = rados_tso_alloc_ts(cli, 0, &ts);
     if (r == 0) {
       r = rados_tso_alloc_read_ts(cli, ts, &read_ts);
     }
     if (r == 0) {
       r = rados_tso_alloc_seq(cli, 4, &base_seq, &epoch);
     }
     if (r == 0) {
       printf("ts=%llu read_ts=%llu seq=%llu epoch=%llu\n",
              (unsigned long long)ts,
              (unsigned long long)read_ts,
              (unsigned long long)base_seq,
              (unsigned long long)epoch);
     }

     rados_tso_client_destroy(cli);
     return r;
   }

Operating Standalone ``ceph-tso`` Daemons
=========================================

Deploy 2 or 3 ``ceph-tso`` daemons per domain for high availability (one active
leader plus hot standbys):

.. code-block:: sh

   ceph-tso --id tso.a \
     --domain default \
     --bind-addr 0.0.0.0:9280 \
     --advertise-addr 10.0.0.11:9280 \
     --udp-threads 4

Every command-line option has a configuration option of the same meaning
(``tso_domain``, ``tso_bind_addr``, ``tso_advertise_addr``, ``tso_member_id``,
``tso_eligible``, ``tso_lease_ttl_ms``, ``tso_window_ms``, ``tso_seq_window``,
``tso_heartbeat_ms``, ``tso_udp_threads``), so a daemon can be configured
entirely in ``ceph.conf`` or the configuration database. Without
``tso_member_id`` the member id is ``<entity>-<hostname>-<pid>``, which
changes with every restart; give each daemon a fixed one.

To deploy with cephadm, see :ref:`cephadm-tso`.

**Manual deployment with systemd.** The packages ship ``ceph-tso@.service``
and ``ceph-tso.target`` (part of ``ceph.target``). The instance name is the
CephX id, so ``ceph-tso@tso.a`` runs as ``client.tso.a`` and reads its key
from ``/etc/ceph/ceph.client.tso.a.keyring``. On each daemon host:

.. code-block:: sh

   ID=tso.$(hostname -s)
   ceph auth get-or-create client.$ID mon 'profile tso' \
     -o /etc/ceph/ceph.client.$ID.keyring
   chown ceph:ceph /etc/ceph/ceph.client.$ID.keyring

   ceph config set client.$ID tso_domain default
   ceph config set client.$ID tso_member_id $(hostname -s)
   ceph config set client.$ID tso_advertise_addr 10.0.0.11:9280   # this host

   systemctl enable --now ceph-tso@$ID

``tso_bind_addr`` defaults to ``0.0.0.0:9280``; open that port for both UDP
and TCP in the firewall. Settings shared by all daemons of a domain can be set
once, for example ``ceph config set client.tso tso_domain default``. A daemon
stopped with ``systemctl stop`` gives up its lease, and a standby takes over
at once. Log files are ``/var/log/ceph/ceph-client.tso.<id>.log``.

**CephX capabilities:**

* ``ceph-tso`` daemons require only ``mon 'allow profile tso'`` (which grants
  ``mon r`` and ``tso rw`` for ``tso beacon`` / ``tso status``, without
  granting cluster-wide ``mon rw`` or ``tso fail`` privileges).
* ``librados-tso`` clients require only ``mon 'allow r'`` (to issue
  ``tso status`` and ``tso client-key``).
* Administrative operations (``ceph tso fail``, ``ceph tso config``,
  ``ceph tso rotate-key`` and ``ceph tso rm``) require ``tso rwx`` (included in ``client.admin`` /
  ``mon 'allow *'`` or an explicit ``allow service tso rwx`` grant).

**Administrative commands:**

.. code-block:: sh

   # Inspect all domains or a specific domain from ceph-mon
   ceph tso status
   ceph tso status default

   # Safely tune domain lease TTL / windows (a lower TTL applies from the next epoch)
   ceph tso config default --lease-ttl-ms 3000 --window-ms 30000 --seq-window 10000000000

   # Administratively rotate leadership (unconditionally lease-safe two-phase drain->yield)
   ceph tso fail default

   # Require authenticated requests (the default for new domains), or not
   ceph tso config default --auth-required=true

   # Replace the domain key; run it twice to revoke a leaked key
   ceph tso rotate-key default

   # Delete an idle domain (requires no active leader or live members)
   ceph tso rm my-retired-domain

   # Also forget the epoch, timestamp and sequence marks of a removed domain
   ceph tso rm my-retired-domain --purge

   # Inspect local daemon counters and window bounds via admin socket
   ceph --admin-daemon /var/run/ceph/ceph-client.tso.a.asok tso status

**Domain settings.** ``--lease-ttl-ms``, ``--window-ms`` and ``--seq-window`` on
the ``ceph-tso`` command line only take effect when that daemon's first beacon
creates the domain. Afterwards the domain's settings are changed with
``ceph tso config`` alone, and they survive daemon restarts and failovers. A
domain can also be created ahead of its daemons with ``ceph tso config``.

**Removing a domain.** ``ceph tso rm`` keeps the removed domain's epoch and
its timestamp and sequence high-water marks (``ceph tso status`` lists them
under ``removed``). If a domain of the same name is created later, it
continues above them, so timestamps and sequence numbers that the old domain
handed out are never issued a second time and clients that are still running
are not confused by an epoch that starts over. Add ``--purge`` only when
nothing stamped by the old domain is left. Removed names count towards the
limit of 256 domains until they are purged.

**Authentication.** In a domain with ``auth_required`` (the default for new
domains; ``ceph tso status`` shows it with the current ``auth_key_id``),
every request and reply carries a 16-byte HMAC-SHA256 tag under a key that
the monitors derive for the client's CephX global id (``tso client-key``,
which the library calls; it needs only ``mon 'allow r'``). Daemons get the
domain key in their beacon replies. Clients therefore need CephX (not
``auth_none`` or Kerberos); with anything else, allocation fails with
``-EACCES``. A domain with ``auth_required=false`` speaks the unauthenticated
version 1 protocol, and clients follow a change of the setting by themselves:
a running client re-reads the setting at least every 30 s
(``ClientConfig::auth_off_recheck_ms``), so after
``ceph tso config <domain> --auth-required=true`` it is protected within that
interval, provided it can reach a monitor (restart clients that were running
before the switch to be certain).
``ceph tso rotate-key`` replaces the domain key without interrupting clients;
the previous key stays valid until the next rotation, so revoking a leaked
key takes **two** rotations. Keys of daemons (``profile tso``) can obtain the
domain key and must be protected accordingly. Details are in the
developer documentation (``doc/dev/tso.rst``).

**The lease and the monitors.** The active daemon renews its lease with
every monitor, every 500 ms, and needs YES answers from a majority of them
(2 of 3, 3 of 5): place it where it reaches a majority. A monitor election
does nothing to a healthy active while its timestamp window lasts (at least
half of ``tso_window_ms``, 15 s by default). A daemon that dies is replaced
about two lease TTLs later (6 s with the default 3 s TTL): the leader waits
for the TTL before it promotes a standby, and the standby waits another TTL
before it serves. ``systemctl stop`` and ``ceph tso fail`` hand over in well
under a second. A change of ``--lease-ttl-ms`` applies from the next epoch, so
the first failover after lowering it still takes the old TTL; ``ceph tso
fail`` starts the next epoch at once. A command that keeps a monitor busy
(holding its lock) delays that monitor's keepalive answers for as long.

Monitoring
==========

**Health checks.** The monitors raise two health checks for TSO domains (see
:ref:`health-checks`):

* ``TSO_DOWN`` (``HEALTH_ERR``): a domain has no active ``ceph-tso`` daemon,
  so its clients get no timestamps or sequence numbers and every transaction
  that uses the domain stops. It is raised when the monitors give up on the
  active daemon, that is when its lease TTL has run out (``lease_ttl_ms``,
  3 s by default) and no live standby could be promoted, or at once when the
  last daemon shuts down gracefully. A domain that was created with
  ``ceph tso config`` and that no daemon has joined yet does not raise it.
* ``TSO_INSUFFICIENT_STANDBY`` (``HEALTH_WARN``): a domain's active daemon has
  fewer eligible standbys than ``mon_tso_standby_count_wanted`` (default 1),
  so there is nothing to fail over to. Set the option to 0 for deliberate
  single-daemon domains:

  .. prompt:: bash $

     ceph config set mon mon_tso_standby_count_wanted 0

``ceph health detail`` names each domain:

.. code-block:: console

   HEALTH_ERR one or more TSO domains are offline; insufficient standby ceph-tso daemons available
   [ERR] TSO_DOWN: one or more TSO domains are offline
       tso domain orders is offline because no ceph-tso daemon is active for it
   [WRN] TSO_INSUFFICIENT_STANDBY: insufficient standby ceph-tso daemons available
       tso domain default (active tso.a) has 0 standby daemons; want 1

Both checks are computed from the committed TSO map, so they are the same on
every monitor and survive monitor elections; they change in the same commit
as the map. ``ceph tso rm`` clears the checks of the domain it removes. A
standby that stops is still counted until the monitors drop it, three lease
TTLs after its last beacon.

**Perf counters.** ``ceph-tso`` registers a ``tso`` section of perf counters
(``ceph daemon <asok> perf dump tso``). They are copied from the server's own
counters once a second, so they may be up to a second old:

============================  =====================================================
``ts_allocated``              timestamps handed out (each one of a batch counts)
``read_ts_allocated``         read timestamps handed out (each caller counts)
``seq_allocated``             sequence numbers handed out
``udp_packets``,              UDP requests received, and the receive batches they
``udp_batches``               came in
``not_active_replies``        requests refused (``NOT_LEADER``, ``LEASE_EXPIRED``,
                              with a redirect when the active daemon is known)
``ts_window_extensions``,     window extensions the monitor granted
``seq_window_extensions``
``beacons_sent``,             beacons to the monitor, those that failed, those
``beacons_failed``,           failed in a row (gauge), and the round trip of the
``beacon_failures_in_row``,   answered ones (average and last); gauge
``beacon_ok_age_ms``,         ``beacon_ok_age_ms``: ms since the last answered
                              beacon (since start, if never)
``beacon_rtt``,
``beacon_rtt_last``
``became_active``,            epochs this daemon began to serve / stopped serving
``left_active``
``active``                    gauge: 1 while serving an epoch with a valid lease
``epoch``, ``known_epoch``    gauges: epoch served (0 if none), newest epoch known
``lease_remaining_ms``        gauges, 0 when not active: what is left of the
``ts_window_remaining_ms``    lease, of the timestamp window (in ms of time) and
``seq_window_remaining``      of the sequence window
``auth_required``,            gauges: 1 if the domain requires authentication,
``auth_key_id``               current domain key id known to the daemon
``auth_requests``             authenticated requests accepted
``auth_bad_tag``              requests dropped (UDP) or connections closed (TCP)
                              for a bad tag or malformed version 2 request
``auth_unknown_key``          requests under a key id the daemon does not have
``auth_v1_refused``,          version 1 requests refused in a domain that
``auth_v2_refused``           requires authentication, and version 2 requests
                              refused in one that does not
============================  =====================================================

**Refused beacons.** A daemon whose beacons the monitor refuses can neither
serve nor take over; the usual causes are a key without
``mon 'allow profile tso'`` (``EACCES``) and a second daemon started with the
``member_id`` of a live one (``EEXIST``). ``ceph-tso`` logs the error with the
monitor's message when it first happens and whenever the error changes, then
once a minute while it lasts, and once more when beacons are answered again.
``ceph-tso`` sets no monitor command timeout, so while the monitors have no
quorum a beacon neither succeeds nor fails: it waits. Once it has waited
longer than the lease TTL the daemon holds (the domain's ``lease_ttl_ms`` from
the monitor's last answer, else ``--lease-ttl-ms``), the daemon's lease has
run out and it serves nothing; it logs that once, and once more when the
beacon is answered or fails.

``tso status`` on its admin socket shows ``beacon_state``: ``ok`` (the last
beacon was answered), ``failing`` (the last one was refused or failed),
``waiting`` (the beacon in flight has waited longer than the lease TTL), or
``never_answered`` (the monitor has never answered a beacon of this daemon;
this takes priority, and a healthy standby never shows it). Next to it are
``beacon_failures_in_row``, ``beacon_in_flight_ms``, ``lease_ttl_ms``,
``last_beacon_ok_age_ms`` and ``last_beacon_error`` (``errno``, ``error``, the
monitor's ``status`` and ``age_ms``). For alerting, the perf gauge
``beacon_ok_age_ms`` (time since the last answered beacon, or since the
daemon started) covers all of these: above the lease TTL the daemon holds no
lease, whatever the reason:

.. code-block:: console

   $ ceph daemon /var/run/ceph/ceph-client.tso.a.asok tso status
   ...
       "beacon_state": "never_answered",
       "beacon_failures_in_row": 17,
       "last_beacon_ok_age_ms": null,
       "last_beacon_error": {
           "errno": 13,
           "error": "(13) Permission denied",
           "status": "access denied",
           "age_ms": 22
       }

**Service map.** Each ``ceph-tso`` registers with the manager as a daemon of
the ``tso`` service, under its librados instance (global) id as rgw and
rbd-mirror do. Its metadata hold ``id`` (its cephx id without a leading
``tso.``: ``client.tso.a`` gives ``a``), ``entity`` (the full cephx name),
``member_id``, ``domain`` and ``addr``, next to the usual host metadata; its
status (``domain``, ``member_id``, ``addr``, ``state`` ``active`` or
``standby``, ``epoch``) is sent again whenever it changes. So ``ceph -s`` and
``ceph service dump`` list the daemons and the manager collects their
counters. The daemon neither waits for nor depends on a manager.

For protocol internals, wire framing, formal P verification, and failover
guarantees, see :ref:`dev-tso`.
