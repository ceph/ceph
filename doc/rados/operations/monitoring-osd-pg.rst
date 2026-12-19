.. _rados_operations_monitoring_osd_pg:

=========================
 Monitoring OSDs and PGs
=========================

.. meta::
   :description: Check that OSDs are up and in, read placement group states, find stuck PGs and an object's location, and track PG vulnerability and rebuild duration counters.
   :ceph-page-type: procedure

High availability and high reliability require a fault-tolerant approach to
managing hardware and software issues. Ceph has no single point of failure and
it can service requests for data even when in a "degraded" mode. Ceph's
:doc:`data placement <data-placement>` introduces a layer of indirection to
ensure that data doesn't bind directly to specific OSDs. For this reason,
tracking system faults requires finding the
:ref:`placement group <placement groups>` (PG) and the underlying OSDs at the
root of the problem.

.. tip:: A fault in one part of the cluster might prevent you from accessing a
   particular object, but that doesn't mean that you are prevented from
   accessing other objects.  When you run into a fault, don't panic. Just
   follow the steps for monitoring your OSDs and placement groups, and then
   begin troubleshooting.

Ceph is self-repairing. However, when problems persist, monitoring OSDs and
placement groups will help you identify the problem.


Monitoring OSDs
===============

An OSD is either *in* service (``in``) or *out* of service (``out``). An OSD is
either running and reachable (``up``), or it is not running and not
reachable (``down``). 

If an OSD is ``up``, it may be either ``in`` service (clients can read and
write data) or it is ``out`` of service. If the OSD was ``in`` but then due to a failure or a manual action was set to the ``out`` state, Ceph will migrate placement groups to the other OSDs to maintain the configured redundancy.  

If an OSD is ``out`` of service, CRUSH will not assign placement groups to it.
An OSD that is ``down`` stays ``in`` until the Monitors mark it ``out``.
Unless the ``noout`` flag is set, they normally do so after it has been
``down`` for :confval:`mon_osd_down_out_interval` seconds (``600`` by
default).

.. note:: If an OSD is ``down`` and ``in``, there is a problem and this
   indicates that the cluster is not in a healthy state.

.. ditaa::

           +----------------+        +----------------+
           |                |        |                |
           |   OSD #n In    |        |   OSD #n Up    |
           |                |        |                |
           +----------------+        +----------------+
                   ^                         ^
                   |                         |
                   |                         |
                   v                         v
           +----------------+        +----------------+
           |                |        |                |
           |   OSD #n Out   |        |   OSD #n Down  |
           |                |        |                |
           +----------------+        +----------------+

If you run the commands ``ceph health``, ``ceph -s``, or ``ceph -w``,
you might notice that the cluster does not always show ``HEALTH_OK``. Don't
panic. There are certain circumstances in which it is expected and normal that
the cluster will **NOT** show ``HEALTH_OK``:

#. You haven't started the cluster yet.
#. You have just started or restarted the cluster and it's not ready to show
   health statuses yet, because the PGs are in the process of being created and
   the OSDs are in the process of peering.
#. You have just added or removed an OSD.
#. You have just modified your cluster map.

Checking to see if OSDs are ``up`` and running is an important aspect of monitoring them:
whenever the cluster is up and running, every OSD that is ``in`` the cluster should also
be ``up`` and running. To see if all of the cluster's OSDs are running, run the following
command:

.. prompt:: bash $

    ceph osd stat

The output shows the total number of OSDs (x), how many are ``up`` (y) and
``in`` (z) and for how long, and the map epoch (eNNNN)::

    x osds: y up (since <time>), z in (since <time>); epoch: eNNNN

If the number of OSDs that are ``in`` the cluster is greater than the number of
OSDs that are ``up``, run the following command to identify the ``ceph-osd``
daemons that are not running:

.. prompt:: bash $

    ceph osd tree

::

    ID  CLASS  WEIGHT   TYPE NAME       STATUS  REWEIGHT  PRI-AFF
    -1         2.00000  root default
    -3         2.00000      host node1
     0    ssd  1.00000          osd.0       up   1.00000  1.00000
     1    ssd  1.00000          osd.1     down   1.00000  1.00000

.. tip:: Searching through a well-designed CRUSH hierarchy to identify the physical
   locations of particular OSDs might help you troubleshoot your cluster.

If an OSD is ``down``, start it. On a cluster deployed with cephadm, run the
following command:

.. prompt:: bash #

   ceph orch daemon start osd.1

On a cluster installed from packages without cephadm, run the following command
on the OSD host:

.. prompt:: bash #

   systemctl start ceph-osd@1

For problems associated with OSDs that have stopped or won't restart, see :ref:`osd-not-running`.


PG Sets
=======

When CRUSH assigns a PG to OSDs, it takes note of how many object replicas or
shards of the PG the pool requires and then assigns each of them to a different
OSD.
For example, if the pool requires three replicas of a PG, CRUSH might assign
them individually to ``osd.1``, ``osd.2`` and ``osd.3``. CRUSH seeks a
pseudo-random placement that takes into account the failure domains that you
have set in your :ref:`CRUSH map <rados-crush-map>`; for this reason, PGs are
rarely assigned to immediately adjacent OSDs in a large cluster.

Ceph processes client requests with the **Acting Set** of OSDs: the OSDs that
are currently responsible for the PG. By contrast, the **Up Set** is the set of
OSDs to which CRUSH (with any ``pg-upmap`` exceptions) maps the PG: the OSDs
that should hold it. When the two differ, Ceph moves or copies data to the Up
Set. See :ref:`Placement Group Concepts <rados_operations_pg_concepts>`.

Sometimes an OSD in the Acting Set is ``down`` or otherwise unable to
service requests for objects in the PG. When this kind of situation
arises, don't panic. Common examples of such a situation include:

- You added or removed an OSD, CRUSH reassigned the PG to 
  other OSDs, and this reassignment changed the composition of the Acting Set and triggered
  the migration of data by means of a "backfill" process.
- An OSD was ``down``, was restarted, and is now ``recovering``.
- An OSD in the Acting Set is ``down`` or unable to service requests,
  and another OSD has temporarily assumed its duties.

Typically, the Up Set and the Acting Set are identical. When they are not, it
might indicate that Ceph is migrating the PG (in other words, that the PG has
been ``remapped``), that an OSD is recovering, or that there is a problem with
the cluster.

To retrieve a list of PGs, run the following command:

.. prompt:: bash $

    ceph pg dump

To see which OSDs are within the Acting Set and the Up Set for a specific PG, run the following command:

.. prompt:: bash $

    ceph pg map {pg-num}

The output provides the following information: the osdmap epoch (eNNN), the PG number
({pg-num}), the OSDs in the Up Set (up[]), and the OSDs in the Acting Set
(acting[])::

    osdmap eNNN pg {raw-pg-num} ({pg-num}) -> up [0,1,2] acting [0,1,2]

.. note:: If the Up Set and the Acting Set do not match, this might indicate
   that the cluster is rebalancing itself or that there is a problem with 
   the cluster.


Peering
=======

Before you can write data to a PG, it must be in an ``active`` state and it
will preferably be in a ``clean`` state. For Ceph to determine the current
state of a PG, peering must take place.  That is, the primary OSD of the PG
(the first OSD in the Acting Set) must peer with the secondary and the following
OSDs so that consensus on the current state of the PG can be established. In
the following diagram, we assume a pool with three replicas of the PG:

.. ditaa::

           +---------+     +---------+     +-------+
           |  OSD 1  |     |  OSD 2  |     | OSD 3 |
           +---------+     +---------+     +-------+
                |               |              |
                |  Request To   |              |
                |     Peer      |              |
                |-------------->|              |
                |<--------------|              |
                |    Peering                   |
                |                              |
                |         Request To           |
                |            Peer              |
                |----------------------------->|
                |<-----------------------------|
                |          Peering             |

The OSDs also report their status to the monitor. For details, see
:doc:`Configuring Monitor/OSD Interaction </rados/configuration/mon-osd-interaction>`.
To troubleshoot peering issues, see :ref:`failures-osd-peering`.


Monitoring PG States
====================

If you run the commands ``ceph health``, ``ceph -s``, or ``ceph -w``,
you might notice that the cluster does not always show ``HEALTH_OK``. After
first checking to see if the OSDs are running, you should also check PG
states. There are certain PG-peering-related circumstances in which it is expected
and normal that the cluster will **NOT** show ``HEALTH_OK``:

#. You have just created a pool and the PGs haven't peered yet.
#. The PGs are recovering.
#. You have just added an OSD to or removed an OSD from the cluster.
#. You have just modified your CRUSH map and your PGs are migrating.
#. Ceph doesn't have enough storage capacity to complete backfilling operations.

Inconsistent data in different replicas of a PG is not normal: it raises
``PG_DAMAGED`` and ``OSD_SCRUB_ERRORS`` at ``HEALTH_ERR`` and needs a repair
(see :doc:`/rados/troubleshooting/troubleshooting-pg`).

If one of these circumstances causes Ceph to show ``HEALTH_WARN``, don't
panic. In many cases, the cluster will recover on its own. In some cases, however, you
might need to take action. An important aspect of monitoring PGs is to check their
status as ``active`` and ``clean``: that is, it is important to ensure that, when the
cluster is up and running, all PGs are ``active`` and (preferably) ``clean``.
To see the status of every PG, run the following command:

.. prompt:: bash $

    ceph pg stat

The output provides the following information: the total number of PGs (x), how many
PGs are in a particular state such as ``active+clean`` (y), and the
amount of data stored (z). ::

    x pgs: y active+clean; z GiB data, aa GiB used, bb TiB / cc TiB avail

.. note:: It is common for Ceph to report multiple states for PGs (for example,
   ``active+clean``, ``active+clean+remapped``, or ``active+clean+scrubbing``).

Here Ceph shows not only the PG states, but also the raw storage capacity used
(aa), the raw capacity remaining (bb), and the total raw capacity of all OSDs
(cc). Ceph scales each figure to a suitable unit. These values can be important
in a few cases:

- The cluster is reaching its ``nearfull_ratio`` or ``full_ratio``.
- Data is not being distributed across the cluster due to an error in the
  CRUSH configuration.


.. topic:: Placement Group IDs

   PG IDs consist of the pool number (not the pool name) followed by a period
   (.) and a hexadecimal number. You can view pool numbers and their names in
   the output of ``ceph osd pool ls detail``. For example, the first pool that
   was created corresponds to pool number ``1``. A fully qualified PG ID has
   the following form::

       {pool-num}.{pg-id}

   It typically resembles the following:: 

    1.1a


To retrieve a list of PGs, run the following command:

.. prompt:: bash $

    ceph pg dump

To format the output in JSON format and save it to a file, run the following command:

.. prompt:: bash $

    ceph pg dump -o {filename} --format=json

To query a specific PG, run the following command:

.. prompt:: bash $

    ceph pg {poolnum}.{pg-id} query

Ceph will output the query in JSON format.

The following subsections describe the most common PG states in detail.


Creating
--------

PGs are created when you create a pool: the pool gets the number of PGs given
to ``ceph osd pool create``, or a default number if the command gives none, and
the PG autoscaler may change that number later. Ceph will echo ``creating``
while it is creating PGs. After the PG(s) are created, the OSDs that are part
of a PG's Acting Set will peer. Once peering is complete, the PG status should
be ``active+clean``. This status means that Ceph clients begin writing to the
PG.

.. ditaa::

       /-----------\       /-----------\       /-----------\
       | Creating  |------>|  Peering  |------>|  Active   |
       \-----------/       \-----------/       \-----------/

Peering
-------

When a PG peers, the OSDs that store the replicas of its data converge on an
agreed state of the data and metadata within that PG. When peering is complete,
those OSDs agree about the state of that PG. However, completion of the peering
process does **NOT** mean that each replica has the latest contents.

.. topic:: Authoritative History

   Ceph will **NOT** acknowledge a write operation to a client until that write
   operation is persisted by every OSD in the Acting Set. This practice ensures
   that at least one member of the Acting Set will have a record of every
   acknowledged write operation since the last successful peering operation.
   
   Given an accurate record of each acknowledged write operation, Ceph can
   construct a new authoritative history of the PG: a complete and fully
   ordered set of operations that, if performed, would bring an OSD's copy of
   the PG up to date.


Active
------

After Ceph has completed the peering process, a PG should become ``active``.
The ``active`` state means that the data in the PG is generally available for
read and write operations in the primary and replica OSDs.


Clean 
-----

When a PG is in the ``clean`` state, all OSDs holding its data and metadata
have successfully peered and there are no stray replicas. Ceph has replicated
all objects in the PG the correct number of times.


Degraded
--------

When a client writes an object to the primary OSD, the primary OSD is
responsible for writing the replicas to the replica OSDs, and Ceph does not
acknowledge the write to the client until they have stored it. A PG is
``degraded`` when Ceph has not yet stored some of its objects the number of
times that the pool requires, for example because an OSD that holds the PG is
``down``.

The reason that a PG can be ``active+degraded`` is that an OSD can be
``active`` even if it doesn't yet hold all of the PG's objects. If an OSD goes
``down``, Ceph marks each PG assigned to the OSD as ``degraded``. The PGs must
peer again when the OSD comes back online. However, a client can still write a
new object to a ``degraded`` PG if it is ``active``.

If an OSD is ``down`` and the ``degraded`` condition persists, Ceph might mark the
``down`` OSD as ``out`` of the cluster and remap the data from the ``down`` OSD
to another OSD. The time between being marked ``down`` and being marked ``out``
is determined by ``mon_osd_down_out_interval``, which is set to ``600`` seconds
by default.

A PG can also be in the ``degraded`` state because there are one or more
objects that Ceph expects to find in the PG but that Ceph cannot find. Although
you cannot read or write to unfound objects, you can still access all of the other
objects in the ``degraded`` PG.


Recovering
----------

Ceph was designed for fault-tolerance, because hardware and other server
problems are expected or even routine. When an OSD goes ``down``, its contents
might fall behind the current state of other replicas in the PGs. When the OSD
has returned to the ``up`` state, the contents of the PGs must be updated to
reflect that current state. During that time period, the PGs on that OSD
might be in the ``recovering`` state.

Recovery is not always trivial, because a hardware failure might cause a
cascading failure of multiple OSDs. For example, a network switch for a rack or
cabinet might fail, which can cause the OSDs of a number of host machines to
fall behind the current state of the cluster. In such a scenario, general
recovery is possible only if each of the OSDs recovers after the fault has been
resolved.

Ceph provides a number of settings that determine how the cluster balances the
resource contention between the need to process new service requests and the
need to recover data objects and restore the PGs to the current state. The
``osd_recovery_delay_start`` setting allows an OSD to restart, re-peer, and
even process some replay requests before starting the recovery process. The
``osd_recovery_max_active`` setting limits the number of recovery
requests an OSD can entertain simultaneously, in order to prevent the OSD from
failing to serve.  The ``osd_recovery_max_chunk`` setting limits the size of
the recovered data chunks, in order to prevent network congestion.


Back Filling
------------

When a new OSD joins the cluster, CRUSH will reassign PGs from OSDs that are
already in the cluster to the newly added OSD. It can put excessive load on the
new OSD to force it to immediately accept the reassigned PGs. Back filling the
OSD with the PGs allows this process to begin in the background. After the
backfill operations have completed, the new OSD will begin serving requests as
soon as it is ready.

During the backfill operations, you might see one of several states:
``backfill_wait`` indicates that a backfill operation is pending, but is not
yet underway; ``backfilling`` indicates that a backfill operation is currently
underway; and ``backfill_toofull`` indicates that a backfill operation was
requested but couldn't be completed due to insufficient storage capacity. If
backfill stops on unfound objects, the PG is ``backfill_unfound`` (see
:doc:`pg-states`).

The ``backfill_toofull`` state might be transient. It might happen that, as PGs
are moved around, space becomes available. The ``backfill_toofull`` state is
similar to ``backfill_wait`` in that backfill operations can proceed as soon as
conditions change.

Ceph provides a number of settings to manage the load spike associated with the
reassignment of PGs to an OSD (especially a new OSD). The ``osd_max_backfills``
setting specifies the maximum number of concurrent backfills to and from an OSD
(default: 1; note you cannot change this if the
:doc:`mClock </rados/configuration/mclock-config-ref>` scheduler is active,
unless you set ``osd_mclock_override_recovery_settings = true``, see
`mClock backfill`_).
The ``backfillfull_ratio`` setting allows an OSD to refuse a
backfill request if the OSD is approaching its full ratio (default: 90%). This
setting can be changed with the ``ceph osd set-backfillfull-ratio`` command. If
an OSD refuses a backfill request, the ``osd_backfill_retry_interval`` setting
allows an OSD to retry the request after a certain interval (default: 30
seconds). OSDs can also set ``osd_backfill_scan_min`` and
``osd_backfill_scan_max``, the minimum and maximum number of objects per
backfill scan (default: 64 and 512, respectively).


Remapped
--------

When CRUSH maps a PG to a new set of OSDs (the Up Set), Ceph can keep a
temporary Acting Set of the old OSDs serving requests while the data migrates.
The PG is ``remapped`` while the two sets differ. After the data migration has
completed, the Acting Set is the Up Set again, and its primary OSD serves the
PG.


Stale
-----

Although Ceph uses heartbeats in order to ensure that hosts and daemons are
running, the ``ceph-osd`` daemons might stop reporting statistics in a timely
manner (for example, there might be a temporary network fault). OSDs send
their PG statistics to the Manager, by default every 5 seconds
(:confval:`mgr_stats_period`). If the primary OSD of a PG's Acting Set is
marked ``down`` (because other OSDs reported it, or because it sent no beacon
to the Monitors for :confval:`mon_osd_report_timeout` seconds), the Manager
marks the PG ``stale``.

When you start your cluster, it is common to see the ``stale`` state until the
peering process completes. After your cluster has been running for a while,
however, seeing PGs in the ``stale`` state indicates that the primary OSD for
those PGs is ``down``.


.. _rados_operations_monitoring_pg_vulnerability_rebuild_duration:

Monitoring PG Vulnerability and Rebuild Duration
================================================

The PG states above describe a cluster's condition at a single point in
time. To understand a cluster's durability posture over time (how long,
how often, and how severely PGs have run at reduced redundancy), Ceph
tracks two per-OSD performance counters:

- ``pg_vulnerability_duration``: the total wall-clock time a PG spent at
  reduced redundancy or placement health (``degraded``, ``undersized``, or
  with misplaced objects), from onset to the point it returned to
  ``active+clean``. Each such period, from onset until the PG is
  ``active+clean`` again, is called an *episode*.
- ``pg_rebuild_duration``: the subset of that time actually spent in
  active data movement (``Recovering`` or ``Backfilling``). The
  difference between the two is time spent *waiting* rather than
  *repairing*, for example waiting for a downed OSD with no spare
  capacity to take its place.

The two counters record their samples at different points:

- ``pg_vulnerability_duration`` is recorded once per episode, when the PG
  reaches ``active+clean`` (full redundancy restored), on whichever OSD is
  primary at that moment.
- ``pg_rebuild_duration`` accumulates time spent in ``Recovering`` or
  ``Backfilling``. Leaving those states before the work is done (for
  example, ``NotRecovering`` or ``NotBackfilling``) only pauses it. It is
  recorded when recovery completes (the PG enters ``Recovered``), on
  whichever OSD is primary at that moment. This can happen before the PG
  reaches ``active+clean``, for example when recovery has finished on the
  remaining OSDs but the PG is still ``undersized`` because a ``down`` OSD
  has neither come back ``up`` nor been marked ``out`` (marking it ``out``
  lets Ceph map the PG to another OSD and backfill it there).

So one episode can record more than one ``pg_rebuild_duration`` sample:
if that OSD later comes back and has to catch up, the PG recovers again
and records a second rebuild span. The samples may also land on a
different OSD than the one that records ``pg_vulnerability_duration``.
For this reason, don't compare the two counters' ``avgcount`` values
episode by episode, or subtract one from the other on a single OSD.
Compare their sums across the cluster instead.

Both counters persist their onset in ``pg_history_t``
(``pg_vulnerability_duration`` in ``last_degraded``/``last_clean``,
``pg_rebuild_duration`` in ``last_rebuild_active_start``), so both survive
OSD restarts and primary handovers mid-episode or mid-rebuild.

.. note:: These counters are available in Umbrella and later releases. Some
   Tentacle releases have an earlier counter under one of these names that
   works differently.

Finding the counters
--------------------

The counters appear under ``recoverystate_perf`` in the admin socket's
performance dump:

.. prompt:: bash $

    ceph daemon osd.0 perf dump recoverystate_perf

::

    {
        "recoverystate_perf": {
            "pg_vulnerability_duration": {
                "avgcount": 4,
                "sum": 812.345678901,
                "avgtime": 203.086419725,
                "max_inc": 350.123456789
            },
            "pg_vulnerability_duration_min": 45.678901234,
            "pg_vulnerability_duration_max": 350.123456789,
            "pg_rebuild_duration": {
                "avgcount": 3,
                "sum": 90.123456789,
                "avgtime": 30.041152263,
                "max_inc": 40.987654321
            },
            "pg_rebuild_duration_min": 12.345678901,
            "pg_rebuild_duration_max": 40.987654321
        }
    }

``sum``/``avgcount``/``avgtime`` behave like any other Ceph time-average
counter. ``_min`` and ``_max`` additionally give the shortest and longest
single sample recorded since the daemon started, so a single bad outlier
is not hidden inside an average. ``max_inc`` holds the same value as
``_max`` but appears only in ``perf dump`` and is not exported to
Prometheus, so use ``_max`` for monitoring.

Deriving metrics with Prometheus
--------------------------------

The examples below assume ``ceph-exporter`` is being scraped by
Prometheus, which exposes these as
``ceph_recoverystate_perf_pg_vulnerability_duration_*`` and
``ceph_recoverystate_perf_pg_rebuild_duration_*``. They are meant as a
starting point, not an exhaustive list. Adjust the range and grouping
to your own reporting needs.

.. note:: These PromQL queries are suggestions to help you get started,
   not verified reference recipes. Validate them against your own
   Prometheus setup and adjust thresholds, ranges, and label selectors
   (for example, to scope by pool or host) to fit your environment
   before relying on them.

* Weekly exposure report, showing the PG-seconds spent at reduced
  redundancy across the cluster this week (see the PG-seconds entry under
  `Known limitations`_):

  .. code-block:: promql

      sum(increase(ceph_recoverystate_perf_pg_vulnerability_duration_sum[7d]))

* Mean time to restore redundancy (MTTR), per OSD. An OSD with no
  completed episode in the range reports ``NaN``:

  .. code-block:: promql

      rate(ceph_recoverystate_perf_pg_vulnerability_duration_sum[1h])
      / rate(ceph_recoverystate_perf_pg_vulnerability_duration_count[1h])

* Mean time to restore redundancy (MTTR), cluster-wide. Sum the
  numerator and the denominator across OSDs, then divide once, so each
  OSD is weighted by the number of episodes it recorded and idle OSDs
  are left out:

  .. code-block:: promql

      sum(rate(ceph_recoverystate_perf_pg_vulnerability_duration_sum[1h]))
      / sum(rate(ceph_recoverystate_perf_pg_vulnerability_duration_count[1h]))

* Repair versus waiting: of the exposure time, how much was spent
  moving data, and how much waiting for something else (a downed OSD
  with no spare, an empty or async-recovery-target PG). A high
  "waiting" fraction points at topology or spare-capacity problems
  rather than slow recovery:

  .. code-block:: promql

      sum(rate(ceph_recoverystate_perf_pg_vulnerability_duration_sum[1h]))
      - sum(rate(ceph_recoverystate_perf_pg_rebuild_duration_sum[1h]))

* Reliability hot-spot triage, showing which OSDs are rebuilding most often.
  Treat this as a triage flag to investigate further, not a verdict on
  its own:

  .. code-block:: promql

      topk(5, rate(ceph_recoverystate_perf_pg_vulnerability_duration_count[24h]))

* Worst single episode, showing which OSDs recorded the longest single
  vulnerability window since they last restarted:

  .. code-block:: promql

      topk(5, ceph_recoverystate_perf_pg_vulnerability_duration_max)

* PG split in progress, for annotating or suppressing alerts on these
  counters while a pool's ``pg_num`` is increasing (see the PG split
  entry under `Known limitations`_). ``ceph_pg_total`` is the PG count
  per pool, exported by the Manager's ``prometheus`` module. Keep the
  annotation or suppression in place until the pool is
  ``active+clean``, because the inflated samples are recorded only when
  the split PGs recover:

  .. code-block:: promql

      changes(ceph_pg_total[1h]) > 0

Spot-checking a single PG
-------------------------

Without Prometheus, ``ceph pg query`` shows a PG's current
``last_degraded`` timestamp directly, useful when investigating one
specific PG:

.. prompt:: bash $

    ceph pg 1.a query

Known limitations
-----------------

- The counters are **per OSD, not per PG**: they answer "how much did
  this OSD's PGs collectively spend degraded," not "how many times has
  this specific PG been rebuilt."
- ``_sum`` adds up each PG's episode separately, so it measures
  PG-seconds, not wall-clock time. If one OSD failure degrades 50 PGs
  for 10 minutes, ``_sum`` grows by about 500 minutes.
- Don't compute a cluster-wide MTTR by taking ``avg()`` of the per-OSD
  MTTR query. Making that query ``NaN``-safe with ``clamp_min()`` turns
  an idle OSD's "no episode" into ``0``, and ``avg()`` then pulls the
  result down. Use the cluster-wide ratio-of-sums query instead.
- A benign, automated rebalance, such as the **balancer** or
  **pg_autoscaler** moving already-redundant data, a manual reweight,
  or added capacity, is currently counted the same as a genuine
  failure; cause attribution is not yet implemented. Both are enabled
  by default (the balancer in ``upmap`` mode, autoscaling ``on`` for
  new pools) and each evaluates for a possible change roughly every 60
  seconds. This is continuous background activity, not an occasional
  event, so on an actively managed cluster the *cumulative* totals of
  these counters can end up dominated by benign rebalancing rather
  than genuine incidents. ``ceph pg dump``'s ``num_objects_degraded``/
  ``num_objects_misplaced`` split does **not** reliably distinguish
  the two cases: backfill's own accounting can attribute a purely
  cosmetic rebalance to ``num_objects_degraded`` whenever a backfill
  target's deficit can't be paired against a matching source-side
  entry, with no actual data at risk. To check whether one was active
  around a suspicious spike: ``ceph balancer status`` reports
  ``last_optimize_started``/``last_optimize_duration`` directly, and
  ``ceph -s`` (or ``ceph progress``) shows a live "PG autoscaler
  increasing/decreasing pool ... PGs" entry while pg_autoscaler is
  actively resizing a pool. A proper fix (classifying cause directly
  from OSDMap/interval history) is tracked as a separate,
  not-yet-implemented effort.
- A PG split (``pg_num`` increase) while a PG is not ``active+clean``
  copies the parent's onset to each new child PG. Each child's duration
  is correct for its own data, but the part of the window before the
  split is counted once by the parent and again by every child, which
  inflates ``_sum`` and ``_count`` cluster-wide. This is routine during
  pool growth, because ``pg_num`` can increase while earlier
  ``pgp_num`` changes are still backfilling. See
  `Deriving metrics with Prometheus`_ for a query that detects a split
  in progress.
- A PG that is *inactive* (stuck below the ``Activating`` state) is
  **not** counted: these counters measure redundancy loss, not
  availability loss.
- These are ordinary perf counters: like every Ceph perf counter, they
  are in-memory only and reset to zero on that OSD's own restart. An
  episode's onset/duration bookkeeping in ``pg_history_t`` survives
  restarts and primary handovers correctly, but the one-time *record*
  of a finished episode is lost if the OSD that recorded it
  restarts before Prometheus has scraped it. The value reaches
  Prometheus in two steps: ``ceph-exporter`` reads it from the OSD
  every ``exporter_stats_period`` (default 5 seconds), and Prometheus
  then scrapes ``ceph-exporter`` at its own scrape interval. So the risk
  window after the episode is recorded is at most about one
  ``exporter_stats_period`` plus one Prometheus scrape interval, and
  shortening either narrows it. Values already scraped survive the
  restart, and ``rate()``/``increase()`` handle the counter reset. This
  risk does not compound with handovers: it is bounded to the episodes
  that this OSD recorded just before going down, not the counter's whole
  history.


Identifying Troubled PGs
========================

As previously noted, a PG is not necessarily having problems just because its
state is not ``active+clean``. When PGs are stuck, this might indicate that
Ceph cannot perform self-repairs. The stuck states include:

- **Unclean**: PGs contain objects that have not been replicated the desired
  number of times. Under normal conditions, it can be assumed that these PGs
  are recovering.
- **Inactive**: PGs cannot process reads or writes because they are waiting for
  an OSD that has the most up-to-date data to come back ``up``.
- **Stale**: The primary OSD of the PG is ``down``, so the Manager has no
  current statistics for the PG.

To identify stuck PGs, run the following command:

.. prompt:: bash $

    ceph pg dump_stuck [unclean|inactive|stale|undersized|degraded]

For more detail, see `Placement Group Subsystem`_. To troubleshoot stuck PGs,
see :ref:`failures-pg-stuck`.


Finding an Object Location
==========================

To store object data in the Ceph Object Store, a Ceph client must: 

#. Set an object name
#. Specify a :ref:`pool <rados_pools>`

The Ceph client retrieves the latest cluster map, hashes the object name to
find the PG that holds the object, and then uses the CRUSH algorithm to map
that PG to OSDs. To find the object location given only
the object name and the pool name, run a command of the following form:

.. prompt:: bash $

    ceph osd map {poolname} {object-name} [namespace]

.. topic:: Exercise: Locate an Object

        No pool named ``data`` exists by default, so create a pool for the
        exercise:

        .. prompt:: bash $

           ceph osd pool create testpool
           ceph osd pool application enable testpool rados

        As an exercise, let's create an object. We can specify an object name, a path
        to a test file that contains some object data, and a pool name by using the
        ``rados put`` command on the command line. For example:

        .. prompt:: bash $
   
           rados put {object-name} {file-path} --pool={pool-name}
           rados put test-object-1 testfile.txt --pool=testpool
   
        To verify that the Ceph Object Store stored the object, run the
        following command:
   
        .. prompt:: bash $

           rados -p testpool ls
   
        To identify the object location, run the following commands:

        .. prompt:: bash $

           ceph osd map {pool-name} {object-name}
           ceph osd map testpool test-object-1

        Ceph should output the object's location. For example::

           osdmap e537 pool 'testpool' (2) object 'test-object-1' -> pg 2.d1743484 (2.4) -> up ([0,1], p0) acting ([0,1], p0)

        To remove the test object, simply delete it by running the ``rados rm``
        command. For example:

        .. prompt:: bash $

           rados rm test-object-1 --pool=testpool

As the cluster evolves, the object location may change dynamically. One benefit
of Ceph's dynamic rebalancing is that Ceph spares you the burden of manually
performing the migration. For details, see the :ref:`architecture` section.

.. _mClock backfill: ../../configuration/mclock-config-ref/#recovery-backfill-options
.. _Placement Group Subsystem: ../control/#placement-group-subsystem
