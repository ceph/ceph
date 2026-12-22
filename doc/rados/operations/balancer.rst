.. _balancer:

Balancer Module
=======================

.. meta::
   :description: The balancer module that spreads PGs evenly across OSDs: its upmap, crush-compat, read, and upmap-read modes, throttling and schedule settings, and supervised plans.
   :ceph-page-type: reference

The *balancer* can optimize the allocation of placement groups (PGs) across
OSDs in order to achieve a balanced distribution. The balancer can operate
either automatically or in a supervised fashion.


Status
------

To check the current status of the balancer, run the following command:

   .. prompt:: bash $

      ceph balancer status


Automatic balancing
-------------------

When the balancer is in ``upmap`` mode, which is the default, the automatic
upmap balancing feature is enabled.  For more details, see :ref:`upmap`.
To disable the balancer, run the following command:

   .. prompt:: bash $

      ceph balancer off

The balancer mode can be changed from ``upmap`` mode to ``crush-compat`` mode.
``crush-compat`` mode is backward compatible with older clients.  In
``crush-compat`` mode, the balancer automatically makes small changes to the
data distribution in order to ensure that OSDs are utilized equally.

Additional modes include ``upmap-utilization``, ``upmap-read``, and ``read``.
``upmap-utilization`` balances by OSD **byte fill** rather than PG shard count
(see below). ``upmap-read`` mode combines the upmap balancer with the read
balancer so that both writes and reads are optimized. ``read`` mode can be used
when only read optimization is desired. For more details, see
:ref:`read_balancer`.

Limitation: count-based balancing vs. size-based balancing
----------------------------------------------------------

The default ``upmap`` balancer optimizes by **PG shard count**, not by the
actual size of the data stored in each PG.

This can result in clusters whose OSDs are balanced by PG shard count,
but very imbalanced by stored Bytes.
At the pool level, this can cause a pool's ``%USED`` (from ``ceph df``)
to be much higher than the cluster's ``%RAW USED``, because the
pool's fullest OSD (which determines the pool's available space) may be
disproportionately loaded with large PGs.

Use ``upmap-utilization`` mode when OSD **byte utilization** (fill ratio) is
the goal. It emits ``pg-upmap-items`` remaps that reduce fill-rate variance
across OSDs while respecting CRUSH constraints. Historical community tools
such as `jj-balancer <https://github.com/TheJJ/ceph-balancer>`_ pursue the
same objective outside the mgr.

Throttling
----------

If the cluster is degraded (that is, if an OSD has failed and the system hasn't
healed itself yet), then the balancer will not make any adjustments to the PG
distribution.

There is one exception: if any PGs are stuck in the ``backfill_toofull`` state,
the ``upmap``, ``upmap-utilization``, and ``upmap-read`` balancers will proceed
even though PGs are degraded or the ``target_max_misplaced_ratio`` threshold is
exceeded. This can happen after a large number of OSDs fail (for example, when
a shared ``block.db`` device fails): OSDs in the same CRUSH bucket can receive
an oversubscription of PGs and become stuck ``backfill_toofull`` and degraded,
with no way to recover on their own. Because the ``upmap``-family balancers
optimize the ``up`` set (rather than the ``acting`` set), they can move PGs off
the too-full OSDs and allow recovery to make progress.

When the cluster is healthy, the balancer will remap
unbalanced PGs in phases to incrementally improve the uniformity
of PG distribution.  The maximum percentage of PGs to remap (move) in
a single phase defaults to 5%. To adjust this
``target_max_misplaced_ratio`` threshold setting, run a command
of the following form:

   .. prompt:: bash $

      ceph config set mgr target_max_misplaced_ratio .03   # 3%

A larger value may increase the speed of cluster balancing/convergence
at the potential cost of greater impact on client operations.

There is a separate setting ``upmap_max_deviation`` for how uniform the
distribution of PGs must be for the module to consider the cluster adequately
balanced.  At the time of writing (June 2025), this value defaults to ``5``,
which means that if a given OSD's PG shard count deviates by five or fewer
from its weight-proportional target, it will be considered sufficiently
balanced.

More precisely, the balancer computes a per-OSD target shard count as::

   target = osd_weight * (total_shards / total_weight)

where ``osd_weight`` is the OSD's CRUSH weight times its reweight
(the ``REWEIGHT`` value from ``ceph osd df``), ``total_shards`` is
``pool_size * pg_num`` summed over all balanced pools,
and ``total_weight`` is the sum of those per-OSD weights.
The deviation is then ``actual_shard_count - target``.
If no OSD's absolute deviation exceeds
``upmap_max_deviation``, the balancer considers the distribution
sufficiently balanced and makes no changes.

This value of PG replicas/shards (as distinct from logical PGs) is reported
by the ``ceph osd df`` command under the ``PGS`` column and the variance
above or below the average under the ``VAR`` column.  It may seem desirable
to specify a perfect or nearly perfect distribution by setting a very low
value, but in practice this is not advised, especially when a cluster or
individual pools have fewer PGs configured than is ideal.  An excessively
low value for this setting may result in the balancer shuffling data
forever as it endeavors to meet an impossible expectation.

That said, clusters with multiple CRUSH device classes and/or OSDs that
differ in capacity will benefit from a smaller value.  In this situation
run a command of the following form:

  .. prompt:: bash $

     ceph config set mgr mgr/balancer/upmap_max_deviation 1

This value is reasonable and safe for most clusters.  Note that this is
an absolute integer number of PGs, not a percentage.

The balancer sleeps between runs. To set the number of seconds for this
interval of sleep, run the following command:

   .. prompt:: bash $

      ceph config set mgr mgr/balancer/sleep_interval 60

To set the time of day (in HHMM format) at which automatic balancing begins,
run the following command:

   .. prompt:: bash $

      ceph config set mgr mgr/balancer/begin_time 0000

To set the time of day (in HHMM format) at which automatic balancing ends, run
the following command:

   .. prompt:: bash $

      ceph config set mgr mgr/balancer/end_time 2359

Automatic balancing can be restricted to certain days of the week.  To restrict
it to a specific day of the week or later (as with crontab, ``0`` is Sunday,
``1`` is Monday, and so on), run the following command:

   .. prompt:: bash $

      ceph config set mgr mgr/balancer/begin_weekday 0

To restrict automatic balancing to a specific day of the week or earlier
(again, ``0`` is Sunday, ``1`` is Monday, and so on), run the following
command:

   .. prompt:: bash $

      ceph config set mgr mgr/balancer/end_weekday 6

Automatic balancing can be restricted to certain pools. By default, the value
of this setting is an empty string, so that all pools are automatically
balanced.  To restrict automatic balancing to specific pools, retrieve their
numeric pool IDs (by running the :command:`ceph osd pool ls detail` command),
and then run the following command:

   .. prompt:: bash $

      ceph config set mgr mgr/balancer/pool_ids 1,2,3


Modes
-----

There are five supported balancer modes:

#. **crush-compat**. This mode uses the compat weight-set feature (introduced
   in Luminous) to manage an alternative set of weights for devices in the
   CRUSH hierarchy. When the balancer is operating in this mode, the normal
   weights should remain set to the size of the device in order to reflect the
   target amount of data intended to be stored on the device. The balancer will
   then optimize the weight-set values, adjusting them up or down in small
   increments, in order to achieve a distribution that matches the target
   distribution as closely as possible. (Because PG placement is a pseudorandom
   process, it is subject to a natural amount of variation; optimizing the
   weights serves to counteract that natural variation.)

   Note that this mode is *fully backward compatible* with older clients: when
   an OSD Map and CRUSH map are shared with older clients, Ceph presents the
   optimized weights as the "real" weights.

   The primary limitation of this mode is that the balancer cannot handle
   multiple CRUSH hierarchies with different placement rules if the subtrees of
   the hierarchy share any OSDs. (Such sharing of OSDs is not typical and,
   because of the difficulty of managing the space utilization on the shared
   OSDs, is generally not recommended.)

#. **upmap**. In Luminous and later releases, the OSDMap can store explicit
   mappings for individual OSDs as exceptions to the normal CRUSH placement
   calculation. These ``upmap`` entries provide fine-grained control over the
   PG mapping. This balancer mode optimizes the placement of individual PGs in
   order to achieve a balanced distribution.  In most cases, the resulting
   distribution is nearly perfect: that is, there is an equal number of PGs on
   each OSD (±1 PG, since the total number might not divide evenly).

   To use ``upmap``, all clients must be Luminous or newer.

#. **upmap-utilization**. Like ``upmap``, this mode emits ``pg-upmap-items``
   remaps and requires Luminous or newer clients. Instead of equalizing PG
   shard counts, it equalizes OSD **byte fill ratios** (used bytes / capacity)
   with a global, multi-pool planner: it evacuates shards from fuller OSDs
   toward emptier ones when the move reduces fill-rate variance and remains
   CRUSH-legal. Tunables include
   ``mgr/balancer/upmap_utilization_max_optimizations`` (batch size),
   ``mgr/balancer/upmap_utilization_max_deviation`` (absolute fill-ratio slack;
   default ``0.02`` = 2%), and
   ``mgr/balancer/upmap_utilization_deviation_mode`` (``mean`` or ``minmax``;
   default ``mean``). With ``mean``, planning stops when the fullest OSD is
   within the slack of the mean fill. With ``minmax``, planning stops when
   ``max(fill) - min(fill)`` is within the slack.

   To cooperate with the PG autoscaler, ``upmap``, ``upmap-utilization``,
   ``read``, and ``upmap-read`` skip a pool while ``pg_num`` has not yet
   reached ``pg_num_target`` (pending split or merge). Remaps resume for that
   pool after ``pg_num`` settles and the usual active+clean / misplaced health
   gates allow planning.

   Shard sizes start from each PG's logical ``num_bytes``. When a pool reports
   BlueStore compression stats (``data_bytes_used`` and ``compress_under_bytes``),
   those sizes are scaled so they sum to on-disk data usage (JJ-style). Pools
   without compression keep unscaled ``num_bytes``. The per-pool average cannot
   correct mixed compressibility within a single pool.

   Prefer ``upmap`` when shard-count uniformity is the goal; prefer
   ``upmap-utilization`` when heterogeneous PG sizes or OSD capacities leave
   some devices much fuller than others despite an even PG count.

#. **read**. In Reef and later releases, the OSDMap can store explicit
   mappings for individual primary OSDs as exceptions to the normal CRUSH
   placement calculation. These ``pg-upmap-primary`` entries provide fine-grained
   control over primary PG mappings. This mode optimizes the placement of individual
   primary PGs in order to achieve balanced reads, or primary PGs, in a cluster.
   In ``read`` mode, upmap behavior is not exercised, so this mode is best for
   use cases in which only read balancing is desired.

   To use ``pg-upmap-primary``, all clients must be Reef or newer. For more
   details about client compatibility, see :ref:`read_balancer`.

#. **upmap-read**. This balancer mode combines optimization benefits of
   both ``upmap`` and ``read`` mode. Like in ``read`` mode, ``upmap-read``
   makes use of ``pg-upmap-primary``. As such, only Reef and later clients
   are compatible. For more details about client compatibility, see
   :ref:`read_balancer`.

   ``upmap-read`` is highly recommended for achieving the ``upmap`` mode's
   offering of balanced PG distribution as well as the ``read`` mode's
   offering of balanced reads.

The default mode is ``upmap``. The mode can be changed to ``crush-compat`` by running the following command:

   .. prompt:: bash $

      ceph balancer mode crush-compat

The mode can be changed to ``upmap-utilization`` by running the following command:

   .. prompt:: bash $

      ceph balancer mode upmap-utilization

The mode can be changed to ``read`` by running the following command:

   .. prompt:: bash $

      ceph balancer mode read

The mode can be changed to ``upmap-read`` by running the following command:

   .. prompt:: bash $

      ceph balancer mode upmap-read

Supervised optimization
-----------------------

Supervised use of the balancer can be understood in terms of three distinct
phases:

#. building a plan
#. evaluating the quality of the data distribution, either for the current PG
   distribution or for the PG distribution that would result after executing a
   plan
#. executing the plan

To evaluate the current distribution, run the following command:

   .. prompt:: bash $

      ceph balancer eval

To evaluate the distribution for a single pool, run the following command:

   .. prompt:: bash $

      ceph balancer eval <pool-name>

To see the evaluation in greater detail, run the following command:

   .. prompt:: bash $

      ceph balancer eval-verbose ...

To instruct the balancer to generate a plan (using the currently configured
mode), make up a name (any useful identifying string) for the plan, and run the
following command:

   .. prompt:: bash $

      ceph balancer optimize <plan-name>

To see the contents of a plan, run the following command:

   .. prompt:: bash $

      ceph balancer show <plan-name>

To display all plans, run the following command:

   .. prompt:: bash $

      ceph balancer ls

To discard an old plan, run the following command:

   .. prompt:: bash $

      ceph balancer rm <plan-name>

To see currently recorded plans, examine the output of the following status
command:

   .. prompt:: bash $

      ceph balancer status

To see the status in greater detail, run the following command:

   .. prompt:: bash $

      ceph balancer status detail

To enable `ceph balancer status detail`, run the following command:

   .. prompt:: bash $

      ceph config set mgr mgr/balancer/update_pg_upmap_activity True

To disable `ceph balancer status detail`, run the following command:

   .. prompt:: bash $

      ceph config set mgr mgr/balancer/update_pg_upmap_activity False

To evaluate the distribution that would result from executing a specific plan,
run the following command:

   .. prompt:: bash $

      ceph balancer eval <plan-name>

If a plan is expected to improve the distribution (that is, the plan's score is
lower than the current cluster state's score), you can execute that plan by
running the following command:

   .. prompt:: bash $

      ceph balancer execute <plan-name>
