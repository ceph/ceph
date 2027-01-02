.. _placement groups:

==================
 Placement Groups
==================

.. meta::
   :description: Manage placement groups: let the autoscaler size each pool, choose and set pg_num by hand, inspect PGs, scrub them, and prioritize their recovery.
   :ceph-page-type: procedure

:term:`Placement groups (PGs) <Placement Groups (PGs)>` are subsets of each
logical Ceph pool. Ceph places objects on OSDs by PG. Each RADOS object maps
to one PG, and each PG belongs to exactly one pool. Cluster administrators
perform these operations to let the autoscaler size pools, choose and set
``pg_num``, inspect and scrub PGs, prioritize recovery, and handle unfound
objects.

Prerequisites
=============

- A running Ceph cluster.
- A host where the ``ceph`` command can reach the cluster with the
  ``client.admin`` keyring or another keyring with administrator
  capabilities. The ``ceph`` commands on this page run as ``root`` on that
  host.
- Nothing needs to be enabled first: the ``pg_autoscaler`` Manager module is
  always on and cannot be disabled.

.. _pg-autoscaler:

Autoscaling placement groups
============================

The autoscaler manages the number of PGs in each pool. When autoscaling is
enabled, the cluster recommends or makes changes to the number of PGs of each
pool (``pg_num``) in line with observed and expected pool utilization.

Each pool has a ``pg_autoscale_mode`` property that is set to one of the
following modes:

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Mode
     - Effect
   * - ``off``
     - Autoscaling is disabled for the pool. The administrator chooses an
       appropriate ``pg_num`` for each pool. See
       :ref:`choosing-number-of-placement-groups`. The PG calculator, at
       :ref:`pgcalc`, suggests a value for each pool.
   * - ``on``
     - The autoscaler adjusts the PG count of the pool automatically.
   * - ``warn``
     - The autoscaler changes nothing. When the PG count needs adjustment,
       the autoscaler raises the ``POOL_TOO_FEW_PGS`` or ``POOL_TOO_MANY_PGS``
       health check.

To set the autoscaling mode for an existing pool, run a command of the
following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_autoscale_mode <mode>

For example, to enable autoscaling on pool ``pool1701``, run the following
command:

.. prompt:: bash #

   ceph osd pool set pool1701 pg_autoscale_mode on

The command prints ``set pool <pool-id> pg_autoscale_mode to on``.

The :confval:`osd_pool_default_pg_autoscale_mode` option sets the autoscale
mode of pools that are created after the initial setup of the cluster. To
change it, run a command of the following form:

.. prompt:: bash #

   ceph config set global osd_pool_default_pg_autoscale_mode <mode>

To disable or enable the autoscaler for all pools, use the ``noautoscale``
flag. The flag is ``off`` by default. Setting the flag also sets
``osd_pool_default_pg_autoscale_mode`` to ``off``, and unsetting it sets
that option to ``on``, so a custom default mode is replaced. To set the flag
to ``on``, run the following command:

.. prompt:: bash #

   ceph osd pool set noautoscale

To set the ``noautoscale`` flag to ``off``, run the following command:

.. prompt:: bash #

   ceph osd pool unset noautoscale

To get the current value of the flag, run the following command:

.. prompt:: bash #

   ceph osd pool get noautoscale

The command prints ``noautoscale is on`` or ``noautoscale is off``.

Viewing PG scaling recommendations
----------------------------------

To view each pool, its relative utilization, and any recommended changes to the
PG count, run the following command:

.. prompt:: bash #

   ceph osd pool autoscale-status

The output resembles the following::

   POOL    SIZE  TARGET SIZE  RATE  RAW CAPACITY   RATIO  FINAL RATIO  TARGET RATIO  EFFECTIVE RATIO BIAS PG_NUM  NEW PG_NUM  AUTOSCALE BULK
   a     12900M                3.0        82431M  0.4695       0.2560                                 1.0      8         128  warn      True
   c         0                 3.0        82431M  0.0000       0.1280        0.2000           0.9884  1.0      1          64  warn      True
   b         0        953.6M   3.0        82431M  0.0347       0.0640                                 1.0      8              warn      False

If the command prints no output at all, see `Troubleshooting`_.

- **POOL** is the name of the pool.

- **SIZE** is the amount of data stored in the pool.

- **TARGET SIZE** (if present) is the amount of data that is expected to be
  stored in the pool, as specified by the administrator. The system uses the
  greater of **SIZE** and **TARGET SIZE** for its calculations.

- **RATE** is the space amplification factor for the pool that indicates how
  much raw storage capacity is consumed for a given amount of user data. For
  example, a three-replica pool will show a value of 3.0, and a ``k=4 m=2``
  erasure-coded pool will have a value of 1.5.

- **RAW CAPACITY** is the total amount of raw storage capacity on the specific
  OSDs available to the pool. Note that in many cases this capacity is shared
  among multiple pools.

- **RATIO** is the ratio of (1) the storage consumed by the pool to (2) the
  total raw storage capacity. In other words, RATIO is defined as
  (SIZE * RATE) / RAW CAPACITY and can be thought of as a fullness percentage.

- **FINAL RATIO** is the ratio of (1) the expected number of PGs allocated to
  the pool to (2) the total target PG budget. FINAL RATIO is defined as
  (FINAL_POOL_PG_TARGET * RATE) / TOTAL PG BUDGET where
  FINAL_POOL_PG_TARGET = NEW PG_NUM (if present) or PG_NUM otherwise.
  FINAL RATIO can be thought of as the target utilization percentage.
  Tentacle 20.2.4 and earlier Tentacle releases do not show this column.

- **TARGET RATIO** (if present) is the ratio of the expected storage of this
  pool relative to the expected storage of all other pools that have target
  ratios set. When the BIAS value is other than 1, notably for CephFS
  metadata and RGW index pools, leave the target ratio alone: setting both
  applies the same adjustment twice and can result in inappropriate
  ``pg_num`` values. See **BIAS** below.

- **EFFECTIVE RATIO** is the result of making two adjustments to the target
  ratio:

  #. Subtracting any capacity expected to be used by pools that have target
     size set.

  #. Normalizing the target ratios among pools that have a target ratio set so
     that collectively they target cluster capacity. For example, four pools
     with target_ratio 1.0 would each have an effective ratio of 0.25.

  The system's calculations use whichever of these two ratios (that is, the
  target ratio and the effective ratio) is greater.

  Pools with an ``effective_ratio`` (see :ref:`simple_autoscaling`)
  display their declared ratio here verbatim; neither of the two
  adjustments above applies to them.

- **BIAS** is used as a multiplier to manually adjust a pool's PG in accordance
  with prior information about how many PGs a specific pool is expected to
  have.  This is important for pools that primarily store data in omaps vs
  RADOS objects, notably RGW index and CephFS / RBD EC metadata pools. When
  a bias other than 1.0 is set for a pool, it is advised to not set
  a target ratio.

- **PG_NUM** is either the current number of PGs associated with the pool or,
  if a ``pg_num`` change is in progress, the target value.

- **NEW PG_NUM** (if present) is the value that the system recommends for the
  ``pg_num`` of the pool. It is always a power of two, and it is present only
  if the recommended value differs from the current value by more than the
  scaling threshold. The threshold defaults to a factor of ``3``. Scaling
  down uses only this configured factor. In Tentacle 20.2.1 and later
  Tentacle releases, and in Umbrella and later, the threshold is lowered when
  scaling up: it is set to 1.0 if the recommended NEW PG_NUM is 512 or 1024,
  and to 2.0 if the recommended NEW PG_NUM is 2048.
  To change the threshold (in the following example, to ``2``), run the
  following command:

  .. prompt:: bash #

     ceph config set mgr mgr/pg_autoscaler/threshold 2.0

  .. note::

     The ``ceph osd pool set threshold <val>`` command is deprecated and will be removed in a future release.
     Use ``ceph config set mgr mgr/pg_autoscaler/threshold <val>`` instead.

  To get the current ``threshold`` value, run the following command:

  .. prompt:: bash #

     ceph osd pool get threshold

- **AUTOSCALE** is the pool's ``pg_autoscale_mode`` and is set to ``on``,
  ``off``, or ``warn``.

- **BULK** determines whether the pool is ``bulk``. It has a value of ``True``
  or ``False``. A ``bulk`` pool is expected to be large and should initially
  have a large number of PGs so that performance does not suffer. On the other
  hand, a pool that is not ``bulk`` is expected to be small (for example, a
  ``.mgr`` pool or a meta pool).

Automated scaling
-----------------

In the simplest approach to automated scaling, the cluster is allowed to
automatically scale each pool's ``pg_num`` in accordance with usage. Ceph
considers the total available storage, the target number of PG replicas for
each OSD, and how much data is stored in each pool, then apportions PGs
accordingly. The autoscaler changes a pool's ``pg_num`` only when the
recommended value differs from the current one by more than the scaling
threshold. See **NEW PG_NUM** in `Viewing PG scaling recommendations`_.

If the Manager log reports that a pool ``won't scale due to overlapping
roots``, see `Troubleshooting`_.

The target number of PG replicas for each OSD is set by
:confval:`mon_target_pg_per_osd`. Its default is 200 in Umbrella and later,
and 100 in Tentacle and Squid. For all but the very smallest deployments a
value of 200-300 is recommended. In Tentacle and Squid, if you choose a value
above 250, also raise ``mon_max_pg_per_osd``, whose default there is 250 (see
`Factors Relevant To Specifying pg_num`_). A value above 500 might result in
excessive peering traffic and RAM usage. To change the target, run a command of
the following form:

.. prompt:: bash #

   ceph config set global mon_target_pg_per_osd <value>

.. _overlapping_crush_roots:

Overlapping CRUSH Roots PG Budget
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When OSDs are distributed across multiple CRUSH roots, each root receives a PG target based
on its OSDs, with OSDs shared across multiple roots contributing proportionally less to each
root's allocation. The budget assigned to each root is:

.. math::

   \sum_{\text{OSD}_i \in R} \frac{\text{mon_target_pg_per_osd}}{|\text{roots}(\text{OSD}_i)|}

This ensures that the total PG budget is distributed proportionally across all roots.

Consider a cluster with the following topology:

.. prompt:: bash #

   mon_target_pg_per_osd = 300

- **rootid -1**: Contains OSDs {0, 1, 2, 3}
- **rootid -2**: Contains OSDs {0, 1}
- **rootid -3**: Contains OSDs {2, 3}

OSD membership:

- **OSD 0**: Belongs to roots {-1, -2}
- **OSD 1**: Belongs to roots {-1, -2}
- **OSD 2**: Belongs to roots {-1, -3}
- **OSD 3**: Belongs to roots {-1, -3}

The PG target allocation for each root is calculated as follows:

- Root -1: pg_target = 600 = (300 / 2 roots for OSD 0) +
  (300 / 2 roots for OSD 1) + (300 / 2 roots for OSD 2) +
  (300 / 2 roots for OSD 3)
- Root -2: pg_target = 300 = (300 / 2 roots for OSD 0) +
  (300 / 2 roots for OSD 1)
- Root -3: pg_target = 300 = (300 / 2 roots for OSD 2) +
  (300 / 2 roots for OSD 3)

Umbrella 21.2.1 and later, and Tentacle 20.2.5 and later Tentacle releases,
use this budget. Releases earlier than Umbrella 21.2.1 and Tentacle 20.2.5 do
not: they skip pools whose CRUSH roots overlap and do not scale them (see
`Troubleshooting`_).

.. _allocation_algorithm:

Allocation Algorithm
~~~~~~~~~~~~~~~~~~~~

Umbrella and later, and Tentacle 20.2.5 and later Tentacle releases, use the
allocation algorithm that this section describes.

The autoscaler sets each pool's ``final_pool_pg_target`` to be rounded to the
nearest power of two while ensuring that the number of PGs to be placed on
each OSD will not cause its PG replicas to exceed ``mon_target_pg_per_osd``.
Pools with the same configuration values (``pg_target``, replication size,
bias, bulk, autoscale enabled) are treated as a group and rounded in the same
direction, even if a subset of them could be rounded up for better
utilization. This is to prefer fairness over greed. The allocation algorithm
performs four passes:

#. Non-autoscale pools: Ceph does not round these pools to a power of two,
   but subtracts their ``pg_num_target`` from the budget.

#. Non-bulk pools: Ceph calculates the target PGs of these pools from their
   ``capacity_ratio = max(actual data, or target size)``.

#. Bulk pools: for all bulk pools with ``capacity_ratio > even_ratio``, where
   ``even_ratio = 1 / (# pools remaining)``, Ceph calculates the target PGs
   from the ``capacity ratio``.

#. Leftover bulk pools: Ceph distributes the remaining PGs evenly to the
   remaining pools, where ``final_ratio = 1 / (# pools remaining)``.

For example:

.. prompt:: bash #

   ceph config set global mon_target_pg_per_osd 250
   ceph osd pool create swimming
   ceph osd pool create billiards
   ceph osd pool create rbd
   ceph osd pool set swimming target_size_ratio 0.4
   ceph osd pool set billiards target_size_ratio 0.3
   ceph osd pool set rbd target_size_ratio 0.3

If there are 4 OSDs with replication size 3, the budget is 1000 PG replicas.
0.4 * 1000 = 400. 400 / 3 = 133.33. Rounded to the nearest power of two, this
becomes 128, so pool ``swimming`` has ``final_pool_pg_target = 128``.
1000 - (128 * 3) = 616. Since ``billiards`` and ``rbd`` both have
``pg_target = 0.3 * 1000 = 300`` and the same (``pg_target``, replication
size, bias, is bulk, is autoscale enabled), they are treated as a group.
616 / 2 / 3 = 102.67. They must both be rounded down to 64, since rounding up
to 128 would exceed the budget. This algorithm prefers fairness over greed: if
it were greedy, one pool could be allocated 128 PGs and the other 64 PGs,
which would still meet the budget (64 * 3 + 128 * 3 = 576 < 616).

.. _managing_bulk_flagged_pools:

Managing pools that are flagged with ``bulk``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If a pool is flagged ``bulk``, then the autoscaler starts the pool with a full
complement of PGs and then scales down the number of PGs only if the usage
ratio across the pool is uneven. However, if a pool is not flagged ``bulk``,
then the autoscaler starts the pool with minimal PGs and creates additional
PGs only if there is more usage in the pool. Use this flag with care: its
effect might not be what you expect.

To create a pool that will be flagged ``bulk``, run a command of the
following form:

.. prompt:: bash #

   ceph osd pool create <pool-name> --bulk

To set or unset the ``bulk`` flag of an existing pool, run a command of the
following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> bulk <true/false/1/0>

To get the ``bulk`` flag of an existing pool, run a command of the following
form:

.. prompt:: bash #

   ceph osd pool get <pool-name> bulk

.. _specifying_pool_target_size:

Specifying expected pool size
-----------------------------

When a cluster or pool is first created, it consumes only a small fraction of
the total cluster capacity and appears to the system as if it should need only
a small number of PGs. However, in some cases, cluster administrators know
which pools are likely to consume most of the system capacity in the long run.
When Ceph is provided with this information, a more appropriate number of PGs
can be used from the beginning, obviating subsequent changes in ``pg_num`` and
the associated overhead cost of relocating data. This also helps with
performance and data uniformity by ensuring that PGs are placed on all
available OSDs.

The *target size* of a pool can be specified in two ways, each a pool
property. Set it on an existing pool with ``ceph osd pool set``, or with an
option of ``ceph osd pool create`` when you create the pool:

.. list-table::
   :header-rows: 1
   :widths: 18 30 34 18

   * - Property
     - What it states
     - Set on an existing pool
     - Set at creation
   * - ``target_size_bytes``
     - The absolute size (in bytes) that the pool is expected to consume.
     - ``ceph osd pool set pool1701 target_size_bytes 100T``
     - ``--target-size-bytes <bytes>``
   * - ``target_size_ratio``
     - A weight relative to all other pools that have ``target_size_ratio``
       set.
     - ``ceph osd pool set pool1701 target_size_ratio 1.0``
     - ``--target-size-ratio <ratio>``

For example, ``target_size_bytes 100T`` tells the system that ``pool1701`` is
expected to consume 100 TiB. With ``target_size_ratio 1.0``, if ``pool1701`` is
the only pool in the cluster, then it is expected to use 100% of the total
cluster capacity. However, if the cluster contains a second pool that has
``target_size_ratio`` set to 1.0, then both pools are expected to use 50% of
the total cluster capacity.

If the target-size values that have been specified are impossible (for
example, a capacity larger than the total cluster), then a health check
(``POOL_TARGET_SIZE_BYTES_OVERCOMMITTED``) will be raised.

If both ``target_size_ratio`` and ``target_size_bytes`` are specified for a
pool, then the latter will be ignored, the former will be used in system
calculations, and a health check (``POOL_HAS_TARGET_SIZE_BYTES_AND_RATIO``)
will be raised.

Note that in most cases it is advised to not set both a bias value other than 1.0
and a target ratio on the same pool.  Use a higher bias value for metadata /
omap-rich pools and a target ratio for RADOS data-heavy pools.

.. _simple_autoscaling:

Simple autoscaling: ratio-driven plans
--------------------------------------

Operators who provision placement groups as a per-OSD budget ("every OSD
should carry roughly 200 PG replicas") can hand each pool an absolute share
of that budget with ``effective_ratio``. The ``simpleautoscale`` cluster
flag is the master switch: while it is set, the autoscaler plans every
pool's ``pg_num`` from its ratio; while it is unset, ratios are stored but
inert and autoscaling behaves exactly as described above.

.. prompt:: bash #

   ceph osd pool set simpleautoscale
   ceph config set global mon_target_pg_per_osd 250
   ceph osd pool create foo erasure ec22 --effective-ratio 0.5
   ceph osd pool create bar --effective-ratio 0.4
   ceph osd pool create baz --effective-ratio 0.1

A pool created this way is *born at its planned size*: the monitor computes
``pg_num`` = ratio x budget / size (where the budget is OSD count x
``mon_target_pg_per_osd`` in PG replicas, and size is the replica count or
``k+m`` for erasure-coded pools), rounds to a power of two, and creates the
pool with it. One set of ratios works irrespective of replication factor or
erasure-code profile, and ``ceph osd pool get <pool> effective_ratio``
always returns exactly the ratio that was declared. Add ``--dry-run`` to
preview the plan without creating anything.

Mode and plan are orthogonal: the ratio decides what the *plan* is, while
``pg_autoscale_mode`` keeps its classic values and its classic meaning —
whether the autoscaler may *act*. Each pool's plan state is derived, never
stored, and is reported by ``ceph osd pool get <pool> pg_autoscale_plan``
and the PLAN column of ``autoscale-status``:

* ``learn`` — the pool has no ``effective_ratio`` yet (see
  :ref:`transitioning <simple_autoscale_transition>` below).
* ``pending`` — the plan differs from the pool's current ``pg_num``. The
  planned value is stamped on the pool (visible as ``planned_pg_num`` and
  in the NEW PG_NUM column) and the ``POOL_AUTOSCALE_PENDING`` health
  notice lists it.
* ``current`` — plan and ``pg_num`` agree; there is nothing to do.

When the world changes — OSDs added or removed, ``mon_target_pg_per_osd``
changed, a pool's ``effective_ratio`` edited — plans diverge and are
stamped. What happens next is decided by each pool's mode:

* Mode ``warn``: **nothing moves** until the operator reviews ``ceph osd
  pool autoscale-status`` and accepts:

  .. prompt:: bash #

     ceph osd pool autoscale-accept <pool>

  Acceptance applies exactly the stamped plan the operator reviewed —
  never a newer one — and clears the stamp. Several pools may be named
  at once, or ``--all`` to accept every pending plan: the whole set is
  validated up front and applied in a single osdmap transaction, so a
  reviewed plan-set commits as one atomic change. Accepting a plan that
  reduces ``pg_num`` by half or more on a pool storing more than
  ``mon_osd_pool_pg_merge_confirm_bytes`` (default 1 TiB) requires
  ``--yes-i-really-mean-it``.

* Mode ``on``: the autoscaler invokes the same acceptance automatically,
  with one exception: a plan that would require the confirmation above — a
  large merge, for example after OSDs are lost — is *held* in ``pending``
  for manual, confirmed acceptance. Growth is hands-off; destructive
  shrinks get a human sign-off.

* Mode ``off``: the planner ignores the pool entirely.

While the flag is set, the legacy autoscaler knobs —
``target_size_ratio``, ``target_size_bytes``, ``pg_autoscale_bias`` and
``bulk`` — are rejected cluster-wide (values already set are simply
inert), and ``autoscale-status`` switches to a concise table (POOL,
EFFECTIVE RATIO, PG_NUM, NEW PG_NUM, AUTOSCALE, PLAN; the JSON output
remains complete).

Actual usage never overrides a plan: a pool that outgrows its share stores
more data per PG instead, reported by the ``POOL_PG_SIZE_DRIFT`` health
warning when its bytes-per-PG exceeds a multiple (default 4x, tunable via
``mgr/pg_autoscaler/pg_size_drift_warn_multiple``) of the cluster median.
Ratios summing past 1.0 on one budget domain raise
``POOL_EFFECTIVE_RATIO_OVERCOMMITTED``, and a plan capped by the pool's
``pg_num_max`` raises ``POOL_PLAN_CLAMPED_BY_PG_NUM_MAX``. Note that
``mon_target_pg_per_osd`` should be set globally so that the monitor
(which computes birth sizes, dry runs, and acceptance) and the manager
(which plans) agree on the budget.

Plans are fitted to the budget together
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A pool's plan is its declared share of the budget, but ``pg_num`` must be a
power of two. The autoscaler therefore rounds every pool in a budget domain
together and fits the rounded result to the domain's budget, which means a
pool's plan depends on the other pools that share the domain and can change
when they do: when a pool is created or deleted, when another pool's
``effective_ratio`` is edited, or when the domain gains or loses OSDs.
Creating a pool can move an existing pool's plan by a power of two, and the
pool that moves is not necessarily the one that was just changed.

Mode is the operator's control over this. A pool left in mode ``on`` has
authorized the autoscaler to follow such re-fits; a pool in mode ``warn``
never moves without review. In either mode a plan that merges away half or
more of the placement groups of a pool storing more than
``mon_osd_pool_pg_merge_confirm_bytes`` is held for explicit confirmation,
so a re-fit cannot silently shrink a pool that holds data.

When provisioning several pools at once, create them in mode ``warn``,
then review and apply the whole set in one step:

.. prompt:: bash #

   ceph osd pool autoscale-status
   ceph osd pool autoscale-accept --all

Each pool is then sized once, against the final composition of the domain,
and the whole set commits as a single osdmap change rather than being
re-fitted after every create.

Budget domains
~~~~~~~~~~~~~~

A ratio is scoped to the pool's autoscaler budget domain: the CRUSH
subtree that the pool's rule resolves to. For rules that select a device
class this is the class's shadow root (for example ``default~ssd``), so
pools on different device classes draw from separate budgets even under
one nominal root. When an OSD serves more than one budget domain — for
example, when a class-less rule (used by pools such as ``.mgr``) keeps the
nominal root in play alongside device-class shadow roots — its per-OSD
budget is split evenly between those domains and plans are prorated by the
same split. Unreserved pools receive whatever budget the ratios leave
behind (pools with ``target_size_ratio`` normalize into that remainder),
and the autoscaler's per-pool minimum (32 PGs, or ``pg_num_min``) bounds
any plan from below.

.. _simple_autoscale_transition:

Transitioning an existing cluster
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The recommended runbook makes the transition a reviewed,
no-op-by-construction process:

.. prompt:: bash #

   ceph osd pool ls | while read p; do ceph osd pool set $p pg_autoscale_mode warn; done
   ceph osd pool set simpleautoscale

Setting every pool to ``warn`` first guarantees nothing acts during the
transition; a pool deliberately left in ``on`` keeps its autonomy, because
that is what ``on`` means. Once the flag is set, a pool without a ratio
has no plan — so no mode can move it — and shows plan ``learn`` while its
``effective_ratio`` is *learned* from its current ``pg_num`` (fill-only:
a declared ratio is never overwritten). Ratios may also be pre-staged with
``ceph osd pool set <pool> effective_ratio`` before the flag is flipped.
A learned ratio reproduces the pool's current ``pg_num``, so its plan
lands ``current``: nothing is pending and nothing moves. From then on,
divergences surface as ``pending`` plans to accept at leisure — or flip a
pool to ``on`` once you trust its ratio to run hands-off.

``ceph osd pool unset simpleautoscale`` rolls back completely: the
machinery never touches ``pg_autoscale_mode``, ratios remain stored but
inert, and every pool resumes legacy autoscaling.


Specifying bounds on a pool's PGs
---------------------------------

It is possible to specify both the minimum number and the maximum number of PGs
for a pool. 

Setting a Minimum Number of PGs or a Maximum Number of PGs
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Each bound is a pool property. Set it on an existing pool with
``ceph osd pool set``, or with an option of ``ceph osd pool create`` when you
create the pool:

.. list-table::
   :header-rows: 1
   :widths: 14 36 32 18

   * - Bound
     - What Ceph does
     - Set on an existing pool
     - Set at creation
   * - ``pg_num_min``
     - Ceph does not itself reduce the ``pg_num`` of the pool (nor recommend
       that you reduce it) below this value. A minimum sets a lower bound on
       the parallelism that a client gets during I/O, even if the pool is
       mostly empty.
     - ``ceph osd pool set <pool-name> pg_num_min <num>``
     - ``--pg-num-min <num>``
   * - ``pg_num_max``
     - Ceph does not itself increase the number of PGs of the pool (nor
       recommend that you increase it) above this value.
     - ``ceph osd pool set <pool-name> pg_num_max <num>``
     - ``--pg-num-max <num>``

On an existing pool, the Monitors refuse a ``pg_num_min`` above the pool's
``pg_num`` and a ``pg_num_max`` below it, with a message such as
``specified pg_num_min <num> > pg_num <pg-num>``. Change ``pg_num`` first.

.. _preselection:

Preselecting pg_num
===================

When creating a pool with the following command, you have the option to
preselect the value of the ``pg_num`` parameter:

.. prompt:: bash #

   ceph osd pool create <pool-name> [<pg-num>]

If you opt not to specify ``pg_num`` in this command, the cluster uses the PG
autoscaler to automatically configure the parameter in accordance with the
amount of data that is stored in the pool (see :ref:`pg-autoscaler`).

Specifying ``pg_num`` at creation does not turn autoscaling off: the pool's
``pg_autoscale_mode`` decides whether the autoscaler tunes ``pg_num``
afterwards. To change the mode, see :ref:`pg-autoscaler`.

Without the balancer, the suggested target for most clusters is 200 PG
replicas on each OSD. For the default of :confval:`mon_target_pg_per_osd` in
each release, see `Automated scaling`_. With the balancer on and
default values, an initial result of roughly 50-70 PG replicas on each OSD is
expected. This is the value reported under the ``PGS`` column in the output
of ``ceph osd df`` and is notably not the cluster's total number of PGs
divided by the number of OSDs.

The autoscaler attempts to satisfy the following conditions:

- The number of PG replicas per OSD should be proportional to the amount of
  data in the pool.
- There should by default be 50-100 PGs per pool, taking into account the
  replication overhead or erasure-coding fan-out of each PG's replicas across
  OSDs.

Use of Placement Groups
=======================

Ceph manages data internally at placement-group granularity: this scales
better than managing individual RADOS objects would. A placement group
aggregates objects within a pool. The tracking of RADOS object placement and
object metadata on a per-object basis is computationally expensive. It would
be infeasible for a system with millions of RADOS objects to efficiently track
placement on a per-object basis. A cluster that has a larger number of PGs
(for example, 215 per OSD) is better balanced than an otherwise identical
cluster with a smaller number of PGs.

.. ditaa::
           /-----\  /-----\  /-----\  /-----\  /-----\
           | obj |  | obj |  | obj |  | obj |  | obj |
           \-----/  \-----/  \-----/  \-----/  \-----/
              |        |        |        |        |
              +--------+--------+        +---+----+
              |                              |
              v                              v
   +-----------------------+      +-----------------------+
   |  Placement Group #1   |      |  Placement Group #2   |
   |                       |      |                       |
   +-----------------------+      +-----------------------+
               |                              |
               +------------------------------+
                             |
                             v
                  +-----------------------+
                  |        Pool           |
                  |                       |
                  +-----------------------+

The Ceph client calculates which PG a RADOS object should be in. As part of
this calculation, the client hashes the object ID and performs an operation
involving both the number of PGs in the specified pool and the pool ID. For
details, see `Mapping PGs to OSDs`_.

The contents of a RADOS object belonging to a PG are stored in a set of OSDs.
For example, in a replicated pool of size two, each PG will store objects on
two OSDs, as shown below:

.. ditaa::
   +-----------------------+      +-----------------------+
   |  Placement Group #1   |      |  Placement Group #2   |
   |                       |      |                       |
   +-----------------------+      +-----------------------+
        |             |               |             |
        v             v               v             v
   /----------\  /----------\    /----------\  /----------\
   |          |  |          |    |          |  |          |
   |  OSD #1  |  |  OSD #2  |    |  OSD #2  |  |  OSD #3  |
   |          |  |          |    |          |  |          |
   \----------/  \----------/    \----------/  \----------/


If OSD #2 fails, another OSD will be assigned to Placement Group #1 and then
filled with copies of all objects in OSD #1. If the pool size is changed from
two to three, an additional OSD will be assigned to the PG and will receive
copies of all objects in the PG.

An OSD assigned to a PG is not owned exclusively by that PG; rather, the OSD is
shared with other PGs either from the same pool or from other pools. In our
example, OSD #2 is shared by Placement Group #1 and Placement Group #2. If OSD
#2 fails, then Placement Group #2 must restore copies of objects (by making use
of OSD #3).

When the number of PGs increases, several consequences ensue. The new PGs are
assigned OSDs. The result of the CRUSH function changes, which means that some
objects from the already-existing PGs are copied to the new PGs and removed
from the old ones.

Factors Relevant To Specifying pg_num
=====================================

Performance and even data distribution across OSDs weigh in favor of a higher
number of PGs. Conserving CPU resources and minimizing memory usage weigh in
favor of a lower number of PGs. Clusters can favor the former by configuring a
value of 200-300 for :confval:`mon_target_pg_per_osd` and 500 for
``mon_max_pg_per_osd``. Note that the latter is only a failsafe and does not
itself influence ``pg_num`` calculations. The default of
``mon_max_pg_per_osd`` is 500 in Umbrella and later and 250 in Tentacle and
Squid, so this advice changes its value only in Tentacle and Squid.

.. _data durability:

Data durability
---------------

When an OSD fails, the risk of data loss is increased until replication of the
data it hosted is restored to the configured level. For example, the following
sequence of events results in permanent data loss in a single PG:

#. The OSD fails and all copies of the object that it contains are lost. For
   each object within the PG, the number of its replicas suddenly drops from
   three to two.

#. Ceph starts recovery for this PG by choosing a new OSD on which to re-create
   the third copy of each object.

#. Another OSD within the same PG fails before the new OSD is fully populated
   with the third copy. Some objects will then only have one surviving copy.

#. Ceph selects yet another OSD and continues copying objects in order to
   restore the desired number of copies.

#. A third OSD within the same PG fails before recovery is complete. If this
   OSD happened to contain the only remaining copy of an object, the object is
   permanently lost.

This is one of the subtle reasons why replicated pools with ``size=2`` and
EC pools with ``m=1`` are risky and generally not recommended.

In a cluster containing 10 OSDs and 512 PGs in a three-replica pool, CRUSH
will place each PG on three OSDs.  Ultimately, each OSD hosts :math:`\frac{(512 *
3)}{10} \approx 150` PGs. So when one OSD fails in the above scenario,
recovery will be triggered for all ~150 PGs that were placed on that OSD.

The 150 PGs to be recovered are likely to be evenly distributed
across the 9 remaining OSDs. Each remaining OSD is therefore likely to send
copies of objects to all other OSDs and also likely to receive some new objects
to be stored because it has become part of a new PG.

The amount of time it takes for this recovery to complete depends on the
architecture of the Ceph cluster. Compare two setups: (1) Each OSD is hosted by
a 1 TB SSD on a single machine, all of the OSDs are connected to a 10 Gb/s
switch, and the recovery of a single OSD completes within a certain number of
minutes. (2) There are two OSDs per machine using HDDs with no SSD WAL+DB and
a 1 Gb/s switch. In the second setup, recovery will be at least one order of
magnitude slower.

In such a cluster, the number of PGs has almost no effect on data durability.
Whether there are 128 PGs per OSD or 8192 PGs per OSD, the recovery will be no
slower or faster.

However, an increase in the number of OSDs can increase the speed of recovery.
Suppose our Ceph cluster is expanded from 10 OSDs to 20 OSDs. Each OSD now
participates in only ~75 PGs rather than ~150 PGs. All 19 remaining OSDs will
still be required to replicate the same number of objects in order to recover.
But instead of there being only 10 OSDs that have to copy ~100 GB each, there
are now 20 OSDs that have to copy only 50 GB each. If the network had
previously been a bottleneck, recovery now happens twice as fast since twice
as many OSDs share the work, each within its own limit on the number of
parallel recovery operations.

Similarly, suppose that our cluster grows to 40 OSDs. Each OSD will host only
~38 PGs. And if an OSD dies, recovery will take place faster than before unless
it is blocked by another bottleneck. Now, however, suppose that our cluster
grows to 200 OSDs. Each OSD will host only ~7 PGs. And if an OSD dies, recovery
will happen across at most :math:`\approx 21 = (7 \times 3)` OSDs
associated with these PGs. This means that recovery will take longer than when
there were only 40 OSDs. For this reason, the number of PGs should be
increased.

No matter how brief the recovery time is, there is always a chance that an
additional OSD will fail while recovery is in progress. Consider the cluster
with 10 OSDs described above: if any of the OSDs fail, then :math:`\approx 17`
(approximately 150 divided by 9) PGs will have only one remaining copy. And if
any of the 8 remaining OSDs fail, then 2 (approximately 17 divided by 8) PGs
are likely to lose their remaining objects. This is one reason why setting
``size=2`` is risky.

When the number of OSDs in the cluster increases to 20, the number of PGs that
would be damaged by the loss of three OSDs significantly decreases. The loss of
a second OSD degrades only approximately :math:`4` or (:math:`\frac{75}{19}`)
PGs rather than :math:`\approx 17` PGs, and the loss of a third OSD results in
data loss only if it is one of the 4 OSDs that contains the remaining copy.
This means, assuming that the probability of losing one OSD during recovery
is 0.0001%, that the probability of data loss when three OSDs are lost is
:math:`\approx 17 \times 10 \times 0.0001\%` in the cluster with 10 OSDs, and
only :math:`\approx 4 \times 20 \times 0.0001\%` in the cluster with 20 OSDs.

In summary, the greater the number of OSDs, the faster the recovery and the
lower the risk of permanently losing a PG due to cascading failures. As far as
data durability is concerned, in a cluster with fewer than 50 OSDs, it doesn't
much matter whether there are 512 or 4096 PGs.

.. note::  It can take a long time for an OSD that has been recently added to
   the cluster to be populated with the PGs assigned to it.  However, no object
   degradation or impact on data durability will result from the slowness of
   this process since Ceph populates data into the new PGs before removing it
   from the old PGs.

.. _object distribution:

Object distribution within a pool
---------------------------------

Under ideal conditions, objects are evenly distributed across PGs. Because
CRUSH maps each PG to OSDs but does not know how much data is stored
in each OSD associated with the PG, the ratio between the number of PGs and the
number of OSDs can have a significant influence on data distribution.

For example, suppose that there is only a single PG for ten OSDs in a
three-replica pool. In that case, only three OSDs would be used because CRUSH
would have no other option. However, if more PGs are available, RADOS objects
are more likely to be evenly distributed across OSDs. CRUSH makes every effort
to distribute OSDs evenly across all existing PGs.

As long as there are one or two orders of magnitude more PGs than OSDs, the
distribution is likely to be even. For example: 128 PGs for 3 OSDs, 512 PGs for
10 OSDs, or 1024 PGs for 20 OSDs.

However, uneven data distribution can emerge due to factors other than the
ratio of PGs to OSDs. For example, since CRUSH does not take into account the
size of the RADOS objects, the presence of a few very large RADOS objects can
create an imbalance. Suppose that one million 4 KB RADOS objects totaling 4 GB
are evenly distributed among 512 PGs on 10 OSDs in a three-replica pool.
These RADOS objects will consume 3 x 4 GB / 10 = 1.2 GB on each OSD. If a
single 100 MB RADOS object is then added to the pool, the three OSDs
supporting the PG in which the RADOS object has been placed will each be
filled with 1.2 GB + 100 MB = 1.3 GB but the seven other OSDs will still
contain only 1.2 GB.

.. _resource usage:

Memory, CPU and network usage
-----------------------------

Every PG in the cluster imposes memory, network, and CPU demands upon OSDs and
Monitors. These needs must be met at all times and are increased during
recovery. One of the chief reasons PGs were introduced was to decrease this
overhead by aggregating RADOS objects into sets of a manageable size.

For this reason, limiting the number of PGs saves significant resources.

.. _choosing-number-of-placement-groups:

Choosing the Number of PGs
==========================

.. note:: It is rarely necessary to do the math in this section by hand.
   Instead, use the ``ceph osd pool autoscale-status`` command in combination
   with the ``target_size_bytes`` or ``target_size_ratio`` pool properties. For
   more information, see :ref:`pg-autoscaler`.

If you have more than 50 OSDs, we recommend approximately 100-250 PG replicas
per OSD in order to balance resource usage, data durability, and data
distribution. If you have fewer than 50 OSDs, follow the guidance in the
`preselection`_ section. For a single pool, use the following formula to get
a baseline value:

  Total PGs = :math:`\frac{OSDs \times 100}{pool \: size}`

Here **pool size** is either the number of replicas for replicated pools or the
K+M sum for erasure-coded pools. To retrieve this sum, run the command
``ceph osd erasure-code-profile get <profile-name>``.

Next, check whether the resulting baseline value is consistent with the way you
designed your Ceph cluster to maximize `data durability`_ and `object
distribution`_ and to minimize `resource usage`_.

This value should be **rounded up to the nearest power of two**.

Each pool's ``pg_num`` should be a power of two. Other values are likely to
result in uneven distribution of data across OSDs. It is best to increase
``pg_num`` for a pool only when it is feasible and desirable to set the next
highest power of two. Note that this power of two rule is per-pool; it is
neither necessary nor easy to align the sum of all pools' ``pg_num`` to a power
of two.

For example, if you have a cluster with 200 OSDs and a single pool with a size
of 3 replicas, estimate the number of PGs as follows:

  :math:`\frac{200 \times 100}{3} = 6667`. Rounded up to the nearest power of 2: 8192.

When using multiple data pools to store objects, make sure that you balance the
number of PGs per pool against the number of PGs per OSD so that you arrive at
a reasonable total number of PGs. It is important to find a number that
provides reasonably low variance per OSD without taxing system resources or
making the peering process too slow.

For example, suppose you have a cluster with 10 RADOS pools, each with 64 PGs
across 10 OSDs. That amounts to 640 PGs distributed across 10 OSDs, or 64 PGs
per OSD (192 PG replicas per OSD in three-replica pools). This cluster will
not use too many resources. However, in a cluster of 1,000 pools, each with
64 PGs on 10 OSDs, the OSDs would have to handle ~6,400 PGs each. Such a
cluster would require significantly more resources and significantly more time
for peering, and with default settings the Monitors refuse to create pools past
the ``mon_max_pg_per_osd`` limit.

.. _setting the number of placement groups:

Setting the Number of PGs
=========================

To work out ``pg_num`` for several pools at once, see :ref:`pgcalc`.

Setting the initial number of PGs in a pool is done implicitly or explicitly
at the time a pool is created. See :ref:`createpool` for details.

However, after a pool is created, if the ``pg_autoscaler`` is not being
used to manage ``pg_num`` values, you can change the number of PGs by running a
command of the following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_num <pg-num>

The command prints ``set pool <pool-id> pg_num to <pg-num>``, or nothing if
the pool's ``pg_num`` is already set to that value.

Ceph automatically and incrementally steps ``pgp_num`` toward ``pg_num``
whenever ``pg_num`` is changed, either by the PG autoscaler or by hand, as
long as ``pgp_num`` was equal to ``pg_num`` before the change, so
administrators generally do not need to touch ``pgp_num`` directly. The value
of ``pgp_num`` is stepped slowly so that the cost of splitting or merging PGs
is amortized over time to minimize performance impact. Increasing ``pg_num``
for a pool splits some PGs in that pool, but data is not migrated to the new
PGs by backfill operations until the pool's ``pgp_num`` is increased. This
process therefore manifests as periods of remapping of PGs and of backfill,
which is expected behavior. To monitor progress, use
``watch ceph osd pool ls detail``.

It is possible but rarely appropriate to set the ``pgp_num`` parameter by
hand. The ``pgp_num`` parameter should be equal to the ``pg_num`` parameter.
To increase the number of PGs for placement, run a command of the following
form:

.. prompt:: bash #

   ceph osd pool set <pool-name> pgp_num <pgp-num>

.. _rados_ops_pgs_get_pg_num:

Get the Number of PGs
=====================

To get the number of PGs in a pool, run a command of the following form:

.. prompt:: bash #

   ceph osd pool get <pool-name> pg_num

The command prints ``pg_num: <n>``.

Get a Cluster's PG Statistics
=============================

To see the details of the PGs in your cluster, run a command of the following
form:

.. prompt:: bash #

   ceph pg dump [--format <format>]

Valid formats are ``plain`` (default), ``json``, ``json-pretty``, ``xml`` and
``xml-pretty``.

Get Statistics for Stuck PGs
============================

To see the statistics for all PGs that are stuck in a specified state, run a
command of the following form:

.. prompt:: bash #

   ceph pg dump_stuck [inactive|unclean|stale|undersized|degraded ...] [--format <format>] [--threshold <seconds>]

The states include:

.. list-table::
   :header-rows: 1
   :widths: 18 82

   * - State
     - Meaning
   * - ``inactive``
     - The PG cannot process reads or writes because it is waiting for enough
       OSDs with the most up-to-date data to come ``up`` and ``in``.
   * - ``unclean``
     - The PG is not clean: Ceph has not replicated all objects in the PG
       the correct number of times.
   * - ``stale``
     - The PG is in an unknown state: its primary OSD has been marked
       ``down`` and no OSD has reported on the PG since. An OSD that has not
       reported to the Monitors for :confval:`mon_osd_report_timeout` is
       marked ``down``.
   * - ``undersized``
     - The acting set of the PG has fewer OSDs than the size of the pool.
       Under normal conditions, it can be assumed that these PGs are
       recovering.
   * - ``degraded``
     - Ceph has not yet replicated some objects in the PG the correct number
       of times.

If no state is given, the command lists ``unclean`` PGs. Valid formats are
``plain`` (default), ``json``, ``json-pretty``, ``xml`` and ``xml-pretty``.
The threshold defines the minimum number of seconds the PG is stuck before it
is included in the returned statistics. It defaults to the value of
:confval:`mon_pg_stuck_threshold`, 60 seconds.

Get a PG Map
============

To get the PG map for a particular PG, run a command of the following form:

.. prompt:: bash #

   ceph pg map <pg-id>

For example:

.. prompt:: bash #

   ceph pg map 1.6c

The command prints the OSD map epoch, the PG ID and the PG that it maps to,
and the up and acting sets. The output resembles the following::

   osdmap e13 pg 1.6c (1.6c) -> up [1,0] acting [1,0]

Get a PG's Statistics
=====================

To see statistics for a particular PG, run a command of the following form:

.. prompt:: bash #

   ceph pg <pg-id> query

The command prints, in JSON, the state of the PG, its up and acting sets, its
statistics and its recovery state.

Scrub a PG
==========

To scrub one PG, or every PG of a pool, run one of the following commands:

.. list-table::
   :header-rows: 1
   :widths: 45 55

   * - Command
     - What it does
   * - ``ceph tell <pg-id> scrub``
     - Forces an immediate shallow scrub of the PG.
   * - ``ceph tell <pg-id> deep-scrub``
     - Forces an immediate deep scrub of the PG.
   * - ``ceph tell <pg-id> schedule-scrub``
     - Moves the PG's last scrub time stamp back so that a regular scrub of
       the PG falls due. The scrub then runs under the usual scheduling
       rules. Meant for testing.
   * - ``ceph tell <pg-id> schedule-deep-scrub``
     - Moves the PG's last deep scrub time stamp back so that a regular deep
       scrub of the PG falls due. The scrub then runs under the usual
       scheduling rules. Meant for testing.
   * - ``ceph osd pool scrub <pool-name>``
     - Scrubs all PGs of the pool.
   * - ``ceph osd pool deep-scrub <pool-name>``
     - Deep-scrubs all PGs of the pool.

Ceph checks the primary and replica OSDs and generates a catalog of all
objects in the PG. For each object, Ceph compares all instances of the object
(in the primary and replica OSDs) to ensure that they are consistent. Shallow
scrubs compare only object metadata. Deep scrubs compare the contents of the
objects as well. If the replicas all match, a final semantic sweep takes place
to ensure that all snapshot-related object metadata is consistent. Errors are
reported in logs.

Scrubs started with ``ceph tell <pg-id> scrub`` or
``ceph tell <pg-id> deep-scrub`` are deemed high priority, and are performed
immediately. Such scrubs are not subject to any day-of-week or time-of-day
restrictions that are in effect for regular, periodic scrubs. They are not
limited by :confval:`osd_max_scrubs`, and are not required to wait for their
replicas' scrub resources.

To confirm that a scrub has finished, check ``last_scrub_stamp`` or
``last_deep_scrub_stamp`` in the output of ``ceph pg <pg-id> query``.

Prioritize backfill/recovery of PG(s)
=====================================

You might encounter a situation in which multiple PGs require recovery or
backfill, but the data in some PGs is more important than the data in others
(for example, some PGs hold data for images that are used by running machines
and other PGs are used by inactive machines and hold data that is less
relevant). In that case, you might want to prioritize recovery or backfill of
the PGs with especially important data so that the performance of the cluster
and the availability of their data are restored sooner.

To prioritize specific PGs, or to cancel their priority, run one of the
following commands with one or more PG IDs:

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Command
     - Effect
   * - ``ceph pg force-recovery <pg-id> [<pg-id> ...]``
     - Marks the PGs as prioritized during recovery.
   * - ``ceph pg force-backfill <pg-id> [<pg-id> ...]``
     - Marks the PGs as prioritized during backfill.
   * - ``ceph pg cancel-force-recovery <pg-id> [<pg-id> ...]``
     - Removes the ``force`` flag for recovery from the PGs, for example
       when you have prioritized the wrong PGs.
   * - ``ceph pg cancel-force-backfill <pg-id> [<pg-id> ...]``
     - Removes the ``force`` flag for backfill from the PGs.

The ``force-recovery`` and ``force-backfill`` commands instruct Ceph to perform
recovery or backfill on the specified PGs before processing the other PGs.
Prioritization does not interrupt current backfills or recovery, but places the
specified PGs at the front of the queue so that they will be acted upon next.
The ``cancel-force-recovery`` and ``cancel-force-backfill`` commands remove the
``force`` flag from the specified PGs, so that the PGs will be processed in
their usual order. As in the case of adding the ``force`` flag,
this affects only those PGs that are still queued but does not affect PGs
currently undergoing recovery. The ``force`` flag is cleared automatically
after recovery or backfill of the PGs is complete.

On success, each command prints a line of the form
``instructing pg(s) [<pg-id>] on osd.<n> to force-recovery;``, with the name
of the command that was run in place of ``force-recovery``. A PG that needs no
change is named instead, for example ``pg <pg-id> doesn't require recovery;``.
While the ``force`` flag is set, the state of the PG includes
``forced_recovery`` or ``forced_backfill`` (see :doc:`pg-states`).

.. warning:: The pool-wide commands in the following table can break the
   order of Ceph's internal priority computations, so use them with caution.

To prioritize all PGs of a pool (that is, to perform recovery or backfill on
those PGs first), or to revert to the default order, run one of the
following commands:

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Command
     - Effect
   * - ``ceph osd pool force-recovery <pool-name> [<pool-name> ...]``
     - Prioritizes recovery of all PGs of the pools.
   * - ``ceph osd pool force-backfill <pool-name> [<pool-name> ...]``
     - Prioritizes backfill of all PGs of the pools.
   * - ``ceph osd pool cancel-force-recovery <pool-name> [<pool-name> ...]``
     - Reverts recovery of the PGs of the pools to the default order.
   * - ``ceph osd pool cancel-force-backfill <pool-name> [<pool-name> ...]``
     - Reverts backfill of the PGs of the pools to the default order.

If you have multiple pools that are currently sharing the same underlying
OSDs, and if the data held by certain pools is more important than the data
held by other pools, then we recommend that you arrange a custom
recovery/backfill priority for all pools with ``recovery_priority``. The
value must be between -10 and 10, and a pool with a negative value has a lower
priority than any new pool. To set it, run a command of the following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> recovery_priority <value>

For example, if you have ten pools, you could make the most important pool
priority ``10``, the next most important pool priority ``9``, and so on.

Another option is to set the recovery/backfill priority for only a proper
subset of pools. In such a scenario, three important pools might all be
assigned priority ``1`` and all other pools would be left without an assigned
recovery/backfill priority. Another possibility is to select three important
pools and set their recovery/backfill priorities to ``3``, ``2``, and ``1``
respectively.

Numbers of greater value have higher priority than numbers of lesser value.
For example, a pool with the recovery/backfill priority ``10`` has a higher
priority than a pool with the recovery/backfill priority ``5``. For the
setting, see :ref:`recovery_priority <recovery_priority>`.

Reverting Lost RADOS Objects
============================

If the cluster has lost one or more RADOS objects and you have decided to
abandon the search for the lost data, you must mark the unfound objects
``lost``.

If every possible location has been queried and all OSDs are ``up`` and ``in``,
but certain RADOS objects are still lost, you might have to give up on those
objects. This situation can arise when rare and unusual combinations of
failures allow the cluster to learn about writes that were performed before the
writes themselves were recovered.

To see the unfound objects of a PG first, run a command of the following form:

.. prompt:: bash #

   ceph pg <pg-id> list_unfound

The command to mark RADOS objects ``lost`` has two modes:

- ``revert`` either rolls back to a previous version of the RADOS object (if
  it is old enough to have a previous version) or forgets about it entirely
  (if it is too new to have a previous version). Erasure-coded pools do not
  accept ``revert``.
- ``delete`` removes the unfound objects.

.. warning:: Use this feature with caution. ``delete`` removes the unfound
   objects, and either mode might confuse applications that expect the
   objects to exist.

To mark the "unfound" objects ``lost``, run a command of the following form:

.. prompt:: bash #

   ceph pg <pg-id> mark_unfound_lost revert|delete

The command prints ``pg has <n> objects unfound and apparently lost marking``,
or ``pg has no unfound objects`` if the PG has none.

For the full procedure, see :ref:`failures-osd-unfound`.

Verification
============

- Check each pool's autoscale mode, its ``bulk`` flag and any pending change
  of its PG count:

  .. prompt:: bash #

     ceph osd pool autoscale-status

  The ``AUTOSCALE`` column shows the pool's mode and the ``BULK`` column its
  flag. ``NEW PG_NUM`` is empty unless the recommended ``pg_num`` differs
  from the current one by more than the scaling threshold.

- Check the number of PGs of a pool:

  .. prompt:: bash #

     ceph osd pool get <pool-name> pg_num

  The command prints ``pg_num: <n>``.

- Check the ``noautoscale`` flag:

  .. prompt:: bash #

     ceph osd pool get noautoscale

  The command prints ``noautoscale is on`` or ``noautoscale is off``.

- Check the autoscale mode of a pool:

  .. prompt:: bash #

     ceph osd pool get <pool-name> pg_autoscale_mode

  The command prints ``pg_autoscale_mode: <mode>``.

Troubleshooting
===============

- **"ceph osd pool autoscale-status" prints no output at all, or leaves
  pools out.** In releases earlier than Umbrella 21.2.1 and Tentacle 20.2.5,
  the autoscaler skips pools whose CRUSH roots overlap, and the Manager log
  shows "pool <pool-name> won't scale due to overlapping roots: <roots>" and
  "pool <pool-id> contains an overlapping root <root-id>... skipping
  scaling". There is probably at least one pool that spans multiple CRUSH
  roots. This "spanning pool" issue can happen when a new deployment
  auto-creates the ``.mgr`` pool on the ``default`` CRUSH root, and
  subsequent pools are created with rules that constrain them to a specific
  shadow CRUSH tree (see :ref:`device_classes`). For example, an RBD metadata
  pool that is constrained to
  ``deviceclass = ssd`` and an RBD data pool that is constrained to
  ``deviceclass = hdd`` cause this issue. To remedy it, constrain the
  spanning pool to only one device class. In this scenario, a CRUSH rule that
  selects only ``ssd`` devices is likely to be in effect (one named
  ``replicated-ssd`` is often present). The change results in a small amount
  of backfill, but typically this is not disruptive and completes quickly. To
  constrain the ``.mgr`` pool to ``ssd`` devices, run a command of the
  following form, where ``rule1701`` is the name of that rule:

  .. prompt:: bash #

     ceph osd pool set .mgr crush_rule rule1701

- **"threshold cannot be set less than 1.0" from
  "ceph osd pool set threshold".** The scaling threshold must be at least
  1.0. Set a value of 1.0 or more. The
  ``ceph config set mgr mgr/pg_autoscaler/threshold`` command does not check
  this minimum and accepts a lower value without an error, so give it a
  value of 1.0 or more as well.

- **"pool recovery_priority must be between -10 and 10".** The value given
  to ``ceph osd pool set <pool-name> recovery_priority`` is out of range.
  Give a value from -10 to 10.

- **"mode must be 'delete' for ec pool".** ``mark_unfound_lost revert`` was
  run on a PG of an erasure-coded pool, which accepts only ``delete``. Use
  ``ceph pg <pg-id> mark_unfound_lost delete``, which removes the unfound
  objects for good.

- **"pg has <n> unfound objects but we haven't probed all sources, not
  marking lost".** Ceph has not yet queried every possible location of the
  unfound objects. See :ref:`failures-osd-unfound`.

- **"... for this pool would result in <n> cumulative PGs ..." from
  "ceph osd pool set <pool-name> pg_num".** The new ``pg_num`` would place
  more PG replicas on each OSD than ``mon_max_pg_per_osd`` allows. Choose a
  smaller ``pg_num`` (see `Choosing the Number of PGs`_), or raise
  ``mon_max_pg_per_osd`` (see `Factors Relevant To Specifying pg_num`_).

- **"specified pg_num <n> < pg_num_min <m>".** The value given is below the
  pool's ``pg_num_min``. Give a value of at least ``pg_num_min``, or lower
  the bound first (see `Setting a Minimum Number of PGs or a Maximum Number
  of PGs`_).

- **The autoscaler changes nothing.** While the ``noautoscale`` flag or the
  ``norecover`` flag is set, the autoscaler makes no changes. Unset the flag
  with ``ceph osd pool unset noautoscale``, or, once the work that needed
  ``norecover`` is finished, with ``ceph osd unset norecover``.

- **The health check POOL_TOO_FEW_PGS ("<n> pools have too few placement
  groups") or POOL_TOO_MANY_PGS ("<n> pools have too many placement
  groups"), with "Pool <pool-name> has <n> placement groups, should have
  <m>".** The pool is in ``warn`` mode, so the autoscaler reports the
  recommended ``pg_num`` but does not set it. Set the pool's mode to ``on``
  (see `Autoscaling placement groups`_), or set ``pg_num`` by hand (see
  `Setting the Number of PGs`_). See :ref:`health-checks`.

Next Steps
==========

- Create a pool. See :ref:`createpool`.
- Balance PGs across OSDs. See :ref:`balancer`.
- Watch PG states. See :ref:`rados_operations_monitoring_osd_pg`.
- Find and recover unfound objects. See :ref:`failures-osd-unfound`.

Additional Resources
====================

- :ref:`pgcalc`
- :ref:`rados_pools`
- :ref:`rados_config_pool_pg_crush_ref`
- :ref:`health-checks`
- :doc:`pg-states`
- :ref:`rados_operations_pg_concepts`
- :doc:`control`
- :ref:`rados-crush-map`
- `New in Nautilus: PG merging and autotuning
  <https://ceph.io/en/news/blog/2019/new-in-nautilus-pg-merging-and-autotuning/>`_


.. toctree::
        :hidden:

        pg-states
        pg-concepts


.. _Mapping PGs to OSDs: ../../../architecture/dynamic-cluster-management#mapping-pgs-to-osds
