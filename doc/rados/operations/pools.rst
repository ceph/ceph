.. _rados_pools:

=======
 Pools
=======
Pools are logical partitions that are used to store RADOS objects.

Pools provide:

- **Resilience**: It is possible to plan for the number of OSDs that may
  fail in parallel without data being unavailable or lost. If your cluster
  uses replicated pools, the number of OSDs that can fail in parallel without
  data loss is one less than the number of replicas, and the number that can
  fail without data becoming unavailable is usually two.
  
  For example: a typical configuration stores three replicas
  (copies) of each RADOS object (that is: ``size = 3``), but you can configure
  the number of replicas on a per-pool basis. For :ref:`erasure-coded pools
  <ecpool>`, resilience is defined as the number of coding (aka parity) chunks
  (for example, ``m = 2`` in the default erasure code profile).

- **Placement Groups**: The :ref:`autoscaler <pg-autoscaler>` sets the number
  of placement groups (PGs) for the pool, aiming for the number of PG replicas
  per OSD set by :confval:`mon_target_pg_per_osd`. This provides reasonable
  balancing without consuming excessive computing
  resources. When setting up multiple pools, set an appropriate number of PGs
  for each pool and for the cluster as a whole. Each PG belongs to a specific
  pool: when multiple pools use the same OSDs, make sure that the **sum** of PG
  replicas per OSD is in the desired PG-per-OSD target range. See :ref:`Setting
  the Number of Placement Groups <setting the number of placement groups>` for
  instructions on how to manually set the number of placement groups per pool
  (this procedure works only when the autoscaler is not used). A handy calculator
  for various scenarios and combinations of pools, replicas, and target PG
  replicas per OSD is available for guidance at :ref:`pgcalc`.

- **CRUSH Rules**: When data is stored in a pool, the placement of PGs and object
  replicas (or chunks/shards, in the case of erasure-coded pools) in your
  cluster is governed by CRUSH rules. Custom CRUSH rules can be created for a
  pool if the default rule does not fit your use case.

- **Snapshots**: The command ``ceph osd pool mksnap`` creates a snapshot of a
  pool.

Pool Names
==========

Pool names beginning with ``.`` are reserved for use by Ceph's internal
operations. Do not create or manipulate pools with these names.


List Pools
==========

There are multiple ways to list the pools in your cluster.

To list just your cluster's pool names (e.g. when scripting), execute:

.. prompt:: bash $

   ceph osd pool ls

::

   .rgw.root
   default.rgw.log
   default.rgw.control
   default.rgw.meta

To list your cluster's pools with the pool number, run the following command:

.. prompt:: bash $

   ceph osd lspools

::

   1 .rgw.root
   2 default.rgw.log
   3 default.rgw.control
   4 default.rgw.meta

To list your cluster's pools with additional information, execute:

.. prompt:: bash $

   ceph osd pool ls detail

::

   pool 1 '.rgw.root' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 32 pgp_num 32 autoscale_mode on last_change 19 flags hashpspool stripe_width 0 application rgw read_balance_score 4.00
   pool 2 'default.rgw.log' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 32 pgp_num 32 autoscale_mode on last_change 21 flags hashpspool stripe_width 0 application rgw read_balance_score 4.00
   pool 3 'default.rgw.control' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 32 pgp_num 32 autoscale_mode on last_change 23 flags hashpspool stripe_width 0 application rgw read_balance_score 4.00
   pool 4 'default.rgw.meta' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 128 pgp_num 128 autoscale_mode on last_change 25 flags hashpspool stripe_width 0 pg_autoscale_bias 4 application rgw read_balance_score 4.00


During operation some pools may be hidden from the normal ``osd pool ls`` and
``osd pool ls detail`` views. For example all source pools from pool migrations
are hidden

To show all hidden pools, pass the ``--show-all`` flag:

.. prompt:: bash $

   ceph osd pool ls --show-all

::

   rbd
   .mgr
   .migrate-1
     .migrate-2
     test-pool

.. prompt:: bash $

   ceph osd pool ls detail --show-all

::

   pool 1 'rbd' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 32 pgp_num 32 autoscale_mode on last_change 11 flags hashpspool,split_reads,supports_omap stripe_width 0 application rbd read_balance_score 1.69
   pool 2 '.mgr' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 1 pgp_num 1 autoscale_mode on last_change 20 flags hashpspool,split_reads,supports_omap stripe_width 0 pg_num_max 32 pg_num_min 1 application mgr read_balance_score 6.00
   pool 3 '.migrate-1' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 32 pgp_num 32 autoscale_mode off last_change 75 flags hashpspool,nopgchange,split_reads,supports_omap stripe_width 0 read_balance_score 1.69
     pool 4 '.migrate-2' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 32 pgp_num 32 autoscale_mode off last_change 119 flags hashpspool,nopgchange,split_reads,supports_omap stripe_width 0 read_balance_score 1.50
     pool 5 'test-pool' replicated size 3 min_size 1 crush_rule 0 object_hash rjenkins pg_num 32 pgp_num 32 autoscale_mode on last_change 119 flags hashpspool,split_reads,supports_omap stripe_width 0 read_balance_score 1.50

In JSON format there is no indentation to convey the structure of a migration chain.
Instead, the relationship is expressed through the ``migration_target``,
``migration_root``, ``migrating_pgs`` and ``lowest_migrated_pg`` fields:

.. prompt:: bash $

   ceph osd pool ls detail --show-all -f json-pretty

The following output describes the same chain as the plain-text example above
(unrelated pool fields are omitted for brevity)::

   [
       {
           "pool_id": 3,
           "pool_name": ".migrate-1",
           "migration_target": 5,
           "migrating_pgs": [],
           "lowest_migrated_pg": 0
       },
       {
           "pool_id": 4,
           "pool_name": ".migrate-2",
           "migration_target": 5,
           "migrating_pgs": [],
           "lowest_migrated_pg": 0
       },
       {
           "pool_id": 5,
           "pool_name": "test-pool",
           "migration_root": 3,
           "migrating_pgs": [],
           "lowest_migrated_pg": 0
       }
   ]

Every source stub carries a ``migration_target`` pointing at the current target
pool (pool 5 above), and the target pool carries a ``migration_root`` pointing
back at the original source pool (pool 3). While a migration is actively running,
the target pool additionally reports a ``migration_src`` field, the source pool
being migrated lists its in-flight placement groups in ``migrating_pgs``, and
``lowest_migrated_pg`` tracks how far the migration has progressed.

A full pool migration chain is displayed with the original source pool
(the source pool with the lowest pool ID) coming first, followed by the other
pools in the migration chain indented and in ascending pool ID order,
with the last indented pool being the current target pool. Every source pool is kept
as a stub pool which points to the current target pool until the target pool is
deleted. Deleting the current target pool deletes the entire pool migration chain in
a single operation.

To retrieve even more information, you can execute this command with the ``--format`` (or ``-f``) option and the ``json``, ``json-pretty``, ``xml`` or ``xml-pretty`` value.

.. _createpool:

Creating a Pool
===============

Before creating a pool, consult :ref:`rados_config_pool_pg_crush_ref`. The
Ceph central configuration database contains a default setting
(namely, ``osd_pool_default_pg_num``) that determines the number of PGs assigned
to a new pool if no specific value has been specified. It is possible to change
this value from its default. For more on the subject of setting the number of
PGs per pool, see :ref:`setting the number of placement groups`.

.. note:: In Luminous and later releases, each pool must be associated with the
   application that will be using the pool. For more information, see
   `Associating a Pool with an Application`_ below.

To create a pool, run one of the following commands:

.. prompt:: bash $

    ceph osd pool create {pool-name} [{pg-num} [{pgp-num}]] [replicated] \
             [crush-rule-name] [expected-num-objects] [options]

or:

.. prompt:: bash $

    ceph osd pool create {pool-name} [{pg-num} [{pgp-num}]] erasure \
             [erasure-code-profile] [crush-rule-name] [expected_num_objects] [options]

``[options]`` are named options such as
``--pg_autoscale_mode=<on,off,warn>`` and the options described below. Most
parameters that are not given take their values from an ``osd_pool_default_*``
option; for an ``erasure`` pool, ``--k``, ``--m`` and the placement come from
the ``default`` erasure code profile (see :ref:`pool-creation-defaults`).

For a brief description of the elements of the above commands, consult the
following:

.. describe:: {pool-name}

   The name of the pool. It must be unique.

   :Type: String
   :Required: Yes.

.. describe:: {pg-num}

   The total number of PGs in the pool. For details on calculating an
   appropriate number, see :ref:`placement groups`. The default value is
   NOT suitable for most systems.

  :Type: Integer
  :Required: Yes.
  :Default: 32

.. describe:: {pgp-num}

   The total number of PGs for placement purposes. This **should be equal to
   the total number of PGs**, except briefly while ``pg_num`` is being
   increased or decreased. Note that in releases beginning with Nautilus one
   generally does not change ``pgp_num`` directly:  Ceph will automatically and
   incrementally scale ``pgp_num`` for a given pool when ``pg_num`` for that pool
   has been adjusted.  Adjustments to ``pg_num`` may be either made by the
   PG autoscaler, or if the autoscaler is disabled for a given pool by a manual
   setting via the CLI or dashboard.

  :Type: Integer
  :Required: Yes. If no value has been specified in the command, then the default value is used (unless a different value has been set in Ceph configuration).
  :Default: 32

.. describe:: {replicated|erasure}

   The pool's data protection strategy. This can be either ``replicated``
   (like RAID1 and RAID10) ``erasure (a kind
   of :ref:`generalized parity RAID <ecpool>` strategy like RAID6 but
   more flexible).  A 
   ``replicated`` pool yields less usable capacity for a given amount of
   raw storage but is suitable for all Ceph components and use cases.
   An ``erasure`` (EC) pool often yields more usable capacity than replication
   for a given amount of underlying raw storage, but is only suitable for 
   a subset of Ceph components and use cases.  Depending on the workload and
   the specific profile, EC usually requires more failure domains than
   replication and provides decreased performance, but may tolerate a greater
   number of overlapping drive or host failures.

  :Type: String
  :Required: No.
  :Default: :confval:`osd_pool_default_type`, which is ``replicated`` unless
            it is changed, for example with
            ``ceph osd pool default set --pool_type``.

.. describe:: [crush-rule-name]

   The name of the CRUSH rule to use for this pool. The specified rule must
   already exist, otherwise the command will fail. For a pool with
   ``num_zones`` greater than 1, the rule must place the pool in that many
   buckets of the zone failure domain type, with the pool's replicas per zone,
   or its K+M shards, in each bucket, otherwise the command will fail.

   :Type: String
   :Required: No.
   :Default: The first of these:

             1. For a ``replicated`` pool, the rule that
                :confval:`osd_pool_default_crush_rule` names, if the pool
                needs no other placement (for example a device class).
             2. A generated rule that meets the placement requirements.

.. describe:: [erasure-code-profile=profile]

   For ``erasure`` pools only. Instructs Ceph to use the specified :ref:`erasure
   code profile <erasure-code-profiles>`. This profile must be an existing profile as defined via
   the dashboard or invoking ``osd erasure-code-profile set``. Without a
   profile, or with ``default``, a per-pool profile is created from
   the ``default`` profile, ``--k``, ``--m`` and the CRUSH options given (see
   :ref:`erasure-code-profile-lifecycle`). A profile whose ``stripe_unit``
   is not a multiple of 4096 bytes is refused unless ``--yes-i-really-mean-it``
   is given, and always for a pool over zones, which is a FastEC pool.  Note that
   changes to the EC profile of a pool after creation do *not* take effect.
   To change the EC profile of an existing pool one must modify the pool to
   use a different CRUSH rule defined with the desired profile.

  :Type: String
  :Required: No.

.. describe:: --pg_autoscale_mode=<on,off,warn>

   - ``on``: the Ceph cluster will autotune changes to the number of PGs in the pool based on actual usage.
   - ``warn``: the Ceph cluster will recommend changes to the number of PGs in the pool based on actual usage.
   - ``off``: refer to :ref:`placement groups` for more information.

  :Type: String
  :Required: No.
  :Default: The default behavior is determined by the :confval:`osd_pool_default_pg_autoscale_mode` option.

.. describe:: --enable-ec-optimizations

   For ``erasure`` pools only. Enables erasure code optimizations at pool
   creation time. When enabled, this flag automatically sets the
   ``allow_ec_optimizations`` pool flag, which enables performance optimizations
   for erasure-coded pools. This flag can only be enabled for erasure-coded
   pools and requires all OSDs to be running Tentacle or later. If the pool
   does not support EC optimizations (e.g., non-EC pool, unsupported erasure
   code profile, or insufficient OSD version), the pool is not created and
   the command fails with an error that gives the reason.

  :Type: Boolean
  :Required: No.
  :Default: false

.. describe:: [expected-num-objects]

   The expected number of RADOS objects for this pool. By setting this value,
   you arrange for PG splitting to occur at the time of pool creation and
   avoid the latency impact that accompanies runtime PG splitting.

   :Type: Integer
   :Required: No.
   :Default: 0, no splitting at the time of pool creation.

.. describe:: --num_zones=<1,2>

   The number of zones that the pool spans, each holding a full copy of the
   pool: all of a replicated pool's replicas, or all K+M shards of an
   erasure-coded pool. A pool with ``num_zones`` 2 is stretched over two
   buckets of the zone failure domain type (see :ref:`creating_stretch_pools`).
   An erasure-coded pool over zones is a FastEC pool.

   :Type: Integer
   :Required: No.
   :Default: :confval:`osd_pool_default_num_zones`

.. describe:: --replica=<count>

   For ``replicated`` pools only. The number of replicas in each zone, from 1
   to 10. The pool's ``size`` is ``num_zones`` times ``replica``.

   :Type: Integer
   :Required: No.
   :Default: :confval:`osd_pool_default_size`, which counts the replicas in
             each zone

.. describe:: --size=<count>

   For ``replicated`` pools in one zone only: the legacy name of
   ``--replica``. It cannot be given with ``--replica``. Without
   ``--num_zones``, it is also accepted for a pool over the default zones if
   it is a multiple of :confval:`osd_pool_default_num_zones`: the pool gets
   ``size`` divided by ``num_zones`` replicas in each zone, so that tools
   that pass ``--size 4`` in stretch mode keep working.

   :Type: Integer
   :Required: No.

.. describe:: --min_size=<count>

   The number of OSDs that a PG needs active in each zone for I/O operations
   to proceed (see min_size_).

   :Type: Integer
   :Required: No.
   :Default: For a ``replicated`` pool, derived from its ``replica`` and
             :confval:`osd_pool_default_min_size`. For an ``erasure`` pool,
             ``K + min(1, M - 1)``.

.. describe:: --k=<count> --m=<count>

   For ``erasure`` pools only, and given together. The number of data and
   coding shards in each zone. They cannot be given with an erasure code
   profile: the pool gets a profile of its own, made from the ``default``
   profile and these values (see :ref:`erasure-code-profile-lifecycle`).

   :Type: Integer
   :Required: No.
   :Default: K and M of the ``default`` erasure code profile.

.. describe:: --root=<bucket> --zone_failure_domain=<type> --osd_failure_domain=<type> --class=<class>

   Where the CRUSH rule that is generated for the pool places it: the bucket
   that the rule starts from, the bucket type of the zones, the bucket type
   from which each replica or shard in a zone is chosen, and the device class.
   They cannot be given with a CRUSH rule or an erasure code profile. A
   ``replicated`` pool accepts ``--root``, ``--osd_failure_domain`` and
   ``--class`` with any ``num_zones`` (a one-zone pool gets a rule of its own,
   unless the default rule already places it so);
   ``--zone_failure_domain`` applies only with ``num_zones`` greater than 1.

   :Type: String
   :Required: No.
   :Default: For a ``replicated`` pool, :confval:`osd_pool_default_root`,
             :confval:`osd_pool_default_zone_failure_domain`,
             :confval:`osd_pool_default_osd_failure_domain` and
             :confval:`osd_pool_default_class`.

             For an ``erasure`` pool, the value in its erasure code profile
             if the profile sets it, else the same options. The ``default``
             profile always sets them. See ``[erasure-code-profile=profile]``
             above for the profile that a pool uses.

.. describe:: --no-class

   Gives the pool no device class, overriding a class it would otherwise take
   from :confval:`osd_pool_default_class` or an erasure code profile. It cannot
   be given with ``--class``.

   :Type: Boolean
   :Required: No.

.. describe:: --yes-i-really-mean-it

   Allows a pool name that begins with a dot and, for a pool in one zone, an
   erasure code profile whose ``stripe_unit`` is not a multiple of 4096 bytes.

   :Type: Boolean
   :Required: No.

.. _migratepool:

Migrating a Pool
================

Pool migration is an experimental feature. Before you run
``ceph osd pool migrate``, add ``poolmigration`` to
:confval:`enable_experimental_unrecoverable_data_corrupting_features` on
**each monitor** (not on clients, OSDs, or ``global``):

.. prompt:: bash #

   ceph config set mon.<name> enable_experimental_unrecoverable_data_corrupting_features poolmigration

Only Monitors attend to this option. If it is set with a ``who`` scope of
``global`` or for non-Monitor daemons, every ``ceph`` and ``rados`` CLI prints
experimental-feature warnings even though those processes do not use pool
migration.

To perform a non-disruptive migration of all data from an existing pool to a new pool
while keeping the original pool name, run:

.. prompt:: bash $

   ceph osd pool migrate {pool-name} [options]

PGs in the source pool (renamed to ``.migrate-<n>``) will be migrated to the new
pool. This can be used to perform non-disruptive configuration changes that would
not otherwise be possible, such as moving all objects from a replicated pool to an
erasure coded pool or moving objects to a pool that uses a different erasure code
profile (including a different plugin). This makes it possible to change an
erasure coded pool's profile, for example to change the plugin or change the k
and m values, which cannot otherwise be changed in place.

``ceph osd pool migrate`` takes the options of ``ceph osd pool create``,
including ``--num_zones`` and the other options of pools over several zones.
Options that are not given take their defaults, as they do for ``ceph osd pool
create`` (see :ref:`pool-creation-defaults`), not the source pool's values:
migrating an erasure coded pool with no options gives a replicated pool of the
default size. A migration to the layout that the pool already has moves every
object for nothing but a new pool id, so it is refused unless
``--yes-i-really-mean-it`` is given.

To copy every object to a new pool that keeps all of the source pool's
settings, run:

.. prompt:: bash $

   ceph osd pool migrate {pool-name} --inherit-params

The new pool then takes the source pool's layout, zones and replica included,
and the settings that ``ceph osd pool create`` does not take: its flags,
erasure code optimizations, ``min_size``, pool options, applications and
quotas. This is usually needed only by support and by tests.
``--inherit-params`` cannot be combined with any other pool option.

The new pool shares a CRUSH rule or erasure code profile only if the command
names it. Otherwise the new pool gets its own rule, named ``{pool-name}``: a
copy of the source pool's rule for ``--inherit-params``, or a new rule.
An erasure coded pool also gets its own profile, ``{pool-name}-k{k}-m{m}``, as
``ceph osd pool create`` gives one. The source pool's own rule and profile take
the same suffix as the source pool, for example ``myrule.migrate-1``, unless
another pool uses them or they are the default replicated rule or the
``default`` profile. If a name that the migration needs is taken, the command
fails with ``EEXIST`` and changes nothing.

``ceph osd pool migrate`` can be run again, as the monitors do when an
election interrupts it. On a pool that is already being migrated, a migration
with ``--inherit-params`` succeeds without changing anything; any other
succeeds without changing anything if it asks for the layout that the pool is
being migrated to, and fails otherwise.

Pool migration is experimental: ``poolmigration`` must be listed in the
``enable_experimental_unrecoverable_data_corrupting_features`` option before
a pool can be migrated.

.. _pool_migration_clients:

Every client must be able to follow a pool migration. Clients of earlier
releases can't: ``ceph-fuse``, ``rbd``, QEMU, and anything else built on the
``librados`` or ``librbd`` of a release before ``vampire``; Linux kernel
clients can't until they gain the feature. Upgrading the packages is not
enough: each such process must be restarted on the new libraries, and for a
virtual machine that means restarting or live-migrating the QEMU process,
not rebooting the guest.

Before a pool can be migrated, the cluster must require clients of the first
release that can follow one (see :ref:`require_min_compat_client`):

.. prompt:: bash $

   ceph osd set-require-min-compat-client vampire

The command is refused until the upgrade to that release is finished
(``ceph osd require-osd-release vampire``), and while a connected client, MDS
or Manager lacks a feature of that release.

``ceph osd pool migrate`` is refused while any client, MDS or Manager that
can't follow a migration is connected, and names them.

Once the cluster requires clients of that release, the Monitors and OSDs refuse
clients and MDSes that can't follow a migration, after a migration too: a client that
still holds a migrated pool's old id cannot follow the redirect to it. The
requirement cannot be lowered below that release again.

The renamed source pool is kept after the migration finishes, with its
placement group count fixed, so that clients that still refer to it by its
original pool ID are directed to the new pool. It is removed when the new
pool is deleted.


These settings control how many placement groups migrate at a time, and how
long a placement group waits before it retries a migration that was refused,
for example because an OSD is too full. Set
:confval:`mon_pool_migration_max_pg_ratio` for the monitors and
:confval:`osd_pool_migration_retry_interval` for the OSDs, in the
configuration database (see :ref:`ceph-conf-database`). Both take effect
while a migration is running. The monitors read the ratio when a migration
starts and each time a placement group finishes migrating. Raising it lets
more placement groups start as others finish. Lowering it doesn't stop
placement groups that are already migrating. If the source pool has more
placement groups than the new pool, fewer may migrate at once than the ratio
allows.

.. confval:: mon_pool_migration_max_pg_ratio
.. confval:: osd_pool_migration_retry_interval

.. _associate-pool-to-application:

Associating a Pool with an Application
======================================

Each pool must be associated with an application before it can be used. Pools
that are intended for use with CephFS and pools that are created automatically
by RGW are associated automatically. Pools that are intended for use with RBD
should be initialized via the dashboard or the ``rbd`` CLI tool (see `Block Device Commands`_ for
more information).

For unusual use cases you can associate a free-form application name to a
pool by running the following command:

.. prompt:: bash $

   ceph osd pool application enable {pool-name} {application-name}

.. note:: CephFS uses the application name ``cephfs``, RBD uses the
   application name ``rbd``, and RGW uses the application name ``rgw``.

Setting Pool Quotas
===================

To set quotas for the maximum number of bytes or the maximum number of
RADOS objects per pool, run a command of the following form:

.. prompt:: bash $

   ceph osd pool set-quota {pool-name} [max_objects {obj-count}] [max_bytes {bytes}]

For example:

.. prompt:: bash $

   ceph osd pool set-quota data max_objects 10000

To remove a quota, set its value to ``0``.  Note that you may set a quota only
for bytes or only for RADOS objects, or you can set both.


Deleting a Pool
===============

To delete a pool, run a command of the following form:

.. prompt:: bash $

   ceph osd pool delete {pool-name} [{pool-name} --yes-i-really-really-mean-it]

To remove a pool, you must set the ``mon_allow_pool_delete`` flag to ``true``
in central configuration, otherwise the Ceph  monitors will refuse to remove
pools.

For more information, see :ref:`Monitor Configuration <monitor-config-reference>`.

Deleting the last erasure-coded pool that uses an erasure code profile also
deletes that profile (unless it is the ``default`` profile). See
:ref:`erasure-code-profile-lifecycle`.

Deleting a pool of any type, or giving a pool another CRUSH rule, deletes the
CRUSH rule that it used if no other pool uses it, unless it is the default
replicated rule. This applies to custom rules too: to keep a rule that no pool
uses, create it again when it is needed.

Custom CRUSH rules that no pool has used yet are not deleted automatically. If
they are no longer needed, consider deleting those rules.

.. prompt:: bash $

   ceph osd pool get {pool-name} crush_rule

For example, if the custom rule is "123", check all pools to see whether they
use the rule by running the following command:

.. prompt:: bash $

    ceph osd dump | grep "^pool" | grep "crush_rule 123"

If no pools use this custom rule, then it is safe to delete the rule from the
cluster.

Similarly, if there are users with permissions restricted to a pool that no
longer exists, consider deleting those users by running commands of the
following forms:

.. prompt:: bash $

    ceph auth ls | grep -C 5 {pool-name}
    ceph auth del {user}


.. _rados_renaming_a_pool:

Renaming a Pool
===============

To rename a pool, run a command of the following form:

.. prompt:: bash $

   ceph osd pool rename {current-pool-name} {new-pool-name}

If you rename a pool for which an authenticated user has per-pool capabilities,
you must update the user's capabilities ("caps") to refer to the new pool name.
See :ref:`Modifying User Capabilities<modify-user-capabilities>` for
instructions on updating a user's capabilities.


Showing Pool Statistics
=======================

To show a pool's utilization statistics, run the following command:

.. prompt:: bash $

   rados df

To obtain I/O information for a specific pool or for all pools, run a command
of the following form:

.. prompt:: bash $

   ceph osd pool stats [{pool-name}]


Making a Snapshot of a Pool
===========================

To make a snapshot of a pool, run a command of the following form:

.. prompt:: bash $

   ceph osd pool mksnap {pool-name} {snap-name}

Removing a Snapshot of a Pool
=============================

To remove a snapshot of a pool, run a command of the following form:

.. prompt:: bash $

   ceph osd pool rmsnap {pool-name} {snap-name}

.. _pool-creation-defaults:

Pool Creation Defaults
======================

``ceph osd pool create`` takes every parameter that it is not given from a pool
creation default. Together the defaults are one template that every pool
created afterwards starts from. Most are ``osd_pool_default_*`` configuration
options; ``erasure`` pools take K, M, the plugin and their placement (root,
zone and OSD failure domains, and device class) from the ``default`` erasure
code profile. ``ceph osd pool default get`` shows the defaults, and
``ceph osd pool default set`` changes them after checking them. While the
default pool type is ``erasure``, it writes the placement into the ``default``
profile instead of the options.

Showing the Defaults
--------------------

.. prompt:: bash $

   ceph osd pool default get

The command shows every default that ``ceph osd pool create`` would use now,
with the option that holds it and where its value comes from. Add ``-f json``
for machine-readable output. ``k`` and ``m`` come from the ``default`` erasure
code profile.

Setting the Defaults
--------------------

``ceph osd pool default set`` takes the parameters of ``ceph osd pool create``,
so one command sets several defaults and checks them together:

.. prompt:: bash $

   ceph osd pool default set [--pool_type {replicated|erasure}]
        [--num_zones {num_zones}]
        [--crush_rule {rule} |
         [--zone_failure_domain {type}] [--osd_failure_domain {type}]
         [--root {crush_root}] [--class {device_class}]]
        [--replica {replica}] [--min_size {min_size}]
        [--k {k}] [--m {m}]
        [--pg_num {pg_num}] [--pgp_num {pgp_num}]
        [--pg_autoscale_mode {on|off|warn}] [--bulk[=false]] [--crimson[=false]]
        [--yes-i-really-mean-it]

For example, to stretch every new replicated pool over two data centers, with
two copies in each:

.. prompt:: bash $

   ceph osd pool default set --replica 2 --num_zones 2 --zone_failure_domain datacenter

* The command writes each given parameter to its option in the ``global``
  section of the configuration database. Parameters that are not given keep
  their values. It never changes an existing pool.
* It checks the resulting defaults as ``ceph osd pool create`` would, and
  writes nothing if a check fails, for example ``--num_zones 2`` on a cluster
  that cannot be stretched, or ``--k`` and ``--m`` while the default pool type
  is ``replicated``, or ``--replica`` while it is ``erasure``. Pool creation
  can still fail with defaults that pass, for example on the OSDs' PG limit,
  or with two zones while an individual stretch pool exists.
* It refuses a value that a ``mon`` or ``mon.<id>`` section of the
  configuration database, or a Monitor's local configuration, would override.
  Remove the overriding value first, as :ref:`pool-default-config-override`
  describes, then run the command again.
* ``--crush_rule`` names an existing replicated rule and cannot be combined
  with ``--zone_failure_domain``, ``--osd_failure_domain``, ``--root`` or
  ``--class``. ``--crush_rule none`` sets
  :confval:`osd_pool_default_crush_rule` back to ``-1``: a replicated pool in
  one zone then gets the replicated rule with the lowest ID, and a pool over
  zones a generated rule.
* ``--replica 1`` also needs ``mon_allow_pool_size_one`` and
  ``--yes-i-really-mean-it``.

Parameters and Options
----------------------

.. list-table::
   :header-rows: 1
   :widths: 25 40 35

   * - Parameter
     - Option
     - Note
   * - ``--pool_type``
     - :confval:`osd_pool_default_type`
     -
   * - ``--num_zones``
     - :confval:`osd_pool_default_num_zones`
     -
   * - ``--crush_rule``
     - :confval:`osd_pool_default_crush_rule`
     -
   * - ``--zone_failure_domain``
     - :confval:`osd_pool_default_zone_failure_domain`
     - With an ``erasure`` default type, written to the ``default``
       erasure code profile instead
   * - ``--osd_failure_domain``
     - :confval:`osd_pool_default_osd_failure_domain`
     - With an ``erasure`` default type, written to the ``default``
       erasure code profile instead
   * - ``--root``
     - :confval:`osd_pool_default_root`
     - With an ``erasure`` default type, written to the ``default``
       erasure code profile instead
   * - ``--class``
     - :confval:`osd_pool_default_class`
     - With an ``erasure`` default type, written to the ``default``
       erasure code profile instead
   * - ``--no-class``
     - clears :confval:`osd_pool_default_class`
     - With an ``erasure`` default type, empties ``crush-device-class``
       in the ``default`` erasure code profile instead
   * - ``--replica``
     - :confval:`osd_pool_default_size`
     - Copies in each zone; the option keeps its name for backward
       compatibility
   * - ``--min_size``
     - :confval:`osd_pool_default_min_size`
     -
   * - ``--k``, ``--m``
     - None
     - Change ``k`` and ``m`` of the ``default`` erasure code profile, which
       new erasure-coded pools copy (see
       :ref:`erasure-code-profile-lifecycle`)
   * - ``--pg_num``
     - :confval:`osd_pool_default_pg_num`
     -
   * - ``--pgp_num``
     - :confval:`osd_pool_default_pgp_num`
     -
   * - ``--pg_autoscale_mode``
     - :confval:`osd_pool_default_pg_autoscale_mode`
     -
   * - ``--bulk``
     - :confval:`osd_pool_default_flag_bulk`
     -
   * - ``--crimson``
     - :confval:`osd_pool_default_crimson`
     -

.. _pool-creation-defaults-directly:

Setting Pool Creation Defaults Directly
---------------------------------------

The pool creation defaults are ordinary configuration options, and they can be
set directly with ``ceph config set global``. This is supported for
compatibility with orchestration tools that already manage these options. For
new deployments, use ``ceph osd pool default set`` instead. The options are
listed in `Parameters and Options`_ above.

Setting the options directly has the following drawbacks:

* The values are not checked. An invalid combination, for example
  :confval:`osd_pool_default_num_zones` 2 on a cluster that cannot be
  stretched, is accepted, and later pool creations fail.
* A value set in a ``mon`` section of the configuration database, or in a
  Monitor's local configuration, overrides the ``global`` value and raises
  ``POOL_DEFAULT_CONFIG_OVERRIDE``.
* ``ceph mon enable_stretch_mode`` and ``ceph mon disable_stretch_mode``
  replace any earlier value of these options.

.. _setpoolvalues:

Setting Pool Values
===================

To assign values to a pool's configuration attributes, run a command of the following
form:

.. prompt:: bash $

   ceph osd pool set {pool-name} {key} {value}

You may set values for the following keys:

.. _compression_algorithm:

.. describe:: compression_algorithm
   
   :Description: Sets the inline compression algorithm used in storing data on the underlying BlueStore back end. This key's setting overrides the global setting :confval:`bluestore_compression_algorithm`.
   :Type: String
   :Valid Settings: ``lz4``, ``snappy``, ``zlib``, ``zstd``

.. describe:: compression_mode
   
   :Description: Sets the policy for inline compression when storing data on the underlying BlueStore back end. This key's setting overrides the global setting :confval:`bluestore_compression_mode`.
   :Type: String
   :Valid Settings: ``none``, ``passive``, ``aggressive``, ``force``

.. describe:: compression_min_blob_size

   
   :Description: Sets the minimum size for the compression of chunks: that is, chunks smaller than this are not compressed.  This key's setting overrides the following global settings:
   
   * :confval:`bluestore_compression_min_blob_size` 
   * :confval:`bluestore_compression_min_blob_size_hdd`
   * :confval:`bluestore_compression_min_blob_size_ssd`

   :Type: Unsigned Integer


.. describe:: compression_max_blob_size
   
   :Description: Sets the maximum size for chunks: that is, chunks larger than this are broken into smaller blobs no larger than this size before compression is performed.
   :Type: Unsigned Integer

.. note:: Compressed pool statistics are visible using ``ceph df detail``.
   Objects within compressed pools will show their original uncompressed
   sizes via most API calls or CLI commands. For example: RGW buckets 
   placed directly in a compressed RADOS pool with no RGW level compression 
   will report uncompressed bucket sizes via ``radosgw-admin``.

.. _size:

.. describe:: size
   
   :Description: Sets the number of replicas for objects in the pool. For further details, see `Setting the Number of RADOS Object Replicas`_. This may be set only for ``replicated`` pools with ``num_zones`` 1: for a pool over more zones, set ``replica``, the number of replicas in each zone, instead (see :ref:`stretch_mode`). EC pools will _report_ a ``size`` equal to K+M but this value may not be directly _set_.
   :Type: Integer

.. _min_size:

.. describe:: min_size
   
   :Description: Sets the minimum number of active replicas (or shards)
                 required for PGs to be active and thus for I/O operations to
                 proceed. For further details, see `Setting the Number of
                 RADOS Object Replicas`_. For erasure-coded pools, this should
                 be set to a value greater than ``K``. If I/O is allowed with
                 only ``K`` shards available, there will be no redundancy and
                 data will be lost in the event of an additional, permanent OSD
                 failure. For more information, see :ref:`ecpool`. For a pool
                 with ``num_zones`` greater than 1, ``min_size`` is the number
                 of OSDs that a PG needs active in each zone. For a replicated
                 pool, it is from 1 to the number of OSDs that hold a copy of
                 the PG in each zone.
   :Type: Integer
   :Version: ``0.54`` and above

.. _num_zones:

.. describe:: num_zones

   :Description: Sets the number of zones that the pool spans, each holding a
                 full copy of the pool. Setting the current value again changes
                 nothing. ``--crush_rule`` names the pool's new CRUSH rule.
                 ``--replica`` gives the replicas in each zone of a replicated
                 pool, else the pool creation default.
                 ``--zone_failure_domain``, ``--osd_failure_domain``,
                 ``--root`` and ``--class`` or ``--no-class`` give the CRUSH
                 rule that is generated for the pool; those not given are those
                 of the pool's current rule, or, for the zone failure domain of
                 a rule over one zone,
                 :confval:`osd_pool_default_zone_failure_domain`. If Ceph
                 cannot read the current rule, give ``--crush_rule``, or
                 ``--root``, ``--osd_failure_domain`` and ``--class`` or
                 ``--no-class``. Only a FastEC pool can be stretched, so a
                 legacy erasure-coded pool must first be converted with
                 ``allow_ec_optimizations``. Setting an erasure-coded pool's
                 ``num_zones`` to ``1``
                 needs ``--yes-i-really-mean-it``, because it can make PGs
                 unavailable. See
                 :ref:`creating_stretch_pools` and :ref:`reducing_num_zones`.
   :Type: Integer
   :Valid Range: ``1`` to ``2``

.. _replica:

.. describe:: replica

   :Description: Sets the number of replicas in each zone of a ``replicated``
                 pool. The pool's ``size`` becomes ``num_zones`` times
                 ``replica``. It has the limits of ``size``: it is refused
                 while the pool has the ``nosizechange`` flag, and one copy
                 needs ``mon_allow_pool_size_one`` and
                 ``--yes-i-really-mean-it``. For a pool with ``num_zones``
                 greater than 1, it also gives the pool a CRUSH rule named
                 ``{pool-name}-replica-{count}``, with the placement of its
                 current rule. As setting ``size`` does,
                 it resets ``min_size`` to its default for the new number of
                 replicas. See :ref:`creating_stretch_pools`.
   :Type: Integer
   :Valid Range: ``1`` to ``10``

.. _pg_num:

.. describe:: pg_num
   
   :Description: Specifies the total number of PGs for the given pool.  Note that the PG autoscaler, if enabled for a given pool, may override a value manually assigned.
   :Type: Integer
   :Valid Range: ``0`` to ``mon_max_pool_pg_num``. If set to ``0``, the value of ``osd_pool_default_pg_num`` will be used. 

.. _pgp_num:

.. describe:: pgp_num
   
   :Description: Sets the effective number of PGs to use when calculating data placement.  When running a Ceph release beginning with Nautilus, admins do not generally set this value explicitly: Ceph automatically and incrementally scales it up or down to match ``pg_num``.
   :Type: Integer
   :Valid Range: Between ``1`` and the current value of ``pg_num``.

.. _crush_rule:

.. describe:: crush_rule
   
   :Description: Sets the CRUSH rule that Ceph uses to map the pool's RADOS objects to appropriate OSDs. The pool's previous rule is deleted if no other pool uses it, unless it is the default replicated rule.
   :Type: String

.. _allow_ec_overwrites:

.. describe:: allow_ec_overwrites
   
   :Description: Determines whether writes to an erasure-coded pool are allowed to update only part of a RADOS object. This allows CephFS and RBD to use an EC (erasure-coded) pool for user data (but not for metadata). For more details, see `Erasure Coding with Overwrites`_.
   :Type: Boolean

   .. versionadded:: 12.2.0

.. describe:: allow_ec_optimizations
   
   :Description: Enables performance and capacity optimizations for an erasure-coded pool. These optimizations were designed for CephFS and RBD workloads; RGW workloads with significant numbers of small objects or with small random access reads of objects will also benefit. RGW workloads with large sequential read and writes will see little benefit. For more details, see :ref:`rados_ops_erasure_coding_optimizations`.
   :Type: Boolean

   .. versionadded:: 20.2.0

.. describe:: supports_omap

    :Description: Determines whether omap operations can be performed on a pool. On for replicated and erasure-coded pools with EC optimizations enabled (excluding Crimson pools), off for all other erasure-coded pools.
    :Type: Boolean

.. describe:: supports_sparse_reads

    :Description: Determines whether sparse reads and mapext can be performed on a pool. On for replicated and erasure-coded pools with EC optimizations enabled (excluding Crimson pools), off for all other erasure-coded pools. It is set on new clusters and by ``ceph osd require-osd-release`` with ``vampire`` or a later release.
    :Type: Boolean

.. describe:: preserve_allocation

    :Description: Determines whether the pool tracks written blocks of zeros so that allocation is preserved during recovery/reconstruction. On for erasure-coded pools with EC optimizations enabled (excluding Crimson pools), off for all other pool types. It is set on new clusters and by ``ceph osd require-osd-release`` with ``vampire`` or a later release.
    :Type: Boolean

.. describe:: hashpspool

   :Description: Sets or unsets the ``HASHPSPOOL`` flag on a given pool.
   :Type: Integer
   :Valid Range: 1 sets flag, 0 unsets flag

.. _nodelete:

.. describe:: nodelete

   :Description: Sets or unsets the ``NODELETE`` flag on a given pool.
   :Type: Integer
   :Valid Range: 1 sets flag, 0 unsets flag
   :Version: ``0.93`` and above

.. _nopgchange:

.. describe:: nopgchange

   :Description: Sets or unsets the ``NOPGCHANGE`` flag on a given pool.
   :Type: Integer
   :Valid Range: 1 sets flag, 0 unsets flag
   :Version: ``0.93`` and above

.. _nosizechange:

.. describe:: nosizechange

   :Description: Sets or unsets the ``NOSIZECHANGE`` flag on a given pool.
   :Type: Integer
   :Valid Range: 1 sets flag, 0 unsets flag
   :Version: ``0.93`` and above

.. _bulk:

.. describe:: bulk

   :Description: Sets or unsets the ``BULK`` flag on a given pool.
   :Type: Boolean
   :Valid Range: ``true``/``1`` sets flag, ``false``/``0`` unsets flag

.. _write_fadvise_dontneed:

.. describe:: write_fadvise_dontneed

   :Description: Sets or unsets the ``WRITE_FADVISE_DONTNEED`` flag on a given pool.
   :Type: Integer
   :Valid Range: ``1`` sets flag, ``0`` unsets flag

.. _noscrub:

.. describe:: noscrub

   :Description: Sets or unsets the ``NOSCRUB`` flag on a given pool.
   :Type: Integer
   :Valid Range: ``1`` sets flag, ``0`` unsets flag

.. _nodeep-scrub:

.. describe:: nodeep-scrub

   :Description: Sets or unsets the ``NODEEP_SCRUB`` flag on a given pool.
   :Type: Integer
   :Valid Range: ``1`` sets flag, ``0`` unsets flag

.. _target_max_bytes:

.. describe:: target_max_bytes
   
   :Description: Ceph will begin flushing or evicting objects when the
                 ``max_bytes`` threshold is triggered and the deprecated cache tier
		 functionality is in use.
   :Type: Integer
   :Example: ``1000000000000``  #1-TB

.. _target_max_objects:

.. describe:: target_max_objects
   
   :Description: Ceph will begin flushing or evicting objects when the
                 ``max_objects`` threshold is triggered and the deprecated cache tier
		 functionality is in use.
   :Type: Integer
   :Example: ``1000000`` #1M objects

.. _fast_read:

.. describe:: fast_read
   
   :Description: For erasure-coded pools, if this flag is turned ``on``, the
                 read request issues "sub reads" to all shards, and then waits
                 until it receives enough shards to decode before it serves 
                 the client. If *jerasure* or *isa* erasure plugins are in 
                 use, then after the first *K* replies have returned, the 
                 client's request is served immediately using the data decoded 
                 from these replies. This approach sacrifices resources in 
                 exchange for better performance. This flag is supported only 
                 for erasure-coded pools.
   :Type: Boolean 
   :Defaults: ``0``

.. _scrub_min_interval:

.. describe:: scrub_min_interval
   
   :Description: Sets the minimum interval (in seconds) between successive shallow (light) scrubs of the pool's PGs. If this pool attribute is unchanged from its default (``0``), the value of ``osd_scrub_min_interval`` from central config is used instead.

   :Type: Double
   :Default: ``0``

.. _scrub_max_interval:

.. describe:: scrub_max_interval
   
   :Description: Sets the maximum interval (in seconds) between successive shallow (light) scrubs of the pool's PGs. Affects the 'overdue' attribute appearing in scrub scheduler dumps. If unchanged from its default of ``0``, the value of ``osd_scrub_max_interval`` from central config is used instead.

   :Type: Double
   :Default: ``0``

.. _deep_scrub_interval:

.. describe:: deep_scrub_interval
   
   :Description: Sets the interval (in seconds) for successive pool deep scrubs of the pool's PGs. If unchanged from its default of ``0``, the value of ``osd_deep_scrub_interval`` from central config is used instead.

   :Type: Double
   :Default: ``0``

.. _recovery_priority:

.. describe:: recovery_priority
   
   :Description: Setting this value adjusts a pool's computed reservation priority. This value must be in the range ``-10`` to ``10``. Any pool assigned a negative value will be given a lower priority than any new pools, so users are directed to assign negative values to low-priority pools.

   :Type: Integer
   :Default: ``0``


.. _recovery_op_priority:

.. describe:: recovery_op_priority
   
   :Description: Sets the recovery operation priority for a specific pool's PGs. This overrides the general priority determined by :confval:`osd_recovery_op_priority`.

   :Type: Integer
   :Default: ``0``


Getting Pool Values
===================

To get the value for a given pool's key, run a command of the following form:

.. prompt:: bash $

   ceph osd pool get {pool-name} {key}


You may get values of the following keys:


``size``

:Description: See size_.

:Type: Integer


``min_size``

:Description: See min_size_.

:Type: Integer
:Version: ``0.54`` and above


``num_zones``

:Description: See num_zones_.

:Type: Integer


``replica``

:Description: See replica_.

:Type: Integer


``pg_num``

:Description: See pg_num_.

:Type: Integer


``pgp_num``

:Description: See pgp_num_.

:Type: Integer
:Valid Range: Equal to or less than ``pg_num``.


``crush_rule``

:Description: See crush_rule_.


``target_max_bytes``

:Description: See target_max_bytes_.

:Type: Integer


``target_max_objects``

:Description: See target_max_objects_.

:Type: Integer


``fast_read``

:Description: See fast_read_.

:Type: Boolean


``scrub_min_interval``

:Description: See scrub_min_interval_.

:Type: Double


``scrub_max_interval``

:Description: See scrub_max_interval_.

:Type: Double


``deep_scrub_interval``

:Description: See deep_scrub_interval_.

:Type: Double


``allow_ec_overwrites``

:Description: See allow_ec_overwrites_.

:Type: Boolean


``recovery_priority``

:Description: See recovery_priority_.

:Type: Integer


``recovery_op_priority``

:Description: See recovery_op_priority_.

:Type: Integer


Setting the Number of RADOS Object Replicas
===========================================

To set the number of data replicas to maintain for a given replicated pool, run a command of the
following form:

.. prompt:: bash $

   ceph osd pool set {poolname} size {num-replicas}

.. important:: The ``{num-replicas}`` argument includes the primary object
   itself.  For example, if you want there to be two replicas of the object in
   addition to the original object (for a total of three instances of the
   object) specify ``3`` by running the following command:

.. prompt:: bash $

   ceph osd pool set data size 3

You may independently run a command like the above for each desired pool. 

.. Note:: A PG might accept I/O in degraded mode with fewer than ``pool
   size`` replicas. To set a minimum number of replicas required for I/O, you
   should use the ``min_size`` setting.  For example, you might run the
   following command:

.. prompt:: bash $

   ceph osd pool set data min_size 2

This command ensures that no object in the data pool will receive I/O if it has
fewer than ``min_size`` (in this case, two) replicas.  Note that setting ``size``
to ``2`` or ``min_size`` to ``1`` in production risks data loss and should only
be done in certain emergency situations, and then only temporarily.


Getting the Number of Object Replicas
=====================================

To get the number of object replicas, run the following command:

.. prompt:: bash $

   ceph osd dump | grep 'replicated size'

Ceph will list pools and highlight the ``replicated size`` attribute.  By
default, Ceph maintains three replicas or copies, for a size of ``3``).

Managing pools that are flagged with ``--bulk``
===============================================
See :ref:`managing_bulk_flagged_pools`.

.. _setting_values_for_a_stretch_pool:

Setting values for an individual stretch pool
=============================================
To set values for an individual stretch pool, run a command of the following
form:

.. prompt:: bash $

   ceph osd pool stretch set {pool-name} {peering_crush_bucket_count} \
       {peering_crush_bucket_target} {peering_crush_bucket_barrier} \
       {crush_rule} {size} {min_size}

or, giving the replicas in each zone in place of ``{size}``:

.. prompt:: bash $

   ceph osd pool stretch set {pool-name} {peering_crush_bucket_count} \
       {peering_crush_bucket_target} {peering_crush_bucket_barrier} \
       {crush_rule} --min_size {min_size} --replica {replica}

This command configures an individual stretch pool, which is an alternative to
stretch mode. It fails while stretch mode is enabled, and stretch mode cannot be
enabled while such a pool exists. See :ref:`individual_stretch_pools`.
For a pool over two zones, we recommend ``num_zones`` instead. In this release
``num_zones`` is 1 or 2, so a replicated pool over three or more zones still
needs this command.

.. note::

   This command is only supported for replicated pools. For EC (erasure-coded)
   pools, use ``ceph osd pool set {pool-name} num_zones 2`` instead, which
   works for both replicated and EC pools. For EC pools spread over three or
   more zones by hand, see :ref:`ec_pools_spread_across_zones`.

Here are the breakdowns of the arguments:

.. describe:: {pool-name}

   The name of the pool. It must be an existing replicated pool: this command
   doesn't create a new pool, and it refuses erasure-coded pools.

   :Type: String
   :Required: Yes.

.. describe:: {peering_crush_bucket_count}

   This value is used along with ``peering_crush_bucket_barrier`` to determine whether the set of
   OSDs in the chosen acting set can peer with each other, based on the number of distinct
   buckets there are in the acting set.

   :Type: Integer
   :Required: Yes.

.. describe:: {peering_crush_bucket_target}
   
   This value is used along with ``peering_crush_bucket_barrier`` and ``size`` to calculate
   the value ``bucket_max`` which limits the number of OSDs in the same bucket chosen
   to be in the acting set of a PG.
   
   :Type: Integer
   :Required: Yes.

.. describe:: {peering_crush_bucket_barrier}
      
   The type of CRUSH bucket the pool's PGs are spread among, e.g., ``rack``, ``row``, or ``datacenter``.

   :Type: String
   :Required: Yes.

.. describe:: {crush_rule}
      
   The CRUSH rule to use for the pool. It must be a ``replicated`` rule. The
   pool's previous rule is deleted if no other pool uses it, unless it is the
   default replicated rule.

   :Type: String
   :Required: Yes.

.. describe:: {size}
         
   The number of replicas for RADOS objects (and thus PGs) in the pool.
   
   :Type: Integer
   :Required: Yes, unless ``--replica`` is given.

.. describe:: {--replica}

   The number of replicas in each zone, in place of ``{size}``: the pool's
   ``size`` is the number of zones that the CRUSH rule spans times ``replica``.

   :Type: Integer
   :Required: No.

.. describe:: {min_size}
            
   The minimum number of replicas that must be active for I/O operations to be
   serviced, counted over all zones, from 1 to ``{size}``, as in earlier
   releases.

   :Type: Integer
   :Required: Yes.

Unsetting values for an individual stretch pool
===============================================
To move the pool back to non-stretch, run a command of the following form:

.. prompt:: bash $

   ceph osd pool stretch unset {pool-name} {crush_rule} {size} {min_size}

``--replica {replica}`` can be given in place of ``{size}``, with
``--min_size {min_size}``. This command fails while stretch mode is enabled.

.. note::

   For an EC (erasure-coded) pool with ``num_zones`` greater than 1, use
   ``ceph osd pool set {pool-name} num_zones 1`` instead (see
   :ref:`reducing_num_zones`). This command accepts
   an EC pool only to clear stretch values that an older release gave it, with
   ``{size}`` K+M and ``{min_size}`` from K to K+M.

Here are the breakdowns of the arguments:

.. describe:: {pool-name}

   The name of the pool. It must be an existing pool that is stretched,
   i.e., set with the command `ceph osd pool stretch set`.

   :Type: String
   :Required: Yes.

.. describe:: {crush_rule}
      
   The crush rule to use after the stretch values are unset. The type of pool
   must match the type of crush_rule (replicated or erasure). The pool's
   previous rule is deleted if no other pool uses it, unless it is the default
   replicated rule.

   :Type: String
   :Required: Yes.

.. describe:: {size}
         
   The number of replicas for objects after the stretch values are unset. For
   an erasure-coded pool that an older release gave stretch values, this must be
   ``k+m``, and ``min_size`` must be between ``k`` and ``k+m``.
   
   :Type: Integer
   :Required: Yes, unless ``--replica`` is given.

.. describe:: {min_size}
            
   The minimum number of replicas required for I/O after the stretch values are
   unset.

   :Type: Integer
   :Required: Yes.

Showing the stretch values of a pool
====================================
To show the stretch values of an individual stretch pool or of a pool with two
zones, run a command of the following form:

.. prompt:: bash $

   ceph osd pool stretch show {pool-name}

Here are the breakdowns of the argument:

.. describe:: {pool-name}

   The name of the pool. It must be an existing pool that has stretch values:
   an individual stretch pool or a pool with two zones.

   :Type: String
   :Required: Yes.

.. _Bloom Filter: https://en.wikipedia.org/wiki/Bloom_filter
.. _Erasure Coding with Overwrites: ../erasure-code#erasure-coding-with-overwrites
.. _Block Device Commands: ../../../rbd/rados-rbd-cmds/#create-a-block-device-pool
.. _pgcalc: ../pgcalc

