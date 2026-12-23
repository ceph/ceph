.. _ecpool:

.. _erasure-code:

================================
 Setting Up Erasure-Coded Pools
================================

.. meta::
   :description: Choose k and m, create an erasure-coded pool from a profile, allow overwrites so that RBD and CephFS can use it, and enable FastEC optimizations.
   :ceph-page-type: procedure

By default, Ceph :term:`pools <Pools>` are replicated: every object is copied
to several storage devices (see :ref:`rados_pools`). An `erasure-coded
<https://en.wikipedia.org/wiki/Erasure_code>`_ pool instead splits each object
into *data chunks* and computes *coding chunks* (elsewhere called data blocks
and parity blocks), and rebuilds the chunks lost when a storage device fails or
its data is corrupted. At scale, erasure coding saves space relative to
replication. This page is for administrators who set up erasure-coded pools
for :term:`RGW`, :term:`RBD` or :term:`CephFS`.

Prerequisites
-------------

- A host with the ``ceph``, ``rados`` and ``rbd`` commands, which the
  ``ceph-common`` package supplies, and an administrative
  :term:`keyring <Keyring>`. See :ref:`cephadm-client-setup`.
- At least *k+m* :term:`CRUSH` failure domains for most profiles, which in
  most cases means hosts or racks. A profile that sets
  ``crush-osds-per-failure-domain`` above 1 places up to that many chunks in
  each failure domain, so it can use fewer (see :ref:`rados-crush-msr-rules`).
  There are operational advantages to planning profiles and cluster
  topology so that there are at least *k+m+1* failure domains.
- For the default profile (*k=2*, *m=2*, failure domain ``host``), four hosts
  that hold :term:`OSDs <Ceph OSD>`.

Creating a sample erasure-coded pool
------------------------------------

A pool that names no profile takes *k=2*, *m=2* and failure domain ``host``
from the ``default`` profile (see :ref:`erasure-code-profile-lifecycle`), so it
needs four hosts to place every chunk. A profile with *k=2* and *m=1* is similar
to `RAID 5 <https://en.wikipedia.org/wiki/Standard_RAID_levels#RAID_5>`_ and
needs only three hosts, but *m=1* is discouraged (see `Erasure-coded pool
overhead`_).

#. Create the pool:

   .. prompt:: bash #

      ceph osd pool create pool1701 erasure

   The command prints ``pool 'pool1701' created``.

#. Write an object named ``NYAN`` to the pool:

   .. prompt:: bash #

      echo ABCDEFGHI | rados --pool pool1701 put NYAN -

   The command prints nothing on success.

#. Read the object back:

   .. prompt:: bash #

      rados --pool pool1701 get NYAN -

   The command prints ``ABCDEFGHI``.

Erasure-coded pool overhead
---------------------------

The overhead factor (space amplification) of an erasure-coded pool is
``(k+m) / k``. For a ``4+2`` profile, the overhead is thus 1.5, which means
that 1.5 GiB of underlying storage is used to store 1 GiB of user data. With
the default replication of ``size=3``, the space amplification factor is
``3.0``. Erasure coding saves this space at a significant cost in performance,
especially when using HDDs and when performing cluster recovery or backfill.

Choose *k* and *m* with the following table:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Choice
     - Effect
   * - ``m=1``
     - Expect data loss when component failures overlap. Ceph sets the
       ``min_size`` of a new pool with ``m=1`` to *k*, so writes continue
       with no redundancy while one OSD is down; with ``min_size`` *k+1*,
       expect data unavailability during maintenance instead. Profiles with
       ``m=1`` are strongly discouraged for production data.
   * - ``m=2``
     - Survives the overlapping loss of two OSDs without data loss. The
       ``default`` profile uses ``m=2``.
   * - ``m`` > 2
     - For deployments that must remain active and avoid data loss when
       larger numbers of overlapping component failures must be survived.
       Such profiles might result in lower space efficiency and lessened
       performance, especially during backfill and recovery.
   * - ``k`` up to 4 and ``m`` up to 2
     - We recommend that you do not choose a profile with ``k`` > 4 or
       ``m`` > 2 unless and until you fully understand the ramifications,
       including the number of failure domains your cluster topology
       presents.
   * - ``k`` > 4
     - As ``k`` increases above 4, the incremental space amplification gain
       experiences diminishing returns, but without optimizations the
       performance impact grows proportionally.
   * - ``k`` > 8
     - Discouraged in most cases.
   * - Not certain which profile to use
     - Select ``4+2`` or ``6+3``. Either gives double the usable space of
       replication with ``size=3``, with a relatively tolerable impact on
       write and recovery performance.
   * - Optimizations enabled
     - A higher ``k`` costs only a very slight reduction in performance, and
       for block and file workloads a value of ``m`` no larger than 3 is
       recommended. See :ref:`rados_ops_erasure_coding_optimizations`.

.. note:: CephFS and RGW deployments with a significant proportion of very
   small user files or objects might want to plan carefully, because
   erasure-coded data pools can result in considerable additional space
   amplification. Both
   CephFS and RGW support multiple data pools with different media,
   performance, and data protection strategies, which can enable efficient
   and effective deployments. An RGW deployment might, for example, provision
   a modest complement of TLC SSDs used by replicated index and default
   bucket data pools, and a larger complement of erasure-coded QLC SSDs or
   HDDs to which larger and colder objects are directed via storage class,
   placement target, or Lua scripting.

.. list-table:: Erasure coding overhead
   :widths: 4 4 4 4 4 4 4 4 4 4 4 4
   :header-rows: 1
   :stub-columns: 1

   * -
     - m=1
     - m=2
     - m=3
     - m=4
     - m=5
     - m=6
     - m=7
     - m=8
     - m=9
     - m=10
     - m=11
   * - k=1
     - 2.00
     - 3.00
     - 4.00
     - 5.00
     - 6.00
     - 7.00
     - 8.00
     - 9.00
     - 10.00
     - 11.00
     - 12.00
   * - k=2
     - 1.50
     - 2.00
     - 2.50
     - 3.00
     - 3.50
     - 4.00
     - 4.50
     - 5.00
     - 5.50
     - 6.00
     - 6.50
   * - k=3
     - 1.33
     - 1.67
     - 2.00
     - 2.33
     - 2.67
     - 3.00
     - 3.33
     - 3.67
     - 4.00
     - 4.33
     - 4.67
   * - k=4
     - 1.25
     - 1.50
     - 1.75
     - 2.00
     - 2.25
     - 2.50
     - 2.75
     - 3.00
     - 3.25
     - 3.50
     - 3.75
   * - k=5
     - 1.20
     - 1.40
     - 1.60
     - 1.80
     - 2.00
     - 2.20
     - 2.40
     - 2.60
     - 2.80
     - 3.00
     - 3.20
   * - k=6
     - 1.17
     - 1.33
     - 1.50
     - 1.67
     - 1.83
     - 2.00
     - 2.17
     - 2.33
     - 2.50
     - 2.67
     - 2.83
   * - k=7
     - 1.14
     - 1.29
     - 1.43
     - 1.57
     - 1.71
     - 1.86
     - 2.00
     - 2.14
     - 2.29
     - 2.43
     - 2.57
   * - k=8
     - 1.13
     - 1.25
     - 1.38
     - 1.50
     - 1.63
     - 1.75
     - 1.88
     - 2.00
     - 2.13
     - 2.25
     - 2.38
   * - k=9
     - 1.11
     - 1.22
     - 1.33
     - 1.44
     - 1.56
     - 1.67
     - 1.78
     - 1.89
     - 2.00
     - 2.11
     - 2.22
   * - k=10
     - 1.10
     - 1.20
     - 1.30
     - 1.40
     - 1.50
     - 1.60
     - 1.70
     - 1.80
     - 1.90
     - 2.00
     - 2.10
   * - k=11
     - 1.09
     - 1.18
     - 1.27
     - 1.36
     - 1.45
     - 1.55
     - 1.64
     - 1.73
     - 1.82
     - 1.91
     - 2.00
   * - k=12
     - 1.08
     - 1.17
     - 1.25
     - 1.33
     - 1.42
     - 1.50
     - 1.58
     - 1.67
     - 1.75
     - 1.83
     - 1.92
   * - k=20
     - 1.05
     - 1.10
     - 1.15
     - 1.20
     - 1.25
     - 1.30
     - 1.35
     - 1.40
     - 1.45
     - 1.50
     - 1.55

Erasure-code profiles
---------------------

To display the default profile, run the following command:

.. prompt:: bash #

   ceph osd erasure-code-profile get default

The command prints the following:

.. code-block:: none

   crush-device-class=
   crush-failure-domain=host
   crush-root=default
   crush-zone-failure-domain=datacenter
   k=2
   m=2
   plugin=isa
   technique=reed_sol_van

The ``crush-*`` keys set where erasure-coded pools that name no profile are
placed (see :ref:`pool-creation-defaults`). On a new Tentacle or Umbrella
cluster, the command prints only the ``k``, ``m``, ``plugin`` and
``technique`` lines, and pools that name no profile are placed under the
root ``default`` with failure domain ``host``.

The default profile can sustain the overlapping loss of two OSDs without
losing data, as a replicated pool of size three can, but it requires only 2 TB
of raw capacity to store 1 TB, instead of 3 TB.

The profile of a pool cannot be changed after the pool is created. To use
another profile, you must create a new pool with that profile and move all
objects from the old pool to the new pool. The one exception is the failure
domain (see `Changing the Failure Domain of an Existing Pool`_).

Before you create a pool, choose *k*, *m* and *crush-failure-domain*. They are
the most important parameters of the profile, because they define the storage
overhead and the data durability. If you will enable optimizations, also choose
``stripe_unit`` (see :ref:`rados_ops_erasure_coding_optimizations`).

The following example creates a profile that sustains the loss of two racks
with a storage overhead of 67%. The profile needs five racks that hold OSDs in
the CRUSH map. A cluster without racks can use ``crush-failure-domain=host``
with five hosts instead.

#. Create the profile:

   .. prompt:: bash #

      ceph osd erasure-code-profile set profile1701 \
          k=3 \
          m=2 \
          crush-failure-domain=rack

   The command prints nothing on success.

#. Create a pool that uses the profile:

   .. prompt:: bash #

      ceph osd pool create pool1702 erasure profile1701

   The command prints ``pool 'pool1702' created``.

#. Write an object named ``NYAN`` to the pool:

   .. prompt:: bash #

      echo ABCDEFGHI | rados --pool pool1702 put NYAN -

   The command prints nothing on success.

#. Read the object back:

   .. prompt:: bash #

      rados --pool pool1702 get NYAN -

   The command prints ``ABCDEFGHI``.

The *NYAN* object is divided into three data chunks (*K=3*), and two coding
chunks are created (*M=2*). The value of *M* defines how many OSDs can be lost
simultaneously without losing any data. The *crush-failure-domain=rack* setting
creates a CRUSH rule that ensures that no two chunks are stored in the same
rack.

.. ditaa::
                            +-------------------+
                       name |       NYAN        |
                            +-------------------+
                    content |     ABCDEFGHI     |
                            +--------+----------+
                                     |
                                     |
                                     v
                              +------+------+
              +---------------+ encode(3,2) +-----------+
              |               +--+--+---+---+           |
              |                  |  |   |               |
              |          +-------+  |   +-----+         |
              |          |          |         |         |
           +--v---+   +--v---+   +--v---+  +--v---+  +--v---+
     name  | NYAN |   | NYAN |   | NYAN |  | NYAN |  | NYAN |
           +------+   +------+   +------+  +------+  +------+
    shard  |  1   |   |  2   |   |  3   |  |  4   |  |  5   |
           +------+   +------+   +------+  +------+  +------+
  content  | ABC  |   | DEF  |   | GHI  |  | YXY  |  | QGC  |
           +--+---+   +--+---+   +--+---+  +--+---+  +--+---+
              |          |          |         |         |
              |          |          v         |         |
              |          |       +--+---+     |         |
              |          |       | OSD1 |     |         |
              |          |       +------+     |         |
              |          |                    |         |
              |          |       +------+     |         |
              |          +------>| OSD2 |     |         |
              |                  +------+     |         |
              |                               |         |
              |                  +------+     |         |
              |                  | OSD3 |<----+         |
              |                  +------+               |
              |                                         |
              |                  +------+               |
              |                  | OSD4 |<--------------+
              |                  +------+
              |
              |                  +------+
              +----------------->| OSD5 |
                                 +------+

See :ref:`erasure-code-profiles` for every profile key and for how profiles
are created and deleted.

Changing the Failure Domain of an Existing Pool
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

You can change the *crush-failure-domain* of a pool without creating a new
pool, by giving the pool a new CRUSH rule. Make sure that the new rule is
identical to the old rule in every way except the failure domain. To make
the rule, create a profile that differs from the pool's profile only in
*crush-failure-domain*, then run ``ceph osd crush rule create-erasure`` with
the new rule name and that profile (see :ref:`rados-crush-map`). A rule made
with ``ceph osd crush rule create-replicated``, as in :ref:`device_classes`,
is refused for an erasure-coded pool.

.. warning:: Changing the CRUSH rule of a pool remaps the pool's placement
   groups and moves the pool's data to the devices that the new rule selects.

To give the pool the new rule, run a command of the following form:

.. prompt:: bash #

   ceph osd pool set pool1702 crush_rule rule1701

The command prints ``set pool <id> crush_rule to rule1701``, where ``<id>`` is
the ID of the pool.

After the change, ``ceph osd pool ls detail`` still shows the profile that the
pool was created with (after ``erasure profile``), and that profile names the
old *crush-failure-domain*. The CRUSH rule in effect is the new one, because the
*crush-failure-domain* of a profile is used only when the pool is created.

.. _rados_ops_erasure_coding_overwrites:

Erasure Coding with Overwrites
------------------------------

By default, erasure-coded pools work only with operations that perform full
RADOS object writes, for example, RGW. Appends that are aligned to the pool's
stripe width also work.

Partial writes to an erasure-coded pool can be enabled with a per-pool
setting. This lets RBD, CephFS, and librados store data in an erasure-coded
pool.

.. note:: ``allow_ec_overwrites`` cannot be disabled once it is enabled.

To allow overwrites on a pool, run a command of the following form:

.. prompt:: bash #

   ceph osd pool set pool1702 allow_ec_overwrites true

The command prints ``set pool <id> allow_ec_overwrites to true``, where
``<id>`` is the ID of the pool.

Erasure-coded overwrites rely on the checksums of the object store, which deep
scrubs use to detect bitrot and other corruption. All OSDs of the pool must
therefore use BlueStore or, with Crimson OSDs, SeaStore.

There is no downside to enabling EC overwrites, so it is best practice to
routinely do so.

RBD and CephFS are not fully supported in erasure-coded pools. Instead,
you must instruct them and their clients to store their data in an EC
pool and their metadata in a replicated pool. For RBD, this means using the
erasure-coded pool as the ``--data-pool`` during image creation:

.. prompt:: bash #

   rbd create --size 1G --data-pool pool1702 rbd1701/image1701

Here ``rbd1701`` is an existing replicated pool, initialized for RBD, that
holds the image's metadata. The command prints nothing on success.

CephFS refuses an erasure-coded pool as a metadata pool. It also refuses an
erasure-coded data pool that does not allow overwrites, unless the pool has a
writeback cache tier, which is deprecated. As the default data pool of a file
system, an erasure-coded pool needs ``--force`` and is discouraged. Instead,
add the erasure-coded pool to a file system as another data pool, and direct
directories to it with file layouts (see :ref:`file-layouts`).
``ceph fs add_data_pool`` also refuses a pool that has another application,
such as ``rbd``, enabled, so give CephFS an erasure-coded pool of its own. To
add such a pool, here ``pool1703``, to the existing file system ``fs1701``,
run a command of the following form:

.. prompt:: bash #

   ceph fs add_data_pool fs1701 pool1703

The command prints ``added data pool <id> to fsmap``, where ``<id>`` is the ID
of the pool. See :ref:`create-fs`.

.. _rados_ops_erasure_coding_optimizations:

Erasure Coding Optimizations
----------------------------

Since Tentacle, an erasure-coded pool may have optimizations enabled
with a per-pool setting. These optimizations, known collectively as
*FastEC*, add support for partial reads and partial writes: small
reads are served directly from the relevant shards, and small writes
no longer require reading and rewriting the full stripe. This improves
performance for smaller I/Os and eliminates padding, significantly
reducing space amplification and wasted capacity.

The optimizations will make an erasure code pool more suitable for use
with RBD or CephFS. For RGW workloads that have large objects that are read and
written sequentially there will be little benefit from these optimizations; but
RGW workloads with lots of very small objects or small random access reads will
see performance and capacity benefits.

Optimizations cannot be enabled unless all the Monitors and OSDs have been
upgraded to Tentacle or later. Optimizations can be enabled and used without
upgrading gateways and clients.

The per-pool setting is the ``allow_ec_optimizations`` flag. To enable it,
run a command of the following form:

.. warning:: Once the flag has been enabled for a pool it cannot be disabled
   because it changes how new data is stored.

.. prompt:: bash #

   ceph osd pool set pool1702 allow_ec_optimizations true

The command prints ``set pool <id> allow_ec_optimizations to true``, where
``<id>`` is the ID of the pool.

This flag may be enabled for existing pools, and can be configured
to default for new pools using the central configuration option
:confval:`osd_pool_default_flag_ec_optimizations`. A new pool whose profile
cannot be optimized is left unoptimized, without an error.

Neither ``allow_ec_optimizations`` nor
:confval:`osd_pool_default_flag_ec_optimizations` enables
``allow_ec_overwrites``. Enable ``allow_ec_overwrites`` on each erasure-coded
pool that RBD or CephFS will use, or to which librados clients will write
parts of objects, as described in :ref:`rados_ops_erasure_coding_overwrites`.

Optimizations are currently only supported with the ISA-L plugin and with
the Jerasure plugin when using the ``reed_sol_van`` technique (these are
the current and previous default plugins and the most widely used
technique). Prefer ISA-L for new pools: it is the default plugin for
pools created on Tentacle or later, and the Jerasure library is no
longer maintained. Attempting to set the flag for a pool using an
unsupported combination of plugin and technique, such as CLAY, LRC, or
SHEC, is blocked with an error message.

The default stripe unit is 4K which works well for standard EC pools.
In Tentacle, ``osd_pool_erasure_code_stripe_unit`` defaults to 4K. From
Umbrella, it defaults to 0, which gives a new pool a 16K
stripe unit when ``osd_pool_default_flag_ec_optimizations`` is set and the
pool's plugin supports optimizations, and 4K otherwise.

A pool over two zones (``num_zones`` 2) is always optimized. Its stripe unit
is 16K unless :confval:`osd_pool_erasure_code_stripe_unit` is set or its
profile sets ``stripe_unit``. Tentacle and Umbrella do not have
``num_zones``.

The stripe unit must be a multiple of 4 KiB for optimizations to be
enabled; enabling the flag on a pool with any other stripe unit is
rejected.

For the majority of I/O workloads it is recommended to increase the stripe
unit to at least 16K when using optimizations. Performance testing
shows that 16K is the best choice for general purpose I/O workloads. Increasing
this value will significantly improve small read performance but will slightly
reduce the performance of small sequential writes. For I/O workloads that are
predominately reads, larger values up to 256KB will further improve read
performance but will further reduce the performance of small sequential writes.
Values larger than 256KB are unlikely to have any performance benefit. The
stripe unit is a pool create-time option that can be set in the erasure code
profile or by setting the central configuration option
:confval:`osd_pool_erasure_code_stripe_unit`. The stripe unit cannot be changed
after the pool has been created, so if enabling optimizations for an existing
pool you will not get the full benefit of the optimizations.

Without optimizations enabled, the choice of ``k+m`` in the erasure code profile
affects performance. The higher the values of ``k`` and ``m`` the lower the
performance will be. With optimizations enabled there is only a very slight
reduction in performance as ``k`` increases so this makes using a higher value
of ``k`` more viable. Increasing ``m`` still impacts write performance,
especially for small writes, so for block and file workloads a value of ``m``
no larger than 3 is recommended.

Erasure-coded pools and cache tiering
-------------------------------------

.. note:: Cache tiering was deprecated in Reef.  We strongly advise not deploying new cache tiers, and working to remove them from existing deployments.

Erasure-coded pools require more resources than replicated pools and
lack some of the functionality supported by replicated pools (for example, omap
is not supported by default). To overcome these limitations, one can set up a
`cache tier <../cache-tiering>`_ before setting up the erasure-coded pool.

For example, if the pool *hot-storage* is made of fast storage, the following commands
will place the *hot-storage* pool as a tier of *ecpool* in *writeback*
mode:

.. prompt:: bash $

   ceph osd tier add ecpool hot-storage
   ceph osd tier cache-mode hot-storage writeback
   ceph osd tier set-overlay ecpool hot-storage

The result is that every write and read to the *ecpool* actually uses
the *hot-storage* pool and benefits from its flexibility and speed.

More information can be found in the `cache tiering
<../cache-tiering>`_ documentation. Note, however, that cache tiering
is deprecated and may be removed completely in a future release.

Erasure-coded pool recovery
---------------------------
If an erasure-coded pool loses any data shards, it must recover them from others.
This recovery involves reading from the remaining shards, reconstructing the data, and
writing new shards.

Erasure-coded pools can recover as long as there are at least *K* shards
available. With fewer than *K* shards, data is lost.

We recommend that ``min_size`` be ``K+1`` or greater to prevent loss of writes
and loss of data. Ceph sets ``min_size`` of a new erasure-coded pool to *k+1*,
or to *k* when *m* is 1.

Glossary
--------

*chunk*
   When the encoding function is called, it returns chunks of the same size as
   each other. There are two kinds of chunks: (1) *data chunks*, which can be
   concatenated to reconstruct the original object, and (2) *coding chunks*,
   which can be used to rebuild a lost chunk.

*forward error correction code*
   Another name for an erasure code. The first forward error correction code
   was developed in 1950 by Richard Hamming at Bell Laboratories.

*K*
   The number of data chunks into which an object is divided. For example, if
   *K* = 2, then a 10KB object is divided into two chunks of 5KB each.

*M*
   The number of coding chunks computed by the encoding function. *M* is equal
   to the number of OSDs that can be missing from the cluster without the
   cluster suffering data loss. For example, if there are two coding chunks,
   then two OSDs can be missing without data loss.

Table of contents
-----------------

.. toctree::
    :maxdepth: 1

    erasure-code-profile
    erasure-code-jerasure
    erasure-code-isa
    erasure-code-lrc
    erasure-code-shec
    erasure-code-clay

Verification
------------

- Check the profile of the pool:

  .. prompt:: bash #

     ceph osd pool get pool1702 erasure_code_profile

  The command prints ``erasure_code_profile: profile1701``.

- If you changed the failure domain, check the CRUSH rule of the pool:

  .. prompt:: bash #

     ceph osd pool get pool1702 crush_rule

  The command prints ``crush_rule: rule1701``.

- Check the ``min_size`` of the pool:

  .. prompt:: bash #

     ceph osd pool get pool1702 min_size

  The command prints ``min_size: 4``.

- Check that the pool allows overwrites:

  .. prompt:: bash #

     ceph osd pool get pool1702 allow_ec_overwrites

  The command prints ``allow_ec_overwrites: true``.

- If you enabled optimizations, check that they are enabled:

  .. prompt:: bash #

     ceph osd pool get pool1702 allow_ec_optimizations

  The command prints ``allow_ec_optimizations: true``.

Troubleshooting
---------------

- **"pool 'pool1702' already exists" from "ceph osd pool create".** A pool of
  that name exists. The command returns success but creates nothing, and the
  existing pool keeps the profile that it was created with. Create the pool
  under another name.
- **"contains an invalid failure-domain" from "ceph osd erasure-code-profile
  set".** The CRUSH map has no bucket type of the name given in
  ``crush-failure-domain``, usually because the type is mistyped. Set the
  profile again with a bucket type that the CRUSH map has, such as ``host``
  or ``rack``.
- **"will not override erasure code profile profile1701" from "ceph osd
  erasure-code-profile set".** A pool uses the profile, and the new values
  differ from the stored ones. Tentacle and Umbrella print this message for
  any existing profile whose new values differ, whether or not a pool uses it.
  Changing the profile of a pool in use can corrupt the pool's data. Set the
  new values under another profile name and create a new pool with it.
- **"ec overwrites cannot be disabled once enabled".** ``allow_ec_overwrites``
  stays enabled for the life of the pool. Leave it enabled: there is no
  downside to it.
- **"All OSDs must be upgraded to tentacle or later before setting
  allow_ec_optimizations".** The cluster's minimum OSD release is older than
  Tentacle. Upgrade every Monitor and OSD to Tentacle or later, then run
  ``ceph osd require-osd-release tentacle``.
- **"ec optimizations not currently supported for pool profile."** The pool's
  profile uses a plugin or technique without optimizations, such as CLAY, LRC
  or SHEC. Optimizations need the ISA-L plugin, or the Jerasure plugin with
  the ``reed_sol_van`` technique. Because a pool's profile cannot be changed,
  create a new pool with such a profile.
- **"stripe_unit must be divisible by 4096 to enable ec optimizations".** The
  stripe unit of the pool is not a multiple of 4 KiB. The stripe unit cannot
  be changed after the pool is created: create a new pool whose stripe unit
  is a multiple of 4 KiB.
- **"allow_ec_optimizations cannot be disabled once enabled".**
  Optimizations stay enabled for the life of the pool, because they change
  how new data is stored.
- **"is an erasure-coded pool, with no overwrite support" from "ceph fs new"
  or "ceph fs add_data_pool".** The pool does not allow overwrites. Run
  ``ceph osd pool set pool1703 allow_ec_overwrites true``, then run the
  ``ceph fs`` command again.
- **"pool(s) do not have an application enabled" (POOL_APP_NOT_ENABLED).** No
  application is enabled on the new pool. Run ``ceph osd pool application
  enable <pool-name> <app-name>``, where ``<app-name>`` is ``cephfs``,
  ``rbd``, ``rgw``, or a free-form name for a custom application. See
  :ref:`associate-pool-to-application`.
- **Placement groups of the new pool stay undersized, or peered without
  serving client I/O.** The cluster has fewer failure domains of the
  profile's type than *k+m*, so CRUSH cannot place every chunk in a failure
  domain of its own. Add failure domains, or create the pool with a profile
  whose *k+m* fits the cluster. See :doc:`pg-states`.

Next Steps
----------

- Create an RBD image that stores its data in the pool. See
  :ref:`rbd-create-image`.
- Direct CephFS directories to the pool with file layouts. See
  :ref:`file-layouts`.
- Enable an application on a pool that no file system uses.
  ``ceph fs add_data_pool`` enables the ``cephfs`` application itself. See
  :ref:`associate-pool-to-application`.

Additional Resources
--------------------

- :ref:`erasure-code-profiles`
- :doc:`/architecture/erasure-coding`
- :ref:`rados_pools`
- :ref:`pgcalc`
- :ref:`fdcalc`
- :ref:`stretch_mode`
- `How durability varies across erasure-code profiles (Cephalocon
  presentation) <https://www.youtube.com/watch?v=0y8WMu-hMBQ>`_
