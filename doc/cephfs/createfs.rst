.. _create-fs:

=========================
Create a Ceph file system
=========================

Creating pools
==============

A Ceph file system requires at least two RADOS pools, one for data and one for metadata.
There are important considerations when planning these pools:

- We recommend configuring *at least* 3 replicas for the metadata pool,
  as data loss in this pool can render the entire file system inaccessible.
  Configuring 4 would not be extreme, especially since the metadata pool's
  capacity requirements are quite modest.
- We recommend the fastest feasible low-latency storage devices (NVMe, Optane,
  or at the very least SAS/SATA SSD) for the metadata pool, as this will
  directly affect the latency of client file system operations.
- We strongly suggest that the CephFS metadata pool be provisioned on dedicated
  SSD / NVMe OSDs. This ensures that high client workload does not adversely
  impact metadata operations. See :ref:`device_classes` to configure pools this
  way.
- The data pool used to create the file system is the "default" data pool and
  the location for storing all inode backtrace information, which is used for hard link
  management and disaster recovery. For this reason, all CephFS inodes
  have at least one RADOS object in the default data pool. If erasure-coded
  pools are planned for file system data, it is best to configure the default as
  a replicated pool to improve small-object write and
  read performance when updating backtraces. Using an erasure-coded pool as the
  default data pool is a tech preview feature; see :ref:`cephfs-ec-metadata-pools`.
  Separately, another erasure-coded data pool can be added (see also :ref:`ecpool`)
  that can be used on an entire hierarchy of directories and files
  (see also :ref:`file-layouts`).
- For the same reason, even if you are not using erasure coding
  and plan to store all or most of your files on HDDs,
  it is recommended to set the default data pool to an SSD pool
  and set a file layout for top-level directories to an HDD pool.
  This gives you the option to move small files and inode objects completely off HDDs
  in the future using file layouts, without having to re-create the pool from scratch.
  That reduces scrub and recovery times when you have many small files,
  as those operations cause at least one HDD seek per RADOS object.
  This optimization cannot be retrofitted in place when deploying a CephFS
  file system with an HDD default data pool,
  and the default data pool cannot be subsequently removed without creating
  an entirely new CephFS filesystem and migrating all files.
  This strategy requires only modest capacity in the SSD default data pool
  when subdirectories are aligned with an HDD data pool,
  but accelerates various operations and sets your file system up for
  future flexibility.

Refer to :doc:`/rados/operations/pools` to learn more about managing pools.  For
example, to create two pools with default settings for use with a file system, you
might run the following commands:

.. code:: bash

    $ ceph osd pool create cephfs_data
    $ ceph osd pool create cephfs_metadata

The metadata pool will typically hold at most a few gigabytes of data. For
this reason, a smaller PG count is usually recommended. 64 or 128 is commonly
used in practice for large clusters.

.. note:: The names of the file systems, metadata pools, and data pools can
          only have characters in the set [a-zA-Z0-9\_-.].

Creating a file system
======================

Once the pools are created, you may enable the file system using the ``fs new`` command:

.. code:: bash

    $ ceph fs new <fs_name> <metadata> <data> [--force] [--allow-dangerous-metadata-overlay] [<fscid:int>] [--recover] [--yes-i-really-really-mean-it] [<set>...]

This command creates a new file system with specified metadata and data pool.
The specified data pool is the default data pool and cannot be changed once set.
Each file system has its own set of MDS daemons assigned to ranks so ensure that
you have sufficient standby daemons available to accommodate the new file system.

The ``--yes-i-really-really-mean-it`` option is used to achieve any of the
following:

- To set an erasure-coded pool as the metadata pool together with an
  erasure-coded default data pool (tech preview, see
  :ref:`cephfs-ec-metadata-pools`), or to set an erasure-coded pool as the
  default data pool with a replicated metadata pool. This confirms the
  erasure-coded pools without turning off any other checks. If the metadata
  pool is erasure-coded and the default data pool is not, the command fails
  whatever flags are passed.
- To confirm some ``fs set`` commands given with the ``set`` option.

The ``--force`` option is used to achieve any of the following:

- To set an erasure-coded pool as the default data pool when the metadata pool
  is replicated (kept for backwards compatibility; prefer
  ``--yes-i-really-really-mean-it``).
- To set non-empty pool (pool already contains some objects) for the metadata pool.
- To create a file system with a specific file system's ID (fscid).
  The --force option is required with --fscid option.

.. warning:: ``--force`` turns off all of the checks above together. It also
   turns off the checks that the metadata pool and the data pool are not
   already in use by another file system or by another application (for
   example, ``rbd``). Check the pool names carefully when you use ``--force``.

The ``--allow-dangerous-metadata-overlay`` option permits the reuse metadata and
data pools if it is already in-use. This should only be done in emergencies and
after careful reading of the documentation.

If the ``--fscid`` option is provided then this creates a file system with a
specific fscid. This can be used when an application expects the file system's ID
to be stable after it has been recovered, e.g., after Monitor databases are
lost and rebuilt. Consequently, file system IDs don't always keep increasing
with newer file systems.

The ``--recover`` option sets the state of file system's rank 0 to existing but
failed. So when a MDS daemon eventually picks up rank 0, the daemon reads the
existing in-RADOS metadata and doesn't overwrite it. The flag also prevents the
standby MDS daemons to join the file system.

The ``set`` option allows to set multiple options supported by ``fs set``
atomically with the creation of the file system.

For example:

.. code:: bash

    $ ceph fs new cephfs cephfs_metadata cephfs_data set max_mds 2 allow_standby_replay true
    $ ceph fs ls
    name: cephfs, metadata pool: cephfs_metadata, data pools: [cephfs_data ]

Once a file system has been created, your MDS(s) will be able to enter
an *active* state.  For example, in a single MDS system:

.. code:: bash

    $ ceph mds stat
    cephfs-1/1/1 up {0=a=up:active}

Once the file system is created and the MDS is active, you are ready to mount
the file system.  If you have created more than one file system, you will
choose which to use when mounting.

  - :ref:`cephfs_mount_using_kernel_driver`
  - :ref:`cephfs_mount_using_fuse`
  - :ref:`ceph-dokan`

If you have created more than one file system, and a client does not
specify a file system when mounting, you can control which file system
they will see by using the ``ceph fs set-default`` command.

Adding a Data Pool to the File System
-------------------------------------

See :ref:`adding-data-pool-to-file-system`.


Using Erasure Coded pools with CephFS
=====================================

You may use Erasure Coded pools as CephFS extra data pools as long as they have overwrites enabled, which is done as follows:

.. code:: bash

    ceph osd pool set my_ec_pool allow_ec_overwrites true

Note that EC overwrites are only supported when using OSDs with the BlueStore backend.

For example, the following commands create a file system whose default data
pool is a three-way replicated pool, add an erasure-coded pool as a second data
pool, and set the layout of the root directory so that new files store their
data in the erasure-coded pool. The default data pool still holds a small
object for every file (see `Creating pools`_). The erasure-code profile in this
example, ``k=4 m=2`` with a ``host`` failure domain, needs at least six hosts
with OSDs. At least seven are advised, so that Ceph can restore all six shards
of each object after a host fails.

Create the pools:

.. prompt:: bash #

   ceph osd pool create cephfs_metadata --size 3
   ceph osd pool create cephfs_data --size 3
   ceph osd erasure-code-profile set ec42 k=4 m=2 crush-failure-domain=host
   ceph osd pool create cephfs_data_ec erasure ec42
   ceph osd pool set cephfs_data_ec allow_ec_overwrites true

Create the file system with the replicated pool as its default data pool, and
add the erasure-coded pool as a second data pool:

.. prompt:: bash #

   ceph fs new cephfs cephfs_metadata cephfs_data
   ceph fs add_data_pool cephfs cephfs_data_ec

Mount the file system, and set the layout of its root directory to the
erasure-coded pool. Setting a layout needs the ``p`` flag in the client's MDS
capabilities (``client.admin`` has it):

.. prompt:: bash #

   setfattr -n ceph.dir.layout.pool -v cephfs_data_ec /mnt/cephfs

Files created after this anywhere in the file system inherit the layout and
store their data in ``cephfs_data_ec``. Files that already exist keep their
layout. Clients whose capabilities were created with ``ceph fs authorize`` can
use the new pool without changes, because their OSD capability
(``allow rw tag cephfs data=cephfs``) covers every data pool of the file system.

If you are storing lots of small files or are frequently modifying files you can improve performance by enabling EC optimizations, which is done as follows:

.. code:: bash

    ceph osd pool set my_ec_pool allow_ec_optimizations true

Using Erasure Coded pools as the metadata pool or the default data pool is a tech preview feature.
See :ref:`cephfs-ec-metadata-pools`.
