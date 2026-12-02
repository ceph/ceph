.. _rbd-config-ref:

====================================
 librbd Settings and Image Features
====================================

.. meta::
   :description: The librbd client options for I/O, caching, read-ahead, cloning and QoS, and the features that an RBD image can have, with their values, defaults and kernel support.
   :ceph-page-type: reference

``librbd`` is the user-space client library of the :term:`Ceph Block Device`.
Set its options in the ``[client]`` section of the configuration file or in
the central config store. Override any option on this page for one pool with
``rbd config pool set``. ``rbd config image set`` overrides them for one
image, except the defaults for new images: :confval:`rbd_default_order`,
:confval:`rbd_default_features`, :confval:`rbd_default_clone_format` and
``rbd_default_data_pool``.

Generic I/O Settings
====================

.. confval:: rbd_compression_hint
.. confval:: rbd_read_from_replica_policy
.. confval:: rbd_default_order

.. _rbd-cache-settings:

Cache Settings
==============

The kernel driver for Ceph block devices can use the Linux page cache to
improve performance. ``librbd`` cannot, so it includes its own in-memory
cache. This cache is enabled by default, and its policy decides when writes
return and whether reads come from the cache:

.. list-table::
   :header-rows: 1
   :widths: 24 42 34

   * - Policy (:confval:`rbd_cache_policy`)
     - Writes
     - Reads
   * - ``writearound`` (the default)
     - Return immediately, unless more than :confval:`rbd_cache_max_dirty`
       unwritten bytes are waiting for the storage cluster.
     - Not served from the cache, which makes this policy faster than
       ``writeback`` for high-performance write workloads.
   * - ``writeback``
     - Return immediately, unless more than :confval:`rbd_cache_max_dirty`
       unwritten bytes are waiting for the storage cluster. The cache can
       coalesce contiguous requests for better throughput.
     - Can come from the cache.
   * - ``writethrough``
     - Return only when the data is on disk on all replicas.
     - Can come from the cache.
   * - Cache disabled (:confval:`rbd_cache` is ``false``)
     - Go directly to the storage cluster, and return only when the data is
       on disk on all replicas.
     - Go directly to the storage cluster.

When the OS sends a barrier or a flush request, all dirty data is written to
the :term:`OSDs <Ceph OSD>`, so write-back caching is just as safe as a
well-behaved physical hard disk with a VM that properly sends flushes (for
example, a Linux guest with kernel 2.6.32 or later). Under the ``writeback``
and ``writethrough`` policies, the cache uses a Least Recently Used (LRU)
algorithm.

By default (:confval:`rbd_cache_writethrough_until_flush`), the cache behaves
like a write-through cache until it receives the first flush request, and
then switches to its configured policy. This ensures safe operation for
older operating systems that do not send flushes to ensure crash-consistent
behavior.

.. warning::
   The cache is in memory on the client, and each RBD image has its own, so
   there is no coherency if other clients access the image. Running GFS or
   OCFS on top of RBD does not work with caching enabled.

.. note::
   The cache is per open image, not per client. A client that attaches many
   images, such as a hypervisor host with many virtual disks, can use
   :confval:`rbd_cache_size` of memory for each image under the
   ``writethrough`` policy, and :confval:`rbd_cache_size` plus
   :confval:`rbd_cache_max_dirty` under ``writeback``. Under the default
   policy, ``writearound``, it holds up to :confval:`rbd_cache_max_dirty` of
   unwritten data for each image. Size these options with the number of
   images in mind.

.. confval:: rbd_cache
.. confval:: rbd_cache_policy
.. confval:: rbd_cache_writethrough_until_flush
.. confval:: rbd_cache_size
.. confval:: rbd_cache_max_dirty
.. confval:: rbd_cache_target_dirty
.. confval:: rbd_cache_max_dirty_age

Read-ahead Settings
===================

``librbd`` supports read-ahead (prefetching) to speed up small, sequential
reads. In a VM, the guest OS should normally handle this, but boot loaders
might not issue efficient reads. To use read-ahead, set
:confval:`rbd_cache_policy` to ``writeback`` or ``writethrough``. Read-ahead
is off when the cache is disabled, and under the default policy,
``writearound``.

.. confval:: rbd_readahead_trigger_requests
.. confval:: rbd_readahead_max_bytes
.. confval:: rbd_readahead_disable_after_bytes

.. _rbd-image-features:

Image Features
==============

Choose the features of an image when you create it, with the
``--image-feature`` option of ``rbd create`` or of another command that
creates an image, such as ``rbd clone`` or ``rbd import``. To change the
default features of new images, set :confval:`rbd_default_features` to the
sum of their internal values or to a comma-separated list of their CLI values.

.. list-table::
   :header-rows: 1
   :widths: 14 7 10 14 11 44

   * - Feature (CLI value)
     - Internal value
     - Default
     - KRBD support
     - Added in
     - Description
   * - Layering (``layering``)
     - 1
     - Yes
     - Since v3.10
     - v0.52 (Bobtail)
     - Enables cloning.
   * - Striping v2 (``striping``)
     - 2
     - No (set automatically by a non-default stripe unit or count)
     - Since v3.10 (default striping only, "fancy" striping added in v4.17)
     - v0.55 (Bobtail)
     - Spreads data across multiple objects. Striping helps with parallelism
       for sequential read/write workloads.
   * - Exclusive locking (``exclusive-lock``)
     - 4
     - Yes
     - Since v4.9
     - v0.92 (Hammer)
     - A client must hold the image's exclusive lock before it writes to the
       image. By default, the lock passes to any client that asks for it, so
       clients take turns. For an image that several clients write to at the
       same time, such as one under a cluster file system, create the image
       with ``--image-shared``, which leaves out this feature and the
       features that depend on it. See :ref:`rbd-exclusive-locks`.
   * - Object map (``object-map``)
     - 8
     - Yes
     - Since v5.3
     - v0.93 (Hammer)
     - Depends on exclusive lock support. Block devices are thin
       provisioned, which means that they only store data that actually has
       been written: they are *sparse*. The object map tracks which objects
       actually exist (have data stored on a device). It speeds up
       reading, copying and exporting a sparsely populated image, I/O to
       clones, and shrinking and deleting an image.
   * - Fast-diff (``fast-diff``)
     - 16
     - Yes
     - Since v5.3
     - v9.0.1 (Infernalis)
     - Depends on object map and exclusive lock support, and is always
       enabled and disabled together with object map. Adds another property
       to the object map, which makes it much faster to generate diffs
       between snapshots of an image, and to calculate the actual data usage
       of a snapshot or volume (``rbd du``).
   * - Deep-flatten (``deep-flatten``)
     - 32
     - Yes
     - Since v5.1
     - v9.0.2 (Infernalis)
     - Lets ``rbd flatten`` work on all snapshots of a clone, in addition to
       the clone itself: once the clone is flattened, neither the clone nor
       its snapshots rely on the parent. Without it, the clone's snapshots
       still rely on the parent, so the parent cannot be deleted until those
       snapshots are deleted. This comes at the expense of using additional
       OSD device space. The feature can be disabled on an existing image,
       but not enabled again.
   * - Journaling (``journaling``)
     - 64
     - No
     - No (read-only mappings work from Linux 5.5)
     - v10.0.1 (Jewel)
     - Depends on exclusive lock support. Records all modifications to an
       image in the order they occur. RBD mirroring can use the journal to
       replicate a crash-consistent image to a remote cluster. Enable it only
       for images that are mirrored (see the note below the table), because
       enabling it long term may result in substantial additional OSD space
       consumption.
   * - Data pool (``data-pool``)
     - 128
     - No
     - Since v4.11
     - v11.1.0 (Kraken)
     - Stores the image's data objects in a separate pool from its metadata.
       Set automatically when the image is created with
       ``rbd create --data-pool``, or with ``rbd_default_data_pool``, naming
       another pool. Images that keep their data in an erasure-coded pool
       need it, because the image metadata must stay in a replicated pool.
   * - Operations
     - 256
     -
     - Since v4.16
     - v13.0.2 (Mimic)
     - Set automatically when an image uses an operation that older clients
       do not understand: clone v2 (on the parent and the clone), group
       membership, or the snapshot trash. Clients older than Mimic cannot
       write to or modify such an image. It cannot be set by hand.
   * - Migrating
     - 512
     -
     - No
     - v14.0.1 (Nautilus)
     - Set automatically on the source and target images while a live
       migration is in progress, or on the target image only in import-only
       mode. Clients that do not understand it (older than Nautilus) cannot
       write to the image.
   * - Non-primary
     - 1024
     -
     - No (read-only mappings work from Linux 5.5)
     - v15.1.1 (Octopus)
     - Used to restrict changes to non-primary images using snapshot-based
       mirroring.
   * - Dirty cache
     - 2048
     -
     - No
     - v16.1.0 (Pacific)
     - Set when a persistent write-log (PWL) cache starts for the image, and
       cleared when the cache shuts down cleanly or is discarded. While it is
       set, clients that do not understand it cannot open the image.

When a pool's mirroring mode is ``image``,
``rbd mirror image enable rbd1701/image1701 journal`` turns journaling on for
the image, and ``rbd mirror image disable rbd1701/image1701`` turns it off
again. When the mode is ``pool``, every image that has journaling is
mirrored, so enable the feature with
``rbd feature enable rbd1701/image1701 journaling`` only on the images to
mirror.

.. confval:: rbd_default_features

Clone Settings
==============

.. confval:: rbd_default_clone_format

QoS Settings
============

Each ``librbd`` limit applies to one image within one process: the same image
used in multiple places, for example by two separate VMs, has independent
limits. The limits operate independently of each other, and all are off by
default.

.. list-table::
   :header-rows: 1
   :widths: 31 23 23 23

   * - What is limited
     - Limit
     - Burst
     - Burst seconds
   * - IOPS (I/O operations per second), any type of I/O
     - :confval:`rbd_qos_iops_limit`
     - :confval:`rbd_qos_iops_burst`
     - :confval:`rbd_qos_iops_burst_seconds`
   * - Read IOPS: read I/O operations per second
     - :confval:`rbd_qos_read_iops_limit`
     - :confval:`rbd_qos_read_iops_burst`
     - :confval:`rbd_qos_read_iops_burst_seconds`
   * - Write IOPS: write I/O operations per second
     - :confval:`rbd_qos_write_iops_limit`
     - :confval:`rbd_qos_write_iops_burst`
     - :confval:`rbd_qos_write_iops_burst_seconds`
   * - bps: bytes per second, any type of I/O
     - :confval:`rbd_qos_bps_limit`
     - :confval:`rbd_qos_bps_burst`
     - :confval:`rbd_qos_bps_burst_seconds`
   * - Read bps: bytes read per second
     - :confval:`rbd_qos_read_bps_limit`
     - :confval:`rbd_qos_read_bps_burst`
     - :confval:`rbd_qos_read_bps_burst_seconds`
   * - Write bps: bytes written per second
     - :confval:`rbd_qos_write_bps_limit`
     - :confval:`rbd_qos_write_bps_burst`
     - :confval:`rbd_qos_write_bps_burst_seconds`

Every type of limit throttles I/O using a token bucket algorithm, with the
ability to configure the limit (average speed over time) and potential for a
higher rate (a burst) for a short period of time (burst_seconds). When any of
these limits is reached, and there is no burst capacity left, librbd reduces
the rate of that type of I/O to the limit. A burst lower than its limit is
ignored: ``librbd`` logs an ``invalid qos parameter`` error and applies the
limit without a burst.

For example, if a read bps limit of 100MB was configured, but writes
were not limited, writes could proceed as quickly as possible, while
reads would be throttled to 100MB/s on average. If a read bps burst of
150MB was set, and read burst seconds was set to five seconds, reads
could proceed at 150MB/s for up to five seconds before dropping back
to the 100MB/s limit.

.. confval:: rbd_qos_iops_limit
.. confval:: rbd_qos_iops_burst
.. confval:: rbd_qos_iops_burst_seconds
.. confval:: rbd_qos_read_iops_limit
.. confval:: rbd_qos_read_iops_burst
.. confval:: rbd_qos_read_iops_burst_seconds
.. confval:: rbd_qos_write_iops_limit
.. confval:: rbd_qos_write_iops_burst
.. confval:: rbd_qos_write_iops_burst_seconds
.. confval:: rbd_qos_bps_limit
.. confval:: rbd_qos_bps_burst
.. confval:: rbd_qos_bps_burst_seconds
.. confval:: rbd_qos_read_bps_limit
.. confval:: rbd_qos_read_bps_burst
.. confval:: rbd_qos_read_bps_burst_seconds
.. confval:: rbd_qos_write_bps_limit
.. confval:: rbd_qos_write_bps_burst
.. confval:: rbd_qos_write_bps_burst_seconds
.. confval:: rbd_qos_schedule_tick_min
.. confval:: rbd_qos_exclude_ops

Additional Resources
====================

- :ref:`Ceph Block Device <ceph_block_device>`
- :ref:`RBD Exclusive Locks <rbd-exclusive-locks>`
- :doc:`RBD Persistent Read-only Cache <rbd-persistent-read-only-cache>`
- :doc:`RBD Persistent Write Log Cache <rbd-persistent-write-log-cache>`
- :ref:`Configuring Ceph <configuring-ceph>`
- :doc:`rbd manpage </man/8/rbd>`
