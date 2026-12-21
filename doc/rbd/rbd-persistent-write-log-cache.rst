.. _rbd-persistent-write-log-cache:

========================================================
 Caching Writes with the RBD Persistent Write Log Cache
========================================================

.. meta::
   :description: Enable the RBD persistent write log cache, which logs librbd writes to an SSD on the client host, and check, flush or invalidate the cache of an image.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; Persistent Write Log Cache

.. _persistent-write-log-cache:

The persistent write log (PWL) cache is a persistent, fault-tolerant
write-back cache for ``librbd`` clients of a :term:`Ceph Block Device`. It
logs writes in order to an SSD on the client host, and keeps checkpoints
internally, so that the writes that it flushes back to the cluster are always
crash consistent. Even if the client cache is lost entirely, the image is
still consistent, but its data appears stale. Only a local cache is
supported. This procedure is for administrators of ``librbd`` client hosts:
it enables the cache, then checks, flushes and invalidates it.

Prerequisites
=============

- A running Ceph cluster, and an image that has the ``exclusive-lock``
  feature, which new images have by default. The cache depends on this
  feature. See :doc:`rbd-exclusive-locks`. The examples use the image
  ``image1701`` in the :term:`pool <Pools>` ``rbd1701``.
  To check, run ``rbd info rbd1701/image1701``. Its ``features:`` line lists
  ``exclusive-lock``.
- An image that the cache can serve. The cache is not used for an image that
  has the ``journaling`` feature, for an image that is being live-migrated,
  for a format 1 image, or for an image that the client opens read-only.
- A client that accesses the image through ``librbd``, for example QEMU. The
  cache is a ``librbd`` plugin, so an image that is mapped through the kernel
  module (``krbd``) does not use it.
- An SSD on the client host, with a directory for the cache files and room
  for one cache file of at least 1 GiB for each image.
- A host with the ``ceph-common`` package, which supplies the ``ceph`` and
  ``rbd`` commands, and with copies of ``/etc/ceph/ceph.conf`` and of a
  :term:`keyring <Keyring>` that can change the cluster configuration, such
  as the ``client.admin`` keyring. See :ref:`cephadm-client-setup`.
- Root access. The commands on this page run as ``root``.

Enable Cache
============

Set the cache options for the clients, then open the image. The steps set the
options in the central config store, for every client of the cluster. To set
them for the clients of one host, one pool or one image only, use
`Setting the Options for One Host, Pool or Image`_ instead of steps 1 to 4.

.. warning:: Every ``librbd`` client that has these options, the ``rbd``
   command included, creates the cache of an image in the directory of
   ``rbd_persistent_cache_path`` when it acquires the image's exclusive lock.
   On a host where that directory does not exist, or where the client cannot
   write to it, the client fails to acquire the lock, and its reads and writes
   of the image fail. Set the options for every client only if every client
   host has the directory.

#. Load the cache plugin in the clients:

   .. prompt:: bash #

      ceph config set client rbd_plugins pwl_cache

   The command prints nothing on success. ``rbd_plugins`` is one
   comma-separated list. If the clients also use the
   :doc:`read-only cache <rbd-persistent-read-only-cache>`, set it to
   ``parent_cache,pwl_cache``. A value in the ``ceph.conf`` file of the
   client host overrides the central config store, so if that file sets
   ``rbd_plugins``, as the read-only cache page does, set the list there
   instead.

#. Set the cache mode to ``ssd``:

   .. prompt:: bash #

      ceph config set client rbd_persistent_cache_mode ssd

   The command prints nothing on success.

#. Set the directory for the cache files to a directory on the SSD, for
   example ``/mnt/nvme0``:

   .. prompt:: bash #

      ceph config set client rbd_persistent_cache_path /mnt/nvme0

   The command prints nothing on success. ``librbd`` looks for and creates
   one cache file for each image in this directory, named
   ``rbd-pwl.{pool-name}.{image-id}.pool``, and caches the image's data in
   it. Do not keep the default, ``/tmp``. It is a RAM-backed ``tmpfs`` on
   some distributions, such as Debian 13 and Fedora, and is emptied at boot
   on others, such as Debian 12 and Ubuntu 24.04. A cache there does not
   survive a reboot, and the writes that it had not flushed are lost.

#. Set the size of the cache of each image, in bytes, for example 10 GiB:

   .. prompt:: bash #

      ceph config set client rbd_persistent_cache_size 10737418240

   The command prints nothing on success. The minimum, which is also the
   default, is 1 GiB (1073741824 bytes). Give the size in bytes. A suffix
   such as ``G`` multiplies by a power of 1000, so ``1G`` is below the
   minimum.

#. Open the image in the ``librbd`` client, for example by starting the
   virtual machine that uses it.

   The cache starts when the client acquires the image's exclusive lock, and
   it is closed when the client releases the lock. A client that had the
   image open before you set the options does not use the cache until it
   closes the image and opens it again. To check the cache, see
   `Cache Status`_.

The steps set these options:

.. confval:: rbd_persistent_cache_mode
.. confval:: rbd_persistent_cache_path
.. confval:: rbd_persistent_cache_size

.. _usage:

The cache has two persistence modes. In persistent-on-write mode, a write
completes only when it is persisted to the cache device, and it is readable
after a crash. In persistent-on-flush mode, a write completes as soon as the
cache no longer needs the caller's data buffer, but it is not guaranteed to
be readable after a crash. The cache persists the data to the cache device
when it receives a flush request. The cache starts in persistent-on-write
mode, and switches to persistent-on-flush mode after it receives the first
flush request.

Setting the Options for One Host, Pool or Image
-----------------------------------------------

To set the options for the clients of one host only, add them to the
appropriate :ref:`section <ceph-conf-file>` of that host's ``ceph.conf``
file instead of setting them in the central config store, for example::

   [client]
   rbd_plugins = pwl_cache
   rbd_persistent_cache_mode = ssd
   rbd_persistent_cache_path = /mnt/nvme0
   rbd_persistent_cache_size = 10737418240

A client reads ``ceph.conf`` when it connects to the cluster, so restart the
clients after you change the file.

To set the options for one pool or one image only, set each of them with
``rbd config pool set`` or ``rbd config image set`` instead. For example,
for the pool ``rbd1701``:

.. prompt:: bash #

   rbd config pool set rbd1701 rbd_plugins pwl_cache
   rbd config pool set rbd1701 rbd_persistent_cache_mode ssd
   rbd config pool set rbd1701 rbd_persistent_cache_path /mnt/nvme0
   rbd config pool set rbd1701 rbd_persistent_cache_size 10737418240

For the image ``rbd1701/image1701`` only, run
``rbd config image set rbd1701/image1701`` with the same options and values.
Each command prints nothing on success. The ``rbd config`` `commands`_ also
get, list and remove these overrides.

Cache Status
============

Check the cache of an image, from any host that can run ``rbd``:

.. prompt:: bash #

   rbd status rbd1701/image1701

From when a client starts the cache until the cache is closed or invalidated,
the output includes a ``Persistent cache state:`` block. It shows the host
and the path of the cache, its size and mode, whether it is present, empty
and clean, and some basic metrics. ``clean: false`` means that the cache
holds writes that are not yet flushed to the cluster. For example::

   Watchers:
           watcher=10.10.0.102:0/1061883624 client.25496 cookie=140338056493088
   Persistent cache state:
           host: host1701
           path: /mnt/nvme0/rbd-pwl.rbd1701.101e5824ad9a.pool
           size: 1 GiB
           mode: ssd
           stats_timestamp: Sun Apr 10 13:26:32 2022
           present: true   empty: false    clean: false
           allocated: 509 MiB
           cached: 501 MiB
           dirty: 338 MiB
           free: 515 MiB
           hits_full: 1450 / 61%
           hits_partial: 0 / 0%
           misses: 924
           hit_bytes: 192 MiB / 66%
           miss_bytes: 97 MiB

Flush Cache
===========

Flush the cache of an image back to the :term:`OSDs <Ceph OSD>`, for example
after the application that used the image died unexpectedly. Run the command
on the host that holds the cache (the ``host`` line of ``rbd status``). The
``rbd`` command there needs the options of `Enable Cache`_, which it has if
you set them for ``client`` with ``ceph config set``. ``librbd`` refuses to
load a cache that sits on another host, and without the options it does not
load the cache at all.

.. prompt:: bash #

   rbd persistent-cache flush rbd1701/image1701

The command prints nothing when it flushes the cache, and also when it runs
without the options and leaves the cache in place. It prints
``rbd: persistent cache is clean or disabled`` when the image has no cache to
flush. To check that the cache is gone, see `Verification`_.

Invalidate Cache
================

Invalidate (discard) the cache of an image, from a client that has the
options of `Enable Cache`_. Without those options, the command leaves the
cache in place. The command does not take the image's exclusive lock, so
close the image in the client that holds the cache before you run it. If that
client still has the image open, it goes on using the cache. If it stops
before it closes the image, the writes that it had not flushed are lost.

.. warning:: Invalidating discards every write in the cache that has not
   been flushed to the cluster, and those writes are lost. If ``rbd status``
   shows ``clean: false``, flush the cache first with
   ``rbd persistent-cache flush``, on the host that holds the cache, unless
   you mean to lose those writes.

.. prompt:: bash #

   rbd persistent-cache invalidate rbd1701/image1701

The command prints nothing on success. It removes the cache metadata of the
image and clears the image's dirty cache feature (see :ref:`rbd-config-ref`).
When it runs on the host that holds the cache, it also deletes the cache
file.

Verification
============

- While a client has the image open, after its first read or write, check
  that the cache is running:

  .. prompt:: bash #

     rbd status rbd1701/image1701

  The output includes ``Persistent cache state:``, with ``host:`` set to the
  short host name of the client host and ``mode: ssd``.

- After a flush or an invalidation, while no client has the image open, check
  that no cache is left:

  .. prompt:: bash #

     rbd status rbd1701/image1701

  The output has no ``Persistent cache state:`` block.

Troubleshooting
===============

A ``librbd`` client such as QEMU writes the client log messages below to its
log file, and it has no log file unless :confval:`log_file` is set for it. The
``rbd`` command prints them on standard error.

- **"rbd status" shows no "Persistent cache state:" block.** The image has no
  cache. Check that ``rbd_plugins`` includes ``pwl_cache`` and that
  ``rbd_persistent_cache_mode`` is ``ssd`` for the client, that the client
  opened the image after you set them, and that the image meets the
  `Prerequisites`_. The cache starts only when the client acquires the
  image's exclusive lock.
- **The client log shows "An image cache (PWL) remains on another host
  host1701 which is dirty. Flush/close the image there to remove the image
  cache".** The cache of the image is on ``host1701``. ``librbd`` on this
  host cannot load it, so the client fails to acquire the image's exclusive
  lock. The message says ``clean`` instead of ``dirty`` when that cache holds
  no unflushed writes. On ``host1701``, close the image in its client, or
  flush the cache there (see `Flush Cache`_). If ``host1701`` is lost,
  invalidate the cache from this host (see `Invalidate Cache`_), which
  discards the writes that the cache had not flushed.
- **"ceph config set" fails with "error parsing value: Value '1000000000' is
  below minimum 1073741824".** The cache size is below the minimum of 1 GiB.
  A suffix such as ``G`` multiplies by a power of 1000, so ``1G`` is
  1000000000 bytes. Give the size in bytes, at least ``1073741824``.
- **The client log shows "image has a PMEM (rwl) write log cache, which is no
  longer supported. To discard it, run 'rbd persistent-cache invalidate' from
  a client configured with rbd_persistent_cache_mode=ssd and
  rbd_plugins=pwl_cache."** A client created the cache of the image in the
  ``rwl`` mode, for persistent memory (PMEM) devices, and the image was not
  shut down cleanly. ``librbd`` can no longer read that cache back. Invalidate
  the cache as the message says (see `Invalidate Cache`_). The writes that
  the cache had not flushed are lost.

Next Steps
==========

- Cache the parent images of clones on the client host as well. See
  :doc:`rbd-persistent-read-only-cache`.
- Attach the image to a QEMU virtual machine, a ``librbd`` client. See
  :doc:`qemu-rbd`.

Additional Resources
====================

- :doc:`rbd-exclusive-locks`
- :doc:`rbd-config-ref`
- :doc:`rbd manpage </man/8/rbd>`

.. _commands: ../../man/8/rbd#commands
