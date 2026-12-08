.. _rbd-persistent-read-only-cache:

===============================================================
 Caching Parent Images with the RBD Persistent Read-only Cache
===============================================================

.. meta::
   :description: Run the ceph-immutable-object-cache daemon on a client host and enable the RBD persistent read-only cache, so that cloned images read their parent image data from a local device, preferably an SSD.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; Persistent Read-only Cache

.. _shared-read-only-parent-image-cache:

The RBD persistent read-only cache keeps the parent image data of
`cloned RBD images`_ on a local device of the client host, preferably an SSD.
The ``ceph-immutable-object-cache`` daemon caches the parent content on the
local device, and later reads of that data on the host are served from the
cache. This speeds up reads on the caching host and reduces network traffic
between the client and the cluster. This procedure is for administrators of
:term:`Ceph Block Device` client hosts that run many clones of one image. It
starts the daemon first, then enables the cache in ``librbd``.

Prerequisites
=============

- A client host that runs ``librbd`` clients of cloned images, such as QEMU
  virtual machines that use clones of one parent image. The cache serves only
  the parents of cloned images. To clone an image, see :doc:`rbd-snapshot`.
- The ``ceph-immutable-object-cache`` package on the client host. This
  optional package holds the daemon and its systemd unit. :term:`cephadm`
  does not deploy the daemon, so install the package with the package manager
  of the distribution, from the Ceph repository (see :ref:`packages`).
- ``/etc/ceph/ceph.conf`` on the client host, and network access from the
  client host to the :term:`Monitors <Ceph Monitor>` and
  :term:`OSDs <Ceph OSD>`. The daemon connects to the cluster as a Ceph client
  and reads the objects of the parent image from it.
- A local directory on the client host, for the cache and nothing else. An
  SSD is recommended because it provides better performance. The examples use
  the directory ``/mnt/ssd1701/ceph-immutable-object-cache`` on an SSD
  mounted at ``/mnt/ssd1701``.
- Access to a host that has the ``client.admin`` :term:`keyring <Keyring>`,
  to create a Ceph user for the daemon. See :ref:`cephadm-client-setup`.
- Root access on the client host. The commands on this page run as ``root``.

Running the Immutable Object Cache Daemon
=========================================

Run the daemon on each client host whose ``librbd`` clients use clones. The
clients connect to the daemon through a local socket and read the cached
files from the local directory. Each daemon uses a unique Ceph user ID. The
examples use the ID ``ceph-immutable-object-cache.host1701`` for the client
host ``host1701``.

#. On a host that has the ``client.admin`` keyring, create the daemon's Ceph
   user with the capabilities that it needs, and write its keyring to a file:

   .. prompt:: bash #

      ceph auth get-or-create client.ceph-immutable-object-cache.host1701 mon 'allow r' osd 'profile rbd-read-only' -o /etc/ceph/ceph.client.ceph-immutable-object-cache.host1701.keyring

   The command prints nothing on success. The daemon looks for its keyring
   at this path, ``/etc/ceph/$cluster.$name.keyring``. If you ran the command
   on another host, copy the file to the same path on the client host, then
   delete it from the other host, where other users can usually read it. See
   :ref:`Adding a User <rados_ops_adding_a_user>`.

#. On the client host, give the keyring to the ``ceph`` user, which the
   systemd unit runs the daemon as:

   .. prompt:: bash #

      chown ceph:ceph /etc/ceph/ceph.client.ceph-immutable-object-cache.host1701.keyring

   The command prints nothing on success.

#. Make the keyring readable only by that user:

   .. prompt:: bash #

      chmod 600 /etc/ceph/ceph.client.ceph-immutable-object-cache.host1701.keyring

   The command prints nothing on success. The ``-o`` option creates the
   file with the default file mode, which with the common umask of ``022``
   lets every user of the host read the key.

#. Create the cache directory on the SSD:

   .. prompt:: bash #

      mkdir /mnt/ssd1701/ceph-immutable-object-cache

   The command prints nothing on success.

#. Give the cache directory to the ``ceph`` user:

   .. prompt:: bash #

      chown ceph:ceph /mnt/ssd1701/ceph-immutable-object-cache

   The command prints nothing on success.

#. Set the cache directory in the ``[client]``
   :ref:`section <ceph-conf-file>` of ``/etc/ceph/ceph.conf`` on the client
   host. Both the daemon and the ``librbd`` clients read this section:

   .. code-block:: ini

      [client]
      immutable_object_cache_path = /mnt/ssd1701/ceph-immutable-object-cache

   Do not keep the default directory, ``/tmp/ceph_immutable_object_cache``.
   The systemd unit gives the daemon a ``/tmp`` of its own
   (``PrivateTmp=true``), which the ``librbd`` clients do not see. The cache
   holds up to 1 GiB by default. To use more of the SSD, also set
   :confval:`immutable_object_cache_max_size`. For the other settings, see
   `Daemon Settings`_.

#. Enable the daemon's systemd unit, and start the daemon. The instance name
   of the unit is the user ID without the ``client.`` prefix. The unit runs
   the daemon as that user, with ``--id``.

   .. warning:: Each time it starts, the daemon deletes everything in its
      cache directory (:confval:`immutable_object_cache_path`), and any file
      at the path of its socket (:confval:`immutable_object_cache_sock`).
      Check that the directory holds nothing that you need.

   .. prompt:: bash #

      systemctl enable --now ceph-immutable-object-cache@ceph-immutable-object-cache.host1701

   The command prints a ``Created symlink`` line when it enables the unit.
   Without ``--now``, ``systemctl enable`` does not start the daemon.

#. Enable ``ceph-immutable-object-cache.target``, because at boot the unit
   starts only through this target:

   .. prompt:: bash #

      systemctl enable ceph-immutable-object-cache.target

   The command prints a ``Created symlink`` line for each link that it
   creates, or nothing when the target is already enabled.

To run the daemon in the foreground instead, for example while you test it,
run it as the ``ceph`` user in place of the systemd unit:

.. prompt:: bash #

   ceph-immutable-object-cache -f --id ceph-immutable-object-cache.host1701 --setuser ceph --setgroup ceph --log-file=/var/log/ceph/ceph-client.ceph-immutable-object-cache.host1701.log

Without ``--id``, the daemon connects to the cluster as ``client.admin``.
Without ``--setuser`` and ``--setgroup``, it runs as ``root`` and leaves
subdirectories in the cache directory that the ``ceph`` user cannot empty,
so the next start of the systemd unit fails.

Enable RBD Shared Read-only Parent Image Cache
==============================================

Enable the cache in ``librbd`` once the daemon runs. The shared read-only
parent image cache is disabled by default. In the ``[client]`` section of
``/etc/ceph/ceph.conf`` on the client host, enable the cache and load its
``librbd`` plugin:

.. code-block:: ini

   [client]
   rbd_parent_cache_enabled = true
   rbd_plugins = parent_cache

``rbd_plugins`` is one comma-separated list. If the clients also use the
:doc:`persistent write log cache <rbd-persistent-write-log-cache>`, list both
plugins in it: ``rbd_plugins = parent_cache,pwl_cache``. You can set
``librbd`` options in the central config store instead of the file (see
:ref:`rbd-config-ref`), but a value in ``/etc/ceph/ceph.conf`` overrides the
value in the central config store. Set ``rbd_plugins`` in one place only.

``librbd`` reads these settings when it opens an image, so a clone that is
already open does not use the cache. Restart the ``librbd`` clients that use
clones. A client that only closes and reopens a clone picks up the settings
from the central config store, but reads ``/etc/ceph/ceph.conf`` again only
if it also opens a new connection to the cluster.

Immutable Object Cache Daemon
=============================

.. _introduction-and-generic-settings:

Cloned RBD images usually modify only a small fraction of the parent image.
For example, in a VDI (virtual desktop infrastructure) use case, virtual
machines are cloned from the same base image and initially differ only by
host name and IP address. While they boot, all of them read the same portions
of the parent image data.

.. ditaa::

            +--------------------------------------------------------+
            |                         QEMU                           |
            +--------------------------------------------------------+
            |                librbd (cloned images)                  |
            +-------------------+-+----------------------------------+
            |      librados     | |  ceph--immutable--object--cache  |
            +-------------------+ +----------------------------------+
            |   OSDs/Monitors   | |     local cached parent image    |
            +-------------------+ +----------------------------------+

The ``ceph-immutable-object-cache`` daemon is responsible for caching parent
image content within its local caching directory. Its key components are:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Component
     - What it does
   * - Domain socket based IPC
     - The daemon listens on a local domain socket at startup and waits for
       connections from ``librbd`` clients.
   * - LRU (Least Recently Used) based promotion and demotion policy
     - The daemon maintains in-memory statistics of cache hits for each cache
       file. It demotes the cold cache if capacity reaches the configured
       threshold.
   * - File-based caching store
     - The daemon maintains a simple file-based cache store. On promotion,
       the :term:`RADOS` objects are fetched from the RADOS cluster and stored
       in the local caching directory.

When a cloned RBD image is opened, ``librbd`` tries to connect to the cache
daemon through its Unix domain socket. Once connected, it coordinates with
the daemon on every later read. On an uncached read, the daemon promotes the
RADOS object to the local caching directory, and the next read of the object
is served from the cache. The daemon uses simple LRU statistics to evict cold
cache files when required (for example, when the cache is at capacity and
under pressure).

Client Settings
---------------

``librbd`` reads these settings on the client host, together with
``rbd_plugins`` (see `Enable RBD Shared Read-only Parent Image Cache`_).

.. confval:: rbd_parent_cache_enabled
.. confval:: immutable_object_cache_client_dedicated_thread_num

Daemon Settings
---------------

The daemon reads these settings only when it starts, even those that the
entries below list as runtime updatable, so restart it after you change one.
A restart empties the cache. ``librbd`` clients also read
:confval:`immutable_object_cache_sock`, the path of the domain socket between
them and the daemon, so set it in the ``[client]`` section, which both read.

.. confval:: immutable_object_cache_path
.. confval:: immutable_object_cache_sock
.. confval:: immutable_object_cache_max_size

:confval:`immutable_object_cache_watermark` is the high-water mark for the
cache, a value greater than 0 and at most 1. If the size of the cache passes
this fraction of :confval:`immutable_object_cache_max_size`, the daemon
deletes cold cache files, chosen by its LRU statistics.

.. confval:: immutable_object_cache_watermark

The daemon promotes at most
:confval:`immutable_object_cache_max_inflight_ops` objects at a time. A read
of an object that the daemon does not promote, because of this limit or
because the cache is full, goes to the cluster.

.. confval:: immutable_object_cache_max_inflight_ops

QoS Settings
------------

The following settings throttle the promotions of the immutable object cache.
When the daemon has used up the I/O operations or bytes that a throttle allows
for the moment, it does not promote the object, and the client reads the
object from the cluster. A limit of 0, the default, turns its throttle off.

.. confval:: immutable_object_cache_qos_schedule_tick_min
.. confval:: immutable_object_cache_qos_iops_limit
.. confval:: immutable_object_cache_qos_iops_burst
.. confval:: immutable_object_cache_qos_iops_burst_seconds
.. confval:: immutable_object_cache_qos_bps_limit
.. confval:: immutable_object_cache_qos_bps_burst
.. confval:: immutable_object_cache_qos_bps_burst_seconds

Verification
============

- Check that the daemon runs:

  .. prompt:: bash #

     systemctl status ceph-immutable-object-cache@ceph-immutable-object-cache.host1701

  The output shows the daemon as ``active (running)``.

- Check that the daemon's socket exists, at the path of
  :confval:`immutable_object_cache_sock` (by default
  ``/var/run/ceph/immutable_object_cache_sock``):

  .. prompt:: bash #

     ls -l /var/run/ceph/immutable_object_cache_sock

  The output lists the socket.

- After a ``librbd`` client on the host opens a clone, such as
  ``rbd1701/clone1701``, and reads from it, list the cache directory:

  .. prompt:: bash #

     ls /mnt/ssd1701/ceph-immutable-object-cache

  The output lists subdirectories, each named with a number from 0 to 99,
  which hold the objects of the parent image that the daemon has cached.

Troubleshooting
===============

The daemon writes its log to
``/var/log/ceph/ceph-client.ceph-immutable-object-cache.host1701.log`` by
default. ``librbd`` writes its messages to the log of its client only if
``log_file`` is set for the client, for example in the ``[client]`` section.

- **The daemon does not start, and "systemctl status" or "journalctl -u
  ceph-immutable-object-cache@ceph-immutable-object-cache.host1701" shows
  "failed to fetch mon config".** The daemon could not get its
  configuration from the Monitors: the user or its keyring is missing, the
  ``ceph`` user cannot read the keyring, ``/etc/ceph/ceph.conf`` is missing,
  or the Monitors cannot be reached. Check the `Prerequisites`_, and repeat
  the keyring steps in `Running the Immutable Object Cache Daemon`_.
- **The daemon does not start, and "systemctl status" or "journalctl -u
  ceph-immutable-object-cache@ceph-immutable-object-cache.host1701" shows
  "failed to initialize:".** The daemon could not connect to the cluster, or
  could not prepare its cache directory. Its log shows which. With
  ``fail to connect to cluster``, check that the Monitors can be reached.
  With ``failed to initialize cache store directory:``, the ``ceph`` user
  cannot create or empty the cache directory. Check the owner of the
  directory and of the subdirectories in it.
- **"Parent cache fail to connect RO daemon." in the client log.**
  ``librbd`` cannot connect to the socket of the daemon: the daemon is not
  running, :confval:`immutable_object_cache_sock` differs between the client
  and the daemon, or the client process cannot open the socket. Under the
  systemd unit, the daemon creates the socket as the ``ceph`` user, and only
  that user can write to it, so only clients that run as ``root`` or as
  ``ceph`` can connect. The lines ``Parent cache fail to register client.``
  and ``Parent cache register fails.`` follow, and reads of the parent go to
  the cluster. Start the daemon. The client tries to connect again at its
  next read of the parent. Or set the same socket path for both in the
  ``[client]`` section, then restart the daemon and the clients.
- **"Parent cache try to re-connect to RO daemon." in the client log, with
  "debug_rbd" set to 5 or higher.** ``librbd`` lost its connection to the
  daemon, for example because the daemon stopped or restarted. It sends
  reads to the cluster while it reconnects. Check that the daemon runs, as
  in `Verification`_.
- **"failed to load plugin:" followed by "failed to initialize plugin
  registry:" in the client log.** ``librbd`` cannot load a plugin named in
  ``rbd_plugins``, for example because the name is misspelled, and the image
  does not open. Set ``rbd_plugins`` to ``parent_cache``, or to a
  comma-separated list of valid plugin names.
- **No files appear in the cache directory.** ``librbd`` does not use the
  cache for the image. Check that the image is a clone, that
  ``rbd_parent_cache_enabled`` is ``true`` and ``rbd_plugins`` includes
  ``parent_cache`` for the client, that the client opened the clone after
  you changed the settings (and was restarted, if you changed them in
  ``/etc/ceph/ceph.conf``), and that the cache directory is not under
  ``/tmp``.
- **"Invalid water mark provided, set it to default." in the daemon log.**
  :confval:`immutable_object_cache_watermark` is 0 or less, or greater than
  1, so the daemon uses 0.9. Set a value greater than 0 and at most 1, then
  restart the daemon.
- **"invalid qos parameter" in the daemon log.** A QoS burst setting is
  greater than 0 but lower than its limit, so the daemon applies the limit
  without a burst. The full message names the throttle and both values. Set
  the burst to 0, or to at least the limit, then restart the daemon.

Next Steps
==========

- Attach clones to QEMU virtual machines. See :doc:`qemu-rbd`.
- Add a persistent write-back cache on the same client host. See
  :doc:`rbd-persistent-write-log-cache`.
- Tune the in-memory ``librbd`` cache. See :ref:`rbd-config-ref`.

Additional Resources
====================

- :doc:`ceph-immutable-object-cache </man/8/ceph-immutable-object-cache>`
- :doc:`rbd-snapshot`
- :doc:`rbd-config-ref`
- :ref:`user-management`

.. _Cloned RBD Images: ../rbd-snapshot/#layering
