.. _rbd-exclusive-locks:

====================
 RBD Exclusive Locks
====================

.. meta::
   :description: How the exclusive-lock feature lets one client at a time write to an RBD image, how the lock passes between clients, and how a client that dies while it holds the lock is blocklisted.
   :ceph-page-type: concept

.. index:: Ceph Block Device; RBD exclusive locks; exclusive-lock

The ``exclusive-lock`` image feature ensures that only a single client can
write to an :term:`RBD` image at any given time, and thus protects internal
image structures such as the object map, the journal or the
:doc:`PWL cache <rbd-persistent-write-log-cache>` from concurrent
modification. A client is a ``librbd`` process or, for a ``krbd`` client, the
kernel of a client node.

.. warning::
   By default, the ``exclusive-lock`` feature does not prevent two or more
   concurrently running clients, on the same node or not, from opening the
   same image and writing to it. The lock passes to any client that asks for
   it, so the clients write in turns and their writes are only linearized.

   To disable automatic lock transitions, map the image with
   ``rbd device map --exclusive``, or have a ``librbd`` application acquire
   the lock with ``rbd_lock_acquire()`` in ``RBD_LOCK_MODE_EXCLUSIVE`` mode.
   The image must have the ``exclusive-lock`` feature. The client that holds
   the lock then refuses every request to release it, so I/O from other
   clients that needs the lock, such as writes, fails instead of waiting
   (``librbd`` returns ``EROFS``). From Squid 19.2.4 and Tentacle 20.2.1, and
   in Umbrella and later, a ``librbd`` application can use the
   ``RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT`` mode instead, which makes other
   clients wait for the lock.

New images have the ``exclusive-lock`` feature enabled, because the default
of :confval:`rbd_default_features` includes it. Exclusive locks are used
heavily in virtualization and in :doc:`RBD mirroring <rbd-mirroring>` (where
they are a prerequisite for journaling in journal-based mirroring and fast
generation of incremental diffs in snapshot-based mirroring).

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Choice
     - Effect
   * - Leave the feature out of new images, with
       :confval:`rbd_default_features` or with the ``--image-feature`` option
       of ``rbd create``, or disable it on an existing image
     - The image cannot have the ``object-map``, ``fast-diff`` or
       ``journaling`` feature, or a PWL cache, because these depend on
       ``exclusive-lock``. On an existing image, ``exclusive-lock`` can be
       disabled only if ``object-map`` and ``journaling`` are disabled as
       well. Without ``object-map`` and ``fast-diff``, operations such as
       ``rbd du`` and image removal are slower.
   * - Create an image with the ``--image-shared`` option of ``rbd create``
     - The image has neither ``exclusive-lock`` nor the features that depend
       on it. Use this for an image that several clients write to at the same
       time.
   * - Take an advisory lock with ``rbd lock add`` on an image that has the
       feature
     - Clients then cannot acquire the exclusive lock, because both use the
       same lock on the image header. Do not take advisory locks on such an
       image.
   * - Run ``rbd lock rm`` on a lock that ``rbd lock ls`` shows
     - ``rbd lock ls`` shows the exclusive lock itself, with a lock ID that
       starts with ``auto``. Removing that lock breaks it and, by default,
       blocklists its holder.

The lock moves between clients in automatic, cooperative transitions, which
are mostly transparent to the user:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - When
     - What happens
   * - A client needs to write to the image and does not hold the lock
     - The client acquires the lock first. If another client holds the lock,
       that client is asked to release it.
   * - A ``krbd`` client maps the image read-write
     - From Linux 5.3, the client acquires the lock at once, and again before
       a later write if another client has taken the lock since. A snapshot
       mapping takes no lock, and from Linux 5.5 neither does any other
       read-only mapping.
   * - A client needs to read from the image
     - For a ``librbd`` client, reads need the lock as well when the image
       uses journaling or a PWL cache, or when ``rbd_clone_copy_on_read`` is
       enabled. For a ``krbd`` client, they need it when the image has the
       ``object-map`` feature or is mapped with the ``lock_on_read`` option.
   * - The client that holds the lock is asked to release it
     - By default, it stops handling writes, flushes its caches, and releases
       the lock.
   * - The client that holds the lock terminates gracefully
     - It releases the lock gracefully.
   * - The lock is released gracefully, on request or because its holder
       terminated
     - Another client can acquire the lock and start handling writes.

Blocklisting
============

A client that holds the lock may die abruptly instead of terminating
gracefully: its process may receive a ``KILL`` or ``ABRT`` signal, or its
node may go through a hard reboot or a power failure. The lock is then never
released gracefully, so any new client that tries to write to the image must
break it. The new client can do so only after the old client's watch on the
image header has expired, ``osd_client_watch_timeout`` seconds (30 by
default) after the :term:`OSD <Ceph OSD>` last heard from the old client.

However, a process (or kernel thread) may only hang, or lose its network
connection to the Ceph cluster for some time. Breaking its lock would then be
potentially catastrophic: if the hang or the connection problem resolves
itself, the original process might compete with one that started in the
meantime, and the two would access RBD data in an uncoordinated and
destructive manner.

So the new client does not only break the lock: it first blocklists the
previous lock holder. ``krbd`` clients always do this, and ``librbd`` clients
do it unless ``rbd_blocklist_on_break_lock`` is ``false``. The lock then
changes hands in this order:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Who
     - What happens
   * - The new client
     - Asks the :term:`Ceph Monitor` to add the previous lock holder to the
       blocklist.
   * - The Monitor
     - Adds the old client to the blocklist in a new OSD map. Each OSD refuses
       the old client's requests once it has that map.
   * - The new client
     - When it has the new OSD map, breaks the previously held lock.
   * - The new client
     - Acquires the lock and starts writing to the image.

The blocklist entry expires after ``mon_osd_blocklist_default_expire`` (one
hour by default) or, when the new client is a ``librbd`` client with a
nonzero ``rbd_blocklist_expire_seconds``, after that many seconds. Until
then, the OSDs reject every request from the old client instance, so that
client must reconnect as a new instance, for example by restarting, before
it can use the image again.

Blocklisting is a form of storage-level resource `fencing`_.

.. note::
   For blocklisting to work, the client must be allowed to run the
   ``osd blocklist add`` command on the Monitors. The Monitor capability
   ``profile rbd`` (``mon 'profile rbd'``) allows this, and should be set
   generally on all Ceph :ref:`client identities <user-management>` using
   RBD. Without it, the blocklist request fails and the lock is not broken.

Additional Resources
====================

- :doc:`RBD Mirroring <rbd-mirroring>`
- :doc:`RBD Persistent Write Log Cache <rbd-persistent-write-log-cache>`
- :ref:`librbd Settings and Image Features <rbd-config-ref>`
- :ref:`User Management <user-management>`
- :doc:`rbd manpage </man/8/rbd>`

.. _fencing: https://en.wikipedia.org/wiki/Fencing_(computing)
