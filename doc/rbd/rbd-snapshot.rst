.. _rbd-snapshot:

=============================================
 Creating and Cloning Block Device Snapshots
=============================================

.. meta::
   :description: Create, list, roll back and delete snapshots of a Ceph block device image, and clone a snapshot into new images, with the rbd command.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; snapshots

A snapshot is a read-only logical copy of an image at a particular point in
time: a checkpoint. Administrators of a Ceph cluster and of its block device
clients use the ``rbd`` command to create, list, roll back and delete
snapshots of a :term:`Ceph Block Device` image, and to clone a snapshot into
new images quickly, for example virtual machine images (layering). QEMU,
libvirt, OpenStack, OpenNebula and CloudStack also manage snapshots. See
`Additional Resources`_.

.. _cephx-notes:

Prerequisites
=============

- A running Ceph cluster, and an image in it. The examples use the image
  ``image1701`` in the :term:`pool <Pools>` ``rbd1701``, and the snapshot
  ``snap1701``. The commands name an image as ``{pool-name}/{image-name}``
  and a snapshot as ``{pool-name}/{image-name}@{snap-name}``. To create a
  pool and an image, see :ref:`rbd-create-pool` and :ref:`rbd-create-image`.
- A host that has the ``ceph-common`` package installed, which supplies the
  ``ceph`` and ``rbd`` commands, and a copy of ``/etc/ceph/ceph.conf`` and of
  a :term:`keyring <Keyring>` for the Ceph user that runs the commands. The
  examples run as ``root``, who can read the keyring. See
  :ref:`cephadm-client-setup`.
- The examples run ``rbd`` as ``client.admin``, the user that ``rbd`` uses
  when you name none, with its keyring in ``/etc/ceph``. To create a user for
  block devices and run ``rbd`` as that user, see :ref:`rbd-create-user`.

Snapshot Basics
===============

.. _create-snapshot:

Creating a Snapshot
-------------------

Pause or stop I/O to the image before you take a snapshot. :term:`RBD` is
unaware of any file system within an image (volume), so a snapshot is only
crash-consistent unless the operating system that mounts (attaches) the image
coordinates it. If the image holds a file system, the file system should be
in an internally consistent state when the snapshot is taken. A snapshot
taken without quiescing writes might need an ``fsck`` pass before it is
mounted again. To quiesce I/O, use the ``fsfreeze`` command. See the
``fsfreeze(8)`` man page. For virtual machines, ``qemu-guest-agent`` can
freeze the file systems. With libvirt, run ``virsh domfsfreeze`` before
``rbd snap create`` and ``virsh domfsthaw`` after it.

.. ditaa::

           +------------+         +-------------+
           | {s}        |         | {s} c999    |
           |   Active   |<-------*|   Snapshot  |
           |   Image    |         |   of Image  |
           | (stop i/o) |         | (read only) |
           +------------+         +-------------+

Create the snapshot, and name it as
``{pool-name}/{image-name}@{snap-name}``:

.. prompt:: bash #

   rbd snap create rbd1701/image1701@snap1701

The command prints ``Creating snap: 100% complete...done.``

.. _list-snapshots:

Listing Snapshots
-----------------

List the snapshots of the image, which you name as
``{pool-name}/{image-name}``:

.. prompt:: bash #

   rbd snap ls rbd1701/image1701

The command prints a table with one row for each snapshot and the columns
``SNAPID``, ``NAME``, ``SIZE``, ``PROTECTED`` and ``TIMESTAMP``. The
``PROTECTED`` column shows ``yes`` for a protected snapshot. The command
prints nothing if the image has no snapshots.

.. _roll-back-snapshot:

Rolling Back to a Snapshot
--------------------------

The time that a rollback takes grows with the size of the image. It is
**faster to clone** from a snapshot **than to roll back** an image to it, so
cloning from a snapshot is the preferred way to return to an earlier state.
See `Layering`_.

Roll the image back to the snapshot:

.. warning:: Rolling back replaces the current content of the image with the
   content of the snapshot, and every write made since the snapshot is lost,
   unless a later snapshot holds it. Unmount and unmap the image, or shut
   down the virtual machine that uses it, before you roll back.
   ``rbd snap rollback`` runs even while a client has the image open
   without its exclusive lock.

.. prompt:: bash #

   rbd snap rollback rbd1701/image1701@snap1701

The command prints ``Rolling back to snapshot: 100% complete...done.``

.. _delete-a-snapshot:

Deleting a Snapshot
-------------------

Delete the snapshot:

.. warning:: A deleted snapshot cannot be restored. No ``rbd snap`` command
   brings it back.

.. prompt:: bash #

   rbd snap rm rbd1701/image1701@snap1701

The command prints ``Removing snap: 100% complete...done.``

.. note:: :term:`Ceph OSDs <Ceph OSD>` delete data asynchronously, so
   deleting a snapshot does not immediately free up the capacity of the
   underlying OSDs. This process is known as "snaptrim", and ``ceph status``
   output refers to it as such.

.. _purge-snapshots:

Purging Snapshots
-----------------

Delete all the snapshots of the image:

.. warning:: ``rbd snap purge`` deletes every snapshot of the image that is
   not protected, and they cannot be restored. It keeps the protected
   snapshots and names them in an error message.

.. prompt:: bash #

   rbd snap purge rbd1701/image1701

The command prints ``Removing all snapshots: 100% complete...done.``, or
nothing if the image has no snapshots.

.. index:: Ceph Block Device; snapshot layering

.. _rbd-snapshot-layering:

Layering
========

Ceph can create many copy-on-write (COW) clones of a block device snapshot.
Snapshot layering lets Ceph block device clients create images very quickly.
For example, you might create a block device image with a Linux VM written to
it, snapshot the image, and create as many copy-on-write clones of the
snapshot as you like. Because a snapshot is read-only, cloning it is simple
and fast.

.. ditaa::

           +-------------+              +-------------+
           | {s} c999    |              | {s}         |
           |  Snapshot   | Child refers |  COW Clone  |
           |  of Image   |<------------*| of Snapshot |
           |             |  to Parent   |             |
           | (read only) |              | (writable)  |
           +-------------+              +-------------+

               Parent                        Child

.. note:: The terms "parent" and "child" refer to a Ceph block device snapshot
   (parent) and the corresponding image cloned from the snapshot (child).

Each cloned image (child) stores a reference to its parent snapshot: the pool
ID, the image ID and the snapshot ID. Through it, the clone opens the parent
snapshot and reads it. Because the reference includes the pool ID, you can
clone a snapshot from one pool to an image in another pool.

A copy-on-write clone of a snapshot behaves exactly like any other Ceph block
device image. You can read from, write to, clone, and resize cloned images.
There are no special restrictions with cloned images. However, a clone
depends on its parent snapshot. The table in `Getting Started with Layering`_
says what that means for the snapshot.

Layering serves these use cases:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Use case
     - How layering serves it
   * - **Image Template**
     - Create a base image and a snapshot of it that serves as a template for
       clones, for example an image of a Linux distribution such as Ubuntu
       22.04. From time to time, update the image (for example with
       ``sudo apt-get update``, ``sudo apt-get upgrade`` or
       ``sudo apt-get dist-upgrade``) and create a new snapshot with
       ``rbd snap create``. You can clone any one of the snapshots.
   * - **Extended Template**
     - Clone a template image (for example, a VM template), install more
       software in the clone (for example, a database, a content management
       system or an analytics system), then snapshot the extended image. You
       can update the extended image just like the base image.
   * - **Template Pool**
     - Keep base images that act as templates, and snapshots of those
       templates, in one pool. Give users read-only privileges, so that they
       can clone the snapshots even though they cannot write or execute
       within the pool.
   * - **Image Migration/Recovery**
     - Migrate or recover data from one pool into another pool.

Getting Started with Layering
-----------------------------

Create a block device image, create a snapshot of it as in
`Creating a Snapshot`_, protect the snapshot if the clone format needs it,
and then clone the snapshot:

.. ditaa::

           +----------------------------+        +-----------------------------+
           |                            |        |                             |
           | Create Block Device Image  |------->|      Create a Snapshot      |
           |                            |        |                             |
           +----------------------------+        +-----------------------------+
                                                                |
                         +--------------------------------------+
                         |
                         v
           +----------------------------+        +-----------------------------+
           |                            |        |                             |
           |   Protect the Snapshot     |------->|     Clone the Snapshot      |
           |                            |        |                             |
           +----------------------------+        +-----------------------------+

Ceph clones only images in "RBD format 2" (images created without
``--image-format 1``). The Linux kernel client supports cloned images from
the 3.10 release. The clone format, 1 or 2, is not the image format. It
decides whether you must protect the snapshot before you clone it, and what
happens when you delete the snapshot.

.. list-table::
   :header-rows: 1
   :widths: 12 44 44

   * - Clone format
     - When ``rbd clone`` uses it
     - The parent snapshot
   * - 1
     - :confval:`rbd_default_clone_format` is ``1``, or it is ``auto`` (the
       default) and the cluster neither requires Mimic or later clients nor
       uses a feature that needs them. A new cluster requires only Luminous
       clients, so it makes format 1 clones unless you change one of these
       settings.
     - Must be protected before you clone it. You cannot unprotect or delete
       it until each of its clones is flattened or deleted.
   * - 2
     - :confval:`rbd_default_clone_format` is ``2``, or it is ``auto`` and
       the cluster requires Mimic or later clients or uses a feature that
       needs them, such as an MSR CRUSH rule. See
       :ref:`require_min_compat_client`.
     - Need not be protected. If you delete it while it has clones, it moves
       to the snapshot trash, and Ceph removes it when its last clone is
       flattened or deleted. Clients older than Mimic cannot write to the
       clone or to its parent image, and the Linux kernel client maps such a
       clone from the 4.16 release.

To see which release the cluster requires of its clients, run
``ceph osd get-require-min-compat-client``. The command prints the name of a
release, for example ``luminous``. The ``min_compat_client`` line of
``ceph osd dump`` names the oldest release that the features in use need.

Protecting a Snapshot
---------------------

Protect the snapshot when the clone uses format 1 (see the table in
`Getting Started with Layering`_):

.. prompt:: bash #

   rbd snap protect rbd1701/image1701@snap1701

The command prints nothing on success. Clones access their parent snapshot,
so all clones would break if a user deleted it by mistake. Protection
prevents that data loss, because ``rbd snap rm`` does not delete a protected
snapshot. Only ``rbd snap rm --force`` does, after it flattens every clone
of the snapshot and unprotects the snapshot.

Cloning a Snapshot
------------------

Protect the snapshot first if the clone format is 1 (see
`Protecting a Snapshot`_). Clone the snapshot. Name the parent snapshot as
``{pool-name}/{parent-image-name}@{snap-name}``, and then the clone (child)
as ``{pool-name}/{child-image-name}``:

.. prompt:: bash #

   rbd clone rbd1701/image1701@snap1701 rbd1701/clone1701

The command prints nothing on success. To put the clone in another pool, name
that pool for the child. For example, you can maintain read-only images and
snapshots as templates in one pool, and writable clones in another pool.

Unprotecting a Snapshot
-----------------------

Unprotect a protected snapshot before you delete it. Unprotecting fails while
format 1 clones of the snapshot exist, so flatten or delete each of them first
(see `Listing Children of a Snapshot`_ and `Flattening a Cloned Image`_).
Then unprotect the snapshot:

.. prompt:: bash #

   rbd snap unprotect rbd1701/image1701@snap1701

The command prints nothing on success.

Listing Children of a Snapshot
------------------------------

List the clones (children) of the snapshot:

.. prompt:: bash #

   rbd children rbd1701/image1701@snap1701

The command prints each child as ``{pool-name}/{image-name}``, one per line,
for example ``rbd1701/clone1701``. It prints nothing if the snapshot has no
children. Clones that were moved to the trash are listed only with
``rbd children --all``.

Flattening a Cloned Image
-------------------------

Flatten a clone to make it independent of its parent snapshot, for example
so that you can delete a parent snapshot that has format 1 clones:

.. prompt:: bash #

   rbd flatten rbd1701/clone1701

The command prints ``Image flatten: 100% complete...done.``

Flattening copies the data stored in the parent snapshot to the clone, and
removes the clone's reference to the snapshot. The time it takes grows with
the size of the snapshot.

.. note:: Because a flattened image contains all the data stored in the
   snapshot, it takes up more storage space than a layered clone does.

Verification
============

- After you create or delete a snapshot, list the snapshots of the image:

  .. prompt:: bash #

     rbd snap ls rbd1701/image1701

  The output has a row named ``snap1701`` after you create the snapshot, and
  none after you delete it.

- Check that a clone refers to its parent snapshot:

  .. prompt:: bash #

     rbd info rbd1701/clone1701

  The output includes the line ``parent: rbd1701/image1701@snap1701``. After
  you flatten the clone, the output has no ``parent:`` line.

Troubleshooting
===============

- **"rbd: snapshot 'snap1701' is protected from removal." from "rbd snap
  rm".** The snapshot is protected. Flatten or delete its format 1 clones,
  unprotect it (see `Unprotecting a Snapshot`_), then delete it again.
- **"rbd: error removing snapshot(s) 'snap1701', which is protected - these
  must be unprotected with `rbd snap unprotect`." from "rbd snap purge".**
  The command deleted the snapshots that are not protected and kept the ones
  that it names. Unprotect them, then run ``rbd snap purge`` again.
- **"rbd: unprotecting snap failed: (16) Device or resource busy" from "rbd
  snap unprotect".** Format 1 clones of the snapshot still exist. List them
  with ``rbd children --all``, which also lists clones in the trash, flatten
  or delete each of them, then unprotect the snapshot again.
- **"rbd: snap is already unprotected" from "rbd snap unprotect".** The
  snapshot is not protected, so you can delete it as it is.
- **"rbd: clone error: (22) Invalid argument" from "rbd clone".** The clone
  uses format 1 and the parent snapshot is not protected. Protect the snapshot
  (see `Protecting a Snapshot`_), then clone it again. If the parent image is
  in RBD format 1 (``rbd info`` on the parent image shows ``format: 1``), the
  command prints ``rbd: clone error: (2) No such file or directory`` instead,
  because a format 1 image cannot be cloned.
- **"rbd: rollback failed: (30) Read-only file system" from "rbd snap
  rollback".** Another client holds the exclusive lock of the image. Unmount
  and unmap the image, or shut down the virtual machine that uses it, then
  roll back again. See :ref:`rbd-exclusive-locks`.

Next Steps
==========

- Map an image or a clone to a block device on a Linux host. See
  :doc:`rbd-ko`.
- Move an image, with its snapshots, to another pool. See
  :doc:`rbd-live-migration`.

Additional Resources
====================

- :doc:`qemu-rbd`
- :doc:`libvirt`
- :doc:`rbd-openstack`
- `OpenNebula`_
- :doc:`rbd-cloudstack`
- :doc:`rados-rbd-cmds`
- :ref:`rbd-config-ref`
- :ref:`user-management`
- :ref:`rados-cephx-config-ref`
- :doc:`rbd manpage </man/8/rbd>`

.. _OpenNebula: https://docs.opennebula.io/stable/product/virtual_machines_operation/virtual_machines/vm_resources/#managing-disk-snapshots
