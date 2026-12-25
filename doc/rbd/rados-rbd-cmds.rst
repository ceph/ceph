.. _rados-rbd-cmds:

===========================================
 Creating and Managing Block Device Images
===========================================

.. meta::
   :description: Create a pool and a CephX user for Ceph block devices (RBD), then create, list, inspect, resize, remove, and restore block device images with the rbd command.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; image management

These tasks prepare a :term:`pool <Pools>` and a :term:`CephX` user for
:term:`Ceph Block Device` images, then create, list, inspect, resize, remove,
and restore images with the ``rbd`` command. They are for administrators of a
Ceph cluster and of its block device clients.

Prerequisites
=============

- A running Ceph cluster.
- A host with the ``ceph-common`` package, which supplies the ``ceph`` and
  ``rbd`` commands, and with copies of ``/etc/ceph/ceph.conf`` and of a
  :term:`keyring <Keyring>`. The commands on this page run as ``root`` on that
  host. See :ref:`cephadm-client-setup`.
- The ``client.admin`` keyring, ``/etc/ceph/ceph.client.admin.keyring``, on
  that host, to create the pool and the user. A :term:`cephadm` bootstrap
  host has it.

.. _rbd-create-pool:

Create a Block Device Pool
==========================

Create a pool for the images, then initialize it for :term:`RBD`. The
examples on this page use the pool ``rbd1701``. For the other options of
``ceph osd pool create``, see :ref:`create a pool <createpool>`.

#. Create the pool:

   .. prompt:: bash #

      ceph osd pool create rbd1701

   The command prints ``pool 'rbd1701' created``.

#. Initialize the pool for use by RBD, which enables the ``rbd`` application
   on it. The general form is ``rbd pool init {pool-name}``:

   .. prompt:: bash #

      rbd pool init rbd1701

   The command prints nothing on success.

.. note:: When an ``rbd`` command on this page names no pool, it uses the pool
   named ``rbd`` (the ``rbd_default_pool`` option). Ceph does not create this
   pool for you. For example, ``rbd ls`` with no pool name lists the images in
   the pool ``rbd``.

.. _rbd-create-user:

Create a Block Device User
==========================

Create a CephX user that has fewer permissions than ``client.admin``, and use
it for block device clients. Unless you name another user, ``rbd`` connects
as ``client.admin``, which has full administrative access to the cluster. A
user other than ``client.admin`` is called a "block device user" or a "CephX
user". For more on creating users, see
:ref:`create a CephX user <rados_ops_adding_a_user>`.

To create the user, give ``ceph auth get-or-create`` the user name and its
:term:`Monitor <Ceph Monitor>`, :term:`OSD <Ceph OSD>` and
:term:`Manager <Ceph Manager>` capabilities (caps), and write its keyring to
``/etc/ceph/ceph.client.{ID}.keyring``. This example gives
``client.user1701`` read and write access to the pool ``rbd1701``:

.. prompt:: bash #

   ceph auth get-or-create client.user1701 mon 'profile rbd' osd 'profile rbd pool=rbd1701' mgr 'profile rbd pool=rbd1701' -o /etc/ceph/ceph.client.user1701.keyring

The command prints nothing on success. Without ``-o``, it prints the keyring
of the user instead: a ``[client.user1701]`` line and a ``key =`` line.

Make the keyring readable by ``root`` only, because the key in it is a
secret:

.. prompt:: bash #

   chmod 600 /etc/ceph/ceph.client.user1701.keyring

The command prints nothing on success. If ``rbd`` runs as this user on
another host, copy the keyring to the same path there, and keep its mode
(see :ref:`cephadm-client-setup`).

The general form of ``ceph auth get-or-create`` is:

.. prompt:: bash #

   ceph auth get-or-create client.{ID} mon 'profile rbd' osd 'profile {profile name} [pool={pool-name}][, profile ...]' mgr 'profile rbd [pool={pool-name}]'

To give access to more than one pool, list one profile for each pool,
separated by a comma. For example, this command creates ``client.user1702``
with read and write access to the pool ``rbd1701`` and read-only access to
the pool ``rbd1702``, and prints its keyring:

.. prompt:: bash #

   ceph auth get-or-create client.user1702 mon 'profile rbd' osd 'profile rbd pool=rbd1701, profile rbd-read-only pool=rbd1702' mgr 'profile rbd pool=rbd1701, profile rbd-read-only pool=rbd1702'

Connecting as the Block Device User
-----------------------------------

When :ref:`CephX <rados-cephx-config-ref>` authentication is enabled, as it is
by default, ``rbd`` reads the key of the user from the default keyring paths.
To connect as a user other than ``client.admin``, name the user. If its key
is not at a default path, also name the keyring that holds the key. See
:ref:`User Management <user-management>`.

- ``--id {user-ID}`` names the user without its ``client.`` prefix. With
  ``--id user1701``, ``rbd`` finds the key in
  ``/etc/ceph/ceph.client.user1701.keyring``, so no ``--keyring`` is needed.
  For example: ``rbd --id user1701 ls rbd1701``.
- ``--name {username}`` names the user with its prefix, such as
  ``client.admin``. For example: ``rbd --name client.user1701 ls rbd1701``.
- ``--keyring /path/to/keyring`` gives the keyring that holds the key of the
  user, if it is not at a default path. For example, for a keyring saved as
  ``/root/user1701.keyring``:
  ``rbd --id user1701 --keyring /root/user1701.keyring ls rbd1701``.

.. tip:: To avoid typing the user and the keyring with each command, put
   these options in the ``CEPH_ARGS`` environment variable, for example
   ``export CEPH_ARGS="--id user1701"``.

.. _rbd-create-image:

Creating a Block Device Image
=============================

Create an image in the :term:`Ceph Storage Cluster` before you add a block
device to a host. The pool must exist before you can create an image in it
(see `Create a Block Device Pool`_). ``--size`` sets the largest size of the
image, in MiB unless you add a unit (``M``, ``G`` or ``T``). Images are thin
provisioned. An image uses no physical storage until you write data to it.

To create an image, run a command of the form
``rbd create --size {megabytes} {pool-name}/{image-name}``. This example
creates the 1 GiB image ``image1701`` in the pool ``rbd1701``:

.. prompt:: bash #

   rbd create --size 1024 rbd1701/image1701

The command prints nothing on success.

.. note:: ``rbd`` reads an image spec as
   ``[{pool-name}/[{namespace}/]]{image-name}``, so everything before the first
   ``/`` is the pool name. When the ``rbd_validate_names`` option is enabled,
   as it is by default, ``rbd create`` does not accept ``/`` or ``@`` in a
   new image name. Other applications that use librbd can still create an
   image named, for example, ``userid/{uuid}``. ``rbd`` reads such a name as
   the image ``{uuid}`` in the pool ``userid``, which can be confusing.

Listing Block Device Images
===========================

- To list the images in a pool, run ``rbd ls`` with the name of the pool:

  .. prompt:: bash #

     rbd ls rbd1701

  The command prints the name of each image, one per line, for example
  ``image1701``.

- To list the images that wait in the trash of a pool for deferred deletion
  (see `Removing a Block Device Image`_), run ``rbd trash ls``:

  .. prompt:: bash #

     rbd trash ls rbd1701

  The command prints one line for each image: its ID, then its name, for
  example ``2bf4474b0dc51 image1701``. ``rbd trash rm`` and
  ``rbd trash restore`` take this ID. Without ``--all``, the command lists
  only the images that users moved to the trash, not those that Ceph moved
  there itself, for example during live migration.

Retrieving Image Information
============================

To show the details of an image, such as its size, its ID and its features,
run ``rbd info {pool-name}/{image-name}``:

.. prompt:: bash #

   rbd info rbd1701/image1701

The output starts with ``rbd image 'image1701':``. For the 1 GiB image, with
the default object size of 4 MiB, the next line is
``size 1 GiB in 256 objects``.

Resizing a Block Device Image
=============================

``rbd resize`` changes the largest size of an image, which ``--size`` set when
you created it. Like ``rbd create``, it takes the size in MiB unless you add a
unit.

.. _increasing-the-size-of-a-block-device-image:

To increase the size of an image, run ``rbd resize`` with the new size. This
example grows ``image1701`` to 2 GiB:

.. prompt:: bash #

   rbd resize --size 2048 rbd1701/image1701

The last line of the output is ``Resizing image: 100% complete...done.``

.. _decreasing-the-size-of-a-block-device-image:

To decrease the size of an image, add ``--allow-shrink``. This example
shrinks ``image1701`` back to 1 GiB.

.. warning:: Shrinking an image discards all data beyond the new size. If the
   image holds a file system, shrink the file system first.

.. prompt:: bash #

   rbd resize --size 1024 rbd1701/image1701 --allow-shrink

The last line of the output is ``Resizing image: 100% complete...done.``

Removing a Block Device Image
=============================

Remove an image at once with ``rbd rm``, or move it to the trash with
``rbd trash mv`` and remove it from the trash later. Until the image is
removed from the trash, you can restore it (see
`Restoring a Block Device Image`_). ``rbd trash purge`` and trash purge
schedules remove every image that users moved to the trash and whose
deferment time has passed, which by default is at once (see ``--expires-at``
below). The examples in this section and the next act on the same image and
are alternatives. After ``rbd rm`` or ``rbd trash rm``, the image is gone,
and the later examples fail.

.. _removing-a-block-device-from-a-pool:

To remove an image at once, run ``rbd rm {pool-name}/{image-name}``.

.. warning:: ``rbd rm`` deletes the image and all of its data, and the image
   cannot be restored. The exception is a client or a pool for which the
   :confval:`rbd_move_to_trash_on_remove` option is ``true``. There,
   ``rbd rm`` moves the image to the trash. To keep an
   image restorable for a time, move it to the trash instead with
   ``rbd trash mv``.

.. confval:: rbd_move_to_trash_on_remove

.. prompt:: bash #

   rbd rm rbd1701/image1701

The last line of the output is ``Removing image: 100% complete...done.``

.. _defer-deleting-a-block-device-from-a-pool:

To defer the deletion of an image, move it to the trash with
``rbd trash mv {pool-name}/{image-name}``:

.. prompt:: bash #

   rbd trash mv rbd1701/image1701

The command prints nothing on success. ``rbd trash ls rbd1701`` then lists
the image with its ID.

.. note::

   * You can move an image to the trash even if it has snapshots or is in use
     by clones. However, you cannot remove it from the trash while it has
     them.

   * ``--expires-at`` sets the end of the deferment time (the default is
     ``now``). Until that time, ``rbd trash rm`` refuses to remove the image
     unless you add ``--force``. With ``--expires-at``, ``rbd trash mv``
     prints ``rbd: image image1701 will expire at`` and the time.

.. _removing-a-deferred-block-device-from-a-pool:

To remove an image from the trash, run ``rbd trash rm {pool-name}/{image-id}``
with the ID that ``rbd trash ls`` prints.

.. warning:: ``rbd trash rm`` deletes the image and all of its data. The
   image cannot be restored afterwards.

.. prompt:: bash #

   rbd trash rm rbd1701/2bf4474b0dc51

The last line of the output is ``Removing image: 100% complete...done.``

Restoring a Block Device Image
==============================

.. _restoring-a-block-device-image-in-a-specific-pool:

To restore an image from the trash, run
``rbd trash restore {pool-name}/{image-id}`` with the ID that
``rbd trash ls`` prints:

.. prompt:: bash #

   rbd trash restore rbd1701/2bf4474b0dc51

The command prints nothing on success. ``rbd ls rbd1701`` lists the image
again, under the name that it had in the trash.

.. _renaming-an-image-while-restoring-it:

To restore the image under a new name instead, add ``--image`` and the new
name:

.. prompt:: bash #

   rbd trash restore rbd1701/2bf4474b0dc51 --image image1702

The command prints nothing on success.

Verification
============

- Connect as the block device user, and list the images in the pool:

  .. prompt:: bash #

     rbd --id user1701 ls rbd1701

  The output lists the images in the pool, one per line, such as
  ``image1701``. The user and its keyring work.

- Count the images in the pool and in its trash:

  .. prompt:: bash #

     rbd pool stats rbd1701

  The output starts with ``Total Images:`` and the number of images. If the
  trash of the pool holds images, that line ends with their number and
  ``in trash``.

Troubleshooting
===============

- **"rbd: error opening default pool 'rbd'", then "Ensure that the default
  pool has been created or specify an alternate pool name."** The command
  named no pool, and the cluster has no pool named ``rbd``. Give the pool
  name, as in ``rbd ls rbd1701``, or create the pool ``rbd`` as in
  `Create a Block Device Pool`_.
- **"rbd: error opening pool 'rbd1701': (2) No such file or directory".** No
  pool has that name. Check the name with ``ceph osd pool ls``, or create the
  pool as in `Create a Block Device Pool`_.
- **"application not enabled on pool 'rbd1701'" in the output of "ceph
  health detail".** The pool was created but not initialized for RBD. Run
  ``rbd pool init rbd1701``.
- **"rbd: pool already registered to a different application." from "rbd
  pool init".** Another application, such as CephFS or RGW, already uses the
  pool. Create a separate pool for block device images.
- **"key for client.user1701 exists but cap mon does not match", or the same
  for "mgr" or "osd".** A user with this name exists and has other
  capabilities. Choose another name, or change the capabilities of the user
  with ``ceph auth caps`` (see :ref:`user-management`).
- **"rbd: shrinking an image is only allowed with the --allow-shrink flag"
  from "rbd resize".** The new size is smaller than the image. Read the
  warning in `Resizing a Block Device Image`_, then add ``--allow-shrink``.
- **"rbd: image has snapshots - these must be deleted with 'rbd snap purge'
  before the image can be removed." from "rbd rm" or "rbd trash rm".** The
  image has snapshots. Delete them first (see :ref:`purge-snapshots`), then
  remove the image again.
- **"rbd: image has snapshots with linked clones - these must be deleted or
  flattened before the image can be removed." from "rbd rm".** Clones depend
  on a snapshot of the image. Flatten or remove each clone (see
  :ref:`rbd-snapshot-layering`), then remove the image again.
- **"rbd: error: image still has watchers".** The next line reads "This
  means the image is still open or the client using it crashed. Try again
  after closing/unmapping it or waiting 30s for the crashed client to
  timeout." A client has the image open, for example mapped on a host (see
  :doc:`rbd-ko`) or attached to a virtual machine. Unmap or close the image,
  or wait 30 seconds after a client crash, then try again.
- **"rbd: error: image belongs to a group", followed by the group name from
  "rbd rm", then "Remove the image from the group and try again."** ``rbd rm``
  and ``rbd trash mv`` refuse an image in a group. Remove it from the group
  with ``rbd group image remove`` (see the :doc:`rbd manpage </man/8/rbd>`),
  then try again.
- **"Deferment time has not expired, please use --force if you really want
  to remove the image" from "rbd trash rm".** The time set with
  ``--expires-at`` has not passed. Wait until it has, or add ``--force``,
  which deletes the image at once.
- **"rbd: error: image does not exist in trash" from "rbd trash restore".**
  The trash of the pool has no image with this ID. Run
  ``rbd trash ls rbd1701``, and give the pool name and an ID that it prints.
- **"rbd: error: an image with the same name already exists, try again with
  a different name" from "rbd trash restore".** The pool already has an
  image with the name of the image in the trash. Restore it under a new name
  with ``--image``.

Next Steps
==========

- Map an image to a block device on a Linux host. See :doc:`rbd-ko`.
- Take snapshots of an image, and clone them. See :doc:`rbd-snapshot`.
- Attach an image to a QEMU virtual machine. See :doc:`qemu-rbd`.

Additional Resources
====================

- :doc:`rbd manpage </man/8/rbd>`
- :ref:`Pools <rados_pools>`
- :ref:`user-management`
- :ref:`rados-cephx-config-ref`
- :ref:`cephadm-client-setup`
- :ref:`rbd-config-ref`
