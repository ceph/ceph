.. _rbd-ko:

=============================================
 Mapping an RBD Image with the Kernel Module
=============================================

.. meta::
   :description: Map a Ceph RBD image to a device such as /dev/rbd0 on a Linux host with the RBD kernel module, check the mapping, unmap it, and fix a map that fails.
   :ceph-page-type: procedure

.. index:: Ceph Block Device; kernel module

This procedure maps a :term:`Ceph Block Device` (RBD) image to a block device,
such as ``/dev/rbd0``, on a Linux host through the RBD
:term:`kernel module <Ceph Kernel Modules>`, and unmaps it when you no longer
need it. Use it when a Linux host needs an image as a local block device, for
example to put a file system on it. To attach an image to a QEMU virtual
machine instead, see :doc:`qemu-rbd`.

Prerequisites
=============

- A running Ceph cluster, and an image in it to map. The examples map the image
  ``image1701`` in the :term:`pool <Pools>` ``rbd1701``. To create an image,
  see :doc:`rados-rbd-cmds`.
- A Linux client host that has the ``ceph-common`` package installed, which
  supplies the ``rbd`` command. The host also needs a copy of
  ``/etc/ceph/ceph.conf`` and of a :term:`keyring <Keyring>` for the Ceph user
  that maps the image. The examples use ``client.admin``. See
  :ref:`cephadm-client-setup`. To create a user for block devices instead, see
  :doc:`rados-rbd-cmds`.
- The client host can also be a host of the Ceph cluster. On a host that runs
  Ceph daemons, an image mapped with the kernel module might deadlock because
  of a Linux kernel issue. To avoid the risk, use a virtual machine on that
  host as the client host.
- A client kernel that accepts the ``ms_mode`` map option: Linux 5.11 or
  later, or a distribution kernel that has the option. See
  :ref:`linux-kernel`.
- :term:`Monitors <Ceph Monitor>` that have v2 (msgr2) addresses. See
  :ref:`msgr2`.
- Root access on the client host. The commands on this page run as ``root``.

.. _get-a-list-of-images:

.. _map-a-block-device:

Procedure
=========

#. List the images in the pool, to find the name of the image to map:

   .. prompt:: bash #

      rbd list rbd1701

   The command prints the name of each image in the pool, one per line, for
   example ``image1701``.

#. Map the image:

   .. warning:: By default, Ceph does not stop two hosts from mapping the
      same image read-write, and a file system that is not built for shared
      access can be corrupted when both hosts mount it. To make writes from
      other clients fail, map the image with ``--exclusive``. See
      :ref:`rbd-exclusive-locks`.

   .. prompt:: bash #

      rbd device map rbd1701/image1701 --id admin

   The command prints the device name, for example ``/dev/rbd0``. The
   ``ceph-common`` udev rule also creates a link to the device,
   ``/dev/rbd/rbd1701/image1701``. If the RBD kernel module is not loaded,
   ``rbd`` loads it first. If the map fails, see
   `Troubleshooting a Failed Map`_.

   Give ``--id`` the user name without its ``client.`` prefix. Only the image
   name is required. The pool name defaults to ``rbd``, and the user to
   ``admin`` (``client.admin``). If you use :ref:`CephX <user-management>`
   authentication and the key is not in a keyring at a default path, also
   give the secret. Add ``--keyring /path/to/keyring``, or
   ``--keyfile /path/to/file`` for a file that contains the secret.

.. _show-mapped-block-devices:

Verification
============

- List the images that are mapped on this host:

  .. prompt:: bash #

     rbd device list

  The output has a row for the image, with its pool and the device that it is
  mapped to, for example::

    id  pool     namespace  image      snap  device
    0   rbd1701             image1701  -     /dev/rbd0

Unmapping a Block Device
========================

``rbd device unmap`` takes the device, for example ``/dev/rbd0``, or its udev
link, ``/dev/rbd/{pool-name}/{image-name}``:

.. prompt:: bash #

   rbd device unmap /dev/rbd/rbd1701/image1701

The command prints nothing on success. Afterwards, ``rbd device list`` no
longer shows the image, and prints nothing if no other image is mapped.

**The unmap fails with "rbd: unmap failed: (16) Device or resource busy".**
The device is still in use, for example by a mounted file system. Unmount the
file system, or stop the process that uses the device, then unmap it again.

**The unmap fails with "is not a block device".** The udev link does not
exist, for example because the image is not mapped. If ``rbd device list``
shows the image, unmap it by its name instead:
``rbd device unmap rbd1701/image1701``.

Troubleshooting a Failed Map
============================

**The map, or "rbd list", fails with "couldn't connect to the cluster!".** The
client host cannot connect to the cluster with its configuration file and
keyring. See Troubleshooting in :ref:`cephadm-client-setup`.

**The map prints "failed to load rbd kernel module", then fails with "(2) No
such file or directory".** The client host cannot load the ``rbd`` kernel
module. The ``modprobe`` error above that line gives the reason. If it begins
``modprobe: FATAL: Module rbd not found in directory``, the running kernel has
no ``rbd`` module installed. Use a kernel that has it, then map the image
again.

**The map fails at once with "failed to get mon address (possible ms_mode
mismatch)".** The output is::

  rbd: failed to get mon address (possible ms_mode mismatch)
  In some cases useful info is found in syslog - try "dmesg | tail".
  rbd: map failed: (2) No such file or directory

No Monitor has an address of the type that the map uses. From Tentacle 20.2.0
the map uses msgr2 by default (``ms_mode=prefer-crc``), so it fails when no
Monitor has a v2 address. Enable msgr2 on the Monitors (see :ref:`msgr2`), or
map with ``-o ms_mode=legacy``.

**The map fails at once with "(22) Invalid argument".** The output is::

  rbd: sysfs write failed
  In some cases useful info is found in syslog - try "dmesg | tail".
  rbd: map failed: (22) Invalid argument

The client kernel might be older than 5.11, which does not accept the
``ms_mode`` option that ``rbd device map`` always passes from Tentacle 20.2.0.
Upgrade the client kernel. See :ref:`linux-kernel`.

``rbd device map`` also fails when the client kernel lacks a feature that the
image or the cluster requires.

Image Features
--------------

**The map fails at once with "RBD image feature set mismatch".** The kernel
does not support a feature that is enabled on the image. The error names the
feature and, if the feature can be disabled, the command that disables it::

  rbd: sysfs write failed
  RBD image feature set mismatch. You can disable features unsupported by the kernel with "rbd feature disable rbd1701/image1701 journaling".
  In some cases useful info is found in syslog - try "dmesg | tail".
  rbd: map failed: (6) No such device or address

For the kernel support of each feature, see the "KRBD support" column of
the image features table in :ref:`rbd-config-ref`.

.. warning:: Disabling a feature turns it off for every client of the image, so
   check first that nothing depends on it. For example, disabling
   ``journaling`` deletes the image's journal, and in a pool whose mirror mode
   is ``pool`` it also stops mirroring the image. In a pool whose mirror mode
   is ``image``, disabling ``journaling`` fails while journal-based mirroring
   is enabled for the image.

Disable the feature, then map the image again:

.. prompt:: bash #

   rbd feature disable rbd1701/image1701 journaling

The command prints nothing on success.

Cluster Features
----------------

**The map appears to hang for about 60 seconds, then fails with "(110)
Connection timed out".** The output is::

  rbd: sysfs write failed
  In some cases useful info is found in syslog - try "dmesg | tail".
  rbd: map failed: (110) Connection timed out

The kernel lacks a feature that the cluster requires of its clients, so the
Monitors refuse the connection. The client keeps retrying until the map fails.
The kernel log names the missing feature bits:

.. prompt:: bash #

   dmesg | tail

The output includes lines such as these::

  libceph: RADOS feature set mismatch: server's required > my supported 0x2f018fb87aa4aafe, missing 0x80000000
  libceph: mon0 (2)192.168.1.1:3300 missing required protocol features

In this example, ``missing 0x80000000`` is bit 31, the part of the
``SERVER_REEF`` feature mask that the kernel lacks. For the names of the
other bits, see ``src/include/ceph_features.h``.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Missing feature
     - What to do
   * - ``SERVER_REEF``
     - The cluster requires it of its clients while the
       :term:`OSD map <Cluster Map>` holds ``pg-upmap-primary`` mappings. No
       kernel client supports ``pg-upmap-primary`` yet, so a newer kernel does
       not help. If the balancer is in ``read`` or ``upmap-read`` mode, first
       switch it to a mode that does not use ``pg-upmap-primary``, so that it
       does not add the mappings back. Then remove the mappings. See "Unable
       to Use Kernel Client" in :ref:`read_balancer`.
   * - Support for the cluster's :term:`CRUSH` tunables
     - Upgrade the client kernel to one that has it, or set a tunables profile
       that the kernel supports. Setting a profile moves data. See
       :ref:`crush-map-tunables`.
   * - ``CRUSH_MSR``
     - The cluster requires it of its clients while its CRUSH map holds an MSR
       rule or non-default MSR tunables. No kernel client supports
       ``CRUSH_MSR`` yet, so a newer kernel does not help. See
       :ref:`rados-crush-msr-rules`.
   * - ``SERVER_VAMPIRE``
     - The cluster requires it of its clients while any of its pools is being
       migrated. No kernel client supports ``SERVER_VAMPIRE`` yet, so a newer
       kernel does not help. See :ref:`migratepool`.
   * - Any other feature
     - Upgrade the client kernel to one that has it.

Next Steps
==========

- Create a file system on the device and mount it. See :ref:`quick-rbd`.
- Map the image automatically at boot. See the :ref:`rbdmap manpage <rbdmap>`.

Additional Resources
====================

- :doc:`rados-rbd-cmds`
- :ref:`rbd-exclusive-locks`
- :ref:`rbd-config-ref`
- :ref:`user-management`
- :doc:`rbd manpage </man/8/rbd>`
