==========================
 Kernel Module Operations
==========================

.. index:: Ceph Block Device; kernel module

.. important:: To use kernel module operations, you must have a running Ceph cluster.

Get a List of Images
====================

To mount a block device image, first return a list of the images. ::

	rbd list

Map a Block Device
==================

.. note:: From Tentacle, ``rbd device map`` uses msgr2 by default and always
   passes the ``ms_mode`` option to the kernel. The client kernel must accept
   that option: Linux 5.11 or later, or a distribution kernel that has it.
   With an older kernel, the map fails with
   ``rbd: map failed: (22) Invalid argument``. The Monitors must also have v2
   addresses. If no Monitor has one, the map fails with
   ``rbd: failed to get mon address (possible ms_mode mismatch)``. See
   :ref:`msgr2`.

Use ``rbd`` to map an image. You must specify the
image name. The pool name defaults to ``rbd`` and the user to ``client.admin``.
``rbd`` will load the RBD kernel module on your behalf if it's not already
loaded. ::

  sudo rbd device map {pool-name}/{image-name} --id {user-name}

For example:: 

  sudo rbd device map rbd/myimage --id admin
 
If you use :ref:`CephX <user-management>` authentication and the key is not in a
keyring at a default path, you must also specify a secret.  It may come
from a keyring or a file containing the secret. ::

  sudo rbd device map rbd/myimage --id admin --keyring /path/to/keyring
  sudo rbd device map rbd/myimage --id admin --keyfile /path/to/file


Show Mapped Block Devices
=========================

To show mapped block device images with the ``rbd`` command,
specify the ``device list`` arguments. ::

	rbd device list


Unmapping a Block Device
========================

To unmap a block device image with the ``rbd`` command, specify the
``device unmap`` arguments and the device, for example ``/dev/rbd0``, or its
udev link ``/dev/rbd/{poolname}/{imagename}``. ::

	sudo rbd device unmap /dev/rbd/{poolname}/{imagename}

For example::

	sudo rbd device unmap /dev/rbd/rbd/foo

Troubleshooting a Failed Map
============================

``rbd device map`` fails when the client kernel lacks a feature that the image
or the cluster requires. The two cases fail differently.

Image Features
--------------

If the kernel does not support a feature that is enabled on the image, the map
fails at once. The error names the feature and the command that disables it::

  rbd: sysfs write failed
  RBD image feature set mismatch. You can disable features unsupported by the kernel with "rbd feature disable mypool/myimg journaling".
  In some cases useful info is found in syslog - try "dmesg | tail".
  rbd: map failed: (6) No such device or address

Disabling a feature turns it off for every client of the image, so check first
that nothing depends on it. For example, disabling ``journaling`` deletes the
image's journal, and in a pool whose mirror mode is ``pool`` it also stops
mirroring the image.

Then disable the feature and map the image again:

.. prompt:: bash $

   rbd feature disable mypool/myimg journaling

Cluster Features
----------------

If the kernel lacks a feature that the cluster requires of its clients, for
example support for the cluster's CRUSH tunables, the Monitors refuse the
connection. The client keeps retrying, so the map appears to hang for about 60
seconds before it fails::

  rbd: sysfs write failed
  In some cases useful info is found in syslog - try "dmesg | tail".
  rbd: map failed: (110) Connection timed out

The kernel log names the missing feature bits:

.. prompt:: bash $

   sudo dmesg | tail

::

  libceph: RADOS feature set mismatch: server's required > my supported 0x2f018fb87aa4aafe, missing 0x80000000
  libceph: mon0 (2)192.168.1.1:3300 missing required protocol features

In this example, ``missing 0x80000000`` is bit 31, the part of the
``SERVER_REEF`` feature mask that the kernel lacks (see
``src/include/ceph_features.h``). The cluster requires ``SERVER_REEF`` of its
clients while the OSD map holds ``pg-upmap-primary`` mappings. No kernel client
supports ``pg-upmap-primary`` yet, so a newer kernel does not help here. If the
balancer is in ``read`` or ``upmap-read`` mode, first switch it to a mode that
does not use ``pg-upmap-primary``, so that it does not add the mappings back.
Then remove the mappings. See :ref:`read_balancer`.

For other missing features, upgrade the client kernel to one that has them.

If the missing feature comes from the CRUSH tunables, you can instead set a
tunables profile that the kernel supports, but this moves data. See
:ref:`crush-map-tunables`.
