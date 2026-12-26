.. _ceph-volume-zfs:

``zfs``
=======

.. meta::
   :description: The ceph-volume zfs subcommand for FreeBSD, meant for OSDs that use ZFS pools and zvols as block storage, with links to the pages on inventory, prepare, activate, list and zap.
   :ceph-page-type: assembly

Implements the functionality needed to deploy OSDs on FreeBSD using ZFS
pools and zvols as the underlying block storage:
``ceph-volume zfs``

**Command Line Subcommands**

.. toctree::
   :maxdepth: 1

   inventory
   prepare
   activate
   list
   zap

**Internal functionality**

There are other aspects of the ``zfs`` subcommand that are internal and not
exposed to the user directly. These sections explain how the pieces work
together, clarifying the workflows of the tool.

:ref:`zfs <ceph-volume-zfs-api>`

