scan
====
Discover Ceph volumes that ``ceph-volume`` previously prepared by inspecting
the system's logical volumes and their LVM tags.

As part of the :ref:`ceph-volume-lvm-prepare` process, logical volumes receive
tags that identify the OSD and related devices. A working ``scan`` command
would use those tags to rebuild inventory after a host reinstall or when
importing disks.

.. note::

   This subcommand is **not yet implemented**. Until it exists, use
   ``ceph-volume lvm list`` and LVM tooling (``lvs -o+lv_tags``) to inspect
   prepared volumes.
