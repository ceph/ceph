scan
====

.. meta::
   :description: The status of the ceph-volume lvm scan subcommand, which is not yet implemented, and the commands to use instead to inspect volumes prepared by ceph-volume lvm prepare.
   :ceph-page-type: reference

.. note::

   This subcommand is **not yet implemented**. Use ``ceph-volume lvm list``
   and LVM tooling (``lvs -o+lv_tags``) to inspect volumes prepared by
   :ref:`ceph-volume-lvm-prepare`.
