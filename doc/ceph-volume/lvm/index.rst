.. _ceph-volume-lvm:

``lvm``
=======

.. meta::
   :description: The ceph-volume lvm subcommands that prepare, activate, create and list OSDs, migrate BlueFS data, and attach DB and WAL volumes, with links to the systemd units and LVM internals.
   :ceph-page-type: assembly

Implements the functionality needed to deploy OSDs from the ``lvm`` subcommand:
``ceph-volume lvm``

**Command Line Subcommands**

* :ref:`ceph-volume-lvm-prepare`

* :ref:`ceph-volume-lvm-activate`

* :ref:`ceph-volume-lvm-create`

* :ref:`ceph-volume-lvm-list`

* :ref:`ceph-volume-lvm-migrate`

* :ref:`ceph-volume-lvm-newdb`

* :ref:`ceph-volume-lvm-newwal`

.. not yet implemented
.. * :ref:`ceph-volume-lvm-scan`

**Internal functionality**

There are other aspects of the ``lvm`` subcommand that are internal and not
exposed to the user. These sections explain how these pieces work together,
clarifying the workflows of the tool.

:ref:`Systemd Units <ceph-volume-lvm-systemd>` |
:ref:`lvm <ceph-volume-lvm-api>`
