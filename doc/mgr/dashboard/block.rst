.. _dashboard-block:

====================
Manage Block Storage
====================

.. meta::
   :description: Use the Ceph Dashboard to create RBD images and snapshots, mirror images to another cluster, and set up NVMe/TCP.
   :ceph-page-type: procedure

Create an image
---------------

You need a pool with the ``rbd`` application. See
:ref:`dashboard-manage-cluster`.

#. Go to **Block** > **Images** and choose **Create**.
#. Enter a name, choose the pool and enter the size, for example ``100GiB``.
#. Optionally, open the advanced settings to change features, striping or QoS
   limits.
#. Submit the form.

To keep the image data on an erasure-coded pool:

* In Vampire and later, choose an erasure-coded pool that has *EC
  optimizations* enabled as the pool of the image.
* In earlier releases, choose a replicated pool, select **Use a dedicated data
  pool**, and choose the erasure-coded pool as the data pool.

Take and use snapshots
----------------------

Select an image in **Block** > **Images** and open its snapshots. From there you
can create, rename, protect, clone, copy and delete snapshots, or roll the image
back to one. Rolling back overwrites the current content of the image. See
:ref:`rbd-snapshot`.

Images that you move to the trash are listed on the **Trash** tab, where you can
restore them.

Mirror images to another cluster
--------------------------------

#. On the first cluster, go to **Block** > **Mirroring** and choose **Create
   Bootstrap Token**. Choose the pools and copy the token.
#. On the second cluster, choose **Import Bootstrap Token** and paste the token.
#. When you create or edit an image, select **Mirroring** and choose the mode.

Both clusters need a running ``rbd-mirror`` service for two-way mirroring. See
:ref:`rbd-mirroring`.

.. _dashboard-nvmeof:

Share images over NVMe/TCP
--------------------------

Hosts can use RBD images as NVMe disks, without a Ceph client. Go to **Block** >
**NVMe/TCP** and create these in order:

#. **Gateway group**: choose a name and the hosts that run the gateways. Use at
   least two so that hosts keep their access if one gateway stops.
#. **Subsystem**: follow the wizard to choose the listeners, which hosts may
   connect, and how they authenticate.
#. **Namespace**: choose the subsystem and create an image, or choose one that
   already exists.

.. image:: ../../images/dashboard/ceph-dashboard-nvme-tcp.png
   :alt: The NVMe over Fabrics page with a three-step setup guide and the list of gateway groups

In Vampire and later, a setup guide on this page shows which step comes next, and
you can edit gateway groups after you create them.

To connect a host, see :ref:`ceph-nvmeof`.

iSCSI
-----

.. include:: /rbd/iscsi-deprecation.inc.rst

To manage iSCSI targets in the Dashboard, see :ref:`dashboard-iscsi-management`.
