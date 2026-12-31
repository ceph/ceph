.. _dashboard-manage-cluster:

===================================
Manage Hosts, Disks, OSDs and Pools
===================================

.. meta::
   :description: Use the Ceph Dashboard to add hosts, create and remove OSDs, wipe disks, and create replicated or erasure-coded pools.
   :ceph-page-type: procedure

The pages in the **Cluster** menu manage the hardware and the pools that all
other storage is built on. Adding hosts, creating or deleting OSDs, and the
**Physical disks** page need an orchestrator such as :ref:`cephadm`.

Add a host
----------

#. :ref:`Copy the cluster's SSH key to the host <cephadm-adding-hosts>`.
#. Go to **Cluster** > **Hosts** and choose **Add**.
#. Enter the host name. To add several hosts at once, enter a comma-separated
   list or a range, such as ``node-[01-03]``.
#. Optionally, enter the network address and choose labels.
#. Submit the form.

Take a host out of service
--------------------------

Select the host in **Cluster** > **Hosts** and choose an action:

* **Enter Maintenance** stops the host's services for a while, for example to
  replace a part. Choose **Exit Maintenance** when you are done.
* **Start Drain** moves the data and services to other hosts. Choose
  **Remove** after the drain has finished.

In Vampire and later, the drain dialog can also wipe the disks. See
:ref:`dashboard-wipe-osd-disks`.

Create OSDs
-----------

#. Go to **Cluster** > **OSDs** and choose **Create**.
#. Keep **Automatic** to use the recommended profile, or choose **Manual
   selection** to pick the devices for data, DB and WAL yourself.
#. Check the summary and submit the form.

If no devices are offered, open **Cluster** > **Physical disks**. A disk can be
used only if it has a check mark in the **Available** column.

Change an OSD
-------------

Select an OSD in **Cluster** > **OSDs** and open the actions menu. You can mark it
in, out, down or lost, reweight it, scrub it, set flags, or change its device
class with **Edit**. To choose how fast the cluster recovers, or to configure
scrubbing for all OSDs, use the cluster-wide actions on the same page.

.. _dashboard-delete-osd:

Remove or replace an OSD
------------------------

#. Go to **Cluster** > **OSDs**, select the OSD and choose **Delete**.
#. To give the replacement the same ID, select **Preserve OSD ID(s) for
   replacement**.
#. Confirm the deletion.

The Dashboard first checks whether the OSD is safe to remove. Ceph then moves
the data to other OSDs, which can take a while, and removes the OSD.

.. _dashboard-wipe-osd-disks:

Wipe the disks of removed OSDs
------------------------------

A disk keeps the layout of its old OSD, so Ceph can't use it again until it has
been wiped (*zapped*). In Vampire and later, select **Wipe OSD disks** when you
delete an OSD or drain a host.

.. image:: ../../images/dashboard/ceph-dashboard-delete-osd.png
   :alt: The Delete OSD dialog with the Wipe OSD disks option selected

.. warning::

   Host drain removes OSDs that have already failed without waiting for their
   data to be safe elsewhere. If a failed OSD might hold the last copy of some
   data, do not wipe its disk.

* If a managed OSD service matches the wiped disk, the orchestrator creates a
  new OSD on it. To prevent this, set the service to unmanaged first. See
  :ref:`cephadm-osd-declarative`.
* Wiping is not secure erasure. It clears what Ceph needs to reuse the disk and
  does not overwrite all the data.

To check the result, go to **Cluster** > **Physical disks**. The disk is ready
when it has a check mark under **Available** and no OSD.

.. image:: ../../images/dashboard/ceph-dashboard-physical-disks.png
   :alt: The Physical Disks page, where the wiped disk is marked as available

Create a pool
-------------

#. Go to **Cluster** > **Pools** and choose **Create**.
#. Enter a name and choose the pool type:

   * **replicated** keeps full copies of the data.
   * **erasure** splits the data and adds coding chunks, which uses less raw
     space. Choose an erasure code profile, or create one from the form.

#. Under **Applications**, choose what will use the pool, for example ``rbd``.
#. Optionally, set compression and quotas.
#. Submit the form.

For help with the choices, see :ref:`rados_pools` and :ref:`ecpool`.

.. note::

   Pools can be deleted only if ``mon_allow_pool_delete`` is ``true``. The
   **Delete** action is disabled otherwise.

Other pages in this menu
------------------------

* **CRUSH map** shows how hosts and OSDs are arranged.
* **Monitors** shows which Monitors are in quorum and their addresses.
* **Physical disks** can also blink the light of a drive so that you can find
  it: select the disk and choose **Identify**.

To see drive health and SMART data, open the OSD or the host. This needs
:ref:`device monitoring <enabling-monitoring>`.
