.. _dashboard-file:

===================
Manage File Storage
===================

.. meta::
   :description: Use the Ceph Dashboard to create file systems and subvolumes, mirror CephFS to another cluster, and share files over NFS and SMB.
   :ceph-page-type: procedure

Create a file system
--------------------

#. Go to **File** > **File systems** and choose **Create**.
#. Enter a name and choose where the MDS service runs.
#. Optionally, select **Use existing pools**. Ceph creates the pools for you
   otherwise.
#. Submit the form.

Select the file system to work with its subvolumes, subvolume groups, snapshots,
snapshot schedules and clients. To use it from a client:

* **Authorize** gives a Ceph user access to a directory.
* **Attach** shows the commands that mount it.

.. _dashboard-cephfs-mirroring:

Mirror a file system to another cluster
---------------------------------------

CephFS mirroring copies snapshots of the directories that you choose to another
cluster. Setting it up in the Dashboard needs Vampire or later on both clusters,
and a ``cephfs-mirror`` service on the source cluster.

#. On the receiving cluster, go to **File** > **Mirroring** and choose
   **Prepare to receive**. Choose the file system, enter a user name and a site
   name, and generate the token.
#. On the source cluster, go to **File** > **Mirroring**, choose **Set up
   mirroring**, choose the file system and paste the token.
#. Select the file system and choose **Add mirror path**. Choose the directories
   and a snapshot schedule, check the summary and finish.

.. note::

   Treat the token like a password. It lets another cluster write to the file
   system.

.. image:: ../../images/dashboard/ceph-dashboard-cephfs-mirroring.png
   :alt: The Filesystem Mirroring page with cards to set up mirroring and a list of mirrored file systems

Select a file system to see its destination and last sync. On the **Mirror
paths** tab, select a path to see its progress and the time that is left. To
follow one snapshot, mark it as a checkpoint. See
:ref:`cephfs-mirroring`.

.. _dashboard-nfs:

Share files over NFS
--------------------

First you need an NFS cluster, which is the service that clients connect to:

#. Go to **File** > **NFS** and choose **Create**.
#. Enter a name and choose the protocol version and the port.
#. Optionally, select **Enable high availability** and enter a virtual IP address.
   If a host fails, another one takes over this address.
#. Submit the form.

Before Vampire, create the NFS cluster in **Administration** > **Services**
instead.

Then create a share on the same page: choose the cluster, the file system and
the path, and the *pseudo path* that clients mount. NFS shares can also be backed by buckets: go to
**Object** > **NFS**.

See :ref:`mgr-nfs` for the options.

.. _dashboard-smb:

Share files over SMB
--------------------

#. Go to **File** > **SMB** and create a cluster. Choose **Active Directory** to
   use your domain accounts, or **User** for accounts that you list yourself.
#. Create a share: choose the volume, the subvolume and the path.
#. Optionally, in Umbrella and later, limit how much of the cluster's bandwidth
   the share can use.

In Vampire and later, you can also share a bucket: go to **Object** > **SMB**.

See :ref:`mgr-smb` for the options.
