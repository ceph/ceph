.. _dashboard-object:

=====================
Manage Object Storage
=====================

.. meta::
   :description: Use the Ceph Dashboard to manage Object Gateway users, accounts, buckets, storage classes, tiering, notifications and multisite.
   :ceph-page-type: procedure

The pages in the **Object** menu need a running Object Gateway (RGW) service. If
you have none, create one in **Administration** > **Services**. If the pages
can't reach it, see :ref:`dashboard-enabling-object-gateway`.

Users, accounts and buckets
---------------------------

* **Users**: go to **Object** > **User management** and choose **Create**. You
  can set quotas, rate limits, keys and capabilities for each user.
* **Accounts** group users and their buckets under one owner. Use the
  **Accounts** tab on the same page, and see :ref:`radosgw-account`.
* **Buckets**: go to **Object** > **Buckets** and choose **Create**. Object
  locking can be enabled only when you create the bucket. You can change
  versioning, encryption and policies later.

If you have more than one gateway, choose the one to work with at the top of the
page.

Move old data to cheaper storage
--------------------------------

#. Go to **Object** > **Storage class** and create a storage class. It can use a
   local pool or a cloud service.
#. Go to **Object** > **Buckets**, select the bucket and choose **Tiering**.
   Choose the storage class and when objects move to it.

See :ref:`storage_classes` and :ref:`radosgw-cloud-transition`.

Send events when objects change
-------------------------------

#. Go to **Object** > **Notification destination** and create a destination,
   such as an HTTP endpoint, a Kafka topic or an AMQP exchange.
#. Go to **Object** > **Buckets**, open the bucket and choose
   **Notifications**. Create a notification that uses the destination.

See :ref:`radosgw-notifications`.

.. _dashboard-multisite:

Replicate to another site
-------------------------

Go to **Object** > **Multi-site** and choose **Setup Multi-site Replication**.
The wizard creates the realm, zonegroup and zone, and a token for the second
site. If the second cluster is already connected in **Multi-cluster**, the
wizard can set it up too.

The **Overview** page of the **Object** menu shows whether the sites are in
sync. To replicate only some buckets, use the **Sync Policy** tab. See
:ref:`multisite`.
