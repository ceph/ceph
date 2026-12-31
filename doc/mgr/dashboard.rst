.. _mgr-dashboard:

==============
Ceph Dashboard
==============

.. meta::
   :description: Monitor and manage a Ceph cluster in your web browser: guides for everyday tasks, setup, access control and troubleshooting.
   :ceph-page-type: assembly

The Ceph Dashboard lets you monitor and manage your cluster in a web browser. It
is part of Ceph: a :ref:`ceph-manager-daemon` module serves it, so there is
nothing else to install on your computer.

.. toctree::
   :hidden:
   :caption: Use the Dashboard

   Get started <dashboard/getting-started>
   Check cluster health <dashboard/overview>
   Hosts, disks, OSDs and pools <dashboard/cluster>
   Block storage <dashboard/block>
   File storage <dashboard/file>
   Object storage <dashboard/object>
   Alerts and logs <dashboard/observability>
   Services, upgrades and settings <dashboard/administration>

.. toctree::
   :hidden:
   :caption: Set up the Dashboard

   Address, certificates and proxy <dashboard/network>
   Users and roles <dashboard/users>
   Single sign-on <dashboard/sso>
   Charts and alerts <dashboard/monitoring>
   Object, iSCSI and NFS services <dashboard/gateways>
   Features and auditing <dashboard/customize>
   Troubleshooting <dashboard/troubleshooting>

.. image:: ../images/dashboard/ceph-dashboard-overview.png
   :alt: The Ceph Dashboard Overview page on a healthy cluster

**New here?** Start with :ref:`dashboard-getting-started`.

What do you want to do?
-----------------------

.. list-table::
   :header-rows: 1
   :widths: 60 40

   * - Task
     - Guide
   * - See if the cluster is healthy and how full it is
     - :ref:`dashboard-overview`
   * - Add hosts, replace a disk, create a pool
     - :ref:`dashboard-manage-cluster`
   * - Create RBD images, mirror them, or share them over NVMe/TCP
     - :ref:`dashboard-block`
   * - Create file systems, mirror them, or share them over NFS or SMB
     - :ref:`dashboard-file`
   * - Manage buckets, users, tiering and multisite
     - :ref:`dashboard-object`
   * - Look into an alert, silence it, or read the logs
     - :ref:`dashboard-observability`
   * - Deploy a service, upgrade, or connect several clusters
     - :ref:`dashboard-administration`
   * - Give people access
     - :ref:`dashboard-user-role-management`
   * - Fix a problem with the Dashboard itself
     - :ref:`dashboard-troubleshooting`

.. note::

   What you see depends on your role, on the services in your cluster, and on the
   release. These pages describe the latest development version and say when a
   feature needs a certain release. To read about the release that you use,
   choose its version of this documentation.

Set up the Dashboard
--------------------

If cephadm deployed your cluster, most of this is done for you.

* :ref:`Address, TLS certificates and proxy <dashboard-network>`

* :ref:`Single sign-on <dashboard-sso>` with SAML 2.0 or OAuth2

* .. _enabling-the-embedding-of-grafana-dashboards:

  :ref:`Grafana charts <dashboard-grafana>`

* .. _enabling-prometheus-alerting:

  :ref:`Prometheus alerts <dashboard-alerting>`

* .. _enabling-the-object-gateway-management-frontend:

  :ref:`Object Gateway <dashboard-enabling-object-gateway>`

* .. _enabling-iscsi-management:

  :ref:`iSCSI <dashboard-iscsi-management>`

* .. _configuring-nfs-ganesha-in-the-dashboard:

  :ref:`NFS <dashboard-nfs-ganesha-management>`

* :ref:`Feature toggles, message of the day and auditing <dashboard-customize>`

Understand the Overview page
----------------------------

* .. _dashboard-landing-page-status:

  :ref:`Health <dashboard-overview-status>`

* .. _dashboard-landing-page-capacity:

  :ref:`Storage <dashboard-overview-capacity>`

* .. _dashboard-landing-page-performance:

  :ref:`Performance <dashboard-overview-performance>`

Automate with the REST API
--------------------------

Almost everything in the Dashboard is also available through the
:ref:`Ceph RESTful API <mgr ceph api>`. A running Dashboard serves interactive
API documentation: choose the help icon at the top right and then **API**.

Get involved
------------

* Ask a question or share an idea in the ``#ceph-dashboard`` channel on `Slack
  <https://ceph.io/en/community/connect/>`_.
* `Report a bug or ask for a feature
  <https://tracker.ceph.com/projects/dashboard/issues/new>`_ on the tracker.
* Help to build it: see :ref:`dashdevel`.

The Dashboard began as a read-only view in Luminous. Its management features
grew out of the openATTIC project, started by a team at SUSE and carried on by
the Ceph community.
