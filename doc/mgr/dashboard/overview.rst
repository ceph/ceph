.. _dashboard-overview:

====================
Check Cluster Health
====================

.. meta::
   :description: Read the Ceph Dashboard Overview page: cluster health, alerts, storage use and trends, and performance.
   :ceph-page-type: reference

The *Overview* page is the landing page of the Ceph Dashboard. It shows the
health of the cluster, active alerts, storage usage and performance at a glance,
and links to the pages with more detail.

.. note::

   This section describes the landing page of Umbrella and later releases. For
   earlier releases, see the documentation of that release.

.. image:: ../../images/dashboard/ceph-dashboard-overview.png
   :alt: The Ceph Dashboard Overview page on a healthy cluster

Storage trends, performance charts and alerts require the monitoring stack
(Prometheus and Alertmanager). See :ref:`dashboard-alerting`.

.. _dashboard-overview-status:

Health
------
Shows the state of the cluster as *Healthy*, *Warning* or *Critical*, together with
the cluster FSID and the Ceph version.

If health checks are active, the number of *Health incidents* is displayed. Click
it to list each health check and its message.

.. image:: ../../images/dashboard/ceph-dashboard-health-incidents.png
   :alt: The Ceph Dashboard Health incidents panel listing active health checks

The tabs of this card show more detail:

* **Systems**: Status of the Monitors, Managers, OSDs and nodes.
* **Hardware**: Status of the hardware components. This tab is displayed only if
  :ref:`hardware monitoring <hardware-monitoring>` is enabled.
* **Data resiliency**: Availability and replication of the data, with the
  percentage of placement groups that are active and clean and the states that
  lower it.

.. image:: ../../images/dashboard/ceph-dashboard-systems.png
   :alt: The Systems tab of the Ceph Dashboard Overview page

.. image:: ../../images/dashboard/ceph-dashboard-data-resiliency.png
   :alt: The Data resiliency tab of the Ceph Dashboard Overview page

Click *See all PGs states* in the *Data resiliency* tab to list the number of
placement groups in each state, and the client and recovery throughput.

.. image:: ../../images/dashboard/ceph-dashboard-pg-states.png
   :alt: The Ceph Dashboard panel listing the state of all placement groups

System Alerts
-------------
Shows the number of active alerts, grouped by severity. Click a severity to open
the list of active alerts filtered by that severity.

.. image:: ../../images/dashboard/ceph-dashboard-alerts.png
   :alt: The Ceph Dashboard System alerts card with critical and warning alerts

.. _dashboard-overview-capacity:

Storage Overview
----------------
* **Used capacity**: Raw capacity used out of the total physical capacity provided
  by the OSDs, broken down into block, file system, object and system metadata.
* **High storage usage**: Displayed when the used capacity reaches the ``nearfull``
  ratio of the OSDs.
* **Capacity critically low**: Displayed when the used capacity reaches the ``full``
  ratio of the OSDs.
* **Consumption trend**: Used capacity over the last seven days.
* **Estimated time until full** and **Average consumption**: Estimates based on the
  average daily consumption over the last seven days.

.. image:: ../../images/dashboard/ceph-dashboard-storage.png
   :alt: The Ceph Dashboard Storage overview card with the consumption trend

.. _dashboard-overview-performance:

Performance
-----------
Shows reads and writes for a selected time span, from the last 5 minutes to the
last 30 days:

* **IOPS (Input/Output Operations Per Second)**: Number of read and write operations.
* **Latency**: Amount of time that it takes to process a read or a write request.
* **Throughput**: Amount of data that is read or written per second.

.. image:: ../../images/dashboard/ceph-dashboard-performance.png
   :alt: The Ceph Dashboard IOPS, latency and throughput charts
