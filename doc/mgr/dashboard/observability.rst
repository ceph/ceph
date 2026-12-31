.. _dashboard-observability:

=========================
Work with Alerts and Logs
=========================

.. meta::
   :description: Use the Ceph Dashboard to look into active alerts, silence them during maintenance, and read cluster, audit and service logs.
   :ceph-page-type: procedure

Look into an alert
------------------

#. Go to **Observability** > **Alerts**. The **Active Alerts** tab lists what is
   firing now.
#. Filter by severity or state, or search for a name.
#. Expand an alert to see its details. In Vampire and later, choose **Learn
   more** to open the documentation for that alert.

The **Alert Rules** tab shows every rule, including those that are not firing.

If the page asks you to configure Prometheus or Alertmanager, see
:ref:`dashboard-monitoring`.

Silence alerts during maintenance
---------------------------------

#. On the **Active Alerts** tab, select an alert and choose **Create Silence**.
   To start from an empty form, use the **Silences** tab.
#. Set how long the silence lasts, and leave a comment for your colleagues.
#. Check the matchers. The form tells you which alerts they match.
#. Submit the form.

The silence ends by itself. To end it early, select it on the **Silences** tab
and choose **Expire**.

Read the logs
-------------

Go to **Observability** > **Logs**:

* **Cluster Logs** shows events and health changes.
* **Audit Logs** shows which commands were run.
* **Service instance logs** shows the logs of each service. It needs the
  ``loki`` and ``alloy`` services, see :ref:`centralized-logging`.

Filter by priority, keyword, date and time range.

See your notifications
----------------------

The bell at the top of the page keeps the messages that the Dashboard has shown
you, such as finished tasks and errors.
