.. _dashboard-administration:

======================================
Manage Services, Upgrades and Settings
======================================

.. meta::
   :description: Use the Ceph Dashboard to deploy services, check certificates, upgrade the cluster, change configuration options, and connect several clusters.
   :ceph-page-type: procedure

Deploy a service
----------------

Services such as gateways, monitoring and MDS are deployed by the orchestrator.

#. Go to **Administration** > **Services** and choose **Create**.
#. Choose the service type and enter a name.
#. Choose where it runs: on a number of hosts, on hosts that you name, or on
   hosts with a label.
#. Fill in the settings of that service and submit the form.

Select a service to see its instances and events, or to restart, stop or
redeploy an instance.

Check certificates
------------------

In Umbrella and later, the **Certificate Status** column in **Administration** >
**Services** shows which certificates are valid, about to expire or expired. See
:ref:`orchestrator-cli-cert-management`.

.. _dashboard-upgrade:

Upgrade the cluster
-------------------

#. Go to **Administration** > **Upgrade** and check the current version.
#. Check that the cluster is healthy and has at least two Managers. The
   Dashboard moves to the other Manager while the first one is upgraded.
#. Choose **Upgrade to** *version*, or **Select another version**. If the page says
   that the cluster is up to date but you want to install a certain release,
   choose **Upgrade using custom image** and enter the image.
#. Follow the progress on the same page. You can pause, resume or stop the
   upgrade.

Read the release notes and :ref:`the upgrade guide <cephadm-upgrade>` before you start.

Change a configuration option
-----------------------------

#. Go to **Administration** > **Configuration** and search for the option.
#. Select it to read its description, default and current value.
#. Choose **Edit** and set a value for all daemons or for one type of daemon.

Manage Ceph users and Manager modules
-------------------------------------

* **Administration** > **Ceph users** manages the keys that clients and
  services use. These are not Dashboard users, see
  :ref:`dashboard-user-role-management` for those.
* **Administration** > **Manager modules** turns modules on and off and changes
  their settings.

.. _dashboard-multi-cluster:

Manage several clusters
-----------------------

One Dashboard can connect to others, so that you can watch them together and
switch between them:

#. In the Dashboard that you want to use as the hub, go to **Multi-cluster** >
   **Manage clusters** and choose **Connect**.
#. Enter the address of the other Dashboard, a name for the cluster, and the
   user name and password of a user there.
#. Choose how long the connection lasts, and submit the form.

To move to another cluster, use the cluster menu at the top of the page. When a
connection expires, choose **Reconnect**.
