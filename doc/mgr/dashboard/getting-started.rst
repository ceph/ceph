.. _dashboard-getting-started:

==============================
Get Started with the Dashboard
==============================

.. meta::
   :description: Turn on the Ceph Dashboard in cephadm, Rook and manually deployed clusters, sign in for the first time, and add storage.
   :ceph-page-type: procedure

This page takes you from a running cluster to your first look at the Dashboard.
How you turn it on depends on how the cluster was deployed:

.. list-table::
   :header-rows: 1
   :widths: 32 68

   * - Your cluster
     - What to do
   * - :ref:`cephadm <dashboard-start-cephadm>`
     - Nothing. The Dashboard is on, and the installer prints the login.
   * - :ref:`Rook <dashboard-start-rook>`
     - Check one setting, read the password from a secret, and make the
       Dashboard reachable from outside Kubernetes.
   * - :ref:`Packages, Puppet, Juju or your own scripts <dashboard-start-manual>`
     - Install a package, enable the module, and create a certificate and a user.

.. _dashboard-start-cephadm:

Clusters deployed with cephadm
------------------------------

:ref:`cephadm bootstrap <cephadm_deploying_new_cluster>` turns on the Dashboard
with a self-signed certificate, creates the ``admin`` user, and deploys
Prometheus, Alertmanager and Grafana for the charts and alerts. Near the end of
its output, you find the login:

.. code-block:: none

   Ceph Dashboard is now available at:

                URL: https://host1701:8443/
               User: admin
           Password: <generated password>

Open the address and :ref:`sign in <dashboard-sign-in>`.

If you no longer have the password, write a new one to a file and set it:

.. prompt:: bash #

   ceph dashboard ac-user-set-password admin -i <file-containing-password>

If the cluster was bootstrapped with ``--skip-dashboard``, enable the Dashboard
as described in :ref:`dashboard-start-manual`. You don't need to install the
package, because the container image includes it.

To reach the Dashboard, Grafana and Prometheus at one address that stays the same
when another Manager takes over, deploy the :ref:`management gateway
<deploy-cephadm-mgmt-gateway>`.

.. _dashboard-start-rook:

Clusters deployed with Rook
---------------------------

Rook turns on the Dashboard if the ``CephCluster`` resource says so. The example
manifests do this already:

.. code-block:: yaml

   spec:
     dashboard:
       enabled: true

#. Read the password of the ``admin`` user from the secret that Rook creates.
   This example uses the ``rook-ceph`` namespace:

   .. prompt:: bash $

      kubectl -n rook-ceph get secret rook-ceph-dashboard-password -o jsonpath="{['data']['password']}" | base64 --decode && echo

#. Make the Dashboard reachable from your computer. For a quick look, forward its
   port:

   .. prompt:: bash $

      kubectl -n rook-ceph port-forward service/rook-ceph-mgr-dashboard 8443:8443

   For permanent access, use an ingress, a load balancer or a node port.

#. Open https://localhost:8443 and :ref:`sign in <dashboard-sign-in>`.

Change the port, the certificate and the URL prefix in the ``CephCluster``
resource, not with ``ceph`` commands. Rook implements only some of the
orchestrator functions, so use the Rook operator to add or remove OSDs. The
**Physical disks** page needs the :ref:`Rook module <mgr-rook>` and Rook's
discovery daemon.

For all the options, see the `Rook documentation
<https://rook.io/docs/rook/latest/Storage-Configuration/Monitoring/ceph-dashboard/>`_.

.. _dashboard-start-manual:

Other deployments
-----------------

Use these steps for clusters that you installed :ref:`manually
<install-manual>`, or with Puppet, Juju or your own scripts. If your deployment
tool has an option for the Dashboard, use that instead.

If you build Ceph from source, see :ref:`dashdevel` instead.

#. Install the ``ceph-mgr-dashboard`` package on every host that runs a Manager,
   because any of them can become active. On RPM-based systems:

   .. prompt:: bash #

      dnf install ceph-mgr-dashboard

   On Debian and Ubuntu:

   .. prompt:: bash #

      apt install ceph-mgr-dashboard

#. Enable the Dashboard:

   .. prompt:: bash #

      ceph mgr module enable dashboard

#. Create a certificate. A self-signed one is enough to get going. For
   production, use one from a certificate authority, see
   :ref:`dashboard-ssl-tls-support`.

   .. prompt:: bash #

      ceph dashboard create-self-signed-cert

#. Write a password to a file, and create a user with the ``administrator`` role:

   .. prompt:: bash #

      ceph dashboard ac-user-create <username> -i <file-containing-password> administrator

   A user without a role can sign in but has no permissions. For the other roles,
   see :ref:`dashboard-user-role-management`.

#. :ref:`Find the address <dashboard-find-address>` and :ref:`sign in
   <dashboard-sign-in>`.

These clusters have no orchestrator, so you can't add hosts, create OSDs, manage
services or upgrade the cluster in the Dashboard. Use your deployment tool for
that. Everything that doesn't need an orchestrator works, but you have to connect
some services yourself:

* :ref:`Prometheus, Alertmanager and Grafana <dashboard-monitoring>` for charts,
  trends and alerts
* :ref:`Object Gateway, iSCSI and NFS <dashboard-gateways>`

.. _dashboard-find-address:

Find the address
----------------

In a cluster that doesn't run in Kubernetes, the active Manager serves the
Dashboard. To see its address:

.. prompt:: bash #

   ceph mgr services

Look for the ``dashboard`` key in the output. The address changes when another
Manager becomes active, so run the command again if the page stops loading. To
choose the address or port yourself, see :ref:`dashboard-host-name-and-port`.

Open the ports
--------------

If there is a firewall between your browser and the cluster, allow these ports.
On hosts that use ``firewalld``, cephadm opens them for you.

.. list-table::
   :header-rows: 1
   :widths: 20 40 40

   * - Default port
     - On
     - For
   * - 8443
     - All Manager hosts
     - The Dashboard with HTTPS
   * - 8080
     - All Manager hosts
     - The Dashboard, if you turned off HTTPS
   * - 3000
     - The Grafana host
     - The charts, which your browser loads directly from Grafana

The Managers also need to reach Prometheus (9095 with cephadm) and Alertmanager
(9093).

.. _dashboard-sign-in:

Sign in
-------

#. Open the address in a browser. If the Dashboard uses a self-signed
   certificate, the browser warns you about it and asks you to confirm.
#. Enter your user name and password.
#. If you are asked to, choose a new password.

If you can't sign in, see :ref:`dashboard-troubleshooting`.

Add storage
-----------

A new cluster has no OSDs, so it can't store data yet. In a cluster that an
orchestrator manages, the Dashboard can guide you through this:

#. Choose **Add storage**.
#. Follow the steps to add hosts, create OSDs and, if you want them, add
   services for block, file or object storage.
#. Check the summary and finish.

You can also do each step on its own later. See :ref:`dashboard-manage-cluster`
and :ref:`dashboard-administration`.

Next steps
----------

* :ref:`Learn what the Overview page tells you <dashboard-overview>`
* :ref:`Give other people access <dashboard-user-role-management>`
* :ref:`Turn on charts and alerts <dashboard-monitoring>`, if cephadm did not
  already set them up
* Choose your language at the top of the page. It follows your browser
  otherwise.

Supported Browsers
------------------

Ceph Dashboard is primarily tested and developed using the following web
browsers:

+---------------------------------------------------------------+---------------------------------------+
|                            Browser                            |               Versions                |
+===============================================================+=======================================+
| `Chrome <https://www.google.com/chrome/>`_ and                | latest 2 major versions               |
| `Chromium <https://www.chromium.org/>`_ based browsers        |                                       |
+---------------------------------------------------------------+---------------------------------------+
| `Firefox <https://www.firefox.com/>`_                         | latest 2 major versions               |
+---------------------------------------------------------------+---------------------------------------+
| `Firefox ESR <https://www.firefox.com/en-US/enterprise/>`_    | latest major version                  |
+---------------------------------------------------------------+---------------------------------------+

While Ceph Dashboard might work in older browsers, we cannot guarantee compatibility and
recommend keeping your browser up to date.
