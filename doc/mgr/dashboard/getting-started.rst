.. _dashboard-getting-started:

==============================
Get Started with the Dashboard
==============================

.. meta::
   :description: Enable the Ceph Dashboard, find its address, sign in for the first time, and add storage.
   :ceph-page-type: procedure

This page takes you from a running cluster to your first look at the Dashboard.

If you installed the cluster with :ref:`cephadm <cephadm_deploying_new_cluster>`,
the Dashboard is already on. ``cephadm bootstrap`` prints its address, a user
name and a password when it finishes, so you can go straight to
:ref:`dashboard-sign-in`.

Enable the Dashboard
--------------------

If you have installed ``ceph-mgr-dashboard`` from distribution packages, the
package management system should take care of installing all required
dependencies.

If you build Ceph from source, see :ref:`dashdevel` instead.

Within a running Ceph cluster, the Ceph Dashboard is enabled with:

.. prompt:: bash $

   ceph mgr module enable dashboard

The Dashboard needs a TLS certificate before it can serve HTTPS. To get going
quickly, create a self-signed one:

.. prompt:: bash #

   ceph dashboard create-self-signed-cert

For production, use a certificate from a certificate authority. See
:ref:`dashboard-ssl-tls-support`.

Create the first user
---------------------

To use the Dashboard, you need a user account with at least one role: a user
without a role can log in but has no permissions. We provide a set of
predefined *system roles* that you can use. For more details please refer to
:ref:`dashboard-user-role-management`.

To create a user with the administrator role you can use the following
commands:

.. prompt:: bash #

   ceph dashboard ac-user-create <username> -i <file-containing-password> administrator

Find the address
----------------

.. prompt:: bash #

   ceph mgr services

Look for the ``dashboard`` key in the output. The address changes when another
Manager becomes active, so run the command again if the page stops loading. To
choose the address or port yourself, see :ref:`dashboard-host-name-and-port`.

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
