.. _dashboard-customize:

==========================================
Turn Features On or Off and Audit Requests
==========================================

.. meta::
   :description: Hide Ceph Dashboard features, show a message of the day, use debug mode, and log API requests.
   :ceph-page-type: reference

.. include:: ../dashboard_plugins/feature_toggles.inc.rst
.. include:: ../dashboard_plugins/motd.inc.rst
.. include:: ../dashboard_plugins/debug.inc.rst

.. _dashboard-auditing:

Auditing API Requests
^^^^^^^^^^^^^^^^^^^^^

The REST API can log all requests other than ``GET`` requests (``PUT``,
``POST``, ``PATCH``, and ``DELETE``) to the Ceph audit log. This feature is
disabled by default, but can be enabled with the following command:

.. prompt:: bash #

   ceph dashboard set-audit-api-enabled <true|false>

If enabled, the following parameters are logged per each request:

* ``from``: the origin of the request, for example ``https://[::1]:44410``.
* ``path``: the REST API path, for example ``/api/auth``.
* ``method``: ``PUT``, ``POST``, ``PATCH``, or ``DELETE``.
* ``user``: the name of the user, or ``None``.

The logging of the request payload (the arguments and their values) is enabled
by default. Execute the following command to disable this behavior:

.. prompt:: bash #

   ceph dashboard set-audit-api-log-payload <true|false>

A log entry, as shown by ``ceph -W audit``, may look like this::

  2026-10-19T15:27:01.302514+0000 mgr.x [INF] [DASHBOARD] from='https://[::ffff:127.0.0.1]:37022' path='/api/rgw/user/klaus' method='PUT' user='admin' params='{"max_buckets": "1000", "display_name": "Klaus Mustermann", "uid": "klaus", "suspended": "0", "email": "klaus.mustermann@ceph.com"}'
