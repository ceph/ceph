.. _dashboard-gateways:

======================================
Connect Object, iSCSI and NFS Services
======================================

.. meta::
   :description: Connect the Ceph Dashboard to the Object Gateway, iSCSI gateways and NFS-Ganesha.
   :ceph-page-type: procedure

Services that cephadm deploys are connected for you. Use this page if you deploy
them another way, or if the Dashboard can't reach them.

.. _dashboard-enabling-object-gateway:

Enabling the Object Gateway Management Frontend
-----------------------------------------------

When RGW is deployed with cephadm, the RGW credentials used by the
dashboard will be automatically configured. You can also manually force the
credentials to be set up with:

.. prompt:: bash #

   ceph dashboard set-rgw-credentials

This will create an RGW user with uid ``dashboard`` for each realm in
the system.

If you've configured a custom 'admin' resource in your RGW admin API, you should set it here also:

.. prompt:: bash #

   ceph dashboard set-rgw-api-admin-resource <admin_resource>

If you are using a self-signed certificate in your Object Gateway setup,
you should disable certificate verification in the dashboard to avoid refused
connections, e.g. caused by certificates signed by unknown CA or not matching
the host name:

.. prompt:: bash #

   ceph dashboard set-rgw-api-ssl-verify False

To set a custom hostname or address for an RGW gateway, set the value of ``RGW_HOSTNAME_PER_DAEMON``
accordingly:

.. prompt:: bash #

   ceph dashboard set-rgw-hostname <gateway_name> <hostname>

The setting can be unset using:

.. prompt:: bash #

   ceph dashboard unset-rgw-hostname <gateway_name>

The dashboard only talks to gateways whose frontend accepts a connection from
the active manager. When no gateway is selected it prefers the default
zonegroup and keeps its pick until it stops responding or a setting changes.

If the Object Gateway takes too long to process requests and the dashboard runs
into timeouts, you can set the timeout value to your needs:

.. prompt:: bash #

   ceph dashboard set-rest-requests-timeout <seconds>

The default value is 45 seconds.

.. _dashboard-iscsi-management:

Enabling iSCSI Management
-------------------------

.. include:: /rbd/iscsi-deprecation.inc.rst

The Ceph Dashboard can manage iSCSI targets using the REST API provided by the
``rbd-target-api`` service of the :ref:`ceph-iscsi`. Please make sure that it is
installed and enabled on the iSCSI gateways.

.. note::

  The iSCSI management functionality of Ceph Dashboard depends on the latest
  version 3 of the `ceph-iscsi <https://github.com/ceph/ceph-iscsi>`_ project.
  Make sure that your operating system provides the correct version, otherwise
  the dashboard will not enable the management features.

If the ``ceph-iscsi`` REST API is configured in HTTPS mode and it is using a self-signed
certificate, you need to configure the dashboard to avoid SSL certificate
verification when accessing ceph-iscsi API.

To disable API SSL verification run the following command:

.. prompt:: bash #

   ceph dashboard set-iscsi-api-ssl-verification false

When cephadm deploys iSCSI gateways, it adds them to the dashboard and
sets the SSL verification option. Gateways that cephadm does not manage
must be defined with the following commands. The gateway URL has the form
``<scheme>://<username>:<password>@<host>[:port]``.

.. prompt:: bash #

   ceph dashboard iscsi-gateway-list
   ceph dashboard iscsi-gateway-add -i <file-containing-gateway-url> [<gateway_name>]
   ceph dashboard iscsi-gateway-rm <gateway_name>

.. _dashboard-nfs-ganesha-management:

NFS-Ganesha Management
----------------------

The dashboard requires enabling the NFS module which will be used to manage
NFS clusters and NFS exports. For more information check :ref:`mgr-nfs`.
