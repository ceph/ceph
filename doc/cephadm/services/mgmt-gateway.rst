.. _deploy-cephadm-mgmt-gateway:

==================
Management Gateway
==================

.. meta::
   :description: Deploy the cephadm mgmt-gateway service, an NGINX reverse proxy that gives one entry point to the Ceph Dashboard and monitoring stack, and run it in high availability mode.
   :ceph-page-type: procedure

Deploying mgmt-gateway
======================

In Ceph releases beginning with Tentacle, the ``mgmt-gateway`` service introduces a new design for Ceph applications
based on a modular, service-based architecture. This service, managed by cephadm and built on top of NGINX
(an open-source, high-performance web server), acts as the new front-end and single entry point to the
Ceph cluster. The ``mgmt-gateway`` provides unified access to all Ceph applications, including the Ceph dashboard
and monitoring stack. Employing NGINX enhances security and simplifies access management due to its robust
community support and high-security standards. The ``mgmt-gateway`` service acts as a reverse proxy that routes
requests to the appropriate Ceph application instances.

In order to deploy the ``mgmt-gateway`` service, use the following command:

.. prompt:: bash #

    ceph orch apply mgmt-gateway [--placement ...] ...

Once applied cephadm will reconfigure specific running daemons (such as monitoring) to run behind the
newly created service. Prometheus, Alertmanager and node-exporter then accept
only TLS connections that present a client certificate signed by the cephadm
root CA, so they can no longer be reached directly. The Grafana configuration
that cephadm generates has no such restriction. Access will be
consolidated behind the new service endpoint: ``https://<node-ip>:<port>``.


Benefits of the mgmt-gateway service
====================================
* ``Unified Access``: Consolidated access through NGINX improves security and provides a single entry point to services.
* ``Improved user experience``: Users no longer need to know where each application is running (IP/host).
* ``High Availability for dashboard``: NGINX HA mechanisms are used to provide high availability for the Ceph dashboard.
* ``High Availability for monitoring``: NGINX HA mechanisms are used to provide high availability for monitoring.

Security enhancements
=====================

Once the ``mgmt-gateway`` service is deployed, each application behind it
still does its own authentication. Prometheus and Alertmanager ask for their
user name and password (see :ref:`cephadm-monitoring-stack-security`). Grafana allows
anonymous read-only access unless ``anonymous_access`` is ``false`` in the
Grafana specification. To require a login with an identity provider for all of
them, deploy the ``oauth2-proxy`` service. See
:ref:`deploy-cephadm-oauth2-proxy`.


High availability enhancements
==============================
NGINX HA mechanisms are used to provide high availability for all the Ceph management applications including the Ceph dashboard
and monitoring stack. In case of the Ceph dashboard, users no longer need to know where the active manager is running.
``mgmt-gateway`` handles manager failover transparently and redirects the user to the active manager. In case of the
monitoring ``mgmt-gateway`` takes care of handling HA when several instances of Prometheus, Alertmanager or Grafana are
available. The reverse proxy will automatically detect healthy instances and use them to process user requests.


High Availability for mgmt-gateway service
==========================================

In addition to providing high availability for the underlying backend services, the ``mgmt-gateway``
service itself can be configured for high availability, ensuring that the system remains resilient
even if certain core components for the service fail, including the ``mgmt-gateway`` itself.

Multiple ``mgmt-gateway`` instances can be deployed in an active/standby configuration using keepalived
for seamless failover. The ``oauth2-proxy`` service can be deployed as multiple stateless instances,
with NGINX acting as a load balancer across them using a round-robin strategy. This setup removes
single points of failure and enhances the resilience of the entire system.

In this setup, the underlying internal services follow the same high availability mechanism. Instead of
directly accessing the ``mgmt-gateway`` internal endpoint, services use the virtual IP specified in the spec.
This ensures that the high availability mechanism for ``mgmt-gateway`` is transparent to other services.

The simplest and recommended way to deploy the ``mgmt-gateway`` in high availability mode is by using labels. To
run the ``mgmt-gateway`` in HA mode, users can either use the cephadm command line as follows:

.. prompt:: bash #

    ceph orch apply mgmt-gateway --virtual_ip 192.168.100.220 --enable-auth=true --placement="label:mgmt"

Or provide specification files as follows:

``mgmt-gateway`` configuration:

.. code-block:: yaml

    service_type: mgmt-gateway
    placement:
      label: mgmt
    spec:
      enable_auth: true
      virtual_ip: 192.168.100.220

In addition, the admin must configure an ingress service to provide virtual IP functionality for
the ``mgmt-gateway``. For example:

.. code-block:: yaml

    service_type: ingress
    service_id: ingress-mgmt-gw
    placement:
      label: mgmt
    virtual_ip: 192.168.100.220/22
    backend_service: mgmt-gateway
    keepalive_only: true

The number of deployed instances is determined by the number of hosts with the ``mgmt`` label.
The ingress is configured in ``keepalive_only`` mode, with labels ensuring that any changes to
the ``mgmt-gateway`` daemons are replicated to the corresponding keepalived instances.

.. note::

   The ``mgmt-gateway`` ``virtual_ip`` must be specified as a plain IP address, for example
   ``192.168.100.220``. The ingress ``virtual_ip`` must use the same IP address together with
   the appropriate network prefix, for example ``192.168.100.220/22``.

Accessing services with mgmt-gateway
====================================

Once the ``mgmt-gateway`` service is deployed, Prometheus and Alertmanager can
no longer be reached directly.
Applications including: Prometheus, Grafana and Alertmanager are now accessible through links
from ``Administration > Services``.


Service Specification
=====================

A ``mgmt-gateway`` service can be applied using a specification. An example in YAML follows:

.. code-block:: yaml

    service_type: mgmt-gateway
    placement:
      hosts:
        - ceph0
    spec:
     port: 5000
     ssl: True
     ssl_protocols:
       - TLSv1.2
       - TLSv1.3
     ssl_ciphers:
       - ECDHE-ECDSA-AES128-GCM-SHA256
       - ECDHE-RSA-AES128-GCM-SHA256
     ssl_cert: |
       -----BEGIN CERTIFICATE-----
       MIIDtTCCAp2gAwIBAgIYMC4xNzc1NDQxNjEzMzc2MjMyXzxvQ7EcMA0GCSqGSIb3
       DQEBCwUAMG0xCzAJBgNVBAYTAlVTMQ0wCwYDVQQIDARVdGFoMRcwFQYDVQQHDA5T
       [...]
       -----END CERTIFICATE-----
     ssl_key: |
       -----BEGIN PRIVATE KEY-----
       MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC5jdYbjtNTAKW4
       /CwQr/7wOiLGzVxChn3mmCIF3DwbL/qvTFTX2d8bDf6LjGwLYloXHscRfxszX/4h
       [...]
       -----END PRIVATE KEY-----

``TLSv1.2`` and ``TLSv1.3`` are the only accepted values for ``ssl_protocols``.

Fields specific to the ``spec`` section of the ``mgmt-gateway`` service are described below.

.. py:currentmodule:: ceph.deployment.service_spec

.. autoclass:: MgmtGatewaySpec
   :members:

.. warning::

   TLSv1.3 includes a set of secure ciphers by default.
   When configuring SSL/TLS ciphers for older versions, especially TLSv1.2, it is crucial to
   use only a subset of secure ciphers. Using weak or outdated ciphers can significantly
   compromise the security of your system.

   Any alteration of the cipher list for SSL/TLS configurations is the responsibility of the
   system administrator. Avoid modifying these lists without a thorough understanding of the
   implications. Incorrect configurations can lead to vulnerabilities such as weak encryption,
   lack of forward secrecy, and susceptibility to various attacks. Always refer to up-to-date
   security guidelines and best practices when configuring SSL/TLS settings.


The specification can then be applied by running the following command:

.. prompt:: bash #

   ceph orch apply -i mgmt-gateway.yaml


Limitations
===========

* Services must bind to the appropriate ports based on the applications being proxied. Ensure that there
  are no port conflicts that might disrupt service availability.


Default images
==============

The ``mgmt-gateway`` service internally makes use of NGINX reverse proxy. The following container image is used by default:

::

    mgr/cephadm/container_image_nginx = 'quay.io/ceph/nginx:sclorg-nginx-126'

Admins can specify the image to be used by changing the ``container_image_nginx`` cephadm module option. If there are already
running daemon(s), you must redeploy the daemon(s) in order to have them actually use the new image.

For example:

.. prompt:: bash #

     ceph config set mgr mgr/cephadm/container_image_nginx <new-nginx-image>
     ceph orch redeploy mgmt-gateway
