.. _deploy-cephadm-nvmeof:

===============
NVMe-oF Service
===============

.. meta::
   :description: Deploy NVMe-oF gateway daemons as the cephadm nvmeof service with ceph orch apply nvmeof, naming a gateway group and a placement.
   :ceph-page-type: procedure

The NVMe-oF gateway exports RBD images to clients over NVMe/TCP. Cephadm
deploys and manages the gateway daemons as the ``nvmeof`` service. To deploy
them, run a command of the following form:

.. prompt:: bash #

   ceph orch apply nvmeof --group <group_name> --placement="<host1> <host2>"

The ``--group`` option is required. The ``--pool`` option defaults to
``.nvmeof``, a pool that the ``nvmeof`` Manager module creates. See
:ref:`mgr-nvmeof`.

For requirements, gateway configuration, and initiator setup, see
:ref:`ceph-nvmeof`.

TLS Security Policy
===================

NVMe-oF gateways automatically consume Ceph's cluster-wide TLS security policy,
configured via ``security_profile`` and the ``tls_*`` options under ``custom``:

* When the resolved minimum TLS version is ``TLSv1.3``, cephadm merges
  ``{"ssl": {"tls_version": 13}}`` into ``[spdk] sock_impl_options`` in
  ``ceph-nvmeof.conf``, preserving any user-configured ``sock_impl_options``.
* All five resolved OpenSSL policy knobs (``min_version``, ``groups``,
  ``ciphersuites``, ``ciphers``, ``sigalgs``) are applied via a FIPS-safe
  ``OPENSSL_CONF`` overlay before starting the gateway, governing SPDK's
  NVMe/TCP OpenSSL sockets and KMIP client connections.
* Runtime changes to the global TLS policy trigger an HA-safe staggered
  redeploy, one gateway per ``(pool, group)`` at a time.
* Note: The gateway gRPC management channel between ``ceph-mgr``/Dashboard and
  ``ceph-nvmeof`` uses ``grpcio`` with statically linked BoringSSL and is not
  governed by OpenSSL configuration. For CNSA 2.0 NVMe/TCP TLS 1.3 PSK
  data-plane connections, provision SHA-384 PSKs so ``TLS_AES_256_GCM_SHA384``
  is negotiated.
