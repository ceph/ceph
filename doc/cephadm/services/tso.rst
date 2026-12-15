.. _cephadm-tso:

=================================
Timestamp Oracle (TSO) Service
=================================

The ``tso`` service runs ``ceph-tso`` daemons, which hand out timestamps and
sequence numbers to ``librados-tso`` clients (see :doc:`/rados/api/librados-tso`
and :doc:`/dev/tso`). The daemons of a *TSO domain* register with the
monitors, which elect one of them as the active daemon of the domain and keep
the others as hot standbys. If the active daemon stops or fails, the monitors
promote a standby.

Each cephadm ``tso`` service serves exactly one domain. Its daemons are the
members of that domain, and a domain cannot be served by two services.
Several domains, for example one per workload or zone, are several services.

Deploying a TSO domain
======================

.. prompt:: bash #

   ceph orch apply tso <svc_id> [--placement=<placement>] [--domain=<domain>] [--port=<port>] [--networks=<cidr>...]

``svc_id`` names the service (``tso.<svc_id>``) and, unless ``--domain`` is
given, the domain. Without a placement, cephadm deploys two daemons, an active
and a standby, on different hosts. For example, to serve the domain
``default`` from three hosts:

.. prompt:: bash #

   ceph orch apply tso default --placement="3 host1 host2 host3"

The equivalent service specification is:

.. code-block:: yaml

    service_type: tso
    service_id: default
    placement:
      hosts:
        - host1
        - host2
        - host3

Two domains on the same hosts need different ports:

.. code-block:: yaml

    service_type: tso
    service_id: east
    placement:
      label: tso
    spec:
      domain: zone-east
    ---
    service_type: tso
    service_id: west
    placement:
      label: tso
    spec:
      domain: zone-west
      port: 9281

Apply the specification with:

.. prompt:: bash #

   ceph orch apply -i tso.yaml

Specification fields
--------------------

``domain``
    TSO domain the daemons join. Defaults to ``service_id``. Only
    ``[a-zA-Z0-9_.-]`` and at most 128 characters.

``port``
    Port on which the daemons serve, over both UDP and TCP. Defaults to
    ``9280``. Cephadm checks the port for both protocols before deploying and
    opens it for both in firewalld.

``eligible``
    ``true`` (the default) lets the daemons become active. With ``false``
    they register as standbys that are never promoted.

``networks``
    If given, each daemon binds to and advertises its host's address in one
    of these networks. Otherwise it binds to all addresses and advertises the
    host's address from the cephadm inventory.

``config``
    Further ``ceph-tso`` options for all daemons of the service, for example
    ``tso_udp_threads``. The options ``tso_domain``, ``tso_member_id``,
    ``tso_bind_addr``, ``tso_advertise_addr`` and ``tso_eligible`` are set by
    cephadm and cannot be given here.

Daemons, keys and configuration
===============================

Each daemon runs as the CephX entity ``client.tso.<daemon_id>`` with the
capability ``mon 'profile tso'``. The profile allows the daemon to register,
renew and give up its lease (``tso beacon``) and to read ``tso status``,
nothing else; in particular not ``ceph tso fail``, ``ceph tso config`` or
``ceph tso rm``. Cephadm writes the per-daemon settings into a
``[client.tso.<daemon_id>]`` section of the daemon's ``ceph.conf``; the member
id of a daemon is its daemon id, so a daemon that restarts takes its own place
in the domain again. Domain-wide settings (lease TTL, window sizes) are not
part of the service: change them with ``ceph tso config``.

Changing ``domain`` or ``eligible`` in the specification redeploys the
daemons, because ``ceph-tso`` reads them only when it starts.

Clients
-------

Applications that use ``librados-tso`` need only ``mon 'allow r'`` (to read
``tso status``) and network access to the daemons' port, over UDP or TCP
depending on the transport they choose.

Stopping, upgrading and maintenance
===================================

``ceph orch daemon stop``/``restart`` and ``ceph orch host maintenance enter``
check, per domain, whether another live and eligible member is registered
with the monitors:

* If there is one, stopping is allowed. If the active daemon is stopped, it
  gives up its lease and the standby takes over within a few hundred
  milliseconds.
* If the domain's other daemons exist but are not registered (for example a
  standby that was just restarted), stopping is refused.
* If the daemon is the last one of its domain, stopping is refused: timestamp
  and sequence allocation in the domain would stop until a daemon is back. Use
  ``--force`` to do it anyway.

During ``ceph orch upgrade``, ``tso`` daemons are upgraded right after the
monitors (and ``crash``) and before all other Ceph daemons, because ``ceph-tso`` must match
the monitors it registers with and serves clients that may be upgraded later.
They are upgraded one at a time, and the upgrade waits until the domain has
another registered member before it restarts a daemon. A domain with a single
daemon is still upgraded, with an interruption.

See also
========

* :doc:`/rados/api/librados-tso` (client API, manual deployment, CephX)
* :doc:`/dev/tso` (protocol and internals)
