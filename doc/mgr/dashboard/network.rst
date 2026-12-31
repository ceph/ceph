.. _dashboard-network:

=======================================
Set the Address, Certificates and Proxy
=======================================

.. meta::
   :description: Configure the Ceph Dashboard address and port, SSL/TLS certificates, and a reverse proxy such as HAProxy.
   :ceph-page-type: procedure

.. _dashboard-host-name-and-port:

Host Name and Port
------------------

Like most web applications, the dashboard binds to a TCP/IP address and TCP port.

By default, the ``ceph-mgr`` daemon hosting the dashboard (i.e., the currently
active manager) will bind to TCP port 8443 or 8080 when SSL is disabled.

If no specific address has been configured, the web app binds to ``::``,
which corresponds to all available IPv4 and IPv6 addresses. On a host without
IPv6 support, it binds to ``0.0.0.0`` (all IPv4 addresses).

These defaults can be changed in the central configuration database, for all
manager instances at once, as follows:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/server_addr $IP
   ceph config set mgr mgr/dashboard/server_port $PORT
   ceph config set mgr mgr/dashboard/ssl_server_port $PORT

Since each ``ceph-mgr`` hosts its own instance of the dashboard, it may be
necessary to configure them separately. The IP address and port for a specific
manager instance can be changed with the following commands:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/$name/server_addr $IP
   ceph config set mgr mgr/dashboard/$name/server_port $PORT
   ceph config set mgr mgr/dashboard/$name/ssl_server_port $PORT

Replace ``$name`` with the ID of the ceph-mgr instance hosting the dashboard.

.. note::

  The command ``ceph mgr services`` will show you all endpoints that are
  currently configured. Look for the ``dashboard`` key to obtain the URL for
  accessing the dashboard.

.. _dashboard-ssl-tls-support:

SSL/TLS Support
---------------

All HTTP connections to the dashboard are secured with SSL/TLS by default.

To get the dashboard up and running quickly, you can generate and install a
self-signed certificate:

.. prompt:: bash #

   ceph dashboard create-self-signed-cert

Note that most web browsers will complain about self-signed certificates
and require explicit confirmation before establishing a secure connection to the
dashboard.

To properly secure a deployment and to remove the warning, a
certificate that is issued by a certificate authority (CA) should be used.

For example, create a private key and a certificate signing request (CSR)
with a command similar to the following, and send ``dashboard.csr`` to the
CA:

.. prompt:: bash #

   openssl req -new -nodes -newkey rsa:2048 \
   -subj "/O=IT/CN=ceph-mgr-dashboard" \
   -keyout dashboard.key -out dashboard.csr

A self-signed key pair can instead be generated with a command similar
to:

.. prompt:: bash #

   openssl req -new -nodes -x509 \
   -subj "/O=IT/CN=ceph-mgr-dashboard" -days 3650 \
   -keyout dashboard.key -out dashboard.crt -extensions v3_ca

.. note::

   In Squid and Tentacle, the Ceph Dashboard supports only RSA
   private keys for SSL/TLS certificates, because the Manager checks the key
   with pyOpenSSL's ``PKey.check()`` method, which supports only RSA keys.
   With an ECDSA or EC key, the dashboard does not start. In Squid and
   Tentacle 20.2.0 the module fails with an error similar to:

   ``MGR_MODULE_ERROR: Module 'dashboard' has failed: key type unsupported``

   From Tentacle 20.2.1 the module does not fail. The Manager log repeats
   ``Config not ready to serve, waiting`` with the key error. In Squid and
   Tentacle, generate or request certificates with RSA keys. Umbrella
   and later releases check the key with the ``cryptography`` library, and
   this check no longer rejects EC keys.

When you have the certificate (``dashboard.crt``), enable it for Ceph
Manager instances by running the following commands:

.. prompt:: bash #

   ceph dashboard set-ssl-certificate -i dashboard.crt
   ceph dashboard set-ssl-certificate-key -i dashboard.key

If unique certificates are desired for each manager instance,
the name of the instance can be included as follows, where ``$name`` is the ID
of the ``ceph-mgr`` instance. On clusters deployed by cephadm, the ID is the
short host name followed by a dot and six random letters, for example
``host1.abcdef``.

.. prompt:: bash #

   ceph dashboard set-ssl-certificate $name -i dashboard.crt
   ceph dashboard set-ssl-certificate-key $name -i dashboard.key

SSL can also be disabled by setting this configuration value:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/ssl false

This might be useful if the dashboard will be running behind a proxy which does
not support SSL for its upstream servers or other situations where SSL is not
wanted or required. See :ref:`dashboard-proxy-configuration` for more details.

.. warning::

  Use caution when disabling SSL as usernames and passwords will be sent to the
  dashboard unencrypted.


.. note::

  You must restart Ceph manager processes after changing the SSL
  certificate and key. This can be accomplished by either running ``ceph mgr
  fail`` or by disabling and re-enabling the dashboard module (which also
  triggers the manager to respawn itself):

  .. prompt:: bash #

     ceph mgr module disable dashboard
     ceph mgr module enable dashboard

.. _dashboard-proxy-configuration:

Proxy Configuration
-------------------

In a Ceph cluster with multiple ``ceph-mgr`` instances, only the dashboard
running on the currently active ``ceph-mgr`` daemon will serve incoming requests.
Connections to the dashboard's TCP port on standby ``ceph-mgr`` instances
will receive an HTTP redirect (303) to the active manager's dashboard URL.
This enables you to point your browser to any ``ceph-mgr`` instance in
order to access the dashboard.

If you want to establish a fixed URL to reach the dashboard or if you don't want
to allow direct connections to the manager nodes, you could set up a proxy that
automatically forwards incoming requests to the active ``ceph-mgr``
instance.

Configuring a URL Prefix
^^^^^^^^^^^^^^^^^^^^^^^^

If you are accessing the dashboard via a reverse proxy,
you may wish to service it under a URL prefix. To get the dashboard
to use hyperlinks that include your prefix, you can set the
``url_prefix`` setting:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/url_prefix $PREFIX

so you can access the dashboard at ``http://$IP:$PORT/$PREFIX/``.

Disable the redirection
^^^^^^^^^^^^^^^^^^^^^^^

If the dashboard is behind a load-balancing proxy like `HAProxy <https://www.haproxy.org/>`_
you might want to disable redirection to prevent situations in which
internal (unresolvable) URLs are published to the frontend client. Use the
following command to get the dashboard to respond with an HTTP error (500 by default)
instead of redirecting to the active dashboard:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/standby_behaviour "error"

To reset the setting to default redirection, use the following command:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/standby_behaviour "redirect"

Configure the error status code
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When redirection is disabled, you may want to customize the HTTP status
code of standby dashboards. To do so you need to run the command:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/standby_error_status_code 503

Resolve IP address to hostname before redirect
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Redirection from a standby dashboard to the active dashboard is done via the
manager's IP address, not via the manager's hostname, because resolving IP
addresses to hostnames can be error prone in containerized environments.
For this reason, the option for hostname resolution is disabled by default.

However, in some situations it might be helpful to redirect via the hostname.
For example, if the configured TLS certificate matches only the hostnames and
not the IP addresses of those hosts, hostname redirection would be preferable.

To activate redirection from standby dashboards to active dashboards via the
manager's hostname, run the following command:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/redirect_resolve_ip_addr True

Disable hostname redirection by running the following command:

.. prompt:: bash #

   ceph config set mgr mgr/dashboard/redirect_resolve_ip_addr False

HAProxy example configuration
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Below you will find an example configuration for SSL/TLS passthrough using
`HAProxy <https://www.haproxy.org/>`_.

Please note that this configuration works under the following conditions.
If the dashboard fails over, the front-end client might receive a HTTP redirect
(303) response and will be redirected to an unresolvable host. This happens when
failover occurs between two HAProxy health checks. In this situation the
previously active dashboard node will now respond with a 303 which points to
the new active node. To prevent that situation you should consider disabling
redirection on standby nodes.

::

  defaults
    log global
    option log-health-checks
    timeout connect 5s
    timeout client 50s
    timeout server 450s

  frontend dashboard_front
    mode http
    bind *:80
    option httplog
    redirect scheme https code 301 if !{ ssl_fc }

  frontend dashboard_front_ssl
    mode tcp
    bind *:443
    option tcplog
    default_backend dashboard_back_ssl

  backend dashboard_back_ssl
    mode tcp
    option httpchk GET /
    http-check expect status 200
    server x <HOST>:<PORT> check check-ssl verify none
    server y <HOST>:<PORT> check check-ssl verify none
    server z <HOST>:<PORT> check check-ssl verify none
