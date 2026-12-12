.. _deploy-cephadm-nfs-ganesha:

===========
NFS Service
===========

.. note:: Only the NFSv4 protocol is supported.

The simplest way to manage NFS is via the ``ceph nfs cluster ...``
commands; see :ref:`mgr-nfs`.  This document covers how to manage the
cephadm services directly, which should only be necessary for unusual NFS
configurations.

Deploying NFS Ganesha
=====================

Cephadm deploys NFS Ganesha daemon (or set of daemons).  The configuration for
NFS is stored in the ``.nfs`` pool and exports are managed via the
``ceph nfs export ...`` commands and via the dashboard.

To deploy a NFS Ganesha gateway, run the following command:

.. prompt:: bash #

    ceph orch apply nfs <svc_id> [--port <port>] [--placement ...]

For example, to deploy NFS with a service id of *foo* on the default
port 2049 with the default placement of a single daemon:

.. prompt:: bash #

   ceph orch apply nfs foo

See :ref:`orchestrator-cli-placement-spec` for the details of the placement
specification.

Service Specification
=====================

Alternatively, an NFS service can be applied using a YAML specification. 

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      hosts:
        - host1
        - host2
    networks:
    - 1.2.3.4/24
    ip_addrs:
      host1: 10.0.0.100
      host2: 10.0.0.101
    spec:
      port: 12345
      monitoring_port: 567
      monitoring_ip_addrs:
        host1: 10.0.0.123
        host2: 10.0.0.124
      monitoring_networks:
      - 192.168.124.0/24
      enable_nfsv3: true


In this example, we run the server on the non-default ``port`` of
12345 (instead of the default 2049) on ``host1`` and ``host2``.
You can bind the NFS data port to a specific IP address using either the
``ip_addrs`` or ``networks`` section. If ``ip_addrs`` is provided and
the specified IP is assigned to the host, that IP will be used. If the
IP is not present but ``networks`` is specified, an IP matching one of
the given networks will be selected. If neither condition is met, the
daemon will not start on that node.
The default NFS monitoring port can be customized using the ``monitoring_port``
parameter. Additionally, you can specify the ``monitoring_ip_addrs`` or
``monitoring_networks`` parameters to bind the monitoring port to a specific
IP address or network. If ``monitoring_ip_addrs`` is provided and the specified
IP address is assigned to the host, that IP address will be used. If the IP
address is not present and ``monitoring_networks`` is specified, an IP address
that matches one of the specified networks will be used. If neither condition
is met, the default binding will happen on all available network interfaces.
By default, only the NFSv4 protocol is enabled. NFSv3 can be enabled by setting
``enable_nfsv3`` to ``true`` in the service specification.

.. _cephadm-nfs-idmap:

ID Mapping
----------

NFSv4 identifies file owners and groups by name, for example
``root@example.com``, not by number. If the NFS-Ganesha server and a client
map names in different NFSv4 domains, the client shows files as owned by
``nobody`` and ``nogroup`` (or ``nfsnobody``). To make them agree, set the same
``Domain`` on the server and on the clients.

On the server, set ``idmap_conf`` in the service specification. ``cephadm``
writes each section and its settings to ``/etc/ganesha/idmap.conf`` in the
NFS-Ganesha container and points NFS-Ganesha at that file:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      hosts:
        - host1
    spec:
      idmap_conf:
        General:
          Domain: example.com

If the NFS service already exists, add ``idmap_conf`` to its current
specification instead of applying a new one, so that its other settings are
kept. Export the specification:

.. prompt:: bash #

   ceph orch ls --service-name nfs.<service_id> --export > nfs.<service_id>.yaml

Add ``idmap_conf`` under ``spec`` in that file, and apply it:

.. prompt:: bash #

   ceph orch apply -i nfs.<service_id>.yaml

``cephadm`` does not redeploy running NFS daemons when only ``idmap_conf``
changes, so redeploy them to write the new ``idmap.conf``. This restarts
NFS-Ganesha:

.. prompt:: bash #

   ceph orch redeploy nfs.<service_id>

On each client, set ``Domain`` in the ``[General]`` section of
``/etc/idmapd.conf``. For the other settings, see the idmapd.conf(5),
nfsidmap(8), and rpc.idmapd(8) man pages.

CephFS client logging
---------------------

When an NFS export uses the CephFS backend, Ganesha acts as a libcephfs client.
To troubleshoot CephFS client issues, cephadm can mount a host log directory into
the Ganesha container and add a ``[client]`` section to the daemon ``ceph.conf``.

This is disabled by default. To enable it, set ``enable_cephfs_client_log: true``
in the NFS service spec.

Example:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      count: 1
    spec:
      enable_cephfs_client_log: true

The following optional parameters are also available:

* ``cephfs_client_log_level`` (integer): libcephfs client debug level. Default is
  ``10`` when logging is enabled.
* ``cephfs_client_log_dir`` (string): host path to mount into the container at
  ``/var/log/ceph``. When unset, defaults to ``/var/log/ceph/<cluster-fsid>``.

Example with custom log level and directory:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      count: 1
    spec:
      enable_cephfs_client_log: true
      cephfs_client_log_level: 20
      cephfs_client_log_dir: /var/log/ceph/<fsid>

Client log files appear under the mounted host log directory.

NFS over RDMA
-------------

NFS over RDMA is disabled by default. To enable it, set ``enable_rdma: true`` in
the NFS service spec. You can optionally set ``rdma_port`` to use a custom RDMA
port, if omitted, NFS Ganesha uses its default.

When RDMA is enabled:

* New exports in the cluster default to **Transports = TCP, RDMA**
* For colocation, each entry in ``colocation_ports`` must include
  ``rdma_port`` in addition to ``data_port`` and ``monitoring_port``.

Example with RDMA enabled:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      count: 1
      hosts: [host1]
    spec:
      port: 2049
      monitoring_port: 9587
      enable_rdma: true
      rdma_port: 20049   # optional

.. note:: If you use a bind address (e.g. ``virtual_ip``, ``ip_addrs``, or
   ``networks``) with ``enable_rdma``, ensure the network interface for that
   address is RDMA-capable. On the host, run ``rdma link show`` and confirm the
   netdev for the interface with the bind IP is listed.

   If the bind IP is on a bond, the RDMA netdevs are usually the bond's member
   devices rather than the bond itself, so cephadm checks the members instead.
   Deployment fails if none of them are RDMA-capable, and a warning is logged
   if only some of them are, since RDMA traffic can then fail whenever it is
   sent over a member that is not RDMA-capable.

Ceph Client Object Cache
------------------------

NFS Ganesha's Ceph FSAL supports Ceph client object caching. These settings apply
only to **CephFS** exports (not RGW exports). Object caching is **disabled by
default** (``enable_client_object_cache: false``); enabling it increases Ganesha
memory use. Tune it via the NFS service specification:

* ``enable_client_object_cache`` (bool, default ``false``) — enable Ceph client object caching
* ``client_object_cache_size`` (int or size string, optional) — maximum size of the object
  cache. Accepts an integer number of bytes, or a size string with units
  ``KB``, ``MB``, ``GB``, ``KiB``, ``MiB``, or ``GiB`` (for example,
  ``512KiB``, ``100MB``, ``1GiB``).
* ``client_object_cache_max_dirty`` (int or size string, optional) — maximum dirty data in
  the object cache (same units as above). When both size fields are set,
  ``client_object_cache_size`` must be greater than ``client_object_cache_max_dirty``.

Example with object caching enabled:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      count: 1
      hosts: [host1]
    spec:
      port: 2049
      enable_client_object_cache: true
      client_object_cache_size: 1MiB
      client_object_cache_max_dirty: 0

These values are converted to bytes when written into a ``CEPH`` block in
``ganesha.conf`` (as ``client_oc``, ``client_oc_size``, and
``client_oc_max_dirty``) when object caching is enabled.

Per-component memory-statistics capture is enabled by default. To disable it,
set ``mem_stats_disable: true`` in the service spec. This writes
``Mem_Stats_Disable = true;`` into the ``NFS_CORE_PARAM`` block of
``ganesha.conf`` and triggers a full NFS daemon restart.

.. _cephadm-nfs-file-logging:

NFS Daemon File Logging
-----------------------

Summary
~~~~~~~

Cephadm-managed NFS-Ganesha daemons support writing server logs to a file on
the host via the ``log_to_file`` field in the NFS service specification.  By
default, NFS-Ganesha logs to STDERR, which is captured by the container
runtime and accessible via ``cephadm logs`` or ``journalctl``.  When
``log_to_file`` is enabled, cephadm creates a per-daemon log directory on the
host, bind-mounts it into the container, and starts NFS-Ganesha with
file-based logging.

Enabling File Logging
~~~~~~~~~~~~~~~~~~~~~

Set ``log_to_file: true`` in the NFS service specification:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      count: 1
    spec:
      log_to_file: true

Apply the spec:

.. prompt:: bash #

   ceph orch apply -i nfs.yaml

Cephadm tracks ``log_to_file`` as a dependency, so it will automatically
redeploy the NFS daemons when this field changes.

Verify that the Ganesha process inside the container is using file logging:

.. prompt:: bash #

   podman exec -it <container> ps -ef

You should see::

   /usr/bin/ganesha.nfsd -F -L /var/log/ceph/ganesha.log -N NIV_EVENT

When ``log_to_file`` is **not** enabled, the process runs with::

   /usr/bin/ganesha.nfsd -F -L STDERR -N NIV_EVENT

How It Works
~~~~~~~~~~~~

When ``log_to_file`` is enabled, cephadm performs the following steps during
NFS daemon deployment:

1. **Creates a per-daemon log directory** on the host::

      /var/log/ceph/<fsid>/<daemon_name>/

   For example::

      /var/log/ceph/<fsid>/nfs.mynfs.0.0.host1.xkfzal/

   Each daemon gets its own subdirectory to avoid mount conflicts when multiple
   NFS daemons are colocated on the same host (see :ref:`cephadm-nfs-colocation`).

2. **Bind-mounts** the host log directory to ``/var/log/ceph`` inside the
   container::

      Host:      /var/log/ceph/<fsid>/<daemon_name>/
      Container: /var/log/ceph/

3. **Starts NFS-Ganesha** with ``-L /var/log/ceph/ganesha.log`` so logs are
   written to the bind-mounted path.

The resulting log file is available on the host at::

   /var/log/ceph/<fsid>/<daemon_name>/ganesha.log

Verifying File Logging
~~~~~~~~~~~~~~~~~~~~~~

After enabling ``log_to_file``:

1. Verify the dedicated NFS log directory was created:

   .. prompt:: bash #

      find /var/log/ceph -type d | grep <cluster_id>

   Expected output::

      /var/log/ceph/<fsid>/nfs.<cluster_id>.0.0.<host>.<suffix>

2. Verify the log file was created:

   .. prompt:: bash #

      find /var/log/ceph -name ganesha.log

   Expected output::

      /var/log/ceph/<fsid>/nfs.<cluster_id>.0.0.<host>.<suffix>/ganesha.log

3. Verify the bind-mount inside the container:

   .. prompt:: bash #

      podman inspect <container> | grep "/var/log/ceph"

   Expected output::

      Source: /var/log/ceph/<fsid>/nfs.<cluster_id>.0.0.<host>.<suffix>
      Destination: /var/log/ceph

4. Verify log entries are being written (e.g. after creating or removing an
   NFS export):

   .. prompt:: bash #

      tail -f /var/log/ceph/<fsid>/nfs.<cluster_id>.0.0.<host>.<suffix>/ganesha.log

   Sample log entries::

      NFS SERVER INITIALIZED
      Received SIGHUP.... initiating export list reload
      Reread exports complete

Disabling File Logging
~~~~~~~~~~~~~~~~~~~~~~

To disable file logging and revert to STDERR, remove ``log_to_file`` from the
service spec or set it to ``false``, then re-apply:

.. prompt:: bash #

   ceph orch apply -i nfs.yaml

.. _cephadm-nfs-log-destination-constraint:

Log Destination Constraint
~~~~~~~~~~~~~~~~~~~~~~~~~~

Cephadm bind-mounts only the per-daemon host directory to ``/var/log/ceph``
inside the container.  **Any NFS-Ganesha log path must be under**
``/var/log/ceph/``.  Logs written to any other path stay inside the container
and are **not visible on the host**.

This constraint also applies when using a custom ``LOG {}`` block via
``ceph nfs cluster config set`` (see :ref:`nfs-cluster-set`).  If you add a
``FACILITY`` that writes to a file, the ``destination`` **must** be under
``/var/log/ceph/``.

Correct example:

.. code-block:: none

   LOG {
       Default_log_level = EVENT;
       FACILITY {
           name = logfile;
           destination = "/var/log/ceph/ganesha.log";
           max_level = FULL_DEBUG;
           enable = active;
       }
   }

.. warning::

   Setting ``destination`` to a path outside ``/var/log/ceph/`` (for example,
   ``/tmp/ganesha.log`` or ``/var/log/ganesha/``) means the log file will exist
   only inside the container and will not be accessible from the host.

Avoiding Duplicate Log Entries
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

NFS-Ganesha supports two independent mechanisms for file logging:

* The **``-L`` command-line flag** — used automatically by cephadm when
  ``log_to_file`` is enabled.
* A **``LOG {}`` block** with a ``FACILITY`` directive — set manually via
  ``ceph nfs cluster config set``.

Both mechanisms can independently enable file logging.  However, if both are
active at the same time, every log event is written twice to the same file,
resulting in duplicate entries.  For example::

   SIGHUP_HANDLER: Received SIGHUP.... initiating export list reload
   SIGHUP_HANDLER: Received SIGHUP.... initiating export list reload

   Reread exports complete
   Reread exports complete

Use only **one** mechanism at a time:

* Use ``log_to_file`` for simple file logging — no additional configuration is
  needed.
* Use a custom ``LOG {}`` block only when you need fine-grained control over
  log levels or multiple facilities, and leave ``log_to_file`` disabled.

.. _cephadm-nfs-colocation:

NFS Daemon Colocation
----------------------

By default, cephadm avoids placing multiple NFS daemons on the same host. However,
you can enable colocation to deploy multiple NFS daemons on the same host for
increased capacity or redundancy.

.. note::
   When a host becomes unavailable, cephadm will automatically redeploy the
   affected NFS daemons on the remaining available hosts to maintain the desired
   ``count``. This may result in multiple daemons running on the same host,
   even if colocation was not explicitly configured. The system ensures that
   the total number of running daemons matches the specified count across
   all available hosts.

Colocation with Custom Ports
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

For more control over port assignments, you can specify custom ports for colocated daemons
using the ``colocation_ports`` parameter:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      count: 4
      hosts:
        - host1
        - host2
    spec:
      port: 2049
      monitoring_port: 9587
      colocation_ports:
        - data_port: 3049
          monitoring_port: 9588
        - data_port: 3050
          monitoring_port: 9589
        - data_port: 3051
          monitoring_port: 9590

In this configuration, 4 daemons total are deployed (2 per host), distributed across
``host1`` and ``host2``:

* **host1, daemon 1**: ``port: 2049`` and ``monitoring_port: 9587``
* **host1, daemon 2**: ``data_port: 3049`` and ``monitoring_port: 9588``
* **host2, daemon 1**: ``port: 2049`` and ``monitoring_port: 9587``
* **host2, daemon 2**: ``data_port: 3049`` and ``monitoring_port: 9588``

.. note::
   * The ``colocation_ports`` list defines ports for **additional** daemons only
     (2nd, 3rd, 4th, etc.). The first daemon always uses the base ``port`` and
     ``monitoring_port`` from the spec.
   * The number of entries in ``colocation_ports`` should be ``count - 1``,
     to cover the node down scenario (or ``count_per_host - 1`` when using ``count_per_host``).
   * Each entry must specify ``data_port``, ``monitoring_port``, and ``qos_cluster_port``.
     When ``enable_rdma`` is true, each entry must also include ``rdma_port``.
   * When ``grpc_port`` is set in the spec, each entry must also include
     ``grpc_port``. When it is not set, the base gRPC port is ``50051`` and the
     entries use ``50052``, ``50053``, and so on, in order.
   * If ``colocation_ports`` is not specified, ports will be automatically
     incremented for colocated daemons (e.g., 2049 → 2050 → 2051 for data ports,
     and 9587 → 9588 → 9589 for monitoring ports).

Per-Host Colocation
~~~~~~~~~~~~~~~~~~~

You can also use ``count_per_host`` to specify exactly how many daemons should
run on each host:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      count_per_host: 3
      hosts:
        - host1
        - host2
        - host3
    spec:
      port: 2049
      monitoring_port: 9587
      colocation_ports:
        - data_port: 3049
          monitoring_port: 9588
        - data_port: 4049
          monitoring_port: 9589

This will deploy exactly 3 NFS daemons on each of the 3 hosts (9 daemons total),
with custom ports for the 2nd and 3rd daemons on each host.

TLS/SSL Example
---------------

Here's an example NFS service specification with TLS/SSL configuration:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      hosts:
      - ceph-node-0
    spec:
      port: 12345
      ssl: true
      certificate_source: inline|reference|cephadm-signed
      ssl_cert: |
        -----BEGIN CERTIFICATE-----
        (PEM cert contents here)
        -----END CERTIFICATE-----
      ssl_key: |
        -----BEGIN PRIVATE KEY-----
        (PEM key contents here)
        -----END PRIVATE KEY-----
      ssl_ca_cert:
        -----BEGIN PRIVATE KEY-----
        (PEM key contents here)
        -----END PRIVATE KEY-----
      tls_ktls: true
      tls_debug: true
      tls_min_version: TLSv1.3
      tls_ciphers: AES-256

This example configures an NFS service with TLS encryption enabled using
inline certificates.

TLS/SSL Parameters
~~~~~~~~~~~~~~~~~~

The following parameters can be used to configure TLS/SSL encryption for the NFS service:

* ``ssl`` (boolean): Enable or disable SSL/TLS encryption. Default is ``false``.

* ``certificate_source`` (string): Specifies the source of the TLS certificates.
  Options include:

  - ``cephadm-signed``: Use certificates signed by cephadm's internal CA
  - ``inline``: Provide certificates directly in the specification using ``ssl_cert``, ``ssl_key``, and ``ssl_ca_cert`` fields
  - ``reference``: Users can register their own certificate and key with certmgr and
    set the ``certificate_source`` to ``reference`` in the spec.

* ``ssl_cert`` (string): The SSL certificate in PEM format. Required when using
  ``inline`` certificate source.

* ``ssl_key`` (string): The SSL private key in PEM format. Required when using
  ``inline`` certificate source.

* ``ssl_ca_cert`` (string): The SSL CA certificate in PEM format. Required when
  using ``inline`` certificate source.

* ``custom_sans`` (list): List of custom Subject Alternative Names (SANs) to
  include in the certificate.

* ``tls_ktls`` (boolean): Enable kernel TLS (kTLS) for improved performance when
  available. Default is ``false``.

* ``tls_debug`` (boolean): Enable TLS debugging output. Useful for troubleshooting
  TLS issues. Default is ``false``.

* ``tls_min_version`` (string): Specify the minimum TLS version to accept.
  Examples: TLSv1.3, TLSv1.2

* ``tls_ciphers`` (string): Specify allowed cipher suites for TLS connections.
  Example: :-CIPHER-ALL:+AES-256-GCM

.. note:: When ``ssl`` is enabled, a ``certificate_source`` must be specified.
   If using ``inline`` certificates, all three certificate fields (``ssl_cert``,
   ``ssl_key``, ``ssl_ca_cert``) must be provided.

Cluster-level QoS can also be configured at deployment time by specifying
``cluster_qos_config`` and ``cluster_qos_port`` in the service spec.
See :ref:`mgr-nfs` (Cluster QoS management) for supported keys and
parameter constraints.

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      hosts:
        - host1
    spec:
      port: 2049
      cluster_qos_port: 31311
      cluster_qos_config:
        qos_type: PerShare
        enable_bw_control: true
        max_export_write_bw: 100MB
        max_export_read_bw: 100MB

The specification can then be applied by running the following command:

.. prompt:: bash #

   ceph orch apply -i nfs.yaml

gRPC/mTLS Example
-----------------

Cephadm generates and manages gRPC certificates automatically by default
(``cephadm-signed``). Administrators can also provide their own certificates
using ``inline`` or ``reference`` certificate sources.

.. note::
   gRPC and TLS (NFS data plane) are separate security domains and always use
   separate certificates, even when both are enabled. The gRPC server certificate
   authenticates the management endpoint; the TLS certificate (``ssl``) authenticates
   NFS file share access.

Here's an example NFS service specification with inline gRPC/mTLS certificates:

.. code-block:: yaml

    service_type: nfs
    service_id: mynfs
    placement:
      hosts:
      - ceph-node-0
    spec:
      port: 2049
      grpc_certificate_source: inline
      grpc_server_cert: |
        -----BEGIN CERTIFICATE-----
        (PEM cert contents here)
        -----END CERTIFICATE-----
      grpc_server_key: |
        -----BEGIN PRIVATE KEY-----
        (PEM key contents here)
        -----END PRIVATE KEY-----
      grpc_client_cert: |
        -----BEGIN CERTIFICATE-----
        (PEM cert contents here)
        -----END CERTIFICATE-----
      grpc_client_key: |
        -----BEGIN PRIVATE KEY-----
        (PEM key contents here)
        -----END PRIVATE KEY-----
      grpc_ca_cert: |
        -----BEGIN CERTIFICATE-----
        (PEM CA cert contents here)
        -----END CERTIFICATE-----

This example configures an NFS service with gRPC using inline certificates.

gRPC Parameters
~~~~~~~~~~~~~~~

* ``grpc_certificate_source`` (string): Specifies the source of the gRPC
  certificates. Options include:

  - ``cephadm-signed`` (default): Cephadm automatically generates and signs a
    per-host gRPC server certificate (with the host IP in the SAN field) and a
    per-service client certificate, all using its internal cluster CA.
  - ``inline``: Provide all five certificates and keys directly in the
    specification.
  - ``reference``: Certificates are pre-loaded into certmgr store and referenced
    by name. Only ``grpc_certificate_source: reference`` is needed in the spec.
    Pre-load all five objects before applying the spec using the exact registered
    names and the correct scope flags:

    .. prompt:: bash #

       # Server cert + key — SERVICE scope (--service-name only, no --hostname)
       # The server cert must include the IP addresses of ALL NFS hosts in
       # its SAN field so that gRPC clients can verify every daemon.
       ceph orch certmgr cert set nfs_grpc_server_cert \
           --service-name nfs.<svc_id> -i server.crt
       ceph orch certmgr key set nfs_grpc_server_key \
           --service-name nfs.<svc_id> -i server.key

       # Client cert + key — SERVICE scope (--service-name only, no --hostname)
       ceph orch certmgr cert set nfs_grpc_client_cert \
           --service-name nfs.<svc_id> -i client.crt
       ceph orch certmgr key set nfs_grpc_client_key \
           --service-name nfs.<svc_id> -i client.key

       # CA cert — SERVICE scope (--service-name only, no --hostname)
       ceph orch certmgr cert set nfs_grpc_ca_cert \
           --service-name nfs.<svc_id> -i ca.crt

    If a previous deployment auto-generated any of these objects, add ``--force``
    to override them.

* ``grpc_server_cert`` (string): The gRPC server certificate in PEM format.
  Required when using ``inline`` certificate source. Must include the NFS host
  IP in the Subject Alternative Name (SAN) field.

* ``grpc_server_key`` (string): The gRPC server private key in PEM format.
  Required when using ``inline`` certificate source.

* ``grpc_client_cert`` (string): The gRPC client certificate in PEM format.
  Required when using ``inline`` certificate source. Must be signed by the same
  CA as the server certificate (``grpc_ca_cert``). No SAN or IP required in the
  certificate itself.

* ``grpc_client_key`` (string): The gRPC client private key in PEM format.
  Required when using ``inline`` certificate source.

* ``grpc_ca_cert`` (string): The CA certificate in PEM format used by the gRPC
  server to verify client certificates. Required when using ``inline``
  certificate source.

* ``grpc_port`` (integer, default ``50051``): The port the gRPC server
  listens on. Must be between 1 and 65535.

.. note::
   When ``grpc_certificate_source`` is set to ``inline``, all five fields
   (``grpc_server_cert``, ``grpc_server_key``, ``grpc_client_cert``,
   ``grpc_client_key``, ``grpc_ca_cert``) must be provided.

Accessing gRPC Client Certificates
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Cephadm automatically deploys a client certificate bundle
to all admin nodes (hosts with the ``_admin`` label).

For the default ``cephadm-signed`` mode, a single shared certificate is used
for all NFS services (all share the same cluster CA):

.. code-block:: text

   /var/lib/ceph/<fsid>/nfs_grpc-client-certs/cephadm-signed/

For ``inline`` or ``reference`` mode, each service gets its own sub-directory
(each service may use a different CA):

.. code-block:: text

   /var/lib/ceph/<fsid>/nfs_grpc-client-certs/nfs.<svc_id>/

Each directory contains the following files:

.. code-block:: text

   ca.crt      # CA certificate
   client.crt  # Client certificate
   client.key  # Client private key

Inside a ``cephadm shell`` the path is accessible under ``/srv/ceph/``:

.. prompt:: bash #

   cephadm shell
   ls /srv/ceph/<fsid>/nfs_grpc-client-certs/cephadm-signed/
   # ca.crt  client.crt  client.key

Use the certificates with ``grpcurl`` to connect to the NFS gRPC server:

.. prompt:: bash #

   cd /srv/ceph/<fsid>/nfs_grpc-client-certs/cephadm-signed/
   grpcurl -cacert ca.crt -cert client.crt -key client.key <NFS-Node-IP>:<grpc_port> list

.. note::
   Certificates are deployed to all admin nodes automatically. No manual
   certificate setup is needed when using the default ``cephadm-signed`` mode.
   For ``reference`` mode the bundle is only deployed when the client cert and CA
   have been pre-loaded into certmgr. If they are absent the folder is not created
   and the admin should use their own cert files directly.

The specification can then be applied by running the following command:

.. prompt:: bash #

   ceph orch apply -i nfs.yaml

.. _cephadm-ha-nfs:

High-availability NFS
=====================

Deploying an *ingress* service for an existing *nfs* service will provide:

* a stable, virtual IP that can be used to access the NFS server
* failover between hosts if there is a host failure
* load distribution across multiple NFS gateways (although this is rarely necessary)

Ingress for NFS can be deployed for an existing NFS service
(``nfs.mynfs`` in this example) with the following specification:

.. code-block:: yaml

    service_type: ingress
    service_id: nfs.mynfs
    placement:
      count: 2
    spec:
      backend_service: nfs.mynfs
      frontend_port: 2049
      monitor_port: 9000
      virtual_ip: 10.0.0.123/24
      haproxy_peer_communication_port: <integer> # optional: NFS ingress only; HAProxy peer TCP port (default 1024)
      haproxy_log_target: <string> # optional: Default is journald. Use none to disable logging.
      haproxy_log_level: <string> # optional: Default is info.

A few notes:

  * The *virtual_ip* must include a CIDR prefix length, as in the
    example above.  The virtual IP will normally be configured on the
    first identified network interface that has an existing IP in the
    same subnet.  You can also specify a *virtual_interface_networks*
    property to match against IPs in other networks; see
    :ref:`ingress-virtual-ip` for more information.
  * The *monitor_port* is used to access the haproxy load status
    page.  The user is ``admin`` by default, but can be modified
    via an *admin* property in the spec.  If a password is not
    specified via a *password* property in the spec, the auto-generated password
    can be found with:

    .. prompt:: bash #

	ceph config-key get mgr/cephadm/ingress.<svc_id>/monitor_password

    For example:

    .. prompt:: bash #

	ceph config-key get mgr/cephadm/ingress.nfs.myfoo/monitor_password

  * The optional ``haproxy_peer_communication_port`` is used when ``backend_service``
    refers to an NFS service. HAProxy uses this TCP port for peer communication
    (stick-table synchronization between HAProxy instances on different hosts). The
    default is *1024*. Cephadm reserves this port alongside other ingress ports when
    scheduling daemons. Set a different value if *1024* is already in use or blocked.
    For RGW backends, HAProxy does not use a peers section, so this field is not applicable.

  * HAProxy request logging is on by default. It is controlled by ``haproxy_log_target``
    (``journald`` by default, ``none`` to disable) and ``haproxy_log_level`` (``info`` by
    default). Read the logs with ``cephadm logs --name <haproxy-daemon>`` or
    ``journalctl``. See the RGW ingress docs for the full field descriptions.

  * The backend service (``nfs.mynfs`` in this example) should include
    a *port* property that is not 2049 to avoid conflicting with the
    ingress service, which could be placed on the same host(s).

NFS with virtual IP but no haproxy
----------------------------------

Cephadm also supports deploying nfs with keepalived but not haproxy. This
offers a virtual IP supported by keepalived that the nfs daemon can directly bind
to instead of having traffic go through haproxy.

In this setup, you'll either want to set up the service using the nfs module
(see :ref:`nfs-module-cluster-create`) or place the ingress service first, so
the virtual IP is present for the nfs daemon to bind to. The ingress service
should include the attribute ``keepalive_only`` set to true. For example

.. code-block:: yaml

    service_type: ingress
    service_id: nfs.foo
    placement:
      count: 1
      hosts:
      - host1
      - host2
      - host3
    spec:
      backend_service: nfs.foo
      monitor_port: 9049
      virtual_ip: 192.168.122.100/24
      keepalive_only: true

Then, an nfs service could be created that specifies a ``virtual_ip`` attribute
that will tell it to bind to that specific IP.

.. code-block:: yaml

    service_type: nfs
    service_id: foo
    placement:
      count: 1
      hosts:
      - host1
      - host2
      - host3
    spec:
      port: 2049
      virtual_ip: 192.168.122.100

Note that in these setups, one should make sure to include ``count: 1`` in the
nfs placement, as it's only possible for one nfs daemon to bind to the virtual IP.

NFS with HAProxy Protocol Support
----------------------------------

Cephadm supports deploying NFS in High-Availability mode with additional
HAProxy protocol support. This works just like High-availability NFS but also
supports client IP level configuration on NFS Exports.  This feature requires
`NFS-Ganesha v5.0`_ or later.

.. _NFS-Ganesha v5.0: https://github.com/nfs-ganesha/nfs-ganesha/wiki/ReleaseNotes_5

To use this mode, you'll either want to set up the service using the nfs module
(see :ref:`nfs-module-cluster-create`) or manually create services with the
extra parameter ``enable_haproxy_protocol`` set to true. Both NFS Service and
Ingress service must have ``enable_haproxy_protocol`` set to the same value.
For example:

.. code-block:: yaml

    service_type: ingress
    service_id: nfs.foo
    placement:
      count: 1
      hosts:
      - host1
      - host2
      - host3
    spec:
      backend_service: nfs.foo
      monitor_port: 9049
      virtual_ip: 192.168.122.100/24
      enable_haproxy_protocol: true

.. code-block:: yaml

    service_type: nfs
    service_id: foo
    placement:
      count: 1
      hosts:
      - host1
      - host2
      - host3
    spec:
      port: 2049
      enable_haproxy_protocol: true


Further Reading
===============

* CephFS: :ref:`cephfs-nfs`
* MGR: :ref:`mgr-nfs`
