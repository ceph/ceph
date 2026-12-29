=================================
 Network Configuration Reference
=================================

.. meta::
   :description: Ceph network options for public and cluster networks, daemon addresses, bind ports, TCP, messenger types and RDMA, with iptables rules for Monitor, MDS, Manager and OSD ports.
   :ceph-page-type: reference

Careful network infrastructure and configuration is critical for building a
resilient and high-performance :term:`Ceph Storage Cluster`. The Ceph Storage
Cluster does not perform request routing or dispatching on behalf of
the :term:`Ceph Client`. Instead, Ceph clients make requests directly to Ceph
OSD Daemons. Ceph OSDs perform data replication on behalf of Ceph clients,
which imposes additional load on Ceph networks.

Our Quick Start configurations provide a minimal Ceph configuration file that
includes Monitor IP addresses and daemon host names. Unless you specify a
cluster network, Ceph assumes a single *public* network. Ceph functions just
fine with only a public network in many deployments, especially with 25GE or
faster network links.  Clusters with high client traffic may experience
significant resilience and performance improvement by provisioning a second,
private network.

It is possible to run a Ceph Storage Cluster with two networks: a *public*
(*client*, *front-side*) network and a *cluster* (*private*, *replication*,
*back-side*) network.  However, this approach complicates network configuration,
costs, and management, and often may not have a significant impact on overall
performance. If the network technology in use is slow by modern standards, say
1GE or for dense or SSD nodes 10GE, you may wish to bond more than two links for
sufficient throughput and/or implement a dedicated replication network.

We recommend that for resilience and capacity network interfaces are bonded
and connect to redundant switches.  Bonding should be active/active,
or implement a layer 3 multipath strategy with FRR or similar technology. When
using LACP bonding it is important to consult your organization's network team
to determine the proper transmit hash policy. Usually this is 2+3 or 3+4. The
wrong choice can result in imbalanced network link utilization with a fraction
of the available throughput.  Network observability tools including ``bmon``
and ``iftop`` and ``netstat`` are invaluable when ensuring that bond member
links are well-utilized.

If, despite the complexity, one still wishes to provision a dedicated replication
network for a Ceph cluster, each :term:`Ceph Node` will need to have more than
one network interface or VLAN. See `Hardware Recommendations - Networks`_ for additional details.

.. ditaa::
                               +-------------+
                               | Ceph Client |
                               +----*--*-----+
                                    |  ^
                            Request |  : Response
                                    v  |
 /----------------------------------*--*-------------------------------------------\
 |                              Public Network                                     |
 \-----*--*--------------*--*-------------*--*------------*--*------------*--*-----/
       ^  ^              ^  ^             ^  ^            ^  ^            ^  ^
       |  |              |  |             |  |            |  |            |  |
       |  :              |  :             |  :            |  :            |  :
       v  v              v  v             v  v            v  v            v  v
 +-----*--*-----+    +---*--*---+     +---*--*---+    +---*--*---+    +---*--*---+
 | Ceph Monitor |    | Ceph MDS |     | Ceph OSD |    | Ceph OSD |    | Ceph OSD |
 +--------------+    +----------+     +---*--*---+    +---*--*---+    +---*--*---+
                                          ^  ^            ^  ^            ^  ^
     The optional cluster network         |  |            |  |            |  |
     carries OSD replication and          |  :            |  :            |  :
     recovery traffic                     v  v            v  v            v  v
 /----------------------------------------*--*------------*--*------------*--*----\
 |   cCCC                      Cluster Network                                    |
 \--------------------------------------------------------------------------------/

A cluster network is optional. Without one, all traffic, including OSD
replication, recovery, and heartbeats, uses the public network. When a cluster
network is configured, only OSDs use it: Monitors, MDSes, Managers, and clients
reach OSDs over the public network. OSDs then send heartbeats to each other over
both networks, and both must work: an OSD reports a peer down to the Monitors if
the peer's heartbeats stop on either network. If the cluster network fails
while the public network still works, OSDs report one another down and can
flap, which disrupts client I/O. This is one reason not to configure a cluster
network unless it is needed for bandwidth.


.. _network-config-ip-tables:

IP Tables
=========

By default, daemons `bind`_ to ports within the ``6800:7568`` range. You may
configure this range at your discretion. Before configuring your IP tables,
check the default ``iptables`` configuration.

For every port that a cephadm-managed cluster uses, see :ref:`cephadm-ports`.

.. prompt:: bash $

   sudo iptables -L

Some Linux distributions include rules that reject all inbound requests
except SSH from all network interfaces. For example::

	REJECT all -- anywhere anywhere reject-with icmp-host-prohibited

You will need to delete these rules on both your public and cluster networks
initially, and replace them with appropriate rules when you are ready to 
harden the ports on your Ceph nodes.

.. note:: Docker and Podman containers may experience disruption when rules
	  are adjusted or reloaded.  You may find it best to update rules on
	  cluster nodes by serially setting maintenance mode, stopping
	  container services, applying rule changes, then starting container
	  services and exiting maintenance mode.


Monitor IP Tables
-----------------

Ceph Monitors listen on ports ``3300`` and ``6789`` by
default. Additionally, Ceph Monitors always operate on the public
network. When you add the rule using the example below, make sure you
replace ``{iface}`` with the public network interface (e.g., ``eth0``,
``eth1``, etc.), ``{ip-address}`` with the IP address of the public
network and ``{netmask}`` with the netmask for the public network.

.. prompt:: bash $

   sudo iptables -A INPUT -i {iface} -p tcp -s {ip-address}/{netmask} --dport 6789 -j ACCEPT


MDS and Manager IP Tables
-------------------------

A :term:`Ceph Metadata Server` or :term:`Ceph Manager` listens on the first 
available port on the public network beginning at port 6800. Note that this 
behavior is not deterministic, so if you are running more than one OSD or MDS
on the same host, or if you restart the daemons within a short window of time,
the daemons will bind to higher ports. You should open the entire 6800-7568
range by default.  When you add the rule using the example below, make sure
you replace ``{iface}`` with the public network interface (e.g., ``eth0``,
``eth1``, etc.), ``{ip-address}`` with the IP address of the public network
and ``{netmask}`` with the netmask of the public network.

For example:

.. prompt:: bash $

   sudo iptables -A INPUT -i {iface} -m multiport -p tcp -s {ip-address}/{netmask} --dports 6800:7568 -j ACCEPT


OSD IP Tables
-------------

By default, Ceph OSD Daemons `bind`_ to the first available ports on a Ceph Node
beginning at port 6800.  Note that this behavior is not deterministic, so if you
are running more than one OSD or MDS on the same host, or if you restart the
daemons within a short window of time, the daemons will bind to higher ports.
Each Ceph OSD Daemon on a Ceph Node may use up to four ports:

#. One for talking to clients and monitors.
#. One for sending data to other OSDs.
#. Two for heartbeating on each interface.

.. ditaa::
              /---------------\
              |      OSD      |
              |           +---+----------------+-----------+
              |           | Clients & Monitors | Heartbeat |
              |           +---+----------------+-----------+
              |               |
              |           +---+----------------+-----------+
              |           | Data Replication   | Heartbeat |
              |           +---+----------------+-----------+
              | cCCC          |
              \---------------/

When a daemon fails and restarts without letting go of the port, the restarted
daemon will bind to a new port. You should open the entire 6800-7568 port range
to handle this possibility.

If you set up separate public and cluster networks, you must add rules for both
the public network and the cluster network, because clients will connect using
the public network and other Ceph OSD Daemons will connect using the cluster
network. When you add the rule using the example below, make sure you replace
``{iface}`` with the network interface (e.g., ``eth0``, ``eth1``, etc.),
``{ip-address}`` with the IP address and ``{netmask}`` with the netmask of the
public or cluster network. For example:

.. prompt:: bash $

   sudo iptables -A INPUT -i {iface}  -m multiport -p tcp -s {ip-address}/{netmask} --dports 6800:7568 -j ACCEPT

.. tip:: If you run Ceph Metadata Servers on the same Ceph Node as the 
   Ceph OSD Daemons, you can consolidate the public network configuration step. 


Ceph Networks
=============

To configure Ceph networks, you must add a network configuration to the
``[global]`` section of the configuration file. Our 5-minute Quick Start
provides a trivial Ceph configuration file that assumes one public network
with client and server on the same network and subnet. Ceph functions just fine
with a public network only. However, Ceph allows you to establish much more
specific criteria, including multiple IP network and subnet masks for your
public network. You can also establish a separate cluster network to handle OSD
heartbeat, object replication and recovery traffic. Don't confuse the IP
addresses you set in your configuration with the public-facing IP addresses
network clients may use to access your service. Typical internal IP networks are
often ``192.168.0.0`` or ``10.0.0.0``.

.. tip:: If you specify more than one IP address and subnet mask for
   either the public or the cluster network, the subnets within the network
   must be capable of routing to each other. Additionally, make sure you
   include each IP address/subnet in your IP tables and open ports for them
   as necessary.

.. note:: Ceph uses `CIDR`_ notation for subnets (e.g., ``10.0.0.0/24``).

When you have configured your networks, you may restart your cluster or restart
each daemon. Ceph daemons bind dynamically, so you do not have to restart the
entire cluster at once if you change your network configuration.


Public Network
--------------

To configure a public network, add the following option to the ``[global]``
section of your Ceph configuration file. 

.. code-block:: ini

	[global]
		# ... elided configuration
		public_network = {public-network/netmask}

.. _cluster-network:

Cluster Network
---------------

If you declare a cluster network, OSDs will route heartbeat, object replication
and recovery traffic over the cluster network. This may improve performance
compared to using a single network. To configure a cluster network, add the
following option to the ``[global]`` section of your Ceph configuration file. 

.. code-block:: ini

	[global]
		# ... elided configuration
		cluster_network = {cluster-network/netmask}

We prefer that the cluster network is **NOT** reachable from the public network
or the Internet for added security.

Ceph Daemons
============

Monitor daemons are each configured to bind to a specific IP address.  These
addresses are normally configured by your deployment tool.  Other components
in the Ceph cluster discover the monitors via the ``mon host`` configuration
option, normally specified in the ``[global]`` section of the ``ceph.conf`` file.

.. code-block:: ini

     [global]
         mon_host = 10.0.0.2, 10.0.0.3, 10.0.0.4

The ``mon_host`` value can be a list of IP addresses or a name that is
looked up via DNS.  In the case of a DNS name with multiple A or AAAA
records, all records are probed in order to discover a monitor.  Once
one monitor is reached, all other current monitors are discovered, so
the ``mon host`` configuration option only needs to be sufficiently up
to date such that a client can reach one monitor that is currently online.

The MGR, OSD, and MDS daemons will bind to any available address and
do not require any special configuration.  However, it is possible to
specify a specific IP address for them to bind to with the ``public
addr`` (and/or, in the case of OSD daemons, the ``cluster addr``)
configuration option.  For example,

.. code-block:: ini

	[osd.0]
		public_addr = {host-public-ip-address}
		cluster_addr = {host-cluster-ip-address}

.. topic:: One NIC OSD in a Two Network Cluster

   Generally, we do not recommend deploying an OSD host with a single network interface in a 
   cluster with two networks. However, you may accomplish this by forcing the 
   OSD host to operate on the public network by adding a ``public_addr`` entry
   to the ``[osd.n]`` section of the Ceph configuration file, where ``n`` 
   refers to the ID of the OSD with one network interface. Additionally, the public
   network and cluster network must be able to route traffic to each other, 
   which we don't recommend for security reasons.


Network Config Settings
=======================

Network configuration settings are not required. Ceph assumes a public network
with all hosts operating on it unless you specifically configure a cluster 
network.


Public Network
--------------

The public network configuration allows you to specifically define IP addresses
and subnets for the public network. You may specifically assign static IP 
addresses or override ``public_network`` settings using the ``public_addr``
setting for a specific daemon.

.. confval:: public_network_interface
.. confval:: public_network
.. confval:: public_addr

Cluster Network
---------------

The cluster network configuration allows you to declare a cluster network, and
specifically define IP addresses and subnets for the cluster network. You may
specifically assign static IP addresses or override ``cluster_network``
settings using the ``cluster_addr`` setting for specific OSD daemons.


.. confval:: cluster_network_interface
.. confval:: cluster_network
.. confval:: cluster_addr

Bind
----

Bind settings set the default port ranges Ceph OSD and MDS daemons use. The
default range is ``6800:7568``. Ensure that your `IP Tables`_ configuration
allows you to use the configured port range.

You may also enable Ceph daemons to bind to IPv6 addresses instead of IPv4
addresses.

.. confval:: ms_bind_port_min
.. confval:: ms_bind_port_max
.. confval:: ms_bind_ipv4
.. confval:: ms_bind_ipv6
.. confval:: public_bind_addr

TCP
---

Ceph disables TCP buffering by default.

.. confval:: ms_tcp_nodelay
.. confval:: ms_tcp_rcvbuf

General Settings
----------------

.. confval:: ms_type
.. confval:: ms_public_type
.. confval:: ms_cluster_type
.. confval:: ms_async_op_threads
.. confval:: ms_initial_backoff
.. confval:: ms_max_backoff
.. confval:: ms_die_on_bad_msg
.. confval:: ms_dispatch_throttle_bytes
.. confval:: ms_inject_socket_failures

.. _rados-config-rdma:

RDMA
----

.. warning:: The RDMA transport (``async+rdma``) is experimental, and its
   support is limited.

To send all messenger traffic over RDMA, set :confval:`ms_type` to
``async+rdma``. To use RDMA on only the public network or only the cluster
network, set :confval:`ms_public_type` or :confval:`ms_cluster_type` instead.
Set the RDMA options before the daemons start. Daemons read most of them once,
when they first set up the RDMA device.

Before you enable RDMA, check the following:

- The transport. With :confval:`ms_async_rdma_type` set to ``ib``, the default,
  for InfiniBand and RoCE, each RDMA connection begins with a TCP connection to
  the peer's messenger address. The two ends use that TCP connection to
  exchange queue pair details, so every daemon must also be reachable over TCP
  at its messenger address. For iWARP, set :confval:`ms_async_rdma_type` to
  ``iwarp`` and :confval:`ms_async_rdma_cm` to ``true``.
- The device, port, and GID. Run ``ibv_devinfo`` to find the device name and an
  active port, and set :confval:`ms_async_rdma_device_name` and
  :confval:`ms_async_rdma_port_num`. On RoCE, set
  :confval:`ms_async_rdma_gid_idx` to the GID table entry for the IP address
  and RoCE version to use.
- The locked-memory limit. Ceph registers its send and receive buffers with the
  RDMA device, which locks them in memory. A daemon logs a warning when it sets
  up RDMA unless its locked-memory limit (``ulimit -l``) is unlimited.
- Containers. cephadm configures RDMA device access and an unlimited
  locked-memory limit only for NFS daemons that have ``enable_rdma`` set (see
  the NFS over RDMA section of :ref:`deploy-cephadm-nfs-ganesha`). For other
  daemons that run in containers, check that the container can open the RDMA
  device and that its locked-memory limit is high enough.

For example, to use RDMA on the cluster network with the device ``mlx5_0``,
port 1, and GID index 3, run the following commands and then restart the OSDs:

.. prompt:: bash #

   ceph config set global ms_cluster_type async+rdma
   ceph config set global ms_async_rdma_device_name mlx5_0
   ceph config set global ms_async_rdma_port_num 1
   ceph config set global ms_async_rdma_gid_idx 3

.. confval:: ms_async_rdma_type
.. confval:: ms_async_rdma_cm
.. confval:: ms_async_rdma_device_name
.. confval:: ms_async_rdma_port_num
.. confval:: ms_async_rdma_gid_idx
.. confval:: ms_async_rdma_local_gid
.. confval:: ms_async_rdma_roce_ver
.. confval:: ms_async_rdma_sl
.. confval:: ms_async_rdma_dscp
.. confval:: ms_async_rdma_support_srq
.. confval:: ms_async_rdma_receive_queue_len
.. confval:: ms_async_rdma_receive_buffers
.. confval:: ms_async_rdma_send_buffers
.. confval:: ms_async_rdma_buffer_size
.. confval:: ms_async_rdma_enable_hugepage
.. confval:: ms_async_rdma_polling_us


.. _Hardware Recommendations - Networks: ../../../start/hardware-recommendations#networks
.. _Monitor / OSD Interaction: ../mon-osd-interaction
.. _Message Signatures: ../auth-config-ref#signatures
.. _CIDR: https://en.wikipedia.org/wiki/Classless_Inter-Domain_Routing
.. _Nagle's Algorithm: https://en.wikipedia.org/wiki/Nagle's_algorithm
