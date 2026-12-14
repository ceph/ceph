.. _ceph-nvmeof:

======================
 Ceph NVMe-oF Gateway
======================

.. meta::
   :description: How Ceph NVMe-oF gateways export RBD images over NVMe/TCP to Linux and VMware hosts, and how a gateway group provides high availability, scales out and supports discovery.
   :ceph-page-type: concept

Storage administrators can install and configure NVMe over Fabrics (NVMe-oF)
gateways for a Ceph cluster. With Ceph NVMe-oF gateways, you can run a fully
integrated block storage infrastructure with all features and benefits of a
conventional Storage Area Network (SAN).

The NVMe-oF gateway exports RBD images via the NVMe over TCP (NVMe/TCP)
protocol. Initiators (clients) send NVMe-oF commands to targets (storage
devices or images), over an Internet Protocol network. For VMware clients, the
NVMe/TCP volumes appear as VMFS Datastore and for Linux clients, the NVMe/TCP
volumes appear as block devices.

.. ditaa::
                  Cluster Network (optional)
                 +-------------------------------------------+
                 |             |               |             |
             +-------+     +-------+       +-------+     +-------+
             |       |     |       |       |       |     |       |
             | OSD 1 |     | OSD 2 |       | OSD 3 |     | OSD N |
             |    {s}|     |    {s}|       |    {s}|     |    {s}|
             +-------+     +-------+       +-------+     +-------+
                 |             |               |             |
      +--------->|             |  +---------+  |             |<----------+
      :          |             |  |   RBD   |  |             |           :
      |          +----------------|  Image  |----------------+           |
      |           Public Network  |    {d}  |                            |
      |                           +---------+                            |
      |                                                                  |
      |                      +--------------------+                      |
      |   +--------------+   | NVMeoF Initiators  |   +--------------+   |
      |   |  NVMe‐oF GW  |   |    +-----------+   |   | NVMe‐oF GW   |   |
      +-->|  RBD Module  |<--+    | Various   |   +-->|  RBD Module  |<--+
          |              |   |    | Operating |   |   |              |
          +--------------+   |    | Systems   |   |   +--------------+
                             |    +-----------+   |
                             +--------------------+

============================================
High Availability with NVMe-oF gateway group
============================================

High Availability (HA) provides I/O and control path redundancies for the host initiators. High Availability is also sometimes referred to as failover and failback support. The redundancy that HA creates is critical to protect against one or more gateway failures. With HA, the host can continue the I/O with only the possibility of performance latency until the failed gateways are back and functioning correctly.

NVMe-oF gateways are virtually grouped into gateway groups and the HA domain sits within the gateway group. An NVMe-oF gateway group currently supports eight gateways. Each NVMe-oF gateway in the gateway group can be used as a path to any of the subsystems or namespaces that are defined in that gateway group. HA is effective with two or more gateways in a gateway group.

High Availability is enabled by default. To use High Availability, a minimum of two gateways and listeners must be defined for the subsystems on every GW.

It is important to create redundancy between the host and the gateways. To create a fully redundant network connectivity, be sure that the host has two Ethernet ports that are connected to the gateways over a network with redundancy (for example, two network switches).

The HA feature uses the Active/Standby approach for each namespace. Using Active/Standby means that at any point in time, only one of the NVMe-oF gateways in the group serve I/O from the host to a specific namespace. To properly use all NVMe-oF gateways, each namespace is assigned to a different load-balancing group. The number of load-balancing groups is equal to the number of NVMe-oF gateways in the gateway group.

If one or more gateways in the group die or cannot be seen by the Ceph NVMe-oF
monitor, an automatic failover is triggered. Another gateway in the group will
assume responsibility for the load-balancing group of the failed gateway(s).
There is no client service interruption: another GW will continue serving these
namespaces. If the failing gateway(s) become reachable again, failback is
automatically triggered.

The NVMe-oF initiator on the host will also continue trying to connect a
failing gateway for the duration specified in the ``connect-all`` command. The
recommended value is 1800 seconds.

================================
Scaling-out with NVMe-oF gateway
================================

The NVMe-oF gateway supports scale-out. NVMe-oF gateway scale-out supports:
Up to four NVMe-oF gateway groups.
Up to eight NVMe-oF gateways in a gateway group (the qualified limit; the default configuration allows up to 16, which has not been qualified).
Up to 128 NVMe-oF subsystems within a gateway group.
Up to 128 hosts per NVMe-oF subsystem.
4096 namespaces per gateway group.

=========================
NVMe-oF gateway Discovery
=========================

Ceph NVMe-oF gateways support Discovery. Each Ceph NVMe-oF gateway runs a
Discovery Controller. The Discovery Controller reports all of the subsystems in
the gateway group that the host is allowed to access.

.. toctree::
  :maxdepth: 1

  Requirements <nvmeof-requirements>
  Configuring the NVMe-oF Target <nvmeof-target-configure>
  Configuring the NVMe-oF Initiators <nvmeof-initiators>
