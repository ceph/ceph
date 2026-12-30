.. _ceph_block_device:

===================
 Ceph Block Device
===================

.. meta::
   :description: Ceph block devices (RBD): create images, attach them to hosts and virtual machines, export them through gateways, protect and tune them, and look up their settings.
   :ceph-page-type: assembly

.. index:: Ceph Block Device; introduction

A :term:`Ceph Block Device` (RBD) image presents its data as blocks, each a
sequence of bytes (often 512). Images are thin-provisioned and resizable,
store their data striped over multiple :term:`OSDs <Ceph OSD>`, and use
:term:`RADOS` capabilities such as snapshotting, replication, and strong
consistency. Linux hosts use an image through the kernel module, and
applications use it through the ``librbd`` library. Both talk to the cluster
over the :abbr:`RADOS (Reliable Autonomic Distributed Object Store)` protocol.
To use Ceph Block Devices, you must have access to a running Ceph cluster.

.. ditaa::

            +------------------------+ +------------------------+
            |     Kernel Module      | |        librbd          |
            +------------------------+-+------------------------+
            |                   RADOS Protocol                  |
            +------------------------+-+------------------------+
            |          OSDs          | |        Monitors        |
            +------------------------+ +------------------------+

.. toctree::
   :maxdepth: 1
   :hidden:

   Basic Commands <rados-rbd-cmds>
   Operations <rbd-operations>
   Integrations <rbd-integrations>
   Troubleshooting <rbd-troubleshooting>
   Manpages <man/index>
   APIs <api/index>

.. rubric:: Create and Manage Images

- :ref:`Creating and Mounting a Block Device <quick-rbd>`: create a first
  image on a new cluster, map it on a Linux client, and mount a file system
  on it.
- :doc:`Basic Block Device Commands <rados-rbd-cmds>`: create a
  :term:`pool <Pools>` and a user, then create, list, inspect, resize, remove,
  and restore images.

.. rubric:: Attach Images to Hosts and Virtual Machines

- :doc:`rbd-ko`: map an image to a device such as ``/dev/rbd0`` on a Linux
  host, show the mapping, and unmap it.
- :doc:`Windows <rbd-windows>`: map images as disks on a Windows host, and
  use them for Hyper-V virtual machines.
- :doc:`QEMU <qemu-rbd>`: create images and attach them to virtual machines
  that run on QEMU with :abbr:`KVM (Kernel-based Virtual Machine)`.
- :doc:`libvirt <libvirt>`: set up libvirt so that its virtual machines use
  images through QEMU and ``librbd``.
- :doc:`OpenStack <rbd-openstack>`: attach images to OpenStack instances
  through libvirt and QEMU.
- :doc:`CloudStack <rbd-cloudstack>`: use images as CloudStack primary
  storage through libvirt and QEMU.
- `OpenNebula`_: use images in an OpenNebula Ceph datastore through libvirt
  and QEMU, as described in the OpenNebula documentation.
- :doc:`Kubernetes <rbd-kubernetes>`: use images as Kubernetes volumes, which
  :ref:`Ceph CSI <ceph-csi>` creates and maps on worker nodes.
- :doc:`Nomad <rbd-nomad>`: use images for Nomad workloads, which Ceph CSI
  provisions or imports.

.. rubric:: Export Images through a Gateway

- :ref:`NVMe-oF Gateway <ceph-nvmeof>`: export images over NVMe/TCP to Linux
  and VMware hosts.
- :ref:`iSCSI Gateway <ceph-iscsi>`: export images as SCSI disks over iSCSI
  to clients without Ceph support. The iSCSI gateway is deprecated, and new
  deployments should not use it.

.. rubric:: Protect and Move Images

- :doc:`Snapshots <rbd-snapshot>`: create, list, roll back, and delete
  snapshots, and clone images from a snapshot.
- :doc:`RBD Mirroring <rbd-mirroring>`: mirror images asynchronously between
  two Ceph clusters, journal-based or snapshot-based.
- :doc:`Image Live-Migration <rbd-live-migration>`: move an image to another
  pool, image format, or layout, or import one from another Ceph cluster or
  an external data source.
- :doc:`Image Encryption <rbd-encryption>`: encrypt an image with LUKS.

.. rubric:: Tune and Test Performance

- :doc:`Persistent Read-only Cache <rbd-persistent-read-only-cache>`: cache a
  parent image on the local disk of a client host, to speed up reads from its
  clones.
- :doc:`Persistent Write Log Cache <rbd-persistent-write-log-cache>`: keep a
  persistent write-back cache for ``librbd`` clients on a local SSD.
- :doc:`RBD Replay <rbd-replay>`: capture an RBD workload and replay it,
  against the same image or a different one.

.. rubric:: Learn

- :ref:`Ceph Clients <architecture_ceph_clients>`: how Ceph stripes an image
  over objects and spreads them across the cluster through
  :term:`placement groups <Placement Groups (PGs)>`.
- :ref:`RBD Exclusive Locks <rbd-exclusive-locks>`: how write access to an
  image passes between clients, and how a client that takes over the lock
  blocklists a holder that stopped responding.

.. rubric:: Look Up

- :ref:`Block Device Troubleshooting <rbd-troubleshooting>`: look up an error
  or behavior by what you see, with its cause and its fix.
- :doc:`rbd-config-ref`: the ``librbd`` options, including RBD caching, and
  the image features.
- :doc:`Manpages <man/index>`: ``rbd``, ``rbd-nbd``, ``rbdmap``, and the
  other block device commands.
- :doc:`APIs <api/index>`: the ``librbd`` Python API.

.. rubric:: Next Steps

- Run the :ref:`Ceph Object Gateway <object-gateway>` and the
  :ref:`Ceph File System <ceph-file-system>` on the same cluster, at the same
  time as block devices.

.. rubric:: Additional Resources

- :ref:`Troubleshooting <rados_troubleshooting>`: what to check when a
  cluster is unhealthy.
- :doc:`Glossary </glossary>`: definitions of the terms used throughout this
  documentation.
- :ref:`Documenting Ceph <documenting_ceph>`: how to fix or improve this
  documentation.

.. _OpenNebula: https://docs.opennebula.io/stable/product/cluster_configuration/storage_system/ceph_ds/
