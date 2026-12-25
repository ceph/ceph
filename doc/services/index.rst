:orphan:

.. _storage-services:

==================
 Storage Services
==================

.. meta::
   :description: The four ways to use a Ceph cluster, block devices, CephFS, the Object Gateway, and Kubernetes volumes through Ceph-CSI, and where to learn, set up, run, fix, and look up each one.
   :ceph-page-type: assembly

One cluster serves block devices, a file system, and an object store at the
same time, and Ceph-CSI provides all three to Kubernetes. Each service has
its own page, which introduces the service and leads to its other pages.
This page is the way into each service: where to learn what it is, set it
up, run it, fix it, and look up its settings.

.. rubric:: Block Devices (RBD)

- :ref:`Ceph Block Device <ceph_block_device>`: the Block page, with every
  block device page grouped by task. Start here.
- **Learn.** :ref:`RBD Exclusive Locks <rbd-exclusive-locks>`: how write
  access to an image passes between clients. :ref:`Ceph Clients
  <architecture_ceph_clients>`: how an image is striped over objects and
  spread across the cluster.
- **Set Up.** :ref:`Creating and Mounting a Block Device <quick-rbd>`: a
  first image, mapped and mounted on a Linux client. :doc:`Basic Block
  Device Commands </rbd/rados-rbd-cmds>`: create a pool and a user, then
  create and manage images. :doc:`Kernel Module Operations </rbd/rbd-ko>`:
  map images on Linux hosts. :ref:`Ceph NVMe-oF Gateway <ceph-nvmeof>`:
  export images over NVMe/TCP, with the gateways deployed as the
  :ref:`NVMe-oF Service <deploy-cephadm-nvmeof>` under cephadm.
- **Operate.** :doc:`Snapshots </rbd/rbd-snapshot>`, :doc:`RBD Mirroring
  </rbd/rbd-mirroring>`, :doc:`Image Live-Migration
  </rbd/rbd-live-migration>`, and :doc:`Image Encryption
  </rbd/rbd-encryption>`: protect, move, and encrypt images.
- **Troubleshoot.** :ref:`Block Device Troubleshooting
  <rbd-troubleshooting>`: an error or behavior from ``rbd``, the kernel
  client, ``rbd-nbd``, QEMU, mirroring, or an NVMe-oF gateway, with its
  cause and fix. For a first image, see the Troubleshooting section of
  :ref:`quick-rbd`; for the cluster under it, see
  :ref:`rados_troubleshooting`.
- **Look Up.** :ref:`librbd Settings and Image Features <rbd-config-ref>`:
  the ``librbd`` options and the image features. :doc:`Ceph Block Device
  Manpages </rbd/man/index>`: ``rbd``, ``rbd-nbd``, ``rbdmap``, and the
  other block device commands. :doc:`Ceph Block Device APIs
  </rbd/api/index>`: the ``librbd`` Python API.

.. rubric:: File System (CephFS)

- :ref:`Ceph File System <ceph-file-system>`: the CephFS page, which
  introduces CephFS and leads to its pages. Start here.
- **Learn.** :doc:`MDS States </cephfs/mds-states>`: what a Metadata Server
  is doing in each state. :doc:`Differences from POSIX </cephfs/posix>`:
  where CephFS departs from POSIX semantics. :doc:`Application Best
  Practices </cephfs/app-best-practices>`: how applications should use a
  distributed file system.
- **Set Up.** :ref:`Create a Ceph File System <create-fs>`: the pools and
  the file system. :ref:`Deploying Metadata Servers <cephfs_add_remote_mds>`
  and :doc:`MDS Service </cephadm/services/mds>`: MDS daemons, by hand or
  with cephadm. :doc:`Mount CephFS: Prerequisites
  </cephfs/mount-prerequisites>`, then the :ref:`kernel driver
  <cephfs_mount_using_kernel_driver>`, :ref:`FUSE <cephfs_mount_using_fuse>`,
  or :ref:`Windows <ceph-dokan>`. :doc:`CephFS Client Capabilities
  </cephfs/client-auth>`: restrict a client to a path or a file system.
- **Set Up NFS and SMB.** :ref:`CephFS & RGW Exports over NFS <mgr-nfs>`
  and :ref:`File System Shares Over SMB <mgr-smb>`: export CephFS through
  the ``nfs`` and ``smb`` Manager modules. :ref:`NFS Service
  <deploy-cephadm-nfs-ganesha>` and :ref:`SMB Service
  <deploy-cephadm-smb-samba>`: the cephadm services underneath them.
  :ref:`NFS <cephfs-nfs>`: an NFS-Ganesha cluster configured by hand.
- **Operate.** :ref:`FS Volumes and Subvolumes <fs-volumes-and-subvolumes>`:
  volumes, subvolume groups, subvolumes, and their snapshots. :doc:`CephFS
  Quotas </cephfs/quota>`, :ref:`Snapshot Scheduling <snap-schedule>`,
  :ref:`CephFS Snapshot Mirroring <cephfs-mirroring>`, :ref:`Multiple
  Active MDS Daemons <cephfs-multimds>`, and :ref:`Upgrading the MDS
  Cluster <upgrade-mds-cluster>`: limit, snapshot, mirror, and scale a file
  system, and upgrade its MDS daemons in the right order.
- **Troubleshoot.** :doc:`Troubleshooting </cephfs/troubleshooting>`: slow
  or stuck operations, and client and MDS problems. :ref:`CephFS Health
  Messages <cephfs-health-messages>`: what each MDS health message means.
  :ref:`Disaster Recovery <cephfs-disaster-recovery>`: metadata damage and
  repair.
- **Look Up.** :ref:`CephFS Administrative Commands <cephfs-administration>`:
  the ``ceph fs`` commands. :ref:`MDS Config Reference <MDS Config
  Reference>` and :doc:`Client Configuration </cephfs/client-config-ref>`:
  the MDS and client options. :ref:`CephFS APIs <cephfs api>`:
  ``libcephfs`` for Python and Java. :doc:`ceph-fuse </man/8/ceph-fuse>`,
  :doc:`mount.ceph </man/8/mount.ceph>`, :doc:`cephfs-shell
  </man/8/cephfs-shell>`, :doc:`cephfs-top </man/8/cephfs-top>`, and
  :doc:`cephfs-mirror </man/8/cephfs-mirror>`: the man pages.

.. rubric:: Object Gateway (RGW)

- :ref:`Ceph Object Gateway <object-gateway>`: the Object Gateway page, with
  its pages grouped as configuration, administration, authentication, APIs,
  and other features. Start here.
- **Learn.** :ref:`RGW Multi-tenancy <rgw-multitenancy>`: tenants and how
  they separate buckets and users. :ref:`Pools <radosgw-pools>`: the pools
  that a gateway creates and uses. :doc:`RADOS Gateway Data Layout
  </radosgw/layout>`: how buckets and objects are stored in RADOS.
- **Set Up.** :doc:`RGW Service </cephadm/services/rgw>`: deploy gateways
  with cephadm, for one site or for a realm and zone. :ref:`Multi-Site
  <multisite>`: realms, zonegroups, and zones, and the sync between them,
  with the :ref:`RGW Module <mgr-rgw-module>` to bootstrap them. :ref:`HTTP
  Frontends <rgw_frontends>`: the Beast frontend, its ports, and TLS.
  :ref:`Encryption <radosgw-encryption>`: server-side encryption with
  Vault, Barbican, or KMIP. :ref:`Integrating with OpenStack Keystone
  <radosgw-keystone>` and :doc:`LDAP Authentication </radosgw/ldap-auth>`:
  authenticate users against an external service.
- **Operate.** :ref:`Admin Guide <radosgw-admin-guide>`: users, access
  keys, quotas, rate limits, and usage with ``radosgw-admin``. :ref:`User
  Accounts <radosgw-account>`: self-service management of users, groups,
  and roles. :doc:`Pool Placement and Storage Classes
  </radosgw/placement>`, :ref:`Dynamic Bucket Index Resharding
  <rgw_dynamic_bucket_index_resharding>`, :ref:`Bucket Notifications
  <radosgw-notifications>`, and :ref:`Compression <radosgw-compression>`:
  place buckets on pools and storage classes, keep bucket indexes sharded,
  send events when buckets change, and compress objects.
- **Troubleshoot.** :doc:`Troubleshooting </radosgw/troubleshooting>`: a
  gateway that will not start, HTTP request errors, crashed and blocked
  requests. :doc:`Orphan List and Associated Tooling </radosgw/orphans>`:
  find RADOS objects left behind by deleted gateway objects. :doc:`RGW Gap
  List Service </cephadm/services/rgw-gap-list>`: scan on a schedule for
  bucket index entries whose objects are missing.
- **Look Up.** :ref:`Ceph Object Gateway Config Reference
  <radosgw-config-ref>`: the ``rgw_*`` options. :ref:`S3 API <radosgw s3>`,
  :ref:`Swift API <radosgw swift>`, :ref:`IAM API <radosgw-iam>`, and
  :ref:`Admin Operations <radosgw admin ops>`: the REST APIs and the
  operations each one supports. :doc:`Metrics </radosgw/metrics>`: the
  gateway's performance counters. :doc:`radosgw </man/8/radosgw>` and
  :ref:`radosgw-admin <man-radosgw-admin>`: the man pages.

.. rubric:: Kubernetes (Ceph-CSI)

- :ref:`Ceph Container Storage Interface (CSI) <ceph-csi>`: what Ceph-CSI
  is, which driver fits which workload, and where its own documentation
  lives. Start here.
- **Learn.** The CSI page compares the RBD, CephFS, NFS, and NVMe-oF drivers
  and says when each one fits.
- **Set Up.** :ref:`Deploying Ceph-CSI <csi-deployment>`: the operator,
  Helm charts, or raw manifests, and what Rook does for you. Then prepare
  the Ceph side for the driver you use: :ref:`RBD <csi-rbd>`, :ref:`CephFS
  <csi-cephfs>`, :ref:`NFS <csi-nfs>`, or :ref:`NVMe-oF <csi-nvmeof>`.
  :doc:`Block Devices and Nomad </rbd/rbd-nomad>`: Ceph-CSI on Nomad.
- **Operate and Troubleshoot.** Volumes are managed, and problems are
  diagnosed, with the Kubernetes and Ceph-CSI tools. The `Ceph-CSI
  documentation`_ covers both.
- **Look Up.** The storage class and driver parameters are in the `Ceph-CSI
  documentation`_. The Ceph settings behind them are on the Block and
  CephFS pages above.

.. rubric:: Next Steps

- Run the cluster under the services: health, pools, data placement, and
  hardware. See :ref:`rados-operations`.
- Export block devices to hosts without a Ceph client. See
  :ref:`ceph-nvmeof`.

.. rubric:: Additional Resources

- :ref:`Troubleshooting <rados_troubleshooting>`: what to check when the
  cluster under a service is unhealthy.
- :ref:`Start Here <start-here>`: a single-host test cluster and a first
  block device.
- :doc:`Glossary </glossary>`: definitions of the terms used throughout this
  documentation.

.. _Ceph-CSI documentation: https://ceph.github.io/ceph-csi/
