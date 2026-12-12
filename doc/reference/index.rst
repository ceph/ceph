:orphan:

.. _reference:

===========
 Reference
===========

.. meta::
   :description: Facts to look up while you work: configuration options, commands and man pages, health checks, erasure code plugins, APIs, releases, security advisories, and the glossary.
   :ceph-page-type: assembly

These pages hold the facts to look up while you work. This page links the
hubs and the main reference pages where they sit today; each hub lists its
own pages. The options of a Manager module are on that module's page under
:ref:`Ceph Manager Daemon <ceph-manager-daemon>`.

.. rubric:: Configuration Options

- :doc:`Configuration </rados/configuration/index>`: the configuration hub
  of the storage cluster, with the option pages below and the pages on how
  configuration works.
- :ref:`Common Settings <ceph-conf-common-settings>`: the network, Monitor,
  authentication, OSD, heartbeat, and logging settings that most clusters
  set.
- :doc:`Network Configuration Reference
  </rados/configuration/network-config-ref>`: public and cluster networks,
  ports, and the bind options.
- :ref:`CephX Config Reference <rados-cephx-config-ref>`: the
  authentication options.
- :ref:`Monitor Config Reference <monitor-config-reference>`: the Monitor
  options, from data paths to clock drift.
- :doc:`Configuring Monitor/OSD Interaction
  </rados/configuration/mon-osd-interaction>`: the heartbeat and reporting
  options.
- :doc:`OSD Config Reference </rados/configuration/osd-config-ref>`: the OSD
  options, including scrubbing, backfill, and recovery.
- :doc:`mClock Config Reference </rados/configuration/mclock-config-ref>`:
  the QoS scheduler profiles and options.
- :doc:`BlueStore Configuration Reference
  </rados/configuration/bluestore-config-ref>`: devices, caching,
  compression, and checksums.
- :doc:`RocksDB Config Reference </rados/bluestore/rocksdb-config>`: the
  RocksDB cache behind BlueStore.
- :doc:`ExtBlkDev, FCM Plugin </rados/bluestore/fcm-plugin>`: the plugin
  for thinly provisioned and compressing devices.
- :ref:`Pool, PG and CRUSH Config Reference
  <rados_config_pool_pg_crush_ref>`: the options that set how many placement
  groups a pool gets, and the :term:`CRUSH` defaults.
- :doc:`General Config Reference
  </rados/configuration/general-config-ref>`: a few general daemon options,
  such as the admin socket path and the limit on open file descriptors.
- :ref:`Cephadm Configuration Options <cephadm-config-options>`: the
  ``mgr/cephadm/*`` options.
- :ref:`librbd Settings and Image Features <rbd-config-ref>`: the block
  device client options and the image features.
- :ref:`MDS Config Reference <MDS Config Reference>`: the Metadata Server
  options.
- :doc:`Client Configuration </cephfs/client-config-ref>`: the CephFS client
  options.
- :ref:`Ceph Object Gateway Config Reference <radosgw-config-ref>`: the
  ``rgw_*`` options.

.. rubric:: Commands and Man Pages

- :doc:`Control Commands </rados/operations/control>`: the ``ceph`` commands
  for Monitors, OSDs, placement groups, pools, and MDSes, by subsystem.
- :doc:`MON Command API </api/mon_command_api>`: every Monitor and Manager
  command, generated from the source.
- :doc:`Object Store Manpages </rados/man/index>`: ``ceph``, ``ceph-mon``,
  ``ceph-osd``, ``rados``, ``ceph-volume``, ``crushtool``, and the other
  cluster tools.
- :doc:`cephadm </man/8/cephadm>`: the ``cephadm`` command that runs on a
  host.
- :doc:`Ceph Block Device Manpages </rbd/man/index>`: ``rbd``, ``rbd-nbd``,
  ``rbdmap``, and the other block device tools.
- :doc:`ceph-fuse </man/8/ceph-fuse>`, :doc:`mount.ceph </man/8/mount.ceph>`,
  :doc:`cephfs-shell </man/8/cephfs-shell>`, :doc:`cephfs-top
  </man/8/cephfs-top>`, and :doc:`cephfs-mirror </man/8/cephfs-mirror>`: the
  CephFS client and tool man pages.
- :doc:`radosgw </man/8/radosgw>` and :ref:`radosgw-admin
  <man-radosgw-admin>`: the Object Gateway daemon and its administration
  tool.
- :doc:`ceph-bluestore-tool </man/8/ceph-bluestore-tool>`,
  :doc:`ceph-objectstore-tool </man/8/ceph-objectstore-tool>`,
  :doc:`ceph-kvstore-tool </man/8/ceph-kvstore-tool>`, and
  :doc:`ceph-monstore-tool </man/8/ceph-monstore-tool>`: inspect and repair
  OSD and Monitor stores offline.
- :ref:`ceph-volume <ceph-volume>`: the subcommand reference for preparing,
  activating, and listing OSDs with ``lvm``, ``simple``, and ``zfs``.
- :ref:`CephFS Administrative Commands <cephfs-administration>`: the
  ``ceph fs`` commands.
- :ref:`MDS Daemon Commands <cephfs-mds-daemon-commands>`: the commands
  that a running MDS accepts through ``ceph tell``.

.. rubric:: Health Checks and Metrics

- :ref:`Health Checks <health-checks>`: the health checks that the Monitors
  and Managers raise, with their meaning and remedy.
- :ref:`CephFS Health Messages <cephfs-health-messages>`: the health
  messages that the MDS map raises.
- :doc:`Placement Group States </rados/operations/pg-states>`: what each
  state in ``ceph -s`` output means.
- :ref:`CephFS Metrics <cephfs_metrics>`: the client and MDS performance
  counters.
- :doc:`Object Gateway Metrics </radosgw/metrics>`: the gateway's
  performance counters.

.. rubric:: Erasure Code Plugins

- :doc:`ISA Erasure Code Plugin </rados/operations/erasure-code-isa>`: the
  default plugin and its profile parameters.
- :doc:`Jerasure Erasure Code Plugin
  </rados/operations/erasure-code-jerasure>`: the generic plugin; techniques
  other than ``reed_sol_van`` are deprecated.
- :doc:`Locally Repairable Erasure Code Plugin
  </rados/operations/erasure-code-lrc>`: local parity chunks, for recovery
  from fewer surviving OSDs.
- :doc:`CLAY Code Plugin </rados/operations/erasure-code-clay>` and
  :doc:`SHEC Erasure Code Plugin </rados/operations/erasure-code-shec>`:
  deprecated plugins, kept for existing pools.

.. rubric:: APIs

- :doc:`API Documentation </api/index>`: the API hub, which points to each
  API below.
- :ref:`Ceph Storage Cluster APIs <rados api>`: ``librados`` for C, C++,
  and Python, the SQLite VFS, and the object class SDK, with an
  :ref:`introduction to librados <librados-intro>`.
- :ref:`Ceph RESTful API <mgr ceph api>`: the REST API that the dashboard
  module serves.
- :doc:`CLI API Commands Module </mgr/cli_api>`: the Manager Python API
  through CLI commands.
- :doc:`Ceph Block Device APIs </rbd/api/index>`: ``librbd`` for Python.
- :ref:`CephFS APIs <cephfs api>`: ``libcephfs`` for Python and Java.
- :ref:`librgw (Python) <radosgw api>`: file-like access to the Object
  Gateway.
- :ref:`S3 API <radosgw s3>`, :ref:`Swift API <radosgw swift>`,
  :ref:`IAM API <radosgw-iam>`, and :ref:`Admin Operations
  <radosgw admin ops>`: the Object Gateway's REST APIs and the operations
  that each one supports.

.. rubric:: Releases, Advisories, and Terms

- `Ceph Releases`_: the releases that are maintained now, the release notes
  of every release, and the release cycle.
- :doc:`Past Vulnerabilities </security/cves>`: the published CVEs, each with
  its severity and a one-line summary.
- :doc:`Glossary </glossary>`: definitions of the terms used throughout this
  documentation.

.. rubric:: Next Steps

- Set an option that you looked up, for one daemon or for all of them. See
  :ref:`configuring-ceph`.
- Act on a health check. See :ref:`rados_troubleshooting`.

.. rubric:: Additional Resources

- :ref:`Ceph Storage Cluster <rados-index>`: the configuration, operations,
  and API sections of the storage cluster.
- :ref:`Cluster Operations <rados-operations>`: the pages on running a
  cluster, where most of these facts are put to use.
- :ref:`Documenting Ceph <documenting_ceph>`: how to fix or improve this
  documentation.

.. Needs to be an external link because the doc/releases pages are not in
   stable branches and we want to always use the main branch version
.. _Ceph Releases: https://docs.ceph.com/en/latest/releases/
