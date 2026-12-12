:orphan:

.. _operate:

=========
 Operate
=========

.. meta::
   :description: Run a Ceph cluster that is already deployed: check its health, manage hosts, services, pools, and data placement, add or replace hardware, and keep it secure.
   :ceph-page-type: assembly

These pages cover the day-to-day work of running a cluster after it is
deployed. Every page stays in its own section; this page lists them by the
task that brings you here. To deploy a new cluster or upgrade one, see
:ref:`install-overview`.

.. rubric:: Check Health and Watch the Cluster

- :doc:`Monitoring a Cluster </rados/operations/monitoring>`: check the
  cluster's status, health, and usage, the state of OSDs, Monitors, MDSes,
  and placement groups, and use the admin socket.
- :ref:`Monitoring OSDs and PGs <rados_operations_monitoring_osd_pg>`: find
  the placement groups and OSDs behind a degraded cluster, and read their
  states.
- :ref:`Ceph Dashboard <mgr-dashboard>`: enable and configure the web
  dashboard, its users, roles, and single sign-on, and its plug-ins.
- :ref:`Monitoring Overview <monitoring>`: the Prometheus, Alertmanager, and
  Grafana stack, and the metrics to watch for daemons, OSDs, pools, the
  Object Gateway, CephFS, and block devices.
- :ref:`Monitoring Services <mgr-cephadm-monitoring>`: deploy Prometheus,
  Grafana, Alertmanager, and node-exporter with cephadm, or connect cephadm
  to a monitoring stack that you run yourself.
- :ref:`Prometheus Module <mgr-prometheus>`: the Manager's Prometheus
  exporter and the metrics it serves.
- :doc:`Alerts Module </mgr/alerts>`: simple e-mail alerts about cluster
  health.
- :doc:`Influx Module </mgr/influx>`: send time series to an InfluxDB
  database.
- :doc:`Telegraf Module </mgr/telegraf>`: send statistics to a Telegraf
  agent.
- :doc:`SNMP Gateway Service </cephadm/services/snmp-gateway>`: forward
  Alertmanager alerts as SNMP notifications.
- :ref:`iostat <mgr-iostat-overview>`: cluster throughput and IOPS (I/O
  operations per second) from the command line.
- :doc:`Progress Module </mgr/progress>`: the recovery progress that
  ``ceph -s`` reports.
- :doc:`Crash Module </mgr/crash>`: collect and inspect daemon crash dumps.
- :doc:`Insights Module </mgr/insights>`: health, configuration, and crash
  reports for the Insights Core framework.
- :ref:`Diskprediction Module <diskprediction>`: predict device failures
  from device health metrics.
- :ref:`Telemetry Module <telemetry>`: what the anonymous telemetry report
  contains, and how to turn it on or off.
- :ref:`Hardware Monitoring <hardware-monitoring>`: inventory and status of
  server hardware through Redfish, with the ``node-proxy`` agent.
- :ref:`Jaeger Tracing <jaegertracing>`: enable distributed tracing of
  requests through the cluster.
- :doc:`Tracing Services </cephadm/services/tracing>`: deploy the Jaeger
  services with cephadm.

.. rubric:: Manage Hosts, Services, and Daemons

- :ref:`Host Management <orchestrator-cli-host-management>`: add, remove,
  and label hosts, put a host in maintenance mode, and set its SSH and OS
  tuning.
- :doc:`Service Management </cephadm/services/index>`: service and daemon
  status, and the service specification that tells cephadm what to deploy
  and where.
- :doc:`MON Service </cephadm/services/mon>`: how cephadm places Monitors,
  and how to pin them to hosts or networks.
- :ref:`MGR Service <mgr-cephadm-mgr>`: the Manager service and the
  networks it listens on.
- :doc:`OSD Service </cephadm/services/osd>`: list devices, create, remove,
  and replace OSDs, zap devices, and write OSD specifications.
- :doc:`Custom Container Service </cephadm/services/custom-container>`: run
  your own container image as a cephadm service.
- :ref:`Cephadm Agent <cephadm-agent>`: let an agent on each host report to
  the Manager instead of cephadm connecting over SSH.
- :doc:`Cephadm Operations </cephadm/operations>`: cephadm logs, daemon
  control, cluster-wide shutdown and startup, the ``CEPHADM_*`` health
  checks, and client keyrings.
- :ref:`Cephadm Configuration Options <cephadm-config-options>`: the
  options that control the cephadm Manager module.
- :ref:`Version Tracking for Ceph <cli-version-tracker>`: the history of the
  cluster's versions that cephadm records at each upgrade; expected in an
  Umbrella update release.
- :ref:`Cephadm and Docker Engine: Live Restore
  <cephadm-docker-live-restore>`: keep daemons running while the Docker
  daemon restarts.
- :ref:`Orchestrator CLI <orchestrator-cli-module>`: the ``ceph orch``
  commands and the terms they use.
- :doc:`Operating a Cluster </rados/operations/operating>`: start, stop,
  and restart daemons, on a cephadm cluster or with systemd directly.
- :ref:`Ceph Manager Daemon <ceph-manager-daemon>`: the Manager and the
  modules it hosts.
- :ref:`ceph-mgr Administrator's Guide <mgr-administrator-guide>`: set up
  a Manager by hand, and enable, disable, and configure modules.

.. rubric:: Manage Pools and Data Placement

- :doc:`Data Placement Overview </rados/operations/data-placement>`: pools,
  placement groups, and :term:`CRUSH`, and how they fit together.
- :ref:`Pools <rados_pools>`: create, list, set, and delete pools, and set
  quotas and application tags.
- :ref:`Erasure Code <ecpool>`: create erasure-coded pools and allow
  overwrites on them.
- :ref:`Erasure Code Profiles <erasure-code-profiles>`: set, get, and
  remove profiles, and choose their plugin and their ``k`` and ``m``.
- :ref:`Placement Groups <placement groups>`: the autoscaler, choosing
  ``pg_num``, and splitting and merging placement groups.
- :ref:`PG Calc <pgcalc>`: a ``pg_num`` suggestion for each pool.
- :ref:`FD Calc <fdcalc>`: how much raw capacity a pool can use across its
  failure domains, and what a failure changes.
- :ref:`Balancer Module <balancer>`: balance placement groups across OSDs,
  automatically or in supervised mode.
- :ref:`Using pg-upmap <upmap>`: map placement groups to OSDs explicitly,
  and the client requirement that comes with it.
- :ref:`Operating the Read (Primary) Balancer <read_balancer>`: balance
  the primary OSDs of replicated pools to improve read performance.
- :ref:`CRUSH Maps <rados-crush-map>`: buckets, device classes, rules, and
  tunables, and how to change them from the command line.
- :ref:`Manually Editing the CRUSH Map <rados-crush-map-edits>`: get,
  decompile, edit, compile, and set a CRUSH map by hand.
- :ref:`Stretch Clusters <stretch_mode>`: run one cluster across two data
  centers with a tiebreaker Monitor.
- :ref:`Individual Stretch Pools <individual_stretch_pools>`: spread
  particular pools across zones without stretch mode.
- :ref:`Configuring Monitor Election Strategies
  <changing_monitor_elections>`: the classic, disallow, and connectivity
  election modes.
- :ref:`Minimum Compatible Client <require_min_compat_client>`: declare the
  oldest client release that the cluster expects, and what that unlocks.
- :ref:`Minimum OSD Release <require_osd_release>`: the cluster-wide flag
  that is raised at the end of an upgrade, and when to raise it yourself.
- :doc:`Local Pool Module </mgr/localpool>`: create pools that are confined
  to one rack or another part of the CRUSH hierarchy.
- :doc:`Cache Tiering </rados/operations/cache-tiering>`: deprecated; how to
  remove a cache tier that a cluster still runs.

.. rubric:: Add, Replace, and Remove Hardware

- :ref:`Adding/Removing OSDs <adding-and-removing-osds>`: add, replace, and
  remove OSDs on a cluster that cephadm does not manage.
- :ref:`Adding/Removing Monitors <adding-and-removing-monitors>`: add and
  remove Monitors, change the public network, and remove Monitors from an
  unhealthy cluster.
- :ref:`Device Management <devices>`: list the storage devices behind the
  OSDs, track their health, and predict failures.
- :doc:`Storage Devices </rados/configuration/storage-devices>`: what OSDs,
  Monitors, and Managers store, and how BlueStore uses a device.
- :ref:`BlueStore Migration <rados_operations_bluestore_migration>`: what to
  do with Filestore OSDs before an upgrade to a release that cannot run
  them.
- :doc:`BlueFS Spillover Cleaner
  </rados/bluestore/bluefs-spillover-cleaner>`: move BlueFS files back to
  the DB device after a spillover.
- :doc:`Multithread Onode Scanning </rados/bluestore/fast-onode-scan>`:
  shorten OSD crash recovery with multithreaded onode scanning.

.. rubric:: Configure the Cluster

- :ref:`Configuring Ceph <configuring-ceph>`: where options come from, the
  Monitor configuration database, ``ceph.conf``, sections and masks, and
  runtime changes.
- :ref:`Common Settings <ceph-conf-common-settings>`: the network, Monitor,
  authentication, OSD, heartbeat, and logging settings that most clusters
  set, with an example ``ceph.conf``.
- :ref:`Looking up Monitors through DNS <mon-dns-lookup>`: let clients and
  daemons find the Monitors from DNS SRV records instead of ``mon_host``.
- :ref:`Messenger v2 <msgr2>`: the on-wire protocol, its secure mode, and
  how to move a cluster to it.

.. rubric:: Secure the Cluster

- :ref:`User Management <user-management>`: create users, grant
  capabilities, and manage keyrings and key rotation.
- :ref:`Certificate Management <orchestrator-cli-cert-management>`: the
  certificates that cephadm issues or that you bring, and how to rotate
  them.
- :ref:`Management Gateway <deploy-cephadm-mgmt-gateway>`: one entry point
  for the dashboard and the monitoring stack, behind NGINX.
- :ref:`OAuth2 Proxy <deploy-cephadm-oauth2-proxy>`: single sign-on for the
  dashboard and the monitoring stack through an OpenID Connect provider.
- :ref:`Ceph Secrets Module <mgr-ceph-secrets>`: store secrets once and refer
  to them by URI. The module will be available in releases starting with
  Vampire, and no Manager module resolves ``secret:/`` URIs yet.

.. rubric:: Learn

- :ref:`Ceph Storage Cluster <rados-index>`: the daemons of the storage
  cluster, and its configuration, operations, and API sections.
- :ref:`Cluster Operations <rados-operations>`: the operations pages of the
  storage cluster, from health checks to data placement.
- :ref:`Placement Group Concepts <rados_operations_pg_concepts>`: peering,
  acting sets, up sets, and the other terms in placement group output.
- :doc:`Placement Group States </rados/operations/pg-states>`: what each
  state in ``ceph -s`` output means.
- :ref:`Architecture <architecture>`: how Ceph stores data, places it with
  CRUSH, and recovers from failures.

.. rubric:: Look Up

- :doc:`Configuration </rados/configuration/index>`: the option reference
  for Monitors, OSDs, networks, authentication, BlueStore, and pools.
- :doc:`Control Commands </rados/operations/control>`: the ``ceph`` commands
  for Monitors, OSDs, placement groups, pools, and MDSes.
- :ref:`Health Checks <health-checks>`: the health checks that the Monitors
  and Managers raise, with their cause and remedy.
- :doc:`Glossary </glossary>`: definitions of the terms used throughout this
  documentation.

.. rubric:: Next Steps

- Set up the storage that your applications use:
  :ref:`Ceph Block Device <ceph_block_device>`,
  :ref:`Ceph File System <ceph-file-system>`,
  :ref:`Ceph Object Gateway <object-gateway>`, or
  :ref:`Ceph CSI <ceph-csi>` for Kubernetes.
- Upgrade the cluster to a new release. See :doc:`/cephadm/upgrade`.

.. rubric:: Additional Resources

- :ref:`Troubleshooting <rados_troubleshooting>`: what to check when
  Monitors, OSDs, or placement groups are unhealthy.
- :doc:`Troubleshooting cephadm </cephadm/troubleshooting>`: what to check
  when a cephadm command fails or a service stops running.
- :ref:`Cephadm <cephadm>`: every cephadm page, including deployment,
  adoption, and upgrade.
- :ref:`Start Here <start-here>`: what Ceph is, and a single-host test
  cluster to learn on.
