:orphan:

.. _troubleshoot:

==============
 Troubleshoot
==============

.. meta::
   :description: Find the page that deals with what you see in a Ceph cluster: a health warning, an error message, a daemon that will not start, a failed mount, or slow requests.
   :ceph-page-type: assembly

Use this page when something in a cluster is wrong and you know only what
you see. Every page stays in its own section; this page lists them by the
warning, error, or behavior that brings you here. Run ``ceph health detail``
first: it names each failed health check, and :doc:`Health Checks
</rados/operations/health-checks>` explains the codes that the Monitors and
Managers raise.

.. rubric:: Cluster Health, Daemons, and Data

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - What you see
     - Go to
   * - ``HEALTH_WARN`` or ``HEALTH_ERR``, with a health check code
     - :doc:`Health Checks </rados/operations/health-checks>`: what each
       check means and, for most, how to clear it. Some fixes can lose data
       or cut off access: read their warnings first.
   * - A known warning keeps the cluster out of ``HEALTH_OK``
     - :ref:`Muting Health Checks <rados-monitoring-muting-health-checks>`:
       mute a check by its code, and unmute it. Muting hides a check; it
       does not fix it.
   * - ``RECENT_CRASH``: a daemon has crashed
     - :doc:`Crash Module </mgr/crash>`: list and read the crash reports,
       and archive them to clear the warning. Two of its commands delete
       reports for good: read the warnings first.
   * - Cluster commands get no reply
     - :doc:`Troubleshooting Monitors
       </rados/troubleshooting/troubleshooting-mon>`: see "Initial
       Troubleshooting" to check that the Monitors run and can be reached.
   * - ``MON_DOWN``, or a Monitor is out of quorum
     - :ref:`Understanding mon_status
       <rados_troubleshoting_troubleshooting_mon_understanding_mon_status>`:
       find which Monitor is out of quorum. Then see "The Cluster Has
       Quorum but at Least One Monitor is Down" on the same page.
   * - The Monitors cannot form a quorum
     - :ref:`Removing Monitors from an Unhealthy Cluster
       <rados-mon-remove-from-unhealthy>`, or on cephadm
       :ref:`Restoring the Monitor Quorum <cephadm-restore-quorum>`: remove
       the failed Monitors from the monitor map. Both stop every Monitor
       and rewrite the map.
   * - ``MON_CLOCK_SKEW``, or a ``clock skew`` warning
     - :ref:`Clock Skews
       <rados_troubleshooting_troubleshooting_mon_clock_skews>`: find the
       skew, and synchronize the clocks with chrony or ntpd.
   * - A Monitor log shows ``Corruption: error in middle of record``
     - :doc:`Troubleshooting Monitors
       </rados/troubleshooting/troubleshooting-mon>`: see "Symptoms of Store
       Corruption", then the recovery sections. If every Monitor failed, see
       :ref:`Recovery Using OSDs <mon-store-recovery-using-osds>`. Some of
       these steps overwrite the store and can lose some cluster state.
   * - ``MGR_DOWN`` or ``MGR_MODULE_ERROR``
     - :doc:`Health Checks </rados/operations/health-checks>`: see
       "Manager" for what each check means and when to restart the Manager
       or fail it over. If the last Manager was removed, see
       :ref:`Manually Deploying a Manager Daemon
       <cephadm-manually-deploy-mgr>`.
   * - An OSD will not start, or ``OSD_DOWN``
     - :ref:`OSD Not Running <osd-not-running>`: a checklist for an OSD that
       will not start. In the same section, "An OSD Failed" finds the down
       OSDs and the drive or kernel errors behind them.
   * - OSDs are marked up and down over and over (flapping)
     - :ref:`Flapping OSDs <rados_tshooting_flapping_osd>`: how a failed
       cluster network causes flapping, and how to stop it. The fix freezes
       OSD states across the cluster until you clear its flags.
   * - ``DEVICE_HEALTH``: a device is expected to fail soon
     - :doc:`Device Management </rados/operations/devices>`: see "Health
       alerts" for the warning threshold and the setting that marks such
       OSDs out.
   * - ``OSD_NEARFULL`` or ``OSD_FULL``: OSDs are filling up or full
     - :ref:`No Free Drive Space <no-free-drive-space>`: check how full the
       OSDs are, even out the data, and adjust the cluster-wide full ratios.
   * - Placement groups stuck inactive, unclean, or stale
     - :ref:`Stuck Placement Groups <failures-pg-stuck>`: list the stuck
       placement groups, and learn what each stuck state usually means.
   * - Placement groups down and peering
     - :ref:`Peering Failure <failures-osd-peering>`: find the OSD that
       blocks peering, then start it or mark it lost. Marking an OSD lost
       can lose data: read the warning first.
   * - Ceph reports unfound objects, and I/O to them blocks
     - :ref:`Unfound Objects <failures-osd-unfound>`: list the unfound
       objects and the OSDs that might hold them. The last resort gives up
       the objects for good.
   * - ``OSD_SCRUB_ERRORS``, or ``Possible data damage: 1 pg inconsistent``
     - :doc:`Troubleshooting PGs </rados/troubleshooting/troubleshooting-pg>`:
       see "PGs Inconsistent" to list the damaged objects, then "Repairing
       an Inconsistent PG". A repair might keep a damaged copy: read the
       warning first.
   * - Placement groups never reach ``active+clean``
     - :doc:`Troubleshooting PGs </rados/troubleshooting/troubleshooting-pg>`:
       see "Placement Groups Never Get Clean". Its ``force-create-pg`` step
       can destroy a placement group's data. On a single-node test
       cluster, see :ref:`One Node Cluster <one-node-cluster>`.
   * - ``SLOW_OPS``, ``slow requests`` in the cluster log, or slow OSDs
     - :doc:`Troubleshooting OSDs </rados/troubleshooting/troubleshooting-osd>`:
       see "OSDs are Slow/Unresponsive" for the causes to rule out. Then
       :ref:`Debugging Slow Requests <rados-slow-requests-debugging>` shows
       where an operation spends its time.
   * - Slow requests or slow recovery on HDD OSDs that use mClock
     - :ref:`Slow Requests or Slow Recovery With mClock Scheduler
       <mclock-tblshoot-hdd-shard-config>`: only for ``osd_op_num_shards_hdd``
       set to 5. Confirm the cause, then change the settings and restart OSDs.

.. rubric:: Deployment, Services, and Clients

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - What you see
     - Go to
   * - Bootstrap fails, ``cephadm: command not found``, or
       ``bad interpreter``
     - :doc:`Using Cephadm to Deploy a New Ceph Cluster </cephadm/install>`:
       see "Troubleshooting", by error message, and :ref:`Cephadm Requires
       Python 3.9 or Later <cephadm-requires-python-3-6-or-later>`.
   * - Adding the package repository, or installing packages, fails
     - :doc:`Getting Ceph Packages </install/get-packages>` and
       :doc:`Installing Ceph Packages </install/install-storage-cluster>`:
       see "Troubleshooting" on each, by error message.
   * - A daemon that you deployed by hand fails or warns
     - :ref:`Manual Deployment: Troubleshooting
       <manual-deployment-troubleshooting>`: one entry per error or health
       warning. Two fixes delete a Monitor's data or erase a device.
   * - A cephadm daemon or service is in an error state or has stopped
     - :doc:`Troubleshooting cephadm </cephadm/troubleshooting>`: read the
       events of services and daemons, the cephadm log, the daemon logs,
       and the systemd status. :ref:`Pausing or Disabling Cephadm
       <cephadm-pause>` stops its background work while you look.
   * - ``CEPHADM_STRAY_DAEMON``, ``CEPHADM_STRAY_HOST``, or another cephadm
       health check
     - :doc:`Cephadm Operations </cephadm/operations>`: see "Health Checks"
       for what each check means and how to clear or disable it.
   * - cephadm cannot reach a host: ``Failed to connect to``
     - :ref:`SSH Errors <cephadm-ssh-errors>`: check or regenerate the SSH
       key, check the SSH configuration, and test the login.
   * - Adding, removing, or draining a host, or maintenance mode, is refused
     - :doc:`Host Management </cephadm/host-management>`: see
       "Troubleshooting", by error message. Some fixes force a removal or
       stop daemons that are not safe to stop: read their warnings first.
   * - A device is not available for OSDs, or ``Created no osd(s) on host``
     - :doc:`Deploying and Managing the OSD Service
       </cephadm/services/osd>`: see "Troubleshooting", by error message.
       Zapping a device erases its data: read the warnings first.
   * - An upgrade stops with ``UPGRADE_FAILED_PULL``,
       ``UPGRADE_NO_STANDBY_MGR``, or ``UPGRADE_INCOMPATIBLE_HOST_CPU``
     - :doc:`Upgrading Ceph </cephadm/upgrade>`: see "Potential Problems"
       for each alert and what to do.
   * - The dashboard cannot be reached, or a login or a feature fails
     - :doc:`Ceph Dashboard </mgr/dashboard>`: see "Troubleshooting the
       Dashboard" to find it, reach it, log in, and read the Manager logs.
   * - A CephFS health message, such as ``MDS_SLOW_REQUEST``, ``MDS_TRIM``,
       or ``MDS_ALL_DOWN``
     - :ref:`CephFS Health Messages <cephfs-health-messages>`: what each
       message means and what raises it.
   * - A CephFS mount or its operations hang, or a mount fails with error 5
       or 12
     - :doc:`CephFS Troubleshooting </cephfs/troubleshooting>`: see
       "Slow/stuck operations", "Mount 5 Error", and "Mount 12 Error". For
       slow requests on the MDS, see :ref:`Slow Requests (MDS)
       <slow_requests>`.
   * - An MDS stays in replay for a long time
     - :ref:`Stuck During Recovery <cephfs_dr_stuck_during_recovery>`:
       estimate when replay ends, and speed it up. Its step that denies
       client reconnects makes every mount hang or become unavailable.
   * - ``MDS_DAMAGE``, or an MDS rank is marked damaged
     - :ref:`Damaged Ranks <cephfs-damaged-rank>`: tell a damaged rank from
       metadata damage. Then see :ref:`Disaster Recovery
       <cephfs-disaster-recovery>`, whose repair steps can take the file
       system offline and remove damaged directory entries.
   * - The Object Gateway will not start, returns HTTP 500 errors, or its
       requests hang
     - :doc:`Object Gateway Troubleshooting </radosgw/troubleshooting>`:
       one section per symptom. Its cleanup of the ``default.rgw.meta``
       pool deletes objects: check the zone configuration first.
   * - ``metadata is behind on 1 shards``, or the master zone has failed
     - :doc:`Multi-Site </radosgw/multisite>`: see "Checking the Sync
       Status" and "Failover and Disaster Recovery". Failover changes the
       master zone: read the note in "Changing the Metadata Master Zone"
       first.
   * - Mapping an image on Linux fails or hangs, as with
       ``rbd: failed to get mon address (possible ms_mode mismatch)``
     - :doc:`Mapping an RBD Image with the Kernel Module </rbd/rbd-ko>`:
       see "Troubleshooting a Failed Map". One fix turns off journaling,
       which can stop mirroring: read the warning first.
   * - An image, snapshot, or mirroring command fails, or mirroring
       reports ``split-brain detected``
     - :doc:`Creating and Managing Block Device Images
       </rbd/rados-rbd-cmds>`, :doc:`Snapshots </rbd/rbd-snapshot>`, and
       :doc:`RBD Mirroring </rbd/rbd-mirroring>`: see "Troubleshooting" on
       each, by error. Some fixes delete images or snapshots, or discard a
       copy: read their warnings first.
   * - Any other block device problem
     - There is no Block troubleshooting page. For a first image, see the
       Troubleshooting section of :doc:`Creating and Mounting a Block
       Device </start/quick-rbd>`; for the cluster under it, see
       :ref:`Troubleshooting <rados_troubleshooting>`.
   * - A client cannot connect: ``RADOS permission denied`` or
       ``RADOS timed out``
     - :doc:`Setting Up a Ceph Client Host </cephadm/client-setup>`: see
       "Troubleshooting" for each client error, from a missing
       configuration file to a rejected key.
   * - A CephFS client was evicted, and open files fail with ``EBADF``
     - :doc:`Ceph File System Client Eviction </cephfs/eviction>`: why the
       MDS evicts clients, and how they reconnect. Removing a blocklist
       entry by hand can put data integrity at risk.
   * - Ceph on Windows will not install, crashes, or cannot read its config
     - :doc:`Troubleshooting Ceph on Windows
       </install/windows-troubleshooting>`, and "Troubleshooting" in
       :doc:`Configuring the Ceph Client on Windows
       </install/windows-basic-config>` for configuration errors.

.. rubric:: Collect Logs, Debug Output, and Profiles

- :doc:`Logging and Debugging </rados/troubleshooting/log-and-debug>`:
  raise a daemon's debug log level at runtime or from boot, and rotate
  logs sooner when their file system fills.
- :ref:`Guarding Against High Debug Levels <high-debug-level-guard>`: turn
  on the guard that raises ``HIGH_DEBUG_LEVEL`` and reverts high levels.
- :ref:`Using the Admin Socket <rados-monitoring-using-admin-socket>`:
  query one daemon directly, even when the Monitors cannot be reached.
- :ref:`Using the Monitor's Admin Socket
  <rados_troubleshoting_troubleshooting_mon_using_admin_socket>`: query a
  Monitor directly. If ``ceph`` returns ``Error 111: Connection Refused``,
  the Monitor is probably not running.
- :ref:`Kernel Mount Debugging <kernel_mount_debugging>` and
  :ref:`ceph-fuse Debugging <ceph_fuse_debugging>`: debug output from the
  CephFS kernel client and from the FUSE client.
- :doc:`CPU Profiling </rados/troubleshooting/cpu-profiling>`: see where a
  daemon spends its CPU time, live or from a recorded profile.
- :doc:`Memory Profiling </rados/troubleshooting/memory-profiling>`: print
  a daemon's heap statistics, profile its heap, and release unused memory.
- :ref:`Preparing Your Logs
  <rados_troubleshooting_troubleshooting_mon_preparing_logs>`: find the
  Monitor logs and raise their debug levels before you report a problem.

.. rubric:: Next Steps

- Run the healthy cluster day to day. See :ref:`Operate <operate>`.
- If the problem stays, ask on the ceph-users list, or report it as a bug
  with your logs. See :doc:`The Ceph Community
  </rados/troubleshooting/community>`.

.. rubric:: Additional Resources

- :ref:`Troubleshooting <rados_troubleshooting>`: the storage cluster's
  troubleshooting pages, from Monitors and OSDs to logs and profiling.
- :doc:`Placement Group States </rados/operations/pg-states>`: what each
  placement group state means.
- :ref:`Storage Services <storage-services>`: each storage service, and
  where to set it up, run it, and fix it.
