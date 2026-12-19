.. _cephadm-operations:

====================
 Cephadm Operations
====================

.. meta::
   :description: Run day-two cephadm tasks: watch logs, control daemons, shut down and start a cluster, clear health checks, manage keyrings, replace devices and purge.
   :ceph-page-type: procedure

These tasks cover the day-to-day running of a cluster that :term:`cephadm`
deployed: reading logs, controlling daemons, shutting down and starting the
whole cluster, answering cephadm health checks, distributing
:term:`keyrings <Keyring>` and ``ceph.conf``, limiting ``sudo`` and replacing
a device, and, at the end of its life, purging the cluster. They are for
cluster administrators.

Prerequisites
=============

- A cluster deployed with cephadm, with the ``cephadm`` Manager module
  enabled.
- For the ``ceph`` commands, a host that has ``/etc/ceph/ceph.conf`` and the
  ``client.admin`` keyring, such as a host with the ``_admin`` label (see
  :ref:`cephadm-special-host-labels`). Run the commands on that host as
  ``root``.
- For the ``cephadm`` subcommands ``cluster-shutdown``, ``cluster-start``,
  ``cluster-status`` and ``rm-cluster``, the ``cephadm`` binary on the host
  where you run them, and for ``rm-cluster`` on every host of the cluster
  (see :ref:`get-cephadm`).
- For ``cluster-shutdown``, ``cluster-start`` and ``cluster-status``, the
  admin host, which holds the admin keyring at
  ``/var/lib/ceph/<fsid>/config/ceph.client.admin.keyring`` or
  ``/etc/ceph/ceph.client.admin.keyring``. Cephadm looks in those two places.
- The fsid of the cluster, which ``ceph fsid`` prints.

.. _watching_cephadm_logs:

Watching Cephadm Log Messages
=============================

The cephadm orchestrator module writes logs to the ``cephadm`` cluster log
channel. To watch the log in real time, run the following command:

.. prompt:: bash #

  ceph -W cephadm

By default, this command shows info-level events and above. To see
debug-level messages as well as info-level events, run the following
commands:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/log_to_cluster_level debug
  ceph -W cephadm --watch-debug

.. warning::

  The debug messages are very verbose!

You can see recent events by running the following command:

.. prompt:: bash #

  ceph log last cephadm

Monitors that cephadm deploys with Podman 2.1.0 or later send these events to
journald by default. With Docker, or with an older Podman, the events go to
the Monitor container's stderr. If you enable logging to files (see
:ref:`cephadm-logs`), the Monitors also write them to
``/var/log/ceph/<cluster-fsid>/ceph.cephadm.log`` on Monitor hosts.

.. _cephadm-daemon-control:

Ceph Daemon Control
===================

Starting and Stopping Daemons
-----------------------------

You can stop, start, or restart a daemon with:

.. prompt:: bash #

   ceph orch daemon stop <daemon-name>
   ceph orch daemon start <daemon-name>
   ceph orch daemon restart <daemon-name>

A daemon name has the form ``<type>.<id>``, for example ``osd.0``.
``ceph orch ps`` lists the names.

For each daemon, the command prints
``Scheduled to <action> <daemon-name> on host '<host>'``.

To stop, start or restart all daemons of a service at once, use the service
commands. A service name is the name that ``ceph orch ls`` shows, for example
``mds.fs1701``.

.. warning:: It is usually not safe to run ``ceph orch restart osd.spec1701``
   on a running cluster. Cephadm pays no attention to :term:`CRUSH` failure
   domains, and parallel :term:`OSD` restarts might lead to temporary data
   unavailability or, in rare cases, even data loss.

- To stop all daemons of a service, run a command of the following form:

  .. prompt:: bash #

     ceph orch stop <service-name>

- To start all daemons of a service, run a command of the following form:

  .. prompt:: bash #

     ceph orch start <service-name>

- To restart all daemons of a service, run a command of the following form:

  .. prompt:: bash #

     ceph orch restart <service-name>

For each daemon of the service, the command prints one ``Scheduled to`` line.
Cephadm refuses to stop the whole ``mgr``, ``mon`` or ``osd`` service.

Redeploying or Reconfiguring a Daemon
-------------------------------------

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Choice
     - Effect
   * - ``redeploy``
     - Stops, recreates and restarts the daemon's container. With
       ``--image <image>``, cephadm uses that container image instead of the
       image that the ``container_image`` option names.
   * - ``reconfig``
     - Rewrites the daemon's configuration files. It does not restart
       ``mon``, ``mgr``, ``osd``, ``mds``, ``rgw``, ``rbd-mirror``,
       ``cephfs-mirror``, ``crash`` and ``ceph-exporter`` daemons. For other
       daemon types, cephadm normally restarts the daemon after it rewrites
       the files.

To redeploy a daemon, run a command of the following form:

.. prompt:: bash #

   ceph orch daemon redeploy <name> [--image <image>]

To regenerate only the configuration, run a command of the following form:

.. prompt:: bash #

   ceph orch daemon reconfig <name>

Each command prints ``Scheduled to <action> <name> on host '<host>'``, with
``redeploy`` or ``reconfig`` as the action.

Rotating a Daemon's Authentication Key
--------------------------------------

All Ceph and gateway daemons in the cluster have a secret key that is used to
connect to and authenticate with the cluster. The
``ceph orch daemon rotate-key <daemon-name>`` and
``ceph orch rotate-key <service-name>`` commands are disabled in releases
beginning with Squid 19.2.6 and Tentacle 20.2.4. In earlier releases, these
commands do not work for some daemon types that have client keys (for
example, NFS and NVMe-oF) and can take those daemons down.

Cluster-Wide Shutdown and Startup
=================================

Cephadm can shut down and start a whole Ceph cluster gracefully. Use this for
planned maintenance such as data center power-downs, hardware upgrades, or
disaster recovery. These commands are available in Umbrella and later.

.. warning::

   These commands stop **all** Ceph services on **all** hosts in the
   cluster. Make sure that all clients have unmounted CephFS file systems
   and disconnected from RBD images and RGW before you proceed.

If a step fails, see `Troubleshooting`_.

Shutting Down the Cluster
-------------------------

Run the following commands from the admin host.

#. Preview the shutdown without making changes:

   .. prompt:: bash #

      cephadm cluster-shutdown --fsid <fsid> --dry-run

   The output includes ``DRY-RUN COMPLETE - No changes were made``. The dry
   run checks the state file, the admin keyring and the cluster health as
   the real run does, but it does not retrieve the cephadm SSH key from the
   cluster, so a real run can still fail where the dry run passed.

#. Shut down the cluster. The ``--yes-i-really-mean-it`` flag is required to
   confirm the operation:

   .. prompt:: bash #

      cephadm cluster-shutdown --fsid <fsid> --yes-i-really-mean-it

   The output includes ``CLUSTER SHUTDOWN COMPLETE`` and
   ``All <N> hosts have been stopped.``

The shutdown command runs these stages in order:

#. Checks cluster health. The command stops with an error unless the cluster
   reports ``HEALTH_OK`` and all placement groups are ``active+clean``. With
   ``--force`` it logs a warning and continues.
#. Pauses the cephadm orchestrator to prevent daemon restarts.
#. Sets the OSD ``noout`` flag to prevent rebalancing on startup.
#. Fails all CephFS file systems to prevent client I/O.
#. Stops client-facing daemons (NVMe-oF, iSCSI, NFS, SMB, RGW, MDS).
#. Saves cluster state to
   ``/var/lib/ceph/<fsid>/cluster-shutdown-state.json`` on the admin host.
   The startup needs this file.
#. Stops all hosts sequentially (admin host last).

.. note::

   During shutdown, the cephadm SSH private key is retrieved from the cluster
   and cached locally on the admin host. This is necessary because the
   cluster (and its key store) is unavailable during startup. The cached key
   is stored with restricted permissions (0600) and is automatically removed
   after a successful cluster startup.

If the cluster health check fails but you still want to proceed, add the
``--force`` flag.

.. danger::

   Using ``--force`` to shut down an unhealthy cluster is **dangerous** and
   might result in data loss. The cluster might not be able to recover
   properly on startup if there are degraded or undersized placement groups.
   Only use this option in emergency situations when you fully understand the
   risks and have verified that your data is safely replicated or backed up.

.. prompt:: bash #

   cephadm cluster-shutdown --fsid <fsid> --yes-i-really-mean-it --force

Starting the Cluster
--------------------

To start a cluster that you shut down with ``cephadm cluster-shutdown``, run
the following commands from the admin host.

#. Preview the startup without making changes:

   .. prompt:: bash #

      cephadm cluster-start --fsid <fsid> --dry-run

   The output shows the header ``CLUSTER STARTUP DRY-RUN``, the admin host,
   the hosts to start, and the flags to unset (``Flags to unset:``). Nothing
   changes.

#. Start the cluster:

   .. prompt:: bash #

      cephadm cluster-start --fsid <fsid>

   The output includes ``CLUSTER STARTUP COMPLETE`` and
   ``Monitor cluster health with: ceph -s``.

The startup command runs these stages in order:

#. Loads the saved cluster state from the shutdown state file.
#. Starts the admin host first, then the other hosts in parallel
   (configurable).
#. Waits for the cluster to become accessible.
#. Waits up to five minutes for all placement groups to become
   ``active+clean``, then continues even if they are not.
#. Unsets the OSD ``noout`` flag.
#. Sets CephFS file systems back to joinable.
#. Resumes the cephadm orchestrator.
#. Cleans up the state file.

By default, up to 5 hosts start in parallel. To change this, use the
``--parallel`` option. For example:

.. prompt:: bash #

   cephadm cluster-start --fsid <fsid> --parallel 10

Checking Cluster Status
-----------------------

To check whether a cluster is shut down or running normally, run a command of
the following form:

.. prompt:: bash #

   cephadm cluster-status --fsid <fsid>

The output shows ``Cluster state: SHUTDOWN`` or
``Cluster state: RUNNING (no shutdown state file found)``, and:

- whether a shutdown state file exists, and when the shutdown occurred
- the list of hosts and their status
- the current cluster health (if the cluster is running)

.. _cephadm-logs:

Ceph Daemon Logs
================

Logging to Journald
-------------------

Where Ceph daemons log by default depends on the container engine:

.. list-table::
   :header-rows: 1
   :widths: 45 55

   * - Container engine
     - Where daemon logs go by default
   * - Podman 2.1.0 or later
     - journald
   * - Docker, or Podman older than 2.1.0
     - stderr, captured by the container runtime

Read journald logs with ``journalctl``.

Example of Logging to Journald
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

To view the logs of one daemon, run a command of the following form. This
example shows the logs of the daemon ``mon.host1701`` in the cluster with the
fsid ``5c5a50ae-272a-455d-99e9-32c6a013e694``:

.. prompt:: bash #

  journalctl -u ceph-5c5a50ae-272a-455d-99e9-32c6a013e694@mon.host1701

This works well for normal operations when logging levels are low.

Logging to Files
----------------

Ceph daemons can log to files instead of journald, as daemons in clusters
that are not deployed with cephadm do. The files appear in
``/var/log/ceph/<cluster-fsid>``. If you log to files, also disable logging
to journald.

Enabling Logging to Files
~~~~~~~~~~~~~~~~~~~~~~~~~

To enable logging to files, run the following commands:

.. prompt:: bash #

  ceph config set global log_to_file true
  ceph config set global mon_cluster_log_to_file true

To make a new cluster log to files from the start, pass ``--log-to-file`` to
``cephadm bootstrap``.

Disabling Logging to Journald
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If you log to files, disable logging to stderr and to journald, or every
message is logged twice. Run the following commands:

.. prompt:: bash #

  ceph config set global log_to_stderr false
  ceph config set global mon_cluster_log_to_stderr false
  ceph config set global log_to_journald false
  ceph config set global mon_cluster_log_to_journald false

Modifying the Log Retention Schedule
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, cephadm sets up log rotation on each host to rotate these files.
To change the log retention schedule, edit
``/etc/logrotate.d/ceph-<cluster-fsid>``.

Per-Node Cephadm Logs
=====================

The cephadm executable, either run directly by a user or by the cephadm
orchestration module, may also generate logs. It does so independently of
the other Ceph components running in containers. By default, this executable
logs to the file ``/var/log/ceph/cephadm.log``.

This logging destination is configurable and you may choose to log to the
file, to the syslog/journal, or to both.

Cephadm normally rotates this file through ``/etc/logrotate.d/cephadm``.
When the Debian ``ceph-common`` or RPM ``ceph-base`` package supplies the
``/var/log/ceph/*.log`` rule, its rule rotates the file. The package
post-install script then creates ``/etc/logrotate.d/cephadm`` as a
comment-only compatibility marker, including on client-only hosts. The marker
does not rotate any log; it prevents older cephadm versions, which only check
whether this file exists, from creating a second active rule.
Ceph preserves administrator-modified rules. If ownership is unclear or
both rules cover the log, a package transaction warns and continues.
Review the named files, ensure exactly one rule covers the log, and check
the configuration with ``logrotate --debug /etc/logrotate.conf``.
Then run cephadm or reinstall the package that supplies the wildcard rule.

Removing the cephadm package keeps rotation for a retained ``cephadm.log``.
Erasing RPM ``ceph-base`` restores standalone rotation for a retained log.
Purging Debian ``ceph-common`` removes its log tree and the generated
comment. A later cephadm invocation sets up rotation again.

On a mixed-version host, an older ``cephadm rm-cluster`` can delete the
comment when removing the last cluster. Another older cephadm invocation
can recreate the duplicate rule. Running a patched cephadm or reinstalling
the patched package restores the comment. Conversely, if an unpatched
package removes the wildcard rule and only an older cephadm remains, the
comment can leave ``cephadm.log`` without rotation. Run a patched cephadm
to restore standalone rotation, or reinstall a patched wildcard owner.


Setting a Cephadm Log Destination During Bootstrap
--------------------------------------------------

The ``cephadm`` command may be executed with the option ``--log-dest=file``
or with ``--log-dest=syslog`` or both. These options control where cephadm
will store persistent logs for each invocation. When these options are
specified for the ``cephadm bootstrap`` command the system will automatically
record these settings for future invocations of ``cephadm`` by the cephadm
orchestration module.

Each destination has a ``cephadm`` option and a value of
:confval:`mgr/cephadm/cephadm_log_destination`:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Value of ``mgr/cephadm/cephadm_log_destination``
     - ``cephadm`` option
     - Where cephadm writes its logs
   * - ``file``
     - ``--log-dest=file``
     - ``/var/log/ceph/cephadm.log``
   * - ``syslog``
     - ``--log-dest=syslog``
     - The syslog or journal
   * - ``file,syslog``
     - Both options (``--log-dest`` can be given twice)
     - Both

For example:

.. prompt:: bash #

  cephadm --log-dest=syslog bootstrap # ... other bootstrap arguments ...

To set the destination during bootstrap independently of the ``--log-dest``
options, add ``mgr/cephadm/cephadm_log_destination`` to the initial
configuration file, under the ``[mgr]`` section, with a value from the table
above. For example:

.. prompt:: bash # auto

  # cat >/tmp/bootstrap.conf <<EOF
  [mgr]
  mgr/cephadm/cephadm_log_destination = syslog
  EOF
  # cephadm bootstrap --config /tmp/bootstrap.conf # ... other bootstrap arguments ...

Setting a Cephadm Log Destination on an Existing Cluster
--------------------------------------------------------

To set the cephadm log destination of an existing cluster, set
``mgr/cephadm/cephadm_log_destination`` to a value from the table in
`Setting a Cephadm Log Destination During Bootstrap`_. The cephadm
orchestration module then runs ``cephadm`` with that destination.

To log to syslog, run the following command:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/cephadm_log_destination syslog

To log to both the log file and syslog, run the following command:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/cephadm_log_destination file,syslog

To log to the log file only, run the following command:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/cephadm_log_destination file

.. note:: If you run ``cephadm`` commands directly, such as
   ``cephadm shell``, this option does not apply. To have cephadm log to
   locations other than the default log file when you run it directly, use
   the ``--log-dest`` options described in
   `Setting a Cephadm Log Destination During Bootstrap`_.

Setting Cephadm Log Verbosity
-----------------------------

You can set the verbosity of cephadm's persistent logging
(``/var/log/ceph/cephadm.log`` and syslog, when enabled) separately from its
terminal output. Console output during bootstrap and other interactive use is
unchanged. Valid levels are ``info``, ``debug``, ``error``, and ``warning``.
The default is ``debug``.

When the cephadm orchestration module runs ``cephadm`` on cluster hosts, it
uses :confval:`mgr/cephadm/cephadm_binary_logging_level`. To log at ``info``
level, run the following command:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/cephadm_binary_logging_level info

When you run ``cephadm`` directly, the Manager setting does not apply. Pass
``--logging-level`` on the command line instead, for example:

.. prompt:: bash #

  cephadm --logging-level info check-host

.. _cephadm-asyncssh-log-verbosity:

Controlling asyncssh Log Verbosity
----------------------------------

The cephadm orchestration module uses the ``asyncssh`` library to establish
SSH connections to managed hosts. If the connection fails, the captured output
is written to the cephadm module log at ``debug`` level. If the connection
succeeds, the captured output is discarded.

Two module options control how verbose that captured output is:

.. list-table::
   :header-rows: 1
   :widths: 30 20 15 35

   * - Option
     - Values
     - Default
     - Effect
   * - :confval:`mgr/cephadm/asyncssh_log_level`
     - ``DEBUG``, ``INFO``, ``WARNING`` or ``ERROR``
     - ``INFO``
     - The asyncssh library log level. ``WARNING`` or ``ERROR`` reduce the
       captured output. Set ``DEBUG`` cautiously, only while you diagnose SSH
       connectivity failures.
   * - :confval:`mgr/cephadm/asyncssh_debug_level`
     - ``0`` to ``3``
     - ``0``, which maps to asyncssh's minimum level (``1``)
     - The asyncssh internal debug detail, produced only when
       ``asyncssh_log_level`` is ``DEBUG``: ``1`` is minimal, ``2`` is full
       debug, and ``3`` is full debug with packet dumps.

.. warning:: Level ``3`` of ``asyncssh_debug_level`` might expose passwords
   in clear text.

To set the asyncssh library log level to ``DEBUG``, run the following
command:

.. prompt:: bash #

   ceph config set mgr mgr/cephadm/asyncssh_log_level DEBUG

To set the asyncssh internal debug level to ``2``, run the following command:

.. prompt:: bash #

   ceph config set mgr mgr/cephadm/asyncssh_debug_level 2

Both options are applied each time cephadm opens a new SSH connection to a
host. A connection that is already open and healthy is reused, so a change
takes effect on the next new connection and does not require restarting the
Manager.

To restore the defaults after debugging, run the following commands:

.. prompt:: bash #

   ceph config rm mgr mgr/cephadm/asyncssh_log_level
   ceph config rm mgr mgr/cephadm/asyncssh_debug_level

Data Location
=============

Cephadm stores daemon data and logs in the following locations:

.. list-table::
   :header-rows: 1
   :widths: 45 55

   * - Path
     - What it holds
   * - ``/var/log/ceph/<cluster-fsid>``
     - All cluster logs. The logs are there only when logging to files is
       enabled (see :ref:`cephadm-logs`).
   * - ``/var/lib/ceph/<cluster-fsid>``
     - All cluster daemon data, except logs.
   * - ``/var/lib/ceph/<cluster-fsid>/<daemon-name>``
     - All data of one daemon.
   * - ``/var/lib/ceph/<cluster-fsid>/crash``
     - Crash reports for the cluster.
   * - ``/var/lib/ceph/<cluster-fsid>/removed``
     - Old daemon data directories of stateful daemons (for example,
       Monitor and Prometheus) that cephadm removed.

Disk Usage
----------

A few Ceph daemons, notably the Monitors and Prometheus, store a large amount
of data in ``/var/lib/ceph``. Move this directory to its own device,
partition, or logical volume, so that it does not fill up the root file
system.

Health Checks
=============

The cephadm module provides additional health checks to supplement the
default health checks provided by the cluster. These additional health
checks fall into two categories:

- **cephadm operations**: Health checks in this category are always
  executed when the cephadm module is active.
- **cluster configuration**: These health checks are *optional*, and
  focus on the configuration of the hosts in the cluster.

Cephadm Operation Checks
------------------------

``CEPHADM_PAUSED``
~~~~~~~~~~~~~~~~~~

This indicates that cephadm background work has been paused with
``ceph orch pause``. While paused, the background loop does not apply
service specifications, run scheduled daemon actions, process OSD removals
or continue an upgrade. It still checks hosts, refreshes daemon and device
information, writes the client keyrings and ``ceph.conf`` files that it
manages, and adjusts ``osd_memory_target`` where memory autotuning is
enabled.

Resume cephadm work by running the following command:

.. prompt:: bash #

  ceph orch resume

To pause cephadm, see :ref:`cephadm-pause`.

.. _cephadm-stray-host:

``CEPHADM_STRAY_HOST``
~~~~~~~~~~~~~~~~~~~~~~

This indicates that one or more hosts have Ceph daemons that are running,
but are not registered as hosts managed by *cephadm*. This means that those
services cannot currently be managed by cephadm (for example, restarted,
upgraded, or included in ``ceph orch ps``).

* To manage the hosts, run a command of the following form:

  .. prompt:: bash #

    ceph orch host add <hostname>

  .. note::

    You might need to configure SSH access to the remote host
    before this works.

  See :ref:`cephadm-adding-hosts` for more information.

* See :ref:`cephadm-fqdn` for more information about host names and
  domain names.

* Alternatively, you can manually connect to the host and ensure that
  services on that host are removed or migrated to a host that is
  managed by *cephadm*.

* To disable this warning entirely, set
  :confval:`mgr/cephadm/warn_on_stray_hosts` to ``false`` by running the
  following command:

  .. prompt:: bash #

    ceph config set mgr mgr/cephadm/warn_on_stray_hosts false

``CEPHADM_STRAY_DAEMON``
~~~~~~~~~~~~~~~~~~~~~~~~

One or more Ceph daemons are running but are not managed by *cephadm*. This
might be because they were deployed using a different tool, or because they
were started manually. Those services cannot currently be managed by cephadm
(for example, restarted, upgraded, or included in ``ceph orch ps``).

* If the daemon is a stateful one (Monitor or OSD), it should be adopted
  by cephadm; see :ref:`cephadm-adoption`. For stateless daemons, it is
  usually easiest to provision a new daemon with the ``ceph orch apply``
  command and then stop the unmanaged daemon.

* If the stray daemons run on hosts that cephadm does not manage, add those
  hosts as described under :ref:`cephadm-stray-host`.

* To disable this warning entirely, set
  :confval:`mgr/cephadm/warn_on_stray_daemons` to ``false`` by running the
  following command:

  .. prompt:: bash #

    ceph config set mgr mgr/cephadm/warn_on_stray_daemons false

``CEPHADM_HOST_CHECK_FAILED``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

One or more hosts have failed the basic cephadm host check, which verifies
that:

- the host is reachable and cephadm can be executed there
- the host satisfies basic prerequisites, like a working container runtime
  (Podman or Docker) and working time synchronization

If this check fails, cephadm cannot manage services on that host.

To see which part of the check fails, run the check by hand with a command of
the following form:

.. prompt:: bash #

  ceph cephadm check-host <hostname>

To stop managing a host that cannot be fixed, remove it with a command of the
following form:

.. prompt:: bash #

  ceph orch host rm <hostname>

See :ref:`cephadm-removing-hosts` for more information.

You can disable this health warning by running the following command:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/warn_on_failed_host_check false


Cluster Configuration Checks
----------------------------

Cephadm periodically scans each host in the cluster in order
to understand the state of the OS, disks, network interfaces etc. This information can
then be analyzed for consistency across the hosts in the cluster to
identify any configuration anomalies.

Enabling Cluster Configuration Checks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

These configuration checks are an **optional** feature. To enable them, set
:confval:`mgr/cephadm/config_checks_enabled` by running the following
command:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/config_checks_enabled true

States Returned by Cluster Configuration Checks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Configuration checks are run after each host scan. Their outcome is
reported through the ``CEPHADM_CHECK_*`` health checks described below, which
you can see with ``ceph health detail``.

Managing Configuration Checks (Subcommands)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

To determine whether the configuration checks are enabled, run the following
command:

.. prompt:: bash #

  ceph cephadm config-check status

This command returns the status of the configuration checker as either
"Enabled" or "Disabled".

To list all the configuration checks and their current states, run the
following command:

.. prompt:: bash #

  ceph cephadm config-check ls

.. code-block:: none

  NAME             HEALTHCHECK                      STATUS   DESCRIPTION
  kernel_security  CEPHADM_CHECK_KERNEL_LSM         enabled  checks SELINUX/Apparmor profiles are consistent across cluster hosts
  os_subscription  CEPHADM_CHECK_SUBSCRIPTION       enabled  checks subscription states are consistent for all cluster hosts
  public_network   CEPHADM_CHECK_PUBLIC_MEMBERSHIP  enabled  check that all hosts have a NIC on the Ceph public_network
  osd_mtu_size     CEPHADM_CHECK_MTU                enabled  check that OSD hosts share a common MTU setting
  osd_linkspeed    CEPHADM_CHECK_LINKSPEED          enabled  check that OSD hosts share a common linkspeed
  network_missing  CEPHADM_CHECK_NETWORK_MISSING    enabled  checks that the cluster/public networks defined exist on the Ceph hosts
  ceph_release     CEPHADM_CHECK_CEPH_RELEASE       enabled  check for Ceph version consistency - ceph daemons should be on the same release (unless upgrade is active)
  kernel_version   CEPHADM_CHECK_KERNEL_VERSION     enabled  checks that the MAJ.MIN of the kernel on Ceph hosts is consistent

The name of each configuration check can be used to enable or disable a
specific check. To do so, run a command of the following form:

.. prompt:: bash #

  ceph cephadm config-check [enable|disable] <name>

For example:

.. prompt:: bash #

  ceph cephadm config-check disable kernel_security

Each of the following checks raises a health warning when it finds an
anomaly. To clear a warning, correct the configuration that the check
describes, or disable the check by its name as shown above.

``CEPHADM_CHECK_KERNEL_LSM``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Each host within the cluster is expected to operate within the same Linux
Security Module (LSM) state. For example, if the majority of the hosts are
running with SELinux in enforcing mode, any host not running in this mode is
flagged as an anomaly and a health check warning is raised.

``CEPHADM_CHECK_SUBSCRIPTION``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

This check relates to the status of OS vendor subscription. This check is
performed only for hosts using RHEL and helps to confirm that all hosts are
covered by an active subscription, which ensures that patches and updates are
available.

``CEPHADM_CHECK_PUBLIC_MEMBERSHIP``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

All members of the cluster should have a network interface configured on at
least one of the public network subnets. Hosts that are not on the public
network rely on routing, which might affect performance.

``CEPHADM_CHECK_MTU``
~~~~~~~~~~~~~~~~~~~~~

The MTU of the network interfaces on OSD hosts can be a key factor in
consistent performance. This check examines hosts that are running OSD
services to ensure that the MTU is configured consistently within the
cluster. This is determined by determining the MTU setting that the majority
of hosts is using. Any anomalies result in a health check warning.

``CEPHADM_CHECK_LINKSPEED``
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Link speed consistency is a factor in consistent cluster performance. This
check determines the link speed shared by the majority of OSD hosts, and a
health check warning is raised for any hosts that are set at a lower link
speed rate.

``CEPHADM_CHECK_NETWORK_MISSING``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The :confval:`public_network` and :confval:`cluster_network` settings support
subnet definitions for IPv4 and IPv6. If these settings are not found on any
host in the cluster, a health check warning is raised.

``CEPHADM_CHECK_CEPH_RELEASE``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Under normal operations, the Ceph cluster runs daemons that are of the same
Ceph release (for example, Tentacle). This check determines the active
release for each daemon, and reports any anomalies as a health check warning.
*This check is bypassed if an upgrade is in process.*

``CEPHADM_CHECK_KERNEL_VERSION``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The OS kernel version (maj.min) is checked for consistency across hosts.
The kernel version of the majority of the hosts is used as the basis for
identifying anomalies.

.. _client_keyrings_and_configs:

Management of Client Keyrings and Configs
=========================================

Cephadm can distribute copies of the ``ceph.conf`` file and client keyring
files to hosts. In addition to the default location ``/etc/ceph``, cephadm
also stores config and keyring files in the ``/var/lib/ceph/<fsid>/config``
directory. It is usually a good idea to store a copy of the config and
``client.admin`` keyring on any host used to administer the cluster through
the CLI. By default, cephadm does this for any hosts that have the ``_admin``
label (which normally includes the bootstrap host).

.. note:: Clients such as the ``ceph`` command still read the files in
   ``/etc/ceph``. Ceph daemons that cephadm deploys do not: each daemon's
   container gets the daemon's own file,
   ``/var/lib/ceph/<fsid>/<daemon-name>/config``, mounted as
   ``/etc/ceph/ceph.conf``. The ``/var/lib/ceph/<fsid>/config`` directory is
   used by cephadm only. Having this config directory under the fsid helps
   cephadm to load the configuration associated with the cluster.

Listing Client Keyrings
-----------------------

To see the list of client keyrings that are currently under management, run
the following command:

.. prompt:: bash #

  ceph orch client-keyring ls

The output has the columns ``ENTITY``, ``PLACEMENT``, ``MODE``, ``OWNER``,
``PATH`` and ``INCLUDE_CEPH_CONF``.

Enabling Management of a Keyring File
-------------------------------------

To enable management of a keyring file, run a command of the following form:

.. prompt:: bash #

  ceph orch client-keyring set <entity> <placement> [--mode=<mode>] [--owner=<uid>:<gid>] [--no-ceph-conf]

.. list-table::
   :header-rows: 1
   :widths: 25 30 45

   * - Argument
     - Default
     - Notes
   * - ``<entity>``
     - None
     - Must start with ``client.``.
   * - ``<placement>``
     - None
     - A placement of ``*`` (all hosts) is common.
   * - ``--mode``
     - ``0600``
     - An octal mode, for example ``640``.
   * - ``--owner <uid>:<gid>``
     - ``0:0`` (user root, group root)
     - A numeric user ID and group ID, for example ``107:107``.
   * - ``--no-ceph-conf``
     - Off, so cephadm also manages ``/etc/ceph/ceph.conf`` on those hosts
     - Pass it to stop cephadm from managing ``ceph.conf`` there.

The keyring is written to ``/etc/ceph/ceph.<entity>.keyring`` (for example,
``/etc/ceph/ceph.client.rbd.keyring``), which is where Ceph looks by default.
The path cannot be changed. An existing file at that path is replaced.

For example, to create a ``client.rbd`` key and deploy it to hosts with the
``rbd-client`` label and make it group readable by uid/gid 107 (qemu), run the
following commands:

.. prompt:: bash #

  ceph auth get-or-create-key client.rbd mon 'profile rbd' mgr 'profile rbd' osd 'profile rbd pool=pool1701'
  ceph orch client-keyring set client.rbd label:rbd-client --owner 107:107 --mode 640

The ``ceph orch client-keyring set`` command prints nothing on success. The
resulting keyring file is:

.. code-block:: none

  -rw-r-----. 1 qemu qemu 156 Apr 21 08:47 /etc/ceph/ceph.client.rbd.keyring

To stop cephadm from managing ``/etc/ceph/ceph.conf`` on the hosts where it
writes a keyring, pass ``--no-ceph-conf``, for example:

.. prompt:: bash #

  ceph orch client-keyring set client.user1701 label:label1701 0:0 --no-ceph-conf

When a client keyring is under management, cephadm writes these files to each
host in the placement:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - File
     - Paths
   * - ``ceph.conf`` (unless ``--no-ceph-conf`` was passed)
     - ``/etc/ceph/ceph.conf`` and ``/var/lib/ceph/<fsid>/config/ceph.conf``
   * - The keyring
     - ``/etc/ceph/ceph.<entity>.keyring`` and
       ``/var/lib/ceph/<fsid>/config/ceph.<entity>.keyring``

Cephadm also:

- builds the list of target hosts from the placement (see
  :ref:`orchestrator-cli-placement-spec`)
- updates the ``ceph.conf`` file as needed, for example when the cluster
  Monitors change
- updates the keyring file when the entity's key changes, for example through
  ``ceph auth ...`` commands
- ensures that the keyring file has the specified ownership and mode
- removes the keyring file when client keyring management is disabled
- removes the keyring file from old hosts when the keyring placement changes

Disabling Management of a Keyring File
--------------------------------------

To disable management of a keyring file, run a command of the following form.

.. warning:: This deletes any keyring files for this entity that cephadm
   previously wrote to cluster hosts.

.. prompt:: bash #

  ceph orch client-keyring rm <entity>

The command prints nothing on success.

.. _etc_ceph_conf_distribution:

Management of ``/etc/ceph/ceph.conf``
=====================================

Distributing ``ceph.conf`` to Hosts That Have No Keyrings
---------------------------------------------------------

By default, cephadm deploys a ``ceph.conf`` file only to hosts where a client
keyring is also distributed (see :ref:`client_keyrings_and_configs`). To
write config files to hosts without client keyrings, set
:confval:`mgr/cephadm/manage_etc_ceph_ceph_conf` by running the following
command:

.. prompt:: bash #

    ceph config set mgr mgr/cephadm/manage_etc_ceph_ceph_conf true

.. _ceph_conf_distribution_label:

Using Placement Specs to Specify Which Hosts Get ``ceph.conf``
--------------------------------------------------------------

By default, the configs are written to all hosts (those that
``ceph orch host ls`` lists). To specify which hosts get a ``ceph.conf``, set
:confval:`mgr/cephadm/manage_etc_ceph_ceph_conf_hosts` with a command of the
following form:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/manage_etc_ceph_ceph_conf_hosts <placement spec>

For example, to distribute configs to hosts with the ``bare_config`` label, run
the following command:

.. prompt:: bash #

  ceph config set mgr mgr/cephadm/manage_etc_ceph_ceph_conf_hosts label:bare_config

See :ref:`orchestrator-cli-placement-spec` for more information about
placement specs.

.. _cephadm-limiting-passwordless-sudo:

Limiting Passwordless Sudo Access
=================================

By default, the cephadm install guide (see
:ref:`cephadm_deploying_new_cluster`) recommends enabling passwordless
``sudo`` for the cephadm user. An administrator can instead restrict ``sudo``
to only running an exact list of commands without password access.

.. warning:: This list might change between Ceph releases. Before an
   upgrade, read the release notes and review this list in the documentation
   of the target release. If the list differs, extend the list of
   passwordless ``sudo`` commands before you upgrade.

Commands requiring passwordless ``sudo`` support:

- ``chmod``
- ``chown``
- ``ls``
- ``mkdir``
- ``mv``
- ``rm``
- ``sysctl``
- ``touch``
- ``true``
- ``which``
- ``/usr/bin/cephadm`` or python executable

.. note:: This list is correct for Umbrella and earlier releases. In later
   releases, the Manager no longer runs ``which``, ``python3``, ``rm``,
   ``sysctl`` or ``true`` over SSH. It runs the cephadm binary directly, as
   ``sudo /var/lib/ceph/<fsid>/cephadm.<sha256 of the binary>``, and uses
   ``ls``, ``mkdir``, ``touch``, ``chown``, ``chmod`` and ``mv`` to install
   that binary. The example ``sudoers`` line below does not allow that path.
   To restrict ``sudo`` in those releases, use sudo hardening instead (see
   :ref:`cephadm-sudo-hardening`).

#. Find the ``python3`` command to add to the ``sudo`` configuration. Run
   the following command, and note the path that it prints:

   .. prompt:: bash #

      which python3

   Typically, cephadm runs ``which`` to determine which ``python3`` command
   is available, and then uses the path that ``which`` returns in later
   commands. In some rare configurations, cephadm uses ``/usr/bin/cephadm``
   instead.

#. Configure the ``sudoers`` file with a tool such as ``visudo``, and add or
   replace the cephadm user's configuration line, as in the following
   example:

   .. code-block:: none

     # assuming the cephadm user is named "ceph"
     ceph ALL=(ALL) NOPASSWD:/usr/bin/chmod,/usr/bin/chown,/usr/bin/ls,/usr/bin/mkdir,/usr/bin/mv,/usr/bin/rm,/usr/sbin/sysctl,/usr/bin/touch,/usr/bin/true,/usr/bin/which,/usr/bin/cephadm,/usr/bin/python3

For other ways to run cephadm without root, see :ref:`cephadm-ssh-user` and
:ref:`cephadm-sudo-hardening`.

.. _cephadm-replacing-a-device:

Replacing a Device
==================

The ``ceph orch device replace`` command automates the process of replacing
the underlying device of an OSD.

.. note:: The command supports only OSDs deployed on LVM.

#. Replace the device by running a command of the following form:

   .. warning:: The command destroys the OSDs on the device and zaps the
      device. Cephadm runs ``ceph-volume`` to zap and destroy all related
      devices, and marks the corresponding OSDs ``destroyed`` so that their
      IDs are preserved.

   .. prompt:: bash #

      ceph orch device replace <host> <device-path>

   On success, the command prints a ``Scheduled to destroy osds:`` line, as
   in the next step.

#. If the device being replaced is shared by multiple OSDs (for example, a
   DB or WAL device shared by multiple OSDs), the command refuses and names
   the OSDs that it would destroy. For example,
   ``ceph orch device replace osd-1 /dev/vdd`` reports:

   .. code-block:: none

      Error EINVAL: /dev/vdd is a shared device.
      Replacing /dev/vdd implies destroying OSD(s): ['0', '1'].
      Please, *be very careful*, this can be a very dangerous operation.
      If you know what you are doing, pass --yes-i-really-mean-it

   If you know what you are doing, run the command again with
   ``--yes-i-really-mean-it``:

   .. warning:: Replacing a shared device, such as a DB or WAL device,
      destroys every OSD that uses it.

   .. prompt:: bash #

      ceph orch device replace osd-1 /dev/vdd --yes-i-really-mean-it

   .. code-block:: none

      Scheduled to destroy osds: ['0', '1'] and mark /dev/vdd as being replaced.

#. Check that the OSDs are marked ``destroyed``:

   .. prompt:: bash #

      ceph osd tree

   .. code-block:: none

      ID  CLASS  WEIGHT   TYPE NAME         STATUS     REWEIGHT  PRI-AFF
      -1         0.97659  root default
      -3         0.97659      host osd-1
       0    hdd  0.29300          osd.0     destroyed   1.00000  1.00000
       1    hdd  0.29300          osd.1     destroyed   1.00000  1.00000
       2    hdd  0.19530          osd.2            up   1.00000  1.00000
       3    hdd  0.19530          osd.3            up   1.00000  1.00000

#. Check that the device is marked as being replaced:

   .. prompt:: bash #

      ceph orch device ls

   .. code-block:: none

      HOST     PATH      TYPE  DEVICE ID   SIZE  AVAILABLE  REFRESHED  REJECT REASONS
      osd-1  /dev/vdb  hdd               200G  Yes        13s ago
      osd-1  /dev/vdc  hdd               200G  Yes        13s ago
      osd-1  /dev/vdd  hdd               200G  No         13s ago    Is being replaced
      osd-1  /dev/vde  hdd               200G  No         13s ago    Has a FileSystem, Insufficient space (<10 extents) on vgs, LVM detected
      osd-1  /dev/vdf  hdd               200G  No         13s ago    Has a FileSystem, Insufficient space (<10 extents) on vgs, LVM detected

   The device shows ``Is being replaced``, which prevents cephadm from
   redeploying the OSDs too soon.

To clear the 'device replace header' on a device, run a command of the
following form:

.. prompt:: bash #

  ceph orch device replace <host> <device> --clear

For example:

.. prompt:: bash #

  ceph orch device replace osd-1 /dev/vdd --clear

.. code-block:: none

  Replacement header cleared on /dev/vdd

Cephadm then redeploys the OSD service spec within a few minutes (unless the
service is set to ``unmanaged``).

To replace an OSD with ``ceph orch osd rm --replace`` instead, see
:ref:`cephadm-replacing-an-osd`.

Purging a Cluster
=================

.. danger:: This operation destroys all data stored in the cluster.

.. note:: If ``cephadm bootstrap`` fails, cephadm deletes the files of the
   new cluster itself, unless ``--no-cleanup-on-failure`` was passed. With
   that flag, cephadm keeps the files and prints a ``cephadm rm-cluster``
   command that removes them, with the fsid of the cluster filled in. Run
   that command. To remove an earlier broken installation, use the last step
   below.

#. Disable cephadm, so that it stops all orchestration operations and
   deploys no new daemons:

   .. prompt:: bash #

      ceph mgr module disable cephadm

#. Verify the fsid of the cluster:

   .. prompt:: bash #

      ceph fsid

   The command prints the fsid.

#. Purge the Ceph daemons from all hosts in the cluster by running the
   following command on each host:

   .. prompt:: bash #

      cephadm rm-cluster --force --zap-osds --fsid <fsid>

   The command logs ``Deleting cluster with fsid: <fsid>``. Afterwards,
   ``/var/lib/ceph/<fsid>`` and ``/var/log/ceph/<fsid>`` no longer exist on
   that host.

Verification
============

- Check the daemons that you started, restarted or redeployed:

  .. prompt:: bash #

     ceph orch ps

  The ``STATUS`` of each of those daemons starts with ``running``.

- After you resume cephadm or start the cluster, check that cephadm is not
  paused:

  .. prompt:: bash #

     ceph orch status

  The output shows ``Paused: No``.

- After you start the cluster, check its state:

  .. prompt:: bash #

     cephadm cluster-status --fsid <fsid>

  The output shows ``Cluster state: RUNNING (no shutdown state file found)``.

- Check the client keyrings under management:

  .. prompt:: bash #

     ceph orch client-keyring ls

  The entity that you set is listed with its placement, mode and owner.

- Check the health checks:

  .. prompt:: bash #

     ceph health detail

  The output no longer lists a ``CEPHADM_`` code that you resolved.

Troubleshooting
===============

- **"A shutdown state file already exists." from "cephadm
  cluster-shutdown".** A state file from an earlier shutdown exists, and
  cephadm exits without changes. If the cluster was shut down, run
  ``cephadm cluster-start``. If you believe that the cluster is running and
  that the state file is left over from an earlier operation that did not
  finish, rename or remove the state file and retry:

  .. prompt:: bash #

     mv /var/lib/ceph/<fsid>/cluster-shutdown-state.json /var/lib/ceph/<fsid>/cluster-shutdown-state.json.bak

- **"Admin keyring not found." from "cephadm cluster-shutdown" or "cephadm
  cluster-status".** This host has no admin keyring in either of the two
  paths that `Prerequisites`_ names. Run the command on the admin host.
- **"This will shut down the entire cluster! Pass --yes-i-really-mean-it to
  proceed." from "cephadm cluster-shutdown".** The confirmation flag is
  missing. Add ``--yes-i-really-mean-it``, or use ``--dry-run`` to preview.
- **"Cluster health check failed:" followed by "Cluster is not healthy:
  <status>" or "Not all PGs are active+clean: <n>/<m>", from "cephadm
  cluster-shutdown".** The cluster is not ``HEALTH_OK``, or not all placement
  groups are ``active+clean``. Fix the health of the cluster first. Use
  ``--force`` only in the cases that the danger notice in
  `Shutting Down the Cluster`_ describes.
- **"No shutdown state file found - nothing to start." from "cephadm
  cluster-start".** No shutdown is recorded for this fsid on this host. Run
  ``cephadm cluster-status --fsid <fsid>`` to see the state of the cluster.
- **"Failed to start hosts:" from "cephadm cluster-start".** Some hosts
  failed to start. Check:

  - SSH connectivity from the admin host to the failed hosts
  - that the ``ceph-<fsid>.target`` systemd unit exists on those hosts
  - system logs on the failed hosts (``journalctl -u ceph-<fsid>.target``)

- **"Cluster is not responding. Cannot proceed with startup." from "cephadm
  cluster-start".** ``ceph status`` did not answer before the timeout. Check
  the hosts as in the previous entry, and check that the admin keyring is
  present on the admin host.
- **"PGs did not become clean within timeout." from "cephadm
  cluster-start".** After startup, the placement groups did not become
  ``active+clean``. Cephadm continues and removes the flags anyway. Check:

  - that all OSDs have started (``ceph osd tree``)
  - OSD logs for errors (``journalctl -u ceph-<fsid>@osd.*``)
  - that the ``noout`` flag has been cleared (``ceph osd dump | grep flags``)

- **"Stopping entire <service-name> service is prohibited." from "ceph orch
  stop".** Cephadm refuses to stop the whole ``mgr``, ``mon`` or ``osd``
  service. Stop single daemons with ``ceph orch daemon stop`` instead.
- **"Invalid service name "<name>". View currently running services using
  "ceph orch ls"" from "ceph orch stop", "start" or "restart".** No service
  has that name. Use a name that ``ceph orch ls`` shows.
- **"Unable to <action> daemon <name>: <reason>" followed by "Note: Warnings
  can be bypassed with the --force flag", from "ceph orch daemon stop" or
  "ceph orch daemon restart".** The daemon type's ok-to-stop check failed for
  the reason given. Resolve that reason, or pass ``--force`` only if you
  accept the risk.
- **"Unable to schedule redeploy for <name>: No standby MGRs" from "ceph orch
  daemon restart" or "ceph orch daemon redeploy".** You tried to restart or
  redeploy the active Manager, and no standby Manager is running. Deploy a
  standby Manager first.
- **Debug messages keep appearing in the cephadm log channel after
  debugging.** ``mgr/cephadm/log_to_cluster_level`` is still ``debug``.
  Restore the default (``info``) with
  ``ceph config rm mgr mgr/cephadm/log_to_cluster_level``.
- **"entity must start with client." from "ceph orch client-keyring
  set".** The entity name has no ``client.`` prefix. Give the full name, for
  example ``client.user1701``.
- **"owner must look like "<uid>:<gid>", e.g., "0:0"" from "ceph orch
  client-keyring set".** The owner is not two numbers separated by a colon.
  Give a numeric user ID and group ID, for example ``107:107``.
- **"<device> doesn't appear to be used for an OSD, not a valid device in
  <host>." from "ceph orch device replace".** The path is not an LVM device
  of an OSD on that host. Check the path with ``ceph orch device ls``.
- **"Destroying OSD(s) [...] would cause some PGs to be
  undersized/degraded." then "Refusing to proceed." from "ceph orch device
  replace".** ``ceph osd safe-to-destroy`` does not yet report those OSDs as
  safe to destroy. If the OSDs are still ``in``, mark them out with
  ``ceph osd out <osd-id>``. Let recovery finish, then run the command
  again.
- **"must pass --force to proceed: this command may destroy precious data!"
  from "cephadm rm-cluster".** Add ``--force``, as in the last step of
  `Purging a Cluster`_.

Next Steps
==========

- Upgrade the cluster with cephadm. See :doc:`/cephadm/upgrade`.
- Add, remove or label hosts. See :ref:`orchestrator-cli-host-management`.
- Diagnose other cephadm problems. See
  :doc:`Troubleshooting cephadm <troubleshooting>`.

Additional Resources
====================

- :ref:`cephadm-config-options`
- :doc:`/man/8/cephadm`
- :ref:`orchestrator-cli-service-spec`
- :ref:`health-checks`
- :ref:`cephadm-client-setup`
