.. _health-checks:

===============
 Health Checks
===============

Overview
========

There is a set of health states that a Ceph cluster can raise. These
are known as *health checks*. Each health check has a unique identifier.

The identifier is a terse human-readable string -- that is, the identifier is
readable in much the same way as a typical variable name. It is intended to
enable tools (for example, monitoring and UIs) to make sense of health checks
and present them in a way that reflects their meaning.

This page lists the health checks that are raised by the monitor and manager
daemons. In addition to these, you may see health checks that originate
from CephFS MDS daemons (see :ref:`cephfs-health-messages`), and health checks
that are defined by Ceph Manager modules.

Definitions
===========

Monitor
-------

DAEMON_OLD_VERSION
__________________

One or more Ceph daemons are running an old Ceph release.  A health check is
raised if multiple versions are detected.  This condition must exist for a
period of time greater than :confval:`mon_warn_older_version_delay` (set to one
week by default) in order for the health check to be raised. This allows most
upgrades to proceed without raising a warning that is both expected and
ephemeral. If the upgrade is paused for an extended time,
:ref:`rados-monitoring-muting-health-checks` can be used by running ``ceph
health mute DAEMON_OLD_VERSION --sticky``. Be sure, however, to run ``ceph
health unmute DAEMON_OLD_VERSION`` after the upgrade has finished so that any
future, unexpected instances are not masked.

MON_DOWN
________

One or more Monitor daemons are down. The cluster requires a majority (more
than one-half) of the provisioned Monitors to be available. When one or more
Monitors are down, clients may have a harder time forming their initial
connection to the cluster, as they may need to try additional IP addresses
before they reach an operating Monitor.

Down Monitor daemons should be restored or restarted as soon as possible to
reduce the risk that an additional Monitor failure may cause a service outage.

MON_CLOCK_SKEW
______________

The clocks on hosts running Ceph Monitor daemons are not well-synchronized.
This health check is raised if the cluster detects a clock skew greater than
:confval:`mon_clock_drift_allowed`.

This issue is best resolved by synchronizing the clocks by using a tool like
the legacy ``ntpd`` or the newer ``chrony``.  It is ideal to configure NTP
daemons to sync against multiple internal and external sources for resilience;
the protocol will adaptively determine the best available source.  It is also
beneficial to have the NTP daemons on Ceph Monitor hosts sync against each
other, as it is even more important that Monitors be synchronized with each
other than it is for them to be *correct* with respect to reference time.

If it is impractical to keep the clocks closely synchronized, the
:confval:`mon_clock_drift_allowed` threshold can be increased. However, this
value must stay significantly below the ``mon_lease`` interval in order for the
Monitor cluster to function properly.  It is not difficult with a quality NTP
or PTP configuration to have sub-millisecond synchronization, so there are
very, very few occasions when it is appropriate to change this value.

MON_MSGR2_NOT_ENABLED
_____________________

The :confval:`ms_bind_msgr2` option is enabled but one or more Ceph Monitors
are not configured in the cluster's monmap to bind to a v2 port. This means
that features specific to the msgr2 protocol (for example, encryption) are
unavailable on some or all connections.

In most cases this can be corrected by running the following command:

.. prompt:: bash #

   ceph mon enable-msgr2

After this command is run, any Monitor configured to listen on the old default
port (6789) will continue to listen for v1 connections on 6789 and begin to
listen for v2 connections on the new default port 3300.

If a Monitor is configured to listen for v1 connections on a non-standard port
(that is, a port other than 6789), the monmap will need to be modified
manually.


MON_DISK_LOW
____________

One or more Monitors are low on storage space. This health check is raised when
available space on the file system used by the Monitor
database (normally ``/var/lib/ceph/<fsid>/mon.<monid>``) drops below the
threshold :confval:`mon_data_avail_warn`.

This alert might indicate that some other process or user on the system is
filling up the file system used by the Monitor. It might also indicate that the
Monitor database is too large (see ``MON_DISK_BIG`` below).  Another common
scenario is that Ceph logging subsystem levels have been raised for
troubleshooting purposes without subsequent return to default levels.  Ongoing
verbose logging can easily fill up the file system containing ``/var/log``. If
you trim logs that are currently open, remember to restart or instruct your
syslog or other daemon to re-open the log file. Another common dynamic is
that users or processes have written a large amount of data to ``/tmp``
or ``/var/tmp``, which may be on the same filesystem.

If space cannot be freed, the Monitor's data directory might need to be moved
to another storage device or file system. This relocation process must be
carried out while the Monitor daemon is not running.


MON_DISK_CRIT
_____________

One or more Monitors are critically low on storage space. This health check is
raised if the percentage of available space on the file system used by the
Monitor database (normally ``/var/lib/ceph/<fsid>/mon.<monid>``) drops below
the percentage value :confval:`mon_data_avail_crit`.
See ``MON_DISK_LOW``, above.

MON_DISK_BIG
____________

The database size for one or more Monitors is very large. This health check is
raised if the size of the Monitor database is larger than
:confval:`mon_data_size_warn`.

A large database is unusual, but does not necessarily indicate a problem.
Monitor databases might grow in size when there are placement groups that have
not reached an ``active+clean`` state in a long time, or when extensive cluster
recovery, expansion, or topology changes have recently occurred.  It is
recommended that when conducting large scale cluster changes that the cluster
thus be left to "rest" for at least a few hours once each week.

This alert may also indicate that the Monitor's database is not properly
compacting, an issue that has been observed with older versions of
RocksDB. Forcing compaction with ``ceph daemon mon.<id> compact`` may suffice
to shrink the database's storage usage.

This alert may also indicate that the Monitor has a bug that prevents it from
pruning the cluster metadata that it stores. If the problem persists, please
report a bug.

To adjust the warning threshold, run the following command:

.. prompt:: bash #

   ceph config set global mon_data_size_warn <size>

MON_NETSPLIT
____________

A network partition has occurred among Ceph Monitors. This health check is
raised when one or more Monitors detect that at least two Ceph Monitors have
lost connectivity or reachability, based on their individual connection scores,
which are frequently updated. This warning appears only when
the cluster is provisioned with at least three Ceph Monitors and are using the
``connectivity`` :ref:`election strategy <changing_monitor_elections>`.

To reduce false alarms from transient network issues, detected netsplits are
not immediately reported as health warnings. Instead, they must persist for at
least :confval:`mon_netsplit_grace_period` seconds before
being reported. If the network partition resolves within this grace period, no
health warning is emitted.

Network partitions are reported in two ways:

- As location-level netsplits (e.g., "Netsplit detected between dc1 and dc2")
  when all Monitors in one location cannot communicate with all Monitors in
  another location.
- As individual Monitor netsplits (e.g., "Netsplit detected between mon.a and
  mon.d") when only specific Monitors are disconnected across locations.

The system prioritizes reporting at the highest topology level (``datacenter``,
``rack``, etc.) when possible, to better help operators identify
infrastructure-level network issues.

To adjust the grace period threshold, run the following command:

.. prompt:: bash #

   ceph config set mon mon_netsplit_grace_period <seconds>

To disable the grace period entirely (immediate reporting), set the value to 0:

.. prompt:: bash #

   ceph config set mon mon_netsplit_grace_period 0

.. confval:: mon_netsplit_grace_period

MON_COLOCATED
_____________

Two or more Monitors are located on the same node. This health check is 
raised when multiple Monitors share the same IP address. This check is by 
default disabled. 

Colocation of Monitors can increase the risk that a host, rack, or network 
failure prevents the Monitors from forming a Paxos quorum, which may 
stall cluster operations.

To enable the :confval:`mon_warn_on_colocated_monitors` warning, run the following command:

.. prompt:: bash #

   ceph config set mon mon_warn_on_colocated_monitors true

AUTH_INSECURE_GLOBAL_ID_RECLAIM
_______________________________

One or more clients or daemons that are connected to the cluster are not
securely reclaiming their ``global_id`` (a unique number that identifies each
entity in the cluster) when reconnecting to a Monitor. The client is being
permitted to connect anyway because the
:confval:`auth_allow_insecure_global_id_reclaim` option is set to ``true``
(which may be necessary until all Ceph clients have been upgraded) and because
the :confval:`auth_expose_insecure_global_id_reclaim` option is set to ``true``
(which allows monitors to detect clients with "insecure reclaim" sooner by
forcing those clients to reconnect immediately after their initial
authentication).

To identify which client(s) are using unpatched Ceph client code, run the
following command:

.. prompt:: bash #

   ceph health detail

If you collect a dump of the clients that are connected to an individual
Monitor and examine the ``global_id_status`` field in the output of the dump,
you can see the ``global_id`` reclaim behavior of those clients. Here
``reclaim_insecure`` means that a client is unpatched and is contributing to
this health check.  To effect a client dump, run the following command:

.. prompt:: bash #

   ceph tell mon.\* sessions

We strongly recommend that all clients in the system be upgraded to a newer
version of Ceph that correctly reclaims ``global_id`` values. After all clients
have been updated, run the following command to stop allowing insecure
reconnections:

.. prompt:: bash #

   ceph config set mon auth_allow_insecure_global_id_reclaim false

If it is impractical to upgrade all clients immediately, you can temporarily
:ref:`silence <rados-monitoring-muting-health-checks>` this alert by running
the following command:

.. prompt:: bash #

   ceph health mute AUTH_INSECURE_GLOBAL_ID_RECLAIM 1w   # 1 week

Although we do NOT recommend doing so, you can also disable this alert
indefinitely by running the following command:

.. prompt:: bash #

   ceph config set mon mon_warn_on_insecure_global_id_reclaim false

AUTH_INSECURE_GLOBAL_ID_RECLAIM_ALLOWED
_______________________________________

Ceph is currently configured to allow clients that reconnect to Monitors using
an insecure process to reclaim their previous ``global_id``. Such reclaiming is
allowed because, by default, :confval:`auth_allow_insecure_global_id_reclaim`
is set to ``true``. It might be necessary to leave this setting enabled while
existing Ceph clients are upgraded to newer versions of Ceph that correctly and
securely reclaim their ``global_id``.

If the ``AUTH_INSECURE_GLOBAL_ID_RECLAIM`` health check has not also been
raised and if the :confval:`auth_expose_insecure_global_id_reclaim` setting has
not been disabled (it is enabled by default), then there are currently no
clients connected that need to be upgraded. In that case, it is safe to disable
insecure ``global_id`` reclaim by running the following command:

.. prompt:: bash #

   ceph config set mon auth_allow_insecure_global_id_reclaim false

On the other hand, if there are still clients that need to be upgraded, then
this alert can be
temporarily :ref:`silenced <rados-monitoring-muting-health-checks>` by running
the following command:

.. prompt:: bash #

   ceph health mute AUTH_INSECURE_GLOBAL_ID_RECLAIM_ALLOWED 1w   # 1 week

Although we do **not** recommend doing so, you can also disable this alert
indefinitely by running the following command:

.. prompt:: bash #

   ceph config set mon mon_warn_on_insecure_global_id_reclaim_allowed false


.. _auth-insecure-keys-creatable:

AUTH_INSECURE_KEYS_CREATABLE
____________________________

This warning indicates that the Ceph Monitors are configured to allow the
creation or rotation of keys with insecure ciphers. This is controlled by the
Monitor configuration ``mon_auth_allow_insecure_key``. By default, this
configuration is ``false`` unless the cluster health warning
``AUTH_INSECURE_KEYS_ALLOWED`` is raised. In other words, when the cluster
allows insecure keys to authenticate, then it will, by default, also permit the
creation of new insecure keys.

This warning can be resolved by addressing ``AUTH_INSECURE_KEYS_ALLOWED`` or by
manually setting this configuration to false.

.. warning:: Only do this when you are sure that it is no longer necessary to
             create or rotate keys for legacy clients.

.. prompt:: bash $

    ceph config set mon mon_auth_allow_insecure_key false

.. note:: cephadm and Rook should automate this process for you.


.. _auth-insecure-service-tickets:

AUTH_INSECURE_SERVICE_TICKETS
_____________________________

The Ceph Monitors are currently configured to generate tickets for service
daemons (``ceph-mgr``, ``ceph-osd``, and ``ceph-mds``) using an insecure cipher
type.


.. prompt:: bash $

    ceph health detail

outputs

::

    [ERR] AUTH_INSECURE_SERVICE_TICKETS: Monitors are configured to issue insecure service tickets

.. warning:: This warning should only be addressed when all service daemons have been upgraded to a version supporting a secure cipher type.

The warning can be resolved by setting:

.. prompt:: bash $

    ceph mon set auth_service_cipher aes256k

The Ceph Monitors will begin issuing tickets using the more secure cipher type.

.. note:: cephadm and Rook should automate this process for you.


.. _auth-insecure-service-key-type:

AUTH_INSECURE_SERVICE_KEY_TYPE
______________________________

The Ceph Monitors have detected that one or more service daemons are still
using insecure cipher types for authentication with the Monitors.

.. prompt:: bash $

    ceph health detail

outputs

::

    [ERR] AUTH_INSECURE_SERVICE_KEY_TYPE: 11 auth service entities with insecure key types
    entity mds.a using insecure key type: aes
    entity mds.b using insecure key type: aes
    entity osd.0 using insecure key type: aes
    entity osd.1 using insecure key type: aes
    entity osd.2 using insecure key type: aes
    entity osd.3 using insecure key type: aes
    entity osd.4 using insecure key type: aes
    entity osd.5 using insecure key type: aes
    entity osd.6 using insecure key type: aes
    entity osd.7 using insecure key type: aes
    entity mgr.x using insecure key type: aes

.. warning:: Ensure that the daemon is running a version of Ceph that understands the new cipher type.

Fixing this requires rotating the key for each service daemon. You must save
the new key in daemon's keyring or it will not be able to authenticate.

.. prompt:: bash $

    ceph auth rotate --key-type=aes256k mds.a > MDS_A_KEYRING

Do this for each daemon.

.. note:: cephadm and Rook should automate this process for you.


.. _auth-insecure-rotating-service-key-type:

AUTH_INSECURE_ROTATING_SERVICE_KEY_TYPE
_______________________________________

The Ceph Monitors have detected insecure cipher types for the rotating service
keys which encrypt tickets for clients to authenticate with service daemons.

.. prompt:: bash $

    ceph health detail

outputs

::

    [WRN] AUTH_INSECURE_ROTATING_SERVICE_KEY_TYPE: 4 rotating auth service keys using insecure key types
    rotating service keys for mon using insecure key type: aes
    rotating service keys for mds using insecure key type: aes
    rotating service keys for osd using insecure key type: aes
    rotating service keys for mgr using insecure key type: aes

.. warning:: This warning can only be addressed by first resolving AUTH_INSECURE_SERVICE_TICKETS.

The warning will resolve naturally as the extant rotating service keys eventually expire. This is controlled by
the ``auth_service_ticket_ttl`` Monitor config:

.. prompt:: bash $

    ceph config get mon auth_service_ticket_ttl

::

    3600.000000

There are three rotating keys by default. The keys have laddered expiration;
one key will expire every ``auth_service_ticket_ttl`` interval. You can wait for the keys to expire
naturally or force rotation.

.. warning:: Wiping the service keys invalidates tickets for all existing clients.
             Only upgraded service daemons understand how to acquire new
             rotating service keys necessary to decrypt client tickets.  Also,
             only upgraded clients understand how to acquire new tickets when
             service keys are wiped. You probably do not want to do this
             manually!

Forcing rotating can be done by:

.. prompt:: bash $

    ceph auth wipe-rotating-service-keys

outputs

::

    wiped rotating service keys!


The warning should resolve immediately.

.. note:: cephadm and Rook should automate this process for you.


.. _auth-pending-key-not-committed:

AUTH_PENDING_KEY_NOT_COMMITTED
_______________________________

``ceph auth rotate-pending`` (and ``ceph auth get-or-create-pending``) generate a new,
uncommitted key for an entity: both the old and the new key are accepted for
authentication until the new key is first used, ``ceph auth commit-pending``
promotes it, or ``ceph auth clear-pending`` aborts the rotation. This warning
means a pending key has been left uncommitted longer than :confval:`mon_auth_pending_key_ttl`,
which usually indicates an interrupted rotation (for example, a client or
automation tool that rotated the key but never finished the second step).

.. prompt:: bash $

    ceph health detail

outputs

::

    [WRN] AUTH_PENDING_KEY_NOT_COMMITTED: 1 auth entities have an uncommitted pending key
    entity client.admin2 has an uncommitted pending key created at 2026-09-29T08:38:59.391234+0000

.. _auth-insecure-client-key-type:

AUTH_INSECURE_CLIENT_KEY_TYPE
_____________________________


The Ceph Monitors have detected that client credentials have keys with insecure
cipher types.

.. prompt:: bash $

    ceph health detail

outputs

::

    [WRN] AUTH_INSECURE_CLIENT_KEY_TYPE: 3 auth client entities with insecure key types
    entity client.admin using insecure key type: aes
    entity client.fs using insecure key type: aes
    entity client.fs_a using insecure key type: aes


.. warning:: Resolving this warning may not be immediately possible if there exists legacy clients that do not understand secure cipher types. If this applies to your situation, muting this warning is recommended.

Fixing this requires rotating the key for each affected client. You must save
the new key on each machine using the client keyring or the client will not be
able to authenticate.

.. prompt:: bash $

    ceph auth rotate --key-type=aes256k client.X > CLIENT_X_KEYRING

Do this for each client.


.. note:: Rook should automate this process for you. cephadm does not generally administer client credentials.


.. _auth-insecure-keys-allowed:

AUTH_INSECURE_KEYS_ALLOWED
__________________________

The Ceph Monitors are currently configured to permit authentication using
insecure cipher types. This may be necessary to allow authentication
for legacy clients that cannot use more secure cipher types.

This warning can be addressed by only allowing secure ciphers to be used
for authentication, like:

.. prompt:: bash $

    ceph mon dump

outputs

::

    epoch 2
    fsid 75a36aa4-8702-48ca-9138-efff9fabe6a5
    last_changed 2025-06-17T17:13:13.884177+0000
    created 2025-06-17T17:13:03.344583+0000
    min_mon_release 20 (tentacle)
    election_strategy: 1
    0: [v2:172.21.10.4:40440/0,v1:172.21.10.4:40441/0] mon.a
    1: [v2:172.21.10.4:40442/0,v1:172.21.10.4:40443/0] mon.b
    2: [v2:172.21.10.4:40444/0,v1:172.21.10.4:40445/0] mon.c
    auth_epoch 0
    auth_service_cipher aes256k
    auth_allowed_ciphers aes, aes256k
    auth_preferred_cipher aes256k

The ``auth_allowed_ciphers`` includes the insecure cipher ``aes`` in ``aes, aes256k``. The ``health detail`` also shows:

.. prompt:: bash $

    ceph health detail

outputs

::

    [WRN] AUTH_INSECURE_SERVICE_KEYS_ALLOWED: Monitors are configured to issue insecure service key types
    insecure cipher aes allowed for auth


.. warning:: Changing the allowed ciphers can result in losing administrative
             access to the cluster (without emergency measures). If your admin
             key is using an insecure cipher type, then rotate it to a secure
             key type and save it to your keyring. Check for
             AUTH_INSECURE_CLIENT_KEY_TYPE and AUTH_INSECURE_SERVICE_KEY_TYPE
             warnings to learn what clients or daemons will lose the ability
             to authenticate. Do not try to resolve AUTH_INSECURE_KEYS_ALLOWED
             before AUTH_INSECURE_SERVICE_KEY_TYPE.

To remove the insecure cipher type, update to ``aes256k``:

.. prompt:: bash $

    ceph mon set auth_allowed_ciphers aes256k

and verify:

.. prompt:: bash $

    ceph mon dump

outputs

::

    epoch 3
    fsid 75a36aa4-8702-48ca-9138-efff9fabe6a5
    last_changed 2025-06-17T17:13:56.336336+0000
    created 2025-06-17T17:13:03.344583+0000
    min_mon_release 20 (tentacle)
    election_strategy: 1
    0: [v2:172.21.10.4:40440/0,v1:172.21.10.4:40441/0] mon.a
    1: [v2:172.21.10.4:40442/0,v1:172.21.10.4:40443/0] mon.b
    2: [v2:172.21.10.4:40444/0,v1:172.21.10.4:40445/0] mon.c
    auth_epoch 0
    auth_service_cipher aes256k
    auth_allowed_ciphers aes256k
    auth_preferred_cipher aes256k

The warning should now be resolved.

.. note:: Rook should automate this process for you. cephadm will not change this as it may adversely affect existing clients.


.. _auth-emergency-ciphers-set:

AUTH_EMERGENCY_CIPHERS_SET
__________________________

The Ceph Monitors are configured to use an set of ciphers to replace the
``auth_allowed_ciphers`` Monitor setting. This configuration is done on
an emergency basis and should be temporary.

This configuration is used when the ``auth_allowed_ciphers`` setting prevents
access to the cluster (due to administrative error). The Monitors can be
rescued using the ``mon_auth_emergency_allowed_ciphers`` configuration on the
``ceph-mon`` command-line argument or via its local ``ceph.conf``. The Monitors
will prefer the ``mon_auth_emergency_allowed_ciphers`` configuration over the
``mon`` setting when present.

As the warning and configuration name implies, this configuration should only
be used in an emergency to restore access to other cipher types. The cluster
will raise ``AUTH_EMERGENCY_CIPHERS_SET`` until that configuration has been
removed.




Manager
-------

MGR_DOWN
________

All Ceph Manager daemons are currently down. The cluster should normally have
at least one running Manager (``ceph-mgr``) daemon. If no Manager daemon is
running, the cluster's ability to monitor itself will be compromised, parts of
the management API will become unavailable (for example, the dashboard will not
work, and most CLI commands that report metrics or runtime state will block).
However, the cluster will still be able to perform client I/O operations and
recover from failures.

The down Manager daemon(s) should be restarted as soon as possible to ensure
that the cluster can be monitored (for example, so that ``ceph -s`` information
is available and up to date, and so that metrics can be scraped by Prometheus).


MGR_MODULE_DEPENDENCY
_____________________

An enabled Manager module is failing its dependency check. This health check
typically comes with an explanatory message from the module about the problem.

For example, a module might report that a required package is not installed: in
this case, you should install the required package and restart your Manager
daemons.

This health check is applied only to enabled modules. If a module is not
enabled, you can see whether it is reporting dependency issues in the
``can_run`` and ``error_string`` fields of the output of
``ceph mgr module ls --format=json-pretty``.


MGR_MODULE_ERROR
________________

A Manager module has experienced an unexpected error. Typically, this means
that an unhandled exception was raised from the module's ``serve()`` function. The
human-readable description of the error might be obscurely worded if the
exception did not provide a useful description of itself.

This health check might indicate a bug: please open a Ceph bug report if you
think you have encountered a bug.

However, if you believe the error is transient, you may restart your Manager
daemon(s) or use ``ceph mgr fail`` on the active daemon in order to force
failover to another daemon.

**Module failed to initialize**

If the ``ceph health detail`` looks something like this, it means that some
modules took too long to initialize after a Manager failover, and are unable to process
commands:

.. code-block:: console

   HEALTH_ERR 4 mgr modules have failed
   [ERR] MGR_MODULE_ERROR: 14 mgr modules have failed
       Module 'rbd_support' has failed: Module failed to initialize.
       Module 'status' has failed: Module failed to initialize.
       Module 'telemetry' has failed: Module failed to initialize.
       Module 'volumes' has failed: Module failed to initialize.


You can also see these modules listed under ``pending_modules``
in the output of the following command:

.. prompt:: bash $

   ceph tell mgr mgr_status

To troubleshoot, you may run ``ceph mgr fail`` to reboot
module initialization.

Note that the health error may clear on its own since modules
will continue to initialize in the background.

If the modules are still failing to initialize, please file a bug
report under the `"mgr" project <https://tracker.ceph.com/projects/mgr>`_
for further assistance.

OSDs
----

OSD_DOWN
________

One or more OSDs are marked ``down``. The ``ceph-osd`` daemon(s) or their host(s)
may have crashed or been stopped, or peer OSDs might be unable to reach the OSD
over the public or private network.  Common causes include a stopped or crashed
daemon, a "down" host, or a network failure.

Verify that the host is healthy, the daemon is started, and the network is
functioning. If the daemon has crashed, the daemon log file
(``/var/log/ceph/ceph-osd.*``) may contain troubleshooting information.

OSD_<crush type>_DOWN
_____________________

(for example, ``OSD_HOST_DOWN``, ``OSD_ROOT_DOWN``)

All of the OSDs within a particular CRUSH subtree are marked ``down`` (for
example, all OSDs on a host).

OSD_ORPHAN
__________

An OSD is referenced in the CRUSH map hierarchy, but does not exist.

To remove the OSD from the CRUSH map hierarchy, run the following command:

.. prompt:: bash #

   ceph osd crush rm osd.<id>

OSD_OUT_OF_ORDER_FULL
_____________________

The utilization thresholds for ``nearfull``, ``backfillfull``, ``full``, and/or
``failsafe_full`` are not ascending. This can result in unexpected cluster
behavior. In particular, the following pattern is expected: ``nearfull`` <
``backfillfull``, ``backfillfull`` < ``full``, and ``full`` < ``failsafe_full``.

To adjust these utilization thresholds, run the following commands:

.. prompt:: bash #

   ceph osd set-nearfull-ratio <ratio>
   ceph osd set-backfillfull-ratio <ratio>
   ceph osd set-full-ratio <ratio>


OSD_FULL
________

One or more OSDs have exceeded the ``full`` threshold and are preventing the
cluster from servicing writes.

To check utilization by pool, run the following command:

.. prompt:: bash #

   ceph df

To see the currently defined ``full`` ratio, run the following command:

.. prompt:: bash #

   ceph osd dump | grep full_ratio

A short-term workaround to restore write availability is to raise the full
threshold by a small amount. To do so, run the following command:

.. prompt:: bash #

   ceph osd set-full-ratio <ratio>

For a detailed discussion on troubleshooting OSD free space issues, see
:ref:`troubleshooting OSD <no-free-drive-space>`.

Additional OSDs should be deployed within appropriate CRUSH failure domains
in order to increase capacity, and/or existing data should be deleted
in order to free up space in the cluster.  One subtle situation is that the
``rados bench`` tool may have been used to test one or more pools' performance,
and the resulting RADOS objects were not subsequently cleaned up.  You may
check for this by invoking ``rados ls`` against each pool and looking for
objects with names beginning with ``bench`` or other job names.  These may
then be manually but very, very carefully deleted in order to reclaim capacity.

OSD_BACKFILLFULL
________________

One or more OSDs have exceeded the ``backfillfull`` threshold or *would* exceed
it if the currently-mapped backfills were to finish, which will prevent data
from rebalancing to this OSD. This alert is an early warning that
rebalancing might be unable to complete and that the cluster is approaching
full.

To check utilization by pool, run the following command:

.. prompt:: bash #

   ceph df

For a detailed discussion on troubleshooting OSD free space issues, see the
:ref:`troubleshooting OSD <no-free-drive-space>`.

OSD_NEARFULL
____________

One or more OSDs have exceeded the ``nearfull`` threshold. This alert is an early
warning that the cluster is approaching full.

To check utilization by pool, run the following command:

.. prompt:: bash #

   ceph df

For a detailed discussion on troubleshooting OSD free space issues, see the
:ref:`troubleshooting OSD <no-free-drive-space>`.

OSDMAP_FLAGS
____________

One or more cluster flags of interest have been set. These flags include:

* ``full``: The cluster is flagged as full and cannot serve writes.
* ``pauserd``, ``pausewr``: There are paused reads or writes.
* ``noup``: OSDs are not allowed to start.
* ``nodown``: OSD failure reports are being ignored, which means that the
  monitors will not mark OSDs ``down``.
* ``noin``: OSDs that were previously marked ``out`` are not being marked
  back ``in`` when they start.
* ``noout``: ``down`` OSDs are not automatically being marked ``out`` after the
  configured interval.
* ``nobackfill``, ``norecover``, ``norebalance``: Recovery or data
  rebalancing is suspended.
* ``noscrub``, ``nodeep_scrub``: Scrubbing is disabled.
* ``notieragent``: Cache-tiering activity is suspended.

With the exception of ``full``, these flags can be set or cleared by running the
following commands:

.. prompt:: bash #

   ceph osd set <flag>
   ceph osd unset <flag>

More than one flag may be given in a single command, separated by spaces. This
is useful when preparing for maintenance, because the flags then take effect
together in one OSD map update rather than one per command:

.. prompt:: bash #

   ceph osd set noout nobackfill norebalance
   ceph osd unset noout nobackfill norebalance

If any of the named flags is not recognized, the command is rejected and none of
them are applied.

OSD_FLAGS
_________

One or more OSDs, CRUSH nodes, or CRUSH device classes have a flag of interest set.
These flags include:

* ``noup``: These OSDs are not allowed to start.
* ``nodown``: Failure reports for these OSDs will be ignored.
* ``noin``: If these OSDs were previously marked ``out`` automatically
  after a failure, they will not be marked ``in`` when they start.
* ``noout``: If these OSDs are ``down`` they will not automatically be marked
  ``out`` after the configured interval.

To set and clear these flags in batch, run the following commands:

.. prompt:: bash #

   ceph osd set-group <flags> <who>
   ceph osd unset-group <flags> <who>

For example:

.. prompt:: bash #

   ceph osd set-group noup,noout osd.0 osd.1
   ceph osd unset-group noup,noout osd.0 osd.1
   ceph osd set-group noup,noout host-foo
   ceph osd unset-group noup,noout host-foo
   ceph osd set-group noup,noout class-hdd
   ceph osd unset-group noup,noout class-hdd

OLD_CRUSH_TUNABLES
__________________

The CRUSH map is using very old settings and should be updated. The oldest set
of tunables that can be used (that is, the oldest client version that can
connect to the cluster) without raising this health check is determined by the
:confval:`mon_crush_min_required_version` config option. For more information, see
:ref:`crush-map-tunables`.

OLD_CRUSH_STRAW_CALC_VERSION
____________________________

The CRUSH map is using an older, non-optimal method of calculating intermediate
weight values for ``straw`` buckets.

The CRUSH map should be updated to use the newer method (that is:
``straw_calc_version=1``). For more information, see :ref:`crush-map-tunables`.

CACHE_POOL_NO_HIT_SET
_____________________

One or more cache pools are not configured with a *hit set* to track
utilization. This issue prevents the tiering agent from identifying cold
objects that are to be flushed and evicted from the cache.

To configure hit sets on the cache pool, run the following commands:

.. prompt:: bash #

   ceph osd pool set <poolname> hit_set_type <type>
   ceph osd pool set <poolname> hit_set_period <period-in-seconds>
   ceph osd pool set <poolname> hit_set_count <number-of-hitsets>
   ceph osd pool set <poolname> hit_set_fpp <target-false-positive-rate>

OSD_NO_SORTBITWISE
__________________

No pre-Luminous v12.y.z OSDs are running, but the ``sortbitwise`` flag has not
been set.

The ``sortbitwise`` flag must be set in order for OSDs running Luminous v12.y.z
or newer to start. To safely set the flag, run the following command:

.. prompt:: bash #

   ceph osd set sortbitwise

OSD_UPGRADE_FINISHED
____________________

All up OSDs are running a release newer than ``require_osd_release``,
which means the cluster is ready to advance the gate but the operator
has not yet done so.

Run the following command to clear the warning:

.. prompt:: bash #

   ceph osd require-osd-release <release>

See :ref:`OSD_UPGRADE_FINISHED` for full details.

OSD_UNREACHABLE
_______________

The registered v1/v2 public address or addresses of one or more OSD(s) is or
are out of the defined :confval:`public_network` subnet, which prevents these
unreachable OSDs from communicating with Ceph clients properly.

Even though these unreachable OSDs are in ``up`` state, RADOS clients
will hang till TCP timeout before erroring out due to this inconsistency.

POOL_FULL
_________

One or more pools have reached quota and no longer allow writes.

To see pool quotas and utilization, run the following command:

.. prompt:: bash #

   ceph df detail

For more details on the ``ceph df`` command,
see :ref:`rados-monitoring-pool-usage`.

If you opt to raise the pool quota, run the following commands:

.. prompt:: bash #

   ceph osd pool set-quota <poolname> max_objects <num-objects>
   ceph osd pool set-quota <poolname> max_bytes <num-bytes>

If not, delete some existing data to reduce utilization.

BLUEFS_SPILLOVER
________________

One or more OSDs that use the BlueStore back end have been allocated DB device
partitions (that is, storage space for metadata, normally on a faster device),
but because that space has been filled, metadata has "spilled over" onto the
slow device. This is not necessarily an error condition or even unexpected
behavior, but may result in degraded performance. If the administrator had
expected that all metadata would fit on the faster device, this alert indicates
that not enough space was provided.

To disable this alert on all OSDs, run the following command:

.. prompt:: bash #

   ceph config set osd bluestore_warn_on_bluefs_spillover false

Alternatively, to disable the alert on a specific OSD, run the following
command:

.. prompt:: bash #

   ceph config set osd.123 bluestore_warn_on_bluefs_spillover false

To secure more metadata space, you can destroy and reprovision the OSD in
question. This process involves data migration and recovery.

It might also be possible to expand the LVM logical volume that backs the DB
storage. If the underlying LV has been expanded, you must stop the OSD daemon
and inform BlueFS of the device-size change by running the following command:

.. prompt:: bash #

   ceph-bluestore-tool bluefs-bdev-expand --path /var/lib/ceph/osd/ceph-$ID

BLUEFS_AVAILABLE_SPACE
______________________

To see how much space is free for BlueFS, run the following command:

.. prompt:: bash #

   ceph daemon osd.123 bluestore bluefs device info

This will output up to three values: ``BDEV_DB free``, ``BDEV_SLOW free``, and
``bluestore max free``. ``BDEV_DB`` and ``BDEV_SLOW`` report the amount
of space that has been acquired by BlueFS and is now considered free. The value
``bluestore max free`` indicates the ability of BlueStore to relinquish
more space to BlueFS. It is normal for this value to differ from the amount of
BlueStore free space, because the BlueFS allocation unit is typically larger
than the BlueStore allocation unit. This means that only part of the BlueStore
free space will be available for BlueFS.

BLUEFS_LOW_SPACE
_________________

If BlueFS is running low on available free space and there is not much free
space available from BlueStore (in other words, ``bluestore max free`` has
a low value), consider reducing the BlueFS allocation unit size. To simulate
available space when the allocation unit is different, run the following
command:

.. prompt:: bash #

   ceph daemon osd.123 bluestore bluefs device info <alloc-unit-size>

BLUESTORE_FRAGMENTATION
_______________________

``BLUESTORE_FRAGMENTATION`` indicates that the free space that underlies
BlueStore has become fragmented. This is normal and unavoidable, but excessive
fragmentation causes slowdown. To inspect BlueStore fragmentation, run the
following command:

.. prompt:: bash #

   ceph daemon osd.123 bluestore allocator score block

The fragmentation score is given in a [0-1] range:

- [0.0 .. 0.4] tiny fragmentation
- [0.4 .. 0.7] small, acceptable fragmentation
- [0.7 .. 0.9] considerable, but safe fragmentation
- [0.9 .. 1.0] severe fragmentation, might impact BlueFS' ability to get space from BlueStore

To see a detailed report of free fragments, run the following command:

.. prompt:: bash #

   ceph daemon osd.123 bluestore allocator dump block

For OSD processes that are not currently running, fragmentation can be
inspected with :program:`ceph-bluestore-tool`. To see the fragmentation score, run the
following command:

.. prompt:: bash #

   ceph-bluestore-tool --path /var/lib/ceph/osd/ceph-123 --allocator block free-score

To dump detailed free chunks, run the following command:

.. prompt:: bash #

   ceph-bluestore-tool --path /var/lib/ceph/osd/ceph-123 --allocator block free-dump

BLUESTORE_LEGACY_STATFS
_______________________

One or more OSDs have BlueStore volumes that were created prior to the
Nautilus release. (In Nautilus, BlueStore tracks its internal usage
statistics on a granular, per-pool basis.)

If *all* OSDs are older than Nautilus, this means that the per-pool metrics are
simply unavailable. But if there is a mixture of pre-Nautilus and post-Nautilus
OSDs, the cluster usage statistics reported by ``ceph df`` will be inaccurate.

The old OSDs can be updated to use the new usage-tracking scheme by stopping
each OSD, running a repair operation, and then restarting the OSD. For example,
to update ``osd.123``, stop it (see :ref:`rados-operating-daemons`), run the
following command, and then start it again:

.. prompt:: bash #

   ceph-bluestore-tool repair --path /var/lib/ceph/osd/ceph-123

To disable this alert, run the following command:

.. prompt:: bash #

   ceph config set global bluestore_warn_on_legacy_statfs false

BLUESTORE_NO_PER_POOL_OMAP
__________________________

One or more OSDs have volumes that were created prior to the Octopus release.
(In Octopus and later releases, BlueStore tracks omap space utilization by
pool.)

If there are any BlueStore OSDs that do not have the new tracking enabled, the
cluster will report an approximate value for per-pool omap usage based on the
most recent deep scrub.

The OSDs can be updated to track by pool by stopping each OSD, running a repair
operation, and then restarting the OSD. For example, to update ``osd.123``, stop
it (see :ref:`rados-operating-daemons`), run the following command, and then
start it again:

.. prompt:: bash #

   ceph-bluestore-tool repair --path /var/lib/ceph/osd/ceph-123

To disable this alert, run the following command:

.. prompt:: bash #

   ceph config set global bluestore_warn_on_no_per_pool_omap false

BLUESTORE_NO_PER_PG_OMAP
__________________________

One or more OSDs have volumes that were created prior to Pacific. (In Pacific
and later releases BlueStore tracks omap space utilitzation by Placement Group
(PG).)

Per-PG omap allows faster PG removal when PGs migrate.

The older OSDs can be updated to track by PG by stopping each OSD, running a
repair operation, and then restarting the OSD. For example, to update
``osd.123``, stop it (see :ref:`rados-operating-daemons`), run the following
command, and then start it again:

.. prompt:: bash #

   ceph-bluestore-tool repair --path /var/lib/ceph/osd/ceph-123

To disable this alert, run the following command:

.. prompt:: bash #

   ceph config set global bluestore_warn_on_no_per_pg_omap false

BLUESTORE_NO_DB_SHARDING
________________________

One or more OSDs have a RocksDB database that does not use column family
sharding. OSDs created prior to the Pacific release store all of their
key-value data in a single RocksDB column family, whereas OSDs created in
Pacific or later releases shard the data across several column families,
which improves caching and compaction efficiency and reduces the disk space
that is temporarily required during compaction. See
:ref:`bluestore-rocksdb-sharding` for more information.

The OSDs can be updated to use sharding by stopping each OSD and resharding
its RocksDB database. For example, to reshard ``osd.123``, stop it (see
:ref:`rados-operating-daemons`), run the following command, and then start it
again:

.. prompt:: bash #

   ceph-bluestore-tool \
    --path /var/lib/ceph/osd/ceph-123 \
    --sharding="m(3) p(3,0-12) O(3,0-13)=block_cache={type=binned_lru} L P" \
    reshard

To disable this alert, run the following command:

.. prompt:: bash #

   ceph config set global bluestore_warn_on_no_db_sharding false


BLUESTORE_LEGACY_MIN_ALLOC_SIZE
_______________________________

One or more OSDs use a BlueStore allocation unit (``min_alloc_size``) that
differs from the one a newly deployed OSD would use on the same device.
This is typically the case for HDD-backed OSDs created prior to the Pacific
release, which used a 64 KiB allocation unit, whereas the current default is
4 KiB. OSDs that use a larger allocation unit than necessary suffer from
increased space usage ("space amplification") when storing small objects,
erasure-coded chunks, or compressed data. Conversely, OSDs with an
allocation unit smaller than the one currently configured — for example,
OSDs deployed before ``bluestore_use_optimal_io_size_for_min_alloc_size``
was enabled for coarse-IU devices — do not benefit from the intended
alignment.

The on-disk allocation unit of each OSD is compared against the value that
a newly created OSD would get on the same device with the current
configuration. Deliberate choices therefore do not raise this warning: an
explicitly configured ``bluestore_min_alloc_size`` or a value derived from
the device's optimal IO size when
``bluestore_use_optimal_io_size_for_min_alloc_size`` is enabled — for
example, to align with the coarse indirection unit (IU) of some QLC NVMe
devices — is considered intentional.

The allocation unit is set when the OSD is created and cannot be changed
afterwards. To align an OSD with the current configuration, redeploy (destroy
and re-create) it. Make sure that the cluster is healthy and has enough free
capacity before doing so, and redeploy only one OSD or failure domain at a
time. To display the allocation unit of each OSD, run the following command:

.. prompt:: bash #

   ceph osd metadata | jq '.[] | {id, bluestore_min_alloc_size}'

If a large allocation unit is used deliberately without the configuration
options described above, the alert can be disabled for specific OSDs or
device classes only, using a configuration mask:

.. prompt:: bash #

   ceph config set osd.123 bluestore_warn_on_legacy_min_alloc_size false
   ceph config set osd/class:hdd bluestore_warn_on_legacy_min_alloc_size false

To disable this alert entirely, run the following command:

.. prompt:: bash #

   ceph config set global bluestore_warn_on_legacy_min_alloc_size false

BLUESTORE_CACHE_EXCEEDS_MEMORY_TARGET
_____________________________________

One or more OSDs have BlueStore cache settings that do not fit in
:confval:`osd_memory_target`. BlueStore estimates that an OSD needs
:confval:`osd_memory_base` of memory in addition to its caches. This warning
is raised when that estimate plus the caches exceeds the OSD's
``osd_memory_target``:

- When :confval:`bluestore_cache_autotune` is enabled, which is the default,
  BlueStore shrinks the caches when TCMalloc is in use, to keep the OSD near
  ``osd_memory_target``, but never below :confval:`osd_memory_cache_min`.
  The warning is raised when ``osd_memory_cache_min`` plus
  ``osd_memory_base`` exceeds ``osd_memory_target``.
- When ``bluestore_cache_autotune`` is disabled, nothing shrinks the caches,
  and they fill up to a fixed size: :confval:`bluestore_cache_size` if it is
  set, otherwise :confval:`bluestore_cache_size_hdd` or
  :confval:`bluestore_cache_size_ssd`, depending on the OSD's primary
  device. With the default :confval:`bluestore_rocksdb_cfs`, RocksDB also
  keeps a separate block cache for onodes. Its
  ``bluestore_cache_kv_onode_ratio`` share of the cache size is part of that
  size, but any part of the onode block cache beyond that share is not. The
  warning is raised when that size, plus any such part of the onode block
  cache, plus ``osd_memory_base`` exceeds ``osd_memory_target``.
- When ``rocksdb_cache_type`` is not ``binned_lru``, the caches are not
  autotuned even with ``bluestore_cache_autotune`` enabled, and the warning
  is raised as when autotuning is disabled.

Such an OSD uses more memory than its ``osd_memory_target``. Cephadm budgets
a host's memory by each OSD's ``osd_memory_target`` (see :ref:`osd_autotune`),
and container deployments often derive ``osd_memory_target`` from the memory
limit, so the OSD can run its host short of memory or be killed for
exceeding its limit. This typically happens when ``osd_memory_target`` is
lowered, by hand or by cephadm, but the cache settings are not. For example,
an OSD with an ``osd_memory_target`` of 4 GiB, ``bluestore_cache_autotune``
disabled, and ``bluestore_cache_size_ssd`` set to 8 GiB was observed using
more than 11 GiB of memory.

The warning's detail names the values that each OSD uses and suggests fixes.
To see the values that an OSD uses and where each one comes from, run a
command of the following form:

.. prompt:: bash #

   ceph config show osd.123 | grep -E 'osd_memory|bluestore_cache|rocksdb_cache'

To resolve the warning, do one of the following: remove the settings that
override the defaults, lower ``osd_memory_cache_min`` or the cache size, or
raise ``osd_memory_target``. Enabling cache autotuning helps only if
``osd_memory_cache_min`` plus ``osd_memory_base`` fits in
``osd_memory_target``. For example, to return OSDs to autotuned caches with
the default minimum, run the following commands, using the ``WHO`` value
that ``ceph config dump`` shows for each option, such as ``osd``,
``osd/class:ssd``, or ``osd.123``:

.. prompt:: bash #

   ceph config rm osd bluestore_cache_autotune
   ceph config rm osd bluestore_cache_size_ssd
   ceph config rm osd osd_memory_cache_min

Changes to ``osd_memory_target``, ``osd_memory_base``, and
``osd_memory_cache_min`` take effect at once, and the warning clears without
a restart. Changes to ``bluestore_cache_autotune``, ``rocksdb_cache_type``,
``rocksdb_cache_size``, and the cache size options take effect when the OSD
restarts.

If the configuration is deliberate, for example on a host with memory to
spare, mute the warning instead:

.. prompt:: bash #

   ceph health mute BLUESTORE_CACHE_EXCEEDS_MEMORY_TARGET

BLUESTORE_DISK_SIZE_MISMATCH
____________________________

One or more BlueStore OSDs have an internal inconsistency between the size of
the physical device and the metadata that tracks its size. This inconsistency
can lead to the OSD(s) crashing in the future.

The OSDs that have this inconsistency should be destroyed and reprovisioned. Be
very careful to execute this procedure on only one OSD at a time, so as to
minimize the risk of losing any data. To execute this procedure, where ``$N``
is the OSD that has the inconsistency, run the following commands:

.. prompt:: bash #

   ceph osd out osd.$N
   while ! ceph osd safe-to-destroy osd.$N ; do sleep 1m ; done
   ceph osd destroy osd.$N
   ceph-volume lvm zap /path/to/device
   ceph-volume lvm create --osd-id $N --data /path/to/device

.. note::

   Wait for this recovery procedure to completely on one OSD before running it
   on the next.

BLUESTORE_NO_COMPRESSION
________________________

One or more OSDs is unable to load a BlueStore compression plugin.  This issue
might be caused by a broken installation, in which the ``ceph-osd`` binary does
not match the compression plugins. Or it might be caused by a recent upgrade in
which the ``ceph-osd`` daemon was not restarted.

To resolve this issue, verify that all of the packages on the host that is
running the affected OSD(s) are correctly installed and that the OSD daemon(s)
have been restarted. If the problem persists, check the OSD log for information
about the source of the problem.

BLUESTORE_SPURIOUS_READ_ERRORS
______________________________

One (or more) BlueStore OSDs detects read errors on the main device.
BlueStore has recovered from these errors by retrying disk reads. This alert
might indicate issues with underlying hardware, issues with the I/O subsystem,
or something similar. Such issues can cause permanent data
corruption. Root-cause investigations of such reports have generally
pointed at the underlying hardware or kernel I/O path rather than at
BlueStore itself. A telltale sign is a reported checksum of
``0x6706be76``, which is the checksum of an all-zero block: it
indicates that the read returned zeroes instead of the stored data.

This alert does not require an immediate response, but the affected host might
need additional attention: for example, upgrading the host to the latest
OS/kernel versions and implementing hardware-resource-utilization monitoring.

To disable this alert on all OSDs, run the following command:

.. prompt:: bash #

   ceph config set osd bluestore_warn_on_spurious_read_errors false

Or, to disable this alert on a specific OSD, run the following command:

.. prompt:: bash #

   ceph config set osd.123 bluestore_warn_on_spurious_read_errors false

BLOCK_DEVICE_STALLED_READ_ALERT
_______________________________

There are BlueStore log messages that reveal storage drive issues
that can cause performance degradation and potentially data unavailability or
loss. These may indicate a storage drive that is failing and should be
evaluated and possibly removed and replaced.

.. code-block:: console

   read stalled read 0x29f40370000~100000 (buffered) since 63410177.290546s, timeout is 5.000000s

However, this is difficult to spot because there is no discernible warning (a
health warning or info in ``ceph health detail`` for example). Other
BlueStore log messages that point at a failing or overloaded drive
include ``log_latency`` and ``log_latency_fn`` entries reporting slow
operations with latencies of several seconds.

Also because there can be false positive ``stalled read`` instances, a mechanism
has been added to increase accuracy. If in the last :confval:`bdev_stalled_read_warn_lifetime`
seconds the number of ``stalled read`` events is found to be greater than or equal to
:confval:`bdev_stalled_read_warn_threshold` for a given BlueStore block device, this
warning will be reported in ``ceph health detail``. The warning state will be
removed when the condition clears.

The defaults for :confval:`bdev_stalled_read_warn_lifetime`
and :confval:`bdev_stalled_read_warn_threshold` may be overridden globally or for
specific OSDs.

To change this, run the following command:

.. prompt:: bash #

   ceph config set global bdev_stalled_read_warn_lifetime 10
   ceph config set global bdev_stalled_read_warn_threshold 5

This may be done for specific OSDs or a given mask. For example,
to apply only to SSD OSDs:

.. prompt:: bash #

   ceph config set osd.123 bdev_stalled_read_warn_lifetime 10
   ceph config set osd.123 bdev_stalled_read_warn_threshold 5
   ceph config set class:ssd bdev_stalled_read_warn_lifetime 10
   ceph config set class:ssd bdev_stalled_read_warn_threshold 5

WAL_DEVICE_STALLED_READ_ALERT
_____________________________

The warning state ``WAL_DEVICE_STALLED_READ_ALERT`` is raised to indicate
``stalled read`` instances on a given BlueStore OSD's ``WAL_DEVICE``.  This
warning can be configured via the :confval:`bdev_stalled_read_warn_lifetime`
and :confval:`bdev_stalled_read_warn_threshold` options with commands similar
to those described in the ``BLOCK_DEVICE_STALLED_READ_ALERT`` warning section.

DB_DEVICE_STALLED_READ_ALERT
____________________________

The warning state ``DB_DEVICE_STALLED_READ_ALERT`` is raised to indicate
``stalled read`` instances on a given BlueStore OSD's ``DB_DEVICE``.  This
warning can be configured via the :confval:`bdev_stalled_read_warn_lifetime`
and :confval:`bdev_stalled_read_warn_threshold` options with commands similar
to those described in the ``BLOCK_DEVICE_STALLED_READ_ALERT`` warning section.

BLUESTORE_SLOW_OP_ALERT
_______________________

There are BlueStore log messages that reveal storage drive issues that can lead
to performance degradation and data unavailability or loss. These indicate
that the storage drive may be failing and should be investigated and
potentially replaced.

.. code-block:: console

   log_latency_fn slow operation observed for _txc_committed_kv, latency = 12.028621219s, txc = 0x55a107c30f00
   log_latency_fn slow operation observed for upper_bound, latency = 6.25955s
   log_latency slow operation observed for submit_transaction..

This may also be reflected by the ``BLUESTORE_SLOW_OP_ALERT`` cluster health flag.

As there can be false positive ``slow ops`` instances, a mechanism has
been added for more reliability. If in the last :confval:`bluestore_slow_ops_warn_lifetime`
seconds the number of ``slow ops`` indications are found greater than or equal to
:confval:`bluestore_slow_ops_warn_threshold` for a given BlueStore OSD, this
warning will be reported in ``ceph health detail``. The warning state is
cleared when the condition clears.

The defaults for :confval:`bluestore_slow_ops_warn_lifetime` and
:confval:`bluestore_slow_ops_warn_threshold` may be overidden globally or for
specific OSDs.

To change this, run a command of the following form:

.. prompt:: bash #

   ceph config set global bluestore_slow_ops_warn_lifetime 300
   ceph config set global bluestore_slow_ops_warn_threshold 5

this may be done for specific OSDs or a given mask, for example:

.. prompt:: bash #

   ceph config set osd.123 bluestore_slow_ops_warn_lifetime 300
   ceph config set osd.123 bluestore_slow_ops_warn_threshold 5
   ceph config set class:ssd bluestore_slow_ops_warn_lifetime 300
   ceph config set class:ssd bluestore_slow_ops_warn_threshold 5

Device Health
-------------

DEVICE_HEALTH
_____________

One or more OSD devices are expected to fail soon, where the warning threshold
is determined by the :confval:`mgr/devicehealth/warn_threshold` config option.

Because this alert applies only to OSDs that are currently marked ``in``, the
appropriate response to this expected failure is (1) to mark the OSD ``out`` so
that data is migrated off of the OSD, and then (2) to remove the hardware from
the system. Note that this marking ``out`` is normally done automatically if
:confval:`mgr/devicehealth/self_heal` is enabled (as determined by
:confval:`mgr/devicehealth/mark_out_threshold`). If an OSD device is compromised but
the OSD(s) on that device are still ``up``, recovery can be degraded. In such
cases it may be advantageous to forcibly stop the OSD daemon(s) in question so
that recovery can proceed from surviving healthly OSDs.  This must be
done with extreme care and attention to failure domains so that data availability
is not compromised.

To check device health, run a command of the following form:

.. prompt:: bash #

   ceph device info <device-id>

Device life expectancy is set either by a prediction model that the Ceph Manager
runs or by an external tool that runs a command the following form:

.. prompt:: bash #

   ceph device set-life-expectancy <device-id> <from> [<to>]

You can change the stored life expectancy manually, but such a change usually
doesn't accomplish anything. The reason for this is that whichever tool
originally set the stored life expectancy will probably undo your change by
setting it again, and a change to the stored value does not affect the actual
health of the hardware device.

DEVICE_HEALTH_IN_USE
____________________

One or more devices (that is, OSDs) are expected to fail soon and have been
marked ``out`` of the cluster (as controlled by
:confval:`mgr/devicehealth/mark_out_threshold`), but they are still participating in
one or more Placement Groups. This might be because the OSD(s) were marked
``out`` only recently and data is still migrating, or because data cannot be
migrated off of the OSD(s) for some reason (for example, the cluster is nearly
full, or the CRUSH hierarchy is structured so that there isn't another suitable
OSD to migrate the data to).

This message can be silenced by disabling self-heal behavior (that is, setting
:confval:`mgr/devicehealth/self_heal` to ``false``), by adjusting
:confval:`mgr/devicehealth/mark_out_threshold`, or by addressing whichever condition
is preventing data from being migrated off of the ailing OSD(s).

.. _rados_health_checks_device_health_toomany:

DEVICE_HEALTH_TOOMANY
_____________________

Too many devices (that is, OSDs) are expected to fail soon, and because
:confval:`mgr/devicehealth/self_heal` behavior is enabled, marking ``out`` all of the
ailing OSDs would exceed the cluster's :confval:`mon_osd_min_in_ratio` ratio. This
ratio prevents a cascade of too many OSDs from being automatically marked
``out``.

You should promptly add new OSDs to the cluster to prevent data loss, or
incrementally replace the failing OSDs.

Alternatively, you can silence this health check by adjusting options including
:confval:`mon_osd_min_in_ratio` or :confval:`mgr/devicehealth/mark_out_threshold`. Be
warned, however, that this will increase the likelihood of unrecoverable data
loss.


Data Health (Pools & Placement Groups)
--------------------------------------

PG_AVAILABILITY
_______________

Data availability is reduced. In other words, the cluster is unable to service
potential read or write requests for at least some data in the cluster. More
precisely, one or more Placement Groups (PGs) are in a state that does not
allow I/O requests to be serviced. Any of the following PG states are
problematic if they do not clear quickly: ``peering``, ``stale``, ``incomplete``, and
the lack of ``active``.

For detailed information about which PGs are affected, run the following
command:

.. prompt:: bash #

   ceph health detail

In most cases, the root cause of this issue is that one or more OSDs are
currently ``down``: see `OSD_DOWN`_ above.

To see the state of a specific problematic PG, run a command of the following form:

.. prompt:: bash #

   ceph tell <pgid> query

PG_DEGRADED
___________

Data redundancy is reduced for some data: in other words, the cluster does not
have the desired number of replicas for all data (in the case of replicated
pools) or erasure code fragments (in the case of erasure-coded pools). More
precisely, one or more Placement Groups (PGs):

* have the ``degraded`` or ``undersized`` flag set, which means that there are not
  enough instances of that PG in the cluster; or
* have not had the ``clean`` state set for a long time.

For detailed information about which PGs are affected, run the following
command:

.. prompt:: bash #

   ceph health detail

In most cases, the root cause of this issue is that one or more OSDs are
currently ``down``: see `OSD_DOWN`_ above.

To see the state of a specific problematic PG, run a command of the following form:

.. prompt:: bash #

   ceph tell <pgid> query


PG_RECOVERY_FULL
________________

Data redundancy might be reduced or even put at risk for some data due to a
lack of free space in the cluster. More precisely, one or more Placement Groups
have the ``recovery_toofull`` flag set, which means that the cluster is unable to
migrate or recover data because one or more OSDs are above the ``full``
threshold.

For steps to resolve this condition, see `OSD_FULL`_ above.

PG_BACKFILL_FULL
________________

Data redundancy might be reduced or even put at risk for some data due to a
lack of free space in the cluster. More precisely, one or more Placement Groups
have the ``backfill_toofull`` flag set, which means that the cluster is unable to
migrate or recover data because one or more OSDs are above the ``backfillfull``
threshold.

For steps to resolve this condition, see `OSD_BACKFILLFULL`_ above.

PG_DAMAGED
__________

Data scrubbing has discovered problems with data consistency in the cluster.
More precisely, one or more Placement Groups either (1) have the ``inconsistent``
or ``snaptrim_error`` flag set, which indicates that an earlier data scrub
operation found a problem, or (2) have the ``repair`` flag set, which means that
a repair for such an inconsistency is currently in progress.

For more information, see :ref:`rados_operations_monitoring_osd_pg`.

OSD_SCRUB_ERRORS
________________

Recent OSD scrubs have discovered inconsistencies. This alert is generally
paired with `PG_DAMAGED`_ (see above).

For more information, see :ref:`rados_operations_monitoring_osd_pg`.

OSD_TOO_MANY_REPAIRS
____________________

The count of read repairs has exceeded the config value threshold
:confval:`mon_osd_warn_num_repaired`. Because scrub handles errors
only for data at rest, and because any read error that occurs when another
replica is available is repaired immediately so that the client can get
the object data, there might exist failing disks that are not registering any
scrub errors. This repair count is maintained as a way of identifying any such
failing disks.

In order to allow clearing of the warning, a new command
``ceph tell osd.# clear_shards_repaired [count]`` has been added.
By default it will set the repair count to 0. A ``count`` value can be passed
to the command. Thus, the administrator has the option to re-enable the warning
by passing the value of :confval:`mon_osd_warn_num_repaired` (or above) to the command.
An alternative to using ``clear_shards_repaired`` is to :ref:`mute <rados-monitoring-muting-health-checks>` the
``OSD_TOO_MANY_REPAIRS`` alert with ``ceph health mute``.

.. confval:: mon_osd_warn_num_repaired

LARGE_OMAP_OBJECTS
__________________

One or more pools contain large omap objects, as determined by
:confval:`osd_deep_scrub_large_omap_object_key_threshold` (the threshold for the
number of keys to determine what is considered a large omap object) or
:confval:`osd_deep_scrub_large_omap_object_value_sum_threshold` (the threshold for the
summed size in bytes of all key values to determine what is considered a large
omap object) or both. To find more information on object name, key count, and
size in bytes, search the cluster log for ``Large omap object found``. This issue
can be caused by RGW bucket index objects that do not have automatic resharding
enabled. For more information on resharding, see :ref:`RGW Dynamic Bucket Index
Resharding <rgw_dynamic_bucket_index_resharding>`.

The pool that holds the object usually shows what it is:

- In an RGW log pool, such as ``default.rgw.log``, the object is usually a log
  that has not been trimmed:

  - Usage logs (``usage.<n>``) grow until they are trimmed: see
    :ref:`rgw-trim-usage`.
  - In multisite deployments, RGW trims the metadata log (``meta.log.*``), the
    data log, and bucket index logs every
    :confval:`rgw_sync_log_trim_interval` unless that is set to 0, but it never
    trims the sync error log (``sync.error-log.<n>``) on its own. See
    :ref:`rgw-multisite-check-the-logs`, and the ``trim`` commands in
    :ref:`man-radosgw-admin`.

- In an RGW bucket index pool, such as ``default.rgw.buckets.index``, the
  object is a bucket index shard, which holds an entry for each object in its
  part of the bucket:

  - A bucket that has outgrown its shards needs resharding, as described
    above.
  - In multisite deployments, the shard also holds the bucket index log
    (bilog), which RGW trims as the other zones sync it, so the bilog keeps
    growing while sync is stalled or broken. To trim a bilog by hand, check
    that sync has caught up, then run ``radosgw-admin bilog trim`` as described
    in :ref:`man-radosgw-admin`. Beginning with the Vampire release, new
    buckets keep their bilog in a FIFO in the log pool instead, and existing
    buckets move it there when they are next resharded.

- In a CephFS metadata pool, the object is usually a directory fragment. See
  :ref:`cephfs-large-omap-objects`.

Changing the pool's ``pg_num`` does not prevent large omap objects: an object
and all of its omap are stored in a single placement group, so splitting or
merging placement groups moves the object without making it smaller. After a
split or merge, the warning can remain until the placement group that holds
the object is deep scrubbed again.

To adjust the thresholds mentioned above, run a command of following form:

.. prompt:: bash #

   ceph config set osd osd_deep_scrub_large_omap_object_key_threshold <keys>
   ceph config set osd osd_deep_scrub_large_omap_object_value_sum_threshold <bytes>

.. confval:: osd_deep_scrub_large_omap_object_key_threshold

CACHE_POOL_NEAR_FULL
____________________

A cache-tier pool is nearly full, as determined by the ``target_max_bytes`` and
``target_max_objects`` properties of the cache pool. When the pool reaches the
target threshold, write requests to the pool might block while data is flushed
and evicted from the cache. This state normally leads to very high latencies
and poor performance.

To adjust the cache pool's target size, run a command of the following form:

.. prompt:: bash #

   ceph osd pool set <cache-pool-name> target_max_bytes <bytes>
   ceph osd pool set <cache-pool-name> target_max_objects <objects>

There might be other reasons that normal cache flush and evict activity are
throttled: for example, reduced availability of the base tier, reduced
performance of the base tier, or overall cluster load.

TOO_FEW_PGS
___________

The number of Placement Groups (PGs) that are in use in the cluster is below
the configurable threshold of :confval:`mon_pg_warn_min_per_osd` PGs per OSD. This can
lead to suboptimal distribution and suboptimal balance of data across the OSDs
in the cluster, and a reduction of overall performance.

If data pools have not yet been created, this condition is expected.

To address this issue, you can increase the PG count for existing pools or
create new pools. For more information, see
:ref:`choosing-number-of-placement-groups`.

POOL_PG_NUM_NOT_POWER_OF_TWO
____________________________

One or more pools have a ``pg_num`` value that is not a power of two. Although
this is not fatal, it does lead to a less balanced distribution of
data because some placement groups will comprise much more data than others.

This is easily corrected by setting the ``pg_num`` value for the affected
pool(s) to a nearby power of two. Enable the PG Autoscaler or run a command of the following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_num <value>

To disable this health check, run the following command:

.. prompt:: bash #

   ceph config set global mon_warn_on_pool_pg_num_not_power_of_two false

Note that disabling this health check is not recommended.


POOL_TOO_FEW_PGS
________________

One or more pools should probably have more Placement Groups (PGs), given the
amount of data that is currently stored in the pool. This issue can lead to
suboptimal distribution and suboptimal balance of data across the OSDs in the
cluster, and a reduction of overall performance. This alert is raised only if
the ``pg_autoscale_mode`` property on the pool is set to ``warn``.

To disable the alert, entirely disable auto-scaling of PGs for the pool by
running the following command:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_autoscale_mode off

To allow the cluster to automatically adjust the number of PGs for the pool,
run a command of following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_autoscale_mode on

Alternatively, to manually set the number of PGs for the pool to the
recommended amount, run a command of the following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_num <new-pg-num>

For more information, see :ref:`choosing-number-of-placement-groups` and
:ref:`pg-autoscaler`.

TOO_MANY_PGS
____________

The number of Placement Groups (PGs) in use in the cluster is above the
configurable threshold of :confval:`mon_max_pg_per_osd` PGs per OSD. If this threshold
is exceeded, the cluster will not allow new pools to be created, pool ``pg_num``
to be increased, or pool replication to be increased (any of which, if allowed,
would lead to more PGs in the cluster). A large number of PGs can lead to
higher memory utilization for OSD daemons, slower peering after cluster state
changes (for example, OSD restarts, additions, or removals), and higher load on
the Manager and Monitor daemons.

The simplest way to mitigate the problem is to increase the number of OSDs in
the cluster by adding more hardware. Note that, because the OSD count that is
used for the purposes of this health check is the number of ``in`` OSDs,
marking ``out`` OSDs ``in`` (if there are any ``out`` OSDs available) can also
help. To do so, run a command of the following form:

.. prompt:: bash #

   ceph osd in <osd id(s)>

For more information, see :ref:`choosing-number-of-placement-groups`.

POOL_TOO_MANY_PGS
_________________

One or more pools should probably have fewer Placement Groups (PGs), given the
amount of data that is currently stored in the pool. This issue can lead to
higher memory utilization for OSD daemons, slower peering after cluster state
changes (for example, OSD restarts, additions, or removals), and higher load on
the Manager and Monitor daemons. This alert is raised only if the
``pg_autoscale_mode`` property on the pool is set to ``warn``.

To disable the alert, entirely disable auto-scaling of PGs for the pool by
running the following command:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_autoscale_mode off

To allow the cluster to automatically adjust the number of PGs for the pool,
run a command of the following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_autoscale_mode on

Alternatively, to manually set the number of PGs for the pool to the
recommended amount, run a command of the following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> pg_num <new-pg-num>

For more information, see :ref:`choosing-number-of-placement-groups` and
:ref:`pg-autoscaler`.


POOL_TARGET_SIZE_BYTES_OVERCOMMITTED
____________________________________

One or more pools does have a ``target_size_bytes`` property that is set in
order to estimate the expected size of the pool, but the value or values of
this property are greater than the total available storage (either by
themselves or in combination with other pools).

This alert is usually an indication that the ``target_size_bytes`` value for
the pool is too large and should be reduced or set to zero. To reduce the
``target_size_bytes`` value or set it to zero, run the following command:

.. prompt:: bash #

   ceph osd pool set <pool-name> target_size_bytes 0

The above command sets the value of ``target_size_bytes`` to zero. To set the
value of ``target_size_bytes`` to a non-zero value, replace the ``0`` with that
non-zero value.

For more information, see :ref:`specifying_pool_target_size`.

POOL_HAS_TARGET_SIZE_BYTES_AND_RATIO
____________________________________

One or more pools have both ``target_size_bytes`` and ``target_size_ratio`` set
in order to estimate the expected size of the pool. Only one of these
properties should be non-zero. If both are set to a non-zero value, then
``target_size_ratio`` takes precedence and ``target_size_bytes`` is ignored.

To reset ``target_size_bytes`` to zero, run a command of the following form:

.. prompt:: bash #

   ceph osd pool set <pool-name> target_size_bytes 0

For more information, see :ref:`specifying_pool_target_size`.

TOO_FEW_OSDS
____________

The number of OSDs in the cluster is below the size of a new pool,
:confval:`osd_pool_default_num_zones` times :confval:`osd_pool_default_size`,
which counts the replicas in each zone.
This means that some or all data may not be able to
satisfy the data protection policy specified in CRUSH rules and pool settings.

.. _pool-default-config-override:

POOL_DEFAULT_CONFIG_OVERRIDE
____________________________

A pool creation default has a value in the ``global`` section of the
central config store, as ``ceph osd pool default set`` writes it, but one or
more Monitors override it. ``ceph osd pool create`` runs on the Monitors,
so it does not use the global value. A setting that is more specific than the
``global`` section overrides it: one in a ``mon`` or ``mon.<id>`` section of
the central config store, a masked one such as ``global/host:<host>``, or one
in a Monitor's local configuration file, environment, command line or runtime
settings. A setting in the central config store raises the warning even when
its value is the same as the global value; a Monitor's local setting raises it
only when its value differs.

``ceph health detail`` names each option and where it is set, for example:

.. code-block:: none

   [WRN] POOL_DEFAULT_CONFIG_OVERRIDE: mon a has pool creation defaults that override their global values
       osd_pool_default_size is set in section mon of the configuration database

To resolve the warning, remove the override and then set the default with
``ceph osd pool default set``, which checks the value and writes it to the
``global`` section:

#. Find where the override is set. ``ceph health detail`` names the option and
   the section or Monitor. ``ceph osd pool default get`` shows the value that
   the Monitor serving the command uses and where it comes from.

#. Remove the override where it is set:

   * In a section of the central config store (``mon``, ``mon.<id>`` or a
     masked section such as ``global/host:<host>``), remove it from that
     section:

     .. prompt:: bash $

        ceph config rm mon osd_pool_default_size

   * In a Monitor's local configuration file, remove the option from the
     ``ceph.conf`` on that Monitor's host and restart the Monitor.
   * On a Monitor's command line or in its environment (for example
     ``CEPH_ARGS``), remove it there and restart the Monitor.
   * As a runtime setting made with ``ceph tell mon.<id> config set``, unset
     it:

     .. prompt:: bash $

        ceph tell mon.<id> config unset osd_pool_default_size

#. Set the default that you want with ``ceph osd pool default set``, for
   example:

   .. prompt:: bash $

      ceph osd pool default set --replica 3

#. Check that every default now comes from the ``global`` section, or is the
   built-in default:

   .. prompt:: bash $

      ceph osd pool default get

The warning clears once every Monitor uses the global values.

SMALLER_PGP_NUM
_______________

One or more pools have a ``pgp_num`` value less than ``pg_num``. This alert is
normally an indication that the Placement Group (PG) count was increased
without any increase in the placement behavior.

This disparity is sometimes brought about deliberately, in order to separate
out the `split` step when the PG count is adjusted from the data migration that
is needed when ``pgp_num`` is changed.

This issue is normally resolved by setting ``pgp_num`` to match ``pg_num``, so
as to trigger the data migration, by running a command of the following form:

.. prompt:: bash #

   ceph osd pool set <pool> pgp_num <pg-num-value>

MANY_OBJECTS_PER_PG
___________________

One or more pools have an average number of objects per Placement Group (PG)
that is significantly higher than the overall cluster average. The specific
threshold is determined by the :confval:`mon_pg_warn_max_object_skew` configuration
value.

This alert is usually an indication that the pool(s) that contain most of the
data in the cluster have too few PGs, or that other pools that contain less
data have too many PGs. See `TOO_MANY_PGS`_ above.

To silence the health check, raise the threshold by adjusting the
:confval:`mon_pg_warn_max_object_skew` config option on the managers.

The health check is silenced for a specific pool only if
``pg_autoscale_mode`` is set to ``on``.

POOL_APP_NOT_ENABLED
____________________

A pool exists but the pool has not been tagged for use by a particular
application.

To resolve this issue, tag the pool for use by an application. For
example, if the pool is used by RBD, run a command of the following form:

.. prompt:: bash #

   rbd pool init <poolname>

Alternatively, if the pool is being used by a custom application (here 'foo'),
you can label the pool by running the following low-level command:

.. prompt:: bash #

   ceph osd pool application enable foo

For more information, see :ref:`associate-pool-to-application`.

POOL_FULL
_________

One or more pools have reached (or are very close to reaching) their quota. The
threshold to raise this health check is determined by the
:confval:`mon_pool_quota_crit_threshold` configuration option.

Pool quotas can be adjusted up or down (or removed) by running commands of the following
forms:

.. prompt:: bash #

   ceph osd pool set-quota <pool> max_bytes <bytes>
   ceph osd pool set-quota <pool> max_objects <objects>

To disable a quota, set the quota value to ``0``.

POOL_NEAR_FULL
______________

One or more pools are approaching a configured fullness threshold.

One of the several thresholds that can raise this health check is determined by
the :confval:`mon_pool_quota_warn_threshold` configuration option.

Pool quotas can be adjusted up or down (or removed) by running commands of the following
forms:

.. prompt:: bash #

   ceph osd pool set-quota <pool> max_bytes <bytes>
   ceph osd pool set-quota <pool> max_objects <objects>

To disable a quota, set the quota value to ``0``.

Other thresholds that can raise the two health checks above are
:confval:`mon_osd_nearfull_ratio` and :confval:`mon_osd_full_ratio`. For details and
resolution, see :ref:`storage-capacity` and :ref:`no-free-drive-space`.

POOL_MIGRATION
______________

One or more pools are being migrated to a new pool. The message reports how
many objects have been migrated so far and how many pools and placement groups
are taking part. The warning clears when every migration has finished. No
action is needed unless a migration has stopped making progress, in which
case look for placement groups in the ``migration_toofull``,
``migration_unfound`` or ``migration_error`` states. See :ref:`migratepool`.

OBJECT_MISPLACED
________________

One or more objects in the cluster are not stored on the node that CRUSH
prefers that they be stored on. This alert is an indication that data migration
due to a recent cluster change has not yet completed.

Misplaced data is not a dangerous condition in and of itself; data consistency
is never at risk, and old copies of objects will not be removed until the
desired number of new copies (in the desired locations) has been created.

OBJECT_UNFOUND
______________

One or more objects in the cluster cannot be found. More precisely, the OSDs
know that a new or updated copy of an object should exist, but no such copy has
been found on OSDs that are currently online.

Read or write requests to unfound objects will block.

Ideally, a ``down`` OSD that has a more recent copy of the unfound object can be
brought back online. To identify candidate OSDs, check the peering state of the
PG(s) responsible for the unfound object. To see the peering state, run a command
of the following form:

.. prompt:: bash #

   ceph tell <pgid> query

On the other hand, if the latest copy of the object is not available, the
cluster can be told to roll back to a previous version of the object. For more
information, see :ref:`failures-osd-unfound`.

SLOW_OPS
________

One or more OSD requests or monitor requests are taking a long time to process.
This alert might be an indication of extreme load, a slow storage device, or a
software bug.

To query the request queue for the daemon that is causing the slowdown, run the
following command from the daemon's host:

.. prompt:: bash #

   ceph daemon osd.<id> ops

To see a summary of the slowest recent requests, run a command of the following form:

.. prompt:: bash #

   ceph daemon osd.<id> dump_historic_ops

To see the location of a specific OSD, run a command of the following form:

.. prompt:: bash #

   ceph osd find osd.<id>

PG_NOT_SCRUBBED
_______________

One or more Placement Groups (PGs) have not been scrubbed recently. PGs are
normally scrubbed within an interval determined by
:confval:`osd_scrub_max_interval` globally. This interval can be overridden on
per-pool basis by changing the value of the variable
:confval:`scrub_max_interval`. This health check is raised if a certain
percentage (determined by :confval:`mon_warn_pg_not_scrubbed_ratio`) of the interval
has elapsed after the time the scrub was scheduled and no scrub has been
performed.

PGs are scrubbed only if they are flagged as ``clean`` (which means that
they are to be cleaned, and not that they have been examined and found to be
clean). Misplaced or degraded PGs will not be flagged as ``clean`` (see
`PG_AVAILABILITY`_ and `PG_DEGRADED`_ above).

To manually initiate a scrub of a clean PG, run a command of the following form:

.. prompt:: bash #

   ceph pg scrub <pgid>

PG_NOT_DEEP_SCRUBBED
____________________

One or more Placement Groups (PGs) have not been deep scrubbed recently. PGs
are normally scrubbed every :confval:`osd_deep_scrub_interval` seconds at most.
This health check is raised if a certain percentage (determined by
:confval:`mon_warn_pg_not_deep_scrubbed_ratio`) of the interval has elapsed
after the time the scrub was scheduled and no scrub has been performed.

PGs will receive a deep scrub only if they are flagged as ``clean`` (which
means that they are to be cleaned, and not that they have been examined and
found to be clean). Misplaced or degraded PGs might not be flagged as ``clean``
(see `PG_AVAILABILITY`_ and `PG_DEGRADED`_ above).

This document offers two methods of setting the value of
:confval:`osd_deep_scrub_interval`. The first method listed here changes the
value of :confval:`osd_deep_scrub_interval` globally. The second method listed
here changes the value of :confval:`osd_deep_scrub_interval` for OSDs and for
the Manager daemon.

First Method
~~~~~~~~~~~~

To manually initiate a deep scrub of a clean PG, run a command of the following form:

.. prompt:: bash #

   ceph pg deep-scrub <pgid>

Under certain conditions, the warning ``pgs not deep-scrubbed in time``
appears. This might be because the cluster contains many large PGs, which take
longer to deep-scrub. To remedy this situation, you must change the value of
:confval:`osd_deep_scrub_interval` globally.

#. Confirm that ``ceph health detail`` returns a ``pgs not deep-scrubbed in
   time`` warning:

   .. prompt:: bash #

      ceph health detail

   .. code-block:: console

      HEALTH_WARN 1161 pgs not deep-scrubbed in time
      [WRN] PG_NOT_DEEP_SCRUBBED: 1161 pgs not deep-scrubbed in time
      pg 86.fff not deep-scrubbed since 2024-08-21T02:35:25.733187+0000

#. Change :confval:`osd_deep_scrub_interval` globally:

   .. prompt:: bash #

      ceph config set global osd_deep_scrub_interval 1209600

The above procedure was developed by Eugen Block in September of 2024.

See `Eugen Block's blog post <https://heiterbiswolkig.blogs.nde.ag/2024/09/06/pgs-not-deep-scrubbed-in-time/>`_ for much more detail.

This warning can appear even though every PG has been deep scrubbed
within the configured interval. That happens when
:confval:`osd_deep_scrub_interval` has been customized only for OSDs:
the Monitors and Managers that raise the warning still evaluate it
against the default interval, which the procedure above corrects.

Second Method
~~~~~~~~~~~~~

To manually initiate a deep scrub of a clean PG, run a command of the following form:

.. prompt:: bash #

   ceph pg deep-scrub <pgid>

Under certain conditions, the warning ``pgs not deep-scrubbed in time``
appears. This might be because the cluster contains many large PGs, which take
longer to deep-scrub. To remedy this situation, you must change the value of
:confval:`osd_deep_scrub_interval` for OSDs and for the Manager daemon.

#. Confirm that ``ceph health detail`` returns a ``pgs not deep-scrubbed in
   time`` warning:

   .. prompt:: bash #

      ceph health detail

   .. code-block:: console

      HEALTH_WARN 1161 pgs not deep-scrubbed in time
      [WRN] PG_NOT_DEEP_SCRUBBED: 1161 pgs not deep-scrubbed in time
      pg 86.fff not deep-scrubbed since 2024-08-21T02:35:25.733187+0000

#. Change the :confval:`osd_deep_scrub_interval` for OSDs:

   .. prompt:: bash #

      ceph config set osd osd_deep_scrub_interval 1209600

#. Change the :confval:`osd_deep_scrub_interval` for Managers:

   .. prompt:: bash #

      ceph config set mgr osd_deep_scrub_interval 1209600

The above procedure was developed by Eugen Block in September of 2024.

See `Eugen Block's blog post <https://heiterbiswolkig.blogs.nde.ag/2024/09/06/pgs-not-deep-scrubbed-in-time/>`_ for much more detail.

This warning can appear even though every PG has been deep scrubbed
within the configured interval. That happens when
:confval:`osd_deep_scrub_interval` has been customized only for OSDs:
the Monitors and Managers that raise the warning still evaluate it
against the default interval, which the procedure above corrects.



PG_SLOW_SNAP_TRIMMING
_____________________

The snapshot trim queue for one or more PGs has exceeded the configured warning
threshold. This alert indicates either that an extremely large number of
snapshots was recently deleted, or that OSDs are unable to trim snapshots
quickly enough to keep up with the rate of new snapshot deletions.

The warning threshold is determined by the :confval:`mon_osd_snap_trim_queue_warn_on`
option (default: ``32768``).

This alert might be raised if OSDs are under excessive load and unable to keep
up with their background work, or if the OSDs' internal metadata database is
heavily fragmented and unable to perform. The alert might also indicate some
other performance issue with the OSDs.

The exact size of the snapshot trim queue is reported by the ``snaptrimq_len``
field of ``ceph pg ls -f json-detail``.

Stretch Mode
------------

INCORRECT_NUM_BUCKETS_STRETCH_MODE
__________________________________

Stretch mode currently supports only two dividing CRUSH buckets with OSDs. This warning
suggests that the number of dividing buckets is not equal to two after stretch
mode is enabled. You can expect unpredictable failures and Monitor assertions
until the condition is fixed.

We encourage you to fix this by removing additional dividing CRUSH buckets or by increasing the
number of dividing buckets to two. For more information, see :ref:`stretch_mode`.

STRETCH_MODE_BUCKET_WEIGHT_IMBALANCE
____________________________________

The two dividing buckets must have weights within a fractional difference 
when stretch mode is enabled. This is determined by the configuration option
:confval:`mon_stretch_max_bucket_weight_delta`.

This is not immediately fatal, however, you can expect Ceph to experience performance bottlenecks
and imbalanced PG distribution if the aggregate CRUSH weights of the buckets differ significantly,
as the smaller bucket will carry a higher I/O load per OSD.

We encourage you to fix this by making the weights of the dividing buckets more even.
This can be done by making sure the combined weight of the OSDs on each dividing
bucket are within the fractional difference defined by
``mon_stretch_max_bucket_weight_delta``.

.. confval:: mon_stretch_max_bucket_weight_delta

NONEXISTENT_MON_CRUSH_LOC_STRETCH_MODE
______________________________________

The CRUSH locations specified for Monitors must be distributed to the dividing CRUSH
buckets when stretch mode is enabled. The only exception to this rule is a
tiebreaker Monitor which must be located outside of the dividing buckets.

This warning suggests that one or more Monitors have a CRUSH location that does
not belong to any of the dividing buckets in stretch mode.

We encourage you to fix this by making sure the CRUSH locations of all Monitors,
with the exception of a tiebreaker Monitor,
belong to the dividing buckets. For more information, see :ref:`stretch_mode`.

STRETCH_MODE_POOL_NOT_CONVERTED
_______________________________

When an upgrade is committed with ``ceph osd require-osd-release`` on a cluster
in stretch mode, the Monitors give each stretch pool two zones, with half of its
replicas in each. Only a replicated pool whose CRUSH rule places half of an even
number of replicas in each zone can be split this way. Any other stretch pool
keeps one zone and the rules of earlier releases.

Before the commit, this warning names the stretch pools that the commit will
leave with one zone. Change them so that it can split them, for example with
``ceph osd pool set {pool-name} size 4`` if their rule places two replicas in
each zone, or with ``ceph osd pool set {pool-name} crush_rule {rule-name}`` to
give a pool of size 4 a rule that does.

After the commit, this warning names the stretch pools that kept one zone. They
still serve I/O, but ``ceph mon disable_stretch_mode`` is refused while any of
them remains, because it would leave them stretched. ``ceph osd pool set
{pool-name} crush_rule`` is refused for them too. Fix each pool in one of two
ways:

* To keep the pool in both zones, run ``ceph osd pool set {pool-name}
  num_zones 2 --replica 2``. The pool gets two replicas in each zone, on a
  generated CRUSH rule. A pool of size 3 gains a replica, so make sure that the
  cluster has space for it first. To keep the pool on one device class, add
  ``--class {class}``. To keep a CRUSH rule of your own that places two
  replicas in each zone, add ``--crush_rule {rule-name}``.
* To make it an ordinary pool in one zone, run ``ceph osd pool set
  {pool-name} num_zones 1``. The pool gets three replicas, or ``--replica
  {n}``, on the default CRUSH rule, or ``--crush_rule {rule-name}``. Stretch
  mode then no longer handles the pool when a zone fails.

For more information, see :ref:`stretch_mode`.

NVMeoF Gateway
--------------

NVMEOF_SINGLE_GATEWAY
_____________________

One of the gateway group has only one gateway. This is not ideal because it
makes high availability (HA) impossible with a single gatway in a group. This
can lead to problems with failover and failback operations for the NVMeoF
gateway.

It is recommended to have multiple NVMeoF gateways in a group.

NVMEOF_GATEWAY_DOWN
___________________

Some of the gateways are in the ``GW_UNAVAILABLE`` state. If a NVMeoF daemon has
crashed, the daemon log file (found at ``/var/log/ceph/``) may contain
troubleshooting information.

NVMEOF_GATEWAY_DELETING
_______________________

Some of the gateways are in the ``GW_DELETING`` state. They will stay in this
state until all the namespaces under the gateway's load balancing group are
moved to another load balancing group ID. This is done automatically by the
load balancing process. If this alert persist for a long time, there might
be an issue with that process.

Miscellaneous
-------------

RECENT_CRASH
____________

One or more Ceph daemons have crashed recently, and the crash(es) have not yet
been acknowledged and archived by the administrator. This alert might indicate
a software bug, a hardware problem (for example, a failing disk), or some other
problem.

To list recent crashes, run the following command:

.. prompt:: bash #

   ceph crash ls-new

To examine information about a specific crash, run a command of the following form:

.. prompt:: bash #

   ceph crash info <crash-id>

To silence this alert, you can archive the crash (perhaps after the crash
has been examined by an administrator) by running a command of the following form:

.. prompt:: bash #

   ceph crash archive <crash-id>

Similarly, to archive all recent crashes, run the following command:

.. prompt:: bash #

   ceph crash archive-all

Archived crashes will still be visible by running the command ``ceph crash
ls``, but not by running the command ``ceph crash ls-new``.

The time period that is considered recent is determined by the option
:confval:`mgr/crash/warn_recent_interval` (default: two weeks).

To entirely disable this alert, run the following command:

.. prompt:: bash #

   ceph config set mgr mgr/crash/warn_recent_interval 0

RECENT_MGR_MODULE_CRASH
_______________________

One or more Manager modules have crashed recently, and the crash(es) have
not yet been acknowledged and archived by the administrator.  This alert
usually indicates a software bug in one of the software modules that are
running inside the Manager (``ceph-mgr``) daemon. The module that experienced the problem
might be disabled as a result, but other modules are unaffected and continue to
function as expected.

As with the `RECENT_CRASH`_ health check, a specific crash can be inspected by
running a command of the following form:

.. prompt:: bash #

   ceph crash info <crash-id>

To silence this alert, you can archive the crash (perhaps after the crash has
been examined by an administrator) by running a command of the following form:

.. prompt:: bash #

   ceph crash archive <crash-id>

Similarly, to archive all recent crashes, run the following command:

.. prompt:: bash #

   ceph crash archive-all

Archived crashes will still be visible by running the command ``ceph crash ls``
but not by running the command ``ceph crash ls-new``.

The time period that is considered recent is determined by the option
:confval:`mgr/crash/warn_recent_interval` (default: two weeks).

To entirely disable this alert, run the following command:

.. prompt:: bash #

   ceph config set mgr mgr/crash/warn_recent_interval 0

TELEMETRY_CHANGED
_________________

Telemetry has been enabled, but because the contents of the telemetry report
have changed in the meantime, telemetry reports will not be sent.

Ceph developers occasionally revise the telemetry feature to include new and
useful information, or to remove information found to be useless or sensitive.
If any new information is included in the report, Ceph requires the
administrator to re-enable telemetry. This requirement ensures that the
administrator has an opportunity to (re)review the information that will be
shared.

To review the contents of the telemetry report, run the following command:

.. prompt:: bash #

   ceph telemetry show

Note that the telemetry report consists of several channels that may be
independently enabled or disabled. For more information, see :ref:`telemetry`.

To re-enable telemetry (and silence the alert), run the following command:

.. prompt:: bash #

   ceph telemetry on

To disable telemetry (and silence the alert), run the following command:

.. prompt:: bash #

   ceph telemetry off

AUTH_BAD_CAPS
_____________

One or more auth users have capabilities that cannot be parsed by the Monitors.
As a general rule, this alert indicates that there are one or more daemon types
authenticating using a user that is not authorized to perform any action.

This alert is most likely to be raised after an upgrade if (1) the capabilities
were set with an older version of Ceph that did not properly validate the
syntax of those capabilities, or if (2) the syntax of the capabilities has
changed.

To remove the user(s) in question, run a command of the following form:

.. prompt:: bash #

   ceph auth rm <entity-name>

(This resolves the health check, but it prevents clients from being able to
authenticate as the removed user.)

Alternatively, to update the capabilities for the user(s), run a command of the following
form:

.. prompt:: bash #

   ceph auth <entity-name> <daemon-type> <caps> [<daemon-type> <caps> ...]

For more information about auth capabilities, see :ref:`user-management`.

OSD_NO_DOWN_OUT_INTERVAL
________________________

The :confval:`mon_osd_down_out_interval` option is set to zero, which means that the
system does not automatically perform any repair or healing operations when an
OSD fails. Instead, an administrator or an external orchestrator must manually
mark ``down`` OSDs as ``out`` (by running ``ceph osd out <osd-id>``) in order to
trigger recovery.

This option is normally set to five or ten minutes, which should be enough time
for a host to power-cycle or reboot.

To silence this alert, set :confval:`mon_warn_on_osd_down_out_interval_zero` to
``false`` by running the following command:

.. prompt:: bash #

   ceph config set mon mon_warn_on_osd_down_out_interval_zero false

DASHBOARD_DEBUG
_______________

The Dashboard debug mode is enabled. This means that if there is an error while
processing a REST API request, the HTTP error response will contain a Python
traceback. This mode should be disabled in production environments because such
a traceback might contain and expose sensitive information.

To disable the debug mode, run the following command:

.. prompt:: bash #

   ceph dashboard debug disable

HIGH_DEBUG_LEVEL
________________

One or more OSDs or Monitors have a debug subsystem whose log level is at or
above :confval:`high_debug_level_threshold`. High log levels can produce enough
log output to saturate the log device and slow the daemon down. This alert is
raised only if :confval:`high_debug_level_threshold` is set to a non-zero value
(it is ``0``, disabled, by default).

The alert lists the affected daemons and the highest log level found. To see
which debug settings of a daemon differ from their defaults, run a command of
the following form and look for ``debug_`` options:

.. prompt:: bash #

   ceph config show <daemon-name>

Unless :confval:`high_debug_level_reset_timeout` is ``0``, the daemon reverts
the level automatically once that timeout expires, and the alert clears. To
clear the alert sooner, lower the level by running a command of the following
form:

.. prompt:: bash #

   ceph tell <daemon-name> config set debug_<subsystem> <level>

For more information, see :ref:`high-debug-level-guard`.

BLAUM_ROTH_W_IS_NOT_PRIME
_________________________

An erasure-coded pool is using the ``blaum_roth`` technique and ``w + 1`` is not a prime number.
This can result in data corruption if the pool needs backfill or recovery.

To check the list of erasure code profiles, run the following command:

.. prompt:: bash #

   ceph osd erasure-code-profile ls

Then, to check the ``w`` value for a particular profile, run a command of the following form:

.. prompt:: bash #

   ceph osd erasure-code-profile get <name of profile>

The intended solution is to create a new pool with a correct ``w`` value and copy all the objects.
Then delete the old pool before the data corruption can happen.

DEPRECATED_EC_PLUGIN
____________________

One or more erasure code profiles are using deprecated plugins or techniques.
The SHEC and CLAY plugins, as well as Jerasure techniques other than
``reed_sol_van``, are deprecated as of the Umbrella release and will be
removed in the Vampire release.

To resolve this warning, migrate data from pools using deprecated erasure code
configurations to new pools that use supported configurations. See
:ref:`erasure-code-profiles` for details on supported erasure code plugins
and techniques.