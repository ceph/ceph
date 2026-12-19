.. _cephfs-mirroring:

=========================
CephFS Snapshot Mirroring
=========================

CephFS supports asynchronous push-based replication of snapshots to a remote CephFS file system via
the ``cephfs-mirror`` tool. Snapshots are synchronized by mirroring snapshot data followed by
creating a remote snapshot with the same name (for a given directory on the remote file system) as
the source snapshot.

Requirements
------------

The primary (local) and secondary (remote) Ceph cluster versions should be Pacific or later.

.. _cephfs_mirroring_creating_users:

Creating Users
--------------

Start by creating a Ceph user (on the primary/local cluster) for the ``cephfs-mirror`` daemon. This user
requires write capability on the metadata pool to create RADOS objects (index objects)
for watch/notify operation and read capability on the data pool(s)::

  $ ceph auth get-or-create client.mirror mon 'profile cephfs-mirror' mds 'allow r' osd 'allow rw tag cephfs metadata=*, allow r tag cephfs data=*' mgr 'allow r'

.. note::

   Creating a Ceph user on the secondary/remote cluster for each peer is
   **not** required when using peer bootstrap. Peer bootstrap is the preferred
   way to add a peer; ``peer_add`` is deprecated. Bootstrap creates the peer
   user and stores the remote cluster details for you. See
   :ref:`Bootstrap Peers<cephfs_mirroring_bootstrap_peers>`.

For the deprecated ``peer_add`` path only, create a Ceph user for each file
system peer (on the secondary/remote cluster). This user needs full
capabilities on the MDS (to take snapshots) and the OSDs::

  $ ceph fs authorize <fs_name> client.mirror_remote / rwps

This user would be supplied as part of the peer specification when adding a
peer via ``peer_add``.

Starting Mirror Daemon
----------------------

Deploy ``cephfs-mirror`` daemons with ``cephadm`` (recommended):

.. prompt:: bash $

   ceph orch apply cephfs-mirror

To deploy multiple mirror daemons, run a command of the following form:

.. prompt:: bash $

   ceph orch apply cephfs-mirror --placement=<placement-spec>

For example, to deploy three ``cephfs-mirror`` daemons on different hosts:

.. prompt:: bash $

   ceph orch apply cephfs-mirror --placement="3 host1,host2,host3"

Multiple ``cephfs-mirror`` daemons may be deployed for concurrent
synchronization and high availability. Mirror daemons share the synchronization
load using a simple ``M/N`` policy, where ``M`` is the number of directories
and ``N`` is the number of ``cephfs-mirror`` daemons.

On clusters not managed by cephadm, the daemon can still be started with
``systemd`` or in the foreground::

  $ systemctl enable cephfs-mirror@mirror
  $ systemctl start cephfs-mirror@mirror
  $ cephfs-mirror --id mirror --cluster site-a -f

.. note:: The user specified here is ``mirror``, the creation of which is
   described in the :ref:`Creating Users<cephfs_mirroring_creating_users>`
   section.

Interface
---------

The Manager ``mirroring`` module provides interfaces for managing
directory snapshot mirroring. These are (mostly) wrappers around monitor
commands for managing file system mirroring and is the recommended control
interface.

Mirroring Module
----------------

The mirroring module is responsible for assigning directories to mirror daemons
for synchronization. Multiple mirror daemons can be spawned to achieve
concurrency in directory snapshot synchronization. When mirror daemons are
spawned (or terminated), the mirroring module discovers the modified set of
mirror daemons and rebalances directory assignments across the new set, thus
providing high-availability.

.. note:: Deploying a single mirror daemon is recommended. Running multiple
   daemons is untested.

The following file types are supported by the mirroring:

- Regular files (-)
- Directory files (d)
- Symbolic link file (l)

The other file types are ignored by the mirroring. So they won't be
available on a successfully synchronized peer.

The mirroring module is disabled by default. To enable the mirroring module,
run the following command:

.. prompt:: bash $

   ceph mgr module enable mirroring

The mirroring module provides a family of commands that can be used to control
the mirroring of directory snapshots. To add or remove directories, mirroring
must be enabled for a given file system. To enable mirroring for a given file
system, run a command of the following form:

.. prompt:: bash $

   ceph fs snapshot mirror enable <fs_name>

.. note:: "Mirroring module" commands are prefixed with ``fs snapshot mirror``.
   This distinguishes them from "monitor commands", which are prefixed with ``fs
   mirror``. Enabling mirroring by using monitor commands will result in the mirror daemon
   entering the "failed" state due to the absence of the `cephfs_mirror` index object.
   So be sure (in this context) to use module commands.

To disable mirroring for a given file system, run a command of the following form:

.. prompt:: bash $

   ceph fs snapshot mirror disable <fs_name>

After mirroring is enabled, add a peer to which directory snapshots are to be
mirrored. Peers are specified by the ``<client>@<cluster>`` format, which is
referred to elsewhere in this document as the ``remote_cluster_spec``. Peers
are assigned a unique-id (UUID) when added. See the :ref:`Creating
Users<cephfs_mirroring_creating_users>` section for instructions that describe
how to create Ceph users for mirroring.

To add a peer, run a command of the following form:

.. prompt:: bash $

   ceph fs snapshot mirror peer_add <fs_name> <remote_cluster_spec> [<remote_fs_name>] [<remote_mon_host>] [<cephx_key>]

``<remote_cluster_spec>`` is of the format ``client.<id>@<cluster_name>``.

``<remote_fs_name>`` is optional, and defaults to the same value as ``<fs_name>``
(on the remote cluster).

For this command to succeed, the remote cluster's Ceph configuration and user
keyring must be available in the primary cluster. For example, if a user named
``client_mirror`` is created on the remote cluster which has ``rwps``
permissions for the remote file system named ``remote_fs`` (see :ref:`Creating
Users<cephfs_mirroring_creating_users>`) and the remote cluster is named
``remote_ceph`` (that is, the remote cluster configuration file is named
``remote_ceph.conf`` on the primary cluster), run the following command to add
the remote filesystem as a peer to the primary filesystem ``primary_fs``:

.. prompt:: bash $

   ceph fs snapshot mirror peer_add primary_fs client.mirror_remote@remote_ceph remote_fs

To avoid having to maintain the remote cluster configuration file and remote
ceph user keyring in the primary cluster, users can bootstrap a peer (which
stores the relevant remote cluster details in the Monitor config store on the
primary cluster). See the :ref:`Bootstrap
Peers<cephfs_mirroring_bootstrap_peers>` section.

The ``peer_add`` command supports passing the remote cluster Monitor address
and the user key. However, bootstrapping a peer is the recommended way to add a
peer.

.. note:: Only one peer that is added with ``peer_add`` or with a bootstrap
          token in the default ``legacy`` mode is supported. A file system can
          also have per-share peers, one for each remote file system. See the
          :ref:`Per-share Peers<cephfs_mirroring_per_share_peers>` section.
          The ``peer_add`` command is deprecated and will be removed in a future
          release. Use the ``peer_bootstrap create`` command instead. See the
          :ref:`Bootstrap Peers<cephfs_mirroring_bootstrap_peers>` section.

To remove a peer, run a command of the following form:

.. prompt:: bash $

   ceph fs snapshot mirror peer_remove <fs_name> <peer_uuid>

A per-share peer that still has directories mapped to it is not removed, and
the command fails with ``EBUSY``. Remove those directories first.

To list file system mirror peers, run a command of the following form:

.. prompt:: bash $

   ceph fs snapshot mirror peer_list <fs_name>

Each peer entry includes ``auth_mode``, which is ``legacy`` or ``per_share``.

To configure a directory for mirroring, run a command of the following form:

.. prompt:: bash $

   ceph fs snapshot mirror add <fs_name> <path> [<peer_uuid>]

``<peer_uuid>`` maps the directory to a per-share peer. See the
:ref:`Per-share Peers<cephfs_mirroring_per_share_peers>` section.

To list the configured directories, run a command of the following form:

.. prompt:: bash $

   ceph fs snapshot mirror ls <fs_name>

To stop mirroring directory snapshots, run a command of the following form:

.. prompt:: bash $

   ceph fs snapshot mirror remove <fs_name> <path>

Only absolute directory paths are allowed. 

Paths are normalized by the mirroring module. This means that ``/a/b/../b`` is
equivalent to ``/a/b``. Paths always start from the CephFS file-system root and
not from the host system mount point.

For example::

  $ mkdir -p /d0/d1/d2
  $ ceph fs snapshot mirror add cephfs /d0/d1/d2
  {}
  $ ceph fs snapshot mirror add cephfs /d0/d1/../d1/d2
  Error EEXIST: directory /d0/d1/d2 is already tracked

After a directory is added for mirroring, the additional mirroring of
subdirectories or ancestor directories is disallowed::

  $ ceph fs snapshot mirror add cephfs /d0/d1
  Error EINVAL: /d0/d1 is a ancestor of tracked path /d0/d1/d2
  $ ceph fs snapshot mirror add cephfs /d0/d1/d2/d3
  Error EINVAL: /d0/d1/d2/d3 is a subtree of tracked path /d0/d1/d2

The :ref:`Mirroring Status<cephfs_mirroring_mirroring_status>` section contains
information about checking directory synchronization metrics, directory mapping
(to mirror daemons), and directory distribution.

.. _cephfs_mirroring_bootstrap_peers:

Bootstrap Peers
---------------

Adding a peer via the ``peer_add`` subcommand requires the peer cluster configuration and
user keyring to be available in the primary cluster (Manager host and hosts running the
mirror daemon). This can be avoided by bootstrapping and importing a peer token. Peer
bootstrap involves creating a bootstrap token on the peer cluster via::

  $ ceph fs snapshot mirror peer_bootstrap create <fs_name> <client_entity> <site-name>

e.g.::

  $ ceph fs snapshot mirror peer_bootstrap create backup_fs client.mirror_remote site-remote
  {"token": "eyJmc2lkIjogIjBkZjE3MjE3LWRmY2QtNDAzMC05MDc5LTM2Nzk4NTVkNDJlZiIsICJmaWxlc3lzdGVtIjogImJhY2t1cF9mcyIsICJ1c2VyIjogImNsaWVudC5taXJyb3JfcGVlcl9ib290c3RyYXAiLCAic2l0ZV9uYW1lIjogInNpdGUtcmVtb3RlIiwgImtleSI6ICJBUUFhcDBCZ0xtRmpOeEFBVnNyZXozai9YYUV0T2UrbUJEZlJDZz09IiwgIm1vbl9ob3N0IjogIlt2MjoxOTIuMTY4LjAuNTo0MDkxOCx2MToxOTIuMTY4LjAuNTo0MDkxOV0ifQ=="}

``site-name`` refers to a user-defined string to identify the remote filesystem. In context
of the ``peer_add`` subcommand, ``site-name`` is that contained in the ``remote_cluster_spec``.

Import the bootstrap token in the primary cluster via::

  $ ceph fs snapshot mirror peer_bootstrap import <fs_name> <token>

e.g.::

  $ ceph fs snapshot mirror peer_bootstrap import cephfs eyJmc2lkIjogIjBkZjE3MjE3LWRmY2QtNDAzMC05MDc5LTM2Nzk4NTVkNDJlZiIsICJmaWxlc3lzdGVtIjogImJhY2t1cF9mcyIsICJ1c2VyIjogImNsaWVudC5taXJyb3JfcGVlcl9ib290c3RyYXAiLCAic2l0ZV9uYW1lIjogInNpdGUtcmVtb3RlIiwgImtleSI6ICJBUUFhcDBCZ0xtRmpOeEFBVnNyZXozai9YYUV0T2UrbUJEZlJDZz09IiwgIm1vbl9ob3N0IjogIlt2MjoxOTIuMTY4LjAuNTo0MDkxOCx2MToxOTIuMTY4LjAuNTo0MDkxOV0ifQ==

.. _cephfs_mirroring_per_share_peers:

Per-share Peers
---------------

Per-share peers let a file system mirror different directories to different
remote file systems. Each directory is mapped to at most one peer.

A per-share peer holds the same kind of key as a legacy peer: the key of a
remote user that has ``rwps`` access to the whole remote file system, created
with ``fs authorize <fs_name> <client_entity> / rwps`` (see
:ref:`Creating Users<cephfs_mirroring_creating_users>`). A per-share peer
differs from a legacy peer in two ways:

- Its record is stored in the ``cephfs_mirror`` object in the metadata pool of
  the primary file system, not in the file system map. Its secret is stored in
  the Monitor config-key store of the primary cluster, as for a bootstrapped
  legacy peer.
- It receives only the directories that are mapped to it. A directory that is
  not mapped to a per-share peer is mirrored to the legacy peer, if the file
  system has one.

A file system can have one per-share peer for each remote file system, in
addition to one legacy peer.

.. note:: Synchronizing a directory that is mapped to a per-share peer requires
   a mirror daemon that supports per-share peers. Until such a mirror daemon
   runs, the mirroring module does not assign the directory to any mirror
   daemon, and ``dirmap`` reports the directory as ``stalled``.

Creating and importing the token
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Create a bootstrap token in ``per_share`` mode on the remote cluster::

  $ ceph fs snapshot mirror peer_bootstrap create <fs_name> <client_entity> <site-name> per_share

As in the default ``legacy`` mode, the command gives ``<client_entity>``
``rwps`` access to ``/`` of ``<fs_name>`` with ``fs authorize``, and creates the
entity if it does not exist. Entity names that start with
``client.mirror_peer.`` are reserved for a future kind of per-share peer; a
token created for such an entity cannot be imported, and the import fails with
``EOPNOTSUPP``.

Import the token on the primary cluster::

  $ ceph fs snapshot mirror peer_bootstrap import <fs_name> <token>

The import gives the peer a UUID, which ``peer_list`` shows. Like ``peer_add``,
the import sets ``ceph.mirror.info`` on the root of the remote file system. This
attribute records which file system the remote file system is mirrored from.

The import fails in these cases:

- With ``EEXIST``, if the remote file system is already mirrored from another
  file system, or if another per-share peer of ``<fs_name>`` already mirrors to
  the same remote file system.
- With ``EINVAL``, if ``<fs_name>`` is itself mirrored from the remote file
  system.

Importing the same token again changes nothing. Importing a token cannot
update the key or the site name of an existing per-share peer.

Mapping directories to a per-share peer
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

To map a directory to a per-share peer, pass the UUID of the peer when adding
the directory::

  $ ceph fs snapshot mirror add <fs_name> <path> <peer_uuid>

When ``<peer_uuid>`` is given, it must be a per-share peer of ``<fs_name>``.
The command fails with ``EINVAL`` if ``<peer_uuid>`` is a legacy peer, and
with ``ENOENT`` if ``<peer_uuid>`` is not a peer of ``<fs_name>``.

When ``<peer_uuid>`` is not given:

- If the file system has a legacy peer, the directory is not mapped.
- If the file system has no legacy peer and one per-share peer, the directory
  is mapped to that per-share peer.
- If the file system has no legacy peer and more than one per-share peer, the
  command fails with ``EINVAL``.
- If the file system has no peers, the directory is not mapped.

``dirmap`` reports the per-share peer of a mapped directory in ``peer_uuid``::

  $ ceph fs snapshot mirror dirmap cephfs /d0
  {
      "peer_uuid": "0f6d5e0a-6a1c-4c55-9a43-3c1c9d0b3a11",
      "reason": "no mirror daemon running supports per-share peers",
      "state": "stalled"
  }

Removing a per-share peer
~~~~~~~~~~~~~~~~~~~~~~~~~

``peer_remove`` removes the record and the secret of a per-share peer, and
removes ``ceph.mirror.info`` from the remote file system. The command fails with
``EBUSY`` while directories are mapped to the peer, so remove those directories
first. A directory that is being removed counts as mapped until its removal is
complete.

If a legacy peer and a per-share peer of the same file system mirror to the
same remote file system, they share its ``ceph.mirror.info``. Removing either
peer removes the attribute.

``ceph fs snapshot mirror disable`` removes all per-share peers of the file
system and their secrets. As for a legacy peer, it keeps ``ceph.mirror.info``
on the remote file system. It also keeps the mappings of the directories, so
when mirroring is enabled again, these directories are mapped to a peer that
does not exist. Importing a token creates a peer with a new UUID. To map such a
directory to a peer, remove the directory and add it again.


.. _cephfs_mirroring_mirroring_status:

Snapshot Mirroring
------------------

To initiate snapshot mirroring, create a snapshot of the configured directory in the primary cluster::

  $ mkdir -p /d0/d1/d2/.snap/snap1

Mirroring Status
----------------

CephFS mirroring module provides ``mirror daemon status`` interface to check mirror daemon status::

  $ ceph fs snapshot mirror daemon status
  [
    {
      "daemon_id": 284167,
      "filesystems": [
        {
          "filesystem_id": 1,
          "name": "a",
          "directory_count": 1,
          "peers": [
            {
              "uuid": "02117353-8cd1-44db-976b-eb20609aa160",
              "remote": {
                "client_name": "client.mirror_remote",
                "cluster_name": "ceph",
                "fs_name": "backup_fs",
                "mon_host": "[v2:192.168.64.5:40183,v1:192.168.64.5:40184]",
                "fsid": "5682c8e5-50cd-4cfd-b75c-5354dcdda487"
              },
              "stats": {
                "failure_count": 1,
                "recovery_count": 0
              }
            }
          ]
        }
      ]
    }
  ]

An entry per mirror daemon instance is displayed along with information such as configured
peers and basic stats. The peer information includes the remote file system name (``fs_name``),
cluster's Monitor addresses (``mon_host``) and cluster FSID (``fsid``).

.. _cephfs_mirroring_sync_metric_fields:

Snapshot sync metric fields
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Both ``ceph fs snapshot mirror status`` and ``fs mirror peer status`` report the
same core per-directory sync fields. The ``cephfs-mirror`` daemon writes these
fields (and omap metadata described below) to the metadata pool omap (on the
``cephfs_mirror`` RADOS object) so that the mirroring Manager module can read
them and serve ``ceph fs snapshot mirror status`` without requiring access to a
mirror daemon host or admin socket. On daemon restart, only a subset of fields
is loaded back into daemon memory; the rest are rebuilt or reset for the new
session.

``ceph fs snapshot mirror status`` additionally exposes ``metrics_updated_at``,
the wall-clock time of the last omap write for that directory and peer. This
field is not present in ``fs mirror peer status``, which reads live in-memory
state from the daemon and does not need a separate persist timestamp. In the
mgr command it helps operators judge how fresh omap-backed metrics are, given
the omap persist interval (``cephfs_mirror_tick_interval``) and Manager response
caching (``snapshot_mirror_metrics_cache_enabled`` and
``snapshot_mirror_metrics_cache_ttl``).

**Per-session counters**

``snaps_synced``, ``snaps_deleted``, and ``snaps_renamed`` are written to omap
but count activity in the **current daemon session** only. They are not loaded
from omap when a ``cephfs-mirror`` daemon starts or when a directory is reassigned
to another mirror daemon instance. Counters therefore reset to zero in daemon
memory on restart and on directory reshuffle (in multi-daemon deployments). The
admin socket reflects this immediately; omap may still hold the previous session's
values until the new owning daemon writes an updated entry.

**Omap persistence and restore on restart**

.. list-table::
   :widths: 30 20 25 25
   :header-rows: 1

   * - Field
     - Written to omap
     - Loaded on daemon restart
     - Notes
   * - ``last_synced_snap`` (and its subfields)
     - Yes
     - Yes
     - Survives daemon restart; reconciled against the remote snap map on load
   * - ``current_syncing_snap``
     - Yes (while syncing)
     - No
     - Rebuilt when synchronization resumes
   * - ``snaps_synced``, ``snaps_deleted``, ``snaps_renamed``
     - Yes
     - No
     - Written to omap but per-session; not loaded on restart (see above)
   * - ``state``, ``failure_reason``
     - Yes
     - No
     - Reflect the last writer's view until omap is updated again
   * - ``_instance_id``
     - Yes
     - No
     - Internal; used by the Manager for stale detection and omitted from CLI output
   * - ``metrics_updated_at``
     - Yes
     - No
     - Wall-clock time of the last omap write (ISO-8601 in mgr CLI); exposed only by
       ``ceph fs snapshot mirror status`` (not ``fs mirror peer status``)

**Omap cleanup**

When a directory is removed from mirroring, the ``cephfs-mirror`` daemon deletes
the corresponding omap entry from the ``cephfs_mirror`` object.

.. _cephfs_mirroring_mgr_snapshot_status:

Directory snapshot sync metrics
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The mirroring module provides the ``fs snapshot mirror status`` command to query
per-directory snapshot synchronization metrics for a mirrored file system. This is
the recommended way to inspect mirroring progress from the Ceph CLI without using
the ``cephfs-mirror`` admin socket.

Unlike ``fs mirror peer status``, which reads in-memory state from a running mirror
daemon on the local host, this command is implemented in the mirroring Manager
module and reads metrics that ``cephfs-mirror`` has written to the metadata pool
omap. That persistence is what makes cluster-wide status available from any node
that can run ``ceph`` commands. While a sync is in progress, the daemon updates
these omap entries periodically (see ``cephfs_mirror_tick_interval``).
The Manager formats the omap data and returns JSON in the same nested structure
as the admin socket ``fs mirror peer status`` command, including
``metrics_updated_at`` when metrics are read from omap.

**Syntax**

.. prompt:: bash $

   ceph fs snapshot mirror status <fs_name> [<mirrored_dir_path>] [--peer_uuid=<peer_uuid>]

``<fs_name>``
  File system on the primary cluster for which mirroring is enabled.

``<mirrored_dir_path>`` (optional)
  Absolute path of a directory configured for mirroring (for example ``/d0``).
  When omitted, metrics for all mirrored directories (subject to
  ``--peer_uuid``) are returned.

``--peer_uuid=<peer_uuid>`` (optional)
  UUID of a mirror peer (from ``ceph fs snapshot mirror peer_list``). When
  omitted, metrics for all configured peers are returned. When both
  ``<mirrored_dir_path>`` and ``--peer_uuid`` are specified, only that
  directory/peer pair is reported.

Examples::

  # All directories and peers
  $ ceph fs snapshot mirror status cephfs

  # One mirrored directory, all peers
  $ ceph fs snapshot mirror status cephfs /d0

  # All directories for one peer
  $ ceph fs snapshot mirror status cephfs --peer_uuid=a2dc7784-e7a1-4723-b103-03ee8d8768f8

  # One directory and one peer
  $ ceph fs snapshot mirror status cephfs /d0 --peer_uuid=a2dc7784-e7a1-4723-b103-03ee8d8768f8

**Output format**

The command returns a JSON object with a top-level ``metrics`` key. Per-directory
statistics are nested under ``metrics/<mirrored-dir-path>/peer/<peer-uuid>`` so the
same directory path can be reported for multiple peers without key collisions.

When mirroring is enabled but no peers are configured, the command succeeds and
returns an empty metrics object::

  $ ceph fs snapshot mirror status cephfs
  {
      "metrics": {}
  }

When a directory has been added for mirroring but no snapshot has been synchronized
yet, the Manager reports the same default idle statistics as the admin socket
interface (``state`` is ``idle`` with zero snap counters and no ``last_synced_snap``).
Full-file-system queries include every directory in the mirror policy, using these
defaults for any directory or peer that does not yet have an omap entry.

A minimal idle example (one directory, one peer)::

  $ ceph fs snapshot mirror status cephfs /d0
  {
      "metrics": {
          "/d0": {
              "peer": {
                  "a2dc7784-e7a1-4723-b103-03ee8d8768f8": {
                      "state": "idle",
                      "snaps_synced": 0,
                      "snaps_deleted": 0,
                      "snaps_renamed": 0
                  }
              }
          }
      }
  }

After snapshots are synchronized, fields such as ``last_synced_snap``,
``current_syncing_snap``, ``snaps_synced``, ``snaps_deleted``, and ``snaps_renamed``
match the admin socket output while the owning daemon is actively persisting omap
updates. The mgr command also includes ``metrics_updated_at`` (see above).
Durations and byte counts are formatted for display (for example ``33s``,
``149.94 MiB``). See :ref:`Snapshot sync metric fields<cephfs_mirroring_sync_metric_fields>`
for persistence and per-session counter behavior.

**Directory states**

A directory can be in one of the following states (under each peer):

- ``idle``: The directory is not currently being synchronized.
- ``syncing``: The directory is currently being synchronized. The
  ``current_syncing_snap`` object describes in-progress snapshot sync (see field
  tables below).
- ``stale``: Reported by the Manager when persisted omap data is no longer owned
  by a live mirror daemon instance (see :ref:`Stale progress detection<cephfs_mirroring_stale_metrics>`).
  ``current_syncing_snap`` is omitted.
- ``failed``: The directory has hit the upper limit of consecutive synchronization
  failures. A ``failure_reason`` string may be present.

.. _cephfs_mirroring_stale_metrics:

**Stale progress detection**

Each omap entry records an internal ``_instance_id`` (the RADOS client instance
of the ``cephfs-mirror`` daemon that last wrote the entry). The Manager compares
this value against the set of live mirror daemon instances and against the instance
currently assigned to the directory in the mirroring module's directory map:

- If the persisted ``_instance_id`` is **not** among the live mirror instances,
  the entry is reported as ``stale`` (regardless of the persisted ``state``).
- If the directory's tracked instance differs from the persisted ``_instance_id``
  and the persisted ``state`` is not ``idle``, the entry is reported as ``stale``
  (for example after a directory is reshuffled to another daemon mid-sync).

In both cases ``current_syncing_snap`` is omitted from the output. The ``stale``
state is reported only by ``ceph fs snapshot mirror status``, which can read omap
even when no mirror daemon is running. The admin socket requires an active
``cephfs-mirror`` daemon; ``ceph --admin-daemon`` commands fail when the mirror
daemon is not running.

**After a daemon restart**

Immediately after a ``cephfs-mirror`` restart, omap may still contain metrics
written by the previous session (including a stale ``_instance_id``). The Manager
may report ``stale`` until the new daemon instance writes an updated omap entry.
Per-session counters in omap can likewise reflect the previous session until the
new daemon persists; the admin socket on the restarted daemon already shows zero
for those counters. See :ref:`Snapshot sync metric fields<cephfs_mirroring_sync_metric_fields>`.

**Caching**

To reduce load on the metadata pool, the Manager keeps two short-lived in-memory
caches of formatted metrics returned by ``fs snapshot mirror status``:

- **Complete cache** — one entry per file system with all mirrored directories
  and peers (a full omap snapshot). Used for ``ceph fs snapshot mirror status
  <fs_name>`` and for optional ``--peer_uuid`` filtering.
- **Partial cache** — per-directory omap reads keyed by file system, directory
  path, and peer set. Single-directory queries (``<fs_name> <mirrored_dir_path>``)
  peek the complete cache first; on miss they use the partial cache so a cold
  complete cache does not trigger a full omap scan.

Caching is enabled by default (``snapshot_mirror_metrics_cache_enabled``). When
disabled, each query reads omap directly. When enabled, the default time-to-live
is 15 seconds (``snapshot_mirror_metrics_cache_ttl``) for both caches. Repeated
queries within the TTL may be served without reading omap again. After the cache
expires, the next query reloads metrics from omap.

**Comparison with the admin socket**

.. list-table::
   :widths: 50 50
   :header-rows: 1

   * - ``ceph fs snapshot mirror status``
     - ``fs mirror peer status`` (admin socket)
   * - Invoked via the Ceph CLI through the Manager
     - Invoked with ``ceph --admin-daemon`` on a mirror daemon host
   * - Reads metrics persisted in the metadata pool omap
     - Reads in-memory state from the mirror daemon
   * - ``last_synced_snap`` survives daemon restart (from omap)
     - ``last_synced_snap`` restored from omap on daemon start
   * - Per-session counters may lag omap until the owning daemon re-persists
     - Per-session counters reset to zero on daemon restart
   * - Can report ``stale`` when the omap writer is no longer live
     - Requires a running mirror daemon (unavailable when none is active)
   * - Includes ``metrics_updated_at`` (time of last omap write)
     - Not present; reads live in-memory state only
   * - Optional filters by mirrored directory path and peer UUID
     - Reports all mirrored directories for the given peer

For interactive debugging on a specific mirror daemon host, the admin socket
remains useful. For operators and monitoring integrations that prefer a standard
``ceph`` subcommand, use ``fs snapshot mirror status``.

**Configuration**

- ``cephfs_mirror_tick_interval`` (``cephfs-mirror`` daemon,
  default: ``5`` seconds) — tick interval for periodic mirroring work,
  including how often live sync progress is written to omap while a snapshot
  is synchronizing.

- ``snapshot_mirror_metrics_cache_enabled`` (``mgr/mirroring`` module, default:
  ``true``) — whether the Manager caches ``fs snapshot mirror status`` responses.
  When ``false``, each query reads omap directly::

     ceph config set mgr mgr/mirroring/snapshot_mirror_metrics_cache_enabled false

- ``snapshot_mirror_metrics_cache_ttl`` (``mgr/mirroring`` module, default:
  ``15`` seconds) — when caching is enabled, how long the Manager caches
  formatted ``fs snapshot mirror status`` responses before reading omap again::

     ceph config set mgr mgr/mirroring/snapshot_mirror_metrics_cache_ttl 15

**Errors**

The command fails with a non-zero exit code and an error message when:

- ``<fs_name>`` does not exist
- Mirroring is not enabled for the file system
- ``<mirrored_dir_path>`` is not an absolute path, is not configured for mirroring,
  or is not found in the mirror policy
- ``<peer_uuid>`` is not configured for the file system

CephFS mirror daemons provide admin socket commands for querying mirror status. To check
available commands for mirror status use::

  $ ceph --admin-daemon /path/to/mirror/daemon/admin/socket help
  {
      ....
      ....
      "fs mirror status cephfs@360": "get filesystem mirror status",
      ....
      ....
  }

Commands beginning with ``fs mirror status`` provide mirror status for mirror enabled
file systems. Note that ``cephfs@360`` is of format ``filesystem-name@filesystem-id``.
This format is required since mirror daemons get asynchronously notified regarding
file system mirror status (a file system can be deleted and recreated with the same
name).

This command currently provides minimal information regarding mirror status::

  $ ceph --admin-daemon /var/run/ceph/cephfs-mirror.asok fs mirror status cephfs@360
  {
    "rados_inst": "192.168.0.5:0/1476644347",
    "peers": {
        "a2dc7784-e7a1-4723-b103-03ee8d8768f8": {
            "remote": {
                "client_name": "client.mirror_remote",
                "cluster_name": "site-a",
                "fs_name": "backup_fs"
            }
        }
    },
    "snap_dirs": {
        "dir_count": 1
    }
  }

When the mirror daemon fails, ``fs mirror status`` displays::

  {
    "state": "failed"
  }

When the mirror daemon is blocklisted, ``fs mirror status`` displays::

  {
    "state": "blocklisted"
  }

The ``peers`` section in the command output above shows the peer information including the unique
peer-id (UUID) and specification. The peer-id is required when removing an existing peer
as mentioned in the *Mirroring Module* section.

Commands beginning with ``fs mirror peer status`` provide peer synchronization status. The
command parameter is of format ``filesystem-name@filesystem-id peer-uuid``::

  $ ceph --admin-daemon /var/run/ceph/cephfs-mirror.asok fs mirror peer status cephfs@360 a2dc7784-e7a1-4723-b103-03ee8d8768f8
  {
    "metrics": {
        "/d0": {
            "peer": {
                "a2dc7784-e7a1-4723-b103-03ee8d8768f8": {
                    "state": "idle",
                    "last_synced_snap": {
                        "id": 120,
                        "name": "snap1",
                        "crawl_duration": "2s",
                        "datasync_queue_wait_duration": "1s",
                        "sync_duration": "33s",
                        "sync_time_stamp": "2026-07-15T12:00:00.558797+0530",
                        "sync_bytes": "149.94 MiB",
                        "sync_files": 5000
                    },
                    "snaps_synced": 2,
                    "snaps_deleted": 0,
                    "snaps_renamed": 0
                }
            }
        }
    }
  }

The per-directory fields are nested under ``metrics/<mirrored-dir-path>/peer/<peer-uuid>`` so
the same directory path can be reported for multiple peers without key collisions.

.. _cephfs_mirror_peer_status_formatting:

Value formatting
----------------

Several fields in the status output are formatted for readability rather than reported as raw
numbers. The subsections below describe each format; field tables later in this section refer
back to them.

.. _cephfs_mirror_status_durations:

Durations
---------

Fields: ``crawl_duration``, ``datasync_queue_wait_duration``, ``sync_duration``,
``crawl.duration``, ``datasync_queue_wait.duration``, and ``eta``.

Elapsed time is rounded to the nearest whole second and displayed as a combination of days,
hours, minutes, and seconds. The format adapts to the magnitude:

- ``<SS>s`` — seconds only, when less than one minute (for example, ``2s`` or ``33s``)
- ``<M>m <SS>s`` — minutes and seconds, when less than one hour (for example, ``5m 12s``)
- ``<H>h <MM>m <SS>s`` — hours, minutes, and seconds, when less than one day
  (for example, ``1h 05m 30s``)
- ``<D>d <HH>h <MM>m <SS>s`` — days, hours, minutes, and seconds, when one day or longer
  (for example, ``1d 02h 30m 45s``)

.. _cephfs_mirror_status_data_sizes:

Data sizes
----------

Fields: ``sync_bytes``, ``bytes.sync_bytes``, ``bytes.total_bytes``, and the byte counts in
``last_synced_snap``.

Byte counts use binary (IEC) units with two decimal places. The unit is chosen automatically
from ``B``, ``KiB``, ``MiB``, ``GiB``, ``TiB``, or ``PiB`` (powers of 1024). For example,
``149.94 MiB``.

.. _cephfs_mirror_status_throughput:

Throughput
----------

Fields: ``avg_read_throughput_bytes`` and ``avg_write_throughput_bytes``.

Average transfer rate in bytes per second, using the same binary units as :ref:`data sizes
<cephfs_mirror_status_data_sizes>` with a ``/s`` suffix. For example, ``13.03 MiB/s`` means
13.03 mebibytes per second.

.. _cephfs_mirror_status_percentages:

Percentages
-----------

Fields: ``bytes.sync_percent`` and ``files.sync_percent``.

Percentage complete with two decimal places and a ``%`` suffix (for example, ``40.29%``).

.. _cephfs_mirror_status_counts:

Counts
------

Fields: ``sync_files``, ``total_files``, ``snaps_synced``, ``snaps_deleted``, ``snaps_renamed``,
and snapshot ``id``.

Plain unsigned integers with no unit suffix.

.. _cephfs_mirror_status_timestamp:

Timestamp
---------

Field: ``sync_time_stamp`` (and ``metrics_updated_at`` in mgr status).

Wall-clock time printed as an ISO-8601 local timestamp with sub-second precision
and timezone offset (for example, ``2026-07-15T12:00:00.558797+0530``).
``sync_time_stamp`` is when the snapshot sync finished;
``metrics_updated_at`` is when omap was last written for that directory and peer.
Omap persistence and ``counter dump`` (``last_sync_timestamp``) still store Unix
epoch seconds.

``snaps_synced``, ``snaps_deleted``, and ``snaps_renamed`` are
:ref:`per-session counters<cephfs_mirroring_sync_metric_fields>`: they count
activity in the current ``cephfs-mirror`` daemon session only and are not restored
from omap on restart. They reset to zero on daemon restart and when a directory is
reassigned to another mirror daemon (in multi-daemon deployments).

A directory can be in one of the following states:

- ``idle``: The directory is currently not being synchronized.
- ``syncing``: The directory is currently being synchronized.
- ``stale``: Reported only by ``ceph fs snapshot mirror status`` when persisted
  omap data is no longer owned by a live mirror daemon instance (see
  :ref:`Stale progress detection<cephfs_mirroring_stale_metrics>`). The admin
  socket does not use this state; ``fs mirror peer status`` requires a running
  ``cephfs-mirror`` daemon and fails when none is active.
- ``failed``: The directory has hit upper limit of consecutive failures.

When a directory is currently being synchronized, the mirror daemon marks it as ``syncing`` and
``fs mirror peer status`` shows the snapshot being synchronized under the ``current_syncing_snap``::

  $ ceph --admin-daemon /var/run/ceph/cephfs-mirror.asok fs mirror peer status cephfs@360 a2dc7784-e7a1-4723-b103-03ee8d8768f8
  {
    "metrics": {
        "/d0": {
            "peer": {
                "a2dc7784-e7a1-4723-b103-03ee8d8768f8": {
                    "state": "syncing",
                    "current_syncing_snap": {
                        "id": 121,
                        "name": "snap2",
                        "sync-mode": "full",
                        "avg_read_throughput_bytes": "13.03 MiB/s",
                        "avg_write_throughput_bytes": "24.24 MiB/s",
                        "crawl": {
                            "state": "completed",
                            "duration": "2s"
                        },
                        "datasync_queue_wait": {
                            "state": "complete",
                            "duration": "1s"
                        },
                        "bytes": {
                            "sync_bytes": "60.40 MiB",
                            "total_bytes": "149.94 MiB",
                            "sync_percent": "40.29%"
                        },
                        "files": {
                            "sync_files": 2013,
                            "total_files": 5000,
                            "sync_percent": "40.26%"
                        },
                        "eta": "7s"
                    },
                    "snaps_synced": 2,
                    "snaps_deleted": 0,
                    "snaps_renamed": 0
                }
            }
        }
    }
  }

The mirror daemon marks it back to ``idle``, when the syncing completes.

When ``state`` is ``syncing``, ``current_syncing_snap`` includes the following
progress fields (see :ref:`cephfs_mirror_peer_status_formatting` for how values are
displayed):

.. list-table::
   :widths: 35 65
   :header-rows: 1

   * - Field
     - Description
   * - ``sync-mode``
     - Whether the snapshot is synchronized with a full tree copy (``full``) or incremental snapdiff/blockdiff (``delta``).
   * - ``avg_read_throughput_bytes``
     - Average read rate from the primary filesystem for this snapshot sync. See
       :ref:`Throughput <cephfs_mirror_status_throughput>`.
   * - ``avg_write_throughput_bytes``
     - Average write rate to the remote peer for this snapshot sync. See
       :ref:`Throughput <cephfs_mirror_status_throughput>`.
   * - ``crawl.state``
     - Whether the directory tree walk is ``in-progress`` or ``completed``. While
       ``in-progress``, ``bytes.total_bytes`` and ``files.total_files`` reflect only what
       has been discovered so far and may keep increasing; once ``completed``, those totals
       are fully discovered for this snapshot sync.
   * - ``crawl.duration``
     - Elapsed crawl time so far, or total crawl time once ``crawl.state`` is ``completed``.
       See :ref:`Durations <cephfs_mirror_status_durations>`.
   * - ``datasync_queue_wait.state``
     - Whether the snapshot is still ``waiting`` in the data-sync queue or has started transfer (``complete``).
   * - ``datasync_queue_wait.duration``
     - Elapsed queue wait time so far, or total queue wait time once transfer has started.
       See :ref:`Durations <cephfs_mirror_status_durations>`.
   * - ``bytes.sync_bytes``
     - Amount of file data synchronized so far for this snapshot. See
       :ref:`Data sizes <cephfs_mirror_status_data_sizes>`.
   * - ``bytes.total_bytes``
     - Total file data discovered for this snapshot sync. See
       :ref:`Data sizes <cephfs_mirror_status_data_sizes>`. Increases during the crawl while
       ``crawl.state`` is ``in-progress``; final once ``crawl.state`` is ``completed``.
   * - ``bytes.sync_percent``
     - Percentage of ``total_bytes`` synchronized so far. See
       :ref:`Percentages <cephfs_mirror_status_percentages>`.
   * - ``files.sync_files``
     - Number of files synchronized so far for this snapshot. See
       :ref:`Counts <cephfs_mirror_status_counts>`.
   * - ``files.total_files``
     - Total number of files discovered for this snapshot sync. See
       :ref:`Counts <cephfs_mirror_status_counts>`. Increases during the crawl while
       ``crawl.state`` is ``in-progress``; final once ``crawl.state`` is ``completed``.
   * - ``files.sync_percent``
     - Percentage of ``total_files`` synchronized so far. See
       :ref:`Percentages <cephfs_mirror_status_percentages>`.
   * - ``eta``
     - Estimated time remaining to finish the snapshot sync, or ``calculating...`` until enough
       samples are collected. See :ref:`Durations <cephfs_mirror_status_durations>`.

``last_synced_snap`` includes these additional fields for the last completed snapshot sync
(see :ref:`cephfs_mirror_peer_status_formatting` for how values are displayed):

.. list-table::
   :widths: 35 65
   :header-rows: 1

   * - Field
     - Description
   * - ``crawl_duration``
     - Total time spent walking the directory tree for that snapshot sync. See
       :ref:`Durations <cephfs_mirror_status_durations>`.
   * - ``datasync_queue_wait_duration``
     - Total time the snapshot waited in the data-sync queue before file transfer began. See
       :ref:`Durations <cephfs_mirror_status_durations>`.
   * - ``sync_duration``
     - Total elapsed time for the snapshot sync. See :ref:`Durations <cephfs_mirror_status_durations>`.
   * - ``sync_time_stamp``
     - When the sync finished. See :ref:`Timestamp <cephfs_mirror_status_timestamp>`.
   * - ``sync_bytes``
     - Total file data synchronized for that snapshot. See
       :ref:`Data sizes <cephfs_mirror_status_data_sizes>`.
   * - ``sync_files``
     - Number of files synchronized for that snapshot. See :ref:`Counts <cephfs_mirror_status_counts>`.

When a directory experiences a configured number of consecutive synchronization failures, the
mirror daemon marks it as ``failed``. Synchronization for these directories is retried.
By default, the number of consecutive failures before a directory is marked as failed
is controlled by ``cephfs_mirror_max_consecutive_failures_per_directory`` configuration
option (default: ``10``) and the retry interval for failed directories is controlled via
``cephfs_mirror_retry_failed_directories_interval`` configuration option (default: ``60`` seconds).

E.g., adding a regular file for synchronization would result in failed status::

  $ ceph fs snapshot mirror add cephfs /f0
  $ ceph --admin-daemon /var/run/ceph/cephfs-mirror.asok fs mirror peer status cephfs@360 a2dc7784-e7a1-4723-b103-03ee8d8768f8
  {
    "metrics": {
        "/d0": {
            "peer": {
                "a2dc7784-e7a1-4723-b103-03ee8d8768f8": {
                    "state": "idle",
                    "last_synced_snap": {
                        "id": 121,
                        "name": "snap2",
                        "crawl_duration": "2s",
                        "datasync_queue_wait_duration": "1s",
                        "sync_duration": "44s",
                        "sync_time_stamp": "2026-07-15T12:05:33.600797+0530",
                        "sync_bytes": "149.94 MiB",
                        "sync_files": 5000
                    },
                    "snaps_synced": 3,
                    "snaps_deleted": 0,
                    "snaps_renamed": 0
                }
            }
        },
        "/f0": {
            "peer": {
                "a2dc7784-e7a1-4723-b103-03ee8d8768f8": {
                    "state": "failed",
                    "snaps_synced": 0,
                    "snaps_deleted": 0,
                    "snaps_renamed": 0
                }
            }
        }
    }
  }

This allows a user to add a non-existent directory for synchronization. The mirror daemon
will mark such a directory as failed and retry (less frequently). When the directory is
created, the mirror daemon will clear the failed state upon successful synchronization.

Adding a new snapshot or a new directory in the ``.snap`` directory of the
remote filesystem will result in failed status of the corresponding configured directory.
In the remote filesystem::

  $ ceph fs subvolume snapshot create cephfs subvol1 snap2 group1
  or
  $ mkdir /d0/.snap/snap2

  $ ceph --admin-daemon /var/run/ceph/cephfs-mirror.asok fs mirror peer status cephfs@360 a2dc7784-e7a1-4723-b103-03ee8d8768f8
  {
    "metrics": {
        "/d0": {
            "peer": {
                "a2dc7784-e7a1-4723-b103-03ee8d8768f8": {
                    "state": "failed",
                    "failure_reason": "snapshot 'snap2' has invalid metadata",
                    "last_synced_snap": {
                        "id": 120,
                        "name": "snap1",
                        "crawl_duration": "2s",
                        "datasync_queue_wait_duration": "1s",
                        "sync_duration": "33s",
                        "sync_time_stamp": "2026-07-15T12:00:00.558797+0530",
                        "sync_bytes": "149.94 MiB",
                        "sync_files": 5000
                    },
                    "snaps_synced": 2,
                    "snaps_deleted": 0,
                    "snaps_renamed": 0
                }
            }
        },
        "/f0": {
            "peer": {
                "a2dc7784-e7a1-4723-b103-03ee8d8768f8": {
                    "state": "failed",
                    "snaps_synced": 0,
                    "snaps_deleted": 0,
                    "snaps_renamed": 0
                }
            }
        }
    }
  }

When the snapshot or the directory is removed from the remote filesystem, the mirror daemon will
clear the failed state upon successful synchronization of the pending snapshots, if any.

.. note:: Setting snap-schedule on the remote file system for directories that are being mirrored will
          cause the mirror daemon to report errors like ``invalid metadata``.

.. note:: Treat the remote filesystem as read-only. Nothing is inherently enforced by CephFS.
          But with the right MDS caps, users would not be able to snapshot directories in the
          remote file system.

When mirroring is disabled, the respective ``fs mirror status`` command for the file system
will not show up in command help.

Metrics
-------

CephFS exports mirroring metrics as :ref:`Labeled Perf Counters` for scraping by
monitoring tools (for example Prometheus via ``ceph-exporter``). Operators can inspect
them with the mirror daemon admin socket ``counter dump`` command (see
:ref:`cephfs_mirror_counter_dump`).

Three labeled counter groups are relevant for snapshot mirroring:

- ``cephfs_mirror_mirrored_filesystems`` — per primary file system on a mirror daemon
  (for example ``directory_count``, ``mirroring_peers``).
- ``cephfs_mirror_peers`` — aggregated across all mirrored directories for one peer
  on a file system.
- ``cephfs_mirror_directory`` — per mirrored directory path and peer (new; see
  :ref:`cephfs_mirror_directory_perf_counters`).

The JSON returned by ``fs mirror peer status`` and ``ceph fs snapshot mirror status``
describes the same synchronization state in human-readable form. The
``cephfs_mirror_directory`` counters expose that state as numeric gauges for monitoring
systems.

.. _cephfs_mirror_counter_dump:

Accessing perf counters
~~~~~~~~~~~~~~~~~~~~~~~

On a host running ``cephfs-mirror``::

  $ ceph --admin-daemon /var/run/ceph/cephfs-mirror.asok counter dump

Labeled groups appear as top-level JSON arrays (for example ``"cephfs_mirror_directory": [ ... ]``).
Each array element has a ``labels`` object and a ``counters`` object. Use
``counter schema`` on the same admin socket to list counter names and types.

.. list-table:: Mirror filesystem metrics (``cephfs_mirror_mirrored_filesystems``)
   :widths: 25 25 75
   :header-rows: 1

   * - Name
     - Type
     - Description
   * - mirroring_peers
     - Gauge
     - The number of peers involved in mirroring
   * - directory_count
     - Gauge
     - The total number of directories being synchronized
   * - mirrored_filesystems
     - Gauge
     - The total number of filesystems which are mirrored
   * - mirror_enable_failures
     - Counter
     - Enable mirroring failures

.. list-table:: Peer replication metrics (``cephfs_mirror_peers``)
   :widths: 25 25 75
   :header-rows: 1

   * - Name
     - Type
     - Description
   * - snaps_synced
     - Counter
     - Total snapshots synchronized for this peer on this file system (all directories combined)
   * - sync_bytes
     - Counter
     - The total bytes being synchronized
   * - sync_failures
     - Counter
     - The total number of failed snapshot synchronizations
   * - snaps_deleted
     - Counter
     - The total number of snapshots deleted
   * - snaps_renamed
     - Counter
     - The total number of snapshots renamed
   * - avg_sync_time
     - Gauge
     - The average time taken by all snapshot synchronizations
   * - last_synced_start
     - Gauge
     - The sync start time of the last synced snapshot
   * - last_synced_end
     - Gauge
     - The sync end time of the last synced snapshot
   * - last_synced_duration
     - Gauge
     - The time duration of the last synchronization
   * - last_synced_bytes
     - Counter
     - The total bytes being synchronized for the last synced snapshot

Peer-level counters are labeled with ``source_fscid``, ``source_filesystem``,
``peer_cluster_name``, and ``peer_cluster_filesystem``. They do not include
``peer_uuid`` or ``directory``; use ``cephfs_mirror_directory`` for per-path detail.

.. _cephfs_mirror_directory_perf_counters:

Per-directory replication metrics (``cephfs_mirror_directory``)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``cephfs_mirror_directory`` labeled counter group reports snapshot mirror
progress for a single mirrored directory path toward a single peer. One perf counter
instance is created when a directory is added for mirroring (``fs snapshot mirror add``)
and removed when the directory is removed from the policy.

This matches the per-directory fields under ``metrics/<mirrored-dir-path>/peer/<peer-uuid>``
in ``fs mirror peer status`` (see :ref:`cephfs_mirroring_mgr_snapshot_status`), but uses
raw numeric values suitable for graphs and alerts (bytes per second, seconds, basis points).

**Labels**

Each ``cephfs_mirror_directory`` entry in ``counter dump`` includes:

.. list-table::
   :widths: 30 70
   :header-rows: 1

   * - Label
     - Description
   * - ``source_fscid``
     - File system cluster ID on the primary cluster
   * - ``source_filesystem``
     - File system name on the primary cluster
   * - ``peer_uuid``
     - Mirror peer UUID (disambiguates the same directory path mirrored to multiple peers)
   * - ``peer_cluster_name``
     - Remote cluster name of the peer
   * - ``peer_cluster_filesystem``
     - Remote file system name on the peer
   * - ``directory``
     - Mirrored directory path (for example ``/parent/d1``)

Example (one directory, one peer)::

  $ ceph --admin-daemon /var/run/ceph/cephfs-mirror.asok counter dump
  {
      "cephfs_mirror_directory": [
          {
              "labels": {
                  "source_fscid": "360",
                  "source_filesystem": "cephfs",
                  "peer_uuid": "8a85ab25-70f9-48e9-b82d-56324e75209b",
                  "peer_cluster_name": "site-a",
                  "peer_cluster_filesystem": "backup_fs",
                  "directory": "/parent/d1"
              },
              "counters": {
                  "dir_state": 0,
                  "current_snap_id": 0,
                  "snaps_synced": 1,
                  "last_snap_id": 3,
                  "last_sync_bytes": 157286400,
                  "last_sync_files": 5000,
                  ...
              }
          }
      ]
  }

When exported through ``ceph-exporter``, counter names are prefixed (for example
``ceph_cephfs_mirror_directory_current_sync_bytes``) with label dimensions attached.

**Update frequency**

Counters are not updated on every file read or write. Behavior differs by field group:

- **Current sync gauges** (``current_*``, ``crawl_*``, ``datasync_wait_*``, ``dir_state``
  while syncing): refreshed by the :ref:`per-peer tick thread <cephfs_mirror_tick_thread>`
  for each registered directory, on the interval configured by
  ``cephfs_mirror_tick_interval`` (default ``5`` seconds). Only directories that are
  actively registered for synchronization on this daemon are updated.
- **Last synced gauges** (``last_*``): updated when a snapshot sync completes and when
  a directory is added for mirroring.
- **Summary gauges** (``snaps_synced``, ``snaps_deleted``, ``snaps_renamed``): updated when
  the corresponding per-directory counters change (sync complete, snap delete, snap rename).

**Mapping to ``fs mirror peer status``**

.. list-table::
   :widths: 35 35 30
   :header-rows: 1

   * - Perf counter
     - Admin socket / mgr JSON field
     - Notes
   * - ``dir_state``
     - ``state``
     - ``0`` = idle, ``1`` = syncing, ``2`` = failed (not ``stale``; stale is mgr-only)
   * - ``current_snap_id``
     - ``current_syncing_snap.id``
     - ``0`` when idle or failed
   * - ``current_sync_mode``
     - ``current_syncing_snap.sync-mode``
     - ``0`` = full, ``1`` = delta
   * - ``current_read_bps`` / ``current_write_bps``
     - ``avg_read_throughput_bytes`` / ``avg_write_throughput_bytes``
     - Raw bytes per second (not human-readable strings)
   * - ``crawl_state`` / ``crawl_duration_seconds``
     - ``current_syncing_snap.crawl``
     - See crawl state table below
   * - ``datasync_wait_state`` / ``datasync_wait_duration_seconds``
     - ``current_syncing_snap.datasync_queue_wait``
     - See datasync wait state table below
   * - ``current_sync_bytes`` / ``current_total_bytes`` / ``current_sync_bytes_percent``
     - ``current_syncing_snap.bytes``
     - Percent is basis points (``4029`` = 40.29%)
   * - ``current_sync_files`` / ``current_total_files`` / ``current_sync_files_percent``
     - ``current_syncing_snap.files``
     - Percent is basis points
   * - ``current_eta_valid`` / ``current_eta_seconds``
     - ``current_syncing_snap.eta``
     - ``current_eta_valid``: ``0`` = calculating, ``1`` = ETA available
   * - ``last_snap_id`` and ``last_*_duration_seconds``, ``last_sync_bytes``, ``last_sync_files``
     - ``last_synced_snap``
     - Durations in seconds; bytes are raw counts
   * - ``last_sync_timestamp``
     - ``last_synced_snap.sync_time_stamp``
     - Perf counter is Unix epoch seconds; admin/mgr JSON show ISO-8601 local time
   * - ``snaps_synced`` / ``snaps_deleted`` / ``snaps_renamed``
     - Same field names at directory level
     - Reset on daemon restart or directory reassignment (same as admin socket)

**Directory state (``dir_state``)**

.. list-table::
   :widths: 15 85
   :header-rows: 1

   * - Value
     - Meaning
   * - ``0``
     - Idle — no snapshot is currently being synchronized for this directory
   * - ``1``
     - Syncing — ``current_*`` gauges reflect in-progress snapshot sync
   * - ``2``
     - Failed — directory hit the consecutive failure limit; ``current_*`` gauges are cleared

When ``dir_state`` is ``0`` or ``2``, all ``current_*``, ``crawl_*``, and ``datasync_wait_*``
counters are set to zero.

**Current syncing snapshot counters**

Present while ``dir_state`` is ``1``. Corresponds to ``current_syncing_snap`` in
``fs mirror peer status``.

.. list-table::
   :widths: 30 15 55
   :header-rows: 1

   * - Counter
     - Type
     - Description
   * - ``current_snap_id``
     - Gauge
     - Snapshot ID being synchronized
   * - ``current_sync_mode``
     - Gauge
     - ``0`` = full sync, ``1`` = delta (snapdiff/blockdiff)
   * - ``current_read_bps``
     - Gauge
     - Average primary read throughput in bytes per second for this sync
   * - ``current_write_bps``
     - Gauge
     - Average remote write throughput in bytes per second for this sync
   * - ``crawl_state``
     - Gauge
     - ``0`` = not applicable, ``1`` = in progress, ``2`` = completed
   * - ``crawl_duration_seconds``
     - Gauge
     - Crawl duration in seconds (elapsed while in progress, total when completed)
   * - ``datasync_wait_state``
     - Gauge
     - ``0`` = none, ``1`` = waiting in data-sync queue, ``2`` = transfer started
   * - ``datasync_wait_duration_seconds``
     - Gauge
     - Time in the data-sync queue in seconds
   * - ``current_sync_bytes``
     - Gauge
     - Bytes synchronized so far for this snapshot
   * - ``current_total_bytes``
     - Gauge
     - Total bytes discovered for this snapshot sync
   * - ``current_sync_bytes_percent``
     - Gauge
     - Sync progress in **basis points** (``10000`` = 100.00%)
   * - ``current_sync_files``
     - Gauge
     - Files synchronized so far
   * - ``current_total_files``
     - Gauge
     - Total files discovered for this snapshot sync
   * - ``current_sync_files_percent``
     - Gauge
     - File progress in **basis points**
   * - ``current_eta_valid``
     - Gauge
     - ``0`` = ETA not yet available (``calculating...`` in admin socket), ``1`` = ETA available
   * - ``current_eta_seconds``
     - Gauge
     - Estimated seconds remaining when ``current_eta_valid`` is ``1``

**Last synced snapshot counters**

Updated after each successful snapshot synchronization. Corresponds to
``last_synced_snap`` in ``fs mirror peer status``.

.. list-table::
   :widths: 35 15 50
   :header-rows: 1

   * - Counter
     - Type
     - Description
   * - ``last_snap_id``
     - Gauge
     - Snapshot ID of the last successfully synchronized snapshot
   * - ``last_crawl_duration_seconds``
     - Gauge
     - Directory crawl duration for that sync
   * - ``last_datasync_wait_duration_seconds``
     - Gauge
     - Data-sync queue wait duration for that sync
   * - ``last_sync_duration_seconds``
     - Gauge
     - Total time to synchronize that snapshot
   * - ``last_sync_timestamp``
     - Time
     - Wall-clock time when that sync finished (``utime_t``)
   * - ``last_sync_bytes``
     - Gauge
     - Bytes synchronized for that snapshot
   * - ``last_sync_files``
     - Gauge
     - Files synchronized for that snapshot

**Per-directory snapshot summary counters**

.. list-table::
   :widths: 25 15 60
   :header-rows: 1

   * - Counter
     - Type
     - Description
   * - ``snaps_synced``
     - Gauge
     - Snapshots successfully synchronized since the last counter reset
   * - ``snaps_deleted``
     - Gauge
     - Snapshot deletes propagated to the peer since the last reset
   * - ``snaps_renamed``
     - Gauge
     - Snapshot renames propagated to the peer since the last reset

These counters reset when the mirror daemon restarts or when a directory is reassigned to
another mirror daemon, consistent with ``fs mirror peer status``.

.. _cephfs_mirror_tick_thread:

Per-peer tick thread
~~~~~~~~~~~~~~~~~~~~

Each mirror peer handled by a ``cephfs-mirror`` daemon runs a dedicated tick thread in its
``PeerReplayer``. The thread wakes every :confval:`cephfs_mirror_tick_interval` seconds
(default ``5``), re-reads that option on each iteration so configuration changes take effect
without restarting the daemon, and runs periodic mirroring work.

Currently, the tick thread refreshes the ``current_*``, ``crawl_*``, ``datasync_wait_*``, and
``dir_state`` fields of :ref:`cephfs_mirror_directory_perf_counters` for each directory that
is actively registered for synchronization on the daemon.

Example — set the tick interval to 10 seconds for the mirror daemon user::

  ceph config set client.mirror cephfs_mirror_tick_interval 10

Configuration Options
---------------------

.. confval:: cephfs_mirror_max_concurrent_directory_syncs
.. confval:: cephfs_mirror_max_datasync_threads
.. confval:: cephfs_mirror_distribute_datasync_threads
.. confval:: cephfs_mirror_datasync_files_per_batch
.. confval:: cephfs_mirror_action_update_interval
.. confval:: cephfs_mirror_restart_mirror_on_blocklist_interval
.. confval:: cephfs_mirror_max_snapshot_sync_per_cycle
.. confval:: cephfs_mirror_directory_scan_interval
.. confval:: cephfs_mirror_max_consecutive_failures_per_directory
.. confval:: cephfs_mirror_retry_failed_directories_interval
.. confval:: cephfs_mirror_restart_mirror_on_failure_interval
.. confval:: cephfs_mirror_mount_timeout
.. confval:: cephfs_mirror_perf_stats_prio
.. confval:: cephfs_mirror_tick_interval
.. confval:: cephfs_mirror_blockdiff_min_file_size

Re-adding Peers
---------------

When re-adding (reassigning) a peer to a file system in another cluster, ensure that
all mirror daemons have stopped synchronization to the peer. This can be checked
via the ``fs mirror status`` admin socket command (the *Peer UUID* should not show up
in the command output). Also, it is recommended to purge synchronized directories
from the peer  before re-adding it to another file system (especially those directories
which might exist in the new primary file system). This is not required if re-adding
a peer to the same primary file system it was earlier synchronized from.

Multi-threaded snapshot sync
----------------------------

CephFS mirroring now utilizes a multi-threaded architecture to improve synchronization
performance. The workload is split into two distinct thread pools: a crawler thread pool, which
manages snapshot crawl and a data synchronization thread pool, which handles concurrent file
transfers. Users can fine-tune these operations using configuration parameters:
- ``cephfs_mirror_max_concurrent_directory_syncs``: controls the number of concurrent snapshots being crawled.
- ``cephfs_mirror_max_datasync_threads``: controls the total threads available for data sync.

Separating crawling from data transfer allows snapshot discovery and
progress reporting to continue even while large file transfers are in
flight.


Snapshot Mirroring Checkpoints
-------------------------------

CephFS mirroring supports checkpoints to track the replication status of specific snapshots.
Checkpoints allow you to mark important snapshots and monitor whether they have been successfully
synchronized to the remote site, providing visibility into disaster recovery readiness.

**Key Features:**

- Mark snapshots as checkpoints to track their replication status
- Automatic status detection (created/complete/failed)
- Per-directory tracking with persistent metadata

**Basic Usage:**

.. code-block:: bash

    # Add a checkpoint to a snapshot
    ceph fs snapshot mirror checkpoint add <fs_name> <dir_path> <snap_name>

    # List all checkpoints for a directory
    ceph fs snapshot mirror checkpoint ls <fs_name> <dir_path>

    # Remove a checkpoint
    ceph fs snapshot mirror checkpoint remove <fs_name> <dir_path> <snap_name>

    # Create checkpoint on latest snapshot
    ceph fs snapshot mirror checkpoint now <fs_name> <dir_path>

For detailed information about checkpoint commands, lifecycle, and best practices, see
:doc:`cephfs-mirroring-checkpoints`.

.. _cephfs_mirroring_disaster_recovery:

Disaster recovery and failover
------------------------------

CephFS snapshot mirroring replicates data asynchronously from a primary cluster to a
remote (secondary) cluster. When the primary site fails or you need to switch production
to the remote site, there is **no promote command** (unlike RBD mirroring). Failover is
a **manual cutover**: stop replication from the primary, verify the recovery point on
the remote site, redirect clients to the remote cluster, and optionally restore live
data from a snapshot in ``.snap/``.

Only directories configured with ``ceph fs snapshot mirror add`` are replicated. The
remote live directory is updated incrementally as each snapshot synchronizes; after a
successful sync it reflects that snapshot's contents. Remote snapshots are created under
``<mirrored_dir>/.snap/<snap_name>`` with ``primary_snap_id`` metadata linking them to
the primary snapshot.

Overview
~~~~~~~~

CephFS mirroring is push-based: ``cephfs-mirror`` runs on the primary cluster and writes
to the remote file system. Promoting the remote site therefore means:

#. Quiescing or losing the primary site and stopping mirroring.
#. Choosing a recovery point (the latest completed sync or a specific snapshot).
#. Opening the remote file system to clients and redirecting applications.

There is no automatic failover and no single CLI command to reverse primary/secondary
roles. Treat the remote file system as read-only while mirroring is active (see the note
in :ref:`Mirroring Status<cephfs_mirroring_mirroring_status>`).

Prerequisites, limitations, and data-loss considerations
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

**Prerequisites**

Before attempting failover, ensure:

- Mirroring is enabled, a peer is configured, and the directories you need are added
  for mirroring (``ceph fs snapshot mirror ls <fs_name>``).
- You have administrative access to both clusters (or to the remote cluster, for
  unplanned failover).
- Applications can be stopped or redirected on the primary site (planned failover) or
  are already unavailable (unplanned failover).

**Limitations and data-loss considerations**

.. list-table::
   :widths: 30 70
   :header-rows: 1

   * - Consideration
     - Detail
   * - Recovery scope
     - Only mirrored directory paths are recoverable. Data outside those paths is not
       on the remote site unless separately replicated.
   * - Recovery point objective (RPO)
     - Mirroring is asynchronous. Writes after the last **fully synchronized** snapshot
       are lost. Use :doc:`cephfs-mirroring-checkpoints` and
       ``ceph fs snapshot mirror status`` to identify the last good recovery point.
   * - In-progress synchronization
     - If failover occurs while ``state`` is ``syncing``, the remote live directory may
       be partially updated (the ``ceph.mirror.dirty_snap_id`` extended attribute marks
       an incomplete sync). Prefer a completed snapshot in ``.snap/`` rather than the
       live directory in that case.
   * - Split-brain
     - If both sites accept writes after cutover, data diverges with no automatic merge.
       Only one site should be writable after promotion.
   * - Hard links
     - Hard-linked files are synchronized as separate files.
   * - No automatic failover
     - The entire procedure is manual. Plan and test failover before you need it.
   * - Remote snapshots
     - Manually created snapshots on remote mirrored directories can cause
       synchronization failures. Do not run snap-schedule on remote mirrored paths.

Planned failover
~~~~~~~~~~~~~~~~

Use planned failover when the primary site is healthy and you are switching production
to the remote site in a controlled way.

#. **Quiesce the primary.** Pause applications writing to mirrored paths.
   Optionally, refuse new client sessions on the primary file system::

     ceph fs set <primary_fs> refuse_client_session true

#. **Take a final snapshot.** Mirroring replicates snapshots, not the live
   directory, so writes made after the latest snapshot reach the remote site
   only in a new snapshot. On a client mount of the primary file system, create
   one in each mirrored directory::

     mkdir <mount_point>/<mirrored_dir>/.snap/<final_snap_name>

#. **Confirm synchronization is complete.** On the primary cluster, check per-directory
   status (see :ref:`Directory snapshot sync metrics
   <cephfs_mirroring_mgr_snapshot_status>`)::

     ceph fs snapshot mirror status <primary_fs> [<mirrored_dir_path>]

   For each mirrored directory, verify:

   - ``state`` is ``idle`` (not ``syncing``, ``failed``, or ``stale``).
   - ``current_syncing_snap`` is absent.
   - ``last_synced_snap.name`` is the final snapshot. Note it and
     ``last_synced_snap.sync_time_stamp``: they are the recovery point.

   If you set checkpoints, optionally confirm that they show ``complete``::

     ceph fs snapshot mirror checkpoint ls <primary_fs> <mirrored_dir_path>

#. **Stop mirroring.** Do this only after the final snapshot has synchronized,
   because disabling mirroring stops synchronization. Disable mirroring on the
   primary file system::

     ceph fs snapshot mirror disable <primary_fs>

   Then stop the mirror daemons. On a cluster managed by cephadm, run::

     ceph orch stop cephfs-mirror

   On a cluster that is not managed by cephadm, run::

     systemctl stop 'cephfs-mirror@*'

#. **Promote the remote site.** If ``refuse_client_session`` is set on the remote
   file system, clear it so that clients can connect::

     ceph fs set <remote_fs> refuse_client_session false

   Redirect applications, DNS, Kubernetes PVs, or NFS exports to the remote cluster's
   Monitors and file system.

#. **Recover data.** If the last sync completed cleanly, the live mirrored directories
   already reflect ``last_synced_snap`` (see `Recover to the latest synchronized
   snapshot`_). Run the
   :ref:`verification checklist <cephfs_mirroring_failover_verification>` before
   resuming production traffic.

Unplanned failover
~~~~~~~~~~~~~~~~~~

Use unplanned failover when the primary site is unavailable and you must cut over
immediately.

#. **Promote the remote site.** If ``refuse_client_session`` is set on the remote
   file system, clear it so that clients can connect::

     ceph fs set <remote_fs> refuse_client_session false

   Redirect clients to the remote cluster as soon as possible.

#. **Choose a recovery point.**

   - If the primary was reachable recently and ``ceph fs snapshot mirror status`` showed
     ``state: idle`` for all mirrored directories, the live directory likely reflects
     the latest synchronized snapshot.
   - If a sync was in progress at failure time, or you are unsure, **do not trust the
     live directory**. Restore from a known-good snapshot in ``.snap/`` (see
     :ref:`Recover to a user-selected snapshot
     <cephfs_mirroring_failover_selected_snap>`).

#. **Verify before resuming production.** Follow the :ref:`verification checklist
   <cephfs_mirroring_failover_verification>`.

Recover to the latest synchronized snapshot
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When the last snapshot synchronization completed successfully (``state: idle`` and no
``current_syncing_snap``), the **live mirrored directory on the remote site already
matches** ``last_synced_snap``. No additional restore step is required to recover to
that point.

Verify on the remote cluster from a client mount::

  ls <mount_point>/<mirrored_dir>/.snap/

The newest snapshot name should match ``last_synced_snap.name`` reported on the primary
before failover. Spot-check file counts, sizes, or application-level consistency before
allowing writes.

.. note:: The live directory is only guaranteed to match the latest sync when that sync
          finished cleanly. After an unplanned failover with a sync in progress, use
          :ref:`Recover to a user-selected snapshot
          <cephfs_mirroring_failover_selected_snap>` instead.

.. _cephfs_mirroring_failover_selected_snap:

Recover to a user-selected snapshot
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use this procedure when you need an older recovery point (for example a checkpointed
end-of-day snapshot) or when the live directory may be inconsistent.

#. **Identify the target snapshot** on a client mount of the remote file system::

     ls <mount_point>/<mirrored_dir>/.snap/

   Pick ``<target_snap_name>``. If mirroring is still enabled on the primary and you
   set checkpoints, confirm that the snapshot was replicated::

     ceph fs snapshot mirror checkpoint ls <primary_fs> <mirrored_dir_path>

   Checkpoints with status ``complete`` identify snapshots known to have reached the
   remote site. See :doc:`cephfs-mirroring-checkpoints`.

#. **Quiesce writes.** Stop all writes to the affected mirrored paths on the remote
   site.

#. **Restore live data from the snapshot.** CephFS does not provide an in-place
   directory rollback for generic paths. Copy from the snapshot view into the live
   directory.

   Partial restore (specific files or directories)::

     cp -a <mount_point>/<mirrored_dir>/.snap/<target_snap_name>/<path> \
           <mount_point>/<mirrored_dir>/<path>

   Full directory restore (**destructive** — replaces live content with snapshot
   content)::

     rsync -a --delete \
       <mount_point>/<mirrored_dir>/.snap/<target_snap_name>/ \
       <mount_point>/<mirrored_dir>/

   Repeat for each mirrored directory that requires rollback.

   After the copy completes, resume writes on the restored paths.

.. warning:: ``rsync --delete`` removes files present in the live directory but absent
             from the selected snapshot. Test restore procedures in a non-production
             environment when possible.

.. _cephfs_mirroring_failover_verification:

Verification checklist
~~~~~~~~~~~~~~~~~~~~~~

After promotion, verify the following before resuming production traffic:

**Recovery point**

- Planned failover: the newest snapshot in each mirrored directory on the remote site
  is the ``last_synced_snap.name`` that you noted before you disabled mirroring.
- Unplanned failover: the snapshot that you chose as the recovery point exists on the
  remote site.

**Remote file system health**

::

  ceph fs status <remote_fs>
  ceph health detail

**Snapshot inventory**

For each mirrored directory on a client mount::

  ls <mount_point>/<mirrored_dir>/.snap/

Confirm ``<target_snap_name>`` exists and content looks correct when restoring from a
specific snapshot.

**Data validation**

- Compare file counts and sizes against known-good baselines.
- Run application-level consistency checks (database integrity, checksums, and so on).
- Confirm that ``refuse_client_session`` is not among the flags that
  ``ceph fs get <remote_fs>`` reports, and that clients can mount the file system,
  read, and write.

Failback
~~~~~~~~

CephFS mirroring does not provide automatic failback. After the original primary site
recovers:

#. Do **not** allow writes on both sites at the same time.
#. Decide whether to re-establish mirroring from the new primary (former remote) back to
   the old site, or to perform a one-time bulk copy.
#. When re-adding a peer or reversing roles, stop all mirror daemons first and consider
   purging synchronized directories on the re-added peer as described in
   `Re-adding Peers`_.
#. Cut clients back to the original primary only after synchronization is verified.

RPO/RTO planning
~~~~~~~~~~~~~~~~

Use :doc:`snapshot mirroring checkpoints <cephfs-mirroring-checkpoints>` to mark
critical snapshots (for example application-consistent or end-of-day snapshots) and
monitor whether they reach the remote site before you rely on them for failover.

- **RPO**: Determined by the last fully synchronized snapshot (``last_synced_snap`` in
  ``ceph fs snapshot mirror status``). Mark important snapshots as checkpoints and
  confirm they reach status ``complete`` before a disaster.
- **RTO**: Depends on how quickly you can quiesce the primary (planned failover),
  redirect clients, and optionally restore from ``.snap/``. Test the full procedure
  periodically.

For checkpoint commands, lifecycle, and best practices, see
:doc:`cephfs-mirroring-checkpoints`.
