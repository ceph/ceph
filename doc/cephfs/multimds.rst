.. _cephfs-multimds:

Configuring multiple active MDS daemons
---------------------------------------

*Also known as: multi-mds, active-active MDS*

Each CephFS file system is configured for a single active MDS daemon
by default.  To scale metadata performance for large scale systems, you
may enable multiple active MDS daemons, which will share the metadata
workload with one another.

When should I use multiple active MDS daemons?
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

You should configure multiple active MDS daemons when your metadata performance
is bottlenecked on the single MDS that runs by default. To tell whether that is
in fact the bottleneck, see :doc:`/cephfs/mds-phase-times`, which reports how
much of the wall clock a rank spends holding ``mds_lock`` and on what.

Adding more daemons may not increase performance on all workloads.  Typically,
a single application running on a single client will not benefit from an
increased number of MDS daemons unless the application is doing a lot of
metadata operations in parallel.

Workloads that typically benefit from a larger number of active MDS daemons
are those with many clients, perhaps working on many separate directories.


Increasing the MDS active cluster size
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Each CephFS file system has a *max_mds* setting, which controls how many ranks
will be created.  The actual number of ranks in the file system will only be
increased if a spare daemon is available to take on the new rank. For example,
if there is only one MDS daemon running, and max_mds is set to two, no second
rank will be created. (Note that such a configuration is not Highly Available
(HA) because no standby is available to take over for a failed rank. The
cluster will complain via health warnings when configured this way.)

Set ``max_mds`` to the desired number of ranks.  In the following examples
the "fsmap" line of "ceph status" is shown to illustrate the expected
result of commands.

::

  <fsname> - 0 clients
  ====
  RANK  STATE          MDS            ACTIVITY     DNS    INOS   DIRS   CAPS
   0    active      <mds1>          Reqs:    0 /s  5398   5399     92      0
    
  
  ceph fs set <fs_name> max_mds 2
  
  <fsname> - 0 clients
  ====
  RANK  STATE          MDS            ACTIVITY     DNS    INOS   DIRS   CAPS
   0    active      <mds1>          Reqs:    0 /s  5398   5399     92      0
   1    active      <mds2>          Reqs:    0 /s    10     13     11      0

The newly created rank (1) will pass through the 'creating' state
and then enter this 'active state'.

Standby daemons
~~~~~~~~~~~~~~~

Even with multiple active MDS daemons, a highly available system **still
requires standby daemons** to take over if any of the servers running
an active daemon fail.

Consequently, the practical maximum of ``max_mds`` for highly available systems
is at most one less than the total number of MDS servers in your system.

To remain available in the event of multiple server failures, increase the
number of standby daemons in the system to match the number of server failures
you wish to withstand.

Decreasing the number of ranks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Reducing the number of ranks is as simple as reducing ``max_mds``:

::
    
  <fsname> - 0 clients
  ====
  RANK  STATE          MDS            ACTIVITY     DNS    INOS   DIRS   CAPS
   0    active      <mds1>          Reqs:    0 /s  5398   5399     92      0
   1    active      <mds2>          Reqs:    0 /s    10     13     11      0
  
  ceph fs set <fs_name> max_mds 1
  
  
  <fsname> - 0 clients
  ====
  RANK  STATE          MDS            ACTIVITY     DNS    INOS   DIRS   CAPS
   0    active      <mds1>          Reqs:    0 /s  5398   5399     92      0

The cluster will automatically stop extra ranks incrementally until ``max_mds``
is reached.

See :doc:`/cephfs/administration` for more details which forms ``<role>`` can
take.

Note: stopped ranks will first enter the stopping state for a period of
time while it hands off its share of the metadata to the remaining active
daemons.  This phase can take from seconds to minutes.  If the MDS appears to
be stuck in the stopping state then that should be investigated as a possible
bug.

If an MDS daemon crashes or is killed while in the ``up:stopping`` state, a
standby will take over and the cluster Monitors will again try to stop
the daemon.

When a daemon finishes stopping, it will respawn itself and go back to being a
standby.


.. _cephfs-drain:

Draining a rank
~~~~~~~~~~~~~~~

Drain a rank before you replace or upgrade its MDS daemon. A rank that drains
moves its metadata to the other ranks while the file system continues to serve
clients. When the drain is complete, the rank has no MDS daemon, no metadata,
and an empty journal. A standby daemon can then start the rank quickly,
because the standby daemon has no journal to replay. An operator, or a tool,
runs the drain commands.

The Monitors keep two sets of ranks for each file system:

- The *draining set* holds the ranks that you asked to drain. A rank stays in
  the draining set until you clear the drain. Each rank in the draining set is
  also in the ``in`` set. Rank 0 can be in the draining set.
- The *drained set* holds the ranks whose drain is complete. A drained rank
  stays in the ``in`` set, but no MDS daemon holds it. A drained rank is not
  failed, so the file system is not degraded. Rank 0 is different: drained
  rank 0 keeps its MDS daemon in ``up:draining`` (see
  :ref:`cephfs-drain-rank-0`).

No standby daemon takes a rank that is in the draining set and in the drained
set. ``ceph fs dump`` and ``ceph fs get <fs_name>`` show the two sets as
``draining`` and ``drained``. ``ceph fs status`` shows a rank in
``up:draining`` with the state ``draining``, and a drained rank with the state
``drained``. It shows drained rank 0 with the state ``drained`` and the name of
its MDS daemon. ``ceph -s`` and ``ceph mds stat`` show the number of drained
ranks with no MDS daemon, for example::

    mds: 2/3 daemons up (1 drained), 2 standby

Drained rank 0 is not in this number, because its MDS daemon is up.

While a rank is in the draining set or in the drained set, the health warning
``FS_WITH_DRAINING_RANK`` occurs (see :ref:`cephfs-health-messages`).

The ``ceph fs drain`` command has these requirements:

- All Monitors must run Vampire or later. Otherwise, the command fails with
  ``EPERM``.
- All MDS daemons that hold a rank of the file system, or follow one in
  standby-replay, must run Vampire or later. Otherwise, the command fails with
  ``EOPNOTSUPP``.
- The rank must be a number from 0 to 255, and the rank must exist.
  Otherwise, the command fails with ``EINVAL`` or ``ENOENT``.
- The rank must not be in the ``up:creating``, ``up:starting``, or
  ``up:stopping`` state. Otherwise, the command fails with ``EBUSY``. Retry the
  command when a rank in ``up:creating`` or ``up:starting`` is active. A rank
  in ``up:stopping`` leaves the file system and needs no drain.
- For a rank other than 0, no higher rank can be in ``up:stopping`` or at or
  above ``max_mds``. Otherwise, the command fails with ``EBUSY``. Retry the
  command when the higher ranks are stopped.
- One other rank must be able to take metadata. Otherwise, the command fails
  with ``EINVAL``. Such a rank has these properties:

  - It is in the ``in`` set, and it is lower than ``max_mds``.
  - It is not in the draining set or in the drained set.
  - It is not damaged, and its MDS daemon is not in ``up:stopping`` or
    ``up:draining``.

  A failed rank and a rank in a recovery state can take metadata. A rank
  that has no MDS daemon and is not failed, for example after ``ceph mds
  rmfailed``, cannot take metadata. A standby daemon takes such a rank only
  when ``max_mds`` is larger than the number of ranks in the ``in`` set.
- To drain rank 0, the file system must have the incompat feature
  ``fragmented root directory``. Otherwise, the command fails with
  ``EOPNOTSUPP``. A drain of another rank does not need this feature.

You can drain rank 0 and other ranks at the same time, if one rank remains
that can take metadata.

``ceph fs drain`` of a rank that drains, or of a drained rank that is held,
does nothing and returns 0. If you cleared the drain of a drained rank, and
no standby daemon started the rank yet, ``ceph fs drain`` holds the rank
drained again.
``ceph fs clear-drain`` of a rank that is not in the draining set does nothing
and returns 0. ``ceph fs clear-drain`` of a rank that does not exist fails with
``ENOENT``.

Clients and MDS daemons older than Vampire see ``up:draining`` as
``up:stopping``. They see rank 0 in ``up:draining`` as ``up:active``.

To replace the MDS daemon of a rank other than 0, do these steps. For rank 0,
see :ref:`cephfs-drain-rank-0`.

#. Drain the rank:

   .. prompt:: bash #

      ceph fs drain <fs_name> <rank>

   The Monitors move the MDS daemon of the rank from ``up:active`` to
   ``up:draining``. In ``up:draining``, the MDS daemon continues to serve its
   clients. It exports all its subtrees to the other ranks and moves its stray
   entries to rank 0. Then it closes its client sessions and flushes its
   journal, like an MDS daemon in ``up:stopping``. The stray entries go only
   to rank 0, so the drain does not finish while the MDS daemon of rank 0 is
   not in ``up:active`` or ``up:draining``. When clients write in the
   directories of the rank, the drain can take minutes (see `Clients during a
   drain`_).

   If the rank is failed, the standby daemon that takes the rank goes through
   the recovery states and then to ``up:draining``. The rank does not go to
   ``up:active``.

#. Wait until the drain is complete. ``ceph fs status`` shows the rank with
   the state ``drained``, and ``ceph fs dump`` shows the rank in the
   ``drained`` set. The Monitors write a cluster log message of this form::

      daemon mds.<name> finished draining rank <rank> in filesystem <fs_name>; rank stays drained until 'ceph fs clear-drain'

   If you cleared the drain before the end, the message ends with ``drain was
   cleared, a standby daemon will start the rank``. If the file system is not
   joinable, it ends with ``drain was cleared, no standby daemon starts the
   rank while the file system is not joinable``. If the rank is not lower
   than ``max_mds``, the message ends with ``the monitor stops the rank when
   it is the highest rank``. The MDS daemon that drained the rank restarts and
   becomes a standby daemon.

   If a different rank is in ``up:resolve``, ``up:reconnect``, or
   ``up:rejoin`` at the end of the drain, the Monitors keep the rank in
   ``up:draining`` until no rank is in these states. The recovering rank
   waits for each rank that was up when it started ``up:resolve``. The MDS
   daemon takes part in the recovery, and then the rank is drained.

   If the MDS daemon fails at the end of the drain, a standby daemon takes
   the rank. If the new daemon finds metadata of the rank in the journal and
   the drain is still requested, it drains the rank again, and the message
   is the same. If the new daemon finds no metadata, it reports the rank as
   drained at once. Then the message starts with ``daemon mds.<name>
   recovered rank <rank> in filesystem <fs_name> with no metadata; rank is
   now drained``. If you cleared the drain, it ends with ``a standby daemon
   will start the rank``, or with ``no standby daemon starts the rank while
   the file system is not joinable``.

   .. note:: In rare cases, a different rank stays in ``up:rejoin`` after
      this message. Fail that rank:

      .. prompt:: bash #

         ceph mds fail <fs_name>:<rank>

      A new MDS daemon then takes the rank and recovers it. The same can
      occur after a rank stops.

#. Do the maintenance. For example, upgrade or replace the MDS daemon.

#. Clear the drain:

   .. prompt:: bash #

      ceph fs clear-drain <fs_name> <rank>

   The Monitors give the rank to a standby daemon when no other rank of the
   file system is failed, damaged, in a recovery state, or in
   ``up:creating``, ``up:starting``, or ``up:stopping``, and no rank other
   than 0 is in ``up:draining``.
   Until then, the rank stays drained. The standby daemon starts the rank in
   ``up:starting``, and then the rank goes to ``up:active``.

If you clear the drain while the MDS daemon is in ``up:draining``, the MDS
daemon finishes the drain. Then a standby daemon starts the rank, with the
same condition.

A drain, or a stop after a lower ``max_mds``, can take longer while the file
system is busy. If an export cannot get its locks, the rank cancels the
export. The rank tries the export again at the next tick, which is 5 seconds
by default (``mds_tick_interval``). When clients write in the directories that
leave the rank, a drain or a stop can take minutes. The rank tries each export
again, and the drain ends.

Clients during a drain
~~~~~~~~~~~~~~~~~~~~~~

- A rank in ``up:draining`` continues to serve the clients that have a
  session with it.
- A rank other than 0 in ``up:draining`` accepts a new client session while
  it owns a subtree that is not a removed directory. A client of this release
  sends a request to an active rank first. It opens a session with the
  draining rank only after an active rank forwards the request to that rank.
- A kernel client, and a ceph-fuse or libcephfs client older than Vampire,
  see a rank other than 0 in ``up:draining`` as ``up:stopping``. These clients
  can select the rank directly.
- A rank other than 0 in ``up:draining`` accepts no new session when it
  owns no subtree other than a removed directory. It also accepts no new
  session after it caps its journal at the end of the drain. A rank other
  than 0 in ``up:stopping`` has the same rule. The rank then moves its stray
  entries, closes its sessions, and flushes its journal. Then it waits until
  its purge queue is empty. These steps usually take some seconds. If the
  purge queue has many files to purge, the steps can take minutes. While
  the rank waits for its purge queue, it writes the message ``waiting for
  purge queue`` to the cluster log at each tick.
- A ``ceph-fuse`` or libcephfs client of this release does not select such a
  rank: it sends the request to an active rank.
- A kernel client can select such a rank. For example, a new mount selects
  a rank at random. A rank in ``up:draining`` answers the session request,
  but it opens no session: it keeps no state of the client and writes
  nothing to its journal. The rank sends each request of the client to rank
  0, and rank 0 sends the request to the rank that owns the metadata. Thus
  each such request takes one more round trip. If rank 0 sends a request
  back to the rank, the rank forwards the request again. The rank drops a
  request that it forwarded 2 times. The request then waits until the rank
  tells the client that the session is closed. The rank tells these clients
  at each tick at the end of the drain. A session that opens after the last
  of these ticks can get no such message. This interval is at most one tick
  (:confval:`mds_tick_interval`, 5 seconds by default).
  ``ceph tell mds.<fs_name>:<rank> session ls`` does not show these clients.
  These perf counters of the section ``mds_server`` count them:

  - ``redirect_session_open``: the sessions that the rank answered.
  - ``redirect_request_forward``: the requests that the rank forwarded.
  - ``redirect_request_drop``: the replayed requests that the rank dropped.
  - ``redirect_request_loop_drop``: the requests that the rank dropped
    after 2 forwards.
  - ``redirect_session_close``: the sessions that the rank closed.
  - ``redirect_sessions``: the number of these sessions now.

  The option :confval:`mds_drain_redirect_session_open` (default ``true``)
  controls this answer.
- If :confval:`mds_drain_redirect_session_open` is ``false``, a rank in
  ``up:draining`` drops the session request of such a client, and the
  client waits. A rank in ``up:stopping`` always drops the request. The wait
  does not end when the rank is drained: a drained rank stays in the MDS map
  below ``max_mds``, so the kernel client keeps the session request. A
  request of a mounted kernel client waits until the rank is active again,
  for example after you run ``ceph fs clear-drain`` and a standby daemon
  starts the rank. A new mount waits at most for the ``mount_timeout``
  option of the mount (60 seconds by default). If the rank is not active
  again in this time, the mount fails with a timeout. For a rank in
  ``up:stopping``, the wait ends when the rank is stopped.
- Rank 0 serves clients in ``up:draining`` as in ``up:active``, also after
  its drain is complete. It accepts new client sessions, and a client of this
  release can select it as an active rank. A kernel client, and a ceph-fuse
  or libcephfs client older than Vampire, see rank 0 as ``up:active``.
- A client that writes in a directory that moves to another rank can wait some
  seconds one time. The same occurs for each export of a subtree.
- At the end of the drain, a rank other than 0 closes its client sessions. A
  request of ``ceph-fuse`` or libcephfs of Vampire or later usually waits for
  a short time.
- ``ceph-fuse`` and libcephfs clients older than Vampire do not know the
  drained set. This includes NFS-Ganesha and other libcephfs applications.
  The cause is the MDS map: a drained rank is in the ``in`` set, and no MDS
  daemon holds it. For such a client, the drained rank is a rank with no MDS
  daemon, as after a failure with no standby daemon. No standby daemon takes
  the rank until you clear the drain. Drained rank 0 keeps its MDS daemon, so
  these clients do not wait for rank 0.

  Most requests go to the rank that owns the inode or the directory, and the
  drain does not affect them. A request selects the drained rank, and waits,
  in these cases:

  - The client has an old record of a directory fragment on the rank, from
    the time before the fragment moved.
  - The client selects a rank at random from the number of ranks in the
    ``in`` set. It does this for the lookups by inode number, for example of
    NFS-Ganesha, for the lookup of a parent directory, and for the lookup of
    the name of an inode.
  - A libcephfs application starts with a session reclaim
    (``ceph_start_reclaim()``). The reclaim opens a session with each rank in
    the ``in`` set, one rank after the other.

  The request waits until you run ``ceph fs clear-drain`` and a standby daemon
  is active in the rank. No data is lost. The other requests of the client
  continue. The MDS daemons do not get the request that waits, so they report
  no slow request for it: the application waits in a file system operation.
  Before you keep a rank drained for
  more than a short time, upgrade these clients or unmount them. To find
  them, run ``ceph tell mds.<fs_name>:<rank> session ls`` for each rank and
  read ``client_metadata.ceph_version``.

  A ``ceph-fuse`` or libcephfs client of Vampire or later reads the drained
  set. It does not wait for a drained rank with no MDS daemon: it removes the
  rank from its record of the directory fragments, or it sends the request to
  a different rank that is up. Its session reclaim does not open a session
  with such a rank. It uses drained rank 0 as a rank that is up.
- An application that starts with a session reclaim (``ceph_start_reclaim()``,
  for example NFS-Ganesha) opens a session with each rank. A rank other than 0
  that drains or stops accepts the session while it owns a subtree that is
  not a removed directory. After that, a rank in ``up:draining`` answers the
  session request and the reclaim as above, with no session. Usually the
  reclaim then does not wait. But if the rank closes the session at the end
  of the drain before the reclaim arrives, the reclaim waits with no end (see
  the next item). A rank in ``up:stopping``, or a rank in ``up:draining`` with
  :confval:`mds_drain_redirect_session_open` set to ``false``, drops the
  session request. Then the reclaim waits until the rank is drained or
  stopped. This usually takes some seconds. Rank 0 in ``up:draining``
  accepts the session, also when rank 0 is drained. Rank 0 in
  ``up:stopping`` accepts no session.
- If the rank closes the session of a reclaim after it accepted the session
  and before it sends the reclaim reply, the reclaim waits with no end. If
  the start of such an application does not end after a drain or a stop,
  restart the application.
- ``ceph fs subvolume evict`` works while a rank drains.

**Kernel client**: The kernel client was not tested with drains in the
development of this feature. The kernel client does not know
``up:draining`` and the drained set. In the MDS map that the kernel client
gets, a rank other than 0 that drains is in ``up:stopping``, and a drained
rank is a rank with no MDS daemon. Rank 0 in ``up:draining`` is in
``up:active`` in that map, also when rank 0 is drained, so the kernel client
uses rank 0 as an active rank. The expected behavior is this: a kernel client
selects a rank at random for a new mount, also a rank in ``up:stopping``. A
rank in ``up:draining`` answers the session request also when it has no
subtree left, so the mount does not wait (see above). The mount waits if the
rank has no subtree left and is in ``up:stopping``, or is in ``up:draining``
with :confval:`mds_drain_redirect_session_open` set to ``false``. The mount
also waits if the rank is rank 0 in ``up:stopping``. A request that selects a
drained rank waits as for an older ``ceph-fuse`` client (see above). The
requirement for the kernel client is this: do not select a rank in
``up:stopping`` or a rank with no MDS daemon at random.

Limits of a drain
~~~~~~~~~~~~~~~~~

- A drain or a stop of a rank waits while a subvolume under quarantine is a
  subtree of the rank (see :doc:`fs-volumes`). The drain continues when you
  disable the quarantine.
- While a rank other than 0 is in ``up:draining``, the automatic balancer
  (``balance_automate``) moves no subtree on any rank. A rank in
  ``up:stopping`` has the same effect. Export pins and the drain itself are
  not affected. A ``ceph.dir.bal.mask`` or ``bal_rank_mask`` also still moves
  a directory whose rank is not in the mask: this move does not wait for the
  load of the ranks.
- A rank that drains (rank 0 included) or that is in ``up:stopping`` sends a
  directory with a mask (``ceph.dir.bal.mask`` or ``bal_rank_mask``) to a
  rank of the mask (see `Destinations of the subtrees`_). If no rank of the
  mask can take metadata, the directory goes to a different rank, and that
  rank sends it on when a rank of the mask can take metadata. The rank that
  leaves uses the mask in its cache, which can be some seconds older than a
  change of the mask with ``setfattr``. Then the directory can go to a rank
  of the old mask. That rank sends the directory on if the rank is not in the
  new mask. A rank sends a directory on only if the directory is not empty.
- A drain of a rank other than 0, or a stop after a lower ``max_mds``, can
  wait while clients create and remove the same file names in a directory
  that the rank exported. The rank keeps copies of these directory entries
  in its cache, and it cannot leave while it has them. The drain or the stop
  ends a few seconds after this load stops. To end the wait, stop the load in
  that directory. ``ceph fs clear-drain`` does not end the wait: the MDS
  daemon finishes the drain first.
- A quiesce set can delay a drain (see :ref:`cephfs-drain-quiesce`).
- If an MDS daemon of an older release holds a rank in the draining set, the
  drain does not start. The health warning ``FS_WITH_DRAINING_RANK`` shows
  this case. This occurs when a standby daemon of an older release takes the
  rank after ``ceph fs drain``, for example after a failover, or when the file
  system had no MDS daemon when you ran the command. The command examines
  only the daemons that hold a rank or follow a rank in standby-replay.
  Upgrade all MDS daemons, also the standby daemons, before you drain a rank.
- A ``ceph-fuse`` or libcephfs client older than Vampire can wait on a drained
  rank until the drain is cleared (see `Clients during a drain`_).
- A drained rank whose drain is cleared waits while a different rank is
  failed, damaged, in a recovery state, or in ``up:creating``,
  ``up:starting``, or ``up:stopping``, or while a rank other than 0 is in
  ``up:draining``. In a rolling restart, wait until a rank is ``up:active``
  before you drain the next rank.
- If two ranks fail and only one standby daemon is available, the standby
  daemon takes one rank, and that rank waits in ``up:resolve`` for the other
  failed rank. A rank that finishes its drain during this time stays in
  ``up:draining`` (see `Draining a rank`_), so its MDS daemon cannot take the
  other failed rank. The recovery waits until another standby daemon is
  available.
- While a rank other than 0 is in ``up:draining``, the Monitors assign no new
  standby-replay daemon, and they do not replace a daemon with a standby that
  has a better ``mds_join_fs`` affinity. A rank in ``up:stopping`` has the
  same effect. A failed rank still gets a standby daemon. Rank 0 in
  ``up:draining`` does not have this effect. The Monitors can replace the MDS
  daemon of rank 0 in ``up:draining`` with a standby daemon that has a better
  affinity. The new MDS daemon drains rank 0 again.
- A drain does not let the file system accept an MDS daemon that has a new
  incompat feature. A drained rank is in the ``in`` set. To upgrade to a
  release that adds an incompat feature, use the procedure in
  :doc:`upgrading` (reduce ``max_mds`` to 1).
- A drain can stop a ``cephadm`` upgrade (see :doc:`/cephadm/upgrade`).
  Without the ``fail_fs`` option, the upgrade sets ``max_mds`` to 1. This
  command fails with ``EBUSY`` while rank 0 drains or is drained, and in the
  other cases of the list below. The upgrade then pauses with the health
  error ``UPGRADE_EXCEPTION``, and ``ceph health detail`` shows the text of
  the Monitor. With the ``fail_fs`` option, the upgrade waits at most 10
  minutes until each rank in the ``in`` set is ``up:active``. A drained rank
  has no MDS daemon, and the MDS daemon of rank 0 stays in ``up:draining``.
  The upgrade then pauses with the same health error. Clear each drain, also
  the drain of rank 0, before you start a ``cephadm`` upgrade. If the upgrade
  paused, clear the drain, wait until the rank is ``up:active``, and run
  ``ceph orch upgrade resume``.
- ``cephadm`` treats an MDS daemon as active only in ``up:active``. While
  rank 0 is in ``up:draining``, ``cephadm`` can select the MDS daemon of rank
  0 when it removes MDS daemons, for example after you lower the count of the
  MDS service or remove a host. Rank 0 then fails over to a standby daemon,
  and the new MDS daemon drains rank 0 again. Do not change the placement of
  the MDS service while rank 0 drains.

While a rank is in the draining set or in the drained set, the other ranks
send no metadata to the rank:

- The balancer does not move metadata to the rank.
- An export pin (``ceph.dir.pin``) to the rank waits until the rank can take
  metadata again. The pin does not change.
- Ephemeral pins (see :ref:`cephfs-ephemeral-pinning`) select only the other
  ranks.
- A ``ceph.dir.bal.mask`` or ``bal_rank_mask`` (see
  :ref:`balancer on specific ranks <bal-rank-mask>`) moves a directory whose
  rank is not in the mask to the lowest rank of the mask that is lower than
  ``max_mds`` and is not in the draining set or the drained set. If no rank of
  the mask fits, the directory waits on its current rank. If this lowest rank
  is not active, for example damaged, failed with no standby daemon, or still
  in ``up:draining`` after ``ceph fs clear-drain``, the directory waits on its
  current rank until the lowest rank of the mask is active. The mask does not
  change. A rank
  that drains or stops uses a different rule (see
  `Destinations of the subtrees`_).
- The only exception is the directory fragment of a removed directory. It
  goes to the rank that holds the stray entry of the directory, also while
  that rank drains (see `Destinations of the subtrees`_).

After you clear the drain, the pins move their directories back to the rank.
A mask moves a directory back only if the current rank of the directory is not
in the mask. Then the directory goes to the lowest rank of the mask. For
example, a directory with the mask ``1,2`` that went to rank 2 while rank 1
drained stays on rank 2. Only the balancer can move its load back to rank 1.
As for a pin, a mask moves a directory only while ``mds_bal_export_pin`` is
``true``, and only if the MDS has an entry of the directory in its cache.

The drain sets have these effects on other commands:

- A drained rank stays in the ``in`` set. The file system does not start a new
  rank in its place, and the ``MDS_UP_LESS_THAN_MAX`` health warning does not
  occur.
- ``ceph fs set <fs_name> max_mds <n>`` fails with ``EBUSY`` if a rank drains
  or is drained, and no rank lower than ``<n>`` can take metadata. A rank whose
  MDS daemon is still in ``up:draining`` after ``ceph fs clear-drain`` also
  counts as a rank that drains. Clear a drain first.
- ``ceph fs set <fs_name> max_mds <n>`` and ``ceph fs set <fs_name> down
  true`` fail with ``EBUSY`` if a rank that must stop is higher than a rank
  other than 0 that drains or is drained. Clear the drain of the lower rank.
  Wait until the rank is ``up:active``. Then run the command again. ``ceph fs
  fail`` has no such limit. A rank whose MDS daemon is still in
  ``up:draining`` after ``ceph fs clear-drain`` also counts. If a quiesce set
  holds that rank, release or cancel the quiesce set, or use ``ceph fs fail``.
- If a lower ``max_mds`` stops a drained rank, the rank stops immediately: the
  Monitors remove it from the ``in`` set and from the drain sets.
- If a lower ``max_mds`` stops an active rank in the draining set, the rank
  goes to ``up:stopping``. At the end of the stop, the Monitors remove the
  rank from the draining set.
- If no rank must stop above such a rank, ``ceph fs set <fs_name> down true``
  stops all ranks and clears all drains of the file system.
- ``ceph fs set <fs_name> joinable false`` does not change the draining set
  and the drained set.
- ``ceph fs fail <fs_name>`` does not change the draining set. The command
  fails the MDS daemon of each rank. A drained rank other than 0 has no MDS
  daemon, and it stays in the drained set. Drained rank 0 leaves the drained
  set when its MDS daemon fails, and it stays in the draining set. When the
  file system is joinable again, the new MDS daemon of rank 0 drains rank 0
  again.

Destinations of the subtrees
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A rank that drains (rank 0 included) or that is in ``up:stopping`` sends
each of its subtrees to a different rank. In this section, a rank can take
metadata if it is ``up:active`` and is not in the draining set or the
drained set. The rank selects the destination of a subtree in this order:

#. An export pin (``ceph.dir.pin``) of the directory or of a parent
   directory: the rank of the pin, if that rank can take metadata. A rank
   other than 0 also uses the pin only if the rank of the pin is lower than
   ``max_mds``.
#. An ephemeral pin (see :ref:`cephfs-ephemeral-pinning`): the rank of its
   hash, if that rank can take metadata.
#. The ``ceph.dir.bal.mask`` or ``bal_rank_mask`` of a directory with no
   pin, while ``mds_bal_export_pin`` is ``true``: a rank of the mask that is
   lower than ``max_mds`` and can take metadata. The rank of the parent
   directory comes first if it is in the mask. Else a rank that drains
   selects one rank of the mask by a hash of the inode number of the
   directory, so that its subtrees go to different ranks of the mask. A rank
   in ``up:stopping`` selects the lowest rank of the mask. If no mask is set,
   the mask has all ranks lower than ``max_mds``.
#. The rank of the parent directory, if it can take metadata.
#. A rank that is lower than ``max_mds`` and can take metadata, selected as
   in item 3. If there is no such rank, the lowest active rank that is not in
   the draining set or the drained set. If there is no such rank either, the
   subtree waits on the rank that leaves.

The dirfrags of the root directory do not use item 3 (see
:ref:`cephfs-drain-rank-0`). A rank other than 0 sends its stray entries to
rank 0. Rank 0 keeps its stray entries while it drains.

A rank can keep the directory fragment of a removed directory after the stray
entry of the directory went to a different rank, for example while a client
holds the directory open. The rank sends that directory fragment to the rank
that holds the stray entry, also while that rank drains. Only then can that
rank purge the stray entry.


.. _cephfs-drain-quiesce:

Drains and quiesce
~~~~~~~~~~~~~~~~~~

A quiesce (see :ref:`fs-volumes-subvolume-quiesce`) also works while a rank
drains or stops. The MDS daemons in ``up:active``, ``up:draining``, and
``up:stopping`` are the members of the quiesce database cluster, and each
member quiesces its metadata. An MDS daemon of a release older than Vampire
in ``up:stopping`` is not a member. Rank 0 in ``up:draining`` does the work
of ``up:active``, so it is a usual member, and it stays the leader of the
quiesce database cluster, also when rank 0 is drained. A rank other than 0
that drains or stops, and that has no subtree left, completes a quiesce
request after it moved its stray entries. If such a rank has no client
session and no inode of the root directory in its cache, it completes a
request for a path from the root directory before it moved its stray
entries. Rank 0 in ``up:stopping`` does not move stray entries. It completes
a quiesce request after its client sessions are closed. While a rank imports
a subtree, it does not complete a quiesce request in this way.

No rank exports, splits, or merges a dirfrag on the path of a quiesce root,
from the root directory to the quiesce root. This rule applies in each rank
state, until the quiesce set ends: it is released, canceled, expired, or
timed out, or it fails. A quiesce cancels such an export or fragment
operation if the operation has not frozen its dirfrags yet. The other subtrees
of the rank continue to move.

For this reason, a drain and a lower ``max_mds`` can wait for a quiesce set.
The drain or the stop of a rank waits while the rank owns a dirfrag on the
path of a quiesce root, or metadata below the quiesce root. This is also true
when another rank owns the quiesce root itself, for example a subvolume of
another rank in a directory of the rank that leaves. The drain or the stop
continues by itself when the quiesce set ends. By default, ``cephadm`` lowers
``max_mds`` to 1 in an upgrade, so a quiesce set can also delay that step of
an upgrade. With the ``fail_fs`` option, the upgrade runs ``ceph fs fail``
instead.

A quiesce set does not hold a rank that owns no dirfrag on the path of the
quiesce root and no metadata below the root. This is also true for a set that
was ``QUIESCED`` before the drain or the stop started. The rank leaves, and
the set stays ``QUIESCED`` on the other ranks. A release of the set then gives
``RELEASED``.

A failover of a rank cancels all quiesce sets, also while a rank drains.

``ceph fs set <fs_name> down true`` stops the ranks one at a time. A rank
other than 0 waits for a quiesce set as in a stop after a lower
``max_mds``. Rank 0 stops last and does not wait for a quiesce set. Rank 0
evicts its clients first. The set stays ``QUIESCED`` until rank 0 stops. The
MDS daemons hold the quiesce database in memory, so the set does not exist
after the file system is down.

Each quiesce path starts in the root directory. Thus, a quiesce set also
delays the drain of rank 0:

- If the root directory has one dirfrag, rank 0 does not split it until the
  quiesce set ends.
- If the root directory is split, the dirfrag that holds the first component
  of the quiesce path does not move until the quiesce set ends.


.. _cephfs-drain-rank-0:

Draining rank 0
~~~~~~~~~~~~~~~

Rank 0 is the authority of the inode of the root directory. Rank 0 also serves
the snapshot table of the file system. For these reasons, rank 0 drains in a
different way. Its MDS daemon goes to ``up:draining``, but it continues to do
the work of ``up:active``:

- It serves clients and accepts new client sessions.
- It takes the stray entries of the other ranks.
- It stays the leader of the quiesce database cluster.

Rank 0 does not close its client sessions and does not flush its journal.
Only rank 0 can go back from ``up:draining`` to ``up:active``.

While rank 0 is in the draining set, the MDS cluster moves the other metadata
of rank 0 to the other ranks:

- Rank 0 exports its subtrees to the other ranks.
- Rank 0 splits the root directory into dirfrags before it exports a dirfrag
  of the root directory. It never exports the root directory as one dirfrag.
  With the default settings, the root directory gets 8 dirfrags (see
  ``mds_bal_split_bits``). If ``max_mds`` is large, the root directory gets
  more dirfrags: at least ``mds_export_ephemeral_distributed_factor``
  multiplied by ``max_mds``, rounded up to a power of two.
- The dirfrags of the root directory go to the other ranks, like the dirfrags
  of a directory with a distributed ephemeral pin. Empty dirfrags also move.
- After a failover of rank 0 or an increase of ``max_mds``, rank 0 can need
  more dirfrags. Then it splits the dirfrags again before it exports more.
- If ``max_mds`` is larger than the number of ranks, some dirfrags of the root
  directory belong to a rank that does not exist. Rank 0 sends these dirfrags
  to another rank, and the drain of rank 0 completes. When an MDS daemon
  takes the missing rank, the dirfrags move to that rank.

Rank 0 then keeps only the inode of the root directory, its MDS directory
(``~mds0``) with its stray entries, the snapshot table, and its client
sessions.

The drain of rank 0 needs the incompat feature ``fragmented root directory``
of the file system. Otherwise, the Monitors refuse
``ceph fs drain <fs_name> 0``. For this feature and for the fragmentation of
the root directory, see :ref:`cephfs-root-dirfrags`. The
``mds_bal_export_pin`` option does not affect the dirfrags of the root
directory: they move during the drain and come back after
``ceph fs clear-drain`` also when the option is ``false``.

While other ranks own dirfrags of the root directory, a reset of the journal
of rank 0 only can fail (see :ref:`cephfs-journal-truncation`).
``cephfs-journal-tool`` refuses rank 0 while its MDS daemon is in
``up:draining``, as for a rank in ``up:active``.

To replace the MDS daemon of rank 0, do these steps:

#. Drain rank 0:

   .. prompt:: bash #

      ceph fs drain <fs_name> 0

   The Monitors move the MDS daemon of rank 0 from ``up:active`` to
   ``up:draining``.

#. Wait until rank 0 is drained. ``ceph fs status`` shows rank 0 with the
   state ``drained``, and ``ceph fs dump`` shows rank 0 in the ``drained``
   set. The Monitors write a cluster log message of this form::

      daemon mds.<name> finished draining rank 0 in filesystem <fs_name>: all dirfrags of / are on other ranks; the daemon stays up:draining until 'ceph fs clear-drain'

   Rank 0 is drained when it owns no dirfrag of the root directory and no
   other subtree that has entries. Its MDS daemon stays in ``up:draining``
   and continues to serve clients. Rank 0 stays in the drained set until you
   clear the drain, or until its MDS daemon fails. This is the signal that you,
   or an orchestration tool, can replace the MDS daemon of rank 0.

   The signal gives the state at one time. Rank 0 can own metadata again for
   some seconds after the signal: a migration to rank 0 that started before
   the signal can complete, and a client can create an entry in an empty
   directory that rank 0 still owns. Rank 0 moves this metadata to another
   rank in some seconds, and it stays in the drained set. The Monitors do not
   write the message again. A failover of rank 0 in that time is safe:
   operations on that metadata wait until the new MDS daemon is in
   ``up:draining``. To see the subtrees that rank 0 still owns, run this
   command:

   .. prompt:: bash #

      ceph tell mds.<fs_name>:0 get subtrees

#. Make sure that a standby daemon is available to take rank 0. For example,
   upgrade a standby daemon first.

#. Fail the MDS daemon of rank 0:

   .. prompt:: bash #

      ceph mds fail <fs_name>:0

   A standby daemon takes rank 0. The failover usually takes a few seconds.
   Rank 0 leaves the drained set when its MDS daemon fails. The new MDS daemon
   goes through the recovery states to ``up:draining``, not to
   ``up:active``, and drains rank 0 again. Rank 0 owns no dirfrag of the root
   directory, so this drain is usually short. Then rank 0 is in the drained
   set again, and the Monitors write the cluster log message again.

#. Clear the drain:

   .. prompt:: bash #

      ceph fs clear-drain <fs_name> 0

   The Monitors move the MDS daemon of rank 0 from ``up:draining`` to
   ``up:active`` in one change of the MDS map. You can clear the drain at any
   time, also before rank 0 is drained. The other ranks send the dirfrags of
   the root directory back to rank 0.
   Directories with an export pin to rank 0 also move back. If the root
   directory has fewer than ``mds_bal_split_size`` entries, rank 0 merges its
   dirfrags into one dirfrag. A quiesce of a path in the root directory can
   delay the merge. The merge continues after the quiesce ends. If rank 0
   fails over before the merge, the root directory can stay split. A split
   root directory causes no problem. To merge it, run ``ceph tell
   mds.<fs_name>:0 dirfrag merge / 0/0``.

During the failover of rank 0, most client operations on paths that the
other ranks own continue, but they can wait for some seconds (see below). Some
operations need the inode of the root directory. These operations wait until
the new MDS daemon of rank 0 is in ``up:draining`` (or in ``up:active``, if
you cleared the drain):

- ``stat`` of the root directory.
- A directory listing (``readdir``) of the root directory.
- A lookup of a name directly in the root directory, if the client does not
  know the name yet.
- Other operations directly in the root directory, for example create and
  unlink of a file.
- Snapshot operations, because rank 0 keeps the snapshot table.

Operations in other directories can also wait for some seconds. In a test
with ``ceph-fuse`` clients that created, renamed, and unlinked files during
the failover, operations in directories that rank 1 owned waited up to about
4 seconds, as long as the operations in the root directory.

While rank 0 is in the draining set, scrub and the metrics work as usual,
because rank 0 in ``up:draining`` does the work of ``up:active``. This is also
true when rank 0 is drained. The balancer does not move metadata to rank 0.
While rank 0 is in the draining set, the dirfrags of the root directory stay
on the ranks of their hash, as for a directory with a distributed ephemeral
pin. If ``balance_automate`` is on, the balancer does not move a directory
out of these dirfrags. It moves only the subtrees that are already separate.
Use an export pin to move a directory to a different rank.

A ``ceph.dir.bal.mask`` on the root directory and ``bal_rank_mask`` do not
limit the ranks of the dirfrags of the root directory while rank 0 drains.
The dirfrags go to the ranks of their hash. Rank 0 sends a directory with a
mask to a rank of its mask. If no rank of the mask can take metadata, the
directory goes to a different rank. That rank sends it on when a rank of the
mask can take metadata. Rank 0 uses the mask in its cache, which can be some
seconds older than a change of the mask with ``setfattr``. Then the directory
can go to a rank of the old mask. That rank sends the directory on if the
rank is not in the new mask. A rank sends a directory on only if the
directory is not empty.

A file system with one rank
~~~~~~~~~~~~~~~~~~~~~~~~~~~

``ceph fs drain`` needs another rank that can take metadata, so on a file
system with one rank it fails with ``EINVAL``. To replace the MDS daemon of
rank 0 with a drain, add a rank first. You need an MDS daemon for rank 1 and
a standby daemon for rank 0. Do these steps:

#. Run ``ceph fs set <fs_name> max_mds 2``, and wait until rank 1 is
   ``up:active``.
#. Drain rank 0 and fail its MDS daemon, as in the procedure above, until
   the new MDS daemon of rank 0 is in ``up:draining``.
#. Run ``ceph fs clear-drain <fs_name> 0``.
#. Run ``ceph fs set <fs_name> max_mds 1``.

Clear the drain before you lower ``max_mds``. Otherwise, ``ceph fs set
<fs_name> max_mds 1`` fails with ``EBUSY``, because rank 0 drains and no other
rank below the new ``max_mds`` can take metadata. The metadata moves two
times, so this procedure helps only when a failover of rank 0 takes longer
than the two moves.


.. _cephfs-pinning:

Manually pinning directory trees to a particular rank
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

In multiple active metadata server configurations, a balancer runs which works
to spread metadata load evenly across the cluster. This usually works well
enough for most users but sometimes it is desirable to override the dynamic
balancer with explicit mappings of metadata to particular ranks. This can allow
the administrator or users to evenly spread application load or limit impact of
users' metadata requests on the entire cluster.

The mechanism provided for this purpose is called an ``export pin``, an
extended attribute of directories. The name of this extended attribute is
``ceph.dir.pin``.  Users can set this attribute using standard commands:

.. prompt:: bash #

    setfattr -n ceph.dir.pin -v 2 path/to/dir

The value of the extended attribute is the rank to assign the directory subtree
to. A default value of ``-1`` indicates the directory is not pinned.

A directory's export pin is inherited from its closest parent with a set export
pin.  In this way, setting the export pin on a directory affects all of its
children. However, the parents pin can be overridden by setting the child
directory's export pin. For example:

.. prompt:: bash #

    mkdir -p a/b
    # "a" and "a/b" both start without an export pin set
    setfattr -n ceph.dir.pin -v 1 a/
    # a and b are now pinned to rank 1
    setfattr -n ceph.dir.pin -v 0 a/b
    # a/b is now pinned to rank 0 and a/ and the rest of its children are still pinned to rank 1


.. _cephfs-ephemeral-pinning:

Setting subtree partitioning policies
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

It is also possible to set up **automatic** static partitioning of subtrees via
a set of **policies**. In CephFS, this automatic static partitioning is
referred to as **ephemeral pinning**. Any directory (inode) which is
ephemerally pinned will be automatically assigned to a particular rank
according to a consistent hash of its inode number. The set of all
ephemerally pinned directories should be uniformly distributed across all
ranks.

Ephemerally pinned directories are so named because the pin may not persist
once the directory inode is dropped from cache. However, an MDS failover does
not affect the ephemeral nature of the pinned directory. The MDS records what
subtrees are ephemerally pinned in its journal so MDS failovers do not drop
this information.

A directory is either ephemerally pinned or not. Which rank it is pinned to is
derived from its inode number and a consistent hash. This means that
ephemerally pinned directories are somewhat evenly spread across the MDS
cluster. The **consistent hash** also minimizes redistribution when the MDS
cluster grows or shrinks. So, growing an MDS cluster may automatically increase
your metadata throughput with no other administrative intervention.

Presently, there are two types of ephemeral pinning:

**Distributed Ephemeral Pins**: This policy causes a directory to fragment
(even well below the normal fragmentation thresholds) and distribute its
fragments as ephemerally pinned subtrees. This has the effect of distributing
immediate children across a range of MDS ranks.  The canonical example use-case
would be the ``/home`` directory: we want every user's home directory to be
spread across the entire MDS cluster. This can be set via:

.. prompt:: bash #

    setfattr -n ceph.dir.pin.distributed -v 1 /cephfs/home


**Random Ephemeral Pins**: This policy indicates any descendent sub-directory
may be ephemerally pinned. This is set through the extended attribute
``ceph.dir.pin.random`` with the value set to the percentage of directories
that should be pinned. For example:

.. prompt:: bash #

    setfattr -n ceph.dir.pin.random -v 0.01 /cephfs/tmp

Would cause any directory loaded into cache or created under ``/tmp`` to be
ephemerally pinned 1 percent of the time.

It is recommended to only set this to small values, like ``.001`` or ``0.1%``.
Having too many subtrees may degrade performance. For this reason, the config
``mds_export_ephemeral_random_max`` enforces a cap on the maximum of this
percentage (default: ``.01``). The MDS returns ``EINVAL`` when attempting to
set a value beyond this config.

The number of directories actually pinned is the probability multiplied by the
number of sub-directories, so this policy is only useful where there are many
of them. At the default cap of ``.01``, a tree of twenty sub-directories pins
0.2 of them on average -- in practice none, leaving the whole tree on one rank
with nothing to indicate that the setting had no effect. Thousands of
sub-directories are needed before ``.01`` pins a useful number. For smaller
trees, prefer a distributed ephemeral pin or an explicit pin.

Both random and distributed ephemeral pin policies are off by default in
Octopus. The features may be enabled via the
``mds_export_ephemeral_random`` and ``mds_export_ephemeral_distributed``
configuration options.

Ephemeral pins may override parent export pins and vice versa. What determines
which policy is followed is the rule of the closest parent: if a closer parent
directory has a conflicting policy, use that one instead. For example:

.. prompt:: bash #

    mkdir -p foo/bar1/baz foo/bar2
    setfattr -n ceph.dir.pin -v 0 foo
    setfattr -n ceph.dir.pin.distributed -v 1 foo/bar1

The ``foo/bar1/baz`` directory will be ephemerally pinned because the
``foo/bar1`` policy overrides the export pin on ``foo``. The ``foo/bar2``
directory will obey the pin on ``foo`` normally.

For the reverse situation:

.. prompt:: bash #

    mkdir -p home/{patrick,john}
    setfattr -n ceph.dir.pin.distributed -v 1 home
    setfattr -n ceph.dir.pin -v 2 home/patrick

The ``home/patrick`` directory and its children will be pinned to rank 2
because its export pin overrides the policy on ``home``.

To remove a partitioning policy, remove the respective extended attribute
or set the value to 0.

.. prompt:: bash #

   setfattr -n ceph.dir.pin.distributed -v 0 home
   # or
   setfattr -x ceph.dir.pin.distributed home

For export pins, remove the extended attribute or set the extended attribute
value to `-1`.

.. prompt:: bash #

   setfattr -n ceph.dir.pin -v -1 home


Choosing a pinning policy
~~~~~~~~~~~~~~~~~~~~~~~~~

Each kind of pin suits a different shape of directory tree:

* An export pin (``ceph.dir.pin``) keeps a directory tree on the rank that you
  choose. Use it when you know which trees are busy, or when a tree must stay
  on a particular rank.

* A distributed ephemeral pin (``ceph.dir.pin.distributed``) spreads the
  immediate children of one directory across the ranks, and directories
  further down go with their parent. Use it when each unit of work is a child
  of the same directory, such as the home directories under ``/home`` or the
  subvolumes in a subvolume group.

* A random ephemeral pin (``ceph.dir.pin.random``) applies to every directory
  beneath the one on which it is set, at any depth. The MDS pins each of those
  directories with the given probability when it creates the directory or
  loads it into its cache. Use it for a large tree in which users or
  applications create many independent directories at different depths and
  set no pins themselves: for example, a scratch tree such as ``/cephfs/tmp``
  in which each job creates its own directories.

The directories beneath a randomly pinned directory go to the same rank unless
they are pinned themselves, and the balancer does not move them. A directory
that is already in the cache when the policy is set is not considered until it
is loaded again, and the MDS decides afresh each time a directory is loaded. A
random pin therefore cannot keep a given directory on a given rank: use an
export pin for that.

Each directory that a random pin selects becomes a separate subtree, on the
rank that the hash of its inode number picks. A high probability over a large
tree creates many subtrees and scatters the subdirectories of one directory
across the ranks. ``mds_export_ephemeral_random_max`` limits this: the MDS uses
the smaller of that option and the value of the policy. Lowering the option
reduces new random pins across the file system without changing each policy,
and directories that are already pinned keep their pins until they are dropped
from the cache.


Dynamic Subtree Partitioning
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

CephFS has long had a dynamic metadata balancer (sometimes called the "default
balancer") which can split or merge subtrees while placing them on "colder" MDS
ranks. Moving the metadata in this way improves overall file system throughput
and cache size.

However, the balancer is sometimes inefficient or slow, so by default it is
turned off. This is to avoid an administrator "turning on multimds" by
increasing the ``max_mds`` setting only to find that the balancer has made a
mess of the cluster performance (reverting from this messy state of affairs is
straightforward but can take time).

To turn on the balancer, run a command of the following form: 

.. prompt:: bash #

   ceph fs set <fs_name> balance_automate true

Turn on the balancer only with an appropriate configuration, such as a
configuration that includes the ``bal_rank_mask`` setting (described
:ref:`below <bal-rank-mask>`).

Careful monitoring of the file system performance and MDS is advised.


.. _intro-bal-rank-mask:

Dynamic subtree partitioning with Balancer on specific ranks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. _bal-rank-mask:

The CephFS file system provides the ``bal_rank_mask`` option to enable the
balancer to dynamically rebalance subtrees within particular active MDS ranks.
This allows administrators to employ both the dynamic subtree partitioning and
static pinning schemes in different active MDS ranks so that metadata loads are
optimized based on user demand. For instance, in realistic cloud storage
environments, where a lot of subvolumes are allotted to multiple computing
nodes (e.g., VMs and containers), some subvolumes that require high performance
are managed by static partitioning, whereas most subvolumes that experience a
moderate workload are managed by the balancer. As the balancer evenly spreads
the metadata workload to all active MDS ranks, performance of static pinned
subvolumes inevitably may be affected or degraded. If this option is enabled,
subtrees managed by the balancer are not affected by static pinned subtrees.

This option can be configured with the ``ceph fs set`` command. For example:

.. prompt:: bash #

    ceph fs set <fs_name> bal_rank_mask <hex> 

Each bitfield of the ``<hex>`` number represents a dedicated rank. If the ``<hex>`` is
set to ``0x3``, the balancer runs on active ``0`` and ``1`` ranks. For example:

.. prompt:: bash #

    ceph fs set <fs_name> bal_rank_mask 0x3

If the ``bal_rank_mask`` is set to ``-1`` or ``all``, all active ranks are masked
and utilized by the balancer. As an example:

.. prompt:: bash #

    ceph fs set <fs_name> bal_rank_mask -1

On the other hand, if the balancer needs to be disabled,
the ``bal_rank_mask`` should be set to ``0x0``. For example:

.. prompt:: bash #

    ceph fs set <fs_name> bal_rank_mask 0x0

Dynamically partitioning directory trees onto specific ranks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``bal_rank_mask`` file system setting (see also :ref:`intro-bal-rank-mask`)
can be overridden by configuring the ``ceph.dir.bal.mask`` vxattr.
Notably, the ``ceph.dir.bal.mask`` offers the capability to isolate particular subdirectories
into dedicated groups of MDS ranks, whereas ``bal_rank_mask`` only allows isolation
at the file system level, such as the root directory ``/``. This serves as a valuable
tool for finely tuning and enhancing MDS performance in various scenarios.

One such scenario is when dealing with a large directory that proves challenging
for a single MDS rank to handle efficiently. For example, the ``/usr`` directory
contains many directories for multiple users. In most cases, static pinning is
simply used to distribute subdirectories of ``/usr`` across multiple ranks. However,
the ``/usr/share`` directory presents a unique situation with many subdirectories,
each containing large number of files, often exceeding a million files. For
example, consider ``/usr/share/images`` with several million images. Processing this directory on one MDS may be inappropriate
due to insufficient MDS resources like MDS cache memory. Therefore,
the ``ceph.dir.bal.mask`` could dynamically balance the workload of this large
directory within a specific subset of ranks.

The ``ceph.dir.bal.mask`` attribute can also be a useful option for fine-tuning performance,
particularly in scenarios involving large directories like ``/usr/share/images``
and ``/usr/share/backups`` within the file system.

.. note:: The example here uses the ``/usr/share`` directory.
        Depending on the user's preference, it can be applied
        to various directories such as ``/usr/share`` and ``/mnt/cephfs``.

While the file system setting ``bal_rank_mask`` isolates the entire ``/`` directory to
specific ranks, it can affect performance due to migration overhead.
For example, if the file system setting ``bal_rank_mask`` is set to ``0xf`` and large directories
like ``/usr/share/images`` and ``/usr/share/backups`` exist, the load on ``/usr/share/images``
instantaneously increases and metadata distribution occurs across ranks 0 to 3.
Thus, users of ``/usr/share/backups`` may be affected by noisy neighbors unnecessarily.
By distributing the two directories to the MDS rank 0,1 group and the MDS rank 2,3 group
respectively through the ``ceph.dir.bal.mask`` attribute, metadata service can be provided
without affecting the performance of other concurrent workloads.


This option can be set via:

::

    setfattr -n ceph.dir.bal.mask -v 1,2 /usr/share/images
    setfattr -n ceph.dir.bal.mask -v 3,4 /usr/share/backups

.. note:: While ``mds_bal_export_pin`` is ``true``, a directory whose rank is
   not in its ``ceph.dir.bal.mask`` moves to a rank of the mask. This move
   also occurs when ``balance_automate`` is ``false``. The directory does not
   move if it is empty, if it has an export pin or inherits one, or if no rank
   of the mask is below ``max_mds``. To balance the load among the ranks of
   the mask, ``balance_automate`` must be ``true``.

.. note:: A mask sends no directory to a rank that drains or is drained. See
   :ref:`cephfs-drain`.

``/usr/share/images`` and ``/usr/share/backups`` are distributed within the MDS rank groups 1,2 and 3,4, respectively.

Similar to ``ceph.dir.pin``, the ``ceph.dir.bal.mask`` attribute is also inherited from its closest parent.
This involves configuring the ``ceph.dir.bal.mask`` for a directory, which consequently
impacts all its descendants. However, the parent ``ceph.dir.bal.mask`` can be overridden
by setting the child directory’s value. For example:

::

    mkdir -p /usr/share/images/jpg
    setfattr -n ceph.dir.bal.mask -v 1,2 /usr/share/images
    # /usr/share/images and /usr/share/images/jpg are now freely moved among MDS ranks 1 and 2
    setfattr -n ceph.dir.bal.mask -v 3,4 /usr/share/images/jpg
    # /usr/share/images/jpg now moved among MDS ranks 3 and 4

The option can be unset via:

::

    setfattr -x ceph.dir.bal.mask /usr/share/images/jpg

The value of the ``ceph.dir.bal.mask`` for  ``/usr/share/images/jpg`` is unset and replaced with their inherited value from
its nearest parent. If the ``ceph.dir.bal.mask`` for ``/usr/share/images`` is configured with
a valid value, ``/usr/share/images/jpg`` will be distributed according to its parent’s settings.

This can override the file system setting ``bal_rank_mask``. For example:

::

    ceph fs set cephfs bal_rank_mask 0xf


Initially, the balancer dynamically partitions the file system within MDS ranks
0 to 3 because the ``bal_rank_mask`` is set to ``0xf``.

If the ``ceph.dir.bal.mask`` for the root ``/`` directory is set to ``0,1,2,3,4,5``,
the ``bal_rank_mask`` will be overridden. In this way, the balancer dynamically
distributes the unpinned subtrees of the root ``/`` directory from ``0`` to ``5`` MDS ranks.

.. note:: Users may prefer to use the file system setting ``bal_rank_mask`` for simplicity.

::

    setfattr -n ceph.dir.bal.mask -v 0,1,2,3,4,5 /

``ceph.dir.bal.mask`` overrides parent ``ceph.dir.pin`` and vice versa. For example:

::

    mkdir -p /usr/share/images/jpg
    setfattr -n ceph.dir.pin -v 1 /usr/share/images
    setfattr -n ceph.dir.bal.mask -v 2,3 /usr/share/images/jpg

The ``/usr/share/images`` directory will be pinned to rank 1, while the ``/usr/share/images/jpg``
directory may be dynamically split into rank 2 and 3.

While ``ceph.dir.bal.mask`` functions similarly to ``ceph.dir.pin`` when it has only one MDS rank,
its distinct advantage lies in its flexibility.
Unlike ``ceph.dir.pin``, ``ceph.dir.bal.mask`` can be expanded to multiple MDS ranks or reduced to fewer MDS ranks.
Therefore, in scenarios requiring expansion to multiple MDS ranks,
it is recommended to employ ``ceph.dir.bal.mask``.

::

    # Same way as setfattr -n ceph.dir.pin -v 1 /usr/share/images
    setfattr -n ceph.dir.bal.mask -v 1 /usr/share/images

    # If expansion is necessary, multiple MDS ranks can be manipulated.
    setfattr -n ceph.dir.bal.mask -v 1,2,3 /usr/share/images

If the max_mds number shrinks, the subtree should move to MDS rank 0.
Therefore, max_mds should be adjusted carefully because MDS performance may decrease.

::
    # The file system is operating with MDS ranks 0 to 3.
    ceph fs set cephfs max_mds 4

    # The subtree is moved among MDS ranks 2 and 3.
    setfattr -n ceph.dir.bal.mask -v 2,3 /usr/share/images

    # The file system is operating with MDS ranks 0 and 1.
    ceph fs set cephfs max_mds 2

    # The subtree is now moved to MDS rank 0.

A rank that stops sends a subtree with a mask directly to a rank of the mask
if a rank of the mask is active and lower than ``max_mds``. The rank uses the
mask in its cache, which can be some seconds older than a change of the mask
with ``setfattr``. Then the subtree can go to a rank of the old mask. That
rank sends the subtree on if the rank is not in the new mask and the directory
is not empty.

**Restrictions**: Since the inode of the root directory is always implicitly pinned to MDS rank 0,
it's required to include MDS rank 0 when adjusting the ``ceph.dir.bal.mask`` for the ``/`` directory.

::

    setfattr -n ceph.dir.bal.mask -v 1,2 /
    setfattr: /: Invalid argument
    # failed with invalid argument error

    setfattr -n ceph.dir.bal.mask -v 0,1,2 /
    # success
