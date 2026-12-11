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
  failed, so the file system is not degraded. Rank 0 is never in the drained
  set.

No standby daemon takes a rank that is in the draining set and in the drained
set. ``ceph fs dump`` and ``ceph fs get <fs_name>`` show the two sets as
``draining`` and ``drained``. ``ceph fs status`` shows a rank in
``up:draining`` with the state ``draining``, and a drained rank with the state
``drained``. It shows rank 0 in the draining set with the state ``active``.
``ceph -s`` and ``ceph mds stat`` show the number of drained ranks, for
example::

    mds: 2/3 daemons up (1 drained), 2 standby

While a rank is in the draining set or in the drained set, the health warning
``FS_WITH_DRAINING_RANK`` occurs (see :ref:`cephfs-health-messages`).

The ``ceph fs drain`` command has these requirements:

- All Monitors must run Vampire or later. Otherwise, the command fails with
  ``EPERM``.
- All MDS daemons of the file system must run Vampire or later. Otherwise, the
  command fails with ``EOPNOTSUPP``.
- The rank must be a number from 0 to 255, and the rank must exist.
  Otherwise, the command fails with ``EINVAL`` or ``ENOENT``.
- The rank must not be in the ``up:creating``, ``up:starting``, or
  ``up:stopping`` state. Otherwise, the command fails with ``EBUSY``. Retry the
  command when the rank is active.
- One other rank must be able to take metadata. Otherwise, the command fails
  with ``EINVAL``. Such a rank has these properties:

  - It is in the ``in`` set, and it is lower than ``max_mds``.
  - It is not in the draining set or in the drained set.
  - It is not damaged, and its MDS daemon is not in ``up:stopping`` or
    ``up:draining``.

  A failed rank and a rank in a recovery state can take metadata.
- To drain rank 0, the file system must have the incompat feature
  ``fragmented root directory``. Otherwise, the command fails with
  ``EOPNOTSUPP``. A drain of another rank does not need this feature. Rank 0
  has more requirements (see :ref:`cephfs-drain-rank-0`).

You can drain rank 0 and other ranks at the same time, if one rank remains
that can take metadata.

``ceph fs drain`` of a rank that drains, or of a drained rank that is held,
does nothing and returns 0. If you cleared the drain of a drained rank, and
no standby daemon started the rank yet, ``ceph fs drain`` holds the rank
drained again.
``ceph fs clear-drain`` of a rank that is not in the draining set does nothing
and returns 0.

Clients and MDS daemons older than Vampire see ``up:draining`` as
``up:stopping``.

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
   to rank 0, so the drain does not finish while rank 0 is not in
   ``up:active``. When clients write in the directories of the rank, the
   drain can take minutes (see `Clients during a drain`_).

   If the rank is failed, the standby daemon that takes the rank goes through
   the recovery states and then to ``up:draining``. The rank does not go to
   ``up:active``.

#. Wait until the drain is complete. ``ceph fs status`` shows the rank with
   the state ``drained``, and ``ceph fs dump`` shows the rank in the
   ``drained`` set. The Monitors write a cluster log message of this form::

      mds.<name> finished draining rank <rank> in filesystem <fs_name>; rank stays drained until 'ceph fs clear-drain'

   If you cleared the drain before the end, the message ends with ``drain was
   cleared, a standby daemon will start the rank``. If the rank is not lower
   than ``max_mds``, the message ends with ``the monitor stops the rank when
   it is the highest rank``. The MDS daemon that drained the rank restarts and
   becomes a standby daemon.

#. Do the maintenance. For example, upgrade or replace the MDS daemon.

#. Clear the drain:

   .. prompt:: bash #

      ceph fs clear-drain <fs_name> <rank>

   The Monitors give the rank to a standby daemon. The standby daemon starts
   the rank in ``up:starting``, and then the rank goes to ``up:active``.

If you clear the drain while the MDS daemon is in ``up:draining``, the MDS
daemon finishes the drain. Then a standby daemon starts the rank immediately.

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
- A rank in ``up:draining`` accepts no new client session, like a rank in
  ``up:stopping``. A client with no session with the rank sends its requests
  to an active rank, which forwards them. If a request needs metadata that the
  rank still owns, the request waits until the drain ends. The request then
  completes with no error.
- Rank 0 stays in ``up:active`` while it drains, and it accepts new client
  sessions.
- A client that writes in a directory that moves to another rank can wait some
  seconds one time. The same occurs for each export of a subtree.
- At the end of the drain, the rank closes its client sessions. A request of a
  client of this release usually waits for a short time. A request of an
  older client can wait for some seconds, usually 5 or fewer, until the client
  gets the new MDS map.
- ``ceph fs subvolume evict`` works while a rank drains.

Limits of a drain
~~~~~~~~~~~~~~~~~

- A drain or a stop of a rank waits while a subvolume under quarantine is a
  subtree of the rank (see :doc:`fs-volumes`). The drain continues when you
  disable the quarantine.
- While a rank other than 0 is in ``up:draining``, the automatic balancer
  (``balance_automate``) moves no subtree on any rank. A rank in
  ``up:stopping`` has the same effect. Export pins and the drain itself are
  not affected.
- A quiesce set can delay a drain (see :ref:`cephfs-drain-quiesce`).
- If an MDS daemon of an older release holds a rank in the draining set, the
  drain does not start. The health warning ``FS_WITH_DRAINING_RANK`` shows
  this case. This can occur only if the file system had no MDS daemon when
  you ran ``ceph fs drain``.
- The ``cephadm`` upgrade waits until each rank in the ``in`` set is in
  ``up:active``. Clear each drain before you start a ``cephadm`` upgrade.

While a rank is in the draining set or in the drained set, the other ranks
send no metadata to the rank:

- The balancer does not move metadata to the rank.
- An export pin (``ceph.dir.pin``) to the rank waits until the rank can take
  metadata again. The pin does not change.
- Ephemeral pins (see :ref:`cephfs-ephemeral-pinning`) select only the other
  ranks.

After you clear the drain, the pins move their directories back to the rank.

The drain sets have these effects on other commands:

- A drained rank stays in the ``in`` set. The file system does not start a new
  rank in its place, and the ``MDS_UP_LESS_THAN_MAX`` health warning does not
  occur.
- ``ceph fs set <fs_name> max_mds <n>`` fails with ``EBUSY`` if a rank drains
  or is drained, and no rank lower than ``<n>`` can take metadata. Clear a
  drain first.
- If a lower ``max_mds`` stops a drained rank, the rank stops immediately: the
  Monitors remove it from the ``in`` set and from the drain sets.
- If a lower ``max_mds`` stops an active rank in the draining set, the rank
  goes to ``up:stopping``. At the end of the stop, the Monitors remove the
  rank from the draining set.
- ``ceph fs set <fs_name> down true`` stops all ranks, so it clears all drains
  of the file system.
- ``ceph fs fail <fs_name>`` and ``ceph fs set <fs_name> joinable false`` do
  not change the draining set and the drained set.


.. _cephfs-drain-quiesce:

Drains and quiesce
~~~~~~~~~~~~~~~~~~

A quiesce (see :ref:`fs-volumes-subvolume-quiesce`) also works while a rank
drains or stops. The MDS daemons in ``up:active``, ``up:draining``, and
``up:stopping`` are the members of the quiesce database cluster, and each
member quiesces its metadata. An MDS daemon of a release older than Vampire
in ``up:stopping`` is not a member. Rank 0 stays in ``up:active`` while it is
in the draining set, so it is a usual member. A rank that drains or stops,
and that has no subtree left, completes a quiesce request immediately.

No rank exports, splits, or merges a dirfrag on the path of a quiesce root,
from the root directory to the quiesce root. This rule applies in each rank
state, until the quiesce set is released, canceled, or expired. A quiesce
cancels such an export or fragment operation if the operation has not frozen
its dirfrags yet. The other subtrees of the rank continue to move.

For this reason, a drain and a lower ``max_mds`` can wait for a quiesce set.
The drain or the stop of a rank waits while a quiesce root is in or below a
subtree that the rank owns. The drain or the stop continues by itself when the
quiesce set is released, canceled, or expired.

A quiesce set whose root is in the metadata of another rank does not hold the
rank. This is also true for a set that was ``QUIESCED`` before the drain or
the stop started. The rank leaves, and the set stays ``QUIESCED`` on the
other ranks. A release of the set then gives ``RELEASED``.

A failover of a rank cancels all quiesce sets, also while a rank drains.

``ceph fs set <fs_name> down true`` stops the ranks one at a time. A rank
other than 0 waits for a quiesce set as in a stop after a lower
``max_mds``. Rank 0 stops last and does not wait for a quiesce set. Rank 0
evicts its clients first, and the set stays ``QUIESCED``.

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
the snapshot table of the file system. For these reasons,
rank 0 never goes to ``up:draining`` and never becomes drained. While rank 0
is in the draining set, its MDS daemon stays in ``up:active`` and continues to
serve clients.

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

The drain of rank 0 has these requirements:

- The file system must have the incompat feature ``fragmented root
  directory``. Otherwise, the Monitors refuse ``ceph fs drain <fs_name> 0``.
  For this feature and for the fragmentation of the root directory, see
  :ref:`cephfs-root-dirfrags`.
- The ``mds_bal_export_pin`` option must be ``true``, which is the default. If
  the option is ``false``, rank 0 writes a warning to the cluster log, and the
  dirfrags of the root directory stay on rank 0.

To replace the MDS daemon of rank 0, do these steps:

#. Drain rank 0:

   .. prompt:: bash #

      ceph fs drain <fs_name> 0

#. Wait until rank 0 writes this message to the cluster log::

      mds.0 drained: all dirfrags of / are on other ranks

   The MDS daemon of rank 0 writes this message when its part of the drain
   is complete. After a failover of rank 0, the new MDS daemon writes the
   message again. To see the subtrees that rank 0 still owns, run this
   command:

   .. prompt:: bash #

      ceph tell mds.<fs_name>:0 get subtrees

#. Make sure that a standby daemon is available to take rank 0. For example,
   upgrade a standby daemon first.

#. Fail the MDS daemon of rank 0:

   .. prompt:: bash #

      ceph mds fail <fs_name>:0

   A standby daemon takes rank 0. The failover usually takes a few seconds.

#. Clear the drain:

   .. prompt:: bash #

      ceph fs clear-drain <fs_name> 0

   The other ranks send the dirfrags of the root directory back to rank 0.
   Directories with an export pin to rank 0 also move back. If the root
   directory has fewer than ``mds_bal_split_size`` entries, rank 0 merges its
   dirfrags into one dirfrag. A quiesce of a path in the root directory can
   delay the merge. The merge continues after the quiesce ends. If rank 0
   fails over before the merge, the root directory can stay split. A split
   root directory causes no problem.

During the failover of rank 0, client operations on paths that the other
ranks own continue. Some operations need the inode of the root directory.
These operations wait until the new MDS daemon of rank 0 is active:

- ``stat`` of the root directory.
- A directory listing (``readdir``) of the root directory.
- A lookup of a name directly in the root directory, if the client does not
  know the name yet.
- Other operations directly in the root directory, for example create and
  unlink of a file.
- Snapshot operations, because rank 0 keeps the snapshot table.

Operations in child directories that the client already knows do not wait.

While rank 0 is in the draining set, scrub and the metrics work as usual,
because rank 0 stays in ``up:active``. The balancer does not move metadata to
rank 0.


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
