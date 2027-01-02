
MDS States
==========

.. meta::
   :description: The CephFS MDS states, including up:active, up:standby_replay, up:replay, up:rejoin and down:damaged, what a Metadata Server or rank is doing in each, and a diagram of the transitions.
   :ceph-page-type: reference


The Metadata Server (MDS) goes through several states during normal operation
in CephFS. For example, some states indicate that the MDS is recovering from a
failover by a previous instance of the MDS. Here we'll document all of these
states and include a state diagram to visualize the transitions.

State Descriptions
------------------

Common states
~~~~~~~~~~~~~~


::

    up:active

This is the normal operating state of the MDS. It indicates that the MDS
and its rank in the file system is available.


::

    up:standby

The MDS is available to takeover for a failed rank (see also :ref:`mds-standby`).
The Monitor will automatically assign an MDS in this state to a failed rank
once available.


::

    up:standby_replay

The MDS is following the journal of another ``up:active`` MDS. Should the
active MDS fail, having a standby MDS in replay mode is desirable as the MDS is
replaying the live journal and will more quickly takeover. A downside to having
standby replay MDSs is that they are not available to takeover for any other
MDS that fails, only the MDS they follow.


Less common or transitory states
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~


::

    up:boot

This state is broadcast to the Ceph Monitors during startup. This state is
never visible as the Monitor immediately assign the MDS to an available rank or
commands the MDS to operate as a standby. The state is documented here for
completeness.


::

    up:creating

The MDS is creating a new rank (perhaps rank 0) by constructing some per-rank
metadata (like the journal) and entering the MDS cluster.


::

    up:starting

The MDS is restarting a stopped rank. It opens associated per-rank metadata
and enters the MDS cluster.


::

    up:stopping

When a rank is stopped, the Monitors command an active MDS to enter the
``up:stopping`` state. In this state, the MDS of a rank other than 0 continues
to serve its clients, and it accepts a new client session while it owns a
subtree that is not a removed directory. It migrates all subtrees to other
ranks, closes its client sessions, and flushes its metadata journal. Rank 0
stops only as the last rank: it accepts no new client session, evicts all
clients, and shuts down (see also :ref:`cephfs-administration`).


::

    up:draining

The Monitors command an MDS to enter the ``up:draining`` state when an
operator drains its rank with ``ceph fs drain`` (see also
:ref:`cephfs-drain`). An MDS that takes a rank in the draining set after a
failure goes through the recovery states and then enters ``up:draining``, not
``up:active``. In this state, the MDS continues to serve its clients. While
it owns a subtree that is not a removed directory, it also accepts new client
sessions (see also :ref:`cephfs-drain`). It migrates all subtrees to other
ranks, closes its client sessions, and flushes its metadata journal, like a
stopping MDS. Then it sends ``down:drained`` to the Monitors, not
``down:stopped``. While a different rank is in ``up:resolve``,
``up:reconnect``, or ``up:rejoin``, the Monitors keep the MDS in
``up:draining``, and the MDS sends ``down:drained`` again at each tick.

Rank 0 is different, because it keeps the inode of the root directory. Rank 0
in ``up:draining`` does all the work of ``up:active``: it serves clients,
accepts new client sessions, and stays the leader of the quiesce database
cluster. It migrates the dirfrags of the root directory and its other
subtrees to other ranks, but it does not close its client sessions and does
not flush its journal. When rank 0 owns no dirfrag of the root directory and
no other subtree with entries, the Monitors add rank 0 to the drained set.
Its MDS stays in ``up:draining``. When the operator clears the drain, the MDS
of rank 0 goes back to ``up:active``. Only rank 0 can go from ``up:draining``
to ``up:active`` (see also :ref:`cephfs-drain-rank-0`).

Clients and MDS daemons older than the Vampire release see ``up:draining`` as
``up:stopping``. They see rank 0 in ``up:draining`` as ``up:active``.


::

    up:replay

The MDS taking over a failed rank. This state represents that the MDS is
recovering its journal and other metadata.


::

    up:resolve

The MDS enters this state from ``up:replay`` if the Ceph file system has
multiple ranks (including this one), i.e. it's not a single active MDS cluster.
The MDS is resolving any uncommitted inter-MDS operations. All ranks in the
file system must be in this state or later for progress to be made, i.e. no
rank can be failed/damaged or ``up:replay``.


::

    up:reconnect

An MDS enters this state from ``up:replay`` or ``up:resolve``. This state is to
solicit reconnections from clients. Any client which had a session with this
rank must reconnect during this time, configurable via
``mds_reconnect_timeout``.


::

    up:rejoin

The MDS enters this state from ``up:reconnect``. In this state, the MDS is
rejoining the MDS cluster cache. In particular, all inter-MDS locks on metadata
are reestablished.

If there are no known client requests to be replayed, the MDS directly becomes
``up:active`` from this state.


::

    up:clientreplay

The MDS may enter this state from ``up:rejoin``. The MDS is replaying any
client requests which were replied to but not yet durable (not journaled).
Clients resend these requests during ``up:reconnect`` and the requests are
replayed once again. The MDS enters ``up:active`` after completing replay.


Failed states
~~~~~~~~~~~~~

::

    down:failed

No MDS actually holds this state. Instead, it is applied to the rank in the file system. For example:

::

    $ ceph fs dump
    ...
    max_mds 1
    in      0
    up      {}
    failed  0
    ...

Rank 0 is part of the failed set and is pending to be taken over by a standby
MDS. If this state persists, it indicates no suitable MDS daemons found to be
assigned to this rank. This may be caused by not enough standby daemons, or all
standby daemons have incompatible compat (see also :ref:`upgrade-mds-cluster`).


::

    down:damaged

No MDS actually holds this state. Instead, it is applied to the rank in the file system. For example:

::

    $ ceph fs dump
    ...
    max_mds 1
    in      0
    up      {}
    failed  
    damaged 0
    ...

Rank 0 has become damaged (see also :ref:`cephfs-disaster-recovery`) and placed in
the ``damaged`` set. An MDS which was running as rank 0 found metadata damage
that could not be automatically recovered. Operator intervention is required.


::

    down:stopped
    
No MDS actually holds this state. Instead, it is applied to the rank in the file system. For example:

::

    $ ceph fs dump
    ...
    max_mds 1
    in      0
    up      {}
    failed  
    damaged 
    stopped 1
    ...

The rank has been stopped by reducing ``max_mds`` (see also :ref:`cephfs-multimds`).


::

    down:drained

No MDS actually holds this state. Instead, it is applied to the rank in the
file system. For example:

::

    $ ceph fs dump
    ...
    max_mds 2
    in      0,1
    up      {0=4123}
    failed
    damaged
    stopped
    draining        1
    drained 1
    ...

Rank 1 finished its drain (see also :ref:`cephfs-drain`). The rank is still
``in``, but no MDS holds it. The rank has no metadata and an empty journal. A
drained rank is not failed, so the file system is not degraded. Rank 1 is also
in the draining set, so no standby MDS takes the rank. After the operator runs
``ceph fs clear-drain``, the rank is only in the drained set. Then the
Monitors give the rank to a standby MDS, which starts the rank in
``up:starting``. If the rank fails in ``up:starting`` while a higher rank is
``in``, the rank becomes drained again.

Rank 0 never goes to ``down:drained``. When the drain of rank 0 ends, rank 0
is in the drained set, but its MDS stays in ``up:draining``. Rank 0 leaves the
drained set when the operator clears the drain or when its MDS fails.

State Diagram
-------------

This state diagram shows the possible state transitions for the MDS/rank. The legend is as follows:

Color
~~~~~

- Green: MDS is active.
- Orange: MDS is in transient state trying to become active.
- Red: MDS is indicating a state that causes the rank to be marked failed.
- Purple: MDS and rank is stopping or draining.
- Black: MDS is indicating a state that causes the rank to be marked damaged.

Shape
~~~~~

- Circle: an MDS holds this state.
- Hexagon: no MDS holds this state (it is applied to the rank).

Lines
~~~~~

- A double-lined shape indicates the rank is "in".
- A line with the label ``rank 0`` is a transition of rank 0 only.

.. graphviz:: mds-state-diagram.dot
