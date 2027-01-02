MDS Journaling
==============

.. meta::
   :description: How the CephFS MDS journals metadata events in the metadata pool, the event types that cephfs-journal-tool lists, how journal segments are trimmed, and the options that control them.
   :ceph-page-type: concept

CephFS Metadata Pool
--------------------

CephFS uses a separate (metadata) pool for managing file metadata (inodes and
dentries) in a Ceph File System. The metadata pool has all the information about
files in a Ceph File System including the File System hierarchy. Additionally,
CephFS maintains meta information related to other entities in a file system
such as file system journals, open file table, session map, etc.

This document describes how Ceph Metadata Servers use and rely on journaling.

CephFS MDS Journaling
---------------------

CephFS metadata servers stream a journal of metadata events into RADOS in the metadata
pool prior to executing a file system operation. Active MDS daemon(s) manage metadata
for files and directories in CephFS.

CephFS uses journaling for couple of reasons:

#. Consistency: On an MDS failover, the journal events can be replayed to reach a
   consistent file system state. Also, metadata operations that require multiple
   updates to the backing store need to be journaled for crash consistency (along
   with other consistency mechanisms such as locking, etc.).

#. Performance: Journal updates are (mostly) sequential, hence updates to journals
   are fast. Furthermore, updates can be batched into single write, thereby saving
   disk seek time involved in updates to different parts of a file. Having a large
   journal also helps a standby MDS to warm its cache which helps indirectly during
   MDS failover.

Each active metadata server maintains its own journal in the metadata pool. Journals
are striped over multiple objects. Journal entries which are not required (deemed as
old) are trimmed by the metadata server.

Journal Events
--------------

Apart from journaling file system metadata updates, CephFS journals various other events
such as client session info and directory import/export state to name a few. These events
are used by the metadata server to reestablish correct state as required, e.g., Ceph MDS
tries to reconnect clients on restart when journal events get replayed and a specific
event type in the journal specifies that a client entity type has a session with the MDS
before it was restarted.

To examine the list of such events recorded in the journal, CephFS provides a command
line utility `cephfs-journal-tool` which can be used as follows:

::

   cephfs-journal-tool --rank=<fs>:<rank> event get list

`cephfs-journal-tool` is also used to discover and repair a damaged Ceph File System.
(See :doc:`/cephfs/cephfs-journal-tool` for more details)

Journal Event Types
-------------------

Following are various event types that are journaled by the MDS.

#. `EVENT_COMMITTED`: Mark a request (id) as committed.

#. `EVENT_EXPORT`: Maps directories to an MDS rank.

#. `EVENT_FRAGMENT`: Tracks various stages of directory fragmentation (split/merge).

#. `EVENT_IMPORTSTART`: Logged when an MDS rank starts importing directory fragments.

#. `EVENT_IMPORTFINISH`: Logged when an MDS rank finishes importing directory fragments.

#. `EVENT_NOOP`: No operation event type for skipping over a journal region.

#. `EVENT_OPEN`: Tracks which inodes have open file handles.

#. `EVENT_RESETJOURNAL`: Used to mark a journal as `reset` post truncation.

#. `EVENT_SESSION`: Tracks open client sessions.

#. `EVENT_PEERUPDATE`: Logs various stages of an operation that has been forwarded to a peer MDS.

#. `EVENT_SUBTREEMAP`: Map of directory inodes to directory contents (subtree partition).

#. `EVENT_TABLECLIENT`: Log transition states of MDSs view of client tables (snap/anchor).

#. `EVENT_TABLESERVER`: Log transition states of MDSs view of server tables (snap/anchor).

#. `EVENT_UPDATE`: Log file operations on an inode.

#. `EVENT_SEGMENT`: Log a new journal segment boundary.

#. `EVENT_LID`: Mark the beginning of a journal without a logical subtree map.

Journal Segments
----------------

The MDS journal is composed of logical segments, called LogSegments in the
code. These segments are used to collect metadata updates by multiple events
into one logical unit for the purposes of trimming. Whenever the journal tries
to commit metadata operations (e.g. flush a file create out as an omap update
to a dirfrag object), it does so in a replayable batch of updates from the
LogSegment. The updates must be replayable in case the MDS fails during the
series of updates to various metadata objects. The reason the updates are
performed in batch is to group updates to the same metadata object (a dirfrag)
where multiple omap entries are probably updated in the same time period.

Once a segment is trimmed, it is considered "expired". An expired segment is
eligible for deletion by the journaler as all of its updates are flushed to the
backing RADOS objects. This is done by updating the "expire position" of the
journaler to advance past the end of the expired segment. Some expired segments
may be kept in the journal to improve cache locality when the MDS restarts.

For most of CephFS's history (up to 2023), the journal segments were delineated
by subtree maps, the ``ESubtreeMap`` event. The major reason for this is that
journal recovery must start with a copy of the subtree map before replaying any
other events.

Now, log segments can be delineated by events which are a ``SegmentBoundary``.
These include, ``ESubtreeMap``, ``EResetJournal``, ``ESegment`` (2023), or
``ELid`` (2023).  For ``ESegment``, this light-weight segment boundary allows
the MDS to journal the subtree map less frequently while also keeping the
journal segments small to keep trimming events short.  In order to maintain the
constraint that the first event journal replay sees is the ``ESubtreeMap``,
those segments beginning with that event are considered "major segments" and a
new constraint was added to the deletion of expired segments: the first segment
of the journal must always be a major segment.

The ``ELid`` event exists to mark the MDS journal as "new" where a logical
``LogSegment`` and log sequence number is required for other operations to
proceed, in particular the MDSTable operations. The MDS uses this event when
creating a rank or shutting it down. No subtree map is required when replaying
the rank from this initial state.

Subtree map checkpoint
~~~~~~~~~~~~~~~~~~~~~~

Besides the list of subtree roots and bounds, an ``ESubtreeMap`` journals the
context that ties them to the root: their dirfrags, and every dirfrag and dentry
on the way up, with full inodes. With many subtrees, for example many export
pins, this context is large, and it is journaled again in every major segment
although it barely changes.

With :confval:`mds_subtree_map_checkpoint` enabled, each MDS keeps this context
in 16 omap objects in the metadata pool, ``mds<rank>_subtreemap.<shard>``, and
an ``ESubtreeMap`` journals only the dirfrags and dentries that changed since
the previous one. The list of subtree roots and bounds is still journaled in
full. The objects move forward to the oldest major segment once the journal
head is past it, and the journal is not trimmed beyond a major segment before
they have. Replay reads the objects before it replays the first
``ESubtreeMap``. So ``ceph tell mds.<fs_name>:<rank> flush journal`` may return
before the journal is trimmed to the last major segment: the rest of the trim
follows as the objects move forward, a few round trips to the metadata pool for
each major segment.

The first ``ESubtreeMap`` after the MDS starts, or after the option was turned
off, journals the whole context and replaces what the objects hold. A rank that
starts a new journal, when it is created or started again after it was stopped,
first removes the objects its earlier journal left behind.

A standby-replay daemon reads the objects too. If the active MDS moved them past
the ``ESubtreeMap`` the daemon replays, the daemon restarts, as it does when the
journal is trimmed under it.

The checkpoint holds only copies: what it holds is also in the backing store
or in the journal. ``cephfs-journal-tool event recover_dentries`` does not need
it.

An MDS that does not know about the checkpoint cannot replay such a journal.
The option therefore takes effect only once the file system has the incompat
feature ``subtree map checkpoint``. Unlike the other MDS incompat features, a
file system does not get it when an MDS with this support takes a rank, and a
new file system does not have it either: without it, the journal stays readable
by older MDS daemons, so older and newer MDS daemons can serve the file system
together during an upgrade. Add the feature before enabling the option, once
every MDS daemon of the file system supports it. This works while the file
system is up:

.. prompt:: bash #

   ceph fs compat <fs_name> add_incompat 13 "subtree map checkpoint"
   ceph config set mds mds_subtree_map_checkpoint true

From then on, older MDS daemons cannot join the file system. Upgrade the
monitors first, as usual: an older monitor adds the feature to a file system
when an MDS with this support takes a rank, as it does with the other features.
A subtree map that carries changes is also encoded so that an older MDS refuses
to decode it.

Turning the option off makes the next ``ESubtreeMap`` journal the whole
context. Once the older segments are trimmed, the journal no longer depends on
the objects.

Downgrading to an older major release is not supported. To go back to MDS
daemons of the same release that lack this support, take the file system down
with the option off, so that every rank stops with a journal that holds no
``ESubtreeMap`` with changes, then remove the feature:

.. prompt:: bash #

   ceph config set mds mds_subtree_map_checkpoint false
   ceph fs set <fs_name> down true
   ceph fs status <fs_name>  # wait until no rank is up
   ceph fs compat <fs_name> rm_incompat 13
   # downgrade and restart the MDS daemons
   ceph fs set <fs_name> down false

An older MDS that replays a journal with such an ``ESubtreeMap`` fails to decode
it and marks the rank damaged. Start MDS daemons with this support again, clear
the damage with ``ceph mds repaired <fs_name>:<rank>``, and downgrade as above.

If the objects of a rank are missing, damaged, or do not match its journal,
the MDS marks the rank damaged instead of replaying without the context. It
logs ``failed to load the subtree map checkpoint`` if it cannot read them, and
``replayed ESubtreeMap ... subtree map checkpoint shard <n> is at <seq>`` if
they hold another map than the journal needs (a missing object counts as
empty). See :ref:`disaster-recovery-experts` for how to recover.

Context-only inodes
~~~~~~~~~~~~~~~~~~~

Every journal event carries the inodes of the directories on the way to the
dentries it changes, and every ``ESubtreeMap`` carries those of the subtree roots
and bounds and of the directories above them. Replay needs them to rebuild the
path, not their xattrs or old inodes (one per snapshot that changed a
directory), yet these can make up most of the subtree map: large xattrs on the
directories of many export pins, for example.

With :confval:`mds_journal_context_only` enabled, these inodes are journaled
without their xattrs and old inodes, in the journal and in the subtree map
checkpoint. Replay keeps those of an inode that is already in its cache. For an
inode that replay adds, the MDS loads them before it serves requests: from the
dentry in the parent dirfrag object for an inode of its own, which is current
because any later change is journaled with the whole inode, and from the rejoin
of the other MDSs for a replica. If that read fails, the MDS respawns and the
next MDS of the rank replays and reads again. An inode whose dentry is gone from
the dirfrag object or cannot be decoded is counted in the ``mds_cache`` counter
``context_only_failed``, logged in the cluster log and recorded in the damage
table, and the MDS forces the file system read-only (``MDS_READ_ONLY``), so that
no change stores the inode again without its xattrs.

As with the checkpoint, the option takes effect only once the file system has
the incompat feature ``context-only journal inodes``, which it gets only on
request:

.. prompt:: bash #

   ceph fs compat <fs_name> add_incompat 14 "context-only journal inodes"
   ceph config set mds mds_journal_context_only true

``cephfs-journal-tool event recover_dentries`` keeps the xattrs and old
inodes of the dentries on disk when it writes such an inode. To go back to MDS
daemons of the same release that lack this support, turn the option off, take
the file system down, and remove the feature with
``ceph fs compat <fs_name> rm_incompat 14``.


Configurations
--------------

The targeted size of a log segment in terms of number of events is controlled by:

.. confval:: mds_log_events_per_segment

The number of minor mds log segments since last major segment is controlled by:

.. confval:: mds_log_minor_segments_per_major_segment

This controls how often the MDS trims expired log segments (higher the value, less
often the MDS updates the journal expiry position for trimming).

The target maximum number of segments is controlled by:

.. confval:: mds_log_max_segments

The MDS will often sit a little above this number due to non-major segments
awaiting trimming up to the next major segment.

To expire a segment, the MDS writes the backtrace of every inode created or
moved in it to the data pool, one write per inode. A segment full of new files
can need thousands of them, and the journal writes of the MDS wait behind them
on the OSDs. The number of these writes in flight, across all the segments
being expired, is limited by:

.. confval:: mds_log_expire_backtrace_max_inflight

The limit trades how fast segments expire against how much load the expiry
puts on the OSDs:

- If it is too low, segments expire more slowly than the MDS writes new ones.
  The journal then grows past ``mds_log_max_segments`` and the cluster reports
  the ``MDS_TRIM`` ("behind on trimming") health warning. Raise the limit.

- If it is too high, a burst of creates is followed by a burst of backtrace
  writes that fills the OSD queues, and journal writes, which go to the
  metadata pool, wait behind them. Clients then see creates and other updates
  that take seconds, while the MDS reports slow journal commits. Lower the
  limit.

Size the limit by the number of OSDs that store the backtraces, that is, the
OSDs of the first data pool of the file system, and of the data pools that
file layouts point to. The default of 256 was chosen with three NVMe OSDs,
that is, about 85 writes per OSD. With more OSDs, the limit can be raised in
proportion; with slower devices, such as HDDs, it should be lower. When the
metadata pool is on OSDs of its own, the journal does not compete with the
backtrace writes and the limit can be higher. The option can be changed at
runtime.

Whether the context of the subtree map is kept in checkpoint objects instead of
being journaled in every major segment is controlled by:

.. confval:: mds_subtree_map_checkpoint
