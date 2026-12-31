.. _dev_mds_internals_quiesce:

MDS Quiesce Protocol
====================

The MDS quiesce protocol is a mechanism for "quiescing" (quieting) a tree in a
file system, stopping all write (and sometimes incidentally read) I/O.

The purpose of this API is to prevent multiple clients from interleaving reads
and writes across an eventually consistent snapshot barrier where out-of-band
communication exists between clients. This communication can lead to clients
wrongly believing they've reached a checkpoint that is mutually recoverable to
via a snapshot.

.. note:: This is documentation for the low-level mechanism in the MDS for
          quiescing a tree of files. The higher-level QuiesceDb is the
          intended API for clients to effect a quiesce.


Mechanism
---------

The MDS quiesces I/O using a new ``quiesce_path`` internal request that obtains
appropriate locks on the root of a tree and then launches a series of
sub-requests for locking other inodes in the tree. The locks obtained will
force clients to release caps and in-progress client/MDS requests to complete.

The sub-requests launched are ``quiesce_inode`` internal requests. These will
obtain "cap-related" locks which control capability state, including the
``filelock``, ``authlock``, ``linklock``, and ``xattrlock``. Additionally, the
new local lock ``quiescelock`` is acquired. More information on that lock in
the next section.

Locks that are not cap-related are skipped because they do not control typical
and durable metadata state. Additionally, only Capabilities can give a client
local control of a file's metadata or data.

Once all locks have been acquired, the cap-related locks are released and the
``quiescelock`` is relied on to prevent issuing Capabilities to clients for the
cap-related locks. This is controlled primarily by ``CInode:get_caps_*``
methods. Releasing these locks is necessary to allow other ranks with the
replicated inode to quiesce without lock state transitions resulting in
deadlock. For example, a client wanting ``Xx`` on an inode will trigger a
``xattrlock`` in ``LOCK_SYNC`` state to transition to ``LOCK_SYNC_EXCL``.  That
state would not allow another rank to acquire ``xattrlock`` for reading,
thereby creating deadlock, subject to quiesce timeout/expiration. (Quiesce
cannot complete until all ranks quiesce the tree.)

Finally, if the inode is a directory, the ``quiesce_inode`` operation traverses
all directory fragments and issues new ``quiesce_inode`` requests for any child
inodes.


Inode Quiescelock
-----------------

The ``quiescelock`` is a new local lock for inodes which supports quiescing
I/O.  It is a type of superlock where every client or MDS operation which
requires a wrlock or xlock on a "cap-related" inode lock will also implicitly
acquire a wrlock on the ``quiescelock``.

.. note:: A local lock supports multiple writers and only one exclusive locker. No read locks.

During normal operation in the MDS, the ``quiescelock`` is never held except
for writing. However, when a subtree is quiesced, the ``quiesce_inode``
internal operation will hold ``quiescelock`` exclusively for the entire
lifetime of the ``quiesce_inode`` operation. This will deny the **new**
acquisition of any other cap-related inode lock.  The ``quiescelock`` must be ordered
before all other locks (see ``src/include/ceph_fs.h`` for ordering) in order to
act as this superlock.

One primary reason for this ``quiescelock`` is to prevent a client request from
blocking on acquiring locks held by ``quiesce_inode`` (e.g. ``filelock`` or
``quiescelock``) while still holding locks obtained during normal path
traversal. Notably, the important locks are the ``snaplock`` and ``policylock``
obtained via ``Locker::try_rdlock_snap_layout`` on all parents of the root
inode of the request (the ``ino`` in the ``filepath`` struct). If that
operation waits with those locks held, then a future ``mksnap`` on the root
inode will be impossible.

.. note:: The ``mksnap`` RPC only acquires a wrlock (write lock) on the
          ``snaplock`` for the inode to be snapshotted.

The way ``quiescelock`` helps prevent this is by being the first **mandatory**
lock acquired when acquiring a wrlock or xlock on a cap-related lock.
Additionally, there is also special handling when it cannot be acquired: all
locks held by the operation are dropped and the operation waits for the
``quiescelock`` to be available. The lock is mandatory in that a call to
``Locker::acquire_locks`` with a wrlock/xlock on a cap-related lock  will
automatically include (add) the ``quiescelock``.

So, the expected normal flow is that an operation like ``mkdir`` will perform
its path traversal, acquiring parent and dentry locks, then attempt to acquire
locks on the parent inode necessary for the creation of a dentry. The operation
will fail to acquire a wrlock on the automatically included ``quiescelock``,
add itself to the ``quiescelock`` wait list, and then drop all held locks.


Lookups and Exports
-------------------

Quiescing a tree results in a number of ``quiesce_inode`` operations for each
inode under the tree. Those operations have a shared lifetime tied to the
parent ``quiesce_path`` operation. So, once operations complete quiesce (but do
not finish and release locks), the operations sit with locks held and do not
monitor the state of the tree. This means we need to handle cases where new
metadata is imported.

If an inode is fetched via a directory ``lookup`` or ``readdir``, the MDS will
check if its parent is quiesced (i.e. is the parent directory ``quiescelock``
xlocked?). If so, the MDS will immediately issue an dispatch a
``quiesce_inode`` operation for that inode. Because it's a fresh inode, the
operation will immediately succeed and prevent the client from being issued
inappropriate capabailities.

The second case is handling subtree imports from another rank. This is
problematic since the subtree import may have inodes with inappropriate state
that would invalidate the guarantees of the reportedly "quiesced" tree. To
avoid this, importer MDS will skip discovery of the root inode for an import if
it encounters a directory inode that is quiesced. If skipped, the rank
will send a NAK message back to the exporter which will abort the export.


Exports and Fragment Operations Above the Quiesce Root
------------------------------------------------------

A ``quiesce_path`` request keeps an rdlock and an auth pin on each dentry of
its path, from the root directory to the quiesce root, until the request
ends. The request ends when the quiesce set is released, canceled, expired,
or timed out, when the set fails, or when the op is killed. Thus a dirfrag on
this path cannot freeze. An export or a fragment operation (a split or a
merge) of such a dirfrag would stay in the freezing state until the release.
While a dirfrag freezes, the requests that need an auth pin in it wait too,
also the requests outside the quiesce root.

The rules of ``quiesce_inode`` apply only to the dirfrags at and below the
quiesce root. For the dirfrags above the root, the MDS keeps the root inode of
each live ``quiesce_path`` request. ``MDCache::is_on_quiesce_path()`` tells if
a dirfrag is on the path of such a root:

- ``Migrator::export_dir()`` does not export such a dirfrag.
- ``MDCache::can_fragment()`` refuses a split or a merge of such a dirfrag.
- When a ``quiesce_path`` request finds its root,
  ``MDCache::quiesce_overdrive_path()`` cancels each export and each fragment
  operation that is not frozen yet and that freezes a dirfrag of the path.

An export of a dirfrag that is not on the path continues. A refused operation
can start again after the release: the balancer tries an export pin again on
each tick, and it splits or merges a directory again when the directory gets
new hits. The quiesce of a quarantine holds no auth pins, so it does not stop
these operations.


Quiesce Database Cluster and Stopping Ranks
-------------------------------------------

The Monitors calculate the quiesce database cluster of each file system from
its MDS map (``MDSMap::calc_quiesce_db_cluster()``). The members are the MDS
daemons in ``up:active``, and the MDS daemons in ``up:stopping`` that quiesce
their metadata (``mds_info_t::quiesces_when_stopping()``). A daemon of an
older release in ``up:stopping`` is not a member. It resets its quiesce
agent, and its inactive responder acknowledges a quiesce without the roots.
The leader counts a root that an acknowledgement does not list as
``QUIESCING``, so such a member would keep each set in ``QUIESCING`` until the
timeout.

The leader is the member in ``up:active`` with the lowest rank. A member in
``up:stopping`` is the leader only if no member is in ``up:active``, because
it leaves the cluster when its rank is stopped. Then the member in
``up:stopping`` with the lowest rank is the leader.

A member in ``up:stopping`` keeps its quiesce agent and executes
``quiesce_path`` requests like an active rank. It does not export a dirfrag on
the path of a quiesce root or a dirfrag of a quiesced inode. Thus the stop of
a rank that owns such a dirfrag, or metadata below a quiesce root, waits until
the set ends: it is released, canceled, expired, or timed out, or it fails.

A stopping rank can leave with nothing to quiesce
(``MDCache::is_leaving_with_nothing_to_quiesce()``). This is true when the
rank has no import in progress, all its strays left the rank, and:

- the rank of the root directory (``MDSMap::get_root()``) has no client
  session that is not closed. This rank keeps its subtrees: it does not
  export them in a stop. This rank stops only as the last rank.
- each other rank exported all its subtrees, and it has no auth subtree
  other than its MDS directory. The dirfrag of a directory in a stray
  directory does not count.

Such a rank completes a new ``quiesce_path`` request at once, with no
traverse. It also drops the locks and the pins of each complete
``quiesce_path`` request (``MDCache::quiesce_path_drop_holds()``), so that it
can empty its cache. The request stays active, and the agent continues to
report the root as ``QUIESCED``. At the release, the agent cancels the
request.

A rank other than the rank of the root directory has one more case. If it has
no auth subtree other than its MDS directory, no client session, and no root
inode in its cache, it completes a request for a path from the root directory
at once, also while it migrates its strays. Without this case, the traverse
cannot discover the root inode, and the set fails with ``-ESTALE``.

A rank other than 0 in ``up:draining`` (see :ref:`cephfs-drain`) has the same
rules as a rank in ``up:stopping``. It is a member of the quiesce database
cluster, it is the leader only if no member has the active role, and it can
leave with nothing to quiesce. Only a daemon of this release can be in
``up:draining``.

Rank 0 in ``up:draining`` has the active role (``MDSMap::has_active_role()``):
it does not leave the file system, so it has the rules of a rank in
``up:active``. It is a member, and it stays the leader. It does not leave
with nothing to quiesce. The drain of rank 0 does not move the dirfrags on
the path of a quiesce root, so a quiesce set delays the drain of rank 0 (see
:ref:`cephfs-drain-quiesce`).
