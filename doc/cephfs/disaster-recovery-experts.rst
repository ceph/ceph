
.. _disaster-recovery-experts:

Advanced: Metadata repair tools
===============================

.. meta::
   :description: Repair CephFS metadata with expert-level tools that may cause additional damage if used improperly: back up and reset MDS journals, reset MDS tables and the MDS map, and rebuild metadata with cephfs-data-scan.
   :ceph-page-type: procedure

.. warning::

    If you do not have expert knowledge of CephFS internals, you will
    need to seek assistance before using any of these tools.

    The tools mentioned here can easily cause damage as well as fixing it.

    It is essential to understand exactly what has gone wrong with your
    file system before attempting to repair it.

    If you do not have access to professional support for your cluster,
    consult the ceph-users mailing list or the #ceph IRC/Slack channel.

.. note:: The Ceph file system must be offline before metadata repair tools can
   be used on it. The tools will complain if they are invoked when the file
   system is online. If any of the recovery steps do not complete successfully,
   DO NOT proceed to run any more recovery steps. If any recovery step fails,
   seek help from experts via mailing lists or IRC/Slack channels.

Journal export
--------------

Before attempting any dangerous operation, make a copy of the journal of every
MDS rank by running the following command:

.. prompt:: bash #

   cephfs-journal-tool --rank=<fs_name>:all journal export backup.bin

If the file system has more than one rank, this writes one file per rank,
named ``backup.bin.<rank>``.

The backed up journal will come in handy in case the recovery procedure does
not go as expected. The MDS journal can be restored to its original state by
importing from the backed up journal. Import takes one rank at a time:

.. prompt:: bash #

   cephfs-journal-tool --rank=<fs_name>:<rank> journal import backup.bin.<rank>

For a file system with a single rank, the file is ``backup.bin``.

Dentry recovery from journal
----------------------------

If a journal is damaged or for any reason an MDS is incapable of replaying it,
attempt to recover file metadata by running the following command:

.. prompt:: bash #

   cephfs-journal-tool --rank=<fs_name>:0 event recover_dentries summary

``cephfs-journal-tool`` has no default rank: ``--rank`` is required. Pass
``--rank=<fs_name>:<rank>`` to operate on one MDS rank, or
``--rank=<fs_name>:all`` to operate on all MDS ranks.

This command writes all inodes and dentries recoverable from the journal into
the backing store, but only if these inodes and dentries are higher-versioned
than the existing contents of the backing store. Any regions of the journal
that are missing or damaged will be skipped.

In addition to writing out dentries and inodes, this command updates the
InoTables of each ``in`` MDS rank, to indicate that any written inodes' numbers
are now in use. In simple cases, this will result in an entirely valid backing
store state.

.. warning::
   
    Large journal sizes can cause the tool's Resident Set Size (RSS) to spike
    significantly. Use the ``--max-rss <bytes>`` flag to limit memory usage, keeping the following
    in mind:

    * **Performance Impact:** Do not set this value too low. Restricting memory excessively will
        severely degrade runtime performance and prolong the recovery process.
    * **30% Buffer Rule:** Maintain a safety buffer of at least 30% relative to the tool's total
        memory budget. For example, if 100 GiB can be allotted to the tool, cap its RSS limit at
        70 GiB: ``--max-rss 75161927680``.

.. warning::

    The resulting state of the backing store is not guaranteed to be
    self-consistent, and an online MDS scrub will be required afterwards. The
    journal contents will not be modified by this command. Truncate the journal
    separately after recovering what you can.

.. _cephfs-journal-truncation:

Journal truncation
------------------

Use a command of the following form to truncate any journal that is corrupt or
that an MDS cannot replay:

.. prompt:: bash #

   cephfs-journal-tool --rank=<fs_name>:{<rank>|all} journal reset --yes-i-really-really-mean-it

``--rank`` is required. Pass ``--rank=<fs_name>:<rank>`` to reset the journal
of one MDS rank, or ``--rank=<fs_name>:all`` to reset the journals of all MDS
ranks.

Reset a journal only while all MDS daemons of the file system are down. To
stop them, run ``ceph fs fail <fs_name>``. Before the reset, run
``recover_dentries`` for each rank (see `Dentry recovery from journal`_).

If other ranks own dirfrags of the root directory, use the complete procedure.
Reset the journal of each rank, and then run ``ceph fs reset`` (see
`MDS map reset`_). If you reset the journal of a rank other than 0, and that
rank owned subtrees, reset the journals of all ranks. Otherwise, each MDS
daemon that takes rank 0 can fail in ``up:rejoin``.

A reset of the journal of rank 0 only is safe only in these cases: rank 0
owned all dirfrags of the root directory, or rank 0 owned only its MDS
directory (``~mds0``). If you are not sure, use the complete procedure.

After each reset of the journal of rank 0, also in the complete procedure,
rank 0 takes the fragment tree of the root directory from the root inode
object. If that fragment tree can be older than the dirfrag objects, run
``cephfs-data-scan scan_frags`` before you start the MDS daemons (see
:ref:`cephfs-dr-fragmented-root`).

After a reset of the journal of rank 0 only, rank 0 reads the fragment tree of
the root directory from the root inode object. A rank with an intact journal
keeps the dirfrags of the root directory that its journal claims. Rank 0 takes
only the dirfrags that no rank claims. If rank 0 also claims a dirfrag that
another rank keeps, rank 0 writes a cluster log message of this form::

    mds.1 keeps 8 dirfrag(s) of the root directory that mds.0 also claims: mds.0 gives up its claim

Some seconds after the ranks are active, rank 0 writes the fragment tree of
the other ranks to the root inode object. If rank 0 is in the draining set,
it moves the dirfrags of the root directory to the other ranks again after
the recovery (see :ref:`cephfs-drain-rank-0`). A reset of the journal of rank 0
only has these limits:

- The root inode object can have an older fragment tree after a dirfrag of
  the root directory moved between two ranks. Then the importing rank can
  fail in ``up:resolve`` at each start. Reset the journal of that rank too.
- If another rank owned a subtree below a dirfrag of the root directory that
  rank 0 takes, the subtree goes to rank 0. This limit also applies to each
  subtree of another rank after a reset of the journal of rank 0.
- If rank 0 owned a subtree below a dirfrag of the root directory that
  another rank keeps, no rank claims that subtree. The MDS daemon of the rank
  that owns the parent of the subtree then fails in ``up:rejoin`` at each
  start, with ``FAILED ceph_assert(auth >= 0)`` in
  ``MDCache::rejoin_send_rejoins()``. To recover, run ``ceph fs fail
  <fs_name>``, run ``recover_dentries`` for each rank, and reset the journals
  of all ranks. Other ranks keep dirfrags of the root directory during a
  drain of rank 0, and after ``ceph fs clear-drain <fs_name> 0`` until the
  dirfrags are back on rank 0 (see :ref:`cephfs-drain-rank-0`).

After a reset of the journal of rank 0, the cluster log can show the messages
``unmatched fragstat`` and ``inconsistent rstat on inode`` for the root
directory (inode ``0x1``). The MDS takes the statistics from the dirfrags.
When the file system is up again, run a recursive repair scrub:

.. prompt:: bash #

   ceph tell mds.<fs_name>:0 scrub start / recursive,repair

A scrub after this scrub must find no damage.

.. warning:: Resetting the journal *will* cause metadata to be lost unless the
   journal data has been extracted by other means such as ``recover_dentries``.
   Resetting the journal is likely to leave orphaned objects in the data pool
   and could result in the re-allocation of already-written inodes resulting in
   faulty behavior of the file system (bugs, etc..).

MDS table wipes
---------------

It is not the case that every MDS table must reset during the recovery
procedure. A reset of an MDS table is required if the corresponding RADOS
object is either missing (say, due to some PGs getting lost) or if the tables
are inconsistent with the metadata stored in the RADOS back-end. To check for
missing table objects, run commands of the following forms:

Session table:

.. prompt:: bash #

   rados -p <metadata-pool> stat mds0_sessionmap

Inode table:

.. prompt:: bash #

   rados -p <metadata-pool> stat mds0_inotable

Snap table:

.. prompt:: bash #

   rados -p <metadata-pool> stat mds_snaptable

.. note:: The ``sessionmap`` and the ``inotable`` objects are per MDS rank (the
   object names have rank number - mds0_inotable, mds1_inotable, etc..).

Even if a table object exists, it can be inconsistent with the metadata stored
in the RADOS back-end. However, it is hard to detect inconsistency without
bringing the file system online if the metadata is in fact inconsistent or
corrupted. In cases like this, the MDS marks itself as `down:damaged`. To reset
individual tables, run commands of the following forms:

Session table:

.. prompt:: bash #

   cephfs-table-tool 0 reset session

SnapServer:

.. prompt:: bash #

   cephfs-table-tool 0 reset snap

InoTable:

.. prompt:: bash #

   cephfs-table-tool 0 reset inode

The above commands act on the tables of a particular MDS rank. To operate on
all MDS ranks that are in the ``in`` state, replace the MDS rank in the above
commands with ``all``, as shown in the following commands:

Session table:

.. prompt:: bash #

   cephfs-table-tool all reset session

SnapServer:

.. prompt:: bash #

   cephfs-table-tool all reset snap

InoTable:

.. prompt:: bash #

   cephfs-table-tool all reset inode

.. note:: Remount or restart all CephFS clients after the session tables have
   been reset. 

MDS map reset
-------------

When the in-RADOS state of the file system (that is, the contents of the
metadata pool) has been somewhat recovered, it may be necessary to update the
MDS map to reflect the new state of the metadata pool. Use the following
command to reset the MDS map to a single MDS:

.. prompt:: bash #

   ceph fs reset <fs name> --yes-i-really-mean-it

After this command has been run, any in-RADOS state for MDS ranks other than
``0`` will be ignored. This means that running this command can result in data
loss.

Reset the journal of each rank before you run ``ceph fs reset`` (see `Journal
truncation`_). If the journal of rank 0 is intact, and other ranks owned
subtrees or dirfrags of the root directory, each MDS daemon that takes rank 0
can fail in ``up:rejoin``.

There is a difference between the effects of the ``fs reset`` command and the
``fs remove`` command. The ``fs reset`` command leaves rank ``0`` in the
``active`` state so that the next MDS daemon to claim the rank uses the
existing in-RADOS metadata. The ``fs remove`` command leaves rank ``0`` in the
``creating`` state, which means that existing root inodes on disk will be
overwritten. Running the ``fs remove`` command will orphan any existing files.

Recovery from missing metadata objects
--------------------------------------

Depending on which objects are missing or corrupt, you may need to run
additional commands to regenerate default versions of the objects.

Data pools
~~~~~~~~~~

A file system can have more than one data pool. ``ceph fs new`` sets the file
system's first data pool, also called its default data pool, and ``ceph fs
add_data_pool`` adds more. File layouts then direct a directory's files to
another data pool, for example to keep bulk data in an erasure-coded pool while
the default data pool is replicated. See :ref:`create-fs` and
:ref:`file-layouts`.

To see a file system's data pools, run the following command. The first data
pool listed is the default data pool:

.. prompt:: bash #

   ceph fs ls

The default data pool can't be changed or removed, and it holds the backtrace
of every file in the file system, including files whose data is in another
data pool. ``cephfs-data-scan`` calls it the *main* data pool:

- ``scan_extents`` reads every data pool, because each file's data objects are
  in the pool that its layout names. If you name the pools yourself, name all
  of them, the main data pool first. A file whose data is in a pool that you
  leave out is recovered as an empty file whose layout names the main data
  pool, and running the scans again doesn't correct it.
- ``scan_inodes`` and ``cleanup`` read only the main data pool, where the
  backtraces are. If you name a different pool, the tool stops with a warning
  unless you pass ``--force-pool``.

When you don't name any pools, the tool uses the file system's own pools, so
there is rarely a reason to name them. Scanning only some of a file system's
data pools isn't useful: ``scan_extents`` needs all of them, and the other
commands need only the main data pool.

If the cluster has more than one file system, pass ``--filesystem <fs_name>``
to every ``cephfs-data-scan`` command.

Running the data scan
~~~~~~~~~~~~~~~~~~~~~

Note the data scan tool can be time consuming. To enable progress updates
during its operation, enable the cli_api tool.

.. prompt:: bash #

    ceph mgr module enable cli_api

Track progress with ceph status command which will give an estimated completion
time for long running tasks.

.. prompt:: bash #

    ceph -s

The data scan tools (``scan_extents``, ``scan_inodes``, and ``scan_links``)
will automatically report their progress to the Ceph Manager if the ``cli_api``
module is enabled. Progress updates include:

- Number of objects processed and total objects
- Completion percentage
- Estimated time to completion (ETA)
- Average processing rate

Progress is updated approximately every 5 seconds and will appear in the output
of ``ceph -s`` under the "Progress" section. Each scan operation creates a
unique progress event identified by the operation name and process ID.

.. note:: The ``ceph`` command must be in your system PATH for progress updates
   to function. If progress updates are not appearing in ``ceph -s``, verify
   that:

   - The ``cli_api`` Manager module is enabled
   - The ``ceph`` command is available in your PATH
   - Your ``CEPH_CONF`` environment variable (if set) points to a valid
     configuration file

Progress updates will be automatically disabled if the system cannot
communicate with the Ceph Manager or if the required module is not available.
Console output will continue to show local progress information even if
Manager updates are disabled.

If the root inode or MDS directory (``~mdsdir``) is missing or corrupt, run the following command: 

Root inodes ("/" and MDS directory):

.. prompt:: bash #

   cephfs-data-scan init

This is generally safe to run, because this command skips generating the root
inode and the mdsdir inode if they exist. But if these inodes are corrupt, then
they must be regenerated. Corruption can be identified by trying to bring the
file system back online (at which point the MDS would transition into
``down:damaged`` with an appropriate log message [in the MDS log] pointing at
potential issues when loading the root inode or the mdsdir inode).  Another
method is to use the ``ceph-dencoder`` tool to decode the inodes.  This step is
a bit more involved.

Finally, you can regenerate metadata objects for missing files and directories
based on the contents of a data pool. This is a four-phase process:

#. Scan *all* objects to calculate size and mtime metadata for inodes:

   .. prompt:: bash #

      cephfs-data-scan scan_extents [<data pool> [<extra data pool> ...]]
#. Repair the dirfrags of directories, and the fragment tree of the root
   directory:

   .. prompt:: bash #

      cephfs-data-scan scan_frags
#. Scan the first object from every file to collect this metadata and
   inject it into the metadata pool:

   .. prompt:: bash #

      cephfs-data-scan scan_inodes [<data pool>]
#. Check inode linkages and fixing found errors:

   .. prompt:: bash #

      cephfs-data-scan scan_links

Run ``scan_frags`` before ``scan_inodes``. ``scan_inodes`` and ``scan_links``
stop with an error when the root directory needs a repair first. An example
is the loss of the object ``1.00000000`` of an unfragmented root directory. The
error message names the command to run (see
:ref:`cephfs-dr-fragmented-root`).

The tools can end with exit status 0 after an error on one object. Read the
messages on standard error after each command.

The ``scan_extents`` and ``scan_inodes`` commands may take a *very long* time
if the data pool contains many files or very large files.

To accelerate the process of running ``scan_extents`` or ``scan_inodes``, run
multiple instances of the tool:

Decide on a number of workers, and pass each worker a number within
the range ``0-(worker_m - 1)`` (that is, 'zero to "worker_m" minus 1').

The example below shows how to run four workers simultaneously:

::

    # Worker 0
    cephfs-data-scan scan_extents --worker_n 0 --worker_m 4
    # Worker 1
    cephfs-data-scan scan_extents --worker_n 1 --worker_m 4
    # Worker 2
    cephfs-data-scan scan_extents --worker_n 2 --worker_m 4
    # Worker 3
    cephfs-data-scan scan_extents --worker_n 3 --worker_m 4

    # Worker 0
    cephfs-data-scan scan_inodes --worker_n 0 --worker_m 4
    # Worker 1
    cephfs-data-scan scan_inodes --worker_n 1 --worker_m 4
    # Worker 2
    cephfs-data-scan scan_inodes --worker_n 2 --worker_m 4
    # Worker 3
    cephfs-data-scan scan_inodes --worker_n 3 --worker_m 4

It is **important** to ensure that all workers have completed the
``scan_extents`` phase before any worker enters the ``scan_inodes`` phase.

``scan_frags`` also accepts ``--worker_n`` and ``--worker_m``. Only worker 0
repairs the root directory, before it examines the other dirfrags. A
``scan_frags`` command without these options is worker 0. You can start all
``scan_frags`` workers at the same time. A worker other than 0 that finds the
root directory not repaired yet changes nothing and stops with an error. Run
that worker again after worker 0 ends. If worker 0 stops, for example at a
corrupt fnode, correct that problem first.

After completing the metadata recovery process, you may want to run a cleanup
operation to delete ancillary data generated during recovery. Use a command of
the following form to run a cleanup operation:

.. prompt:: bash #

   cephfs-data-scan cleanup [<data pool>]

The cleanup phase can be run with multiple instances to speed up execution::

    # Worker 0
    cephfs-data-scan cleanup --worker_n 0 --worker_m 4
    # Worker 1
    cephfs-data-scan cleanup --worker_n 1 --worker_m 4
    # Worker 2
    cephfs-data-scan cleanup --worker_n 2 --worker_m 4
    # Worker 3
    cephfs-data-scan cleanup --worker_n 3 --worker_m 4

.. note::

   The data pool parameters for ``scan_extents``, ``scan_inodes``, and
   ``cleanup`` are optional. See `Data pools`_ for which pools each command
   reads.

.. _cephfs-dr-fragmented-root:

Recovery with a fragmented root directory
-----------------------------------------

The MDS can fragment the root directory (see :ref:`cephfs-root-dirfrags`).
The root directory has no parent dentry, so its fragment tree is only in the
root inode object, ``1.00000000.inode``. The entries of a fragmented root
directory are in the dirfrag objects ``1.<frag>``. After a split, the object
``1.00000000`` holds no entries. The recovery tools rebuild the fragment tree
of the root directory from the dirfrag objects.

``cephfs-data-scan init``
~~~~~~~~~~~~~~~~~~~~~~~~~

When ``init`` writes a new root inode, it builds the fragment tree from the
dirfrag objects of the root directory. Each dirfrag object with a readable
fnode becomes a leaf of the fragment tree. The tool examines the dirfrags to
a depth of 12 bits, which is 4096 dirfrags. The tool does not find a dirfrag
with more bits, so the MDS does not read the entries of such a dirfrag. If the
root directory is fragmented, the tool prints a message of this form::

    Root directory: found <n> dirfrag objects, using fragment tree <tree>

If some of these objects have a corrupt fnode, the message also gives their
number.

Then the tool completes the leaves of the fragment tree:

- For each leaf that has no dirfrag object, the tool writes an empty dirfrag.
- For each leaf whose object has no fnode, the tool writes a new fnode. The
  entries of the object stay.
- A leaf with a corrupt fnode stops the tool, unless you add
  ``--force-corrupt`` (see `Corrupt fnodes`_).

For each dirfrag that it writes, the tool prints ``Created blank dirfrag
<frag> of 0x1``.

If the object ``1.00000000`` still has a readable fnode, ``init`` selects a
fragment tree with one dirfrag. This can occur if the MDS stopped after it
committed a split of the root directory, but before it removed the old
object. ``recover_dentries`` can also write entries into ``1.00000000`` if
the journal has events from before a split. Before you run ``init
--force-init`` after the loss of the root inode object, examine the objects
``1.*`` of the metadata pool. ``init`` prints no message in this case, because
the fragment tree has one dirfrag. ``scan_links`` then prints a message for
each dirfrag object ``1.<frag>`` that it ignores. If you see these messages
after ``init``, the leaves can hold the current entries of the root directory.

``init`` writes a new root inode only if the root inode object is missing.
To replace a corrupt root inode object, use ``init --force-init``. This
command also writes a new inode for the MDS directory of rank 0 (``~mds0``).
The new root inode does not keep the attributes and the snapshots of the old
root inode.

``cephfs-data-scan scan_frags``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``scan_frags`` repairs the dirfrags of directories. Before it examines the
other dirfrags, it compares the fragment tree in the root inode object with
the dirfrag objects of the root directory. If each leaf of the fragment tree
has a readable fnode, the tool prints nothing about the root directory.
Otherwise, the tool prints one or more of these messages:

- ``Root directory: keeping fragment tree <tree>``. The dirfrag objects do not
  give a better fragment tree, so the tool keeps the fragment tree.
- ``Root directory: dirfrag <frag> has a readable fnode, but it is not a leaf
  of fragment tree <tree> of the dirfrag objects``. The tool prints this
  message for each such leaf. A readable dirfrag above ``<frag>`` is a leaf
  of ``<tree>``. The tool then keeps the fragment tree of the root inode
  object and completes its leaves, as ``init`` does (see above).
  The MDS does not read the entries of the readable dirfrag above ``<frag>``.
  That dirfrag holds the current entries if a merge of the root directory did
  not remove all old objects, or if a split of the root directory stopped
  before it stored all new dirfrags. In that case, ``cephfs-data-scan init
  --force-init`` writes a new root inode with the fragment tree of the dirfrag
  objects.
- ``Root directory: dirfrag <frag> has a corrupt fnode, but it is not a leaf
  of fragment tree <tree> of the dirfrag objects``. The tool then keeps the
  fragment tree of the root inode object. Without ``--force-corrupt``, the
  tool stops (see `Corrupt fnodes`_).
- ``Root directory: fragment tree <old> does not agree with the <n> dirfrag
  objects, writing fragment tree <new>``. The tool writes the new fragment
  tree to the root inode object. It keeps the other fields of the inode.

Then the tool completes the leaves of the fragment tree, as ``init`` does
(see above).

If the root inode object is missing, ``scan_frags`` stops with the message
``Some or all system inodes are absent``. Run ``init`` first. If the root
inode object is corrupt, ``scan_frags`` prints this message and continues
with the other dirfrags::

    Root directory: the inode object 1.00000000.inode is missing or corrupt (<error>). The fragment tree of the root directory was not examined. 'cephfs-data-scan init' writes a new root inode (use 'init --force-init' if the object is corrupt).

``cephfs-data-scan scan_inodes`` and ``scan_links``
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Before ``scan_inodes`` and ``scan_links`` change an object, they examine each
leaf of the fragment tree in the root inode object. For each leaf with no
readable dirfrag object, they print a message of this form::

    Root directory: the object 1.<frag> of leaf <frag> does not exist.

The message ends with ``has no fnode`` or ``has a corrupt fnode`` in place of
``does not exist`` if that applies. Then they print a summary of this form::

    Root directory: <n> of <m> leaves of fragment tree <tree> in 1.00000000.inode have no readable dirfrag object. Run 'cephfs-data-scan scan_frags' to repair the fragment tree and the dirfrags of the root directory.

Then ``scan_inodes`` stops with ``scan_inodes: the root directory is not ready
for injections``, and ``scan_links`` stops with ``scan_links: the fragment
tree of the root directory does not agree with its dirfrag objects``. They
change nothing. Run ``scan_frags``, and then run the command again. If the
object of a leaf does not exist, ``scan_links`` tells you to run
``scan_frags``, ``scan_extents``, and ``scan_inodes`` first. Only
``scan_extents`` and ``scan_inodes`` recover the entries of a lost object.

If the root inode object is missing or corrupt, ``scan_inodes`` stops and
tells you to run ``init`` or ``init --force-init``. In this case,
``scan_links`` examines each dirfrag object of the root directory.

``scan_inodes`` never creates a dirfrag of the root directory. If the dirfrag
for an entry has no readable fnode, the tool does not inject the entry. It
prints a message of this form, with the repair command::

    Root directory: cannot inject into dirfrag <frag>: the object 1.<frag> does not exist.

``scan_links`` ignores a dirfrag object of the root directory that is not a
leaf of the fragment tree, and prints a message about it. The MDS does not
read such an object. If a dentry in such an object does not decode,
``scan_links`` does these steps in that run:

- It keeps the remote dentries that have no primary dentry.
- It does not lower a link count that is too high.
- It keeps the snapshots of the snapshot table that no other dentry refers
  to.

Thus, strays and snapshot IDs can stay. Run ``scan_links`` again after you
repair the object.

Exit status
~~~~~~~~~~~

``scan_inodes``, ``scan_links``, and a ``scan_frags`` worker other than 0 can
stop because a leaf of the root directory has no readable dirfrag object. Then
the exit status is 251. When ``scan_frags`` stops at a corrupt fnode, the exit
status is 234. Other errors give other exit statuses. Read the messages on
standard error to find the cause.

Corrupt fnodes
~~~~~~~~~~~~~~

If a leaf of the root directory has a corrupt fnode, ``init`` and
``scan_frags`` stop with a message of this form::

    Dirfrag <frag> of 0x1 has a corrupt fnode. Run 'cephfs-data-scan scan_frags --force-corrupt' to overwrite it.

For ``init``, the message names ``cephfs-data-scan init --force-init
--force-corrupt``. With ``--force-corrupt``, the tool writes a new fnode for
the dirfrag. The entries of the dirfrag stay in the object. The tool examines
each leaf before it writes a dirfrag. A run that stops at a corrupt fnode
writes no dirfrag object, but it can write the root inode object first.

If the corrupt leaf is not a leaf of the fragment tree of the dirfrag objects,
``scan_frags`` stops with a message that starts with ``Root directory: a leaf
of fragment tree <tree> has a corrupt fnode``. The message gives two repairs.
Select one of them:

- ``cephfs-data-scan scan_frags --force-corrupt`` keeps the fragment tree of
  the root inode object, and writes a new fnode for each corrupt leaf.
- ``cephfs-data-scan init --force-init`` writes a new root inode with the
  fragment tree of the dirfrag objects. Add ``--force-corrupt`` if a leaf of
  this fragment tree has a corrupt fnode.

Each repair hides the entries of the dirfrag objects that are not leaves of
the selected fragment tree.

Other tools and limits
~~~~~~~~~~~~~~~~~~~~~~

- ``first-damage.py`` examines each dirfrag object ``1.<frag>`` of the root
  directory.
- ``ceph fs reset`` keeps the incompat feature ``fragmented root directory``
  of the file system. In a cluster that was upgraded to Vampire, ``ceph fs new
  --recover`` makes a file system without the feature. The Monitors add the
  feature when an MDS daemon of Vampire or later takes rank 0. An MDS daemon
  of an older release cannot recover rank 0 of a fragmented root directory.
  If the cluster has an MDS daemon of an older release, add the feature
  before you make the file system joinable:

  .. prompt:: bash #

     ceph fs compat <fs_name> add_incompat 13 "fragmented root directory"
- If a dirfrag object of the root directory is damaged, the rank that reads
  the object is marked damaged. This rank can be a rank other than 0.
- ``cephfs-meta-injection`` cannot read or change entries directly in a
  fragmented root directory. It also cannot change an entry of a fragmented
  directory that is directly in a fragmented root directory. It stops with an
  error and writes nothing.
- The tools do not find a fragment tree in the root inode object that is older
  than the dirfrag objects, if each of its leaves has a readable dirfrag
  object. The MDS then reads only these leaves.
- Without ``--alternate-pool``, if the journal has events from before a split
  or a merge of the root directory, ``recover_dentries`` writes their entries
  into the old dirfrag objects. ``scan_links`` ignores such an object.
- ``ceph tell mds.<fs_name>:<rank> export dir`` does not export a fragmented
  directory, for example a fragmented root directory.

Known Limitations And Pitfalls
------------------------------

The disaster recovery process can be time consuming and daunting. The recovery
steps must be executed in the exact order as detailed above with the utmost
care, to ensure that failure in any step be understood clearly. You must be
able to decide with absolute certainty whether it is safe to proceed. If you
are confident that you can meet these challenges, study this list of
limitations and pitfalls before attempting disaster recovery:

#. The data-scan commands provide no way of estimating the time to completion
   of their operation. The ``scan_extents`` and ``scan_inodes`` steps scale
   with the number of objects in the data pool, and ``scan_links`` iterates
   over the metadata pool twice, so these steps can run for a very long time
   on large file systems without giving any progress indication.
#. It is important to perform a file system scrub after recovery before CephFS
   clients start using the file system.
#. In general, we do not recommend that you change any MDS-related settings
   (for example, ``max_mds``) while things are broken.
#. Disaster recovery is a manual process. Each step must be chosen and run
   by the operator according to the kind of metadata damage present; no tool
   currently automates the sequence.
#. A well-known trick (used by some community users) is to use the disaster
   recovery procedure (especially the ``recover_dentries`` step) when the MDS
   is somewhat stuck in the ``up_replay`` state due to a long journal. Before
   jumping onto invoking ``recover_dentries`` when the MDS takes a bit long to
   replay the journal, consider trying to speed up journal replay by following
   the procedure detailed in :ref:`cephfs_dr_stuck_during_recovery`.

Using an alternate metadata pool for recovery
---------------------------------------------

.. warning:: This procedure has not been extensively tested. We recommend 
   recovering the file system using the recovery procedure detailed above
   unless there is a good reason not to do so. This procedure should be
   undertaken with great care.

If an existing CephFS file system is damaged and inoperative, then it is
possible to create a fresh metadata pool and to attempt the reconstruction the
of the damaged and inoperative file system's metadata into the new pool, while
leaving the old metadata in place. This could be used to make a safer attempt
at recovery since the existing metadata pool would not be modified.

.. caution::

   During this process, multiple metadata pools will contain data referring to
   the same data pool. Extreme caution must be exercised to avoid changing the
   contents of the data pool while this is the case. After recovery is
   complete, archive or delete the damaged metadata pool.

#. Take down the existing file system in order to prevent any further
   modification of the data pool. Unmount all clients. When all clients have
   been unmounted, use the following command to mark the file system failed:

   .. prompt:: bash #

      ceph fs fail <fs_name>

   .. note::

      ``<fs_name>`` here and below refers to the original, damaged file system.

#. Create a recovery file system. This recovery file system will be used to
   recover the data in the damaged pool. First, the filesystem will have a data
   pool deployed for it. Then you will attach a new metadata pool to the new
   data pool. Then you will set the new metadata pool to be backed by the old
   data pool. 

   .. prompt:: bash #

      ceph osd pool create cephfs_recovery_meta
      ceph fs new cephfs_recovery cephfs_recovery_meta <data_pool> --recover --allow-dangerous-metadata-overlay

   .. note::

      You may rename the recovery metadata pool and file system at a future time.
      The ``--recover`` flag prevents any MDS daemon from joining the new file
      system.

#. Create the initial metadata for the file system:

   .. prompt:: bash #

      cephfs-table-tool cephfs_recovery:0 reset session

   .. prompt:: bash #

      cephfs-table-tool cephfs_recovery:0 reset snap

   .. prompt:: bash #
   
      cephfs-table-tool cephfs_recovery:0 reset inode

   .. prompt:: bash #

      cephfs-journal-tool --rank cephfs_recovery:0 journal reset --force --yes-i-really-really-mean-it

#. Use the following commands to rebuild the metadata pool from the data pool:

   .. prompt:: bash #

      cephfs-data-scan init --force-init --filesystem cephfs_recovery --alternate-pool cephfs_recovery_meta

   .. prompt:: bash #
   
      cephfs-data-scan scan_extents --alternate-pool cephfs_recovery_meta --filesystem <fs_name>

   .. prompt:: bash #
   
      cephfs-data-scan scan_inodes --alternate-pool cephfs_recovery_meta --filesystem <fs_name> --force-corrupt

   .. prompt:: bash #

      cephfs-data-scan scan_links --filesystem cephfs_recovery

   .. note::

      Each of the scan procedures above scans through the entire data pool.
      This may take a long time. See the previous section on how to distribute
      this task among workers.

   If the damaged file system contains dirty journal data, it may be recovered
   next with a command of the following form:

   .. prompt:: bash #

      cephfs-journal-tool --rank=<fs_name>:0 event recover_dentries list --alternate-pool cephfs_recovery_meta

   .. warning:: ``recover_dentries`` also writes the stray entries of the
      journal into the recovery pool. A stray entry is a file that was
      unlinked in the damaged file system. When an MDS daemon of the recovery
      file system is active, it purges these files and deletes their data
      objects. The two file systems share the data pool, so the damaged file
      system also loses these data objects.

   With ``--alternate-pool``, ``recover_dentries`` keeps the fragment tree of
   the root directory of the recovery pool. It writes each journal entry of the
   root directory into the dirfrag object of that tree. If a dirfrag of the
   journal is larger than the dirfrag of the recovery pool, the tool stops the
   event with an error. This does not occur after ``init --force-init`` into an
   empty pool.

#. After recovery, some recovered directories will have incorrect statistics.
   Ensure that the parameters :confval:`mds_verify_scatter` and
   :confval:`mds_debug_scatterstat` are set to false (the default) to prevent
   the MDS from checking the statistics:

   .. prompt:: bash #

      ceph config rm mds mds_verify_scatter

   .. prompt:: bash #

      ceph config rm mds mds_debug_scatterstat

   .. note::

      Verify that the config has not been set globally or with a local
      ``ceph.conf`` file.

#. Allow an MDS daemon to join the recovery file system:

   .. prompt:: bash #

      ceph fs set cephfs_recovery joinable true

#. Run a forward :doc:`scrub </cephfs/scrub>` to repair recursive statistics.
   Ensure that you have an MDS daemon running and issue the following command:

   .. prompt:: bash #

      ceph tell mds.cephfs_recovery:0 scrub start / recursive,repair,force

   .. note::

      Symbolic link recovery is supported starting in the Quincy release.
      Symbolic links were recovered as empty regular files before.

   It is recommended that you migrate any data from the recovery file system as
   soon as possible. Do not restore the old file system while the recovery file
   system is operational.

   .. note::

       If the data pool is also corrupt, some files may not be restored because
       the backtrace information associated with them is lost. If any data
       objects are missing (due to issues like lost placement groups on the
       data pool), the recovered files will contain holes in place of the
       missing data.

