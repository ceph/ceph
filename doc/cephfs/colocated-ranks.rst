.. _cephfs-colocated-ranks:

Several MDS daemons in one process
==================================

.. note:: This is a developer-level feature. It is off by default, and
   cephadm and Rook do not deploy it.

A ``ceph-mds`` process normally runs one MDS daemon. With
:confval:`mds_instances` set to ``N``, it runs ``N`` MDS daemons. The first
is named by ``-i``, the others add ``.1``, ``.2``, ... to that name: the
process started with ``ceph-mds -i a`` and ``mds_instances = 3`` runs
``mds.a``, ``mds.a.1`` and ``mds.a.2``.

Each daemon has its own name, keyring, address, admin socket, log file,
monitor session and global ID. To the monitors and to clients they are
ordinary MDS daemons, each holding a rank or standing by, and they are
addressed as usual, for example ``ceph tell mds.a.1 status``. They share the
process: its memory, its configuration file and its options.

When to use it
--------------

Use it to run several active ranks of one file system on one large host.
When the exporting and the importing rank run in the same process, a subtree
export (see :doc:`multimds`) does less work:

- the inodes are handed over by reference and file dentries are moved
  between the two caches instead of being encoded and decoded;
- the importer journals only what a crash could lose, not every clean
  dentry of the subtree;
- clients are told about their moved caps after the export, in batches,
  instead of while the subtree is frozen;
- large exports are not split, and the other ranks of the process are
  always export targets.

Exports between processes work as before.

The ranks of a process share its fate: a crash, a kill or the loss of the
host takes all of them down, and they recover together. The monitors do not
know which daemons share a process: they place ranks and standbys daemon by
daemon. A standby process that may take over all the ranks of a process
needs the memory for all of them.

Setting it up
-------------

Set the option in the configuration file of the host, in the section of the
process or in ``[mds]``. It is read when the process starts:

.. code-block:: ini

    [mds.a]
        mds_instances = 3

Each extra daemon needs its own key, in its own data directory (by default
``/var/lib/ceph/mds/<cluster>-<name>/keyring``), with the same capabilities
as the first:

.. prompt:: bash #

   ceph auth get-or-create mds.a.1 mon 'allow profile mds' osd 'allow rw tag cephfs *=*' mds 'allow' mgr 'allow profile mds' -o /var/lib/ceph/mds/ceph-a.1/keyring

Options are per process. A change made with ``ceph tell mds.a.1 config
set`` or through the central configuration while the process runs applies
to every daemon of the process. Values that the extra daemons read from the
central configuration for their own name at startup are not shared.

Memory
------

Every daemon of a process allocates from the same memory. With
:confval:`mds_process_cache_memory_limit` set, each daemon of the process
that holds a rank (active or standby-replay) gets an equal share of it as
its cache limit; the share changes with the number of such daemons. With the
default of ``0``, each rank uses :confval:`mds_cache_memory_limit` as
usual.

Restarts
--------

A daemon that the monitors remove from the MDS map (``ceph mds fail
<name>``, ``ceph mds fail <fs>:<rank>``, or a rank stopped by lowering
``max_mds``), that is blocklisted, or that is told to ``respawn`` restarts
alone, in the same process. It comes back as a standby with a new global
ID, and the cache of its rank is freed. The other daemons of the process
keep their ranks and their clients.

The whole process is restarted instead, and all its ranks go through
replay, when:

- it runs only one daemon;
- the rank took part in an export to or from another rank of the process
  that is not yet safe without both: the importer has not journaled the
  import, or clients have not yet acknowledged the caps it announced after
  the export;
- the importer of such an export fails while the export is still in
  progress;
- the rank is damaged, or the daemon is in a state it cannot leave alone
  (for example a standby-replay daemon that fell behind).

Options
-------

.. confval:: mds_instances
.. confval:: mds_process_cache_memory_limit
.. confval:: mds_export_colocated_by_reference
.. confval:: mds_export_colocated_move
.. confval:: mds_import_colocated_journal_dirty_only
.. confval:: mds_export_colocated_lazy_caps
.. confval:: mds_export_colocated_lazy_caps_batch
.. confval:: mds_export_colocated_lazy_caps_interval
.. confval:: mds_export_colocated_lazy_caps_slice
.. confval:: mds_export_colocated_lazy_caps_route_ttl

Testing
-------

``vstart.sh`` takes ``MDS_INSTANCES=<n>`` (see
:ref:`dev_deploying_a_development_cluster`). The teuthology suite
``fs:colocated`` and the test module ``qa/tasks/cephfs/test_colocated_ranks.py``
run ranks in one process.
