.. _MDS Config Reference:

======================
 MDS Config Reference
======================

.. meta::
   :description: The Metadata Server (MDS) options for cache, directories, beacons, the balancer, sessions, the op tracker and dmClock QoS, how to set and view them, and developer options that can crash the MDS.
   :ceph-page-type: reference

These options configure the Ceph Metadata Server (MDS). The options under
`Developer Options`_ are for testing and debugging. Some of them crash the MDS
or delete metadata on purpose.

To set an option for every MDS, or for one MDS, run a command of one of the
following forms:

.. prompt:: bash #

   ceph config set mds <option> <value>
   ceph config set mds.<name> <option> <value>

To see the MDS options that are set in the Monitor configuration database, run
``ceph config get mds``. To see the options that a running MDS uses with
values other than their defaults, run either of the following commands:

.. prompt:: bash #

   ceph config show mds.<name>
   ceph tell mds.<name> config diff

Here ``<name>`` is the name of the MDS daemon, as shown by ``ceph fs status``,
or in the ``NAME`` column of ``ceph orch ps --daemon-type mds`` without its
leading ``mds.``. For more on these commands, see
:ref:`configuring-ceph-api` and :ref:`configuring_ceph_runtime_view`. For
everything else about setting options, see :ref:`configuring-ceph`.

.. confval:: mds_cache_mid
.. confval:: mds_allow_batched_ops
.. confval:: mds_dir_max_commit_size
.. confval:: mds_dir_prefetch_backend
.. confval:: mds_dir_prefetch_backend_max
.. confval:: mds_dir_max_entries
.. confval:: mds_decay_halflife
.. confval:: mds_beacon_interval
.. confval:: mds_beacon_grace
.. confval:: mon_mds_blocklist_interval
.. confval:: mds_reconnect_timeout
.. confval:: mds_tick_interval
.. confval:: mds_scatter_nudge_interval
.. confval:: mds_client_prealloc_inos
.. confval:: mds_early_reply
.. confval:: mds_default_dir_hash
.. confval:: mds_bal_sample_interval
.. confval:: mds_bal_replicate_threshold
.. confval:: mds_bal_unreplicate_threshold
.. confval:: mds_bal_replica_discover_reads
.. confval:: mds_bal_skip_replicate_ephemeral_random
.. confval:: mds_bal_split_size
.. confval:: mds_bal_split_rd
.. confval:: mds_bal_split_wr
.. confval:: mds_bal_split_bits
.. confval:: mds_bal_merge_size
.. confval:: mds_bal_interval
.. confval:: mds_bal_fragment_interval
.. confval:: mds_bal_fragment_fast_factor
.. confval:: mds_bal_fragment_size_max
.. confval:: mds_bal_idle_threshold
.. confval:: mds_export_ephemeral_fragtree_min_entries
.. confval:: mds_export_ephemeral_fragtree_gather_ratio
.. confval:: mds_replay_interval
.. confval:: mds_min_caps_per_client
.. confval:: mds_symlink_recovery
.. confval:: mds_extraordinary_events_dump_interval
.. confval:: mds_session_blocklist_on_evict
.. confval:: mds_enable_op_tracker
.. confval:: mds_op_complaint_time
.. confval:: mds_op_history_size
.. confval:: mds_op_history_duration

The following options control the dmClock QoS scheduler for client
metadata requests. See :ref:`mds-qos` for an explanation of the
feature and a worked example.

.. confval:: mds_dmclock_enable
.. confval:: mds_dmclock_reservation
.. confval:: mds_dmclock_weight
.. confval:: mds_dmclock_limit

.. _mds-metadata-heavy-workloads:

Metadata-heavy workloads
==========================

Workloads with many small files or heavy metadata churn (create/unlink/rename,
xattr and directory operations) can exceed the defaults tuned for general-purpose file systems. If MDS memory pressure, slow requests, or eviction storms
appear under this load, consider:

- Running multiple active MDS ranks (see :ref:`cephfs-multimds`) so metadata is
  sharded across ranks.
- Raising :confval:`mds_cache_memory_limit` and related cache controls when
  the MDS hosts have RAM to spare.
- Increasing :confval:`mds_dir_max_entries` when single directories grow very
  large.
- Enabling FastEC on supported releases when the file system stores large
  numbers of small files (see :ref:`create-fs`).

Tune gradually and watch ``ceph fs status``, MDS perf counters, and
:ref:`cephfs-health-messages` while changing these settings.

Developer Options
=================

.. important:: These options are internal. They are listed here only to
   complete the list of options.

.. confval:: mds_dirstat_min_interval
.. confval:: mds_log_skip_corrupt_events
.. confval:: mds_bal_max
.. confval:: mds_bal_max_until
.. confval:: mds_bal_mode
.. confval:: mds_bal_min_rebalance
.. confval:: mds_bal_overload_epochs
.. confval:: mds_bal_min_start
.. confval:: mds_bal_need_min
.. confval:: mds_bal_need_max
.. confval:: mds_bal_midchunk
.. confval:: mds_bal_minchunk
.. confval:: mds_shutdown_check
.. confval:: mds_thrash_exports
.. confval:: mds_thrash_fragments
.. confval:: mds_dump_cache_on_map
.. confval:: mds_dump_cache_after_rejoin
.. confval:: mds_verify_scatter
.. confval:: mds_debug_scatterstat
.. confval:: mds_debug_frag
.. confval:: mds_debug_auth_pins
.. confval:: mds_debug_subtrees
.. confval:: mds_kill_mdstable_at
.. confval:: mds_kill_export_at
.. confval:: mds_kill_import_at
.. confval:: mds_kill_link_at
.. confval:: mds_kill_rename_at
.. confval:: mds_inject_skip_replaying_inotable
.. confval:: mds_kill_after_journal_logs_flushed
.. confval:: mds_wipe_sessions
.. confval:: mds_wipe_ino_prealloc
.. confval:: mds_skip_ino
.. confval:: subv_metrics_window_interval
