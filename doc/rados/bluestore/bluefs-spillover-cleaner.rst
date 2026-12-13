=========================
BlueFS Spillover Cleaner
=========================

.. meta::
   :description: The BlueFS spillover cleaner, which migrates spillover files from the slow device back to the DB device: its phases, options, stats command, and output fields.
   :ceph-page-type: reference

Overview
========

BlueFS may place files on the slow device when the DB device
runs out of free space. This condition is known as spillover.

The BlueFS Spillover Cleaner is a background component that periodically
scans for spillover files and attempts to migrate them back to
the DB device when sufficient space becomes available.

Spillover is most commonly observed when the DB device becomes full,
for example large RocksDB compactions after OSD crashes, upgrades that change
RocksDB behavior.

The cleaner is disabled by default.

Operation
=========

The cleaner operates in two phases:

Active Phase:

- Scan for files located on the slow device.
- Migrate those files back to the DB device.
- While migration is in progress, the cleaner throttles itself according to :confval:`bluefs_spillover_cleaner_work_ratio` to reduce interference with foreground I/O.

Idle Phase:

- When a scan migrates no files, the cleaner waits for the interval set by
  :confval:`bluefs_spillover_idle_time` before scanning again.

Configuration
=============

Enable cleaner
--------------

.. confval:: bluefs_spillover_cleaner

Idle Time
-------------

.. confval:: bluefs_spillover_idle_time

Work ratio
----------

.. confval:: bluefs_spillover_cleaner_work_ratio

Higher values make migration more aggressive, while lower values reduce
resource consumption.

Migration behavior
==================

The cleaner skips files open for writing and files that still have extents
on the WAL device. It allocates space for an entire file on the DB device
before copying in bounded chunks. For ordinary files it copies only through
the last block containing file data. It keeps the old extents until the new
mapping has been committed to the BlueFS log.

Adaptive volume selection
-------------------------

Set :confval:`bluestore_volume_selection_policy` to ``adaptive`` and restart
the OSD to prefer the dedicated DB device for SSTs at every RocksDB level,
including files in ``db.slow``. If an allocation would leave too little DB
space for RocksDB WALs, BlueFS uses the slow device. The cleaner uses the same
test when it allocates DB space for a file it is moving back. If enabled, it
can return spillover files to DB as space becomes available.

BlueFS tracks the largest combined allocation of all WAL files and the
largest combined allocation of WAL extents outside the WAL device. The DB
target covers the greater of that observed spillover and the portion of peak
WAL allocation that cannot fit on the WAL device. When the WAL device has
less than one RocksDB write buffer free, the target is at least one write
buffer. BlueFS subtracts WAL extents already on DB from the target to get the
remaining reserve. There is no disk format change. On restart, BlueFS
rebuilds WAL usage from the journal; history no longer in the journal is not
restored. WAL files and the BlueFS log can use the reserved space. If there is
no dedicated DB device, BlueFS still prefers the WAL device for these files
and does not reserve space on the main device.

``bluefs stats`` reports the current and peak allocated bytes for WAL files.
``bluefs stats reset`` resets the WAL peak to its current usage.

Admin Commands
==============

Display spillover cleaner status:

.. prompt:: bash #

   ceph tell osd.N bluefs spillover cleaner stats

Example output:

.. code-block::

   {
    "Files Migrated": [
        ...
        "db/000084.sst size=0xf8cd6 migrated=0x100000 from dev=2->1 ts=2026-07-22T18:49:42.555723+0000",
        "db/000086.sst size=0xfdd34 migrated=0x100000 from dev=2->1 ts=2026-07-22T18:49:42.595349+0000",
        "db.wal/000078.log size=0x19de2e2 migrated=0x2400000 from dev=2->1 ts=2026-07-22T18:49:42.694700+0000",
        "db.wal/000079.log size=0x19d32f7 migrated=0x2400000 from dev=2->1 ts=2026-07-22T18:49:43.424059+0000",
        "db.wal/000080.log size=0xd1a637 migrated=0x1200000 from dev=2->1 ts=2026-07-22T18:49:44.204353+0000",
        "db.wal/000081.log size=0xcbeaf5 migrated=0x1200000 from dev=2->1 ts=2026-07-22T18:49:44.618457+0000",
        "db.wal/000082.log size=0xd6737 migrated=0x1200000 from dev=2->1 ts=2026-07-22T18:49:44.892949+0000",
        "db.wal/000083.log size=0x696fe8 migrated=0x1200000 from dev=2->1 ts=2026-07-22T18:49:45.279432+0000"
    ],
    "pending_files": [
        "db.wal/000091.log",
        "db.wal/000092.log",
        "db.wal/000093.log",
        "db.wal/000094.log",
        "db.wal/000095.log",
        ...
    ],
    "active_files": [
        "db.wal/000085.log num_writers=1",
        "db.wal/000087.log num_writers=1",
        "db.wal/000088.log num_writers=1",
        "db.wal/000089.log num_writers=1",
        "db.wal/000090.log num_writers=1"
    ],
    "last_scan_time": "2026-07-22T18:51:15.895644+0000"
   }

Interpreting Cleaner Stats
==========================

The spillover cleaner operates in repeated scan cycles of alternating Active and Idle phases.
The output of ``ceph tell osd.N bluefs spillover cleaner stats`` shows the
current cycle state and migration history of spillover cleaner.

``Files Migrated``
  Contains a list of entries for files that have been recently migrated from the slow device
  to the DB device.

  Example entry::

     db/000084.sst size=0xf8cd6 migrated=0x100000 from dev=2->1 ts=2026-07-22T18:49:42.555723+0000

``pending_files``
  At the beginning of each cycle, the spillover cleaner scans for files on the slow device and adds them to ``pending_files``.
  These files are later processed one by one.

  - Successfully migrated files are removed from ``pending_files`` and added
    to ``Files Migrated``.
  - Files open for write are removed from ``pending_files`` and reported
    in ``active_files`` for that cycle.

  A new scan is performed at the beginning of the next cycle.

``active_files``
  Contains files that have active writers when the cleaner attempted to
  migrate them. Migration of these files are skipped during the current cycle.

``last_scan_time``
  Shows the time of the most recent cleaner scan.

Testing
=======

For testing purposes, allocations can be forced onto the slow device.

.. confval:: bluefs_debug_force_slow

Example:

.. prompt:: bash #

   ceph config set osd bluefs_debug_force_slow true

This option is intended only for development and testing.
