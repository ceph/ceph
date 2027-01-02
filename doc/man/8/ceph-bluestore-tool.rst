:orphan:

======================================================
 ceph-bluestore-tool -- bluestore administrative tool
======================================================

.. meta::
   :description: The ceph-bluestore-tool commands that check, repair and reshard a BlueStore OSD, manage BlueFS devices and device labels, and report free space, with the options that they take.
   :ceph-page-type: reference

.. program:: ceph-bluestore-tool

Synopsis
========

| **ceph-bluestore-tool** *command*
  [ --dev *device* ... ]
  [ -i *osd_id* ]
  [ --path *osd path* ]
  [ --out-dir *dir* ]
  [ --log-file | -l *filename* ]
  [ --deep ]
| **ceph-bluestore-tool** fsck|repair --path *osd path* [ --deep ]
| **ceph-bluestore-tool** quick-fix --path *osd path*
| **ceph-bluestore-tool** qfsck       --path *osd path*
| **ceph-bluestore-tool** allocmap    --path *osd path*
| **ceph-bluestore-tool** restore_cfb --path *osd path*
| **ceph-bluestore-tool** recovery-compare --path *osd path*
| **ceph-bluestore-tool** show-label --dev *device* ...
| **ceph-bluestore-tool** show-label-at --dev *device* --offset *lba* ...
| **ceph-bluestore-tool** set-label-key --dev *device* -k *key* -v *value*
| **ceph-bluestore-tool** rm-label-key --dev *device* -k *key*
| **ceph-bluestore-tool** prime-osd-dir --dev *device* --path *osd path*
| **ceph-bluestore-tool** bluefs-export --path *osd path* --out-dir *dir*
| **ceph-bluestore-tool** bluefs-import --path *osd path* --input-file *file*
  --dest-file *bluefs file*
| **ceph-bluestore-tool** bluefs-super-dump --path *osd path*
| **ceph-bluestore-tool** bluefs-log-dump --path *osd path*
| **ceph-bluestore-tool** bluefs-bdev-new-wal --path *osd path* --dev-target *new-device* [--yes-i-really-mean-it]
| **ceph-bluestore-tool** bluefs-bdev-new-db --path *osd path* --dev-target *new-device* [--yes-i-really-mean-it]
| **ceph-bluestore-tool** bluefs-bdev-migrate --path *osd path* --dev-target *new-device* --devs-source *device1* [--devs-source *device2*] [--yes-i-really-mean-it]
| **ceph-bluestore-tool** free-dump|free-score|free-fragmentation
  --path *osd path* [ --allocator block/bluefs-wal/bluefs-db ]
| **ceph-bluestore-tool** bluefs-stats --path *osd path*
| **ceph-bluestore-tool** bluefs-files --path *osd path*
| **ceph-bluestore-tool** reshard --path *osd path* --sharding *new sharding* [ --sharding-ctrl *control string* ]
| **ceph-bluestore-tool** show-sharding --path *osd path*
| **ceph-bluestore-tool** trim --path *osd path*
| **ceph-bluestore-tool** zap-device --dev *dev path*
| **ceph-bluestore-tool** revert-wal-to-plain --path *osd path*
| **ceph-bluestore-tool** create-bdev-labels --path *osd path* --dev *device*



Description
===========

**ceph-bluestore-tool** is a utility to perform low-level administrative
operations on a BlueStore instance.

On an encrypted OSD, the LUKS mapping must be open before this tool can
use the BlueStore device. Stopping an OSD with cephadm closes that
mapping. See
https://docs.ceph.com/en/latest/cephadm/troubleshooting/#cephadm-encrypted-osd-store-tools

Commands
========

:command:`help`

   show help

:command:`fsck` [ --deep ] *(on|off) or (yes|no) or (1|0) or (true|false)*

   Run a consistency check on BlueStore metadata.  If *--deep* is specified, also read all object data and verify checksums.

:command:`repair`

   Run a consistency check *and* repair any errors we can.

:command:`quick-fix` --path *osd path*

   Run a shallow consistency check on BlueStore metadata and repair the errors
   that it can. The shallow check skips the slower parts of *fsck*, such as
   comparing allocated extents with the freelist and looking for stray omap
   data. Like *repair*, it converts usage statistics and omap data from older
   formats to the per-pool and per-PG formats. The OSD runs the same repair at
   startup when ``bluestore_fsck_quick_fix_on_mount`` is enabled and its data
   is still in an older format. The OSD must be stopped.

:command:`qfsck`

   Run a consistency check on BlueStore metadata comparing allocator data (from RocksDB CFB when exists; and if not, uses allocation-file) with ONodes state.

:command:`allocmap`

   Performs the same check done by qfsck and then stores a new allocation-file (command is disabled by default and requires a special build).

:command:`restore_cfb`

   Reverses changes done by the new NCB code (either through ceph restart or when running allocmap command) and restores RocksDB B Column-Family (allocator-map).

:command:`recovery-compare`

   Runs legacy onode recovery and multithread onode recovery. Prints timings and compares results.

:command:`bluefs-export`

   Export the contents of BlueFS (i.e., RocksDB files) to an output directory.

:command:`bluefs-import` --path *osd path* --input-file *file*
--dest-file *bluefs file*

   Copy the local *file* into BlueFS as *bluefs file*, a path such as
   db/000123.sst, and replace the BlueFS file if it already exists. The
   directory part of *bluefs file*, such as db or db.wal, must already exist
   in BlueFS. This is the reverse of *bluefs-export*, for one file.
   The OSD must be stopped.

:command:`bluefs-super-dump` --path *osd path*

   Print the BlueFS superblock as JSON: the BlueFS and OSD UUIDs, the
   sequence number, the block size, and the file node of the BlueFS log,
   which lists the extents that hold the log. The OSD must be stopped.

:command:`bluefs-log-dump` --path *osd path*

   Read the BlueFS log and print each transaction in it, with the operations
   that it holds, such as creating, linking, updating, and removing files and
   directories. This changes nothing on the OSD. The OSD must be stopped.

:command:`bluefs-bdev-sizes` --path *osd path*

   Print the device sizes, as understood by BlueFS, to stdout.

:command:`bluefs-bdev-expand` --path *osd path*

   Instruct BlueFS to check the size of its block devices and, if they have
   expanded, make use of the additional space. Please note that only the new
   files created by BlueFS will be allocated on the preferred block device if
   it has enough free space, and the existing files that have spilled over to
   the slow device will be gradually removed when RocksDB performs compaction.
   In other words, if there is any data spilled over to the slow device, it
   will be moved to the fast device over time.

:command:`bluefs-bdev-new-wal` --path *osd path* --dev-target *new-device*

   Adds WAL device to BlueFS, fails if WAL device already exists. Requires
   ``--yes-i-really-mean-it`` because ceph-volume normally performs this step
   and assigns LVM tags.

:command:`bluefs-bdev-new-db` --path *osd path* --dev-target *new-device*

   Adds DB device to BlueFS, fails if DB device already exists. Requires
   ``--yes-i-really-mean-it`` for the same reason as :command:`bluefs-bdev-new-wal`.
   
:command:`bluefs-bdev-migrate` --dev-target *new-device* --devs-source *device1* [--devs-source *device2*]

   Requires ``--yes-i-really-mean-it`` for the same reason as the other
   :command:`bluefs-bdev-new-*` commands.

   Moves BlueFS data from source device(s) to the target device. Source devices
   (except the main one) are removed on success. Expands the target storage
   (updates the size label), making "bluefs-bdev-expand" unnecessary. The
   target device can be either a new device or a device that is already
   attached. If the device is a new device, it is added to the OSD replacing
   one of the source devices. The following replacement rules apply (in the
   order of precedence, stop on the first match):

      - if the source list has DB volume - the target device replaces it.
      - if the source list has WAL volume - the target device replaces it.
      - if the source list has slow volume only - the operation isn't permitted and requires explicit allocation via a new-DB/new-WAL command.

:command:`show-label` --dev *device* [...]

   Show device label(s).
   The label may be printed while an OSD is running.

:command:`show-label-at` --dev *device* --offset *lba* [...]

   Show device label at specific disk location. Dedicated DB/WAL volumes have a single label at offset 0.
   Main device could have valid labels at multiple locations: 0/1GiB/10GiB/100GiB/1000GiB.
   The labels at some locations might not exist though. 
   The label may be printed while an OSD is running.

:command:`set-label-key` --dev *device* -k *key* -v *value*

   Set a label field or metadata key to *value*. The *size*, *osd_uuid*,
   *btime* and *description* fields of the label are set directly; any other
   *key* is stored as a free-form metadata entry. The value is written to every
   valid label location on the device.
   The OSD must be stopped before modifying its label.

:command:`rm-label-key` --dev *device* -k *key*

   Remove the metadata key *key* from the label, and fail if it is not present.
   Only the free-form metadata entries can be removed this way; the fields
   listed under *set-label-key* are always present.
   The OSD must be stopped before modifying its label.

:command:`free-dump` --path *osd path*
[ --allocator block/bluefs-wal/bluefs-db ]

   Dump all free regions in allocator.

:command:`free-score` --path *osd path*
[ --allocator block/bluefs-wal/bluefs-db ]

   Give a [0-1] number that represents quality of fragmentation in allocator.
   0 represents case when all free space is in one chunk. 1 represents worst possible fragmentation.

:command:`free-fragmentation` --path *osd path*
[ --allocator block/bluefs-wal/bluefs-db ]

   Give the allocator's own [0-1] rating of free space fragmentation, printed
   as *fragmentation_rating*. For the avl, btree, and stupid allocators, and
   the btree2 allocator inside hybrid_btree2, the rating is the number of free
   extents less one, divided by the number of free allocation units less one,
   so 0 means that all free space is in one extent and 1 means that every free
   extent is a single allocation unit. The bitmap allocator gives the fraction
   of its 512-unit regions with free space that are only partly free, so 0
   means that no region is partly free. The hybrid allocators, hybrid (the
   default) and hybrid_btree2, give the avl or btree2 rating; once some free
   space has spilled over to their bitmap allocator, they give the average of
   the two ratings, weighted by the free space that each holds. Unlike
   *free-score*, which weights free extents by size and is computed the same
   way for every allocator, the rating depends on the allocator type.
   The OSD must be stopped.

:command:`bluefs-stats` --path *osd path*

   Shows summary of BlueFS occupied space with split on devices: block/db/wal and roles: wal/log/db.

:command:`bluefs-files` --path *osd path*

   Lists all BlueFS managed files, printing name, size and space used on devices.

:command:`reshard` --path *osd path* --sharding *new sharding* [ --resharding-ctrl *control string* ]

   Changes sharding of BlueStore's RocksDB. Sharding is built on top of RocksDB column families.
   This option allows to test the performance of *new sharding* without the need to redeploy OSD.
   Resharding is usually a long process, which involves walking through entire RocksDB key space
   and moving some of them to different column families.
   Option --resharding-ctrl provides performance control over resharding process.
   Interrupted resharding will prevent OSD from running.
   Interrupted resharding does not corrupt data. It is always possible to continue previous resharding,
   or select any other sharding scheme, including reverting to original one.

:command:`show-sharding` --path *osd path*

   Show sharding that is currently applied to BlueStore's RocksDB.

:command:`trim` --path *osd path*

   An SSD that has been used heavily may experience performance degradation.
   This operation uses TRIM / discard to free unused blocks from BlueStore and BlueFS block devices,
   and allows the drive to perform more efficient internal housekeeping.
   If BlueStore runs with discard enabled, this option may not be useful.

:command:`zap-device` --dev *dev path*

   Zeros all device label locations. This effectively makes device appear empty.

:command:`revert-wal-to-plain` --path *osd path*

   Changes WAL files from envelope mode to the legacy plain mode.
   Useful for downgrades, or if you might want to disable this new feature (bluefs_wal_envelope_mode).

:command:`create-bdev-labels` --path *osd path* --dev *device*

   Writes a bdev label to BlueStore devices that originally did not support labeling.
   Reads metadata (e.g., fsid, ceph version) from --path and writes it to the device at --dev.
   Only the main device (block) gets full metadata; block.db or block.wal do not.
   The --dev path must be inside the --path directory, as its name determines the device role.
   Use --yes-i-really-really-mean-it to recreate corrupted labels.

Options
=======

.. option:: --dev *device*

   Add *device* to the list of devices to consider

.. option:: -i *osd_id*

   Operate as OSD *osd_id*. Connect to Monitors for OSD-specific options.
   If Monitor is unavailable, add --no-mon-config to read from ceph.conf instead.

.. option:: --devs-source *device*

   Add *device* to the list of devices to consider as sources for migrate operation

.. option:: --dev-target *device*

   Specify target *device* migrate operation or device to add for adding new DB/WAL.

.. option:: --path *osd path*

   Specify an osd path.  In most cases, the device list is inferred from the symlinks present in *osd path*.  This is usually simpler than explicitly specifying the device(s) with --dev. Not necessary if -i *osd_id* is provided.

.. option:: --out-dir *dir*

   Output directory for bluefs-export

.. option:: --input-file *file*

   Local file that *bluefs-import* copies into BlueFS.

.. option:: --dest-file *bluefs file*

   Path in BlueFS, such as db/000123.sst, that *bluefs-import* writes to.

.. option:: -l, --log-file *log file*

   file to log to

.. option:: --log-level *num*

   debug log level.  Default is 30 (extremely verbose), 20 is very
   verbose, 10 is verbose, and 1 is not very verbose.

.. option:: --deep

   deep scrub/repair (read and validate object data, not just metadata)

.. option:: -k, --key *key*

   Label field or metadata key name. Useful for *set-label-key* and
   *rm-label-key* actions.

.. option:: -v, --value *value*

   Value to store for the key named by --key. Useful for the *set-label-key*
   action.

.. option:: --allocator *name*

   Useful for *free-dump*, *free-score*, and *free-fragmentation* actions.
   Selects allocator(s).

.. option:: --resharding-ctrl *control string*

   Provides control over the resharding process. Specifies how often to refresh RocksDB iterator,
   and how large should commit batch be before committing to RocksDB. Option format is:
   <iterator_refresh_bytes>/<iterator_refresh_keys>/<batch_commit_bytes>/<batch_commit_keys>
   Default: 10000000/10000/1000000/1000

Additional ceph.conf options
============================

Any configuration option that is accepted by OSD can be also passed to **ceph-bluestore-tool**.
Useful to provide necessary configuration options when access to the Monitors or ceph.conf is impossible and the -i option cannot be used.

Device labels
=============

Every BlueStore block device has a block label at the beginning of the device.
The main device might optionally have additional labels at different locations
for the sake of OSD robustness.
You can dump the contents of the label with::

  ceph-bluestore-tool show-label --dev *device*

The main device will have a lot of metadata, including information
that used to be stored in small files in the OSD data directory.  The
auxiliary devices (db and wal) will only have the minimum required
fields (OSD UUID, size, device type, birth time).
The main device contains additional label copies at offsets: 1GiB, 10GiB, 100GiB and 1000GiB.
Corrupted labels are fixed as part of repair::

  ceph-bluestore-tool repair --dev *device*

Individual label entries can be changed or removed while the OSD is stopped::

  ceph-bluestore-tool set-label-key --dev *device* -k *key* -v *value*
  ceph-bluestore-tool rm-label-key --dev *device* -k *key*

OSD directory priming
=====================

You can generate the content for an OSD data directory that can start up a
BlueStore OSD with the *prime-osd-dir* command::

  ceph-bluestore-tool prime-osd-dir --dev *main device* --path /var/lib/ceph/osd/ceph-*id*

BlueFS log rescue
=====================

Some versions of BlueStore were susceptible to BlueFS log growing extremely large -
beyond the point of making booting OSD impossible. This state is indicated by
booting that takes very long and fails in _replay function.

This can be fixed by::
  ceph-bluestore-tool fsck --path *osd path* --bluefs_replay_recovery=true

It is advised to first check if rescue process would be successful::
  ceph-bluestore-tool fsck --path *osd path* \
  --bluefs_replay_recovery=true --bluefs_replay_recovery_disable_compact=true

If above fsck is successful, the fix procedure can be applied.

Availability
============

**ceph-bluestore-tool** is part of Ceph, a massively scalable,
open-source, distributed storage system. Please refer to the Ceph
documentation at https://docs.ceph.com for more information.


See also
========

:doc:`ceph-osd <ceph-osd>`\(8)
