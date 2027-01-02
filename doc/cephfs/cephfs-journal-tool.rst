
cephfs-journal-tool
===================

.. meta::
   :description: The cephfs-journal-tool syntax for experts, a dangerous tool that edits CephFS journals: its journal, header and event modes, event filters and output modes, options and examples.
   :ceph-page-type: reference

Purpose
-------

If a CephFS journal has become damaged, expert intervention may be required
to restore the file system to a working state.

The ``cephfs-journal-tool`` utility provides functionality to aid experts in
examining, modifying, and extracting data from journals.

.. warning::

    This tool is **dangerous** because it directly modifies internal
    data structures of the file system.  Make backups, be careful, and
    seek expert advice.  If you are unsure, do not run this tool. As a
    precaution, cephfs-journal-tool doesn't work on an active filesystem.

Syntax
------

.. parsed-literal::

    cephfs-journal-tool --rank=<fs_name>:{<rank>|all} [:ref:`options<cephfs_journal_tool_options>`] journal <inspect|import|export|reset>
    cephfs-journal-tool --rank=<fs_name>:{<rank>|all} [:ref:`options<cephfs_journal_tool_options>`] header <get|set> <trimmed_pos|expire_pos|write_pos|pool_id> <value>
    cephfs-journal-tool --rank=<fs_name>:{<rank>|all} [:ref:`options<cephfs_journal_tool_options>`] header recover [--force]
    cephfs-journal-tool --rank=<fs_name>:{<rank>|all} [:ref:`options<cephfs_journal_tool_options>`] event <get|splice|recover_dentries> [filter] <list|json|summary|binary>

Every command requires ``--rank``. Give the file system and either an MDS rank,
for example ``--rank=cephfs:0``, or ``all`` for every rank. A rank without a
file system, such as ``--rank=0``, is refused even when there is only one file
system.

The tool operates in three modes: ``journal``, ``header`` and ``event``,
meaning the whole journal, the header, and the events within the journal
respectively.

Journal mode
------------

This should be your starting point to assess the state of a journal.

* ``inspect`` reports on the health of the journal.  This will identify any
  missing objects or corruption in the stored journal.  Note that this does
  not identify inconsistencies in the events themselves, just that events are
  present and can be decoded.

* ``import`` and ``export`` read and write binary dumps of the journal
  in a sparse file format. Pass the filename as the last argument. The import operation checks
  if the imported journal FSID matches with the online cluster FSID. Using ``--force`` skips
  the FSID check. The export operation may not work reliably for journals which are damaged (missing
  objects).

* ``reset`` truncates a journal, discarding any information within it. It
  requires the ``--yes-i-really-really-mean-it`` flag. Using ``--force`` does
  a hard reset without trying to recover from on-disk. Pass ``--force`` before
  ``--yes-i-really-really-mean-it``.


Example: journal inspect
~~~~~~~~~~~~~~~~~~~~~~~~

::

    # cephfs-journal-tool --rank=<fs_name>:0 journal inspect
    Overall journal integrity: DAMAGED
    Objects missing:
      0x1
    Corrupt regions:
      0x400000-ffffffffffffffff

Example: Journal import/export
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

::

    # cephfs-journal-tool --rank=<fs_name>:0 journal export myjournal.bin
    journal is 4194304~80643
    read 80643 bytes at offset 4194304
    wrote 80643 bytes at offset 4194304 to myjournal.bin
    NOTE: this is a _sparse_ file; you can
        $ tar cSzf myjournal.bin.tgz myjournal.bin
          to efficiently compress it while preserving sparseness.

    # cephfs-journal-tool --rank=<fs_name>:0 journal import myjournal.bin
    undump myjournal.bin
    start 4194304 len 80643
    writing header 200.00000000
     writing 4194304~80643
    done.

.. note::

    It is wise to use the ``journal export <backup file>`` command to make a journal backup
    before any further manipulation.

.. note::

    With ``mds_subtree_map_checkpoint`` enabled, the journal depends on the
    checkpoint objects ``mds<rank>_subtreemap.*`` in the metadata pool, which
    ``journal export`` does not include. An imported journal can be replayed
    only if those objects have not moved on since the export; otherwise the MDS
    marks the rank damaged. ``event recover_dentries`` does not need the
    objects, so it can still be run on such a journal.

Header mode
-----------

* ``get`` outputs the current content of the journal header

* ``set`` modifies an attribute of the header.  Allowed attributes are
  ``trimmed_pos``, ``expire_pos``,  ``write_pos`` and ``pool_id``.

* ``recover``  recover corrupted journal pointers within the ``mdlog``.
  It enumerates the journal events and determines safe fallback offsets:

  * ``trimmed_pos``: Set to the first event discovered in the log segment.
  * ``expire_pos``: Set to the first major segment event.
  * ``read_pos``: Set to the first major segment event.
  * ``write_pos``: Set to the first position immediately following the last valid event.

.. note::

   The scope of this command is limited to scenarios where it is reasonably certain that the
   journal's starting position (``expire_pos``) is sane. It trusts this starting anchor to
   determine the beginning of the scan and recalculate the remaining boundary pointers.
   Before using this command, administrators should manually inspect the journal header
   to verify that this pointer makes logical sense. For catastrophic scenarios where the
   header object is completely lost or the starting pointers are irreparably damaged,
   this tool may not be able to recover uncommitted metadata.

   This command requires the journal header to be present and have a valid magic number.
   If the header is missing or entirely unrecognized, the tool will abort.

By default, running this command performs a **dry run**. It emits a log to the
console listing the proposed changes to the header offsets but does not modify the
disk.

.. warning::

   The proposed header fields will only be committed to disk if the ``--force``
   argument is explicitly passed. Use this flag with caution on corrupted file systems.

Example: header get/set/recover
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

::

    # cephfs-journal-tool --rank=<fs_name>:0 header get
    { "magic": "ceph fs volume v011",
      "write_pos": 4274947,
      "expire_pos": 4194304,
      "trimmed_pos": 4194303,
      "stream_format": 1,
      "layout": { "stripe_unit": 4194304,
          "stripe_count": 1,
          "object_size": 4194304,
          "pool_id": 2,
          "pool_ns": ""}}

    # cephfs-journal-tool --rank=<fs_name>:0 header set trimmed_pos 4194303
    Updating trimmed_pos 0x400000 -> 0x3fffff
    Successfully updated header.

    # cephfs-journal-tool --rank=<fs_name>:0 header recover
    Proposed Journal Header Updates:
      trimmed_pos: 0x400000 -> 0x400000
      expire_pos:  0x415f74 -> 0x415f74
      read_pos:    0x415f74 -> 0x415f74
      write_pos:   0x41576c -> 0x41676c
      Target event type at proposed read_pos: EVENT_SUBTREEMAP
    Dry-run mode enabled. Header modifications skipped.

    # cephfs-journal-tool --rank=<fs_name>:0 header recover --force
    Proposed Journal Header Updates:
      trimmed_pos: 0x400000 -> 0x400000
      expire_pos:  0x415f74 -> 0x415f74
      read_pos:    0x415f74 -> 0x415f74
      write_pos:   0x41576c -> 0x41676c
      Target event type at proposed read_pos: EVENT_SUBTREEMAP
    Successfully recovered journal header.

Event mode
----------

Event mode allows detailed examination and manipulation of the contents of the journal.  Event
mode can operate on all events in the journal, or filters may be applied.

The arguments following ``cephfs-journal-tool event`` consist of an action, optional filter
parameters, and an output mode:

::

    cephfs-journal-tool event <action> [filter] <output>

Actions:

* ``get`` read the events from the log
* ``splice`` erase events or regions in the journal. With
  ``mds_subtree_map_checkpoint`` enabled, erasing an ``ESubtreeMap`` event
  breaks the chain of checkpoint deltas: the MDS notices it before it updates
  the checkpoint, and journals the whole subtree map context again. As without
  the checkpoint, the journal must still start with an ``ESubtreeMap``.
* ``recover_dentries`` recover the dentries from the journal. It does a selective offline replay
  which only reads out dentries and writes them to the backing store if their version is greater
  than what is currently in the backing store.

Filtering:

* ``--range <int begin>..[int end]`` only include events within the range begin (inclusive) to end (exclusive)
* ``--path <path substring>`` only include events referring to metadata containing the specified string
* ``--inode <int>`` only include events referring to metadata containing the specified inode
* ``--type <type string>`` only include events of this type
* ``--frag <ino>[.frag id]`` only include events referring to this directory fragment
* ``--dname <string>`` only include events referring to this named dentry within a directory
  fragment (may only be used in conjunction with ``--frag``)
* ``--client <int>`` only include events from this client session ID
* ``--max-rss <bytes>`` (works only with ``recover_dentries`` for now) limits the RSS of the cephfs-journal-tool
  by scanning and flushing journal events in batches

Filters may be combined on an AND basis (i.e. only the intersection of events from each filter).

Output modes:

* ``binary``: write each event as a binary file, within a folder whose name is controlled by ``--path``
* ``json``: write all events to a single file specified by ``--path``, as a JSON serialized list of objects.
* ``summary``: write a human-readable summary of the events read to stdout
* ``list``: write a human-readable terse listing of the type of each event, and
  which file paths the event affects.


Example: event mode
~~~~~~~~~~~~~~~~~~~

::

    # cephfs-journal-tool --rank=<fs_name>:0 event get json --path output.json
    Wrote output to JSON file 'output.json'

    # cephfs-journal-tool --rank=<fs_name>:0 event get summary
    Events by type:
      NOOP: 2
      OPEN: 2
      SESSION: 2
      SUBTREEMAP: 1
      UPDATE: 43

    # cephfs-journal-tool --rank=<fs_name>:0 event get list
    0x400000 SUBTREEMAP:  ()
    0x400308 SESSION:  ()
    0x4003de UPDATE:  (setattr)
      /
    0x40068b UPDATE:  (mkdir)
      diralpha
    0x400d1b UPDATE:  (mkdir)
      diralpha/filealpha1
    0x401666 UPDATE:  (unlink_local)
      stray0/10000000001
      diralpha/filealpha1
    0x40228d UPDATE:  (unlink_local)
      diralpha
      stray0/10000000000
    0x402bf9 UPDATE:  (scatter_writebehind)
      stray0
    0x403150 UPDATE:  (mkdir)
      dirbravo
    0x4037e0 UPDATE:  (openc)
      dirbravo/.filebravo1.swp
    0x404032 UPDATE:  (openc)
      dirbravo/.filebravo1.swpx

    # cephfs-journal-tool --rank=<fs_name>:0 event get --path filebravo1 list
    0x40785a UPDATE:  (openc)
      dirbravo/filebravo1
    0x4103ee UPDATE:  (cap update)
      dirbravo/filebravo1

    # cephfs-journal-tool --rank=<fs_name>:0 event splice --range 0x40f754..0x410bf1 summary
    Events by type:
      OPEN: 1
      UPDATE: 2

    # cephfs-journal-tool --rank=<fs_name>:0 event recover_dentries summary
    Events by type:
      LID: 1
      SUBTREEMAP: 1
    Errors: 0

    # cephfs-journal-tool --rank=<fs_name>:0 event get --inode=1099511627776 list
    0x40068b UPDATE:  (mkdir)
      diralpha
    0x400d1b UPDATE:  (mkdir)
      diralpha/filealpha1
    0x401666 UPDATE:  (unlink_local)
      stray0/10000000001
      diralpha/filealpha1
    0x40228d UPDATE:  (unlink_local)
      diralpha
      stray0/10000000000

    # cephfs-journal-tool --rank=<fs_name>:0 event get --frag=1099511627776 --dname=filealpha1 list
    0x400d1b UPDATE:  (mkdir)
      diralpha/filealpha1
    0x401666 UPDATE:  (unlink_local)
      stray0/10000000001
      diralpha/filealpha1

    # cephfs-journal-tool --rank=<fs_name>:0 event get binary --path bin_events
    Wrote output to binary files in directory 'bin_events'

.. _cephfs_journal_tool_options:

Options
~~~~~~~

* ``--rank=<fs_name>:{<rank>|all}`` Required. The file system and the MDS rank
  to operate on, or ``all`` for every rank. With ``all`` and more than one rank,
  ``journal export`` writes one file per rank, named ``<file>.<rank>``.
  ``journal import`` takes a single rank and refuses ``all``.
* ``--journal=<mdlog|purge_queue>`` The journal type. The default value is ``mdlog``, which is the
  only option that supports event mode. When ``purge_queue`` is used, the journal scanner creates
  a PurgeItem object and adds it to EventMap for processing.
