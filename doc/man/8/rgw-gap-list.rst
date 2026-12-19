:orphan:

=============================================================================
 rgw-gap-list -- List bucket entries with missing RADOS backing objects
=============================================================================

.. program:: rgw-gap-list

Synopsis
========

| **rgw-gap-list**

Description
===========

:program:`rgw-gap-list` tool is designed to identify gaps in Ceph 
RADOS Gateway (RGW) bucket data, perform consistency checks across buckets, 
and generate reports on bucket scrub meta‐data. It supports multi-run / 
multi-host environments for large-scale deployments.

This tool helps maintain data integrity in Ceph RGW deployments by detecting 
missing or inconsistent objects across buckets. It can operate on all buckets 
or specific buckets, with options to exclude certain buckets from processing.

The head of an object whose name starts with ``_`` is stat'd with its RADOS
locator (``<marker>_<name>``).  RADOS objects that ``bucket radoslist`` lists
but RGW never creates (the head of a delete marker; for a versioned object
whose name starts with ``_``, its OLH under the index's escaped name) are not
recorded as gaps once confirmed, and ``-x`` drops any that earlier versions
recorded.

Options
=======
.. option:: -h, --help

   Show help message and exit.

.. option:: -a MAXAGE, --maxage MAXAGE

   Maximum age (in seconds) of a bucket's last gap scan, and with
   --check-repeat of its last repeated data check, before it is made again
   ( see `When buckets are checked`_ ).  Default 7 days.

.. option:: -b BUCKETLIST, --bucketlist BUCKETLIST

   Optional: Bucket(s) to operate on, default is all buckets, quoted space 
   separated list is supported. Supercedes -l. Listed buckets still use the
   synchronized state: buckets scanned within MAXAGE are skipped (use
   ``-a 1`` to force a rescan). Invalid bucket names in -b, -l, -e and -f
   are reported on stderr and skipped; legacy names with uppercase letters or
   underscores are accepted.

.. option:: -e EXCLUDELIST, --excludelist EXCLUDELIST

   Optional: Bucket(s) to skip, default is process all buckets, quoted space 
   separated list is supported. Supercedes -f.

.. option:: -f EXCLUDEFILE, --excludefile EXCLUDEFILE

   Optional: File with list of bucket(s) to skip, should be one bucket name
   per line.

.. option:: -c CONF, --conf CONF

   Ceph conf file to use, default '/etc/ceph/ceph.conf'.

.. option:: --ceph_client_name CLIENT_NAME

   Ceph Client Name to use, default 'client.admin'.

.. option:: --ceph_client_keyring CLIENT_KEYRING

   Ceph Client Keyring file to use. Default: librados' search path for the
   client name, e.g. '/etc/ceph/ceph.client.admin.keyring' for client.admin.
   If no keyring holding the client's key is found, rgw-gap-list exits
   immediately, listing the paths searched.

.. option:: -d, --delete

   Remove all sync, results and leftover lock objects, then Exit. Used to
   clear all synchronized bucket status data and gap results. Refused while
   other processes are active.

.. option:: -g, --gaps

   Dump the gap and repeated data results from RADOS object contents. All
   other options are ignore ( except -j ).  Repeated data is listed as
   ``s3://<bucket>/<object> REPEATED DATA <head> <size> period <period>``.
   In this text output ( and ``-x``'s ), a carriage return or newline in a
   name is printed as ``\r`` / ``\n``, so each entry is one line; ``-j``
   output gives names unchanged.

.. option:: -i INFLIGHT, --inflight INFLIGHT

   Maximum number of in-flight ops to allow without a response. With -x,
   the number of objects being verified, each with one stat per data pool.
   Default: 15000.

.. option:: -l LISTFILE, --listfile LISTFILE

   Optional: Bucket list file, should be one bucket name per line.

.. option:: -m MATCH, --match MATCH

   Specify a prefix match for the object names. Only objects matching this 
   prefix will be checked for gaps.

.. option:: -N NAMESPACE, --namespace NAMESPACE

   What namespace to use for sync / results objects. Default: rgw-gap-list.

.. option:: -p POOL, --pool POOL

   Bucket Data Pool(s) as a quoted space separated list, default 
   'default.rgw.buckets.data default.rgw.buckets.non-ec'. An empty value
   means the default. Each pool named must exist; a missing default pool is
   skipped with a warning.

.. option:: --promexport

   Prometheus Export: gap counts per bucket and kind, repeated data objects
   per bucket ( ``rgw_gap_repeated_data_objects`` ) and the outcomes of their
   last check ( ``rgw_gap_repeated_data_checks`` ), bucket scan states, last
   completion time, and active hosts / processes.  All other processing and
   output options are ignored if this flag is specified.

.. option:: -s SYNCPOOL, --syncpool SYNCPOOL

   Synchronization / Queuing pool for the script to use, 
   default 'default.rgw.buckets.index'.

.. option:: -r, --report

   Generate bucket scrub metadata report: each running process with its
   progress, queue depth and current rate (objects/s over the last status
   interval), and each bucket's state. Completed buckets show the scan
   duration and whole-bucket rate; buckets whose scan could not be completed
   reliably are shown as FAILED with the reason, and are rescanned on the
   next run.

.. option:: -j, --json

   Use JSON format for bucket scrub metadata report. Only considered with -g,
   -r and -x.

.. option:: -v, --verbosity

   Optional: Verbosity level, multiple -v's are supported for higher 
   verbosity, example: -vvv.

.. option:: -x, --verify

   Used to verify the results from a prior run. Objects that now exist are
   dropped from the output; objects that could not be checked (RADOS errors
   other than "not found") stay listed and are counted in a warning
   (``verify_errors`` in JSON output).  Repeated data is checked again: objects
   whose data now matches their ETag, or that are gone, are dropped
   ( ``repeated_data_fixed`` in JSON output ).

.. option:: --check-repeat

   While scanning, also check the data of each single-part object whose head
   is larger than the repeat period for repeated data ( see `Repeated data`_ ).
   Reads 64 KiB twice per such object, and only when those match the head
   and any tails ( the tails for the MD5, as they are not damaged ).

.. option:: --rgw_get_obj_max_req_size SIZE

   With --check-repeat: the repeat period, the ``rgw_get_obj_max_req_size``
   the damaged copies were made with ( K / M / G suffixes accepted ).
   Default: 4M.  Give it if the cluster's value has since been changed, e.g.
   as a workaround.

.. option:: --source-search

   With -x: confirm each repeated data object against its manifest and ETag,
   search its bucket for an intact source ( the same ETag and size, its data
   matching the ETag ), and plan its repair.  A dry run: nothing is written.
   Each bucket is listed once ( ``bi list`` ).  See `Repeated data`_.

.. option:: --repair

   With -x: as --source-search, then repair the READY objects at the RADOS
   level ( see `Repeated data`_ ).  While scanning: repair what --check-repeat
   finds, on a separate thread; this also requires
   --yes-i-really-really-mean-it.

.. option:: --source-bucket BUCKET

   With -x --repair and a single bucket in -b: also search this bucket for
   sources ( e.g. the bucket the damaged objects were copied from ).

.. option:: --yes-i-really-really-mean-it

   Confirm --repair while scanning: repeated data is repaired without review.

Repeated data
=============

On some Ceph versions an S3 CopyObject writes a damaged copy: from
``rgw_get_obj_max_req_size`` bytes on ( the period, 4 MiB by default ), the
data of its head RADOS object repeats its first period bytes over and over,
while it keeps the source's size and ETag.  It was reported ( issue #16 ) on a
cluster running 20.2.1 with ``rgw_max_chunk_size`` 16M and
``rgw_get_obj_max_req_size`` 4M; upstream 20.2.1 does not have the bug, so
that is likely a build carrying the backport.

The cause is ``DataProcessorFilter::handle_data`` ( ``src/rgw/rgw_op.h`` ),
which copied each read from the start of its buffer instead of from its offset
in it ( introduced by Ceph commit 81145b1a129, Tentacle backport
37695c70d5b; fixed by dfdbb84a19c, Tentacle backport 1be6f3a596e ).  A copy that goes through
it reads the source's head from one prefetched buffer, a period at a time, so
each read after the first copies the first period again; tails are read into
buffers of their own and are never damaged.  Damage needs
``rgw_max_chunk_size`` larger than ``rgw_get_obj_max_req_size``.  A
single-part object larger than the period and no larger than
``rgw_max_chunk_size`` ( no tail ) is damaged from the period to its end; a
copy onto itself damages the original.  A larger single-part object is
normally copied by copying its head directly and sharing its tails, and is not
damaged.  But the copy rewrites the whole object through the faulty filter
when it changes the placement rule or storage class ( e.g. a CopyObject with
``x-amz-storage-class`` ) or the data pool, when the source's head is larger
than the destination's ``rgw_max_chunk_size``, or when the source is encrypted
or the copy requests encryption ( not detectable from RADOS ).  Its head is
then damaged from the period to ``rgw_max_chunk_size``, and its new tails are
intact.  So --check-repeat also checks objects with tails; a hit needs a
repeating head and an MD5 that differs from the ETag, so it is real damage.
Multipart objects are not affected.

Affected upstream releases: 20.2.3 and 20.2.4 ( Tentacle; fixed in 20.2.5 )
and 21.0.0 ( development; fixed in 21.0.1 ).  19.x and 20.0.0 to 20.2.2 are
not affected.  Downstream builds may carry the backports under other version
numbers.  Copies made while the cluster ran an affected version stay damaged
after an upgrade: check every RGW version the cluster has run.

With --check-repeat, each single-part object whose head is larger than the
period has 64 KiB read at offset 0 and at the period; only if those match is
the head checked, and the whole object ( head and any tails ) hashed.  It is
recorded when every period of its head repeats the first and the MD5 of its
data differs from its ETag.  The tails are read only because the ETag covers
them; they are not damaged ( data that repeats by
itself, such as zeros, matches its ETag ).  Compressed and encrypted objects
can't be checked from RADOS.  Objects that could not be read are counted as
unchecked ( ``-r`` ).  Each version in a versioned bucket is checked on its
own, and is reported as ``<object>[<version id>]``.

Confirm them, find an intact source and plan their repair ( a dry run ) with
``-x --source-search``; repair them with ``-x --repair``::

         $ rgw-gap-list -x --source-search
         $ rgw-gap-list -x --repair
         $ rgw-gap-list -x --repair -b dst-bucket --source-bucket src-bucket

A source is an object in the same bucket ( or in --source-bucket ) with the
same ETag and size whose data matches the ETag ( INTACT ); DAMAGED means only
other damaged copies were found, NOT FOUND none ( as for a copy made onto
itself ).  A warning is logged when the object's bucket holds no intact
source.  The repair writes the source's first head-size bytes over the damaged
head's data.  The head's xattrs ( manifest, ETag, ACL, metadata ) are kept;
any tails and the bucket index are not touched.  Before writing, the source is
read again and must match the ETag, and the damaged head must be unchanged;
the write is guarded by the head's RADOS object version, so an object RGW
rewrites meanwhile is never overwritten ( FAILED ).  Afterwards the head is
read back and the whole object's MD5 checked against its ETag ( REPAIRED ).
Each repair is logged at WARNING.  In a multisite configuration a RADOS write
is not logged for sync: check each zone on its own.

Each check is printed under its object and stored with the bucket's results:
``-g`` shows each object's last check, and ``-r`` and ``--promexport`` count
their outcomes.  The stored checks are removed when the bucket is rescanned,
and by ``-d``.  Results and checks stored by 5.7 / 5.8 are ignored.

A scan can repair what it finds, without review::

         $ rgw-gap-list --check-repeat --repair --yes-i-really-really-mean-it

When a bucket's scan ends, its repeated data is handed to a separate thread,
which checks and repairs it while the scan moves on; the process waits for it
at the end.  A process stopped by a signal leaves the queued buckets
unchecked: run ``-x --repair`` for them.

When buckets are checked
========================

The gap scan and the repeated data check are scheduled on their own.  A
bucket's sync state records when its last gap scan completed ( ``end_time`` )
and when it was last checked for repeated data ( ``repeat_scan_time``, 0 if
never ).  Each check is due when it never completed, completed more than -a
ago, or covered a narrower -m prefix; a repeated data check is also due when
it used another period.  A run makes only the checks that are due: without
--check-repeat, the gap scan; with it, the gap scan and the repeated data
check, each only if due.

A check made alone keeps the other check's stored results: a repeated data
check keeps the stored gaps, and a gap scan keeps the stored repeated data and
its checks.  A failed repeated data check is recorded ( -r shows it ) and is
due again on the next run.  Sync state written by earlier versions is upgraded
in place without a scan: a bucket last scanned with --check-repeat counts as
checked when that scan ended, any other as never checked.

Each scan run ends with a summary of the buckets it scanned ( by the checks
made ) and skipped ( recently scanned, or being scanned by another process ).

Multi-process operation
=======================

Any number of instances may run at once, on one or several hosts, as long as
they use the same sync pool and namespace. Coordination happens through
objects in the sync namespace:

- Each bucket is claimed with an exclusive RADOS lock (``lock.<bucket>``)
  before it is scanned, so a bucket is never scanned by two processes. Locks
  are renewed every 10 seconds and expire after 120 seconds if their holder
  dies.
- Creating, resizing and deleting the sync objects is serialized by a startup
  lock (``sync-init``), so instances started at the same moment do not race.
- Every 10 seconds while scanning, each process refreshes its status (used by
  ``-r``) and, with ``-vv``, logs a status line including its objects/s rate.
  A process that has not refreshed its status for 120 seconds is considered
  dead.

When scanning all buckets, the bucket list is streamed from
``radosgw-admin bucket list`` (twice: once to count, once to process), so
memory use does not grow with the number of buckets.

Exit status
===========

0
   The run completed. Damage found is reported (``-g``, ``-x``,
   ``--promexport``), not an error.

1
   A bucket's scan failed, a stored result could not be verified (``-x``), a
   repeated data check or repair failed, a ``-l`` / ``-f`` file can't be
   read, a pool named with ``-p`` or the sync pool doesn't exist, or the
   cluster can't be reached.

2
   The command line is invalid (an unknown option, or options that can't be
   used together).

Examples
========

Check all buckets with default settings::

         $ rgw-gap-list

Check specific buckets with verbosity::

         $ rgw-gap-list -b "bucket1 bucket2" -v -v

Exclude certain buckets from processing::

         $ rgw-gap-list -e "bucket3 bucket4"

Force a rescan of specific buckets scanned recently::

         $ rgw-gap-list -b "bucket1 bucket2" -a 1

Generate a JSON report for all buckets::

         $ rgw-gap-list -r -j

Check gaps in RADOS object contents::

         $ rgw-gap-list -g

Clear all synchronized bucket status data::

         $ rgw-gap-list -d

Availability
============

:program:`rgw-gap-list` is part of Ceph, a massively scalable, open-source,
distributed storage system.  Please refer to the Ceph documentation at
https://docs.ceph.com for more information.


See also
========

:doc:`radosgw-admin <radosgw-admin>`\(8)
:doc:`rgw-orphan-list <rgw-orphan-list>`\(8)
