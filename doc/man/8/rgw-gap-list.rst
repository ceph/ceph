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

Options
=======
.. option:: -h, --help

   Show help message and exit.

.. option:: -a MAXAGE, --maxage MAXAGE

   Maximum age (in seconds) of last scan before rescan occurs. Default 7 days.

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

   Dump the gap results from RADOS object contents. All other options are 
   ignore ( except -j ).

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
   means the default.

.. option:: --promexport

   Prometheus Export: gap counts per bucket and kind, bucket scan states, last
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
   (``verify_errors`` in JSON output).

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
