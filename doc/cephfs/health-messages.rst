
.. _cephfs-health-messages:

======================
CephFS health messages
======================

.. meta::
   :description: The CephFS health messages that the Monitors and MDS daemons raise, such as MDS_TRIM and MDS_SLOW_REQUEST, what each means, and how to split a directory fragment that raises a large omap warning.
   :ceph-page-type: reference

Cluster health checks
=====================

The Ceph Monitor daemons will generate health messages in response
to certain states of the file system map structure (and the enclosed MDS maps).

Message: mds rank(s) *ranks* have failed
Description: One or more MDS ranks are not currently assigned to
an MDS daemon; the cluster will not recover until a suitable replacement
daemon starts.

Message: mds rank(s) *ranks* are damaged
Description: One or more MDS ranks has encountered severe damage to
its stored metadata, and cannot start again until it is repaired.

Message: mds cluster is degraded
Description: One or more MDS ranks are not currently up and running, clients
may pause metadata I/O until this situation is resolved.  This includes
ranks being failed or damaged, and additionally includes ranks
which are running on an MDS but have not yet made it to the *active*
state (e.g. ranks currently in *replay* state).

Message: mds *names* are laggy
Description: The named MDS daemons have failed to send beacon messages
to the Monitor for at least ``mds_beacon_grace`` (default 15s), while
they are supposed to send beacon messages every ``mds_beacon_interval``
(default 4s).  The daemons may have crashed.  The Ceph Monitor will
automatically replace laggy daemons with standbys if any are available.

Message: insufficient standby daemons available
Description: One or more file systems are configured to have a certain number
of standby daemons available (including daemons in standby-replay) but the
cluster does not have enough standby daemons. The standby daemons not in replay
count towards any file system (i.e. they may overlap). This warning can be
configured by setting ``ceph fs set <fs> standby_count_wanted <count>``.  Use
zero for ``count`` to disable.


Daemon-reported health checks
=============================

MDS daemons can identify a variety of unwanted conditions, and
indicate these to the operator in the output of ``ceph status``.
These conditions have human-readable messages, and additionally
a unique code starting with ``MDS_``.

.. highlight:: console

``ceph health detail`` shows the details of the conditions. Following
is a typical health report from a cluster experiencing MDS related
performance issues::

  $ ceph health detail
  HEALTH_WARN 1 MDSs report slow metadata IOs; 1 MDSs report slow requests
  MDS_SLOW_METADATA_IO 1 MDSs report slow metadata IOs
     mds.fs-01(mds.0): 3 slow metadata IOs are blocked > 30 secs, oldest blocked for 51123 secs
  MDS_SLOW_REQUEST 1 MDSs report slow requests
     mds.fs-01(mds.0): 5 slow requests are blocked > 30 secs

Where, for instance, ``MDS_SLOW_REQUEST`` is the unique code representing the
condition where requests are taking long time to complete. And the following
description shows its severity and the MDS daemons which are serving these
slow requests.

This page lists the health checks raised by MDS daemons. For the checks from
other daemons, please see :ref:`health-checks`.

``MDS_TRIM``
------------

  Message
    "Behind on trimming..."
  Description
    CephFS maintains a metadata journal that is divided into
    *log segments*.  The length of journal (in number of segments) is controlled
    by the setting ``mds_log_max_segments``, and when the number of segments
    exceeds that setting the MDS starts writing back metadata so that it
    can remove (trim) the oldest segments.  If this writeback is happening
    too slowly, or a software bug is preventing trimming, then this health
    message may appear.  The threshold for this message to appear is controlled by
    the config option ``mds_log_warn_factor``, the default is 2.0.

``MDS_HEALTH_CLIENT_LATE_RELEASE``, ``MDS_HEALTH_CLIENT_LATE_RELEASE_MANY``
---------------------------------------------------------------------------

  Message
    "Client *name* failing to respond to capability release"
  Description
    CephFS clients are issued *capabilities* by the MDS, which
    are like locks.  Sometimes, for example when another client needs access,
    the MDS will request clients release their capabilities.  If the client
    is unresponsive or buggy, it might fail to do so promptly or fail to do
    so at all.  This message appears if a client has taken longer than
    ``session_timeout`` (default 60s) to comply.

``MDS_CLIENT_RECALL``, ``MDS_HEALTH_CLIENT_RECALL_MANY``
--------------------------------------------------------

  Message
    "Client *name* failing to respond to cache pressure"
  Description
    Clients maintain a metadata cache.  Items (such as inodes) in the
    client cache are also pinned in the MDS cache, so when the MDS needs to shrink
    its cache (to stay within ``mds_cache_memory_limit``), it sends messages to
    clients to shrink their caches too.  If the client is unresponsive or buggy,
    this can prevent the MDS from properly staying within its cache limits and it
    may eventually run out of memory and crash.  This message appears if a client
    has failed to release more than
    ``mds_recall_warning_threshold`` capabilities (decaying with a half-life of
    ``mds_recall_max_decay_rate``) within the last
    ``mds_recall_warning_decay_rate`` second.

``MDS_CLIENT_OLDEST_TID``, ``MDS_CLIENT_OLDEST_TID_MANY``
---------------------------------------------------------

  Message
    "Client *name* failing to advance its oldest client/flush tid"
  Description
    The CephFS client-MDS protocol uses a field called the
    *oldest tid* to inform the MDS of which client requests are fully
    complete and may therefore be forgotten about by the MDS.  If a buggy
    client is failing to advance this field, then the MDS may be prevented
    from properly cleaning up resources used by client requests.  This message
    appears if a client appears to have more than ``max_completed_requests``
    (default 100000) requests that are complete on the MDS side but haven't
    yet been accounted for in the client's *oldest tid* value. The last tid
    used by the MDS to trim completed client requests (or flush) is included
    as part of `session ls` (or `client ls`) command as a debug aid.

``MDS_DAMAGE``
--------------

  Message
    "Metadata damage detected"
  Description
    Corrupt or missing metadata was encountered when reading
    from the metadata pool.  This message indicates that the damage was
    sufficiently isolated for the MDS to continue operating, although
    client accesses to the damaged subtree will return I/O errors.  Use
    the ``damage ls`` admin socket command to get more detail on the damage.
    This message appears as soon as any damage is encountered.

``MDS_HEALTH_READ_ONLY``
------------------------

  Message
    "MDS in read-only mode"
  Description
    The MDS has gone into readonly mode and will return EROFS
    error codes to client operations that attempt to modify any metadata.  The
    MDS will go into readonly mode if it encounters a write error while
    writing to the metadata pool, or if forced to by an administrator using
    the *force_readonly* admin socket command.

``MDS_SLOW_REQUEST``
--------------------

  Message
    "*N* slow requests are blocked"

  Description
    One or more client requests have not been completed promptly,
    indicating that the MDS is either running very slowly, or that the RADOS
    cluster is not acknowledging journal writes promptly, or that there is a bug.
    Use the ``ops`` admin socket command to list outstanding metadata operations.
    This message appears if any client requests have taken longer than
    ``mds_op_complaint_time`` (default 30s).

``MDS_CACHE_OVERSIZED``
-----------------------

  Message
    "Too many inodes in cache"
  Description
    The MDS is not succeeding in trimming its cache to comply with the
    limit set by the administrator.  If the MDS cache becomes too large, the daemon
    may exhaust available memory and crash.  By default, this message appears if
    the actual cache size (in memory) is at least 50% greater than
    ``mds_cache_memory_limit`` (default 4GB). Modify ``mds_health_cache_threshold``
    to set the warning ratio.

``FS_WITH_FAILED_MDS``
----------------------

  Message
    "Some MDS ranks do not have standby replacements"

  Description
    Normally, a failed MDS rank will be replaced by a standby MDS. This situation
    is transient and is not considered critical. However, if there are no standby
    MDSs available to replace an active MDS rank, this health warning is generated.

``MDS_INSUFFICIENT_STANDBY``
----------------------------

  Message
    "Insufficient number of available standby(-replay) MDS daemons than configured"

  Description
    The minimum number of standby(-replay) MDS daemons can be configured by setting
    ``standby_count_wanted`` configuration variable. This health warning is generated
    when the configured value mismatches the number of standby(-replay) MDS daemons
    available.

``FS_DEGRADED``
----------------------------

  Message
    "Some MDS ranks have been marked failed or damaged"

  Description
    When one or more MDS rank ends up in failed or damaged state due to
    an unrecoverable error. The file system may be partially or fully
    unavailable when one (or more) ranks are offline.

``MDS_UP_LESS_THAN_MAX``
----------------------------

  Message
    "Number of active ranks are less than configured number of maximum MDSs"

  Description
    The maximum number of MDS ranks can be configured by setting ``max_mds``
    configuration variable. This health warning is generated when the number
    of MDS ranks falls below this configured value.

``FS_WITH_DRAINING_RANK``
-------------------------

  Message
    "N MDS rank(s) is/are draining or drained"

  Description
    One or more ranks are in the draining set or in the drained set, or
    their MDS daemon is in ``up:draining`` after ``ceph fs clear-drain`` (see
    :ref:`cephfs-drain`). ``ceph health detail`` shows one line for each
    rank. The line starts with ``fs <fs_name> rank <rank>`` and ends with one
    of these texts:

    - ``is draining``: the rank moves its metadata to the other ranks. Wait
      until the drain is complete. During a failover of the rank, the line
      ends with ``is in the draining set and has no daemon`` while the rank
      has no daemon. After a standby daemon takes the rank, the line ends
      with ``is draining`` again.
    - ``is drained and its daemon mds.<name> stays up:draining; run 'ceph mds
      fail <fs_name>:0' to replace the daemon, or 'ceph fs clear-drain
      <fs_name> 0' to end the drain``: the drain of rank 0 is complete. Rank
      0 keeps its MDS daemon, which continues to serve clients. Replace the
      daemon with a failover, and then clear the drain (see
      :ref:`cephfs-drain-rank-0`). After the failover, the new MDS daemon
      drains rank 0 again, and the line ends with ``is draining`` until that
      drain is complete.
    - ``is drained and held; run 'ceph fs clear-drain <fs_name> <rank>' to
      start it again``: the drain is complete. Do the maintenance, and then
      clear the drain. A ``ceph-fuse`` or libcephfs client older than Vampire
      can wait on the rank until the drain is cleared (see
      :ref:`cephfs-drain`).
    - ``is drained; a standby daemon will start it``: the drain was cleared.
      Make sure that a standby daemon is available.
    - ``is drained; a standby daemon will start it when no other rank is
      failed, damaged, recovering, creating, starting, stopping or
      draining``: the drain was cleared, but the Monitors start the rank only
      when no other rank is in one of these states. Rank 0 in
      ``up:draining`` does not count. Wait until the other ranks are
      ``up:active``.
    - ``is drained; no standby daemon starts it while the file system is not
      joinable``: the drain was cleared, but the file system is not joinable.
      To start the rank, run ``ceph fs set <fs_name> joinable true``.
    - ``is drained; max_mds is <n>, the monitor stops the rank when it is the
      highest rank``: the rank is not lower than ``max_mds``. No action is
      necessary.
    - ``is in the draining set and is stopping; max_mds is <n>``: a lower
      ``max_mds`` stops the rank. The stop removes the rank from the draining
      set at its end.
    - ``is in the draining set and has no daemon``: the rank does not drain
      now. The rank is failed or damaged, or ``ceph mds rmfailed`` removed it
      from the failed set. Correct the cause, or clear the drain. A standby
      daemon takes a rank after ``ceph mds rmfailed`` only when ``max_mds`` is
      larger than the number of ranks in the ``in`` set.
    - ``is in the draining set, but daemon mds.<name> does not support a
      drain``: an MDS daemon of an older release holds the rank. Upgrade the
      MDS daemon, or clear the drain.
    - ``finishes its drain; a standby daemon will then start the rank``: the
      drain was cleared while the MDS daemon was in ``up:draining``. The
      daemon finishes the drain first. If the rank is not lower than
      ``max_mds``, the line ends with ``max_mds is <n>, the monitor will then
      stop the rank when it is the highest rank``. If the file system is not
      joinable, the line ends with ``no standby daemon will then start the
      rank while the file system is not joinable``.

    The warning clears when no rank is in the draining set or in the drained
    set, and no MDS daemon is in ``up:draining``.

``MDS_ALL_DOWN``
----------------------------

  Message
    "None of the MDS ranks are available (file system offline)"

  Description
    All MDS ranks are unavailable resulting in the file system to be completely
    offline.

``MDS_CLIENTS_LAGGY``
----------------------------
  Message
    "Client *ID* is laggy; not evicted because some OSD(s) is/are laggy"

  Description
    If OSD(s) is laggy (due to certain conditions like network cut-off, etc)
    then it might make clients laggy(session might get idle or cannot flush
    dirty data for cap revokes). If ``defer_client_eviction_on_laggy_osds`` is
    set to true (default true), client eviction will not take place and thus
    this health warning will be generated.

``MDS_CLIENTS_BROKEN_ROOTSQUASH``
---------------------------------
  Message
    "X client(s) with broken root_squash implementation (MDS_CLIENTS_BROKEN_ROOTSQUASH)"

  Description
    A bug was discovered in root_squash which would potentially lose changes made by a
    client restricted with root_squash caps. The fix required a change to the protocol
    and a client upgrade is required.

    This is a HEALTH_ERR warning because of the danger of inconsistency and lost
    data. It is recommended to either upgrade your clients, discontinue using
    root_squash in the interim, or silence the warning if desired.

    To evict and permanently block broken clients from connecting to the
    cluster, set the ``required_client_feature`` bit ``client_mds_auth_caps``.

``MDS_ESTIMATED_REPLAY_TIME``
-----------------------------
  Message
    HEALTH_WARN Replay: x% complete. Estimated time remaining *x* seconds

  Description
    When an MDS journal replay takes more than 30 seconds, this message indicates the estimated time to completion.


.. _cephfs-large-omap-objects:

Large omap objects in the metadata pool
=======================================

Deep scrub raises the ``LARGE_OMAP_OBJECTS`` health warning (see
:ref:`health-checks`) for an object with more omap keys than
:confval:`osd_deep_scrub_large_omap_object_key_threshold` or more omap data
than :confval:`osd_deep_scrub_large_omap_object_value_sum_threshold`. In a
CephFS metadata pool, such an object is usually a directory fragment
(dirfrag): the MDS stores the entries of each fragment as the omap keys of one
object. With the default settings, the MDS splits a fragment long before it
has that many entries (see :doc:`/cephfs/dirfrags`), but a fragment whose
entries are large can exceed the size threshold with few entries. Snapshots
and large extended attributes are common causes. If the object is in an RGW
pool instead, it is usually a bucket index shard: see
:ref:`rgw_dynamic_bucket_index_resharding`.

To find the directory, search the cluster log for ``Large omap object
found``. The message names the object, for example::

    cluster [WRN] Large omap object found. Object: 10:bbf5850a:::10000000007.00000000:head PG: 10.5d Key count: 7060 Size (bytes): 1249291802

Tentacle and earlier releases print the raw hash first and the placement
group in parentheses, as in ``PG: 10.50a1afdd (10.5d)``.

The object name, ``10000000007.00000000`` here, is the directory's inode
number in hexadecimal, a period, and the ID of the fragment. The directory's
path is recorded in the backtrace that is stored with the object
``<inode>.00000000``. To read it, run commands of the following form:

.. prompt:: bash #

   rados -p <metadata_pool> getxattr <inode>.00000000 parent > parent.bin
   ceph-dencoder type inode_backtrace_t import parent.bin decode dump_json

The ``ancestors`` list in the output names the directory and each directory
above it, starting with the directory itself. Each entry gives a name
(``dname``) and the inode number of the directory that contains it
(``dirino``).

To have the MDS split the fragment, scrub the directory:

.. prompt:: bash #

   ceph tell mds.<fsname>:0 scrub start <path>

After scrubbing a directory fragment, the MDS splits it if it has more than
:confval:`mds_bal_split_size` entries. A fragment that is too large only in
bytes is not split this way. To split it explicitly, list the directory's
fragments and split the one named in the warning (see
:ref:`MDS daemon commands <cephfs-mds-daemon-commands-dirfrags>`):

.. prompt:: bash #

   ceph tell mds.<fsname>:<rank> dirfrag ls <path>
   ceph tell mds.<fsname>:<rank> dirfrag split <path> <frag> 3

Here ``<frag>`` is the ``str`` value of the fragment in the ``dirfrag ls``
output, and ``<rank>`` is the rank of the MDS that holds the directory, which
is 0 when the file system has one active MDS. The last argument is a number of
bits: the fragment is split into two to the power of that number of
fragments, so ``3`` makes eight. The MDS splits by the same number of bits
when it splits a fragment on its own, as set by :confval:`mds_bal_split_bits`,
which defaults to 3. Both commands act only on a directory that is in that
MDS's cache, so run them soon after the scrub.

The warning clears after the next deep scrub of the placement group that the
message names. To clear it sooner, run ``ceph pg deep-scrub <pgid>``.

The MDS never fragments directories inside stray directories. The MDS
splits a stray directory fragment on its own when it has more than
:confval:`mds_bal_split_size` entries, but not when it is too large only in
bytes. For rank 0, the names of the stray directories' objects start with
``600.`` through ``609.``, for example ``600.00000000``.
For stray directories, evaluate the strays with a recursive scrub of
``~mdsdir`` (see :ref:`mds-scrub`).

The object of the root directory is ``1.00000000`` before a split. The MDS
fragments the root directory only if the file system has the incompat
feature ``fragmented root directory`` (see :ref:`cephfs-root-dirfrags`).
Without this feature, move the entries of the root directory into
subdirectories.
