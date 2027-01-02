=====================================================
ceph_test_rados_client_ops: The Requests of Clients
=====================================================

``ceph_test_rados_client_ops`` sends the requests that RGW, CephFS and RBD
send, and checks every reply against a model of the OSD. It is meant to run
while OSDs fail, connections break and errors are injected.

The other two RADOS model tests have a small number of operations of their
own. Clients combine ops in many more ways: a guard, a class method, xattrs,
omap and data in one vector, with a truncate sequence number, a snapshot
context, op flags. What an OSD does with one op depends on the ones around it,
and so do most of the bugs.

========================================  ====================================
:doc:`ceph_test_rados`                    Many objects, long histories of
                                          snapshots, copies. One op at a time
                                          on an object.
``ceph_test_rados_io_sequence``           All offsets, lengths and orders of
                                          small sequences of reads and writes.
``ceph_test_rados_client_ops``            The op vectors of real clients, many
                                          at a time on the same object.
========================================  ====================================

How It Works
============

An *activity* does what one part of a client does: a put of an RGW object with
its bucket index, an RBD image with snapshots and clones, a CephFS file that is
truncated while others write to it. Activities use the class client libraries
of the clients where there are any, and build the other vectors as the clients
do. Several clients take part in one, at the same time, and some activities get
in the way of each other on purpose. ``--list-actors`` lists them.

Every vector has the name of a *shape*: its ops, in order. The report at the end
says how often each shape was sent, and how often it failed.

The Model
---------

``Model.cc`` runs an op vector on the state of one object: data, xattrs, omap,
snapshots, versions, truncate sequence number. It follows
``PrimaryLogPG::do_osd_ops()``, including what reads see after a write in the
same vector, and which results and versions a reply has.

Class methods are not modelled. ``ClsHost.cc`` implements the class API on top
of the model and loads the same ``libcls_*.so`` files that the OSDs load, so the
model runs the real methods. A bug in a class is not found, but one in what the
OSD makes of its calls is.

The Checker
-----------

Ops that were in flight at the same time may take effect in any order. When no
op is in flight for an object any more, ``Checker.cc`` looks for an order that
explains all replies since the last such moment:

* The version in the reply to a write says where it belongs. Every version is
  made by one write.
* Writes of one client take effect in the order it sent them. While a pool is
  full, the client holds back those without ``FULL_TRY`` or ``FULL_FORCE``, so
  others may overtake them. And an OSD may not remember that it refused a write
  with ``FULL_TRY``: if the client sends that again, it can run after the next
  ones. This is only right if the write needed space before those ran: it must
  have made the object larger, or a new one. If only that explains the replies,
  the pool must have been full at that time.
* A write that was answered before another was sent comes before it.
* A read sees all writes that were answered before it was sent. This also holds
  for reads from replicas and for direct reads from EC shards. If the reply to a
  read of the head has a version, that is the state it must agree with.
* A ``COPY_FROM`` returns the version of its source. That says which state of the
  source was read, and it must be one that was current while the copy ran. It
  says nothing about the order of the copy and other writes of its target.
* A read of the head with ``ORDER_READS_WRITES`` stays in the order of the writes
  of its client. If the connection breaks before its reply arrives, the client
  sends it again, and then it may see later writes, too. A read at a snapshot
  need not wait for these writes: a clone has a lock of its own.
* ``ENOENT`` for a read that only the primary may answer comes with the last
  version of the PG, which is no lower than that of any write to the object before
  it. This also holds after PGs were merged, and while writes to an erasure coded
  pool are still on their way to the shards.
* A failed op has changed nothing.

If there is no such order the test fails and prints the replies.

Copies can go almost anywhere in the order, and many of them in one burst can
have more orders than there is time to try: there is one limit for all orders,
clocks and times that are tried for a burst. A burst that reaches it is
*undecided*. It is printed, and the object is not checked any more, but it is
not a failure. A burst is undecided, too, if its replies are right in case the
pool was full, and there are too many orders to say whether they are if it was
not. The object is still checked after that. The report at the end counts them
for each activity. The test fails if an activity has more than two of them and
more than 1 % of its bursts were not checked for that reason.

Some things only the OSD knows, and the checker has to find out:

What a class method was told
  Some classes store the time, a random number or the version of the PG, or name
  an omap key after them. The model runs such a method twice, with another
  clock, other random numbers and another version. The bytes in which the two
  runs differ are those that the model made up; all others must be the same in
  the reply. In those bytes there must be a time between the start of the op and
  its reply, a version between those of the writes before and after, or
  characters of the same kind. The first reply that shows them settles them, and
  each must be the same wherever it is used. The end of a ring can cut a time in
  two: that is one time as well when both parts were read. A list has the omap
  keys in the order of their names, so when a random number is in one, the
  checker tries a few others. The clocks of the hosts have to agree to within
  0.3 seconds. The times in the replies tell how far that of an OSD is ahead,
  and the checker tries the times that fit this first.

When an op ran
  A lock expires, a pending entry times out: what a class method does may depend
  on when it ran, and an op may wait a long time for its PG. The checker tries
  the start of the op, its end, the moment at which the reply would change, and
  some in between: more of them if it waited for long. Time does not go back from
  one version to the next.

  Who takes a lock for some time stores when that is over. If this is still there
  when the object is read back, it tells when the op ran. The checker compares
  that with when the op was sent and answered, with the ops before and after it,
  and with who else is stored as a holder of the lock. The times may differ by as
  much as the clocks of two hosts. A burst with a ``ROLLBACK``, a copy, a
  ``set_cookie`` or a lock call whose error is ignored is not checked like this.

Whether a write got in
  A client that is blocklisted does not learn what became of its last writes.
  Once the OSD has answered another client that knows of the blocklisting, it
  must refuse all of them.

Whether a clone is gone
  An OSD removes the clone of a deleted snapshot when it gets to it. If the
  object is deleted before that, a whiteout stays, with its version and the
  sequence number of the snapset. If it is deleted later, nothing is left. An
  OSD that does not know yet that the snapshot was deleted even makes a new
  clone for it. The whiteout goes with the clone, but the next object of that
  name may still get the sequence number, if the OSD has it in memory.

Which write came first
  The version of a ``COPY_FROM`` does not say whether it ran before or after a
  write that another client had in flight at the same time. And when two writes
  return the same version, one made it, and the other had nothing left to do. The
  snapshots in their contexts and their times may differ.

When the replies fit more than one of these, the object is read back at once,
and the checker looks for the one that fits what is there.

Now and then, and at the end, everything about an object is read back: size,
version, mtime, data, xattrs, omap, the list of its clones, and one snapshot of
each.

Usage
=====

::

   ceph osd pool create test 8
   ceph_test_rados_client_ops --pool test --runtime 300

.. program:: ceph_test_rados_client_ops

.. option:: --pool <pool>

   The pool for data objects. It has to be given. In an erasure coded pool without
   overwrites only the activities that need none run.

.. option:: --meta-pool <pool>

   The pool for objects with omap, such as bucket indexes and image headers. The
   default is ``--pool``. An erasure coded pool without
   ``allow_ec_optimizations`` has no omap: without this option only the
   activities that need none run.

.. option:: --runtime <seconds>

   How long to start new activities. The default is 60. Those that run are
   finished, and all objects deleted.

.. option:: --actors <name>[,<name>...]

   Only these activities. Those with a weight of 0 run only when they are named
   here. One is ``full-pool``: it makes a pool, gives it a quota, checks what
   happens when the pool is full, and deletes it (``mon allow pool delete``).
   Run it alone and without killing OSDs.

.. option:: --seed <number>

   Makes the same choices again. The order in which replies arrive still differs.

.. option:: --max-failures <number>

   Go on until so many objects have failed. The default is 1.

.. option:: --stuck-limit <seconds>

   Fail when a request has had no reply for so long, and say which. The default
   is 600, which is meant to be enough while OSDs are killed; 0 turns it off.

.. option:: --require-coverage

   Fail if an activity that these pools allow was never completed, or if a shape,
   an op or a class method was sent 100 times or more and never succeeded. Give
   it a ``--runtime`` of at least two minutes. The few that clients send to be
   refused, on any pool or on some, are listed at ``always_refused()`` and
   ``refused_by_pool()`` in ``Runner.cc``.

.. option:: --require-shapes <shape>[,<shape>...]

   Fail if one of these shapes never succeeded. The same list can be used for all
   kinds of pools: one that the pool cannot do, or that was not sent while
   activities were left out, is named, but is no failure.

.. option:: --verbose

   Print every op with its reply, and when snapshots were created and deleted.

.. option:: --class-dir <directory>

   Where the ``libcls_*.so`` files are, if not in the ``osd_class_dir`` of
   ``ceph.conf``. The test loads the object classes itself, so the host that it
   runs on needs them, too. They are in the package ``ceph-base``.

``--help`` lists the other options and the defaults.

Activities that the pools do not allow are left out, and the output says so.
It is a failure when one that ``--actors`` names is among them.

The OSDs have to allow the object classes that the clients use. By default they
do. If the lists were changed::

   osd class load list = *
   osd class default list = *

The test asks for the limits of an OSD, such as ``osd_max_object_size``, so it
does not matter whether they are in ``ceph.conf`` or were set with ``ceph
config``. They must be the same for all OSDs, and not change while it runs. An
OSD tells them only to a client with ``osd 'allow *'``. For others, such as the
clients of teuthology, the mgr does, with ``mgr 'allow r'``. If neither does,
the test says why, and takes those of the ``ceph.conf`` that it reads itself.

Small limits make the OSDs do in several steps what they do in one for most
objects of this test::

   osd copyfrom max chunk = 65536
   osd recovery max omap entries per chunk = 100
   osd max omap entries per request = 100

Clients
-------

Of the clients (``--clients``), the second sends a write again after the first
reply to it (``objecter_retry_writes_after_first_reply``), the third balances
its reads over all replicas or EC shards, and the fourth reads from the nearest.
``rados_replica_read_policy`` is not used: the checker has to know which reads a
replica may answer. The first lines of the output say where each client reads.

Reading a Failure
=================

::

   FAILED: object client_ops.3779256.66030611.rgw-multipart.14.2.bucket.4__multipart__key1.2~a1.meta in pool ec:
   client 1 tid 8040 [95933,95957] 11:42:07.518-11:42:07.603 rgw-head-stat-prefetch [call version.read in=11b,getxattrs,stat,read 0~4194304] = 0 v2576
     on v2576: output of op 3: length 0, expected 1640; first difference at 0
   read:

   expected:
   00000000  c4 3e 4f b7 d7 28 75 b2  3c 99 f6 f5 c0 9a 0a c8  |.>O..(u.<.......|
   00000010  b4 f3 9d 34 aa 0c a0 dd  2c 4e 45 73 93 7e 35 f3  |...4....,NEs.~5.|

   the burst, from v2572 (size 1640, snapset 0={}):
     client 1 tid 8036 [95837,95948] 11:42:07.231-11:42:07.580 lock-exists [stat,call lock.lock in=60b] snapc 0=[] = 0 v2576
     client 1 tid 8040 [95933,95957] 11:42:07.518-11:42:07.603 rgw-head-stat-prefetch [call version.read in=11b,getxattrs,stat,read 0~4194304] = 0 v2576
   before that, since the last audit:
     ...

Each line is one op vector: the client and the tid, which are also in the OSD's
log; when it was sent and answered, on one counter for all ops, and as the time
of day (UTC); the shape; the ops, where ``[7@4096]`` is a truncate sequence
number and size; the snapshot context; the result, and the user version in the
reply. The first op is the one that does not fit, and the lines after it say
why: here the read of a vector returned nothing, although the object had 1640
bytes. *The burst* has all that were in flight together with it, or since the
object was last idle.

To see what the OSD did, look for the tid in the log of the primary at ``debug
osd = 20``.

Some other lines:

``FAILED: object ... in pool ...: ...``, and then ``since the last audit:``
  All replies were right, but the object was not when it was read back. The first
  line says what differs. The others are the ops since it was last read back and
  was right. If it is about a lock, the time that is stored contradicts a reply
  or another op, and ``stored:`` lists who holds the lock until when.

``The replies are right if the clocks of the hosts differ by up to 1 s``
  After a failure. Only times do not fit, so look at the clocks first.

``the clocks of the OSDs were -0.012 to +0.003 s ahead``
  At the end: what the times in the replies tell about the clocks of the OSDs,
  compared with that of the test, or the least that it can have been.

``no client can use this reply``
  A read returned more than was asked for, or extents that do not fit its data.

``a part of an activity failed``
  An activity could not go on, most likely because it could not decode a reply.
  The line after it has the last reply before that.

``UNDECIDED``
  See above: there were too many orders to try. If an activity has many of them,
  use a smaller ``--max-burst``.

``... ops had no space, and ... bursts did not run in the order in which a client sent them, but their pools were not full at that time``
  Only a full pool may refuse an op for lack of space, and only then does a
  client hold back some of its ops, or a write that was refused and sent again
  run after the next ones. The first op or burst follows, with what is wrong
  with it. The OSD maps say when the pool was full; the test allows for hosts
  that got a map up to a minute late. With ``nobody knows whether their pools
  were full`` this is no failure: the monitors had already deleted some maps of
  that time.

``still waiting for the last clone of <object> to be trimmed, for ... s``
  A deleted object is not used again until the OSD has removed the clones of
  deleted snapshots. That can take long while PGs are not clean. A clone that was
  made after the monitors had told all OSDs that its snapshot is purged even stays
  until they scrub. After five minutes, or one at the end, the test gives up the
  object. The report counts those, and they are no failure.

``WARNING: slow notify on <object>: ... s with a timeout of ... ms, ...``
  A notify was answered more than 10 seconds after its timeout. While its PG
  was down that is no surprise, so this does not fail the test. The end of the
  line says how many bursts of other requests to the object were answered
  meanwhile: with many of them the PG was active, and it is worth to find out
  what the primary did with the notify.

What Is Not Sent
================

No activity has these requests, so a fault that only they find is not found
here.

Of RGW:

* What needs a second zone: the sequences in which data and metadata sync copy
  objects and keep their status. Their logs and most of their single requests
  are sent, because one zone alone has them, too.
* What needs a cloud tier: the transition of an object to it, its restore, and
  the removal of its pending entry from the bucket index.
* An OTP check with the right code. The activity sends random ones.
* What RGW only does with OSDs of an older release: it writes the entry of an
  uploaded part with ``omap-set-vals`` if they do not have the class method.
* ``refcount.read``, that only code for debugging calls.

Of RBD and CephFS, and in general:

* ``FULL_TRY`` on the requests of ``rbd rm``, ``rbd trash``, ``rbd migration``,
  and ``rbd snap`` with ``rm``, ``purge`` or ``unprotect``. The RBD activities
  send the same ops without it. The flag only matters while a pool is full, and
  then ``full-pool`` sends writes and deletes with it.
* Requests that are cancelled, as the MDS balancer does with a read that takes
  too long. The OSD is not told, so for it this is a read like any other.
* What only the kernel clients do below the op vectors. The activities send the
  vectors of krbd and of the CephFS kernel client, but through librados. The
  code of the kernel that sends a request again, splits a read over the shards
  of an EC pool, or keeps a watch alive needs a test with a kernel client.
* The ops of cache tiers, of redirected and chunked objects, and of hit sets.
  The model does not know them. ``ceph_test_rados`` sends those for redirected
  and chunked objects.

Adding a Request
================

When a client changes what it sends, change its activity in
``src/test/osd/client_ops/actors_*.cc``. A new shape needs a name and nothing
else: the model works from the ops. It only has to be taught an op or a class
API function that no client used before. ``unittest_client_ops_model`` tests the
model and the checker without a cluster. Run it with
``ctest -R unittest_client_ops_model`` in the build directory: that tells it where
the object classes are.

When Ceph Changes
=================

The tool has its own copy of three things, and each has to follow the original:

* The requests of the clients, in ``actors_*.cc``. Until somebody changes an
  activity, it goes on sending what the client sent before.
* What ``PrimaryLogPG::do_osd_ops()`` does, in ``Model.cc``. If the OSD is meant
  to give another reply than before, the tool reports it as a failure until the
  model gives the same.
* The class API as the OSD implements it in ``src/osd/objclass.cc``, in
  ``ClsHost.cc``. A class that uses a function which is missing there cannot be
  loaded, and its activities fail.
