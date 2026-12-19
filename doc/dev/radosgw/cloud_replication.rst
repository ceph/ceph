=============================================
Bucket Replication to an External S3 (Design)
=============================================

:Status: Proposal, for discussion
:Tracker: https://tracker.ceph.com/issues/84329

This document describes replication of a bucket from RGW to an S3
service outside Ceph. The bucket owner sets the policy with
``PutBucketReplication``, and RGW copies the objects in the background.

A proof of concept (POC) shows that the design is feasible. Its code is
not for review.

Summary
=======

- **What.** The owner of a bucket sets a standard replication rule. RGW
  copies every object of the bucket to an S3 service outside Ceph, and
  the object stays in Ceph. The owner reads the status of each object
  in the ``x-amz-replication-status`` header.
- **How.** The admin registers the external S3 as a cloud tier of a new
  type, ``cloud-s3-replication``. In the full design, a queue copies
  new objects within seconds. A daily pass on the lifecycle threads
  copies what the queue missed, and the objects from before the rule.
- **Version 1.** The tier, the rule, the daily pass, the status header
  and the admin commands. The queue and the owner's own bucket follow
  (see `Scope and plan`_).
- **Feedback needed.** Eight `Open questions`_. Questions 1 to 3 and 6
  to 8 apply to version 1. Questions 4 and 5 are mostly about the
  queue.

Problem and goals
=================

A bucket owner needs every object of a bucket copied to an S3 service
outside Ceph, and needs to see the replication status of each object.

There are two ways to do this today, and neither solves the problem.

1. **A feature inside RGW.** RGW can already send objects to an external
   S3 in two ways:

   - **Cloud sync module:** the admin sets it up per zone. The owner
     cannot set it per bucket, and there is no status per object.
   - **Cloud transition:** it moves the object out of Ceph. It is driven
     by a lifecycle rule, with a delay in days.

2. **An external tool.** It gets bucket notifications from RGW and
   copies the objects itself. Such a tool has to hold an access key of a
   Ceph user to read the objects. It cannot set the status header on the
   object. And the admin cannot limit the endpoints it sends to.

This document proposes a new feature inside RGW: a cloud tier of a new
type, ``cloud-s3-replication``. It copies objects and leaves them in
Ceph, and the owner sets it per bucket. This document calls it a
replication tier.

Goals:

- The owner enables replication with ``PutBucketReplication``, and reads
  the result in the ``x-amz-replication-status`` header. No new S3 call.
- RGW sends objects only to an endpoint that the admin pre-approved.
- A client's write does not depend on replication. A failed or slow
  replication never fails or delays a PUT.
- Buckets with and without versioning are supported.
- Objects encrypted with SSE-S3 or SSE-KMS are supported.
- Tenant isolation: one owner cannot use the access key or the
  destination bucket of another owner.
- Safe during an upgrade: an older RGW, which does not have this
  feature, never treats a replication tier as a place to move objects
  to.

Non-goals:

- Deletes are not propagated to the external S3.
- No restore from the external S3.
- No copy of SSE-C objects.
- This is not a replacement for multisite.

Design
======

The parts, and where each piece of data lives::

     bucket owner                     admin
       | S3 API: PutBucketReplication,  | radosgw-admin: adds the tier,
       | PUT, GET and HEAD              | reads status, starts a resync
       v                                v
   +--------------------------- Ceph ---------------------------+
   | RGW                                                        |
   |   - lifecycle threads: the background pass                 |
   |   - queue worker: copies new writes                        |
   |                                                            |
   | RADOS                                                      |
   |   - zonegroup: the tier (external S3 address and key)      |
   |   - bucket: the owner's replication rule                   |
   |   - object: its replication status (COMPLETED or FAILED)   |
   |   - log pool: queue of new writes; progress of each bucket |
   +--------+------------------------------------+--------------+
            | reads the owner's key              | HEAD, PUT
            | (owner's own bucket only)          |
            v                                    v
        +-------+                        +-------------+
        | Vault |                        | external S3 |
        +-------+                        +-------------+

How an object gets from a write to the external S3::

   client PUT --> RGW --> object stored in Ceph
                   |
                   +--> queue entry --> queue worker    (seconds)
                                             |
                                             v
                                       copy one key --> external S3
                                             ^
                                             |
   lifecycle thread --> pass: lists the bucket          (daily)

The API
-------

The API is used in six steps. The admin does steps 1 to 3 once. The
owner does steps 4 and 5 for each bucket.

1. **The admin enables the feature.** The feature flag has the same
   name as the tier type::

      radosgw-admin zone modify --rgw-zone=default \
          --enable-feature=cloud-s3-replication
      radosgw-admin zonegroup modify --rgw-zonegroup=default \
          --enable-feature=cloud-s3-replication

2. **The admin adds the external S3 as a storage class.** Its tier type
   is ``cloud-s3-replication``. The admin chooses its name. In this
   example it is ``EXTERNAL-S3``::

      radosgw-admin zonegroup placement add --rgw-zonegroup=default \
          --placement-id=default-placement \
          --storage-class=EXTERNAL-S3 --tier-type=cloud-s3-replication

3. **The admin sets up the destination at the external S3.** There are
   two ways, and the admin chooses one per storage class.

   - **The admin's account.** The admin gives a key of their own
     account at the external S3. All copies go to that account, and RGW
     creates one destination bucket per source bucket::

        radosgw-admin zonegroup placement modify --rgw-zonegroup=default \
            --placement-id=default-placement --storage-class=EXTERNAL-S3 \
            --tier-config=endpoint=https://s3.example.com,access_key=<key>,secret=<secret>

   - **The owner's own bucket.** The admin sets
     ``owner_credentials=true`` and gives no key::

        radosgw-admin zonegroup placement modify --rgw-zonegroup=default \
            --placement-id=default-placement --storage-class=EXTERNAL-S3 \
            --tier-config=endpoint=https://s3.example.com,owner_credentials=true

     Each owner stores a key in Vault and names a bucket of their own
     account in the rule. RGW reads the key from Vault when the owner
     sets the rule, and again when it copies. For copies, it keeps the
     key in memory for five minutes.

4. **The owner sets a replication rule** with ``PutBucketReplication``.
   The rule names the storage class as its destination. The owner never
   gives an address:

   .. code-block:: xml

      <Destination>
        <Bucket>arn:aws:rgwreplication:::EXTERNAL-S3</Bucket>
      </Destination>

   - With the owner's own bucket, the owner adds the bucket's name
     after the storage class:
     ``arn:aws:rgwreplication:::EXTERNAL-S3/<bucket>``.
   - RGW already accepts ``PutBucketReplication`` for multisite sync
     between zones, so the two kinds of rule must be told apart. A rule
     whose destination starts with ``arn:aws:rgwreplication:::`` is
     handled by this feature. Any other rule is handled as before.

5. **The owner reads the status of an object.** GET and HEAD return
   ``x-amz-replication-status``: ``PENDING``, ``COMPLETED`` or
   ``FAILED``.

6. **The admin has two commands for a bucket**::

      radosgw-admin bucket cloud-s3-replication status --bucket=mybucket
      radosgw-admin bucket cloud-s3-replication resync --bucket=mybucket

   - ``status``: active or paused, and the number of pending and failed
     objects as of the last pass.
   - ``resync``: check every object again. This costs one HEAD per
     object at the external S3. Only missing objects are uploaded.

The tier: ``cloud-s3-replication``
----------------------------------

RGW already has a built-in mechanism for moving objects to an external
S3: cloud transition. The new tier, ``cloud-s3-replication``, will
reuse the following parts of cloud transition:

- the settings of the tier (endpoint, access key, target storage class);
- the code that uploads an object to the external S3;
- the lifecycle threads, which run the background pass.

The tier will add the following:

- **Copy, not move.** The object stays in Ceph. With ``cloud-s3`` and
  ``cloud-s3-glacier`` it is moved out.
- ``dest_encryption``: RGW asks the external S3 to encrypt the copy. It
  sends the request header and does not check the result. Default:
  ``AES256``.
- ``max_ops_per_sec``: a limit on the copies that one RGW starts per
  second. It protects the external S3 from overload, for example
  during the first copy of a large bucket. Default: no limit.
- ``owner_credentials``: copies go to the owner's own bucket (see
  `The API`_).
- ``copy_zone``: with several zones, the one zone that copies. Default:
  the master zone.

How objects are copied to the external S3
-----------------------------------------

An object is copied in one of two ways:

1. **Live replication.** When a client writes an object to a bucket
   that has a replication rule, RGW adds an entry to a queue in its log
   pool. A worker thread in RGW reads the queue and copies the object
   to the external S3. This usually takes seconds (not a
   guarantee: a long queue, a slow external S3 or a failed copy makes
   it longer).
2. **Second chance.** RGW marks each object as ``COMPLETED`` when it is
   copied, or as ``FAILED`` when it can never be copied. Once a day, a
   background pass on the lifecycle threads lists the bucket and copies
   every object that has no such mark yet. The pass does not read the
   queue.
   It finds two kinds of objects, because neither has a mark:

   - **Objects written before the rule.** A rule can be added to a
     bucket that already holds objects. The queue never saw those
     objects, and the pass copies all of them.
   - **Objects that the queue missed.** For example, an entry was lost
     in a crash, or was dropped after 5 failed tries.

Both end in the same steps for one object (see `Copying one object`_).

Live replication: the queue
~~~~~~~~~~~~~~~~~~~~~~~~~~~

**Data structures**

- **Queue.** One queue per zone, in the zone's log pool, where RGW
  keeps its own logs. The queue is divided into shards. Each shard is a
  FIFO (``cls_fifo``), the type that the data log uses in the same
  pool. A hash of bucket and key chooses the shard, so all writes of
  one key go to the same shard. The number of shards, the type of queue
  and its pool are open (question 5).
- **Entry in the queue.** It contains:

  - the bucket;
  - the key (the object's name);
  - the number of tries so far, and the time of the next try.

  It does not hold a version ID, even in a versioned bucket. The worker
  lists all versions of the key itself, so that it can copy them in
  order.
- **Lock.** One ``cls_lock`` lock per shard. A worker holds it as a
  lease: it renews the lock while it works, and the lock runs out by
  itself if the RGW dies. The lease code is not merged upstream yet
  (#60264, see `Open upstream work that this design depends on`_).

**Adding an entry to the queue**

1. When any request stores a new object or a new version in a bucket
   with a replication rule, RGW creates a queue entry for the object's
   key (see **Entry in the queue** above). At first the entry is only
   in RGW's memory, so it adds no I/O to the client's request.

   - This covers every kind of upload: PutObject, a completed multipart
     upload, CopyObject, and an object that multisite sync brings in.
     The last one comes from reading the code, and was not tested with
     two zones.
   - A request that changes only tags or the ACL stores no new object,
     so it creates no entry.

2. A background thread appends the entries from memory to their
   shards in RADOS.

   - Each new entry wakes the thread. There is no timer.
   - The thread writes all entries that have gathered since its last
     write, with one RADOS write per shard.
   - Entries that are still in memory when RGW crashes are lost.
   - Memory holds at most 100,000 entries. If writes come faster than
     the thread can save them, new entries are dropped.

**Reading entries from the queue**

The worker is a thread of its own, not a lifecycle thread. But it runs
only on the RGWs where lifecycle threads are enabled
(``rgw_enable_lc_threads``). Admins already use that option to choose
which RGWs do background work, and the queue follows it. Each such RGW
has one worker thread.

No event wakes the worker. It goes round the shards in a loop, and
sleeps for one second when all of them are empty. For each shard:

1. Take the shard's lock. If another RGW holds it, go to the next
   shard. So two RGWs never work on the same shard.
2. Read a batch of entries.
3. For each entry, list all versions of the key and copy them, oldest
   first (see `Copying one object`_). This way an older version that is
   still ``PENDING`` goes before a newer one. Several keys are copied
   at the same time. The number is an option, 8 in the POC.
4. Remove the entries that were handled.

**When a copy fails**

The entry is appended again at the end of its shard, with one more try
counted. The wait doubles after every try, starting at 30 seconds.
After 5 tries the entry is dropped. This keeps the entries of a bucket
with a broken destination from piling up.

Second chance: the background pass
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Once a day, the pass visits every bucket that has a replication rule.
It finds these buckets on lifecycle's list of buckets. A bucket is
added to that list when the owner sets the rule. It stays on the list
when the owner deletes the bucket's lifecycle configuration.

For each bucket, the pass does two things:

1. List the bucket.
2. For each object, run the steps in `Copying one object`_. An object
   that is already copied is left alone.

**Skipping old objects**

Step 2 has to read each object to see whether it was copied, and that
is slow for a large bucket. So RGW remembers one time per bucket: the
start of the last pass that found nothing left to copy. Objects written
before that time are done, and later passes do not read them again.

Two limits:

- Once a week a pass reads every object anyway, as a check.
- With more than one zone this is not used, and every pass reads every
  object. An object that multisite sync brings in keeps its old write
  time, so the write time cannot be trusted.

**Bucket status**

RGW keeps one record per bucket, in the zone's log pool:

- active or paused, and the reason for a pause;
- where an unfinished pass stopped, so that the next pass goes on from
  there;
- the number of pending and failed objects in the last pass;
- the time described above.

Copying one object
~~~~~~~~~~~~~~~~~~

**Data structure**

The result of the last copy is kept on the object version itself, as an
attribute. It holds:

- the result, ``COMPLETED`` or ``FAILED``;
- the write time of the object when it was copied;
- the rule number. This is a counter on the bucket's rule: a new
  destination or a resync raises it.

``PENDING`` is not stored. An object without a matching result is
reported as ``PENDING``.

**Steps**

1. Read the object's attributes in Ceph. If the write time and the rule
   number in the result match the object and the rule as they are now,
   the object already has a result and there is nothing to do.
2. If the object can never be copied as it is (SSE-C, compressed),
   record ``FAILED`` and stop.
3. Send a HEAD to the destination. RGW stores the source write time on
   every copy, and compares it with the write time of this object
   (question 8):

   - **Same time:** the copy is there. Do not upload, and go to step 6.
   - **The destination has a newer write of this key:** do not upload,
     and record nothing. The object stays ``PENDING``. From reading the
     code of the POC, it is not counted as pending in the bucket
     status, and no later pass changes this. Whether that is right is
     open (question 8).
   - **Otherwise:** go to step 4.
4. Upload.
5. On an error, record nothing. The object stays ``PENDING`` and is
   tried again.
6. Record ``COMPLETED`` on the object, but only if the object is still
   the one that was uploaded. This write does not change the object's
   write time, so the check in step 1 still matches afterwards.

Versioned buckets
-----------------

- Each version is copied as a version of the same key.
- A destination orders versions by arrival. So RGW sends the versions
  of a key oldest first, and stops at the first error.
- A version that is marked ``FAILED`` does not hold back the newer
  ones.
- Delete markers are not sent, and are not counted as pending.

Encryption
----------

- **SSE-S3 and SSE-KMS.** RGW decrypts the object while reading it, so
  the copy is readable at the external S3. RGW asks the external S3 to
  encrypt the copy with its own keys (see ``dest_encryption`` in
  `The tier: cloud-s3-replication`_).
- **SSE-C.** The object is marked ``FAILED``, because RGW does not hold
  its key.

Compression
-----------

Compressed objects are not copied yet, and are marked ``FAILED``. This
is a gap in the POC. It can be closed after #72129 (see
`Open upstream work that this design depends on`_).

Errors
------

- A wrong key or a missing destination bucket pauses the bucket at
  once.
- Five failed copies in a row, for any reason, do the same.
- The admin sees the reason, and the next pass tries again. The objects
  stay ``PENDING``.

Guarantees and limits
=====================

Replication is eventually consistent and at-least-once, per key. In
detail:

- There is no order between keys, and no point in time at which the
  destination equals the source.
- It is not exactly once. An object can be uploaded twice.
- There is no bound on the delay.
- In a versioned bucket, only the newest version is meant to match
  (see `Versioned buckets`_ and questions 4 and 7).
- RGW does not watch the destination (question 7).
- With several zones, only the copying zone knows the results. Other
  zones send no status header.

Open questions
==============

These are the points where there is more than one reasonable way. Each
one starts with the proposal. The text after it gives the reason and
what the POC or its code showed. A reader who agrees with a proposal can
go on to the next question.

1. **Should the pass run on the lifecycle threads?**

   **Proposal:** yes for version 1, with two changes: the time limit
   per pass on by default, and a lock on the bucket so that a second
   pass cannot start. Move to threads of its own only if replication
   has to run outside lifecycle's work time.

   Lifecycle threads are the background threads of RGW that apply
   lifecycle rules, such as expiration. Once a day, in a work time of 6
   hours by default, they visit every bucket on lifecycle's list. In
   this design the daily pass runs on them (see
   `Second chance: the background pass`_).

   - **Gain:** the pass gets their schedule and their list of buckets.
   - **Cost:** the pass runs only in lifecycle's work time, and it
     delays the bucket's lifecycle rules. The POC has a time limit per
     pass as an option, but it is off by default.
   - **Cost:** if a pass is still running when a later lifecycle run
     reaches the bucket, a second pass starts on another RGW.
   - **Cost:** the queue worker follows the same switch (see
     `Live replication: the queue`_). So an admin who turns lifecycle
     off also stops replication, and if no RGW has lifecycle threads
     enabled, the queue grows and nothing reads it.

   The alternative is threads and a schedule of its own for the pass,
   and an option of its own for the queue worker.

2. **Should the pass list the bucket, or read a change log?**

   **Proposal:** start with the listing. Open: up to which bucket size
   is that cost acceptable?

   The listing works on a single zone, and it finds objects from before
   the rule. Its cost is a listing of the whole bucket every day. A
   change log (the bilog) would remove that cost. But the bilog is not
   written on a single zone today, so it would have to be switched on
   for such buckets, and its trim would have to wait for replication.

   No target bucket size is set yet. One timing run on a laptop, scaled
   up in a straight line, gives these rough limits for one bucket
   (see `Appendix: timing of the pass`_):

   - With more than one zone, the daily pass stops fitting into
     lifecycle's work time at about 40 to 80 million objects.
   - On a single zone, the daily listing fits up to several hundred
     million objects.

   These limits are about buckets with very many objects. A bucket of
   large objects, such as backups, stays far below them. There the limit
   is throughput, which was not measured.

3. **Is an attribute on the object the right place for the result?**

   **Proposal:** keep the attribute.

   - **Gain:** a GET or HEAD reads the object's attributes anyway, so
     the status header costs no extra read. The result also goes away
     together with the object.
   - **Cost:** recording ``COMPLETED`` takes one write to the object
     and two bucket index operations per copy.
   - **Cost:** the write is not logged for other zones, so that a peer
     zone does not fetch the object again. So only the copying zone
     knows the result, and a new copying zone sends a HEAD for every
     object.

   The alternative is a record outside the object. It would need a
   second read per request, and its own cleanup.

4. **How to stop two RGWs from copying the same key at the same time?**

   **Proposal:** the pass takes the lock of the key's shard in the
   queue.

   An object can be copied by two workers: the queue worker, which
   reacts to a new write, and the daily pass, which lists the bucket. If
   they run on two RGWs, neither knows that the other is busy with the
   same key. The queue's lock does not cover the pass.

   - The usual outcome is a second upload of the same object. In a test
     with the pass on one RGW and the queue worker on another, 28 of
     4,000 objects were uploaded twice.
   - From reading the code, a versioned bucket has a rarer and worse
     outcome: the two uploads arrive in the wrong order. The destination
     then shows an older version as the newest, and every version shows
     ``COMPLETED``. This was not reproduced.

   The other options:

   - a lock per key;
   - conditional writes, where the destination supports them;
   - store each version under a name of its own, the key plus the
     version ID, as cloud transition can do today. The order of arrival
     then no longer matters, and the destination needs no versioning.
     But the destination no longer shows the versions as versions of one
     key, and a real key of the form ``<key>-<version ID>`` would
     collide;
   - accept it and document it.

5. **Which queue?**

   **No proposal yet.**

   The POC uses the FIFO that the multisite data log uses
   (``cls_fifo``), with a ``cls_lock`` lock next to each shard. It has
   16 shards. That number is a first choice and was not tuned. The
   queue is described in `Live replication: the queue`_. Two points
   are open:

   - **The lock and the entries are two objects.** A worker takes the
     lock, copies, then removes the entries it handled. In that last
     step it cannot check that it still holds the lock. If it lost the
     lock, another worker may copy the same object again. The worst
     case is one more upload. The alternative is a queue where the lock
     and the entries are one object, as in #72709.
   - **The pool.** The shards are in the zone's log pool, next to the
     data log. The alternatives are the pool of bucket notifications,
     the pool of lifecycle, or a pool of its own.

6. **Who may set the rule?**

   **Proposal:** a list of tenants or users on the tier, and
   ``https://`` required unless the admin switches the check off.

   Today it is anyone with ``s3:PutReplicationConfiguration``. With the
   admin's account, any such owner can send a bucket to the admin's
   account at the endpoint. The tier has no list of tenants. A tier with
   an ``http://`` endpoint is also accepted, and decrypted objects then
   travel unprotected.

7. **A version that is deleted at the destination.**

   **Proposal:** state this as a limit. A resync checks and repairs the
   newest version of each key, not the older ones. The admin's status
   command gets a count of old versions that a resync could not check.
   Which status such a version should show to the owner is still open.

   RGW copies each version once. What happens to a copy afterwards at
   the external S3 is up to whoever manages that bucket. If an old
   version is deleted there, RGW does not notice and does not send it
   again.

   This has one effect inside RGW. After a resync, the HEAD answers only
   about the newest version, so RGW cannot tell whether an old version
   is there or not. Such a version shows ``PENDING`` for ever, and is
   not counted in the bucket's pending objects.

8. **Compare copies by write time, or by source version?**

   **Proposal:** compare the source version ID where there is one. Which
   stamp to use without versioning is still open, and so is the result
   to record after a skipped upload.

   Before an upload, RGW asks the destination whether its copy is the
   same write or a newer one. Today it compares two times that both come
   from Ceph: the write time of the object, and the write time that RGW
   stored on the copy when it uploaded it. The clock of the external S3
   is not used. The write time has two problems:

   - It is set by the RGW that takes the write. Clocks of two RGWs can
     differ, so a later write through another RGW can carry an earlier
     time. It is then not uploaded.
   - A change of tags or ACL alone also moves the write time, by one
     nanosecond. From reading the code, the whole object is then
     uploaded again.

   In a versioned bucket, the source version ID is already stored on
   every copy, and it does not depend on a clock. A bucket without
   versioning has no version IDs, so it would need another stamp. The
   object's ID tag does not serve: a change of tags or ACL writes a new
   one.

   What to record when an upload is skipped because the destination has
   a newer write is also open. The POC records nothing. From reading
   its code:

   - **Without versioning:** with the clock problem above, the current
     object is never uploaded and shows ``PENDING`` for ever.
     ``COMPLETED`` would be false, because the object is not at the
     destination.
   - **With versioning:** the HEAD sees only the newest version at the
     destination. An older version that was not copied when a newer one
     was, for example one that was ``FAILED`` and can be copied later,
     is never sent. Sending it late would make it the newest version at
     the destination.

Not specified yet
=================

These points have no answer in this document yet:

- Which elements of ``PutBucketReplication`` are honoured (filter,
  more than one rule, ``DeleteMarkerReplication``,
  ``SseKmsEncryptedObjects``), and whether the others are refused.
- Which ``x-amz-replication-status`` is sent when a bucket also has
  multisite sync, including ``REPLICA``.
- ``dest_encryption`` is not checked. A copy can be stored unencrypted
  at the external S3 without anyone knowing.
- The names and the versioning of the destination buckets that RGW
  creates in the admin's account.
- A bucket that is paused after five failed copies stays paused until
  the next daily pass.

Scope and plan
==============

Reused from RGW as it is today
------------------------------

Most of this feature is built from parts that RGW already has. The
parts of cloud transition are listed in
`The tier: cloud-s3-replication`_. The others are:

- ``PutBucketReplication``: the S3 call and its XML.
- ``x-amz-replication-status``: the header. Multisite sync sends it
  today. This feature keeps its result in an object attribute of its
  own.
- **Zonegroup features:** the flag that an admin sets to enable the
  feature.
- **Vault client** of server-side encryption, to read the owner's key.
- **Decryption filter of a GET**, to send SSE-S3 and SSE-KMS objects.
- **FIFO queue** (the data log uses it) and ``cls_lock``, for the queue.

Open upstream work that this design depends on
----------------------------------------------

- `#60264 <https://github.com/ceph/ceph/pull/60264>`__,
  ``with_lease()``. The queue needs it. The POC carries a copy.
- `#72129 <https://github.com/ceph/ceph/pull/72129>`__, cloud transition
  of compressed and encrypted objects. It decompresses an object before
  the upload, so with it compressed objects can be copied. There is one
  difference: it uploads an encrypted object in its stored form. This
  design decrypts the object, because the copy must be readable at the
  external S3.
- `#71453 <https://github.com/ceph/ceph/pull/71453>`__, lifecycle no
  longer takes a bucket over from a pass that is still running. This
  removes one way in which two RGWs run the pass on the same bucket
  (question 4).
- `#72709 <https://github.com/ceph/ceph/pull/72709>`__, garbage
  collection with the lock and the queue in one object. A possible model
  for the queue (question 5).

Version 1
---------

Version 1 is the smallest useful part:

- The tier type ``cloud-s3-replication`` and the zonegroup feature.
- A rule set with ``PutBucketReplication``. The destination is in the
  admin's account.
- The background pass. It copies the objects that exist and the objects
  that are written later. A new object waits up to a day.
- Buckets with and without versioning.
- SSE-S3 and SSE-KMS objects, and ``dest_encryption`` at the
  destination.
- ``max_ops_per_sec`` and ``copy_zone``.
- The ``x-amz-replication-status`` header.
- ``radosgw-admin`` status and resync.

Not in version 1: compressed objects (after #72129), the owner's own
bucket, and the queue.

After version 1
---------------

Two more steps. Each can be reviewed and merged without the next.

1. The owner's own bucket, and the owner's key from Vault.
2. The queue, after #60264 is merged. Copies then arrive within seconds.

Appendix: timing of the pass
============================

The checks of the POC used at most 4,000 objects. One timing run used
100,000 objects of 1 KiB, on one laptop with one OSD, with nothing left
to copy:

- a pass that only lists (the daily cost) took 1.4 to 3.4 seconds;
- a pass that reads every object (the weekly cost) took 27 to 53
  seconds.

Both costs grow with the bucket. With more than one zone, every daily
pass reads every object (see `Second chance: the background pass`_).

Scaled up in a straight line, which is an assumption and holds for this
laptop only:

- 100 million objects: about 25 to 55 minutes to list, and 7 to 15
  hours to read every object.
- 1 billion objects: about 4 to 9 hours to list, and 3 to 6 days to
  read every object.

Lifecycle's work time is 6 hours a day by default. So with more than
one zone, the daily pass stops fitting at about 40 to 80 million
objects in one bucket. On a single zone the daily listing fits up to
several hundred million. The weekly read of every object then takes
more than one night. In that case the pass saves its position and goes
on the next night.
