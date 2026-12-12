========================
 Differences from POSIX
========================

CephFS aims to adhere to POSIX semantics wherever possible.  For
example, in contrast to many other common network file systems like
NFS, CephFS maintains strong cache coherency across clients.  The goal
is for processes communicating via the file system to behave the same
when they are on different hosts as when they are on the same host.

However, there are a few places where CephFS diverges from strict
POSIX semantics for various reasons:

- With LazyIO, which the kernel ``lazyio`` mount option or the ceph-fuse and
  libcephfs ``client_force_lazyio`` option enables, clients relax cache
  coherency. A client keeps caching and buffering a file's data even while
  clients on other hosts have the file open for writing, so applications
  might read stale data. This opt-in relaxation is intended for HPC and
  similar specialized workloads. See :doc:`/cephfs/lazyio`.

- If a client is writing to a file and fails, its writes are not
  necessarily atomic. That is, the client may call write(2) on a file
  opened with O_SYNC with an 8 MB buffer and then crash and the write
  may be only partially applied.  (Almost all file systems, even local
  file systems, have this behavior.)
- In shared simultaneous writer situations, a write that crosses
  object boundaries is not necessarily atomic. This means that you
  could have writer A write "aa|aa" and writer B write "bb|bb"
  simultaneously (where | is the object boundary), and end up with
  "aa|bb" rather than the proper "aa|aa" or "bb|bb".
- Sparse files propagate incorrectly to the stat(2) st_blocks field.
  Because CephFS does not explicitly track which parts of a file are
  allocated/written, the st_blocks field is always populated by the
  file size divided by the block size.  This will cause tools like
  du(1) to overestimate consumed space.  (The recursive size field,
  maintained by CephFS, also includes file "holes" in its count.)
- When a file is mapped into memory via mmap(2) on multiple hosts,
  writes are not coherently propagated to other clients' caches.  That
  is, if a page is cached on host A, and then updated on host B, host
  A's page is not coherently invalidated.  (Shared writable mmap
  appears to be quite rare--we have yet to hear any complaints about this
  behavior, and implementing cache coherency properly is complex.)
- CephFS clients present a hidden ``.snap`` directory that is used to
  access, create, delete, and rename snapshots.  Although the virtual
  directory is excluded from readdir(2), any process that tries to
  create a file or directory with the same name will get an error
  code.  The name of this hidden directory can be changed at mount
  time with ``-o snapdirname=.somethingelse`` (Linux) or the config
  option ``client_snapdir`` (libcephfs, ceph-fuse).
- CephFS does not currently maintain the ``atime`` field. Most applications
  do not care, though this impacts some backup and data tiering
  applications that can move unused data to a secondary storage system.
  You may be able to work around this for some use cases, as CephFS does
  support setting ``atime`` via the ``setattr`` operation.

Perspective
-----------

People talk a lot about "POSIX compliance," but in reality most file
system implementations do not strictly adhere to the spec, including
local Linux file systems like ext4 and XFS.  For example, for
performance reasons, the atomicity requirements for reads are relaxed:
processes reading from a file that is also being written may see torn
results.

Similarly, NFS has extremely weak consistency semantics when multiple
clients are interacting with the same files or directories, opting
instead for "close-to-open".  In the world of network attached
storage, where most environments use NFS, whether or not the server's
file system is "fully POSIX" may not be relevant, and whether client
applications notice depends on whether data is being shared between
clients or not.  NFS may also "tear" the results of concurrent writers
as client data may not even be flushed to the server until the file is
closed (and more generally writes will be significantly more
time-shifted than CephFS, leading to less predictable results).

Regardless, these are all similar enough to POSIX, and applications still work
most of the time. Many other storage systems (e.g., HDFS) claim to be
"POSIX-like" but diverge significantly from the standard by dropping support
for things like in-place file modifications, truncate, or directory renames.

Bottom line
-----------

CephFS relaxes more than local Linux kernel file systems (for example, writes
spanning object boundaries may be torn).  It relaxes strictly less
than NFS when it comes to multiclient consistency, and generally less
than NFS when it comes to write atomicity.

In other words, when it comes to POSIX, ::

  HDFS < NFS < CephFS < {XFS, ext4}

The consistency of file data can be relaxed to the close-to-open model that NFS
uses, for workloads that share files and do not need more than that; see
:doc:`/cephfs/lazyio`.

Inode attributes and directory contents can likewise be served from a cache
that is revalidated on a timer rather than by the MDS, the way NFS does with
``acregmax`` and ``acdirmax``; see :doc:`/cephfs/attribute-caching`.


Visibility to other clients
---------------------------

CephFS uses :doc:`capabilities <capabilities>` to keep every client's view
of the file system coherent. This section describes when a change that a
process makes on one host becomes visible to processes on other hosts.

Namespace changes, such as creating, unlinking, or renaming a file or a
directory, are made by the MDS. Before the MDS makes such a change, it
revokes the cached copies of the affected directory entries that other
clients hold. Other clients do not see the change until the MDS has recorded
it in its journal: a lookup or a directory listing that arrives earlier waits
for that.

ceph-fuse, libcephfs, and kernel clients mounted with ``wsync`` do not return
from a namespace operation until the MDS has made the change. After the call
returns, a process on any other host sees the change, and it sees the changes
of one process in the order in which that process made them.

Kernel clients mount with ``nowsync`` by default since kernel version 5.16.
With ``nowsync``, a client can create or unlink a file in a directory
without waiting for the MDS, but only while the MDS has given it exclusive
capabilities on that directory, including the capability to create or to
unlink files there. This needs no configuration: the MDS gives a client these
capabilities after its first create or unlink in a directory that no other
client is using. The client sends the request to the MDS at once, and the call
can return before the MDS has made the change. This does not change what
processes on other hosts see. When one of them looks up or lists the
directory, the MDS revokes the first client's capabilities, and the lookup or
the listing does not return until the revocation and all of that client's
pending creates and unlinks are complete. Other namespace operations, such as
mkdir(2), rmdir(2), and rename(2), always wait for the MDS. An application
that needs its creates and unlinks to be journaled by the MDS before it goes
on, for its own data safety, can call fsync(2) on the directory, which waits
for them, or mount with ``wsync``. Other clients do not need either to see the
changes.

.. note:: MDSes since Squid (19.1.0) do not give clients the capabilities to
   create or to unlink files in a directory, so with these releases a
   ``nowsync`` mount waits for the MDS on creates and unlinks, as ``wsync``
   does. This might change in a later release, so do not rely on it.

File data follows the same model. While only one client has a file open, that
client can cache the file's data and buffer its writes. When a client on
another host opens the file or reads its attributes with stat(2), the MDS has
the first client write back its buffered data before letting the second
client proceed. On kernel clients, access(2) does not wait for this, because
it needs only the file's mode and ownership. Neither does statx(2) when its
mask leaves out the size, the block count, and the access, modification, and
change times. ceph-fuse fetches all of a file's attributes when it looks up a
file that it has not cached, so with ceph-fuse access(2) can wait as long as
stat(2). While clients on more than one host have the file open and any of
them has it open for writing, no client caches or buffers its data, and
every read and write goes to the OSDs. As a result, a read on any host returns
the data of a write(2) that has returned on another host, whether or not the
writer called fsync(2). fsync(2) protects the data against a failure of the
writing client, but other clients do not need it to see the data.

The exceptions are shared writable mmap(2), described above, and
:doc:`/cephfs/lazyio`, which lets applications that manage coherency
themselves keep caching and buffering data.


fsync() and error reporting
---------------------------

POSIX is somewhat vague about the state of an inode after fsync reports
an error. In general, CephFS uses the standard error-reporting
mechanisms in the client's kernel, and therefore follows the same
conventions as other file systems.

In modern Linux kernels (v4.17 or later), writeback errors are reported
once to every file description that is open at the time of the error. In
addition, unreported errors that occurred before the file description was
opened will also be returned on fsync.

See `PostgreSQL's summary of fsync() error reporting across operating systems
<https://wiki.postgresql.org/wiki/Fsync_Errors>`_ and `Matthew Wilcox's
presentation on Linux I/O error handling
<https://www.youtube.com/watch?v=74c19hwY2oE>`_ for more information.


Appending from more than one host
---------------------------------

POSIX requires that each write(2) to a file opened with ``O_APPEND`` go to
the end of the file as it stands at the time of that write. When processes on
different hosts append to the same file at the same time, a CephFS client can
instead write at an end of file that is out of date, overwriting data that a
client on another host has just appended. This affects kernel clients,
ceph-fuse, and libcephfs. See `tracker issue 7333
<https://tracker.ceph.com/issues/7333>`_.

With kernel clients and libcephfs, when processes on more than one host append
to the same file, each process must hold an exclusive lock on the file for
each append, for example by calling ``flock(fd, LOCK_EX)`` before the write(2)
and ``flock(fd, LOCK_UN)`` after it. A libcephfs application that opened the
file with ``O_APPEND`` can call ``ceph_flock()`` and then ``ceph_write()`` with
an offset of -1. This works only if every process that appends to the file
takes the lock.

ceph-fuse can write at an out-of-date end of file even while the process holds
the lock, overwriting data that another host has just appended, whichever
client that host uses. When processes on more than one host append to the same
file, do not use ceph-fuse on any of those hosts, even if the others use the
kernel client or libcephfs. Use the kernel client or libcephfs on all of them.


File locks
----------

Kernel clients, ceph-fuse, and libcephfs support advisory locks taken with
flock(2) and with fcntl(2) (POSIX record locks). The MDS tracks every lock, so
a lock that a process holds on one host blocks a conflicting lock request from
a process on any other host. As on local Linux file systems, flock(2) locks
and fcntl(2) locks are independent of each other: a flock(2) lock does not
conflict with an fcntl(2) lock on the same file. CephFS does not support
mandatory locks.
