:orphan:

========================================
 mount.ceph -- mount a Ceph file system
========================================

.. program:: mount.ceph

Synopsis
========

| **mount.ceph** *name*\ @\ *fsid*\ .\ *fs_name*\ =/[*subdir*] *dir* [ -o *options* ]


Description
===========

**mount.ceph** is a helper for mounting the Ceph file system on a Linux host.
It serves to resolve Monitor hostname(s) into IP addresses and read
authentication keys from disk; the Linux kernel client component does most of
the real work. To mount a Ceph file system, use::

  mount.ceph name@07fe3187-00d9-42a3-814b-72a4d5e7d5be.fs_name=/ /mnt/mycephfs -o mon_addr=1.2.3.4

where "name" is the RADOS client name (referred to hereafter as "RADOS user",
and meaning any individual or system actor such as an application). 

Mount helper can fill in the cluster FSID by reading the Ceph configuration file.
It is recommended to call the mount helper via mount(8) as per::

  mount -t ceph name@.fs_name=/ /mnt/mycephfs -o mon_addr=1.2.3.4

Note that the dot ``.`` still needs to be a part of the device string in this case.

The first argument is the device part of the mount command. It includes the
RADOS user for authentication, the file system name and a path within CephFS
that will be mounted at the mount point.

Monitor addresses can be passed using ``mon_addr`` mount option. Multiple Monitor
addresses can be passed by separating addresses with a slash ("/"). Only one
Monitor is needed to mount successfully; the client will learn about all Monitors
from any responsive Monitor. However, it is a good idea to specify more than one
in case the one happens to be down at the time of mount. Monitor addresses take
the form ip_address[:port]. If the port is not specified, the Ceph default of 6789
is assumed.

Port 6789 is the Monitors' messenger v1 port. Monitors listen for messenger v2
on port 3300, but the client assumes port 6789 for every ``ms_mode``. So when
you pass ``mon_addr`` with an ``ms_mode`` other than ``legacy``, for example
``secure`` for on-the-wire encryption, give port 3300 with each address, as in
``mon_addr=192.168.0.1:3300``.

If Monitor addresses are not specified, then **mount.ceph** will attempt to determine
Monitor addresses using local configuration files and/or DNS SRV records. In a similar
way, if authentication is enabled on Ceph cluster (which is done using CephX) and
options ``secret`` and ``secretfile`` are not specified in the command, the mount
helper will spawn a child process that will use the standard Ceph library routines
to find a keyring and fetch the secret from it (including the Monitor address and
FSID if those are not specified).
With the new device syntax and neither ``ms_mode`` nor ``mon_addr`` given,
**mount.ceph** uses the Monitors' messenger v2 addresses from the
configuration and ``ms_mode=prefer-crc``, and falls back to messenger v1 if
the configuration lists no messenger v2 addresses.

A sub-directory of the file system can be mounted by specifying the (absolute)
path to the sub-directory right after "=" in the device part of the mount command.

Mount helper application conventions dictate that the first two options are
device to be mounted and the mount point for that device. Options must be
passed only after these fixed arguments.


Options
=======

Basic
-----

:command:`conf`
    Path to a ceph.conf file. This is used to initialize the Ceph context
    for autodiscovery of Monitor addresses and auth secrets. The default is
    to use the standard search path for ceph.conf files.

:command:`mount_timeout`
    int (seconds), Default: 60

:command:`ms_mode=<legacy|crc|secure|prefer-crc|prefer-secure|secure-aes256|prefer-secure-aes256>`
    Set the connection mode that the client uses for transport. The available
    modes are:

    - ``legacy``: Use messenger v1 protocol to talk to the cluster.

    - ``crc``: Use messenger v2, without on-the-wire encryption.

    - ``secure``: Use messenger v2, with on-the-wire encryption.

    - ``prefer-crc``: ``crc`` mode, if denied agree to ``secure`` mode.

    - ``prefer-secure``: ``secure`` mode, if denied agree to ``crc`` mode.

    - ``secure-aes256``: Use messenger v2, with on-the-wire encryption
      using AES-256-GCM instead of AES-128-GCM.

    - ``prefer-secure-aes256``: ``secure-aes256`` mode, if denied agree to
      ``secure`` mode, and if that is denied too, to ``crc`` mode.

:command:`ms_pfs=<off|prefer|require>`
    Forward secrecy for ``secure`` and ``secure-aes256`` connections (an
    ephemeral key exchange per connection, see ``ms_pfs_groups``).
    ``prefer`` uses it if the daemon supports it, ``require`` fails
    secure connections without it.  Default is ``off``.

:command:`ms_pfs_groups=<group>[:<group>...]`
    The key exchange groups to offer for ``ms_pfs``: ``xwing`` (the
    post-quantum X25519 + ML-KEM-768 hybrid), ``mlkem1024`` (post-quantum
    ML-KEM-1024 alone), ``secp256r1mlkem768`` (the post-quantum P-256 +
    ML-KEM-768 hybrid), ``secp384r1mlkem1024`` (the post-quantum P-384 +
    ML-KEM-1024 hybrid) and ``x25519``.  The daemon
    picks one of them.  Has no effect if ``ms_pfs`` is ``off``.  Default
    is every group the kernel supports.

:command:`mon_addr`
    Monitor address of the cluster in the form of ip_address[:port].

:command:`fsid`
    Cluster FSID. This can be found using `ceph fsid` command.

:command:`secret`
    Secret key for use with CephX. This option is insecure because it exposes
    the secret on the command line. To avoid this, use the ``secretfile`` option.

:command:`secretfile`
    Path to file containing the secret key to use with CephX.

:command:`recover_session=<no|clean>`
    Set auto reconnect mode in the case where the client is blocklisted. The
    available modes are ``no`` and ``clean``. The default is ``no``.

    - ``no``: Never attempt to reconnect when client detects that it has been
      blocklisted. Blocklisted clients will not attempt to reconnect and
      their operations will fail too.

    - ``clean``: Client reconnects to the Ceph cluster automatically when it
      detects that it has been blocklisted. During reconnect, client drops
      dirty data/metadata, invalidates page caches and writable file handles.
      After reconnect, file locks become stale because the MDS loses track of
      them. If an inode contains any stale file locks, read/write on the inode
      is not allowed until applications release all stale file locks.

:command:`fs=<fs-name>`
    Specify the non-default file system to be mounted, when using the old syntax.

:command:`mds_namespace=<fs-name>`
    A synonym of "fs=" (deprecated).

Advanced
--------
:command:`cap_release_safety`
    int, Default: calculated

:command:`caps_wanted_delay_max`
    int, cap release delay, Default: 60

:command:`caps_wanted_delay_min`
    int, cap release delay, Default: 5

:command:`dirstat`
    enable reporting of file stats for a directory by running `cat dirname`. Note that these
    stats are updated lazily and thus may be outdated for a time after changes to the
    directory. Default: off

:command:`nodirstat`
    disable reporting of file stats for a directory by running  `cat dirname`.

:command:`ip`
    my ip

:command:`lazyio`
    Enable LazyIO for every regular file opened on this mount. The client
    then requests ``CEPH_CAP_FILE_LAZYIO`` from the MDS, which lets it cache
    reads and buffer writes in the page cache even while clients on other
    hosts have the file open for writing, at the cost of cache coherency.
    This is the kernel client's equivalent of the ``client_force_lazyio``
    option of ceph-fuse and libcephfs. A remount can change it, and the
    change applies to files opened afterward.

    **WARNING:** Use this option only if you understand its consequences
    and your application manages its own data consistency. Applications
    might read stale data, and overlapping writes from different clients
    can produce undefined results, including silent data corruption. This
    option is intended only for HPC and similar specialized workloads that
    tolerate relaxed consistency and coordinate their I/O themselves.

    Default: off. Available since Linux 7.4.

:command:`nolazyio`
    Disable LazyIO. This is the default.

:command:`noasyncreaddir`
    no dcache readdir

:command:`nocrc`
    no data crc on writes

:command:`noshare`
    Create a new client instance, instead of sharing an existing instance of
    a client mounting the same cluster.

:command:`osdkeepalive`
    int, Default: 5

:command:`osd_idle_ttl`
    int (seconds), Default: 60

:command:`rasize`
    int (bytes), max readahead. Default: 8388608 (8192*1024)

:command:`rbytes`
    Report the recursive size of the directory contents for st_size on
    directories. May confuse programs such as rsync.  Default: off

:command:`norbytes`
    Do not report the recursive size of the directory contents for
    st_size on directories.

:command:`readdir_max_bytes`
    int, Default: 524288 (512*1024)

:command:`readdir_max_entries`
    int, Default: 1024

:command:`rsize`
    int (bytes), max read size. Default: 16777216 (16*1024*1024)

:command:`snapdirname`
    string, set the name of the hidden snapdir. Default: .snap

:command:`write_congestion_kb`
    int (kb), max writeback in flight. Scales with available
    memory. Default: calculated from available memory

:command:`wsize`
    int (bytes), max write size. Default: 16777216 (16*1024*1024) (writeback
    uses smaller of wsize and stripe unit)

:command:`wsync`
    Execute all namespace operations synchronously. This ensures that the
    namespace operation will only complete after receiving a reply from
    the MDS. 

:command:`nowsync`
    Allow the client to do namespace operations asynchronously. When this
    option is enabled, a namespace operation may complete before the MDS
    replies, if it has sufficient capabilities to do so. This has been the
    default since kernel version 5.16.

:command:`crush_location=x`
    Specify the location of the client in terms of CRUSH hierarchy (since 5.8).
    This is a set of key-value pairs separated from each other by "|", with
    keys separated from values by ":".  Note that "|" may need to be quoted
    or escaped to avoid it being interpreted as a pipe by the shell. The key
    is the bucket type name (e.g. rack, datacenter or region with default
    bucket types) and the value is the bucket name. For example, to indicate
    that the client is local to rack "myrack", data center "mydc" and region
    "myregion"::

      crush_location=rack:myrack|datacenter:mydc|region:myregion

    Each key-value pair stands on its own: "myrack" doesn't need to reside in
    "mydc", which in turn doesn't need to reside in "myregion".  The location
    is not a path to the root of the hierarchy but rather a set of nodes that
    are matched independently.  "Multipath" locations are supported, so it is
    possible to indicate locality for multiple parallel hierarchies::

      crush_location=rack:myrack1|rack:myrack2|datacenter:mydc


:command:`read_from_replica=<no|balance|localize>`
    - ``no``: Disable replica reads, always pick the primary OSD (since 5.8, default).

    - ``balance``: When a replicated pool receives a read request, pick a random
      OSD from the PG's acting set to serve it (since 5.8).

      When an erasure-coded pool receives a read request, pick the shard that
      stores the data, giving a performance uplift over routing the request via
      the primary (requires Umbrella server and client; kernel client support is
      planned for a future release).

      This mode is safe for general use only since Octopus (i.e. after `ceph osd
      require-osd-release octopus`). Otherwise it should be limited to read-only
      workloads such as snapshots.

    - ``localize``: When a replicated pool receives a read request, pick the most
      local OSD to serve it (since 5.8). The locality metric is calculated against
      the location of the client given with ``crush_location``; a match with the
      lowest-valued bucket type wins.  For example, an OSD in a matching rack
      is closer than an OSD in a matching data center, which in turn is closer
      than an OSD in a matching region.

      This mode is safe for general use only since Octopus (i.e. after `ceph osd
      require-osd-release octopus`).  Otherwise it should be limited to read-only
      workloads such as snapshots.



Examples
========

Mount the full file system::

    mount -t ceph fs_user@.mycephfs2=/ /mnt/mycephfs

Mount only part of the namespace/file system::

    mount.ceph fs_user@.mycephfs2=/some/directory/in/cephfs /mnt/mycephfs

Pass the Monitor host's IP address, optionally::

    mount.ceph fs_user@.mycephfs2=/ /mnt/mycephfs -o mon_addr=192.168.0.1

Pass the port along with IP address if it is running on a non-standard port::

    mount.ceph fs_user@.mycephfs2=/ /mnt/mycephfs -o mon_addr=192.168.0.1:7000

Use messenger v2 with on-the-wire encryption, passing each Monitor's messenger
v2 port::

    mount.ceph fs_user@.mycephfs2=/ /mnt/mycephfs -o mon_addr=192.168.0.1:3300,ms_mode=secure

If there are multiple Monitors, pass each address separated by a "/"::

   mount.ceph fs_user@.mycephfs2=/ /mnt/mycephfs -o mon_addr=192.168.0.1/192.168.0.2/192.168.0.3

Pass secret key for CephX user optionally::

    mount.ceph fs_user@.mycephfs2=/ /mnt/mycephfs -o secret=AQATSKdNGBnwLhAAnNDKnH65FmVKpXZJVasUeQ==

Pass file containing secret key to avoid leaving secret key in shell's command
history::

    mount.ceph fs_user@.mycephfs2=/ /mnt/mycephfs -o secretfile=/etc/ceph/fs_username.secret

If authentication is disabled on Ceph cluster, omit the credential related option::

    mount.ceph fs_user@.mycephfs2=/ /mnt/mycephfs

To mount using the old syntax::

    mount -t ceph 192.168.0.1:/ /mnt/mycephfs

Availability
============

**mount.ceph** is part of Ceph, a massively scalable, open-source, distributed
storage system. Please refer to the Ceph documentation at https://docs.ceph.com
for more information.

Feature Availability
====================

The ``recover_session=`` option was added to mainline Linux kernels in v5.4.
``wsync`` and ``nowsync`` were added in v5.7.
``lazyio`` and ``nolazyio`` were added in v7.4.

See also
========

:doc:`ceph-fuse <ceph-fuse>`\(8),
:doc:`ceph <ceph>`\(8)
