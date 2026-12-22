.. _rbd-troubleshooting:

==============================
 Block Device Troubleshooting
==============================

.. meta::
   :description: Look up an RBD error or behavior by what you see, learn its cause, and fix it: mapping, access, images, snapshots, features, locks, migration, mirroring, and NVMe-oF.
   :ceph-page-type: reference

Find what you see in the table, then follow its link. Each entry quotes the
text as printed, gives the cause, then the fix. Where another page already
covers a symptom, the table links there.

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - What you see
     - Go to
   * - ``rbd device map`` fails with ``(6)``, ``(2)``, ``(22)``, or
       ``(110)``, or ``rbd device unmap`` fails
     - `Mapping and Unmapping an Image`_
   * - ``rbd: rbd-nbd failed with error``
     - `Mapping and Unmapping an Image`_
   * - ``rbd: error opening default pool 'rbd'``,
       ``rbd: error opening pool``, or ``application not enabled on pool``
     - "Troubleshooting" in :ref:`rados-rbd-cmds`
   * - ``rbd: couldn't connect to the cluster!``, a command that waits five
       minutes, ``(1) Operation not permitted``, a missing image, namespace,
       or snapshot, a QEMU ``error connecting`` message, or
       ``does your client key have mgr caps?``
     - `Reaching the Cluster, Pool, and Image`_
   * - ``rbd: create error:``, or ``rbd rm`` refuses to remove an image
     - `Creating, Resizing, and Removing Images`_
   * - ``is protected from removal``, or ``rbd snap`` or ``rbd clone``
       fails
     - "Troubleshooting" in :ref:`rbd-snapshot`, then
       `Snapshots and Clones`_
   * - ``rbd: failed to update image features: (22) Invalid argument``, or
       an older client gets ``(38) Function not implemented``
     - `Changing Image Features`_
   * - ``(30) Read-only file system``, ``client blocklisted``, or ``(108)``
     - `Sharing an Image Between Clients`_
   * - An ``rbd migration`` command fails
     - `Migrating an Image`_
   * - ``failed to load encryption`` or ``encryption format error``
     - `Encrypting an Image`_
   * - ``rbd mirror`` shows ``down+``, ``up+error``, a health other than
       ``OK``, or a schedule command fails
     - `Mirroring Images`_
   * - An ``NVMEOF_`` health check, or a ``ceph nvmeof`` or
       ``ceph nvme-gw`` command fails
     - `Running NVMe-oF Gateways`_
   * - An iSCSI gateway or initiator fails
     - :ref:`ceph-iscsi`, which is deprecated, the "Setup CHAP" step in
       :doc:`iscsi-initiator-esx`, and :doc:`iscsi-target-cli`
   * - A Windows host cannot map an image
     - :ref:`install-windows-troubleshooting`
   * - A persistent cache or a Nomad volume fails
     - "Troubleshooting" in :doc:`rbd-persistent-read-only-cache`,
       :doc:`rbd-persistent-write-log-cache`, or :doc:`rbd-nomad`
   * - ``HEALTH_WARN`` or ``HEALTH_ERR``
     - :ref:`health-checks` and :ref:`rados_troubleshooting`

Mapping and Unmapping an Image
==============================

"Troubleshooting a Failed Map" and "Unmapping a Block Device" in
:ref:`rbd-ko` cover a missing ``rbd`` module, a feature that can be disabled,
missing cluster features, and a busy device. A missing pool, namespace, or
image stops ``rbd device map`` before it calls the kernel, with the messages
in `Reaching the Cluster, Pool, and Image`_.

**The map fails with "(6) No such device or address" after "RBD image
feature set mismatch".** The kernel lacks a feature of the image. For a
feature that the message offers to disable, see "Image Features" in
:ref:`rbd-ko`. A host that only reads the image can keep ``journaling`` and
map with ``rbd device map --read-only rbd1701/image1701`` instead.
``dmesg | tail`` names the features, as in this line:
``rbd: image image1701: image uses unsupported features: 0x40``.
The value is a hexadecimal sum of the "Internal value" column of the image
features table in :ref:`rbd-config-ref`: ``0x40`` is journaling (64),
``0x200`` migrating (512), ``0x400`` non-primary (1024), and ``0x800``
dirty-cache (2048).

- The message names ``non-primary`` or ``dirty-cache``: the suggested
  ``rbd feature disable`` fails with ``cannot update immutable features``,
  because only Ceph changes these features. Map a non-primary image of
  snapshot-based mirroring with ``--read-only``. Do not promote or demote it
  just to map it: that changes which site is primary. For ``dirty-cache``,
  close the image on the host that holds the persistent write-log cache, or
  run ``rbd persistent-cache flush rbd1701/image1701`` there, then map again.
- The message ends with this text:
  ``immutable features are unsupported by the kernel: migrating.``
  The image is in a live migration, which the kernel cannot map for
  writing. Map it with ``rbd device map -t nbd rbd1701/image1701``, or
  finish the migration (see :doc:`rbd-live-migration`).

**The map fails with "(2) No such file or directory".**

- After ``rbd: failed to get mon address (possible ms_mode mismatch)``:
  ``rbd`` takes the :term:`Monitor <Ceph Monitor>` addresses from the
  client's own configuration (``mon_host``, ``-m``, or DNS SRV records),
  not from the cluster. From
  Tentacle the map uses msgr2 and keeps only v2 addresses, and a
  ``mon_host`` entry with port 6789 or a ``v1:`` prefix gives only a v1
  address. On a cluster host, run ``ceph config generate-minimal-conf``, and
  merge its ``mon_host`` into ``/etc/ceph/ceph.conf`` on the client.
  Replacing the file drops the client's other settings. If the Monitors have
  no v2 address, run ``ceph mon enable-msgr2``. Or map with
  ``-o ms_mode=legacy``, which also needs Linux 5.11 or later.
- After ``rbd: sysfs write failed`` with no ``modprobe`` lines above it, and
  ``rbd: snap rbd1701/image1701@snap1701 does not exist`` in
  ``dmesg | tail``: the snapshot does not exist, because ``rbd`` checks only
  the image. Run ``rbd snap ls rbd1701/image1701``, then map a snapshot that
  it lists.
- With ``modprobe`` lines above it: the kernel has no ``rbd`` module (see
  :ref:`rbd-ko`). Running ``modprobe rbd`` again does not help.

**The map fails at once with "(22) Invalid argument".**

- ``dmesg | tail`` shows ``rbd: Unknown parameter 'ms_mode'``: the client
  kernel is older than 5.11. From Tentacle every kernel map passes an
  ``ms_mode`` option, so ``-o ms_mode=legacy`` fails too. Upgrade the kernel
  (see :ref:`linux-kernel`), or map with
  ``rbd device map -t nbd rbd1701/image1701``. The same kernel line names
  any other ``-o`` option that is newer than the kernel.
- The output starts with one of these lines:

  - ``rbd: mapping succeeded but /dev/rbd0 is not accessible, is host /dev mounted?``
  - ``rbd: mapping succeeded but /dev/rbd1 (252:0) does not match expected 252:16``

  The map ran in a container whose ``/dev`` is not the host's. The image
  stays mapped in the host kernel, and each retry maps it again. Do not
  write through a stale ``/dev/rbdN`` node: it can point to another image's
  device. On the host, or in a container that has the host's ``/dev``, run
  ``rbd device list`` and ``rbd device unmap /dev/rbd0`` for each leftover
  device before you map again.

**The map hangs about 60 seconds, then fails with "(110) Connection timed
out".** The kernel opened no session with the Monitors in time. Read
``dmesg | tail``:

- ``libceph: RADOS feature set mismatch``: see "Cluster Features" in
  :ref:`rbd-ko`. A map with ``-o ms_mode=legacy`` logs the same cause as
  ``libceph: mon0 (1)192.168.1.1:6789 feature set mismatch, my 2f018fb87aa4aafe < server's 2f018fb8faa4aafe, missing 80000000``.
- ``libceph: mon0 (2)192.168.1.1:3300 socket closed (con state V2_BANNER_PREFIX)``:
  ``mon_host`` lists bare IP or v2 addresses, but the Monitor hosts refuse
  connections on port 3300. Run
  ``ceph mon enable-msgr2``, or map with ``-o ms_mode=legacy``.
- ``rbd: rbd1: failed to acquire lock: -110``: see
  `Sharing an Image Between Clients`_.

**The map prints "rbd: warning: image already mapped as /dev/rbd0".**
``rbd`` warns, then maps the image a second time and prints the new device,
such as ``/dev/rbd1``. Keep using ``/dev/rbd0``, and unmap the new device by
its path:

.. warning:: Mounting one file system through both devices, or writing to
   both, can corrupt a file system that is not built for shared access.
   Unmapping by image name removes only the first match, which might be the
   device in use.

.. prompt:: bash #

   rbd device unmap /dev/rbd1

**The unmap fails with "(22) Invalid argument" or "(16) Device or resource
busy".**
``rbd: rbd1701/image1701: not a mapped image or snapshot``, then
``rbd: unmap failed: (22) Invalid argument``, means that
this host has no mapping of that name: the name is wrong, or the image is
mapped on another host. Run ``rbd device list`` and unmap the device that it
shows. For ``rbd: unmap failed: (16) Device or resource busy``, see
"Unmapping a Block Device" in :ref:`rbd-ko`. If the device cannot be closed,
force the unmap as a last resort:

.. warning:: With ``-o force``, every new I/O to the device fails. A file
   system still mounted on it loses the data not yet written, and reports
   I/O errors.

.. prompt:: bash #

   rbd device unmap -o force /dev/rbd0

**A map with "-t nbd" fails with "rbd-nbd failed with error".** The last
line, ``rbd: rbd-nbd failed with error: /usr/bin/rbd-nbd: exit status: 1``,
says only that ``rbd-nbd`` failed. The line above it gives the
reason:

- ``rbd-nbd: failed to find unused device``, after
  ``rbd-nbd: Netlink interface not supported. Using ioctl interface.``: the
  ``nbd`` module could not be loaded, or a kernel without nbd netlink has
  every device in use. ``rbd-nbd`` runs ``modprobe nbd`` itself, so an error
  from ``modprobe`` above these lines gives the reason the module did not
  load. Fix that cause and check ``rbd device list -t nbd``, then map again.
  A missing module does not print
  ``rbd-nbd: failed to load nbd kernel module:``.
- ``rbd-nbd: netlink connect failed: Object busy`` (on the ioctl interface,
  ``rbd-nbd: the device /dev/nbd1 is busy``): the device given with
  ``-o device=`` is in use. Leave the option out, and the kernel picks a
  free device.
- ``rbd-nbd: netlink connect failed: Operation not permitted``: run the map
  as ``root``.
- ``/usr/bin/rbd-nbd: exec failed: (2) No such file or directory``: the
  ``rbd-nbd`` package is not installed. Install it, then map again.
- ``rbd-nbd: failed to acquire exclusive lock:`` or
  ``rbd-nbd: failed to load encryption:``: see
  `Sharing an Image Between Clients`_ or `Encrypting an Image`_.

Reaching the Cluster, Pool, and Image
=====================================

For a pool that does not exist, the default pool ``rbd``, and a pool not
initialized for :term:`RBD`, see "Troubleshooting" in
:ref:`rados-rbd-cmds`. For the same connection failures of the ``ceph``
command, see "Troubleshooting" in :ref:`cephadm-client-setup`.

**Any command fails with "rbd: couldn't connect to the cluster!".** ``rbd``
prints no reason. The line above it gives one:

- ``monclient(hunting): authenticate timed out after 300``, after five
  minutes: no Monitor answered. Check the ``mon_host`` line of
  ``/etc/ceph/ceph.conf``, and that the client reaches those addresses on
  ports 3300 and 6789. ``ceph --id user1701 -s`` shows the reason.
- ``monclient: authenticate NOTE: no keyring found; disabled cephx authentication``:
  the :term:`keyring <Keyring>` or key file cannot be read, or ``--id`` is
  wrong. ``rbd device map`` fails the same way. Run as ``root``, or name the
  user and the keyring, as in
  ``rbd --id user1701 --keyring /root/user1701.keyring ls rbd1701``.
- ``monclient: get_monmap_and_config cannot identify monitors to contact``:
  the client has no ``/etc/ceph/ceph.conf``, or it has no ``mon_host``. Copy
  a minimal configuration file to the client, as in
  :ref:`cephadm-client-setup`.
- ``handle_auth_bad_method`` in the line above it: the Monitors rejected
  the key, or the user has no Monitor caps. On an admin host, compare
  ``ceph auth get client.user1701`` with the keyring on the client.

**"(1) Operation not permitted" from "rbd ls", "rbd info", or "rbd
create".** The output is one of these lines:

- ``rbd: listing images failed: (1) Operation not permitted``
- ``rbd: error opening image image1701: (1) Operation not permitted``
- ``rbd: create error: (1) Operation not permitted``

The :term:`OSD <Ceph OSD>` caps of the user do not cover the pool. If
``rbd info`` works, only
commands that write fail, and the one log line before the error is
``failed to open image: (1) Operation not permitted``, the user has
``profile rbd-read-only`` for the pool: run the command as a user with
``profile rbd``. Otherwise read the user's caps, then set them again with
the pool:

.. warning:: ``ceph auth caps`` replaces every cap of the user. A cap left
   out of the command is removed, which cuts off every client that uses this
   key. Repeat every cap that ``ceph auth get`` shows. Giving write access to
   a user meant to be read-only changes what that user can do.

.. prompt:: bash #

   ceph auth get client.user1701
   ceph auth caps client.user1701 mon 'profile rbd' \
     osd 'profile rbd pool=rbd1701' mgr 'profile rbd pool=rbd1701'

**"does your client key have mgr caps?" from a schedule or "rbd perf"
command.** The output is, for example:

``rbd: rbd mirror snapshot schedule add failed: (13) Permission denied: access denied: does your client key have mgr caps? See http://docs.ceph.com/en/latest/mgr/administrator/#client-authentication``

``rbd perf image iostat`` and ``iotop`` print ``rbd: mgr command failed:``
in place of the first words. The ``rbd_support`` Manager module answers these
commands only for keys whose mgr caps allow them, such as
``mgr 'profile rbd'``. The users created in :doc:`libvirt` and
:doc:`rbd-cloudstack` have no mgr caps. Add the cap with the commands, and
the warning, of the previous entry.

**"(2) No such file or directory" for an image, a namespace, or a
snapshot.**

- ``rbd: error opening image image1701: (2) No such file or directory``: the
  pool or namespace has no image of that name. For ``rbd device map`` this
  is the whole output. Run ``rbd ls rbd1701`` and ``rbd trash ls rbd1701``.
  ``rbd trash restore rbd1701/2bf4474b0dc51`` brings an image back by the ID
  that the trash lists. ``rbd rm`` of a missing image prints
  ``rbd: delete error: (2) No such file or directory``.
- ``rbd: namespace 'ns1701' does not exist.``: run
  ``rbd namespace ls rbd1701`` and use a namespace that it lists, or create
  one with ``rbd namespace create rbd1701/ns1701``.
- ``error setting snapshot context: (2) No such file or directory``, from
  ``rbd info``, ``rbd export``, or another command given
  ``image1701@snap1701``: run ``rbd snap ls rbd1701/image1701``.

**QEMU or qemu-img cannot open an image.**

- ``error connecting: Permission denied``: authentication failed. Check
  ``id=`` (without ``client.``), the keyring, and ``mon_host``, and test the
  user with ``ceph --id user1701 -s`` on the QEMU host.
  ``error connecting: Connection timed out`` comes after 300 seconds when no
  Monitor answers, and ``error connecting: No such file or directory`` when
  no Monitor address is configured.
- ``error reading conf file /etc/ceph/ceph.conf: No such file or directory``:
  the file named with ``conf=`` is missing, or the QEMU user cannot read it.
- ``error opening pool rbd1701: No such file or directory`` or
  ``error reading header from image1701: No such file or directory``:
  correct the pool or the image in the drive spec. ``ceph osd pool ls`` and
  ``rbd ls rbd1701`` list them. Ending in ``Operation not permitted``, it
  means OSD caps, as above.

Creating, Resizing, and Removing Images
=======================================

"Troubleshooting" in :ref:`rados-rbd-cmds` covers a pool that another
application uses, a shrink without ``--allow-shrink``, an image in a group,
and a deferment time that has not passed. A size without a unit is in MiB,
so ``--size 20`` asks for 20 MiB and is refused as a shrink: give the unit,
as in ``rbd resize --size 20G rbd1701/image1701``.

**"rbd: create error: (22) Invalid argument" with an erasure-coded data
pool.** The log lines above it include
``pool missing required overwrite support``.
``rbd pool init`` on such a pool prints
``rbd: error registered application: (22) Invalid argument``. Keep the
erasure-coded pool as a data pool only, allow overwrites on it (see
:ref:`rados_ops_erasure_coding_overwrites`), and create the image in a
replicated pool:

.. warning:: Overwrites cannot be disabled once enabled, and they need
   BlueStore OSDs.

.. prompt:: bash #

   ceph osd pool set ecpool1701 allow_ec_overwrites true
   rbd create --size 1024 --data-pool ecpool1701 rbd1701/image1701

**"rbd: create error: (2) No such file or directory" after "data pool
ecpool1701 does not exist".** For an image in a namespace, the output ends
with this misleading line instead:

``rbd: namespace not found - it must be created with 'rbd namespace create' before creating an image.``

Check the name with ``ceph osd pool ls``, or unset a wrong
``rbd_default_data_pool``.

**"rbd: create error: (22) Invalid argument" after "pool not configured for
self-managed RBD snapshot support".** The pool has had a pool snapshot
(``ceph osd pool mksnap``), which marks it for good, so it cannot hold RBD
images. ``rbd pool init`` on it prints the same ``registered application``
error and exits 0. Create the images in another pool (see
:ref:`rbd-create-pool`). Do not delete the old pool to fix it: its pool
snapshots and data would go.

**"rbd rm" says that the image has snapshots, and "rbd snap purge" does not
help.** The output is:

``rbd: image has snapshots - these must be deleted with 'rbd snap purge' before the image can be removed.``

Run ``rbd snap ls --all rbd1701/image1701``:

- ``PROTECTED`` is ``yes``: ``rbd snap purge`` skips protected snapshots and
  still exits 0. Unprotect each one first. If that fails, see
  "Troubleshooting" in :ref:`rbd-snapshot`.
- ``group`` in the ``NAMESPACE`` column: a group snapshot took them, and
  purge removes only user snapshots. Removing the image from the group
  leaves them. ``rbd group snap ls rbd1701/group1701`` lists them.
- ``trash`` in the ``NAMESPACE`` column: snapshots deleted while format 2
  clones used them. ``rbd rm`` then prints this line instead, and
  ``rbd trash rm`` prints the line above:
  ``rbd: image has snapshots with linked clones - these must be deleted or flattened before the image can be removed.``
  Find the clones with ``rbd children --all rbd1701/image1701``, and flatten
  each one with ``rbd flatten rbd1701/clone1701``, which uses more capacity.
  To keep the clones instead, run
  ``rbd config pool set rbd1701 rbd_move_parent_to_trash_on_remove true``
  before ``rbd rm``: the image then waits in the trash until its last clone
  is gone, and so do parents removed later in that pool.

.. warning:: ``rbd snap purge`` deletes every unprotected snapshot of the
   image, ``rbd group snap rm`` deletes the group snapshot for every image in
   the group, and ``rbd rm`` deletes the image. None can be undone.

.. prompt:: bash #

   rbd snap unprotect rbd1701/image1701@snap1701
   rbd group snap rm rbd1701/group1701@groupsnap1701
   rbd snap purge rbd1701/image1701
   rbd rm rbd1701/image1701

For an image in the trash, give ``--pool rbd1701 --image-id 2bf4474b0dc51``
in place of the image name and run ``rbd trash rm rbd1701/2bf4474b0dc51``
in place of ``rbd rm``, or first run
``rbd trash restore rbd1701/2bf4474b0dc51``.

**"rbd: error: image still has watchers" after the client is gone.** Run
``rbd status rbd1701/image1701``. Its ``Watchers:`` lines name each client,
as in this example:
``watcher=192.168.1.17:0/3710147553 client.4567 cookie=18446462598732840961``.
On that host, unmap the image or stop the virtual machine or process. After a
crash, wait 30 seconds. If the log line above the error reads
``image in migration state - not removing``, no client has the image open: a
live migration is unfinished (see :doc:`rbd-live-migration`). Only if the
host is hung and will not come back, blocklist the client:

.. warning:: Removing an image that a live client still uses destroys its
   data. ``ceph osd blocklist add`` cuts the client off from the whole
   cluster for an hour by default: its I/O fails, and writes in its cache
   are lost.

.. prompt:: bash #

   ceph osd blocklist add 192.168.1.17:0/3710147553
   rbd rm rbd1701/image1701

Snapshots and Clones
====================

"Troubleshooting" in :ref:`rbd-snapshot` covers a protected snapshot,
``rbd snap unprotect`` and ``rbd snap purge`` refusals, and a clone of an
unprotected snapshot. For a deleted snapshot that still uses capacity, see
the clone format table in :ref:`rbd-snapshot-layering`.

**"rbd: clone v2 required for cross-namespace clones."** Only format 2
clones cross namespaces. Run
``rbd config pool set rbd1701 rbd_default_clone_format 2`` for the pool of
the new clone, then clone again. For the clients that format 2 clones need,
see the clone format table in :ref:`rbd-snapshot-layering`.

**"rbd: clone error: (38) Function not implemented".** The log line above it
reads ``validate_parent: parent image must support layering``. Layering
cannot be enabled later. Migrate the parent in place, as in the
``cannot update immutable features`` entry of `Changing Image Features`_.
If the log line reads ``cloning image must support layering`` instead, add
``layering`` to the ``--image-feature`` list of ``rbd clone``.

Changing Image Features
=======================

A refused ``rbd feature enable`` or ``rbd feature disable`` ends with
``rbd: failed to update image features: (22) Invalid argument``. The log
line above it gives the cause. While a librbd client, such as a running
virtual machine, holds the exclusive lock, the ``cannot disable`` lines go to
that client's log instead. For the features, see :ref:`rbd-config-ref`.

**"cannot enable object-map" or "cannot enable journaling".** The log line is
``cannot enable object-map. exclusive-lock must be enabled before enabling object-map.``,
or the same for ``journaling``. ``fast-diff`` always comes with
``object-map``. Enable ``exclusive-lock`` first, then the feature. Rebuild
a new object map, which starts flagged invalid.

.. warning:: With ``exclusive-lock``, clients that write at the same time
   take turns: do not enable it on an image that several clients write to at
   once (see :ref:`rbd-exclusive-locks`). In a pool whose mirror mode is
   ``pool``, enabling ``journaling`` also starts mirroring the image to the
   peer, and the journal uses extra OSD capacity.

.. prompt:: bash #

   rbd feature enable rbd1701/image1701 exclusive-lock
   rbd feature enable rbd1701/image1701 object-map
   rbd object-map rebuild rbd1701/image1701

For journaling, the second command is
``rbd feature enable rbd1701/image1701 journaling``, with no rebuild.

**"cannot disable exclusive-lock".** The log line is
``cannot disable exclusive-lock. object-map or journaling must be disabled before disabling exclusive-lock.``
Disable ``object-map`` first, which takes ``fast-diff`` with it. For
journaling, see the next entry.

.. warning:: Without ``exclusive-lock``, nothing stops two writers from
   corrupting a file system on the image.

.. prompt:: bash #

   rbd feature disable rbd1701/image1701 object-map
   rbd feature disable rbd1701/image1701 exclusive-lock

**"cannot disable journaling".** The log line is
``cannot disable journaling: journal-based mirroring enabled and mirror pool mode set to image``.
Disable mirroring of the image on the cluster that holds the primary image,
which disables journaling with it.

.. warning:: The peer's ``rbd-mirror`` daemon then moves its non-primary copy
   to the trash, and deletes it after ``rbd_mirroring_delete_delay``
   seconds, 0 by default. See "Disable Image Mirroring" in
   :ref:`rbd-mirroring`.

.. prompt:: bash #

   rbd mirror image disable rbd1701/image1701

To keep mirroring without a journal, then run
``rbd mirror image enable rbd1701/image1701 snapshot``, which copies the
whole image to the peer again.

**"cannot update immutable features".** Only ``exclusive-lock``,
``object-map``, ``fast-diff``, and ``journaling`` can be turned on and off,
and ``deep-flatten`` only off. ``layering``, ``striping``, and ``data-pool``
are set when the image is created. To change them, stop every client of the
image, then migrate it in place:

.. warning:: The prepare step does not detect every read-only client: stop
   read-only clients too. The commit removes the source image. For an image
   with journal-based mirroring, the prepare step disables mirroring: the
   peer's ``rbd-mirror`` daemon moves its copy to the trash and deletes it
   after ``rbd_mirroring_delete_delay`` seconds, 0 by default.

.. prompt:: bash #

   rbd migration prepare \
     --image-feature layering,exclusive-lock,object-map,fast-diff,deep-flatten \
     rbd1701/image1701 rbd1701/image1701
   rbd migration execute rbd1701/image1701
   rbd migration commit rbd1701/image1701

**An older client cannot open an image: "(38) Function not implemented".**
The log line ``Image uses unsupported features: 2048`` comes before
``rbd: error opening image image1701: (38) Function not implemented``. The
number is the decimal sum of the features that the client's librbd does not
know: 2048 is dirty-cache, 1024 non-primary. Upgrade ``librbd1``, with
``ceph-common``, on that client to the cluster's release. For 2048 alone,
close the image on the host that holds its persistent write-log cache, or run
``rbd persistent-cache flush rbd1701/image1701`` there.

Sharing an Image Between Clients
================================

How the lock passes between clients, and blocklisting, are explained in
:ref:`rbd-exclusive-locks`.

**Writes, or a map, fail with "(30) Read-only file system".** A client holds
the exclusive lock in exclusive mode (mapped with ``--exclusive``, for
example) and refuses to release it. Other clients log
``failed to acquire exclusive lock: (30) Read-only file system``, and
``rbd-nbd`` mapped with ``--exclusive`` prints the same with ``rbd-nbd:``
in front. A kernel map fails even without ``--exclusive``, with
``rbd: map failed: (30) Read-only file system`` and the kernel log line
``rbd: rbd1: peer will not release lock``. Find the holder with
``rbd lock ls rbd1701/image1701`` and ``rbd status rbd1701/image1701``. On
that host, stop the application or unmap the image, then map again. Do not
break the lock with ``rbd lock rm``: it blocklists the holder, whose writes
then fail. Writes also fail this way on a non-primary mirror copy, where
``rbd info rbd1701/image1701`` shows ``mirroring primary: false``. In
snapshot mode no lock line comes first. In journal mode the lock line comes
first, and the holder is the ``rbd-mirror`` daemon: do not stop it. Write to
the primary image instead.

**"failed to acquire lock: -110" or "failed to acquire exclusive lock: (22)
Invalid argument".** The kernel log line
``rbd: rbd1: failed to acquire lock: -110``, with
``rbd: map failed: (110) Connection timed out``, appears only when the map
gave ``-o lock_timeout`` and the lock did not come in time. Find the holder
the same way. The line
``rbd-nbd: failed to acquire exclusive lock: (22) Invalid argument``,
after ``exclusive-lock feature is not enabled``, needs ``exclusive-lock``:
see `Changing Image Features`_.

**A client logs "client blocklisted", or its I/O fails with "(108)".** The
log shows ``handle_rewatch: client blocklisted`` and
``send_acquire_lock: watcher not registered - client blocklisted``, and I/O
fails with ``(108) Cannot send after transport endpoint shutdown``. Another
client broke this client's lock and blocklisted it, for an hour by default.
First check with ``rbd status rbd1701/image1701`` that the client that broke
the lock no longer uses the image: two hosts that mount one file system that
is not built for shared access corrupt it. Then restart the client (virtual
machine, ``rbd-nbd`` process, or application) so that it connects as a new
instance. ``ceph osd blocklist ls`` lists the
entries. Do not remove the entry with ``ceph osd blocklist rm`` while the old
client might still run: it would write beside the new lock holder and
corrupt the image.

A kernel mapping logs ``rbd: rbd0: failed to reregister watch: -108``. Every
mapping on the host that shares the blocklisted client is cut off too, and a
new map that shares it fails until all of them are unmapped or the entry
expires. Unmap them all and map again, or map with ``-o noshare`` to get a
new client instance:

.. warning:: With ``-o force``, anything still using the device gets I/O
   errors. Unmount the file system first where you can. Before you map again,
   check that the client that broke the lock no longer uses the image, as
   above: the new mapping takes the lock from it.

.. prompt:: bash #

   rbd device unmap -o force /dev/rbd0
   rbd device map rbd1701/image1701

**The lock of a dead client is not taken over: "failed to blocklist lock
owner: (13) Permission denied".** The kernel logs
``rbd: rbd1: failed to blocklist client4567: -13`` instead. The user's
Monitor caps lack ``profile rbd``, which allows the blocklist, so the lock
is not broken and writes fail. Set ``mon 'profile rbd'`` with the commands,
and the warning, of the
"(1) Operation not permitted" entry in
`Reaching the Cluster, Pool, and Image`_.

Migrating an Image
==================

The steps are in :doc:`rbd-live-migration`, whose "Abort Migration" section
covers an abort that a client blocks.

**"rbd: preparing migration failed: (16) Device or resource busy".**

- After ``prepare: image has watchers - not migrating``: a client has the
  source image open for writing, or mapped. Stop each client that
  ``rbd status rbd1701/image1701`` lists (shut down the virtual machine, or
  unmap the image on its host), then run
  ``rbd migration prepare rbd1701/image1701 rbd1702/image1701`` again. Do
  not blocklist a watcher to get past the check: that cuts off a live
  client.
- After
  ``list_src_snaps: image has non-user type snapshots that are not supported by migration``:
  the image has mirror or group snapshots, which
  ``rbd snap ls --all rbd1701/image1701`` lists. Removing mirror snapshots
  means disabling mirroring of the image, and removing group snapshots loses
  them.
- After
  ``list_src_snaps: image has snapshots with linked clones that must be deleted or flattened before the image can be migrated``:
  the image has deleted snapshots that clones still use. Flatten the clones,
  as in the ``trash`` entry of `Creating, Resizing, and Removing Images`_.

**A later migration step fails.**

- ``current migration state is 'prepared' (should be 'executed')``, then
  ``rbd: committing migration failed: (22) Invalid argument``: run
  ``rbd migration execute rbd1702/image1701``, then the commit.
- ``failed retrieving migration header: (22) Invalid argument``, from any
  step: the image is not being migrated, because the name is wrong or the
  migration was committed or aborted. ``rbd status rbd1702/image1701`` shows
  a ``Migration:`` block only during a migration.
- ``rbd: the image has a descendant:``, then the clone on a line of its
  own (such as ``rbd1701/clone1701``), ending with this line, from the
  commit:
  ``Ensure no descendant images are opened read-only and run again with force flag.``
  ``rbd status`` does not list read-only clients, so check the clients
  themselves, such as virtual machines that attach the clone read-only.
  When none of them has the clone open, commit with ``--force``:

  .. warning:: With ``--force``, a clone still open read-only keeps reading
     through its old parent link. The commit removes the source image.

  .. prompt:: bash #

     rbd migration commit --force rbd1702/image1701

Encrypting an Image
===================

"Troubleshooting" in :ref:`rbd-encryption` covers journaling, an image too
small, a passphrase file that cannot be read, a map without ``-t nbd``, and a
failed encryption load. For a failed load, the error number gives the cause:

- ``rbd-nbd: failed to load encryption: (1) Operation not permitted``, or
  ``rbd: encryption load failed: (1) Operation not permitted`` from
  ``rbd resize`` or ``rbd flatten``: the passphrase does not unlock the
  image.
- ``rbd-nbd: failed to load encryption: (22) Invalid argument``: if the log
  line above it reads
  ``handle_load: got 2 encryption specs to load, but image has 0 ancestors``,
  more passphrase files were given than the image and its parents have
  levels. Check the parent line of ``rbd info rbd1701/clone1701``, and give
  one file for each formatted image, in order. With no other log line that
  names a cause, the image has no LUKS header. Format only an image that you
  know was never formatted and holds no data.
- ``(95) Operation not supported``: journaling, or imported LUKS data with
  another cipher or mode, as that section says.

``rbd-nbd: failed to load nbd kernel module: (1) Operation not permitted``
means that ``modprobe`` could not be run, or was killed by a signal; the line
above it gives the reason. For a missing module, see the ``-t nbd`` entry in
`Mapping and Unmapping an Image`_.

Mirroring Images
================

"Troubleshooting" in :ref:`rbd-mirroring` covers ``daemon health``
``UNKNOWN`` and ``ERROR``, ``image health``, a ``down+`` state, split-brain
after a forced promotion, ``remote image is not primary``, the enable
errors, and refused promotions and resyncs. It does not cover these
descriptions from ``rbd mirror image status`` or ``rbd mirror pool status``:

- ``state: down+unknown`` with ``description: status not found``: no
  ``rbd-mirror`` daemon of that site reports the image. That is expected on
  a cluster that only sends images. On a cluster that receives images,
  deploy the daemon with
  ``ceph orch apply rbd-mirror --placement="host1701 host1702"``, then check
  with ``rbd mirror pool status rbd1701 --verbose``.
- ``daemon health: WARNING``: a daemon is not reporting status, no daemon
  leads the pool, or a daemon cannot find the pool on the peer cluster. Read
  the callouts of each daemon with
  ``rbd mirror pool status rbd1701 --verbose``. For
  ``unable to access remote pool``, create a pool with the same name on the
  peer cluster.
- ``split-brain detected``, with
  ``local and remote mirror image using different mirroring modes`` in the
  daemon log: one copy uses journal mode and the other snapshot mode. A
  resync does not clear this.
- ``error bootstrapping replay``: the reason is only in the daemon log. Find
  the daemon with ``ceph orch ps --daemon-type rbd-mirror``, then run
  ``cephadm logs --name {daemon-name}`` on its host. For package installs,
  read the log of the ``ceph-rbd-mirror@`` unit. If the log names no error
  for the image, raise the debug level of the ``rbd_mirror`` subsystem to 10.
- ``image in transient state, try again``: mirroring of the local copy is
  being disabled. Wait, then check again with
  ``rbd mirror pool status rbd1701 --verbose``.
- ``remote image no longer exists``: the primary was removed, or its
  mirroring disabled, so the daemon moves this copy to the trash and deletes
  it after ``rbd_mirroring_delete_delay`` seconds, 0 by default. To keep
  copies, raise the delay on the cluster that holds them before you remove
  a primary, as in
  ``ceph config set client rbd_mirroring_delete_delay 86400``, and restore
  the copy from the trash in time.
- ``local image linked to unknown peer``: the copy was last synced from a
  primary with another mirror UUID, for example after mirroring was disabled
  and enabled again on the peer pool. Resync it from the current primary, on
  the cluster that holds this copy (``site-a`` here):

  .. warning:: A resync discards the local copy and copies the image again
     from the primary. Writes that only the local copy has are lost.

  .. prompt:: bash #

     rbd --cluster site-a mirror image resync rbd1701/image1701

**"mirroring is not enabled for the parent" from "rbd mirror image
enable".** The image is a clone of an image that is not mirrored. Enable
mirroring of the parent first, which replicates it to the peer, as in
``rbd mirror image enable rbd1701/parent1701 snapshot``. Or flatten the clone
with ``rbd flatten rbd1701/image1701``, which copies all parent data into it,
uses that much more space, and cannot be undone.

**"rbd: mirroring disabled on image 'image1701'".** In Umbrella and later,
the status, promote, demote, and resync commands print it for an image that
is not mirrored. Tentacle prints ``rbd: mirroring not enabled on the image``.
``rbd: mirroring not enabled on the pool`` means the same for the pool, often
because of a wrong ``--cluster`` or pool name. Enable mirroring with
``rbd mirror pool enable rbd1701 image`` and
``rbd mirror image enable rbd1701/image1701 snapshot``.

**A mirror snapshot schedule command fails, or runs too often.**

- ``does your client key have mgr caps?``: see
  `Reaching the Cluster, Pool, and Image`_.
- ``rbd: rbd mirror snapshot schedule add failed: (22) Invalid argument: Invalid interval (1w)``:
  Tentacle and Umbrella accept only ``d``, ``h``, and ``m``. Give a week as
  ``rbd mirror snapshot schedule add --pool rbd1701 7d``.
- ``rbd mirror snapshot schedule ls`` shows ``every 24m``: a number without a
  unit means minutes. Run
  ``rbd mirror snapshot schedule remove --pool rbd1701 24``, then
  ``rbd mirror snapshot schedule add --pool rbd1701 24h``.
- ``image image1701 is not in snapshot mirror mode``: schedules apply only
  to snapshot-based mirroring, and ``rbd info rbd1701/image1701`` shows the
  mode. ``rbd1701 is not an RBD pool``: run ``rbd pool init rbd1701``.
  ``rbd_support module is not ready, try again``: run the command again.

Running NVMe-oF Gateways
========================

From Tentacle, the Monitors raise three health checks for NVMe-oF gateways,
described under "NVMeoF Gateway" in :ref:`health-checks`.
``ceph health detail`` names the group or the gateway. In the commands
below, ``NVME-OF_POOL_NAME``, ``NVME_OF_GROUP_NAME``, and ``SUBSYSTEM_NQN``
stand for the pool, the gateway group, and the NQN of the subsystem.

**NVMEOF_SINGLE_GATEWAY.** The summary is
``1 group(s) have only 1 nvmeof gateway; HA is not possible with single gateway.``
No other gateway can take over when this one fails. Export the service spec,
add a second host to the placement of the group's service in
``nvmeof.yaml``, and apply it. No data is lost. For a second path, the new
gateway needs a listener: unless the subsystem has a network mask, add one as
in :doc:`nvmeof-target-configure`. Then connect the hosts to the new gateway.

.. warning:: In Tentacle and Umbrella, do not run ``ceph orch apply nvmeof``
   with ``--group`` and ``--placement`` instead. It replaces the stored spec
   with one built from the command line, so settings given only in the YAML
   file, such as mTLS or a non-default port, go back to their defaults.

.. prompt:: bash #

   ceph orch ls nvmeof --export > nvmeof.yaml
   ceph orch apply -i nvmeof.yaml

**NVMEOF_GATEWAY_DOWN.** The summary is
``1 gateway(s) are in unavailable state; gateway might be down, try to redeploy.``
The detail line names the gateway, as in
``NVMeoF Gateway 'client.nvmeof.nvmeof.group1.host01.abcdef' is unavailable.``
The Monitors got no beacon from it in time, or it reported itself
unavailable, so they failed its ANA groups over. The cephadm daemon name is
the gateway ID without ``client.``. Read its log on its host, then restart
it.

.. warning:: Act only on the daemon that the detail line names: restarting or
   redeploying a gateway that is still ``AVAILABLE`` fails over its ANA
   groups. Never run ``ceph nvme-gw delete`` or ``ceph nvme-gw create`` by
   hand.

.. prompt:: bash #

   ceph orch ps --daemon_type nvmeof
   cephadm logs --name nvmeof.nvmeof.group1.host01.abcdef
   ceph orch daemon restart nvmeof.nvmeof.group1.host01.abcdef

If the restart does not help, redeploy it with
``ceph orch daemon redeploy nvmeof.nvmeof.group1.host01.abcdef``.

**NVMEOF_GATEWAY_DELETING.** The summary is
``1 gateway(s) are in deleting state; namespaces are automatically balanced across remaining gateways, this should take a few minutes.``
It appears only after a gateway has been deleting for more than 15 minutes,
so the move is late. The gateway goes once its load balancing group has no
namespaces left. Check that the other gateways of the group are
``AVAILABLE``, and which namespaces remain. Do not run
``ceph nvme-gw delete`` or ``create`` by hand: delete fails over at once, and
create brings the gateway back.

.. prompt:: bash #

   ceph nvme-gw show NVME-OF_POOL_NAME NVME_OF_GROUP_NAME
   ceph nvmeof namespace list --nqn SUBSYSTEM_NQN --gw-group NVME_OF_GROUP_NAME

**A "ceph nvmeof" command fails with "Gateway group does not exist".** The
output is ``Error EINVAL: Gateway group does not exist`` (Tentacle 20.2.0
spells it ``does not exists``). The group name is wrong, or none of the
group's daemons is running: ``ceph orch ls nvmeof`` and
``ceph orch ps --daemon_type nvmeof`` tell the two apart. Then run the
command with the exact name, as in
``ceph nvmeof subsystem list --gw-group NVME_OF_GROUP_NAME``. With more than
one group, a command without ``--gw-group`` prints this line instead:
``Error EINVAL: Multiple NVMe-oF gateway groups are configured. Please specify the 'gw_group' parameter in the request.``

**A location or disaster command is refused.** From Tentacle 20.2.2, the
commands in :ref:`nvmeof-monitor-commands` can reply:

- ``Error EEXIST: The location is already set``: nothing changed.
- ``Error EEXIST: command already set please wait until completed``: the
  location is already in disaster state, or its failback has started. Wait,
  and do not repeat the command.
- ``Error EINVAL: command cannot be executed``: for ``disaster-set``, a
  gateway in the location is still available, or no gateway in that pool and
  group has the location. For ``disaster-clear``, the location is not in
  disaster state. Check the pool, group, and location with
  ``ceph nvme-gw show NVME-OF_POOL_NAME NVME_OF_GROUP_NAME``. Do not stop
  gateways to make ``disaster-set`` pass.
- ``Error ENOTSUP: command not supported``, or a bare
  ``Error EINVAL: (22) Invalid argument`` from ``set-location``: some
  Monitors run a release before Tentacle 20.2.2, which ``ceph versions``
  shows. For ``set-location``, the gateway ID might also not be in that pool
  and group.

Additional Resources
====================

- :ref:`rbd-ko`
- :ref:`rados-rbd-cmds`
- :ref:`rbd-exclusive-locks`
- :ref:`rbd-config-ref`
- :doc:`rbd manpage </man/8/rbd>`
- :ref:`rados_troubleshooting`
