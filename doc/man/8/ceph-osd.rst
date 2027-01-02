:orphan:

.. _ceph_osd-daemon:

========================================
 ceph-osd -- ceph object storage daemon
========================================

.. meta::
   :description: The ceph-osd options that run an OSD, set its data path, user and group, create its object store and secret key, and print the cluster and OSD fsids, with journal options that only Filestore used.
   :ceph-page-type: reference

.. program:: ceph-osd

Synopsis
========

| **ceph-osd** -i *osdnum* [ --osd-data *datapath* ] [ --osd-journal
  *journal* ] [ --mkfs ] [ --mkjournal ] [--flush-journal] [--check-allows-journal] [--check-wants-journal] [--check-needs-journal] [ --mkkey ] [ --osdspec-affinity ]


Description
===========

**ceph-osd** is the **o**\bject **s**\torage **d**\aemon for the Ceph
distributed file system. It manages data on local storage with redundancy and
provides access to that data over the network. 

For Filestore-backed clusters, the argument of the ``--osd-data datapath``
option (which is ``datapath`` in this example) should be a directory on an XFS
file system where the object data resides. The journal is optional. The journal
improves performance only when it resides on a different disk than the disk
specified by ``datapath`` . The storage medium on which the journal is stored
should be a low-latency medium (ideally, an SSD device).


Options
=======

.. option:: -f, --foreground

   Foreground: do not daemonize after startup (run in foreground). Do
   not generate a pid file. Useful when run via :doc:`ceph-run <ceph-run>`\(8).

.. option:: -d

   Debug mode: like ``-f``, but also send all log output to stderr.

.. option:: --setuser userorgid

   Set uid after starting.  If a username is specified, the user
   record is looked up to get a uid and a gid, and the gid is also set
   as well, unless --setgroup is also specified.

.. option:: --setgroup grouporgid

   Set gid after starting.  If a group name is specified the group
   record is looked up to get a gid.

.. option:: --osd-data osddata

   Use object store at *osddata*.

.. option:: --osd-journal journal

   Journal updates to *journal*.

.. option:: --check-wants-journal

   Check whether a journal is desired.

.. option:: --check-allows-journal

   Check whether a journal is allowed.

.. option:: --check-needs-journal

   Check whether a journal is required.

.. option:: --mkfs

   Create an empty object repository. This also initializes the journal
   (if one is defined).

.. option:: --mkkey

   Generate a new secret key. This is normally used in combination
   with ``--mkfs`` as it is more convenient than generating a key by
   hand with :doc:`ceph-authtool <ceph-authtool>`\(8).

.. option:: --mkjournal

   Create a new journal file to match an existing object repository.
   This is useful if the journal device or file is wiped out due to a
   disk or file system failure.

.. option:: --flush-journal

   Flush the journal to permanent store. This runs in the foreground
   so you know when it's completed. This can be useful if you want to
   resize the journal or need to otherwise destroy it: this guarantees
   you won't lose data.

.. option:: --get-cluster-fsid

   Print the cluster fsid (uuid) and exit.

.. option:: --get-osd-fsid

   Print the OSD's fsid and exit.  The OSD's uuid is generated at
   --mkfs time and is thus unique to a particular instantiation of
   this OSD.

.. option:: --get-journal-fsid

   Print the journal's uuid.  The journal fsid is set to match the OSD
   fsid at --mkfs time.

.. option:: -c ceph.conf, --conf=ceph.conf

   Use *ceph.conf* configuration file instead of the default
   ``/etc/ceph/ceph.conf`` for runtime configuration options.

.. option:: -m monaddress[:port]

   Connect to specified monitor (instead of looking through
   ``ceph.conf``).

.. option:: --osdspec-affinity

   Set an affinity to a certain OSDSpec.
   This option can only be used in conjunction with --mkfs.

Configuration Options
=====================

Any Ceph configuration option may be given on the command line, in either the
``--name=value`` or the ``--name value`` form.

An option that is not recognized is ignored with a warning rather than treated
as an error, because a configuration option may have been renamed, retyped or
removed since the daemon was deployed, and such a daemon should still start.
The warning naming each ignored option is written to the daemon log. This
matches how an unknown option is treated when it is read from a configuration
file or from the Monitor configuration database.

Note that this applies only to options carrying a value. An unrecognized
argument that takes no value is far more likely to be a mistyped command
argument than a configuration option, so it is still an error.

Which options are recognized is decided by the version of this daemon's own
package: the set of known options is compiled in, not retrieved from the
cluster. In a cluster whose packages are at mixed revisions, as during a
staggered upgrade, the same option may therefore be applied by one daemon and
ignored with a warning by another.

Availability
============

**ceph-osd** is part of Ceph, a massively scalable, open-source, distributed storage system. Please refer to
the Ceph documentation at https://docs.ceph.com for more information.

See also
========

:doc:`ceph <ceph>`\(8),
:doc:`ceph-mds <ceph-mds>`\(8),
:doc:`ceph-mon <ceph-mon>`\(8),
:doc:`ceph-authtool <ceph-authtool>`\(8)
