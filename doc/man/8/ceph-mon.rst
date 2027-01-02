:orphan:

=================================
 ceph-mon -- ceph monitor daemon
=================================

.. meta::
   :description: The ceph-mon options that run a Monitor in the foreground or debug mode, set its user and group, and initialize its data directory from an fsid, a Monitor list and a secret key.
   :ceph-page-type: reference

.. program:: ceph-mon

Synopsis
========

| **ceph-mon** -i *monid* [ --mon-data *mondatapath* ]


Description
===========

**ceph-mon** is the cluster Monitor daemon for the Ceph distributed
file system. One or more instances of **ceph-mon** form a Paxos
part-time parliament cluster that provides extremely reliable and
durable storage of cluster membership, configuration, and state.

The *mondatapath* refers to a directory on a local file system storing
Monitor data. It is normally specified via the ``mon data`` option in
the configuration file.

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

.. option:: -c ceph.conf, --conf=ceph.conf

   Use *ceph.conf* configuration file instead of the default
   ``/etc/ceph/ceph.conf`` to determine Monitor addresses during
   startup.

.. option:: --mkfs

   Initialize the ``mon data`` directory with seed information to form
   an initial Ceph file system or to join an existing Monitor
   cluster.  Three pieces of information must be provided:

   - The cluster fsid.  This can come from a monmap (``--monmap <path>``) or
     explicitly via ``--fsid <uuid>``.
   - A list of Monitors and their addresses.  This list of Monitors
     can come from a monmap (``--monmap <path>``), the ``mon host``
     configuration value (in *ceph.conf* or via ``-m
     host1,host2,...``), or (for backward compatibility) the deprecated ``mon addr`` lines in *ceph.conf*.  If this
     Monitor is to be part of the initial Monitor quorum for a new
     Ceph cluster, then it must be included in the initial list,
     matching either the name or address of a Monitor in the list.
     When matching by address, either the ``public addr`` or ``public
     subnet`` options may be used.
   - The Monitor secret key ``mon.``.  This must be included in the
     keyring provided via ``--keyring <path>``.

.. option:: --keyring

   Specify a keyring for use with ``--mkfs``.

.. option:: --use-mon-keyring

   Use the mon's keyring file as authoritative for the "mon." secret. Normally
   the key in the mons' auth database is used.

.. option:: --no-config-file

    Signal that we don't want to rely on a *ceph.conf*, either user-provided
    or the default, to run the daemon.  This will entail providing all
    necessary options to the daemon as arguments.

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

**ceph-mon** is part of Ceph, a massively scalable, open-source, distributed storage system. Please refer
to the Ceph documentation at https://docs.ceph.com for more
information.


See also
========

:doc:`ceph <ceph>`\(8),
:doc:`ceph-mds <ceph-mds>`\(8),
:doc:`ceph-osd <ceph-osd>`\(8)
