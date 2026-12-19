Crash Module
============

.. meta::
   :description: The ceph crash subcommands that list, show, archive, prune and remove daemon crash reports, the upload key that ceph-crash needs, where crash dumps are written, and the crash module options.
   :ceph-page-type: reference

The crash module collects information about daemon crashdumps and stores
it in the Ceph cluster for later analysis.

Authentication Setup
--------------------

The ``crash`` module is always on, and ``ceph mgr module disable crash`` is
refused. In Squid 19.2.3 and later releases, an always-on module can be turned
off with ``ceph mgr module force disable crash --yes-i-really-mean-it``.
Without ``--yes-i-really-mean-it``, the command is refused with a warning that
it disables operations that other Ceph utilities expect,
and that it is meant only for troubleshooting.
``ceph mgr module enable crash`` turns the module back on.

On cephadm-deployed clusters, a ``crash`` daemon is deployed on every host.
A key is created with a name of the form
``client.crash.<host>`` (``<host>`` is the name shown by
``ceph orch host ls``), with ``mon 'profile crash'`` and
``mgr 'profile crash'`` capabilities. On clusters deployed and managed in
other ways, ``ceph-crash`` needs a key to post crash reports.

Generate the *crash* upload key by running the following command:

.. prompt:: bash #

   ceph auth get-or-create client.crash mon 'profile crash' mgr 'profile crash'

Store this key in ``/etc/ceph/ceph.client.crash.keyring`` on each node in your
cluster.


Automated collection
--------------------

Daemons write crash dumps to the directory set by the ``crash_dir`` option,
``/var/lib/ceph/crash`` by default. On hosts managed by cephadm, the
directory is ``/var/lib/ceph/<cluster-fsid>/crash`` on the host and is
mounted at ``/var/lib/ceph/crash`` inside daemon containers. Crash
directories are named by time and date and a randomly-generated UUID, and
contain a metadata file 'meta' and a recent log file, with a "crash_id" that
is the same.

A daemon writes the crash dump in its ``crash_handler`` thread. The thread
that crashed waits for the dump at most
:confval:`fatal_signal_handler_timeout` seconds, and then ends the process.
If the dump is not complete at that time, the crashed thread writes the raw
stack frames to stderr, and the crash directory has no complete entry. A
daemon that crashes before the ``crash_handler`` thread starts, or after it
stops, writes only the first line and the raw stack frames to stderr. It
writes no crash dump. If the ``crash_handler`` thread crashes during the
dump, the crashed thread writes the raw stack frames at once.

These crashes can be automatically submitted and persisted in the monitors'
storage by using ``ceph-crash.service``.
It watches the crashdump directory and uploads them with ``ceph crash post``.

``ceph-crash`` tries some authentication names: ``client.crash.$hostname``,
``client.crash`` and ``client.admin``.
In order to successfully upload with ``ceph crash post``, these need
the suitable permissions: ``mon profile crash`` and ``mgr profile crash``
and a keyring needs to be in ``/etc/ceph``.


Commands
--------

.. prompt:: bash #

   ceph crash post -i <metafile>

Save a crash dump.  The metadata file is a JSON blob stored in the crash
dir as ``meta``.  As usual, the ceph command can be invoked with ``-i -``,
and will read from stdin.

.. warning::

   A removed crash report cannot be recovered from the cluster.

.. prompt:: bash #

   ceph crash rm <crashid>

Remove a specific crash dump.

.. prompt:: bash #

   ceph crash ls

List the timestamp/uuid crashids for all new and archived crash info.


.. prompt:: bash #

   ceph crash ls-new

List the timestamp/uuid crashids for all newcrash info.


.. prompt:: bash #

   ceph crash stat

Show a summary of saved crash info grouped by age.

.. prompt:: bash #

   ceph crash info <crashid>

Show all details of a saved crash.


.. warning::

   Pruned crash reports cannot be recovered from the cluster. To clear the
   ``RECENT_CRASH`` warning but keep the reports for later, use
   ``ceph crash archive-all`` rather than ``ceph crash rm`` or
   ``ceph crash prune``.

.. prompt:: bash #

   ceph crash prune <keep>

Remove saved crashes older than 'keep' days.  <keep> must be an integer.

.. prompt:: bash #

   ceph crash archive <crashid>

Archive a crash report so that it is no longer considered for the ``RECENT_CRASH`` health check and does not appear in the ``crash ls-new`` output (it will still appear in the ``crash ls`` output).

.. prompt:: bash #

   ceph crash archive-all

Archive all new crash reports.


Options
-------

.. mgr_module:: crash

.. confval:: warn_recent_interval
.. confval:: retain_interval
