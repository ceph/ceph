.. _configuring-ceph:

==================
 Configuring Ceph
==================

.. meta::
   :description: Set, check and remove Ceph configuration options, change them on running daemons, and look up config sources, sections, masks and ceph.conf syntax.
   :ceph-page-type: reference

Look up the commands that set and show the configuration options of a
:term:`Ceph Storage Cluster`, which source and section wins, and the syntax of
``ceph.conf``. Set most options in the :term:`Monitor <Ceph Monitor>`
configuration database. For the daemons, see :ref:`ceph-cluster-components`.

.. _configuring-ceph-api:

Configuration Commands
======================

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Command
     - What it does
   * - ``ceph config set <who> <option> <value>``
     - Sets an option in the Monitor configuration database, and overwrites
       a value set earlier for the same ``<who>``. If ``osd`` already has a
       value for ``someoption`` and you then run
       ``ceph config set global someoption somevalue``, the database keeps
       both values. This is sometimes useful but often confusing: set values
       with the right ``<who>`` and mask.
   * - ``ceph config get <who>``
     - Shows the options stored in the Monitor configuration database for a
       daemon or client, such as ``osd.1701`` or ``client.admin``, or for a
       type of daemon or client, such as ``osd``.
   * - ``ceph config get <who> <option>``
     - Shows the value of one option that the database holds for ``<who>``,
       or its compiled-in default if the database holds none. It can differ
       from what ``ceph config show`` reports.
   * - ``ceph config rm <who> <option>``
     - Removes the value of ``<option>`` stored for exactly ``<who>`` (its
       section and mask) from the Monitor configuration database. Values
       stored for other sections or masks stay.
   * - ``ceph config dump``
     - Dumps the whole Monitor configuration database. Use it to see whether
       an option is stored in the database at all.
   * - ``ceph config ls``
     - Lists the names of all configuration options, including
       :term:`Manager <Ceph Manager>` module options.
   * - ``ceph config show <who>``
     - Shows the values that a running daemon reports, whatever their source,
       and the source of each. They can differ from the database because of
       local configuration files, command-line options, or runtime changes
       through the admin socket, ``ceph tell`` or ``ceph daemon``.
   * - ``ceph config show-with-defaults <who>``
     - Like ``ceph config show``, but also shows all defaults, and where
       changed values were changed.
   * - ``ceph config generate-minimal-conf``
     - Generates the minimal ``ceph.conf`` file needed to bootstrap
       connections to the cluster; set the rest with ``ceph config``. Options
       that affect only startup must still be set in the local ``ceph.conf``.
   * - ``ceph config assimilate-conf -i <input_file> -o <output_file>``
     - Stores the options of *input_file* in the Monitor configuration
       database, and writes those it cannot import to *output_file* as an
       abbreviated configuration file. It does not change *input_file*.
   * - ``ceph config log [<num>]``
     - Shows the most recent ``<num>`` changes to the Monitor configuration
       database, newest first. ``<num>`` defaults to 10.
   * - ``ceph config reset <num>``
     - Reverts the Monitor configuration database to version ``<num>``, as
       listed by ``ceph config log``.
   * - ``ceph-conf --show-config``
     - A legacy command.

.. warning:: Every option has a default value. Changing a default can
   significantly degrade the performance and stability of the cluster, so
   understand the consequences first. Defaults sometimes change between
   releases: use the documentation for your Ceph release, and read the release
   notes when you upgrade.

For the forms of ``<who>``, see `Sections and Masks`_.

Option names form no hierarchy, so no command lists the options under a
partial name. Filter the output of ``ceph config ls`` with ``grep`` instead.
For example, to list the options whose names start with ``osd_recovery``, run
the following command:

.. prompt:: bash #

   ceph config ls | grep ^osd_recovery

To list the options of the ``balancer`` Manager module, run the following
command:

.. prompt:: bash #

   ceph config ls | grep ^mgr/balancer/

Only Manager module options contain slashes, in names of the form
``mgr/<module>/<option>``.

``global`` is a section of the database, not a daemon or client, so
``ceph config get global`` fails with ``unrecognized entity 'global'``,
although ``ceph config set global`` works. To see the values stored in
``global``, run ``ceph config dump`` and look for ``global`` in the ``WHO``
column.

``ceph config assimilate-conf`` does not import options that are
unrecognized, that cannot be parsed, that the Monitors cannot store, or that
already have a different value in the same section of the database. It leaves
options already stored with the same value as they are. This makes it useful
when you move from configuration files to the Monitor configuration database.

Runtime Changes
===============

In most cases, a runtime change to the configuration of a daemon takes effect
without a restart of the daemon. Use runtime changes to increase or decrease
logging output, to raise or lower log subsystem debug levels temporarily, or
for runtime optimization.

.. note:: A value customized in a local configuration file overrides the value
   in the Monitor configuration database, so a change made with
   ``ceph config set`` has no effect on that option.

To raise the messenger debug level of a specific :term:`OSD <Ceph OSD Daemon>`
to 20, run a command of the following form:

.. prompt:: bash #

   ceph config set osd.1701 debug_ms 20

.. note:: Debug levels take the form ``N`` or ``N/M``, where ``N`` and ``M``
   are integers from 0 to 99. Most messages are logged at levels up to 20;
   some messenger, OSD and BlueStore messages use levels 25, 30 and 40.

Override Values
---------------

Set a runtime value temporarily with ``ceph tell`` or ``ceph daemon``. This is
called *injection*. These *override* values are ephemeral: they affect only
the current instance of the daemon, and revert to the persistently configured
values when the daemon restarts. Use them for careful testing of option
values, and persist permanent changes with ``ceph config set``.

.. list-table::
   :header-rows: 1
   :widths: 15 40 45

   * - Method
     - Where you run it
     - Command form
   * - ``ceph tell``
     - From any host. Accepts a wildcard as the daemon name.
     - ``ceph tell <name> config set <option> <value>``
   * - ``ceph daemon``
     - On the host where the daemon runs, through its admin socket. On hosts
       managed by cephadm, run it from ``cephadm shell`` on that host.
     - ``ceph daemon <name> config set <option> <value>``

On hosts deployed from packages, the admin socket is in ``/var/run/ceph``. On
hosts managed by cephadm, it is in ``/var/run/ceph/<fsid>``, which cephadm
mounts at ``/var/run/ceph`` inside its containers.

For example, to set ``debug_osd`` on ``osd.1701`` from any host, run the
following command:

.. prompt:: bash #

   ceph tell osd.1701 config set debug_osd 20

To set it through the admin socket, run the following command on the host
where ``osd.1701`` runs:

.. prompt:: bash #

   ceph daemon osd.1701 config set debug_osd 20

To set the debug level on every OSD daemon, use a wildcard:

.. prompt:: bash #

   ceph tell 'osd.*' config set debug_osd 20

.. note:: In the output of the ``ceph config show`` command, these temporary
   values are shown to have a source of ``override``.

.. _configuring_ceph_runtime_view:

Viewing Runtime Settings
========================

.. list-table::
   :header-rows: 1
   :widths: 55 45

   * - To see
     - Run
   * - The non-default settings of a running daemon
     - ``ceph config show osd.1701``
   * - The value of one option of a running daemon
     - ``ceph config show osd.1701 debug_osd``
   * - All settings of a daemon, including those with default values
     - ``ceph config show-with-defaults osd.1701``
   * - All current settings of a running daemon, through its admin socket
     - ``ceph daemon osd.1701 config show``
   * - The non-default settings and the source of each value, such as a
       configuration file, the Monitor configuration database or an override
     - ``ceph daemon osd.1701 config diff``
   * - The value of one option, through the admin socket
     - ``ceph daemon osd.1701 config get debug_osd``

Run the ``ceph daemon`` commands on the host where the daemon runs. The
``ceph osd find`` or ``ceph orch ps`` command shows that host.

Help
====

To show the help for an option, run a command of the following form:

.. prompt:: bash #

   ceph config help <option>

For example:

.. prompt:: bash #

   ceph config help log_file

.. code-block:: none

   log_file - path to log file
     (str, basic)
     Default (non-daemon):
     Default (daemon): /var/log/ceph/$cluster-$name.log
     Can update at runtime: false
     See also: [log_to_file,log_to_stderr,err_to_stderr,log_to_syslog,err_to_syslog]

To show the same help as JSON, run the following command:

.. prompt:: bash #

   ceph config help log_file -f json-pretty

.. code-block:: none

   {
       "name": "log_file",
       "type": "str",
       "level": "basic",
       "desc": "path to log file",
       "long_desc": "",
       "default": "",
       "daemon_default": "/var/log/ceph/$cluster-$name.log",
       "tags": [],
       "services": [],
       "see_also": [
           "log_to_file",
           "log_to_stderr",
           "err_to_stderr",
           "log_to_syslog",
           "err_to_syslog"
       ],
       "enum_values": [],
       "min": "",
       "max": "",
       "can_update_at_runtime": false,
       "flags": []
   }

The ``level`` of each option is ``basic``, ``advanced`` or ``dev``. Options at
level ``dev`` are for testing by developers: do not change them without
expert understanding or advice from expert support professionals.

.. note:: ``ceph config help`` uses the configuration schema that is compiled
   into the running Monitors. In a mixed-version cluster, as during an
   upgrade, query the schema of a specific running daemon instead, with a
   command of the following form:

   .. prompt:: bash #

      ceph daemon <name> config help [option]

.. note:: ``ceph versions`` reports the Ceph release versions of the
   *running* daemons. Outside an upgrade, all daemons should report the same
   version. If they do not, an earlier upgrade might have failed or manual
   changes might have been made: examine the circumstances, and consider an
   upgrade to harmonize the versions.

.. _ceph-conf-database:

Monitor Configuration Database
==============================

The Monitors keep a database of configuration options for the whole cluster.
For ease of administration, for transparency and to avoid inconsistencies, set
most options in this database rather than in ``ceph.conf`` files on daemon or
client hosts. A few options might need to stay in local files, because a
daemon needs them to reach the Monitors; see :ref:`bootstrap-options`.

Sections and Masks
------------------

Options in the Monitor configuration database are stored in the global
section, in a daemon-type section or in the section of one daemon, as in a
local configuration file, subject to the source precedence in
`Config Sources`_. A *mask* further restricts the daemons or clients to which
a value applies. Masks take two forms:

.. list-table::
   :header-rows: 1
   :widths: 22 48 30

   * - Mask
     - Applies to
     - Example
   * - ``type:location``
     - The daemons under the :term:`CRUSH` bucket named ``location`` of the
       CRUSH bucket type ``type``, such as ``rack`` or ``host``. A ``host``
       mask applies the option to the OSDs under that CRUSH host.
     - ``host:host1701``, ``rack:rack1701``
   * - ``class:device-class``
     - The OSDs of the CRUSH device class ``device-class``, such as ``hdd``
       or ``ssd``. It has no effect on other daemons or on clients.
     - ``class:ssd`` limits the option to OSDs built solely on SAS, SATA and
       NVMe SSDs.

Host masks are rarely needed: OSD device classes, the ``osd_memory_target``
autotuner and options with values specific to certain media, such as
``osd_recovery_sleep_ssd`` and ``osd_recovery_max_active_hdd``, cover most of
the cases that once needed host-specific values.

In the ``ceph config set`` and ``ceph config rm`` commands, the ``<who>``
argument can be a section name, a mask, or both, separated by a slash
(``/``). For example,
``osd/rack:rack1701`` refers to all OSD daemons under the CRUSH ``rack``
bucket ``rack1701``.

When options are displayed, the section name and any mask are shown in
separate fields or columns, to make them easier to read.

.. _ceph-conf-mgr-module-options:

Manager Module Options
----------------------

Options of Manager modules have names of the form ``mgr/<module>/<option>``,
for example ``mgr/cephadm/daemon_cache_timeout``. Manager modules read these
options only from the Monitor configuration database, and do not see them in
a daemon's local ``ceph.conf`` file. Set them with a command of the following
form:

.. prompt:: bash #

   ceph config set mgr mgr/<module>/<option> <value>

To copy options from a ``ceph.conf`` file into the Monitor configuration
database, use ``ceph config assimilate-conf`` (see
:ref:`configuring-ceph-api`). It copies every option in the file that the
Monitors can manage, not only Manager module options. The file passed to
``cephadm bootstrap --config`` is handled this way: during bootstrap, cephadm
copies its options into the Monitor configuration database.

Some Manager modules also keep data, such as keys and credentials, in the
separate key-value store that ``ceph config-key`` manages, under names that
also begin with ``mgr/<module>/``. These entries are not configuration
options: list them with ``ceph config-key ls`` rather than ``ceph config ls``,
and set them with ``ceph config-key set``.

Config Sources
==============

Each Ceph daemon and client reads option values from the sources below, and a
value from a later source overrides one from an earlier source. A value in the
local configuration file overrides the Monitor configuration database,
whatever section it is in.

- The compiled-in default value
- The central configuration database maintained by the Monitors
- A configuration file stored on the local host
- Environment variables
- Command-line arguments
- Runtime overrides set via the admin socket or injection

One of the first things a Ceph process does on startup is parse the
configuration options provided via the command line, via the environment, and
via the local configuration file. Next, the process contacts the monitor
cluster to retrieve centrally-stored configuration for the entire cluster.
After a complete set of configuration options is available, the startup of the
daemon or process will commence.

Unknown Options
---------------

A configuration option may be renamed, retyped or removed between Ceph
releases, so a daemon or client may be given an option that no longer exists.
Each source treats that case differently:

- In a configuration file, an unknown option is ignored silently.
- In the central configuration database, ``ceph config set`` refuses an option
  that the Monitor does not recognize, unless ``--force`` is given. An option
  that is already stored and that the daemon reading it does not recognize is
  retained but has no effect.
- On the command line, an unknown option is ignored with a warning, which is
  written to the daemon log. This applies to both the ``--name=value`` and the
  ``--name value`` form. An unrecognized argument that takes no value is still
  an error, because it is far more likely to be a mistyped command argument
  than a configuration option.
- In the ``CEPH_ARGS`` environment variable, which is parsed exactly as the
  command line is, an unknown option is ignored silently.

Whether an option is recognized at all is decided by the version of the
binary that parses it, because the set of known options is compiled into each
package rather than retrieved from the cluster. On a host whose packages are
at a different revision, or during a staggered upgrade, the same option may
therefore be applied by one process and ignored by another. An option that a
newer Monitor accepts from ``ceph config set`` may likewise be unknown to an
older daemon, which will ignore it.

.. warning:: Because a misspelled option is ignored rather than rejected, a
   typo in an option name will not prevent a daemon from starting, and in a
   configuration file or in ``CEPH_ARGS`` it produces no warning at all. After
   setting an option, confirm that it took effect, for example with ``ceph
   config show`` for a running daemon or with ``--show-config-value <option>``.

.. _bootstrap-options:

Bootstrap Options
-----------------

Bootstrap options enable each Ceph daemon
to contact the Monitors, to authenticate, and to retrieve central
configuration values.  For this reason, these options are usually stored locally
on each node in a local configuration file. These options
include the following:

- :confval:`mon_host` and :confval:`mon_host_override`
- :confval:`mon_dns_srv_name`
- :confval:`mon_data`, :confval:`osd_data`, ``mds_data``,
  :confval:`mgr_data`, and similar options that define the local directory
  in which the daemon stores data.
- :confval:`keyring`, :confval:`keyfile`, and/or :confval:`key`, which can be
  used to specify the authentication credential to use to authenticate with
  the Monitors. In most cases the default keyring location is in the data
  directory specified above.

There is usually no reason to change the default values of these options. The
one exception is :confval:`mon_host`, which identifies the addresses of the
cluster's Monitors. When :ref:`DNS is used to identify Monitors
<mon-dns-lookup>` with DNS SRV records, a local Ceph configuration file can be
avoided entirely, but do this only if your DNS infrastructure is very robust
and under your control.

.. confval:: mon_host
.. confval:: mon_host_override

Skipping Monitor Config
-----------------------

Daemons such as ``ceph-osd`` and ``ceph-mds`` accept the ``--no-mon-config``
option, which skips the step that retrieves configuration information from
the cluster's Monitors at startup.
Skipping this config option source can be useful in cases where configuration is
managed entirely via configuration files, or when maintenance is necessary
but the Monitor quorum is down. Once it connects to the Monitors, a daemon
started with the option still applies the central values of options that can
change at runtime. Programs that connect through librados, such as the
``ceph`` command and ``radosgw``, accept the option but still retrieve and
apply the central configuration when they connect.

.. _ceph-conf-file:

Configuration Sections
======================

Each configuration option of a single process or daemon has a single value.
The value of an option can be set for all daemon types or only for daemons of
one type. Options stored in the Monitor configuration database or in local
configuration files are grouped into *configuration sections*, which say to
which daemons or clients they apply. The sections are:

.. confsec:: global

   Settings under ``global`` affect all daemons and clients in a Ceph Storage
   Cluster. The name of an option does not always show in which sections, or
   for which daemons, it must be set. The description of such an option might
   say so. In most cases, set it in the ``global`` section (the ``global``
   ``<who>`` of the Monitor configuration database), so that it applies to all
   the daemons and clients that need it.

   :example: ``log_file = /var/log/ceph/$cluster-$type.$id.log``

.. confsec:: mon

   Settings under ``mon`` affect all :term:`Monitor <Ceph Monitor>` daemons
   (``ceph-mon``) in the Ceph Storage Cluster, and override any value set in
   ``global``.

   :example: ``mon_cluster_log_to_syslog = true``

.. confsec:: mgr

   Settings in the ``mgr`` section affect all
   :term:`Manager <Ceph Manager>` daemons (``ceph-mgr``) in the Ceph Storage
   Cluster, and override any value set in ``global``.

   :example: ``mgr_stats_period = 10``

.. confsec:: osd

   Settings under ``osd`` affect all :term:`OSD <Ceph OSD Daemon>` daemons
   (``ceph-osd``) in the Ceph Storage Cluster, and override any value set in
   ``global``.

   :example: ``osd_op_queue = wpq``

.. confsec:: mds

   Settings in the ``mds`` section affect all :term:`Ceph File System`
   (CephFS) :term:`Metadata Server <Ceph Metadata Server>` daemons
   (``ceph-mds``) in the Ceph Storage Cluster, and override any value set in
   ``global``.

   :example: ``mds_cache_memory_limit = 10G``

.. confsec:: client

   Settings under ``client`` affect all Ceph clients (for example, mounted
   Ceph File Systems and attached Ceph Block Devices) and the daemons that
   run as clients, such as the RADOS Gateway (RGW) of
   :term:`Ceph Object Storage` and the NVMeoF Gateway.

   :example: ``objecter_inflight_ops = 512``

A section can also name one daemon or client: for example, ``mon.host1701``,
``osd.1701`` and ``client.user1701`` are valid section names. This is rarely
needed. In most cases, apply a setting to all Monitors or all OSDs, with a
*mask* for a device class if needed, so that the expected values stay in
force as the cluster grows or as the orchestrator changes daemon placement.

A daemon draws settings from the global section, from the section of its
daemon or client type, and from the section with its own name. Settings in
the most specific section take precedence: for example, if the same option is
specified in :confsec:`global`, :confsec:`mon` and ``mon.host1701`` in the
same source (that is, in the same configuration file), the ``mon.host1701``
setting is used.

If the same option is specified more than once in the same section, the last
value wins, and no warning is displayed.

.. _ceph-metavariables:

Metavariables
=============

When a configuration value contains a metavariable, Ceph expands the
metavariable at the time the value is used. Ceph supports the following
metavariables:

.. list-table::
   :header-rows: 1
   :widths: 14 50 36

   * - Metavariable
     - Expands to
     - Example
   * - ``$cluster``
     - The Ceph Storage Cluster name. The default is ``ceph``. Useful when
       running multiple Ceph Storage Clusters on the same hardware, but names
       other than ``ceph`` are deprecated (see the note below). If ``-c``
       names a file whose name ends in ``.conf`` and ``--cluster`` is not
       given, the cluster name is the file name without ``.conf``.
     - ``/etc/ceph/$cluster.keyring``
   * - ``$type``
     - A daemon or process type, for example ``mds``, ``osd`` or ``mon``.
     - ``/var/lib/ceph/$type``
   * - ``$id``
     - The daemon or client identifier: ``1701`` for ``osd.1701``, and
       ``host1701`` for ``mds.host1701``.
     - ``/var/lib/ceph/$type/$cluster-$id``
   * - ``$host``
     - The value of the ``host`` option if it is set; otherwise the short host
       name of the host where the process runs (the output of ``hostname -s``).
     -
   * - ``$num``
     - The same value as ``$id``.
     -
   * - ``$<option>``
     - The value of the option named after the ``$``, for any configuration
       option. Default values use this.
     - A daemon's ``admin_socket`` defaults to
       ``$run_dir/$cluster-$name.asok``.
   * - ``$name``
     - ``$type.$id``
     - ``/var/run/ceph/$cluster-$name.asok``
   * - ``$pid``
     - The daemon's process ID (``PID``).
     - ``/var/run/ceph/$cluster-$name-$pid.asok``

.. note:: Cluster *vanity names* are deprecated and might be removed entirely
   from future releases. Provision new clusters only with the default name
   ``ceph``, and retrofit existing clusters with vanity names to the default
   name.

Option Names
============

Each Ceph configuration option has a unique name that consists of words
formed with lowercase characters and connected with underscore characters
(``_``). Always write option names with underscores, as this documentation
does. In a configuration file, a name written with dashes, such as
``mon-host``, is ignored without a warning.

Ceph Configuration File
=======================

On startup, a Ceph process reads one configuration file, chosen as follows:

#. If ``-c`` (``--conf``) is given, the files that it names, and no others.
#. Otherwise, if the ``CEPH_CONF`` environment variable is set, the files
   that it names, and no others.
#. Otherwise, the first of these that exists:

   #. ``/etc/ceph/$cluster.conf``
   #. ``~/.ceph/$cluster.conf``
   #. ``./$cluster.conf`` (that is, in the current working directory)
   #. On FreeBSD systems only, ``/usr/local/etc/ceph/$cluster.conf``
   #. On MS Windows systems only, ``$programdata/ceph/$cluster.conf``

``-c`` and ``CEPH_CONF`` take a list of paths separated by commas or
semicolons, and the first file in the list that can be read is used. If no
file named with ``-c`` can be opened, the process exits with an error.

For ``$cluster``, see :ref:`ceph-metavariables`.

The Ceph configuration file uses an ``ini`` style syntax. A comment starts at
a pound sign (``#``) or a semicolon (``;``) and runs to the end of the line.
For example:

.. code-block:: ini

    # A number sign (#) or a semicolon (;) starts a comment.
    ; A comment may be anything.

.. _ceph-conf-settings:

Config File Section Names
-------------------------

The configuration file is divided into sections. Each section must begin with a
valid configuration section name (see :ref:`ceph-conf-file`, above) within
square brackets. For example:

.. code-block:: ini

    [global]
    debug_ms = 0

    [osd]
    debug_ms = 1

    [osd.1701]
    debug_ms = 10

    [osd.1702]
    debug_ms = 10

A configuration file that has no section name must contain only a single
option, which is set as though it were in the :confsec:`global` section.
This approach is discouraged.

.. _changes-introduced-in-octopus:

Config File Option Values
-------------------------

Each line of the configuration file sets one option. The option's name and its
value are separated with ``=``. A line that cannot be parsed makes the whole
file invalid, and the error names the line and the position, for example:

.. code-block:: none

   global_init: error reading config file. parse error: expected '<eoi>' in line 2 at position 1

Invalid UTF-8 characters anywhere in the file are a fatal error.

The value of a configuration option is a string. If the string is too long to
fit on a single line, end the line with a backslash (``\``), which acts as a
line continuation marker. The text of the next line is joined to the current
line exactly as written, with no space added, and the next line can be empty.
For example:

.. code-block:: ini

    [global]
    someoption = long long ago \
    long ago

In this example, the value of the ``someoption`` option is
``long long ago long ago``, because there is a space before the backslash.
Without that space, the value would be ``long long agolong ago``. Do not put a
backslash at the end of the last line of the value.

An option value in a local configuration file ends with a newline. A comment
that starts with ``#`` can come before the newline. For example:

.. code-block:: ini

    [global]
    obscure_one = difficult to explain # a comment
    simpler_one = nothing to explain

In this example, the value of the ``obscure_one`` option is
``difficult to explain``, and the value of the ``simpler_one`` option is
``nothing to explain``.

Quotes are optional, and an unquoted value keeps the spaces inside it. A value
can be enclosed in single or double quotes; inside quotes, write the quote
character as ``\"`` or ``\'``. For example:

.. code-block:: ini

    [global]
    line = "to be, or not to be"

The characters ``#`` and ``;`` start a comment. To use either of them in a
value, inside quotes or not, escape it with a backslash (``\#`` or ``\;``).
Inside quotes, an unescaped ``#`` or ``;`` makes the whole file invalid. A
backslash followed by any other character stands for that character, so write
a literal backslash as ``\\``. Other characters, including ``=`` and ``[``,
can be used in a value without escaping. For example:

.. code-block:: ini

    [global]
    secret = "I l0ve \# and ["

Each configuration option has one of the following types for its value:

.. list-table::
   :header-rows: 1
   :widths: 12 58 30

   * - Type
     - Accepts
     - Examples
   * - ``int``
     - A 64-bit signed integer. The suffixes ``K``, ``M``, ``G``, ``T``,
       ``P`` and ``E`` multiply the value by 10\ :sup:`3`, 10\ :sup:`6`,
       10\ :sup:`9`, 10\ :sup:`12`, 10\ :sup:`15` and 10\ :sup:`18`. No other
       suffix is accepted, not even ``B``: ``128B`` is not a valid value.
     - ``42``, ``-1``, ``1K``, ``1M``
   * - ``uint``
     - An unsigned integer, which differs from ``int`` only in that negative
       values are not permitted.
     - ``256``, ``0``
   * - ``float``
     - A decimal number.
     - ``0.95``, ``1e-3``
   * - ``str``
     - A string encoded in UTF-8. Certain characters are not permitted; see
       the quoting and escaping rules above.
     - ``"hello world"``, ``"i love \#"``, ``yet-another-name``
   * - ``bool``
     - Typically ``true`` or ``false``, which are clearer. Any integer is also
       permitted: ``0`` means ``false``, and any non-zero value means
       ``true``.
     - ``true``, ``false``, ``1``, ``0``
   * - ``addr``
     - A single address, optionally prefixed with ``v1``, ``v2`` or ``any``
       for the messenger protocol. If no prefix is specified, the ``v2``
       protocol is used. An IPv6 address followed by a port must be enclosed
       in brackets. See :ref:`address_formats`.
     - ``v1:1.2.3.4:567``, ``v2:1.2.3.4:567``, ``1.2.3.4:567``,
       ``[2001:db8::1]:3300``, ``[::1]:6789``
   * - ``addrvec``
     - A list of addresses separated by commas (``,``) with no spaces, and
       enclosed in ``[`` and ``]``. Without the brackets, only the first
       address is used.
     - ``[v1:1.2.3.4:567,v2:1.2.3.4:568]``,
       ``[v1:1.2.3.4:567,v1:1.2.3.14:567]``,
       ``[v2:[2001:db8::1]:3300,v1:[2001:db8::1]:6789]``
   * - ``uuid``
     - A UUID string in the format defined by `RFC 9562
       <https://www.rfc-editor.org/rfc/rfc9562.html>`_ (which obsoletes RFC
       4122). Certain variants are also supported; see this `Boost document
       <https://www.boost.org/doc/libs/1_74_0/libs/uuid/doc/uuid.html#String%20Generator>`_.
     - ``f81d4fae-7dec-11d0-a765-00a0c91e6bf6``
   * - ``size``
     - A 64-bit unsigned integer, usually a number of bytes. The suffixes
       ``K``, ``M``, ``G``, ``T``, ``P`` and ``E`` multiply the value by
       powers of 1024, with or without ``i`` and with or without a trailing
       ``B``: ``1K``, ``1Ki``, ``1KB`` and ``1KiB`` all mean 1024. ``B``
       alone means bytes. Negative values are not permitted.
     - ``1Ki``, ``1K``, ``1KiB``, ``1B``
   * - ``secs``
     - A duration of time. The default unit is the second. Several values can
       be combined, for example ``1h 30m``. The units are:

       - second: ``s``, ``sec``, ``second``, ``seconds``
       - minute: ``m``, ``min``, ``minute``, ``minutes``
       - hour: ``h``, ``hr``, ``hour``, ``hours``
       - day: ``d``, ``day``, ``days``
       - week: ``w``, ``wk``, ``week``, ``weeks``
       - month: ``mo``, ``month``, ``months``
       - year: ``y``, ``yr``, ``year``, ``years``
     - ``1 m``, ``1m``, ``1 week``
   * - ``millisecs``
     - A duration in milliseconds, given as a whole number with no unit.
     - ``500``

.. note:: When a negative value is assigned to an option that defines a
   threshold or limit, this often means that the value is "unlimited": no
   threshold or limit is enforced. Options that allow such a value usually say
   so in their descriptions.

Additional Resources
====================

- :ref:`ceph-cluster-components`
- :ref:`mon-dns-lookup`
- :ref:`address_formats`
- :ref:`ceph-runtime-config`
- :ref:`rados-monitoring-using-admin-socket`
- :doc:`/rados/troubleshooting/log-and-debug`
- :doc:`The ceph command </man/8/ceph>`
- `Centralized configuration management (blog post, 2018)
  <https://ceph.io/en/news/blog/2018/new-mimic-centralized-configuration-management/>`_
