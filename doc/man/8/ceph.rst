:orphan:

==================================
 ceph -- ceph administration tool
==================================

.. meta::
   :description: The subcommands of the ceph command for keys, configuration, Monitors, Managers, MDS daemons, OSDs, pools, PGs and file systems, with their usage lines, and the global options.
   :ceph-page-type: reference

.. program:: ceph

Synopsis
========

| **ceph** **auth** [ *add* \| *caps* \| *del* \| *export* \| *get* \| *get-key* \| *get-or-create* \| *get-or-create-key* \| *import* \| *list* \| *print-key* \| *print_key* ] ...

| **ceph** **config** [ *dump* | *ls* | *help* | *get* | *show* | *show-with-defaults* | *set* | *rm* | *log* | *reset* | *assimilate-conf* | *generate-minimal-conf* ] ...

| **ceph** **config-key** [ *rm* | *exists* | *get* | *ls* | *dump* | *set* ] ...

| **ceph** **daemon** *<name>* \| *<path>* *<command>* ...

| **ceph** **daemonperf** *<name>* \| *<path>* [ *interval* [ *count* ] ]

| **ceph** **df** *{detail}*

| **ceph** **fs** [ *add_data_pool* \| *authorize* \| *dump* \| *feature ls* \| *flag set* \| *get* \| *ls* \| *lsflags* \| *new* \| *rename* \| *reset* \| *required_client_features add* \| *required_client_features rm* \| *rm* \| *rm_data_pool* \| *set* \| *swap* ] ...

| **ceph** **fsid**

| **ceph** **health** *{detail}*

| **ceph** **injectargs** *<injectedargs>* [ *<injectedargs>*... ]

| **ceph** **log** *<logtext>* [ *<logtext>*... ]

| **ceph** **mds** [ *compat* \| *fail* \| *rm* \| *rmfailed* \| *set_state* \| *stat* \| *repaired* ] ...

| **ceph** **mon** [ *add* \| *disable_stretch_mode* \| *dump* \| *enable_stretch_mode* \| *getmap* \| *remove* \| *set* \| *set_location* \| *set_new_tiebreaker* \| *stat* ] ...

| **ceph** **osd** [ *blocklist* \| *blocked-by* \| *create* \| *new* \| *deep-scrub* \| *df* \| *down* \| *dump* \| *erasure-code-profile* \| *find* \| *getcrushmap* \| *getmap* \| *getmaxosd* \| *in* \| *ls* \| *lspools* \| *map* \| *metadata* \| *ok-to-stop* \| *ok-to-upgrade* \| *out* \| *pause* \| *perf* \| *pg-temp* \| *force-create-pg* \| *force_healthy_stretch_mode* \| *force_recovery_stretch_mode* \| *primary-affinity* \| *primary-temp* \| *repair* \| *reweight* \| *reweight-by-pg* \| *rm* \| *destroy* \| *purge* \| *safe-to-destroy* \| *scrub* \| *set* \| *setcrushmap* \| *setmaxosd*  \| *stat* \| *tree* \| *unpause* \| *unset* ] ...

| **ceph** **osd** **crush** [ *add* \| *add-bucket* \| *create-or-move* \| *dump* \| *get-tunable* \| *link* \| *move* \| *remove* \| *rename-bucket* \| *reweight* \| *reweight-all* \| *reweight-subtree* \| *rm* \| *rule* \| *set* \| *set-tunable* \| *show-tunables* \| *tunables* \| *unlink* ] ...

| **ceph** **osd** **pool** [ *create* \| *default get* \| *default set* \| *delete* \| *get* \| *get-quota* \| *ls* \| *mksnap* \| *rename* \| *rmsnap* \| *set* \| *set-quota* \| *stats* \| *stretch set* \| *stretch show* \| *stretch unset* ] ...

| **ceph** **osd** **pool** **application** [ *disable* \| *enable* \| *get* \| *rm* \| *set* ] ...

| **ceph** **osd** **tier** [ *add* \| *add-cache* \| *cache-mode* \| *remove* \| *remove-overlay* \| *set-overlay* ] ...

| **ceph** **pg** [ *debug* \| *deep-scrub* \| *dump* \| *dump_json* \| *dump_pools_json* \| *dump_stuck* \| *getmap* \| *ls* \| *ls-by-osd* \| *ls-by-pool* \| *ls-by-primary* \| *map* \| *repair* \| *scrub* \| *stat* ] ...

| **ceph** **quorum_status**

| **ceph** **report** { *<tags>* [ *<tags>...* ] }

| **ceph** **status**

| **ceph** **sync** **force** {--yes-i-really-mean-it} {--i-know-what-i-am-doing}

| **ceph** **tell** *<name (type.id)> <command> [options...]*

| **ceph** **tell** *<pgid> <command> [options...]*

| **ceph** **version**

Description
===========

:program:`ceph` is a control utility which is used for manual deployment and maintenance
of a Ceph cluster. It provides a diverse set of commands that allow deployment of
Monitors, OSDs, placement groups, MDS and overall maintenance, administration
of the cluster.

Commands
========

auth
----

Manage authentication keys. It is used for adding, removing, exporting
or updating of authentication keys for a particular entity such as a Monitor or
OSD. It accepts the following additional subcommands.

Subcommand ``add`` adds authentication info for a particular entity from input
file, or random key if no input is given and/or any caps specified in the command.

Usage::

	  ceph auth add [--key-type=<cipher>] <entity> {<caps> [<caps>...]}

No key information is output. If ``--key-type`` is omitted, the cluster's preferred cipher is used.

Subcommand ``caps`` updates caps for ``name`` from caps specified in the command.

Usage::

    ceph auth caps <entity> <caps> [<caps>...]

Subcommand ``del`` deletes all caps for ``name``.

Usage::

    ceph auth del <entity>

Subcommand ``export`` writes keyring for requested entity, or master keyring if
none given.

Usage::

    ceph auth export {<entity>}

Subcommand ``get`` writes keyring file with requested key.

Usage::

    ceph auth get <entity>

Subcommand ``get-key`` displays requested key.

Usage::

    ceph auth get-key <entity>

Subcommand ``get-or-create`` adds authentication info for a particular entity
from input file, or random key if no input given and/or any caps specified in the
command.

Usage::

	  ceph auth get-or-create [--key-type=<cipher>] <entity> {<caps> [<caps>...]}

The output is the new key in the ``.ini`` file format. If ``--key-type`` is omitted, the cluster's preferred cipher is used.

Subcommand ``get-or-create-key`` gets or adds key for ``name`` from system/caps
pairs specified in the command.  If key already exists, any given caps must match
the existing caps for that key.

Usage::

    ceph auth get-or-create-key <entity> {<caps> [<caps>...]}

The output is the new key in plain text. If ``--key-type`` is omitted, the cluster's preferred cipher is used.

Subcommand ``import`` reads keyring from input file.

Usage::

    ceph auth import

Subcommand ``ls`` lists authentication state.

Usage::

    ceph auth ls

Subcommand ``print-key`` displays requested key.

Usage::

    ceph auth print-key <entity>

Subcommand ``print_key`` displays requested key.

Usage::

	  ceph auth print_key <entity>

Subcommand ``rotate`` rotates the key for the given entity.

Usage::

	ceph auth rotate [--key-type=<cipher>] <entity>

The output is the new key in the ``.ini`` file format. If ``--key-type`` is omitted, the cluster's preferred cipher is used.

Subcommand ``dump-keys`` dumps the entire key database including rotating service keys.

Usage::

	ceph --format=json auth dump-keys

The output format must be ``json`` or ``json-pretty``.

Subcommand ``wipe-rotating-service-keys`` wipes all rotating service keys and forces the Monitors to refresh all keys. **Do not** run this command without understanding its full effects and purpose. Consult the Ceph documentation for more information.

Usage::

	ceph auth wipe-rotating-service-keys


config
------

Configure the cluster. By default, Ceph daemons and clients retrieve their
configuration options from the Monitors when they start, and are updated when
tracked options are changed at runtime. It accepts the following additional
subcommands.

Subcommand ``dump`` to dump all options for the cluster

Usage::

    ceph config dump

Subcommand ``ls`` to list all option names for the cluster

Usage::

    ceph config ls

Subcommand ``help`` to describe the specified configuration option

Usage::

    ceph config help <option>

Subcommand ``get`` to dump the option(s) for the specified entity.

Usage::

    ceph config get <who> {<option>}

Subcommand ``show`` to display the running configuration of the specified
entity. Please note, unlike ``get``, which only shows the options managed
by Monitor, ``show`` displays all the configurations being actively used.
These options are pulled from several sources, for instance, the compiled-in
default value, the Monitor's configuration database, ``ceph.conf`` file on
the host. The options can even be overridden at runtime. So, there is a chance
that the configuration options in the output of ``show`` could be different
from those in the output of ``get``.

Usage::

    ceph config show {<who>}

Subcommand ``show-with-defaults`` to display the running configuration along
with the compiled-in defaults of the specified entity

Usage::

    ceph config show-with-defaults {<who>}

Subcommand ``set`` to set an option for one or more specified entities

Usage::

    ceph config set <who> <option> <value> {--force}

Subcommand ``rm`` to clear an option for one or more entities

Usage::

    ceph config rm <who> <option>

Subcommand ``log`` to show recent history of central config changes. If the `count` argument
is omitted the last ten entries are shown.

Usage::

    ceph config log {<count>}

Subcommand ``reset`` to revert configuration to the specified historical version

Usage::

    ceph config reset <version>


Subcommand ``assimilate-conf`` to assimilate options from stdin, and return a
new, minimal conf file

Usage::

    ceph config assimilate-conf -i <input-config-path> > <output-config-path>
    ceph config assimilate-conf < <input-config-path>

Subcommand ``generate-minimal-conf`` to generate a minimal ``ceph.conf`` file,
which can be used for bootstrapping a daemon or a client.

Usage::

    ceph config generate-minimal-conf > <minimal-config-path>


config-key
----------

Manage configuration key. Config-key is a general purpose key/value service
provided by the Monitors. This service is mainly used by Ceph tools and daemons
for persisting various settings. Among which, Manager modules use it for
storing their options. It accepts the following additional subcommands.

Subcommand ``rm`` deletes configuration key.

Usage::

    ceph config-key rm <key>

Subcommand ``exists`` checks for configuration keys existence.

Usage::

    ceph config-key exists <key>

Subcommand ``get`` gets the configuration key.

Usage::

    ceph config-key get <key>

Subcommand ``ls`` lists configuration keys.

Usage::

    ceph config-key ls

Subcommand ``dump`` dumps configuration keys and values.

Usage::

    ceph config-key dump

Subcommand ``set`` puts configuration key and value.

Usage::

    ceph config-key set <key> {<val>}

.. _man-ceph-daemon:

daemon
------

Submit admin-socket commands.

Usage::

    ceph daemon {<daemon_name>|<socket_path>} {command} ...

Example::

    ceph daemon osd.0 help


daemonperf
----------

Watch performance counters from a Ceph daemon.

Usage::

    ceph daemonperf {<daemon_name>|<socket_path>} [{interval} [{count}]]


df
--

Show cluster's free space status.

Usage::

    ceph df {detail}

.. _ceph features:

features
--------

Show the releases and features of all connected daemons and clients connected
to the cluster, along with the numbers of them in each bucket grouped by the
corresponding features/releases. Each release of Ceph supports a different set
of features, expressed by the features bitmask. New cluster features require
that clients support the feature, or else they are not allowed to connect to
these new features. As new features or capabilities are enabled after an
upgrade, older clients are prevented from connecting.

Usage::

    ceph features

fs
--

Manage CephFS file systems. It accepts the following additional subcommands.

Subcommand ``add_data_pool`` adds a new data pool to the file system. This pool can
be used for file layouts as an alternate location to store the file data.

Usage::

    ceph fs add_data_pool <fs-name> <pool name/id>

Subcommand ``authorize`` creates a new client (if the client doesn't exist
on the cluster) that will be authorized for the given path in ``<fs_name>``.
Pass ``/`` to authorize for the entire file system. ``<perms>`` below can be ``r``,
``rw`` or ``rwp``.

Running it for an existing client can grant the client a new capability
(capability for a different CephFS on the same cluster or for a different
path on the same CephFS). Or it can also change read/write permission in the
capability that client already holds.


Usage::

    ceph fs authorize [--key-type=<cipher>] <fs_name> client.<client_id> <path> <perms> [<path> <perms>...]

The output is the new key in the ``.ini`` file format with caps. If ``--key-type`` is omitted, the cluster's preferred cipher is used.

Subcommand ``dump`` displays the FSMap at the given epoch (default: current).
This includes all file system settings, MDS daemons and the ranks they hold
and list of standby MDS daemons.

Usage::

    ceph fs dump [epoch]

Subcommand ``feature ls`` lists all CephFS features supported by current
version of Ceph.

Usage::

    ceph fs feature ls

Subcommand ``flag set`` sets a global CephFS flag. Right now the only flag
is ``enable_multiple`` which allows multiple CephFSs on a Ceph cluster.

Usage::

    ceph fs flag set <flag-name> <flag-val> --yes-i-really-mean-it

Subcommand ``get`` displays the information about the file system, including settings and
ranks. Information printed here in subset of same information from the
``fs dump`` command.

Usage::

    ceph fs get <fs-name>

Subcommand ``ls`` to list file systems

Usage::

    ceph fs ls

Subcommand ``lsflags`` displays all the flags set on the given file system.

Usage::

    ceph fs lsflags <fs-name>

Subcommand ``new`` to make a new file system using named pools <metadata> and <data>

Usage::

    ceph fs new <fs_name> <metadata> <data>

Subcommand ``rename`` assigns a new name to CephFS and also updates
application tags on the pools of this CephFS.

Usage::

    ceph fs rename <fs-name> <new-fs-name> {--yes-i-really-mean-it}

Subcommand ``required_client_features`` disables a client that doesn't
possess a certain feature from connecting. This subcommand has two
subcommands, one to add a requirement and other to remove the requirement.

Usage::

    ceph fs required_client_features <fs name> add <feature-name>
    ceph fs required_client_features <fs name> rm <feature-name>

Subcommand ``reset`` is used for disaster recovery only: reset to a single-MDS
map

Usage::

    ceph fs reset <fs_name> {--yes-i-really-mean-it}

Subcommand ``rm`` to disable the named file system

Usage::

    ceph fs rm <fs_name> {--yes-i-really-mean-it}

Subcommand ``rm_data_pool``  removes the specified pool from the file system's list of
data pools. File data on this pool will become unavailable. Default data pool
cannot be removed.

Usage::

    ceph fs rm_data_pool <fs-name> <pool name/id>

Subcommand ``set`` sets or updates a file system setting value for the given file system name.

Usage::

    ceph fs set <fs-name> <fs-setting> <value>

Subcommand ``swap`` swaps the names of two Ceph file system and updates
application tags on the pool of the file systems accordingly. Optionally,
FSIDs of the filesystems can also be swapped along with names by passing
``--swap-fscids``.

Usage::

    ceph fs swap <fs1-name> <fs1-id> <fs2-name> <fs2-id> [--swap-fscids] {--yes-i-really-meant-it}

fsid
----

Show cluster's FSID/UUID.

Usage::

    ceph fsid


health
------

Show cluster's health.

Usage::

    ceph health {detail}


heap
----

Show heap usage info (available only if compiled with TCMalloc).

Usage::

    ceph tell <name (type.id)> heap dump|start_profiler|stop_profiler|stats

Subcommand ``release`` to make TCMalloc to releases no-longer-used memory back
to the kernel at once.

Usage::

    ceph tell <name (type.id)> heap release

Subcommand ``(get|set)_release_rate`` gets or sets the TCMalloc memory release rate. TCMalloc releases
no-longer-used memory back to the kernel gradually. The rate controls how quickly this happens.
Increase this setting to make TCMalloc return unused memory more frequently. 0 means never return
memory to system, 1 means wait for 1000 pages after releasing a page to system. It is ``1.0`` by default.

Usage::

    ceph tell <name (type.id)> heap get_release_rate|set_release_rate {<val>}

injectargs
----------

Inject configuration arguments into Monitor.

Usage::

    ceph injectargs <injected_args> [<injected_args>...]


log
---

Log supplied text to the Monitor log.

Usage::

    ceph log <logtext> [<logtext>...]


mds
---

Perform metadata server configuration and administration. It accepts the following
additional subcommands.

Subcommand ``compat`` manages compatible features. It accepts the following additional
subcommands.

Subcommand ``rm_compat`` removes compatible feature.

Usage::

    ceph mds compat rm_compat <int[0-]>

Subcommand ``rm_incompat`` removes incompatible feature.

Usage::

    ceph mds compat rm_incompat <int[0-]>

Subcommand ``show`` shows MDS compatibility settings.

Usage::

    ceph mds compat show

Subcommand ``fail`` forces MDS to status fail.

Usage::

    ceph mds fail <role|gid>

Subcommand ``rm`` removes an inactive MDS.

Usage::

    ceph mds rm <int[0-]> <name> (type.id)>

Subcommand ``rmfailed`` removes a failed MDS.

Usage::

    ceph mds rmfailed <int[0-]>

Subcommand ``set_state`` sets MDS state of <gid> to <numeric-state>.

Usage::

    ceph mds set_state <int[0-]> <int[0-20]>

Subcommand ``stat`` shows MDS status.

Usage::

    ceph mds stat

Subcommand ``repaired`` mark a damaged MDS rank as no longer damaged.

Usage::

    ceph mds repaired <role>

mon
---

Perform Monitor configuration and administration. It accepts the following additional
subcommands.

Subcommand ``add`` adds new Monitor named <name> at <addr>.

Usage::

    ceph mon add <name> <IPaddr[:port]>

Subcommand ``dump`` dumps formatted monmap (optionally from epoch)

Usage::

    ceph mon dump {<int[0-]>}

Subcommand ``getmap`` gets monmap.

Usage::

    ceph mon getmap {<int[0-]>}

Subcommand ``enable_stretch_mode`` enables stretch mode, changing the peering
rules and failure handling on all pools. It sets every pool to two zones, as
``ceph osd pool set <pool> num_zones 2`` does. A stretched pool's ``min_size``
applies to each zone: for a given PG to successfully peer and be marked
active, ``min_size`` OSDs will now need to be active in each of the two CRUSH
buckets of type <dividing_bucket>. The command also sets the pool creation
defaults ``osd_pool_default_num_zones`` to 2, ``osd_pool_default_size`` to 2
and ``osd_pool_default_zone_failure_domain`` to <dividing_bucket>, so that new
pools are stretched too. It fails, and changes nothing, if a legacy
erasure-coded pool or an individual stretch pool (see ``osd pool stretch set``)
exists. On a cluster with no pools, it puts only the Monitors in stretch
mode and sets the defaults; the OSDMap follows when the first pool with two
zones is created. See "Stretch Clusters" in the Ceph documentation.

<tiebreaker_mon> is the tiebreaker Monitor to use if a network split happens.
This parameter is optional. If not supplied, the system will automatically
select a Monitor that is not in either data zone. If there are multiple
Monitors outside the data zones, automatic selection will fail and you must
explicitly specify the tiebreaker Monitor. Because <tiebreaker_mon> is the
first positional parameter, <new_crush_rule> and <dividing_bucket> must be
given by name when it is not supplied.

<dividing_bucket> is the bucket type across which to stretch.
This will typically be ``datacenter`` or other CRUSH hierarchy bucket type that
denotes physically or logically distant subdivisions.

<new_crush_rule> will be set as CRUSH rule for all replicated pools, which get
two replicas in each zone. It is optional: without it, each replicated pool
gets a CRUSH rule generated for it over <dividing_bucket>. Erasure-coded pools
get CRUSH rules of their own.
A pool that already has two zones is left unchanged, unless it is a replicated
pool without two replicas in each zone.

Usage::

    ceph mon enable_stretch_mode {<tiebreaker_mon>} {<new_crush_rule>} <dividing_bucket>

    ceph mon enable_stretch_mode {--new_crush_rule <new_crush_rule>}
    --dividing_bucket <dividing_bucket>

Subcommand ``disable_stretch_mode`` disables stretch mode. It sets every
stretched pool to one zone, as ``ceph osd pool set <pool> num_zones 1`` does.
Stretched replicated pools get three replicas and <crush_rule>, or the default
CRUSH rule if <crush_rule> is not supplied. Erasure-coded pools get single-zone
CRUSH rules of their own; this can make some of their PGs unavailable (see
"Unstretching an Erasure-Coded Pool Without Migration" in the Ceph
documentation). The command also
sets ``osd_pool_default_num_zones`` to 1 and ``osd_pool_default_size``, the
replicas in each zone, to 3, replacing any earlier value, as
``enable_stretch_mode`` does. Stretch mode is also disabled when the last pool
with more than one zone is deleted or set to one zone; this does not change the
pool creation defaults.

Usage::

    ceph mon disable_stretch_mode {<crush_rule>} --yes-i-really-mean-it

Subcommand ``remove`` removes Monitor named <name>.

Usage::

    ceph mon remove <name>

Subcommand ``stat`` summarizes Monitor status.

Usage::

    ceph mon stat

Subcommand ``set`` sets various Monitor map settings.

Usage::

	ceph mon set <name> <value>

Valid names include ``auth_service_cipher``, ``auth_allowed_ciphers``, and
``auth_preferred_cipher``. The meaning of these settings and the valid values
are as described in :manpage:`monmaptool(8)`.

Subcommand ``set_location`` sets the CRUSH location of Monitor <name> to
<args>, given as <bucket-type>=<bucket-name> pairs, for example
``datacenter=dc1``. Stretch mode uses the location of each Monitor.

Usage::

    ceph mon set_location <name> <args> [<args>...]

Subcommand ``set_new_tiebreaker`` makes Monitor <name> the stretch mode
tiebreaker. <name> must have a location (see ``set_location``) in a bucket of
the stretch mode dividing bucket type that holds no other Monitor except the
current tiebreaker. The previous tiebreaker Monitor is not removed.

Usage::

    ceph mon set_new_tiebreaker <name>


mgr
---

Ceph Manager daemon configuration and management.

Subcommand ``dump`` dumps the latest MgrMap, which describes the active
and standby Manager daemons.

Usage::

    ceph mgr dump

Subcommand ``fail`` will mark a Manager daemon as failed, removing it
from the Manager map. Without a name, it fails the active Manager daemon.
If the failed daemon is the active Manager daemon, a standby will take its
place.

Usage::

    ceph mgr fail [<name>]

Subcommand ``module ls`` lists the Manager modules (plugins) and shows which
are always on, which are enabled, and which are disabled.

Usage::

    ceph mgr module ls

Subcommand ``module enable`` will enable a Manager module.  Available modules
are included in MgrMap and visible via ``mgr dump``.

Usage::

    ceph mgr module enable <module>

Subcommand ``module disable`` will disable an active Manager module. It
refuses to disable an always-on module; see ``module force disable``.

Usage::

    ceph mgr module disable <module>

Subcommand ``module force disable`` will disable an always-on Manager module.
Because this disables operations and removes commands that other Ceph tools
expect, the command requires ``--yes-i-really-mean-it``. Subcommand ``module
enable`` turns the module back on.

Usage::

    ceph mgr module force disable <module> --yes-i-really-mean-it

Subcommand ``metadata`` will report metadata about all Manager daemons or, if
the name is specified, a single Manager daemon.

Usage::

    ceph mgr metadata [name]

Subcommand ``versions`` will report a count of running daemon versions.

Usage::

    ceph mgr versions

Subcommand ``count-metadata`` will report a count of any daemon metadata field.

Usage::

    ceph mgr count-metadata <field>

.. _ceph-admin-osd:

osd
---

Perform OSD configuration and administration. It accepts the following additional
subcommands.

Subcommand ``blocklist`` manage blocklisted clients. It accepts the following additional
subcommands.

Subcommand ``add`` add <addr> to blocklist (optionally until <expire> seconds
from now)

Usage::

    ceph osd blocklist add <EntityAddr> {<float[0.0-]>}

Subcommand ``ls`` show blocklisted clients

Usage::

    ceph osd blocklist ls

Subcommand ``rm`` remove <addr> from blocklist

Usage::

    ceph osd blocklist rm <EntityAddr>

Subcommand ``blocked-by`` prints a histogram of which OSDs are blocking their peers

Usage::

    ceph osd blocked-by

Subcommand ``create`` creates new OSD (with optional UUID and ID).

This command is deprecated. Use ``ceph osd new`` instead.

Usage::

    ceph osd create {<uuid>} {<id>}

Subcommand ``new`` can be used to create a new OSD or to recreate a previously
destroyed OSD with a specific *id*. The new OSD will have the specified *uuid*,
and the command expects a JSON file containing the base64 CephX key for auth
entity *client.osd.<id>*, as well as optional base64 CephX key for dm-crypt
lockbox access and a dm-crypt key. Specifying a dm-crypt key requires specifying
the accompanying lockbox CephX key.

Usage::

    ceph osd new {<uuid>} {<id>} -i {<params.json>}

The parameters JSON file is optional but if provided, is expected to maintain
a form of the following format::

    {
        "cephx_secret": "AQBWtwhZdBO5ExAAIDyjK2Bh16ZXylmzgYYEjg==",
        "crush_device_class": "myclass"
    }

Or::

    {
        "cephx_secret": "AQBWtwhZdBO5ExAAIDyjK2Bh16ZXylmzgYYEjg==",
        "cephx_lockbox_secret": "AQDNCglZuaeVCRAAYr76PzR1Anh7A0jswkODIQ==",
        "dmcrypt_key": "<dm-crypt key>",
        "crush_device_class": "myclass"
    }

Or::

    {
        "crush_device_class": "myclass"
    }

The "crush_device_class" property is optional. If specified, it will set the
initial CRUSH device class for the new OSD.


Subcommand ``crush`` is used for CRUSH management. It accepts the following additional
subcommands.

Subcommand ``add`` adds or updates CRUSH map position and weight for <name> with
<weight> and location <args>.

Usage::

    ceph osd crush add <osdname (id|osd.id)> <float[0.0-]> <args> [<args>...]

Subcommand ``add-bucket`` adds no-parent (probably root) CRUSH bucket <name> of
type <type>.

Usage::

    ceph osd crush add-bucket <name> <type>

Subcommand ``create-or-move`` creates entry or moves existing entry for <name>
<weight> at/to location <args>.

Usage::

    ceph osd crush create-or-move <osdname (id|osd.id)> <float[0.0-]> <args> [<args>...]

Subcommand ``dump`` dumps CRUSH map.

Usage::

    ceph osd crush dump

Subcommand ``get-tunable`` get CRUSH tunable straw_calc_version

Usage::

    ceph osd crush get-tunable straw_calc_version

Subcommand ``link`` links existing entry for <name> under location <args>.

Usage::

    ceph osd crush link <name> <args> [<args>...]

Subcommand ``move`` moves existing entry for <name> to location <args>.

Usage::

    ceph osd crush move <name> <args> [<args>...]

Subcommand ``remove`` removes <name> from CRUSH map (everywhere, or just at
<ancestor>).

Usage::

    ceph osd crush remove <name> {<ancestor>}

Subcommand ``rename-bucket`` renames bucket <srcname> to <dstname>

Usage::

    ceph osd crush rename-bucket <srcname> <dstname>

Subcommand ``reweight`` change <name>'s weight to <weight> in CRUSH map.

Usage::

    ceph osd crush reweight <name> <float[0.0-]>

Subcommand ``reweight-all`` recalculate the weights for the tree to
ensure they sum correctly

Usage::

    ceph osd crush reweight-all

Subcommand ``reweight-subtree`` changes all leaf items beneath <name>
to <weight> in CRUSH map

Usage::

    ceph osd crush reweight-subtree <name> <weight>

Subcommand ``rm`` removes <name> from CRUSH map (everywhere, or just at
<ancestor>).

Usage::

    ceph osd crush rm <name> {<ancestor>}

Subcommand ``rule`` is used for creating CRUSH rules. It accepts the following additional
subcommands.

Subcommand ``create-erasure`` creates CRUSH rule <name> for erasure-coded pool
created with <profile> (default default). With <num_zones> (default 1) greater
than 1, the rule places k+m shards in each of <num_zones> buckets of the
profile's ``crush-zone-failure-domain`` type, or of
``osd_pool_default_zone_failure_domain`` if the profile does not set one.

Usage::

    ceph osd crush rule create-erasure <name> {<profile>} {<num_zones>}

Subcommand ``create-replicated`` creates CRUSH rule <name> for replicated pools
to start from <root>, replicate across buckets of type <type>, and use only
devices of class <class> if it is supplied.

Usage::

    ceph osd crush rule create-replicated <name> <root> <type> {<class>}

Subcommand ``create-simple`` creates CRUSH rule <name> to start from <root>,
replicate across buckets of type <type>, using a choose mode of <firstn|indep>
(default firstn; indep best for erasure-coded pools).

Usage::

    ceph osd crush rule create-simple <name> <root> <type> {firstn|indep}

Subcommand ``dump`` dumps CRUSH rule <name> (default all).

Usage::

    ceph osd crush rule dump {<name>}

Subcommand ``ls`` lists CRUSH rules.

Usage::

    ceph osd crush rule ls

Subcommand ``ls-by-class`` lists the CRUSH rules that use device class <class>.

Usage::

    ceph osd crush rule ls-by-class <class>

Subcommand ``rename`` renames CRUSH rule <srcname> to <dstname>.

Usage::

    ceph osd crush rule rename <srcname> <dstname>

Subcommand ``rm`` removes CRUSH rule <name>.

Usage::

    ceph osd crush rule rm <name>

Subcommand ``set`` used alone, sets CRUSH map from input file.

Usage::

    ceph osd crush set

Subcommand ``set`` with osdname/osd.id update CRUSH map position and weight
for <name> to <weight> with location <args>.

Usage::

    ceph osd crush set <osdname (id|osd.id)> <float[0.0-]> <args> [<args>...]

Subcommand ``set-tunable`` set CRUSH tunable <tunable> to <value>.  The only
tunable that can be set is straw_calc_version.

Usage::

    ceph osd crush set-tunable straw_calc_version <value>

Subcommand ``show-tunables`` shows current CRUSH tunables.

Usage::

    ceph osd crush show-tunables

Subcommand ``tree`` shows the CRUSH buckets and items in a tree view.

Usage::

    ceph osd crush tree

Subcommand ``tunables`` sets CRUSH tunables values to <profile>.

Usage::

    ceph osd crush tunables legacy|argonaut|bobtail|firefly|hammer|optimal|default

Subcommand ``unlink`` unlinks <name> from CRUSH map (everywhere, or just at
<ancestor>).

Usage::

    ceph osd crush unlink <name> {<ancestor>}

Subcommand ``df`` shows OSD utilization

Usage::

    ceph osd df {plain|tree}

Subcommand ``deep-scrub`` initiates deep scrub on specified OSD.

Usage::

    ceph osd deep-scrub <who>

Subcommand ``down`` sets OSD(s) <id> [<id>...] down.

Usage::

    ceph osd down <ids> [<ids>...]

Subcommand ``dump`` prints summary of OSD map.

Usage::

    ceph osd dump {<int[0-]>}

Subcommand ``erasure-code-profile`` is used for managing the erasure code
profiles. It accepts the following additional subcommands.

Subcommand ``get`` gets erasure code profile <name>.

Usage::

    ceph osd erasure-code-profile get <name>

Subcommand ``ls`` lists all erasure code profiles.

Usage::

    ceph osd erasure-code-profile ls

Subcommand ``rm`` removes erasure code profile <name>.

Usage::

    ceph osd erasure-code-profile rm <name>

Subcommand ``set`` creates erasure code profile <name> with [<key[=value]> ...]
pairs. A profile that no pool uses can be changed by setting it again. Changing
a profile that a pool uses needs ``--yes-i-really-mean-it`` (IT IS RISKY: it can
corrupt the pool's data). ``--force`` allows a ``stripe_unit`` that is not a
multiple of 4096 bytes, which ``osd pool create`` then accepts only with
``--yes-i-really-mean-it``, and, together with ``--yes-i-really-mean-it``, a
``blaum_roth`` ``w`` for which ``w+1`` is not prime.

Usage::

    ceph osd erasure-code-profile set <name> {<profile> [<profile>...]}
    {--force} {--yes-i-really-mean-it}

Subcommand ``find`` find OSD <id> in the CRUSH map and shows its location.

Usage::

    ceph osd find <int[0-]>

Subcommand ``getcrushmap`` gets CRUSH map.

Usage::

    ceph osd getcrushmap {<int[0-]>}

Subcommand ``getmap`` gets OSD map.

Usage::

    ceph osd getmap {<int[0-]>}

Subcommand ``getmaxosd`` shows largest OSD ID.

Usage::

    ceph osd getmaxosd

Subcommand ``in`` sets OSD(s) <id> [<id>...] in.

Usage::

    ceph osd in <ids> [<ids>...]

Subcommand ``lost`` marks OSD as permanently lost. THIS DESTROYS DATA IF NO
MORE REPLICAS EXIST, BE CAREFUL.

Usage::

    ceph osd lost <int[0-]> {--yes-i-really-mean-it}

Subcommand ``ls`` shows all OSD IDs.

Usage::

    ceph osd ls {<int[0-]>}

Subcommand ``lspools`` lists pools.

Usage::

    ceph osd lspools {<int>}

Subcommand ``map`` finds PG for <object> in <pool>.

Usage::

    ceph osd map <poolname> <objectname>

Subcommand ``metadata`` fetches metadata for OSD <id> (default all).

Usage::

    ceph osd metadata {<int[0-]>}

Subcommand ``out`` sets OSD(s) <id> [<id>...] out.

Usage::

    ceph osd out <ids> [<ids>...]

Subcommand ``ok-to-stop`` checks whether the list of OSD(s) can be
stopped without immediately making data unavailable.  That is, all
data should remain readable and writeable, although data redundancy
may be reduced as some PGs may end up in a degraded (but active)
state.  It will return a success code if it is okay to stop the
OSD(s), or an error code and informative message if it is not or if no
conclusion can be drawn at the current time.  When ``--max <num>`` is
provided, up to <num> OSDs IDs will return (including the provided
OSDs) that can all be stopped simultaneously.  This allows larger sets
of stoppable OSDs to be generated easily by providing a single
starting OSD and a max.  Additional OSDs are drawn from adjacent locations
in the CRUSH hierarchy.

Usage::

    ceph osd ok-to-stop <id> [<ids>...] [--max <num>]

Subcommand ``ok-to-upgrade`` determines a safe set of OSDs found within the
specified CRUSH bucket to upgrade simultaneously without impacting cluster
data availability and with all data remaining readable and writeable. Data
redundancy may be reduced with some PGs in degraded (but active) state. The
command checks the Ceph version running on the OSDs against the specified
version and filters those still needing upgrade. The command returns a
success code if it finds a safe set of OSD(s) to upgrade and shows the list
of OSD(s) in the response, or an error code and informative message otherwise
or if no conclusion can be drawn.

The CRUSH bucket types passed to the command can be one of 'rack', 'chassis',
'host' or 'osd'. This restriction is to avoid performance issues with larger
failure domains where the number of OSDs to check could be very high and to
help manage failures if any during upgrades.

The expected format of the option ``<new_ceph_version_short>`` is the short form
of the Ceph version string. The version string format is similar to the value of
``ceph_version_short`` key seen in the output of the ``ceph osd metadata <id>``
command where ``id`` is the OSD number.

When ``--max <num>`` is provided, the command returns up to ``<num>`` OSD IDs
from the specified CRUSH bucket that can be safely stopped for simultaneous
upgrade. This is useful when only a subset of OSDs within the bucket needs to be
upgraded for performance or other reasons.

The command automatically determines a safe set of OSDs to upgrade found in the
provided CRUSH bucket. If not all OSDs in the CRUSH bucket can be upgraded
simultaneously, the command uses the config option
``mgr_osd_upgrade_check_convergence_factor`` to progressively reduce the set of
OSDs to check until a safe set is found. Note that the default value is on the
higher side to help determine an optimal set of OSDs to upgrade. A higher
convergence factor will help maximize the number of OSDs to upgrade at the cost
of more iterations and time to find the set. The converse is true if a lower
convergence factor is used. A lower value should be used only if the command is
sluggish to respond.

Note that this command leverages the underlying logic of the ``ok-to-stop``
command. The key difference is that the ``ok-to-upgrade`` command operates
strictly on the OSDs within the CRUSH bucket and, if possible, meets the
``--max`` criteria when specified.

Usage::

    ceph osd ok-to-upgrade <crush_bucket_name> <new_ceph_version_short> [--max <num>]

Subcommand ``pause`` pauses OSD.

Usage::

    ceph osd pause

Subcommand ``perf`` prints dump of OSD perf summary stats.

Usage::

    ceph osd perf

Subcommand ``pg-temp`` set pg_temp mapping pgid:[<id> [<id>...]] (developers
only).

Usage::

    ceph osd pg-temp <pgid> {<id> [<id>...]}

Subcommand ``force-create-pg`` forces creation of PG <pgid>.

Usage::

    ceph osd force-create-pg <pgid>

Subcommand ``force_healthy_stretch_mode`` ends recovery stretch mode at once,
so that PGs again need OSDs in both zones to peer. PGs may become inactive
until backfill completes. It fails if the cluster is not in recovery stretch
mode.

Usage::

    ceph osd force_healthy_stretch_mode --yes-i-really-mean-it

Subcommand ``force_recovery_stretch_mode`` moves the cluster from degraded
stretch mode to recovery stretch mode, which normally happens by itself when
the lost zone returns. Run it only in degraded stretch mode, when the Monitors
of every zone are up.

Usage::

    ceph osd force_recovery_stretch_mode --yes-i-really-mean-it


Subcommand ``pool`` is used for managing data pools. It accepts the following additional
subcommands.

Subcommand ``create`` creates pool. Parameters that are not given take their
defaults from the ``osd_pool_default_*`` options (see ``osd pool default
get``). See "Pools" in the Ceph documentation for details.

Usage::

    ceph osd pool create <poolname> {<int[0-]>} {<int[0-]>} {replicated}
    {<rule>} {<int[0-]>} {<options>...}

    ceph osd pool create <poolname> {<int[0-]>} {<int[0-]>} erasure
    {<erasure_code_profile>} {<rule>} {<int[0-]>} {<options>...}

where <options> are any of::

    {--size <int[0-]>} {--replica <int[1-]>} {--min_size <int[1-]>}
    {--num_zones <int[1-]>} {--k <int[2-]>} {--m <int[1-]>}
    {--crush_rule <rule>} {--root <root>} {--zone_failure_domain <type>}
    {--osd_failure_domain <type>} {--class <class>} {--no-class}
    {--pg_num_min <int[0-]>} {--pg_num_max <int[0-]>}
    {--pg_autoscale_mode <on|off|warn>} {--bulk}
    {--target_size_bytes <int[0-]>} {--target_size_ratio <float[0.0-]>}
    {--force-pg-limit} {--crimson} {--enable-ec-optimizations}
    {--yes-i-really-mean-it}

The positional parameters are pg_num, pgp_num and the pool type (default
``osd_pool_default_type``), then the CRUSH rule and expected_num_objects for a
replicated pool, or the erasure code profile, the CRUSH rule and
expected_num_objects for an erasure-coded pool. Each can also be given by
name, for example
``--pg_num 32 --pool_type erasure --erasure_code_profile myprofile``, and the
CRUSH rule as ``--crush_rule``.

``--num_zones`` is the number of zones (1 or 2), each holding a full copy of
the pool. ``--replica`` is the number of copies in each zone of a replicated
pool (1 to 10). ``--size`` is the legacy form of ``--replica`` for a replicated
pool of one zone; it cannot be given with ``--replica`` or with more than one
zone, except that without ``--num_zones`` a multiple of the default
``num_zones`` gives a pool over those zones that many copies in all.
``--min_size`` is the number of OSDs that a PG needs active in each zone.

``--k`` and ``--m``, given together, are the data and coding shards in each zone
of an erasure-coded pool. They cannot be given with an erasure code profile: an
erasure-coded pool that names no profile gets one of its own, made from the
``default`` profile, ``--k``, ``--m`` and the CRUSH options given.

``--root``, ``--zone_failure_domain``, ``--osd_failure_domain`` and ``--class``
set where the CRUSH rule generated for the pool places it. ``--no-class`` gives
the pool no device class, overriding any it would otherwise inherit, and cannot
be given with ``--class``. They cannot be given with a CRUSH rule or an erasure
code profile. A replicated pool accepts ``--root``, ``--osd_failure_domain``,
``--class`` and ``--no-class`` with any number of zones (a one-zone pool gets a
rule of its own, unless the default rule already places it so);
``--zone_failure_domain`` needs more than one zone.

``--pg_num_min``, ``--pg_num_max``, ``--pg_autoscale_mode``, ``--bulk``,
``--target_size_bytes`` and ``--target_size_ratio`` set the pool's PG
autoscaler properties. ``--force-pg-limit`` creates the pool even if it exceeds
``mon_max_pg_per_osd``. ``--crimson`` creates a pool for Crimson OSDs
(experimental). ``--enable-ec-optimizations`` enables the erasure code
optimizations of an erasure-coded pool. ``--yes-i-really-mean-it`` allows a pool
name that begins with a dot, and an erasure code profile whose ``stripe_unit``
is not a multiple of 4096 bytes for a pool in one zone.

Subcommand ``default get`` shows the defaults that ``osd pool create`` uses,
and where each of them comes from.

Usage::

    ceph osd pool default get

Subcommand ``default set`` sets the template that ``osd pool create`` uses for
every pool created afterwards. It
takes the parameters of ``osd pool create`` except ``--size``, all given by
name, and writes them to the ``global`` section of the configuration database;
``--replica`` is written to ``osd_pool_default_size``, and ``--k`` and ``--m``
change the ``default`` erasure code profile instead. While the default pool type
is ``erasure``, ``--root``, ``--zone_failure_domain``, ``--osd_failure_domain``,
``--class`` and ``--no-class`` change the ``default`` profile instead. It never
changes an existing pool. It refuses defaults that fail the checks that ``osd pool create``
makes on its parameters, such as ``--k`` and ``--m`` for a replicated default
type, and values that a ``mon`` section of the configuration database or a
Monitor's local configuration would override. ``--crush_rule`` must
name a replicated rule, and ``--crush_rule none`` sets
``osd_pool_default_crush_rule`` back to -1. A default of one copy needs
``mon_allow_pool_size_one`` and ``--yes-i-really-mean-it``. See "Pool Creation
Defaults" in the Ceph documentation.

Usage::

    ceph osd pool default set {--pool_type <replicated|erasure>}
    {--num_zones <int[1-]>} {--crush_rule <rule>}
    {--zone_failure_domain <type>} {--osd_failure_domain <type>}
    {--root <root>} {--class <class>} {--no-class}
    {--replica <int[1-]>} {--min_size <int[0-]>}
    {--k <int[2-]>} {--m <int[1-]>} {--pg_num <int[1-]>}
    {--pgp_num <int[0-]>} {--pg_autoscale_mode <on|off|warn>} {--bulk}
    {--crimson} {--yes-i-really-mean-it}

Subcommand ``migrate`` migrates a pool's RADOS objects to a new pool. The new
pool acquires the original pool's user-visible name. The original pool is
renamed automatically and is by default not displayed to the user. It takes the
parameters of ``create``, and those not given take their defaults, as for
``create``. ``--inherit-params``, which takes no other parameter, instead gives
the new pool every setting of the original pool, its zones included. A
migration to the layout that the pool already has needs
``--yes-i-really-mean-it``.

Usage::

    ceph osd pool migrate <poolname> {<int[0-]>} {<int[0-]>} {replicated|erasure}
    {<erasure_code_profile>} {<rule>} {<int[0-]>} {<options>...}

Subcommand ``delete`` deletes pool. It also deletes the pool's CRUSH rule if no
other pool uses it, unless it is the default replicated rule, and the erasure
code profile of an erasure-coded pool if no other pool uses it, unless it is
``default``. Deleting the last pool with more than one zone disables stretch
mode, but does not change the pool creation defaults.

Usage::

    ceph osd pool delete <poolname> {<poolname>} {--yes-i-really-really-mean-it}

Subcommand ``get`` gets pool parameter <var>.

Usage::

    ceph osd pool get <poolname> size|min_size|pg_num|pgp_num|crush_rule|hashpspool|
    nodelete|nopgchange|nosizechange|write_fadvise_dontneed|noscrub|
    nodeep-scrub|bulk|fast_read|pg_autoscale_mode|pg_autoscale_bias|pg_num_min|
    pg_num_max|target_size_bytes|target_size_ratio|compression_mode|
    compression_algorithm|compression_required_ratio|compression_min_blob_size|
    compression_max_blob_size|csum_type|csum_min_block|csum_max_block|
    scrub_min_interval|scrub_max_interval|deep_scrub_interval|scrub_priority|
    recovery_priority|recovery_op_priority|dedup_tier|dedup_chunk_algorithm|
    dedup_cdc_chunk_size|fingerprint_algorithm|pct_update_delay|supports_omap|
    use_gmt_hitset|crimson_allow_pg_merge

Only for tiered pools::

    ceph osd pool get <poolname> hit_set_type|hit_set_period|hit_set_count|hit_set_fpp|
    target_max_objects|target_max_bytes|cache_target_dirty_ratio|cache_target_dirty_high_ratio|
    cache_target_full_ratio|cache_min_flush_age|cache_min_evict_age|
    min_read_recency_for_promote|min_write_recency_for_promote|
    hit_set_grade_decay_rate|hit_set_search_last_n

Only for erasure-coded pools::

    ceph osd pool get <poolname> erasure_code_profile|allow_ec_overwrites|
    allow_ec_optimizations|ec_data_shard_count|ec_coding_shard_count

Only for replicated pools::

    ceph osd pool get <poolname> read_ratio

Use ``all`` to get all pool parameters that apply to the pool's type::

    ceph osd pool get <poolname> all

``num_zones`` is the number of zones that the pool spans, and ``replica`` the
number of copies in each zone of a replicated pool::

    ceph osd pool get <poolname> num_zones|replica

Subcommand ``get-quota`` obtains object or byte limits for pool.

Usage::

    ceph osd pool get-quota <poolname>

Subcommand ``ls`` list pools

Usage::

    ceph osd pool ls {detail} {--show-rule-names} {--show-all}

Display a list of pools. Pass ``--show-all`` to show hidden pools.

With ``detail``, ``--show-rule-names`` renders each pool's CRUSH rule by name
instead of by numeric id in the text output. In the JSON output the numeric
``crush_rule`` field is left as-is and a ``crush_rule_name`` field is added
next to it. If the referenced rule no longer exists, the text output falls back
to the numeric id and the JSON output omits ``crush_rule_name``.

Subcommand ``mksnap`` makes snapshot <snap> in <pool>.

Usage::

    ceph osd pool mksnap <poolname> <snap>

Subcommand ``rename`` renames <srcpool> to <destpool>.

Usage::

    ceph osd pool rename <poolname> <poolname>

Subcommand ``rmsnap`` removes snapshot <snap> from <pool>.

Usage::

    ceph osd pool rmsnap <poolname> <snap>

Subcommand ``set`` sets pool parameter <var> to <val>. The ``hit_set_*``,
``target_max_*``, ``cache_*``, ``min_*_recency_for_promote`` and
``use_gmt_hitset`` variables apply only to tiered pools;
``allow_ec_overwrites``, ``allow_ec_optimizations`` and ``fast_read`` only to
erasure-coded pools; and ``read_ratio`` only to replicated pools.

Usage::

    ceph osd pool set <poolname> size|min_size|pg_num|
    pgp_num|crush_rule|hashpspool|nodelete|nopgchange|nosizechange|
    noscrub|nodeep-scrub|bulk|fast_read|pg_autoscale_mode|pg_autoscale_bias|
    pg_num_min|pg_num_max|target_size_bytes|target_size_ratio|
    compression_mode|compression_algorithm|compression_required_ratio|
    compression_min_blob_size|compression_max_blob_size|csum_type|
    csum_min_block|csum_max_block|scrub_min_interval|scrub_max_interval|
    deep_scrub_interval|scrub_priority|recovery_priority|recovery_op_priority|
    allow_ec_overwrites|allow_ec_optimizations|read_ratio|dedup_tier|
    dedup_chunk_algorithm|dedup_cdc_chunk_size|fingerprint_algorithm|
    pct_update_delay|crimson_allow_pg_merge|
    hit_set_type|hit_set_period|hit_set_count|hit_set_fpp|
    target_max_bytes|target_max_objects|cache_target_dirty_ratio|
    cache_target_dirty_high_ratio|
    cache_target_full_ratio|cache_min_flush_age|cache_min_evict_age|
    min_read_recency_for_promote|min_write_recency_for_promote|use_gmt_hitset|
    write_fadvise_dontneed|hit_set_grade_decay_rate|
    hit_set_search_last_n
    <val> {--yes-i-really-mean-it}

Variable ``num_zones`` sets the number of zones (1 or 2) that the pool spans.
``--crush_rule`` names the pool's new CRUSH rule. ``--replica`` gives the copies
in each zone of a replicated pool, else the pool creation default.
``--zone_failure_domain``, ``--osd_failure_domain``, ``--root``, ``--class`` and
``--no-class`` give the CRUSH rule generated for the pool; those not given are
those of the pool's current rule, or, for the zone failure domain of a rule over
one zone, ``osd_pool_default_zone_failure_domain``. If the current rule cannot
be read, give ``--crush_rule``, or ``--root``, ``--osd_failure_domain`` and
``--class`` or ``--no-class``. These options are accepted only with
``num_zones``, and apply when setting it to 1 as well as 2. Setting an
erasure-coded pool's ``num_zones`` to 1 needs ``--yes-i-really-mean-it``.
Variable ``replica`` sets the number of copies in
each zone of a replicated pool. ``size`` cannot be set for a pool with more
than one zone: set ``replica`` instead. The ``min_size`` of a pool counts the
OSDs that a PG needs active in each zone. Giving a pool another CRUSH rule,
with ``crush_rule``, ``num_zones`` or ``replica``, deletes its previous rule if
no other pool uses it, unless it is the default replicated rule. See "Stretch
Clusters" in the Ceph documentation.

Usage::

    ceph osd pool set <poolname> num_zones 1|2 {--yes-i-really-mean-it}
    {--crush_rule <rule>} {--replica <int[1-]>} {--zone_failure_domain <type>}
    {--osd_failure_domain <type>} {--root <root>} {--class <class>} {--no-class}

    ceph osd pool set <poolname> replica <int[1-]> {--yes-i-really-mean-it}

Subcommand ``set-quota`` sets object or byte limit on pool.

Usage::

    ceph osd pool set-quota <poolname> max_objects|max_bytes <val>

Subcommand ``stats`` obtain stats from all pools, or from specified pool.

Usage::

    ceph osd pool stats {<name>}

Subcommand ``stretch set`` makes a replicated pool an individual stretch pool:
a PG becomes active only when its acting set has OSDs in at least
<peering_crush_bucket_count> buckets of type <peering_crush_bucket_barrier>,
and <peering_crush_bucket_target> limits the OSDs that it takes from one
bucket. Neither may exceed the number of such buckets that <crush_rule> spans.
``--replica`` can be given in place of <size>: the pool's size is then
``replica`` times the number of buckets that <crush_rule> spans. For a pool
over two zones, setting its ``num_zones`` is recommended instead. The command
fails while stretch mode is enabled. The pool's previous CRUSH rule is deleted
if no other pool uses it, unless it is the default replicated rule. See "Pools"
in the Ceph documentation.

Usage::

    ceph osd pool stretch set <poolname> <peering_crush_bucket_count>
    <peering_crush_bucket_target> <peering_crush_bucket_barrier> <crush_rule>
    <size> <min_size>

    ceph osd pool stretch set <poolname> <peering_crush_bucket_count>
    <peering_crush_bucket_target> <peering_crush_bucket_barrier> <crush_rule>
    --min_size <min_size> --replica <replica>

Subcommand ``stretch show`` shows the stretch values of a pool.

Usage::

    ceph osd pool stretch show <poolname>

Subcommand ``stretch unset`` makes an individual stretch pool an ordinary pool
again, with <crush_rule>, <size> and <min_size>; ``--replica`` can be given in
place of <size>. The command fails while stretch mode is enabled. The pool's
previous CRUSH rule is deleted if no other pool uses it, unless it is the
default replicated rule. For an erasure-coded pool with more than one zone, set
its ``num_zones`` to 1 instead.

Usage::

    ceph osd pool stretch unset <poolname> <crush_rule> <size> <min_size>

    ceph osd pool stretch unset <poolname> <crush_rule> --min_size <min_size>
    --replica <replica>

Subcommand ``application`` is used for adding an annotation to the given
pool. By default, the possible applications are object, block, and file
storage (corresponding app-names are "rgw", "rbd", and "cephfs"). However,
there might be other applications as well. Based on the application, there
may or may not be some processing conducted.

Subcommand ``disable`` disables the given application on the given pool.

Usage::

    ceph osd pool application disable <pool-name> <app> {--yes-i-really-mean-it}

Subcommand ``enable`` adds an annotation to the given pool for the mentioned
application.

Usage::

    ceph osd pool application enable <pool-name> <app> {--yes-i-really-mean-it}

Subcommand ``get`` displays the value for the given key that is associated
with the given application of the given pool. Not passing the optional
arguments would display all key-value pairs for all applications for all
pools.

Usage::

    ceph osd pool application get {<pool-name>} {<app>} {<key>}

Subcommand ``rm`` removes the key-value pair for the given key in the given
application of the given pool.

Usage::

    ceph osd pool application rm <pool-name> <app> <key>

Subcommand ``set`` associates or updates, if it already exists, a key-value
pair with the given application for the given pool.

Usage::

    ceph osd pool application set <pool-name> <app> <key> <value>

Subcommand ``primary-affinity`` adjust osd primary-affinity from 0.0 <=<weight>
<= 1.0

Usage::

    ceph osd primary-affinity <osdname (id|osd.id)> <float[0.0-1.0]>

Subcommand ``primary-temp`` sets primary_temp mapping pgid:<id>|-1 (developers
only).

Usage::

    ceph osd primary-temp <pgid> <id>

Subcommand ``repair`` initiates repair on a specified OSD.

Usage::

    ceph osd repair <who>

Subcommand ``reweight`` reweights OSD to 0.0 < <weight> < 1.0.

Usage::

    osd reweight <int[0-]> <float[0.0-1.0]>

Subcommand ``reweightn`` reweights multiple OSDs in a single OSD map epoch.
<weights> is a JSON object mapping OSD IDs to weights, both given as strings.
Each weight is a 16.16 fixed-point integer (``65536`` is 1.0), not a float.

Usage::

    ceph osd reweightn '{"<id>": "<int[0-65536]>", ...}'

Subcommand ``reweight-by-pg`` reweight OSDs by PG distribution
[overload-percentage-for-consideration, default 120].

Usage::

    ceph osd reweight-by-pg {<int[100-]>} {<poolname> [<poolname...]} {--no-increasing}

Subcommand ``reweight-by-utilization`` reweights OSDs by utilization.  It only reweights
outlier OSDs whose utilization exceeds the average, eg. the default 120%
limits reweight to those OSDs that are more than 20% over the average.
[overload-threshold, default 120 [max_weight_change, default 0.05 [max_osds_to_adjust, default 4]]]

Usage::

    ceph osd reweight-by-utilization {<int[100-]> {<float[0.0-]> {<int[0-]>}}} {--no-increasing}

With ``--no-increasing`` (off by default), OSD weights will not be increased
even if an OSD is underutilized. The same flag is accepted by
``test-reweight-by-utilization``.

Subcommand ``rm`` removes OSD(s) <id> [<id>...] from the OSD map.


Usage::

    ceph osd rm <ids> [<ids>...]

Subcommand ``destroy`` marks OSD *id* as *destroyed*, removing its CephX
entity's keys and all of its dm-crypt and daemon-private config key
entries.

This command will not remove the OSD from the CRUSH map, nor will it remove the
OSD from the OSD map. Instead, once the command successfully completes,
the OSD will show marked as *destroyed*.

In order to mark an OSD as destroyed, the OSD must first be marked as
**lost**.

Usage::

    ceph osd destroy <id> {--yes-i-really-mean-it}


Subcommand ``purge`` performs a combination of ``osd destroy``,
``osd rm`` and ``osd crush remove``.

Usage::

    ceph osd purge <id> {--yes-i-really-mean-it}

Subcommand ``safe-to-destroy`` checks whether it is safe to remove or
destroy an OSD without reducing overall data redundancy or durability.
It will return a success code if it is definitely safe, or an error
code and informative message if it is not or if no conclusion can be
drawn at the current time.

Usage::

    ceph osd safe-to-destroy <id> [<ids>...]

Subcommand ``scrub`` initiates scrub on specified OSD.

Usage::

    ceph osd scrub <who>

Subcommand ``set`` sets cluster-wide <flag> by updating the OSD map. More than
one flag may be given in a single command, separated by spaces.
The ``full`` flag is not honored anymore since the Mimic release, and
``ceph osd set full`` is not supported in the Octopus release.

Usage::

    ceph osd set pause|noup|nodown|noout|noin|nobackfill|norebalance|
    norecover|noscrub|nodeep-scrub|notieragent|nosnaptrim|
    pglog_hardlimit|noautoscale [<flag>...]

Subcommand ``setcrushmap`` sets CRUSH map from input file.

Usage::

    ceph osd setcrushmap

Subcommand ``setmaxosd`` sets new maximum OSD value.

Usage::

    ceph osd setmaxosd <int[0-]>

Subcommand ``set-require-min-compat-client`` enforces the cluster to be backward
compatible with the specified client version. This subcommand prevents you from
making any changes (e.g., CRUSH tunables, or using new features) that
would violate the current setting. Please note, This subcommand will fail if
any connected daemon or client is not compatible with the features offered by
the given <version>. To see the features and releases of all clients connected
to cluster, please see `ceph features`_.

Usage::

    ceph osd set-require-min-compat-client <version>

Subcommand ``stat`` prints summary of OSD map.

Usage::

    ceph osd stat

Subcommand ``tier`` is used for managing tiers. It accepts the following additional
subcommands.

Subcommand ``add`` adds the tier <tierpool> (the second one) to base pool <pool>
(the first one).

Usage::

    ceph osd tier add <poolname> <poolname> {--force-nonempty}

Subcommand ``add-cache`` adds a cache <tierpool> (the second one) of size <size>
to existing pool <pool> (the first one).

Usage::

    ceph osd tier add-cache <poolname> <poolname> <int[0-]>

Subcommand ``cache-mode`` specifies the caching mode for cache tier <pool>.

Usage::

    ceph osd tier cache-mode <poolname> writeback|proxy|readproxy|readonly|none

Subcommand ``remove`` removes the tier <tierpool> (the second one) from base pool
<pool> (the first one).

Usage::

    ceph osd tier remove <poolname> <poolname>

Subcommand ``remove-overlay`` removes the overlay pool for base pool <pool>.

Usage::

    ceph osd tier remove-overlay <poolname>

Subcommand ``set-overlay`` set the overlay pool for base pool <pool> to be
<overlaypool>.

Usage::

    ceph osd tier set-overlay <poolname> <poolname>

Subcommand ``tree`` prints OSD tree.

Usage::

    ceph osd tree {<int[0-]>}

Subcommand ``unpause`` unpauses OSD.

Usage::

    ceph osd unpause

Subcommand ``unset`` unsets cluster-wide <flag> by updating the OSD map. More
than one flag may be given in a single command, separated by spaces.

Usage::

    ceph osd unset pause|noup|nodown|noout|noin|nobackfill|norebalance|
    norecover|noscrub|nodeep-scrub|notieragent|nosnaptrim|
    noautoscale [<flag>...]


pg
--

It is used for managing the placement groups in OSDs. It accepts the following
additional subcommands.

Subcommand ``debug`` shows debug info about PGs.

Usage::

    ceph pg debug unfound_objects_exist|degraded_pgs_exist

Subcommand ``deep-scrub`` starts deep-scrub on <pgid>.

Usage::

    ceph pg deep-scrub <pgid>

Subcommand ``dump`` shows human-readable versions of PG map (only 'all' valid
with plain).

Usage::

    ceph pg dump {all|summary|sum|delta|pools|osds|pgs|pgs_brief} [{all|summary|sum|delta|pools|osds|pgs|pgs_brief...}]

Subcommand ``dump_json`` prints the PG map in JSON format for consumption by scripts and other tools.

Usage::

    ceph pg dump_json {all|summary|sum|delta|pools|osds|pgs|pgs_brief} [{all|summary|sum|delta|pools|osds|pgs|pgs_brief...}]

Subcommand ``dump_pools_json`` prints RADOS pool information in JSON format.

Usage::

    ceph pg dump_pools_json

Subcommand ``dump_stuck`` shows information about stuck placement groups (PGs).

Usage::

    ceph pg dump_stuck {inactive|unclean|stale|undersized|degraded [inactive|unclean|stale|undersized|degraded...]} {<int>}

Subcommand ``getmap`` prints the PG map in internal, binary format for redirection into a file or a command.

Usage::

    ceph pg getmap

Subcommand ``ls`` lists PG with specific pool, OSD, state

Usage::

    ceph pg ls {<int>} {<pg-state> [<pg-state>...]}

Subcommand ``ls-by-osd`` lists PG on OSD [osd]

Usage::

    ceph pg ls-by-osd <osdname (id|osd.id)> {<int>} {<pg-state> [<pg-state>...]}

Subcommand ``ls-by-pool`` lists the pool's PGs with pool = [poolname]

Usage::

    ceph pg ls-by-pool <poolstr> {<int>} {<pg-state> [<pg-state>...]}

Subcommand ``ls-by-primary`` lists the pool's PGs with primary = [osd]

Usage::

    ceph pg ls-by-primary <osdname (id|osd.id)> {<int>} {<pg-state> [<pg-state>...]}

Subcommand ``map`` shows the OSDs that host a given PG.

Usage::

    ceph pg map <pgid>

Subcommand ``repair`` starts repair on <pgid>.

Usage::

    ceph pg repair <pgid>

Subcommand ``scrub`` starts scrub on <pgid>.

Usage::

    ceph pg scrub <pgid>

Subcommand ``stat`` shows placement group status.

Usage::

    ceph pg stat

A second format for PG-directed commands is the following:

Using the ``tell`` command with a PG identifier. This sends a command to the OSD
that is currently acting as the primary for the specified PG.

Subcommand ``scrub`` starts a scrub of <pgid>, similar
to ``ceph pg scrub <pgid>``.

Usage::

    ceph tell <pgid> scrub

Subcommand ``deep-scrub`` starts a deep-scrub of <pgid>, similar
to ``ceph pg deep-scrub <pgid>``.

Usage::

    ceph tell <pgid> deep-scrub

Subcommand ``scrub-abort`` aborts any ongoing scrub of <pgid>, and removes
any previous scrub or deep scrub operator request for the PG.

Usage::

    ceph tell <pgid> scrub-abort


quorum
------

Cause a specific Monitor to enter or exit quorum.

Usage::

    ceph tell mon.<id> quorum enter|exit

quorum_status
-------------

Reports status of Monitor quorum.

Usage::

    ceph quorum_status


report
------

Reports full status of cluster, optional title tag strings.

Usage::

    ceph report {<tags> [<tags>...]}


status
------

Shows cluster status.

Usage::

    ceph status


tell
----

Sends a command to a specific daemon.

Usage::

    ceph tell <name (type.id)> <command> [options...]


List all available commands.

Usage::

    ceph tell <name (type.id)> help

version
-------

Show Monitor daemon version

Usage::

    ceph version

Options
=======

.. option:: -i infile, --in-file=infile

   Specify an input file to be passed as a payload with the
   command to the Monitor cluster. This is only used for specific
   Monitor commands.

.. option:: -o outfile, --out-file=outfile

   Write any payload returned by the Monitor cluster with its
   reply to outfile.  Only specific Monitor commands (e.g. ``osd getmap``)
   return a payload.

.. option:: --setuser user

   Apply the appropriate user ownership to the file specified by
   the option '-o'.

.. option:: --setgroup group

   Apply the appropriate group ownership to the file specified by
   the option '-o'.

.. option:: -c ceph.conf, --conf=ceph.conf

   Use ceph.conf configuration file instead of the default
   ``/etc/ceph/ceph.conf`` to determine Monitor addresses during startup.

.. option:: --id CLIENT_ID, --user CLIENT_ID

   Client ID for authentication.

.. option:: --name CLIENT_NAME, -n CLIENT_NAME

   Client name for authentication.

.. option:: --cluster CLUSTER

   Name of the Ceph cluster.

.. option:: --admin-daemon ADMIN_SOCKET, daemon DAEMON_NAME

   Submit admin-socket commands via admin sockets in /var/run/ceph.

.. option:: --admin-socket ADMIN_SOCKET_NOPE

   You probably mean ``--admin-daemon``

.. option:: -s, --status

   Show cluster status.

.. option:: -w, --watch

   Watch live cluster changes on the default 'cluster' channel

.. option:: -W, --watch-channel

   Watch live cluster changes on any channel (cluster, audit, cephadm, or * for all)

.. option:: --watch-debug

   Watch debug events.

.. option:: --watch-info

   Watch info events.

.. option:: --watch-sec

   Watch security events.

.. option:: --watch-warn

   Watch warning events.

.. option:: --watch-error

   Watch error events.

.. option:: --version, -v

   Display version.

.. option:: --verbose

   Make verbose.

.. option:: --concise

   Make less verbose.

.. option:: -f {json,json-pretty,xml,xml-pretty,plain,yaml}, --format

   Format of output.

   Note: yaml is only valid for orch commands.

.. option:: --daemon-output-file OUTPUT_FILE

   When using ``--format=json|json-pretty``, you may specify a file name on the
   host running the daemon to stream output to. Be mindful this is probably
   not the same machine running the ceph command. So to analyze the output, it
   will be necessary to fetch the file once the command completes.

   OUTPUT_FILE may also be ``:tmp:``, indicating that the daemon should create
   a temporary file (subject to configurations tmp_dir and tmp_file_template).

   The ``tell`` command will output JSON with the path to the output file
   written to, the size of the file, the result code of the command, and any
   output produced by the command.

   Note: this option is only used for ``ceph tell`` commands.

.. option:: --connect-timeout CLUSTER_TIMEOUT

   Set a timeout for connecting to the cluster.

.. option:: --block

   Block until completion (scrub and deep-scrub only).

Availability
============

:program:`ceph` is part of Ceph, a massively scalable, open-source, distributed storage system. Please refer to
the Ceph documentation at https://docs.ceph.com for more information.


See also
========

:doc:`ceph-mon <ceph-mon>`\(8),
:doc:`ceph-osd <ceph-osd>`\(8),
:doc:`ceph-mds <ceph-mds>`\(8)
