==================
Service Management
==================

A service is a group of daemons configured together. See these chapters
for details on individual services:

.. toctree::
    :maxdepth: 1

    mon
    mgr
    osd
    rgw
    rgw-gap-list
    mds
    nfs
    iscsi
    nvmeof
    custom-container
    monitoring
    snmp-gateway
    tracing
    smb
    mgmt-gateway
    oauth2-proxy
    agent


Service Status
==============

To see the status of one of the services running in the Ceph cluster, do
the following:

#. Use the command line to print a list of services.
#. Locate the service whose status you want to check.
#. Print the status of the service.

The following command prints a list of services known to the orchestrator. To
limit the output to services of one type, use the optional ``--service_type``
parameter (for example ``mon``, ``osd``, ``mgr``, ``mds`` or ``rgw``). To limit
the output to one service, use the optional ``--service_name`` parameter. The
command has no option that filters by host. To list the daemons on one host,
see `Daemon Status`_.

.. prompt:: bash #

    ceph orch ls [--service_type type] [--service_name name] [--export] [--last-success] [--format f] [--refresh]

Discover the status of a particular service:

.. prompt:: bash #

    ceph orch ls --service_type type --service_name <name> [--refresh]

To export the service specifications known to the orchestrator, run the following command:

.. prompt:: bash #

    ceph orch ls --export

The service specifications exported with this command will be exported as YAML
and that YAML can be used with the ``ceph orch apply -i`` command.

For information about retrieving the specifications of single services
(including examples of commands), see :ref:`orchestrator-cli-service-spec-retrieve`.

.. _orchestrator-cli-last-success-spec:

Last successfully applied specification
---------------------------------------

``ceph orch ls --export`` shows the most recently submitted specification of
a service, even if cephadm failed to apply it. To show the last specification
of each service that cephadm applied successfully, add ``--last-success``:

.. prompt:: bash #

    ceph orch ls --service_name <name> --export --last-success

If an apply fails, you can save this output and apply it again with
``ceph orch apply -i`` to return to the previous specification. Services for
which nothing has been recorded yet are left out. When ``--service_name`` is
given, the command fails with an error if the service does not exist or
nothing has been recorded for it yet.

A specification counts as successfully applied once cephadm has applied it
with no error reported: no failure to place, deploy, or start a daemon, no
rejected ``config:`` option, and no failed RGW endpoint update. It does not
mean that the service works. The following are still recorded:

* Daemons that start cleanly but then fail at runtime, for example because of
  a bad ``config:`` value or a container argument that only fails later.
* OSD specifications whose device filters match no devices.
* Specifications applied while some of the target hosts are offline or in
  maintenance, when cephadm skips those hosts without reporting an error.

A specification whose daemon failed to start (``systemctl start`` failed) is
recorded once that daemon is seen running again, or once it is removed.


Daemon Status
=============

A daemon is a systemd unit that is running and part of a service.

To see the status of a daemon, do the following:

#. Print a list of all daemons known to the orchestrator.
#. Query the status of the target daemon.

First, print a list of all daemons known to the orchestrator:

.. prompt:: bash #

    ceph orch ps [--hostname host] [--daemon_type type] [--service_name name] [--daemon_id id] [--format f] [--refresh]

Then query the status of a particular daemon. For OSDs the ``id`` is the
numeric OSD ID:

.. prompt:: bash #

    ceph orch ps --daemon_type osd --daemon_id 0

For MDS daemons the ``id`` is the service ID (normally the file system name),
the short host name and a random suffix joined by dots, for example
``myfs.host1.ozkelu``. To list all MDS daemons of one file system, filter by
service name:

.. prompt:: bash #

    ceph orch ps --service_name mds.<fs_name>

.. note::
   The output of the command ``ceph orch ps`` may not reflect the current
   status of the daemons. By default, the status is updated every 10 minutes.
   This interval can be shortened by modifying the
   ``mgr/cephadm/daemon_cache_timeout``
   configuration variable (in seconds) e.g: ``ceph config set mgr
   mgr/cephadm/daemon_cache_timeout 60`` would reduce the refresh interval to
   one minute. The ``--refresh`` option can be used to trigger
   a request to refresh the information, which may take some time depending on
   the size of the cluster. In general ``REFRESHED`` value indicates how recent
   the information displayed by ``ceph orch ps`` and similar commands is.


.. _orchestrator-cli-service-spec:

Service Specification
=====================

A *service specification* is a data structure that is used to specify the
deployment of services. In addition to parameters such as ``placement`` or
``networks``, the user can set Ceph configuration options for the service by
means of the ``config`` section. Each time cephadm reconciles a managed
service, it compares each option in ``config`` with the current value and, if
they differ, runs a command of the following form:

.. prompt:: bash #

    ceph config set <who> <option> <value>

``<who>`` depends on the service type:

* For ``mon``, ``mgr``, ``mds`` and ``osd`` services, it is the service name,
  for example ``mon`` or ``mds.myfs``.
* For ``rgw``, ``nfs``, ``iscsi``, ``nvmeof``, ``smb``, ``rbd-mirror``,
  ``crash`` and ``ceph-exporter`` services, it is ``client.`` followed by the
  service name, for example ``client.rgw.realm.zone``.
* For all other service types, it is ``mon``.

When the service is removed, cephadm removes these options with
``ceph config rm``.

Cephadm raises health warnings in case invalid configuration parameters are
found in the spec (``CEPHADM_INVALID_CONFIG_OPTION``) or if an error occurs while
trying to apply the new configuration option(s) (``CEPHADM_FAILED_SET_OPTION``).

Here is an example of a service specification in YAML:

.. code-block:: yaml

    service_type: rgw
    service_id: realm.zone
    placement:
      hosts:
        - host1
        - host2
        - host3
    config:
      rgw_enable_usage_log: "true"
    unmanaged: false
    networks:
    - 192.168.142.0/24
    spec:
      rgw_frontend_port: 8080

Service-specific attributes go under ``spec``. Do not leave the ``spec`` key
empty: ``ceph orch apply`` rejects a specification whose ``spec`` key has no
value.

In this example, the properties of this service specification are:

.. py:currentmodule:: ceph.deployment.service_spec

.. autoclass:: ServiceSpec
   :members:

Each service type can have additional service-specific properties.

Service specifications of type ``mon``, ``mgr``, and the monitoring
types do not require a ``service_id``.

A service of type ``osd`` is described in :ref:`drivegroups`.

Many service specifications can be applied at once using ``ceph orch apply -i``
by submitting a multi-document YAML file:

.. prompt:: bash # auto

    # cat <<EOF | ceph orch apply -i -
    service_type: mon
    placement:
      host_pattern: "mon*"
    ---
    service_type: mgr
    placement:
      host_pattern: "mgr*"
    ---
    service_type: osd
    service_id: default_drive_group
    placement:
      host_pattern: "osd*"
    data_devices:
      all: true
    EOF


.. _orchestrator-cli-service-spec-retrieve:

Retrieving the Running Service Specification
--------------------------------------------

If the services have been started via ``ceph orch apply ...``, then directly changing
the service specification is complicated. Instead of attempting to directly change
the service specification, we suggest exporting the running service specification by
following these instructions:

.. prompt:: bash #

    ceph orch ls --service-name rgw.<realm>.<zone> --export > rgw.<realm>.<zone>.yaml
    ceph orch ls --service-type mgr --export > mgr.yaml
    ceph orch ls --export > cluster.yaml

The specification can then be changed and re-applied as above.


Updating Service Specifications
-------------------------------

The Ceph orchestrator maintains a declarative state of each
service in a ``ServiceSpec``. For certain operations, like updating
the RGW HTTP port, we need to update the existing
specification.

#. List the current ``ServiceSpec``:

   .. prompt:: bash #

      ceph orch ls --service_name=<service-name> --export > myservice.yaml

#. Update the YAML file:

   .. prompt:: bash #

      vi myservice.yaml

#. Apply the new ``ServiceSpec``:

   .. prompt:: bash #

      ceph orch apply -i myservice.yaml [--dry-run]


.. _orchestrator-cli-placement-spec:

Daemon Placement
================

For the orchestrator to deploy a *service*, it needs to know where to deploy
*daemons*, and how many to deploy.  This is the role of a placement
specification.  Placement specifications can either be passed as command line
arguments or in a YAML files.

.. note::

   Cephadm will not deploy daemons on hosts with the ``_no_schedule`` label;
   see :ref:`cephadm-special-host-labels`.

.. note::

   The ``apply`` command can be confusing. For this reason, we recommend using
   YAML specifications.

   Each ``ceph orch apply <service-name>`` command supersedes the one before it.
   If you do not use the proper syntax, you will clobber your work
   as you go.

   For example:

   .. prompt:: bash #

      ceph orch apply mon host1
      ceph orch apply mon host2
      ceph orch apply mon host3

   This leaves the ``mon`` service specification with only one host: ``host3``.

   (Each command replaces the placement that the command before it set. Cephadm
   then deploys a Monitor on ``host3``. It removes the Monitors on the other
   hosts only if the remaining Monitors can keep quorum.)

   To make certain that a monitor is applied to each of these three hosts,
   run a command like this:

   .. prompt:: bash #

      ceph orch apply mon "host1,host2,host3"

   There is another way to apply monitors to multiple hosts: a YAML file
   can be used. Instead of using the ``ceph orch apply mon`` commands, run a
   command of this form:

   .. prompt:: bash #

      ceph orch apply -i file.yaml

   Here is a sample ``file.yaml`` file:

   .. code-block:: yaml

        service_type: mon
        placement:
          hosts:
           - host1
           - host2
           - host3


Explicit Placements
-------------------

Daemons can be explicitly placed on hosts by simply specifying them:

.. prompt:: bash #

    ceph orch apply prometheus --placement="host1 host2 host3"

Or in YAML:

.. code-block:: yaml

    service_type: prometheus
    placement:
      hosts:
        - host1
        - host2
        - host3

For Monitors, a host entry can also carry the network address and the name of
the daemon:

.. prompt:: bash #

    ceph orch daemon add mon --placement="myhost:[v2:1.2.3.4:3300,v1:1.2.3.4:6789]=name"

where ``[v2:1.2.3.4:3300,v1:1.2.3.4:6789]`` is the network address of the monitor
and ``=name`` specifies the name of the new monitor.


.. _orch-placement-by-labels:

Placement by Labels
-------------------

Daemon placement can be limited to hosts that match a specific label. To set
a label ``mylabel`` to the appropriate hosts, run this command:

.. prompt:: bash #

    ceph orch host label add <hostname> mylabel

To view the current hosts and labels, run this command:

.. prompt:: bash #

    ceph orch host ls

For example:

.. prompt:: bash #

    ceph orch host label add host1 mylabel
    ceph orch host label add host2 mylabel
    ceph orch host label add host3 mylabel
    ceph orch host ls

.. code-block:: console

    HOST   ADDR       LABELS   STATUS
    host1  10.1.2.11  mylabel
    host2  10.1.2.12  mylabel
    host3  10.1.2.13  mylabel
    host4  10.1.2.14
    host5  10.1.2.15
    5 hosts in cluster

Now, tell cephadm to deploy daemons based on the label by running
this command:

.. prompt:: bash #

    ceph orch apply prometheus --placement="label:mylabel"

Or in YAML:

.. code-block:: yaml

    service_type: prometheus
    placement:
      label: "mylabel"

See :ref:`orchestrator-host-labels` for more information.


.. _cephadm-services-placement-by-pattern-matching:

Placement by Pattern Matching
-----------------------------

Daemons can be placed on hosts using a host pattern as well.
By default, the host pattern is matched using fnmatch which supports
UNIX shell-style wildcards (see https://docs.python.org/3/library/fnmatch.html):

.. prompt:: bash #

    ceph orch apply prometheus --placement='myhost[1-3]'

Or in YAML:

.. code-block:: yaml

    service_type: prometheus
    placement:
      host_pattern: "myhost[1-3]"

To place a service on *all* hosts, use ``"*"``:

.. prompt:: bash #

    ceph orch apply node-exporter --placement='*'

Or in YAML:

.. code-block:: yaml

    service_type: node-exporter
    placement:
      host_pattern: "*"

The host pattern also has support for using a regular expression. To use a regex, you
must either add "regex:" to the start of the pattern when using the
command line, or specify a ``pattern_type`` field to be ``regex``
when using YAML.

On the command line:

.. prompt:: bash #

    ceph orch apply prometheus --placement='regex:FOO[0-9]|BAR[0-9]'

In YAML:

.. code-block:: yaml

    service_type: prometheus
    placement:
      host_pattern:
        pattern: 'FOO[0-9]|BAR[0-9]'
        pattern_type: regex


Changing the Number of Daemons
------------------------------

By specifying ``count``, only the number of daemons specified will be created:

.. prompt:: bash #

    ceph orch apply prometheus --placement=3

To deploy *daemons* on a subset of hosts, specify the count and host names or
:ref:`patterns <cephadm-services-placement-by-pattern-matching>` for the subset:

.. prompt:: bash #

    ceph orch apply prometheus --placement="2 host1 host2 host3"

If the count is bigger than the number of hosts, the result depends on the
service type. For a service type that does not allow more than one daemon on
a host, such as ``prometheus``, cephadm deploys one daemon per host:

.. prompt:: bash #

    ceph orch apply prometheus --placement="3 host1 host2"

The command immediately above results in two Prometheus daemons.

For ``mds``, ``rgw``, ``nfs`` and ``rbd-mirror`` services, and for ``mgr`` when
``mgr_standby_modules`` is ``false``, cephadm places more than one daemon on a
host to reach the count. See :ref:`cephadm_co_location`.

YAML can also be used to specify limits, in the following way:

.. code-block:: yaml

    service_type: prometheus
    placement:
      count: 3

YAML can also be used to specify limits on hosts:

.. code-block:: yaml

    service_type: prometheus
    placement:
      count: 2
      hosts:
        - host1
        - host2
        - host3


.. _cephadm_co_location:

Co-location of Daemons
----------------------

Cephadm supports the deployment of multiple daemons on the same host:

.. code-block:: yaml

    service_type: rgw
    service_id: myrgw
    placement:
      label: rgw
      count_per_host: 2

The main reason for deploying multiple daemons per host is an additional
performance benefit for running multiple RGW and MDS daemons on the same host.

See also:

* :ref:`cephadm_mgr_co_location`.
* :ref:`cephadm-rgw-designated_gateways`.


Algorithm Description
---------------------

Cephadm's declarative state consists of a list of service specifications
containing placement specifications.

Cephadm continually compares a list of daemons actually running in the cluster
against the list in the service specifications. Cephadm adds new daemons and
removes old daemons as necessary in order to conform to the service
specifications.

Cephadm does the following to maintain compliance with the service
specifications.

Cephadm first selects a list of candidate hosts. Cephadm seeks explicit host
names and selects them. If cephadm finds no explicit host names, it looks for
label specifications. If no label is defined in the specification, cephadm
selects hosts based on a host pattern. If no host pattern is defined, as a last
resort, cephadm selects all known hosts as candidates.

Cephadm is aware of existing daemons running services and tries to avoid moving
them.

Cephadm supports the deployment of a specific amount of services.
Consider the following service specification:

.. code-block:: yaml

    service_type: mds
    service_id: myfs
    placement:
      count: 3
      label: myfs

This service specification instructs cephadm to deploy three daemons on hosts
labeled ``myfs`` across the cluster.

If there are fewer than three daemons deployed on the candidate hosts, cephadm
randomly chooses hosts on which to deploy new daemons.

If there are more than three daemons deployed on the candidate hosts, cephadm
removes existing daemons.

Finally, cephadm removes daemons on hosts that are outside of the list of
candidate hosts.

.. note::

   There is a special case that cephadm must consider.

   If there are fewer hosts selected by the placement specification than
   demanded by ``count``, cephadm will deploy only on the selected hosts.


.. _cephadm-extra-container-args:

Extra Container Arguments
=========================

.. warning::

  The arguments provided for extra container args are limited to whatever arguments are available for
  a ``run`` command from whichever container engine you are using. Providing any arguments the ``run``
  command does not support (or invalid values for arguments) will cause the daemon to fail to start.

.. note::

  For arguments passed to the process running inside the container rather than the for
  the container runtime itself, see :ref:`cephadm-extra-entrypoint-args`.


Cephadm supports providing extra miscellaneous container arguments for
specific cases when they may be necessary. For example, if a user needed
to limit the amount of CPUs their Monitor daemons make use of they could apply
a spec like:

.. code-block:: yaml

    service_type: mon
    service_name: mon
    placement:
      hosts:
        - host1
        - host2
        - host3
    extra_container_args:
      - "--cpus=2"

which would cause each Monitor daemon to be deployed with ``--cpus=2``.

There are two ways to express arguments in the ``extra_container_args`` list.
To start, an item in the list can be a string. When passing an argument
as a string and the string contains spaces, cephadm will automatically split it
into multiple arguments. For example, ``--cpus 2`` would become ``["--cpus",
"2"]`` when processed. Example:

.. code-block:: yaml

    service_type: mon
    service_name: mon
    placement:
      hosts:
        - host1
        - host2
        - host3
    extra_container_args:
      - "--cpus 2"

As an alternative, an item in the list can be an object (mapping) containing
the required key ``argument`` and an optional key ``split``. The value associated
with the ``argument`` key must be a single string. The value associated with
the ``split`` key is a boolean value. The ``split`` key explicitly controls if
spaces in the argument value cause the value to be split into multiple
arguments. If ``split`` is true then cephadm will automatically split the value
into multiple arguments.  If ``split`` is false then spaces in the value will
be retained in the argument.  The default, when ``split`` is not provided, is
false. Examples:

.. code-block:: yaml

    service_type: mon
    service_name: mon
    placement:
      hosts:
        - tiebreaker
    extra_container_args:
      # No spaces, always treated as a single argument
      - argument: "--cpus=2"
      # Splitting explicitly disabled, one single argument
      - argument: "--annotation=com.example.name=my favorite mon"
        split: false
      # Splitting explicitly enabled, will become two arguments
      - argument: "--cpuset-cpus 1-3,7-11"
        split: true
      # Splitting implicitly disabled, one single argument
      - argument: "--annotation=com.example.note=a simple example"


.. _cephadm-container-mount:

Mounting Files with Extra Container Arguments
---------------------------------------------

A common use case for extra container arguments is to mount additional
files within the container:

.. code-block:: yaml

    extra_container_args:
      - "-v"
      - "/absolute/file/path/on/host:/absolute/file/path/in/container"

For example:

.. code-block:: yaml

    extra_container_args:
      - "-v"
      - "/opt/ceph_cert/host.cert:/etc/grafana/certs/cert_file:ro"


.. _cephadm-extra-entrypoint-args:

Extra Entrypoint Arguments
==========================

.. note::

  For arguments intended for the container runtime rather than the process inside
  it, see :ref:`cephadm-extra-container-args`.

Similar to extra container args for the container runtime, cephadm supports
appending to args passed to the entrypoint process running
within a container. For example, to set the collector textfile directory for
the ``node-exporter`` service, one could apply a service spec like:

.. code-block:: yaml

    service_type: node-exporter
    service_name: node-exporter
    placement:
      host_pattern: '*'
    extra_entrypoint_args:
      - "--collector.textfile.directory=/var/lib/node_exporter/textfile_collector2"

There are two ways to express arguments in the ``extra_entrypoint_args`` list.
To start, an item in the list can be a string. When passing an argument as a
string and the string contains spaces, cephadm will automatically split it into
multiple arguments. For example, ``--debug_ms 10`` would become
``["--debug_ms", "10"]`` when processed. Example:

.. code-block:: yaml

    service_type: mon
    service_name: mon
    placement:
      hosts:
        - host1
        - host2
        - host3
    extra_entrypoint_args:
      - "--debug_ms 2"

As an alternative, an item in the list can be an object (mapping) containing
the required key ``argument`` and an optional key ``split``. The value associated
with the ``argument`` key must be a single string. The value associated with
the ``split`` key is a boolean value. The ``split`` key explicitly controls if
spaces in the argument value cause the value to be split into multiple
arguments. If ``split`` is true then cephadm will automatically split the value
into multiple arguments.  If ``split`` is false then spaces in the value will
be retained in the argument.  The default, when ``split`` is not provided, is
false. Examples:

.. code-block:: yaml

    # A theoretical data migration service
    service_type: pretend
    service_name: imagine1
    placement:
      hosts:
        - host1
    extra_entrypoint_args:
      # No spaces, always treated as a single argument
      - argument: "--timeout=30m"
      # Splitting explicitly disabled, one single argument
      - argument: "--import=/mnt/usb/My Documents"
        split: false
      # Splitting explicitly enabled, will become two arguments
      - argument: "--tag documents"
        split: true
      # Splitting implicitly disabled, one single argument
      - argument: "--title=Imported Documents"


.. _cephadm-custom-config-files:

Custom Config Files
===================

Cephadm supports specifying miscellaneous config files for daemons.
To do so, users must provide both the content of the config file and the
location within the daemon's container at which it should be mounted. After
applying a YAML spec with custom config files specified and having cephadm
redeploy the daemons for which the config files are specified, these files will
be mounted within the daemon's container at the specified location.

Cephadm writes each custom config file on the host to
``/var/lib/ceph/<cluster-fsid>/custom_config_files/<daemon-name>/``, under the
base name of ``mount_path``, and mounts that file at ``mount_path`` in the
container. Give each entry of one service a different base name.

.. note::

   If the chosen ``mount_path`` lies inside a directory that cephadm already
   deploys as a whole-directory bind mount for that service (for example,
   ``/etc/ganesha/`` for the ``nfs`` service), the custom config file will be
   silently masked: the file is written on the host,
   but the service's directory mount covers it inside the container. Choose a
   ``mount_path`` outside the service's auto-managed directories (for
   example, ``/etc/ganesha-override.conf`` rather than
   ``/etc/ganesha/override.conf``).

Example service spec:

.. code-block:: yaml

    service_type: grafana
    service_name: grafana
    custom_configs:
      - mount_path: /etc/example.conf
        content: |
          setting1 = value1
          setting2 = value2
      - mount_path: /usr/share/grafana/example.cert
        content: |
          -----BEGIN PRIVATE KEY-----
          V2VyIGRhcyBsaWVzdCBpc3QgZG9vZi4gTG9yZW0gaXBzdW0gZG9sb3Igc2l0IGFt
          ZXQsIGNvbnNldGV0dXIgc2FkaXBzY2luZyBlbGl0ciwgc2VkIGRpYW0gbm9udW15
          IGVpcm1vZCB0ZW1wb3IgaW52aWR1bnQgdXQgbGFib3JlIGV0IGRvbG9yZSBtYWdu
          YSBhbGlxdXlhbSBlcmF0LCBzZWQgZGlhbSB2b2x1cHR1YS4gQXQgdmVybyBlb3Mg
          ZXQgYWNjdXNhbSBldCBqdXN0byBkdW8=
          -----END PRIVATE KEY-----
          -----BEGIN CERTIFICATE-----
          V2VyIGRhcyBsaWVzdCBpc3QgZG9vZi4gTG9yZW0gaXBzdW0gZG9sb3Igc2l0IGFt
          ZXQsIGNvbnNldGV0dXIgc2FkaXBzY2luZyBlbGl0ciwgc2VkIGRpYW0gbm9udW15
          IGVpcm1vZCB0ZW1wb3IgaW52aWR1bnQgdXQgbGFib3JlIGV0IGRvbG9yZSBtYWdu
          YSBhbGlxdXlhbSBlcmF0LCBzZWQgZGlhbSB2b2x1cHR1YS4gQXQgdmVybyBlb3Mg
          ZXQgYWNjdXNhbSBldCBqdXN0byBkdW8=
          -----END CERTIFICATE-----

To make these new config files actually get mounted within the
containers for the daemons, run a command of the following form:

.. prompt:: bash #

    ceph orch redeploy <service-name>

For example:

.. prompt:: bash #

    ceph orch redeploy grafana


.. _orch-rm:

Removing a Service
==================

To remove a service and its daemons, run a command of the following form:

.. prompt:: bash #

    ceph orch rm <service-name>

For example:

.. prompt:: bash #

    ceph orch rm rgw.myrgw

The ``mon`` and ``mgr`` services cannot be removed. Removing an ``osd`` service
removes only the service specification: the OSD daemons remain, and cephadm
asks for ``--force`` when the service still has OSDs.

The same command accepts ``--force`` and ``--force-delete-data``. Use
``ceph orch rm <service-name> --force --force-delete-data`` when you want
cephadm to remove on-disk data for supported daemon types instead of relocating
it under ``<fsid>/removed/``. The latter flag requires ``--force``. The same
pair of flags applies to ``ceph orch daemon rm <daemon-name>`` when removing
individual daemons.


.. _cephadm-spec-unmanaged:

Disabling Automatic Deployment of Daemons
=========================================

Cephadm supports disabling the automated deployment and removal of daemons on a
per-service basis. The CLI supports two commands for this.

In order to fully remove a service, see :ref:`orch-rm`.


Disabling Automatic Management of Daemons
-----------------------------------------

To disable the automatic management of daemons, set ``unmanaged=True`` in the
:ref:`orchestrator-cli-service-spec` (``mgr.yaml``).

``mgr.yaml``:

.. code-block:: yaml

    service_type: mgr
    unmanaged: true
    placement:
      label: mgr


.. prompt:: bash #

    ceph orch apply -i mgr.yaml

Cephadm also supports setting the unmanaged parameter to true or false
using the ``ceph orch set-unmanaged`` and ``ceph orch set-managed`` commands.
The commands take the service name (as reported in ``ceph orch ls``) as
the only argument. For example,

.. prompt:: bash #

    ceph orch set-unmanaged mon

would set ``unmanaged: true`` for the ``mon`` service and

.. prompt:: bash #

    ceph orch set-managed mon

would set ``unmanaged: false`` for the ``mon`` service.

.. note::

  After you apply this change in the service specification, cephadm will no
  longer deploy any new daemons (even if the placement specification matches
  additional hosts).

.. note::

  When ``unmanaged: true`` is set on a service spec, cephadm stops reconciling
  that service: it will not deploy, remove, restart, redeploy, or reconfigure
  its daemons to match the spec. Running ``ceph orch apply`` still saves the
  updated spec, but daemon changes take effect only after the service becomes
  managed again. Commands such as ``ceph orch daemon restart``,
  ``ceph orch daemon redeploy``, or ``ceph orch daemon reconfig`` print
  ``Scheduled...`` and append a short ``NOTE`` that the operation will take
  effect only when the service becomes managed.

  To apply pending spec or scheduled daemon changes, temporarily re-enable
  automatic management:

  .. prompt:: bash #

      ceph orch set-managed <service-name>

  Wait for the reconciliation loop to apply the changes (check progress with
  ``ceph orch ls``), then set the service back to unmanaged:

  .. prompt:: bash #

      ceph orch set-unmanaged <service-name>

.. note::

  Daemons whose service has no spec are not subject to the above: actions on
  those daemons execute normally and no ``NOTE`` is printed. For example, OSD
  daemons that are no longer tied to a drive-group spec (visible as the ``osd``
  service in ``ceph orch ls``) fall into this category and respond to
  ``ceph orch daemon`` commands as usual. That ``osd`` service cannot be
  toggled with ``ceph orch set-unmanaged`` / ``ceph orch set-managed``;
  attempting to do so results in
  ``No service of name osd found. Check "ceph orch ls" for all known services``.


Deploying a Daemon on a Host Manually
-------------------------------------

.. note::

  This workflow has a very limited use case and should only be used
  in rare circumstances.

To manually deploy a daemon on a host, follow these steps:

Modify the service spec for a service by getting the
existing spec, adding ``unmanaged: true``, and applying the modified spec.

Then manually deploy the daemon by running a command of the following form:

.. prompt:: bash #

    ceph orch daemon add <daemon-type> --placement=<placement spec>

For example :

.. prompt:: bash #

    ceph orch daemon add mgr --placement=host1

.. note::

  Removing ``unmanaged: true`` from the service spec will
  enable the reconciliation loop for this service and will
  potentially lead to the removal of the daemon, depending
  on the placement spec.


Removing a Daemon from a Host Manually
--------------------------------------

To manually remove a daemon, run a command of the following form:

.. prompt:: bash #

    ceph orch daemon rm <daemon name>... [--force]

For example:

.. prompt:: bash #

    ceph orch daemon rm mgr.host1.xyzxyz

.. note::

  For managed services (``unmanaged=False``), cephadm will automatically
  deploy a new daemon a few seconds later.

See Also
--------

* See :ref:`cephadm-osd-declarative` for special handling of unmanaged OSDs.
* See also :ref:`cephadm-pause`.
