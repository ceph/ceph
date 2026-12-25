.. _cephadm-service-management:

====================
 Service Management
====================

.. meta::
   :description: Check cephadm services and daemons, write and apply service specifications, place daemons, add container arguments and config files, and remove services.
   :ceph-page-type: procedure

A service is a group of daemons configured together. :term:`cephadm` deploys
and manages each service from its service specification. The tasks on this
page check services and daemons, write and apply service specifications,
place daemons on hosts, pass extra arguments and config files to containers,
remove services, and stop cephadm from managing a service. For details on
individual services, see these pages:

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


Prerequisites
=============

- A cluster deployed with cephadm. See :ref:`cephadm_deploying_new_cluster`.
- The ``ceph`` command and the admin keyring on the host where you run the
  commands, or a ``cephadm shell``. See :ref:`cephadm-enable-cli`.
- To place daemons, hosts added to the cluster. See
  :ref:`cephadm-adding-hosts`.

Run the commands on this page as root.


Service Status
==============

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

To list the daemons known to the orchestrator, run the following command:

.. prompt:: bash #

   ceph orch ps [--hostname host] [--daemon_type type] [--service_name name] [--daemon_id id] [--format f] [--refresh]

The ``STATUS`` column shows whether each daemon is running: ``running``,
followed by the time since the daemon started, or ``stopped``, ``error``,
``starting``, ``unknown`` or ``host is offline``. The output might not
reflect the current status of the daemons: cephadm updates the status every
10 minutes by default (:confval:`mgr/cephadm/daemon_cache_timeout`). The
``REFRESHED`` column of ``ceph orch ps`` and similar commands shows the age
of the information displayed.

- To request fresh information, add ``--refresh``. The refresh might take some
  time, depending on the size of the cluster.
- To shorten the interval, set ``mgr/cephadm/daemon_cache_timeout`` (in
  seconds). For example, the following command reduces the refresh interval
  to one minute:

  .. prompt:: bash #

     ceph config set mgr mgr/cephadm/daemon_cache_timeout 60

To query one daemon, give its type and ID. For :term:`OSDs <Ceph OSD>` the
``id`` is the numeric OSD ID:

.. prompt:: bash #

   ceph orch ps --daemon_type osd --daemon_id 1701

For :term:`MDS` daemons the ``id`` is the service ID (normally the file
system name), the short host name and a random suffix joined by dots, for
example ``fs1701.host1701.ozkelu``. To list all MDS daemons of one file
system, filter by service name:

.. prompt:: bash #

   ceph orch ps --service_name mds.<fs_name>


.. _orchestrator-cli-service-spec:

Service Specification
=====================

A *service specification* is a data structure that is used to specify the
deployment of services. Here is an example of a service specification in
YAML:

.. code-block:: yaml

    service_type: rgw
    service_id: realm.zone
    placement:
      hosts:
        - host1701
        - host1702
        - host1703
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

``service_id`` is required for ``container``, ``ingress``, ``iscsi``, ``mds``,
``nfs``, ``nvmeof``, ``rgw`` and ``smb`` services, and for ``osd``
specifications applied with ``ceph orch apply -i``. Other service types do
not use it: most, such as ``mon``, ``mgr`` and the monitoring types, ignore
it, and some, such as ``ceph-exporter`` and ``node-proxy``, reject it.

In addition to parameters such as ``placement`` or ``networks``, you can set
Ceph configuration options for the service in the ``config`` section. Each
time cephadm reconciles a managed service, it compares each option in
``config`` with the current value and, if they differ, runs
``ceph config set <who> <option> <value>``. ``<who>`` depends on the service
type:

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Service type
     - ``<who>``
   * - ``mon``, ``mgr``, ``mds`` and ``osd``
     - The service name, for example ``mon`` or ``mds.fs1701``
   * - ``rgw``, ``rgw-gap-list``, ``nfs``, ``iscsi``, ``nvmeof``, ``smb``,
       ``rbd-mirror``, ``crash`` and ``ceph-exporter``
     - ``client.`` followed by the service name, for example
       ``client.rgw.realm.zone``
   * - All other service types
     - ``mon``

When the service is removed, cephadm removes these options with
``ceph config rm``. Cephadm raises a health warning when an option in
``config`` is invalid or cannot be set. See `Troubleshooting`_.

The properties common to every service specification are:

.. py:currentmodule:: ceph.deployment.service_spec

.. autoclass:: ServiceSpec
   :members:

Each service type can have additional service-specific properties.

A service of type ``osd`` is described in :ref:`drivegroups`.

To apply several service specifications at once, pass a multi-document YAML
file to ``ceph orch apply -i``:

.. warning::

   The ``osd`` specification in this example sets ``data_devices`` to
   ``all: true``, which matches all devices: cephadm creates OSDs on every
   available device of each matching host. On a cluster that holds data, name
   the devices instead. See :ref:`drivegroups`.

.. prompt:: bash # auto

    # cat <<EOF | ceph orch apply -i -
    service_type: mon
    placement:
      host_pattern: "host170[1-3]"
    ---
    service_type: mgr
    placement:
      host_pattern: "host170[1-3]"
    ---
    service_type: osd
    service_id: default_drive_group
    placement:
      host_pattern: "host170[4-5]"
    data_devices:
      all: true
    EOF

The command prints one ``Scheduled <service-name> update...`` line for each
specification.


.. _orchestrator-cli-service-spec-retrieve:

Retrieving the Running Service Specification
--------------------------------------------

To change a service that is already running, export its specification, edit
the file and apply it again. To export the specification of one service, run
a command of the following form:

.. prompt:: bash #

   ceph orch ls --service-name rgw.<realm>.<zone> --export > rgw.<realm>.<zone>.yaml

To export the specifications of all services of one type, for example
``mgr``, run the following command:

.. prompt:: bash #

   ceph orch ls --service-type mgr --export > mgr.yaml

To change a specification and apply it again, see
`Updating Service Specifications`_.


Updating Service Specifications
-------------------------------

Some changes, such as updating the RGW HTTP port, require you to update the
existing specification:

#. Export the current ``ServiceSpec`` to a file:

   .. prompt:: bash #

      ceph orch ls --service_name=<service-name> --export > myservice.yaml

   The command writes the specification to ``myservice.yaml``.

#. Update the YAML file:

   .. prompt:: bash #

      vi myservice.yaml

#. Preview the changes:

   .. prompt:: bash #

      ceph orch apply -i myservice.yaml --dry-run

   The command prints preview tables of what cephadm would change, and does
   not save the specification.

#. Apply the new ``ServiceSpec``:

   .. prompt:: bash #

      ceph orch apply -i myservice.yaml

   The command prints ``Scheduled <service-name> update...``.


.. _orchestrator-cli-placement-spec:

Daemon Placement
================

For the orchestrator to deploy a *service*, it needs to know where to deploy
*daemons*, and how many to deploy. This is the role of a placement
specification. Placement specifications can either be passed as command-line
arguments or in a YAML file. A placement has these fields:

.. list-table::
   :header-rows: 1
   :widths: 15 40 25 20

   * - Field
     - On the command line (``--placement``)
     - Selects
     - See
   * - ``hosts``
     - Host names separated by spaces, commas or semicolons, such as
       ``"host1701 host1702"``. A :term:`Monitor <Ceph Monitor>` entry can
       add a network and a name.
     - The named hosts
     - `Explicit Placements`_
   * - ``label``
     - ``label:<label>``
     - Hosts that carry the label
     - `Placement by Labels`_
   * - ``host_pattern``
     - A pattern such as ``'host170[1-3]'`` (fnmatch), or
       ``'regex:<expression>'``
     - Hosts whose names match
     - `Placement by Pattern Matching`_
   * - ``count``
     - A number first, such as ``"3"`` or
       ``"2 host1701 host1702 host1703"``, or ``count:<n>``
     - How many daemons the service has
     - `Changing the Number of Daemons`_
   * - ``count_per_host``
     - ``count-per-host:<n>``
     - How many daemons run on each selected host
     - `Co-location of Daemons`_

.. note::

   Cephadm enforces these rules:

   - ``hosts`` cannot be combined with ``label`` or with ``host_pattern``.
   - ``count`` cannot be combined with ``count_per_host``.
   - ``count_per_host`` needs ``label``, ``hosts`` or ``host_pattern``, and
     cannot be combined with ``hosts`` entries that carry a network or a
     name.
   - ``count`` and ``count_per_host`` are whole numbers of at least 1.

.. note::

   Cephadm will not deploy daemons on hosts with the ``_no_schedule`` label;
   see :ref:`cephadm-special-host-labels`.

.. warning::

   Each ``ceph orch apply <service-name>`` command replaces the placement that
   the command before it set. Name all hosts in one command, or use a YAML
   specification.

For example:

.. prompt:: bash #

   ceph orch apply mon host1701
   ceph orch apply mon host1702
   ceph orch apply mon host1703

This leaves the ``mon`` service specification with only one host:
``host1703``. Cephadm then deploys a Monitor on ``host1703``, and removes the
Monitors on the other hosts only if the remaining Monitors can keep quorum.

To make certain that a Monitor is applied to each of these three hosts, name
them in one command:

.. prompt:: bash #

   ceph orch apply mon "host1701,host1702,host1703"

You can also use a YAML file. Instead of the ``ceph orch apply mon``
commands, run a command of this form:

.. prompt:: bash #

   ceph orch apply -i file.yaml

Here is a sample ``file.yaml`` file:

.. code-block:: yaml

    service_type: mon
    placement:
      hosts:
       - host1701
       - host1702
       - host1703


Explicit Placements
-------------------

To place daemons on specific hosts, name the hosts:

.. prompt:: bash #

   ceph orch apply prometheus --placement="host1701 host1702 host1703"

Or in YAML:

.. code-block:: yaml

    service_type: prometheus
    placement:
      hosts:
        - host1701
        - host1702
        - host1703

For Monitors, a host entry can also carry the network address and the name of
the daemon:

.. prompt:: bash #

   ceph orch daemon add mon --placement="host1701:[v2:192.0.2.1:3300,v1:192.0.2.1:6789]=name"

where ``[v2:192.0.2.1:3300,v1:192.0.2.1:6789]`` is the network address of the
Monitor and ``=name`` specifies the name of the new Monitor.


.. _orch-placement-by-labels:

Placement by Labels
-------------------

Daemon placement can be limited to hosts that match a specific label. To add
a label to a host, run ``ceph orch host label add <hostname> <label>``.
``ceph orch host ls`` shows the current hosts and their labels. For example,
to add the label ``mylabel`` to three hosts and check the result, run these
commands:

.. prompt:: bash #

   ceph orch host label add host1701 mylabel
   ceph orch host label add host1702 mylabel
   ceph orch host label add host1703 mylabel
   ceph orch host ls

.. code-block:: console

    HOST      ADDR       LABELS   STATUS
    host1701  10.1.2.11  mylabel
    host1702  10.1.2.12  mylabel
    host1703  10.1.2.13  mylabel
    host1704  10.1.2.14
    host1705  10.1.2.15
    5 hosts in cluster

Now, tell cephadm to deploy daemons based on the label by running this
command:

.. prompt:: bash #

   ceph orch apply prometheus --placement="label:mylabel"

Or in YAML:

.. code-block:: yaml

    service_type: prometheus
    placement:
      label: "mylabel"

For more about host labels, see :ref:`orchestrator-host-labels`.


.. _cephadm-services-placement-by-pattern-matching:

Placement by Pattern Matching
-----------------------------

Daemons can be placed on hosts using a host pattern as well. By default, the
host pattern is matched using
`fnmatch <https://docs.python.org/3/library/fnmatch.html>`_, which supports
UNIX shell-style wildcards:

.. prompt:: bash #

   ceph orch apply prometheus --placement='host170[1-3]'

Or in YAML:

.. code-block:: yaml

    service_type: prometheus
    placement:
      host_pattern: "host170[1-3]"

To place a service on *all* hosts, use ``"*"``:

.. prompt:: bash #

   ceph orch apply node-exporter --placement='*'

Or in YAML:

.. code-block:: yaml

    service_type: node-exporter
    placement:
      host_pattern: "*"

The host pattern also supports regular expressions. To use a regular
expression, add ``regex:`` to the start of the pattern on the command line,
or set the ``pattern_type`` field to ``regex`` in YAML.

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

   ceph orch apply prometheus --placement="2 host1701 host1702 host1703"

If the count is bigger than the number of hosts, the result depends on the
service type. For a service type that does not allow more than one daemon on
a host, such as ``prometheus``, cephadm deploys one daemon per host:

.. prompt:: bash #

   ceph orch apply prometheus --placement="3 host1701 host1702"

The command immediately above results in two Prometheus daemons.

For ``mds``, ``rgw``, ``rgw-gap-list``, ``nfs`` and ``rbd-mirror`` services,
and for ``mgr`` when ``mgr_standby_modules`` is ``false``, cephadm places more
than one daemon on a host to reach the count. See :ref:`cephadm_co_location`.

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
        - host1701
        - host1702
        - host1703


.. _cephadm_co_location:

Co-location of Daemons
----------------------

Cephadm supports the deployment of multiple daemons on the same host:

.. code-block:: yaml

    service_type: rgw
    service_id: rgw1701
    placement:
      label: rgw
      count_per_host: 2

The main reason for deploying multiple daemons per host is an additional
performance benefit for running multiple RGW and MDS daemons on the same host.

See :ref:`cephadm_mgr_co_location` and
:ref:`cephadm-rgw-designated_gateways`.


Algorithm Description
---------------------

Cephadm's declarative state consists of a list of service specifications
containing placement specifications. Cephadm continually compares a list of
daemons actually running in the cluster against the list in the service
specifications, and adds new daemons and removes old daemons as necessary to
conform to the service specifications. To do so, cephadm does the following:

#. Cephadm selects a list of candidate hosts:

   - the hosts that the placement names explicitly, if it names any;
   - otherwise, the hosts that carry the label, narrowed to the hosts that
     match ``host_pattern`` when the placement also gives one;
   - otherwise, the hosts that match ``host_pattern``;
   - otherwise, when the placement gives only a count, all known hosts.

#. Cephadm is aware of existing daemons running services and tries to avoid
   moving them.

#. If the placement gives a count, cephadm deploys or removes daemons to reach
   it. It chooses hosts for new daemons among the candidates in a random
   order, which stays the same for each service name. If the count is bigger
   than the number of candidate hosts, the result depends on the service type
   (see `Changing the Number of Daemons`_). If the placement gives no count,
   cephadm deploys one daemon on each candidate host, or ``count_per_host``
   daemons on each when the placement sets it.

#. Cephadm removes daemons on hosts that are outside of the list of candidate
   hosts.

Cephadm supports the deployment of a specific number of daemons. Consider the
following service specification:

.. code-block:: yaml

    service_type: mds
    service_id: fs1701
    placement:
      count: 3
      label: fs1701

This service specification instructs cephadm to deploy three daemons on hosts
labeled ``fs1701`` across the cluster.

If there are fewer than three daemons deployed on the candidate hosts, cephadm
randomly chooses hosts on which to deploy new daemons.

If there are more than three daemons deployed on the candidate hosts, cephadm
removes existing daemons.


.. _cephadm-extra-container-args:

Extra Container Arguments
=========================

.. warning::

   Use only arguments that the ``run`` command of your container engine
   supports. An argument that the ``run`` command does not support, or an
   invalid value, stops the daemon from starting.

.. note::

   For arguments passed to the process running inside the container rather
   than for the container runtime itself, see
   :ref:`cephadm-extra-entrypoint-args`.

To pass extra arguments to the container engine for specific cases, list them
under ``extra_container_args``. For example, to limit the number of CPUs that
the Monitor daemons use, apply a specification like this:

.. code-block:: yaml

    service_type: mon
    service_name: mon
    placement:
      hosts:
        - host1701
        - host1702
        - host1703
    extra_container_args:
      - "--cpus=2"

Each Monitor daemon is then deployed with ``--cpus=2``.

An item in the ``extra_container_args`` list takes one of these forms:

.. list-table::
   :header-rows: 1
   :widths: 35 30 35

   * - List item
     - How cephadm passes it
     - Example
   * - A string
     - Split on spaces into several arguments
     - ``"--cpus 2"`` becomes ``["--cpus", "2"]``
   * - A mapping with ``argument`` and ``split: true``
     - Split on spaces into several arguments
     - ``argument: "--cpuset-cpus 1-3,7-11"``, ``split: true``
   * - A mapping with ``argument`` and ``split: false``, or with no
       ``split`` key
     - One argument, with its spaces kept
     - ``argument: "--annotation=com.example.name=my favorite mon"``

In a mapping, the ``argument`` key is required and its value must be a single
string. The ``split`` key is optional, takes the boolean value ``true`` or
``false``, and defaults to ``false``.

A string item that contains spaces:

.. code-block:: yaml

    service_type: mon
    service_name: mon
    placement:
      hosts:
        - host1701
        - host1702
        - host1703
    extra_container_args:
      - "--cpus 2"

Mapping items:

.. code-block:: yaml

    service_type: mon
    service_name: mon
    placement:
      hosts:
        - host1701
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

   For arguments intended for the container runtime rather than the process
   inside it, see :ref:`cephadm-extra-container-args`.

Cephadm appends the arguments listed under ``extra_entrypoint_args`` to the
arguments passed to the entrypoint process running within a container. For
example, to set the collector textfile directory for the ``node-exporter``
service, apply a specification like this:

.. code-block:: yaml

    service_type: node-exporter
    service_name: node-exporter
    placement:
      host_pattern: '*'
    extra_entrypoint_args:
      - "--collector.textfile.directory=/var/lib/node_exporter/textfile_collector2"

The items in the ``extra_entrypoint_args`` list take the same forms as the
items of ``extra_container_args`` (see :ref:`cephadm-extra-container-args`).
For example, the string ``--debug_ms 10`` becomes ``["--debug_ms", "10"]``.

A string item that contains spaces:

.. code-block:: yaml

    service_type: mon
    service_name: mon
    placement:
      hosts:
        - host1701
        - host1702
        - host1703
    extra_entrypoint_args:
      - "--debug_ms 2"

Mapping items:

.. code-block:: yaml

    # A theoretical data migration service
    service_type: pretend
    service_name: imagine1
    placement:
      hosts:
        - host1701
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

To give a daemon extra config files, list them under ``custom_configs`` in
its service specification. Each entry gives both the content of the config
file and the location (``mount_path``) within the daemon's container at which
it should be mounted.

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

#. Write a service specification with ``custom_configs``. For example:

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

#. Apply the specification. Run a command of the following form:

   .. prompt:: bash #

      ceph orch apply -i <spec-file>

   The command prints ``Scheduled <service-name> update...``.

#. Redeploy the daemons of the service, so that the new config files are
   mounted within their containers. Run a command of the following form:

   .. prompt:: bash #

      ceph orch redeploy <service-name>

   For example:

   .. prompt:: bash #

      ceph orch redeploy grafana

   The command prints one line ``Scheduled to redeploy <daemon-name> on host
   '<host>'`` for each daemon of the service. The files are mounted only
   after this step.


.. _orch-rm:

Removing a Service
==================

To remove a service and its daemons, run a command of the following form:

.. prompt:: bash #

   ceph orch rm <service-name>

For example:

.. prompt:: bash #

   ceph orch rm rgw.rgw1701

The command prints ``Removed service <service-name>``.

The ``mon`` and ``mgr`` services cannot be removed. Removing an ``osd`` service
removes only the service specification: the OSD daemons remain, and cephadm
asks for ``--force`` when the service still has OSDs, with the message
``If <service-name> is removed then the following OSDs will remain, --force
to proceed anyway``.

.. note::

   For an ``nfs.<id>`` service, ``ceph orch rm`` removes only the NFS daemons
   and prints a ``WARNING`` that the RADOS config objects, exports and ingress
   service are not cleaned up. To remove those as well, use
   ``ceph nfs cluster rm <id>``.

The same command accepts ``--force`` and ``--force-delete-data``. The
``--force-delete-data`` option is not available in Squid, Tentacle or
Umbrella. To have cephadm remove on-disk data for supported daemon types
instead of relocating it under ``<fsid>/removed/``, run a command of the
following form:

.. warning::

   By default, when cephadm removes a ``mon``, ``osd`` or ``prometheus``
   daemon, it moves the daemon's data directory under ``<fsid>/removed/``.
   With ``--force-delete-data``, cephadm deletes these data directories
   instead. ``--force-delete-data`` requires ``--force``.

.. prompt:: bash #

   ceph orch rm <service-name> --force --force-delete-data


.. _cephadm-spec-unmanaged:

Disabling Automatic Deployment of Daemons
=========================================

Cephadm supports disabling the automated deployment and removal of daemons on
a per-service basis. The CLI supports two commands for this:
``ceph orch set-unmanaged`` and ``ceph orch set-managed``.

To fully remove a service, see :ref:`orch-rm`. For the special handling of
unmanaged OSDs, see :ref:`cephadm-osd-declarative`. To pause cephadm for the
whole cluster, see :ref:`cephadm-pause`.


Disabling Automatic Management of Daemons
-----------------------------------------

The ``ceph orch set-unmanaged`` and ``ceph orch set-managed`` commands take
the service name (as reported in ``ceph orch ls``) as the only argument.

To set ``unmanaged: true`` for the ``mon`` service, run the following command:

.. prompt:: bash #

   ceph orch set-unmanaged mon

The command prints ``Set unmanaged to True for service mon``. If the service
is already unmanaged, it prints ``Service mon already marked unmanaged. No
action taken.``

To set ``unmanaged: false`` for the ``mon`` service, run the following
command:

.. prompt:: bash #

   ceph orch set-managed mon

The command prints ``Set unmanaged to False for service mon``.

You can also disable the automatic management of daemons by setting
``unmanaged=True`` in the :ref:`orchestrator-cli-service-spec`, as in this
``mgr.yaml``:

.. code-block:: yaml

    service_type: mgr
    unmanaged: true
    placement:
      label: mgr

.. prompt:: bash #

   ceph orch apply -i mgr.yaml

The output includes a line that starts with ``NOTE: mgr is unmanaged. The
spec has been saved but daemon changes will take effect only when the service
becomes managed``.

While ``unmanaged: true`` is set on a service spec:

- Cephadm stops reconciling that service: it does not deploy, remove,
  restart, redeploy, or reconfigure its daemons to match the spec, even if
  the placement specification matches additional hosts.
- Running ``ceph orch apply`` still saves the updated spec, but daemon
  changes take effect only after the service becomes managed again.
- Commands such as ``ceph orch daemon restart``,
  ``ceph orch daemon redeploy``, or ``ceph orch daemon reconfig`` print
  ``Scheduled...`` and append a short ``NOTE`` that the operation will take
  effect only when the service becomes managed.

To apply pending spec or scheduled daemon changes, temporarily re-enable
automatic management:

#. Set the service to managed:

   .. prompt:: bash #

      ceph orch set-managed <service-name>

#. Wait for the reconciliation loop to apply the changes. Check progress
   with the following command:

   .. prompt:: bash #

      ceph orch ls

#. Set the service back to unmanaged:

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

   Use this workflow only in rare cases.

.. warning::

   Setting the service back to managed (removing ``unmanaged: true`` from the
   service spec) enables the reconciliation loop for this service and might
   lead to the removal of the daemon, depending on the placement spec.

#. Set the service to unmanaged, either with ``ceph orch set-unmanaged`` or
   by getting the existing spec, adding ``unmanaged: true``, and applying the
   modified spec (see `Disabling Automatic Management of Daemons`_):

   .. prompt:: bash #

      ceph orch set-unmanaged <service-name>

   The command prints ``Set unmanaged to True for service <service-name>``.

#. Deploy the daemon. Run a command of the following form:

   .. prompt:: bash #

      ceph orch daemon add <daemon-type> --placement=<placement spec>

   For example:

   .. prompt:: bash #

      ceph orch daemon add mgr --placement=host1701

   The command prints ``Deployed <daemon-name> on host '<host>'``.


Removing a Daemon from a Host Manually
--------------------------------------

.. note::

   For managed services (``unmanaged=False``), cephadm will automatically
   deploy a new daemon a few seconds later.

Removing an ``osd``, ``mon`` or ``prometheus`` daemon requires ``--force``.
The command also accepts ``--force-delete-data``. See the warning in
`Removing a Service`_.

To manually remove a daemon, run a command of the following form:

.. prompt:: bash #

   ceph orch daemon rm <daemon name>... [--force]

For example:

.. prompt:: bash #

   ceph orch daemon rm mgr.host1701.xyzxyz

The command prints one line ``Removed <daemon-name> from host '<host>'`` for
each daemon.


Verification
============

- Check the service:

  .. prompt:: bash #

     ceph orch ls --service_name <service-name>

  In the ``RUNNING`` column, the number of running daemons equals the number
  expected, as in ``3/3``. For an ``osd`` service, the column shows one
  number, the running OSDs. The ``PLACEMENT`` column shows the placement, or
  ``<unmanaged>`` for an unmanaged service.

- Check the daemons of the service:

  .. prompt:: bash #

     ceph orch ps --service_name <service-name>

  The ``STATUS`` column shows ``running`` for each daemon.


Troubleshooting
===============

- **"Cannot add Service: id required" from "ceph orch apply".** The service
  type requires a ``service_id``: ``container``, ``ingress``, ``iscsi``,
  ``mds``, ``nfs``, ``nvmeof``, ``rgw`` or ``smb``. Add ``service_id`` to the
  specification, then apply it again.
- **"Please provide the service_id field in your OSD spec" from "ceph orch
  apply -i".** An ``osd`` specification applied from a file needs a
  ``service_id``. Add one (see :ref:`drivegroups`), then apply it again.
- **"Invalid config option <option> in spec" from "ceph orch apply -i".** An
  option in the ``config`` section is not a known Ceph configuration option.
  Correct or remove the option, then apply the specification again.
- **"Invalid YAML received : ..." from "ceph orch apply -i".** The file is
  not valid YAML. The rest of the message names the problem. Correct the
  file, then apply it again.
- **"Host and label are mutually exclusive", "cannot combine host patterns
  and hosts", "cannot combine count and count-per-host" or "count-per-host
  must be combined with label or hosts or host_pattern".** The placement
  breaks one of the rules in `Daemon Placement`_. Change the placement, then
  apply it again.
- **CEPHADM_INVALID_CONFIG_OPTION, "Ignoring <n> invalid config option(s)",
  in "ceph health detail".** Cephadm found invalid configuration parameters
  in the ``config`` section of a specification, and skipped them. Correct or
  remove the options named in the detail lines, then apply the specification
  again.
- **CEPHADM_FAILED_SET_OPTION, "Failed to set <n> option(s)", in "ceph health
  detail".** An error occurred while cephadm tried to apply an option from
  the ``config`` section. The detail lines give the error for each option.
  Correct the value, then apply the specification again.
- **"No daemons reported" from "ceph orch ps --daemon_type mds --daemon_id
  <fs_name>".** The ID of an MDS daemon also holds the short host name and a
  suffix, and ``--daemon_id`` must match the whole ID. Filter by service
  name instead: ``ceph orch ps --service_name mds.<fs_name>``.
- **"The mon and mgr services cannot be removed" from "ceph orch rm".** These
  services cannot be removed. With ``--force``, cephadm only answers
  ``Unable to remove <service-name> service.`` and suggests marking the
  service as unmanaged. To stop cephadm from changing their daemons, set the
  service to unmanaged instead (see `Disabling Automatic Management of
  Daemons`_).
- **"--force-delete-data requires --force" from "ceph orch rm" or "ceph orch
  daemon rm".** ``--force-delete-data`` was given without ``--force``. Read
  the warning in `Removing a Service`_, then add ``--force``.
- **"must pass --force to remove daemon with potentially precious data for
  <daemon-name>" from "ceph orch daemon rm".** The daemon is an ``osd``,
  ``mon`` or ``prometheus`` daemon. Check that you mean to remove it, then
  add ``--force``.


Next Steps
==========

- Deploy OSDs from a service specification. See :ref:`drivegroups`.
- Label hosts for placement. See :ref:`orchestrator-host-labels`.
- Watch cephadm apply your changes. See :ref:`watching_cephadm_logs`.


Additional Resources
====================

- :ref:`orchestrator-cli-module`
- :ref:`orchestrator-cli-host-management`
- :ref:`cephadm-pause`
- :ref:`cephadm-osd-declarative`
