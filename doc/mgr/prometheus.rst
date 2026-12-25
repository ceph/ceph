.. _mgr-prometheus:

=================
Prometheus Module
=================

.. meta::
   :description: The Manager prometheus module that exports Ceph cluster metrics: its options, TLS, cache, health check and RBD metrics, metric names and labels, and Prometheus server settings.
   :ceph-page-type: reference

The Manager ``prometheus`` module is a Prometheus exporter. The active
Manager serves cluster metrics at the path ``/metrics`` in the Prometheus
text exposition format (see the Prometheus `documentation
<https://prometheus.io/docs/instrumenting/exposition_formats/#prometheus-text-format>`_).
A request for ``/`` returns a short HTML page that links to ``/metrics``,
and a request with query parameters is refused with HTTP status 404. By
default, the module collects the metrics in the background once per
:confval:`mgr/prometheus/scrape_interval` and answers each scrape from that
cache.

.. note:: Ceph daemon performance counters are no longer exported by
   this module by default. That job has moved to the ``ceph-exporter``
   daemon, which cephadm deploys on every host and which reads the
   counters directly from the local daemon admin sockets. The
   ``prometheus`` module continues to provide cluster-level metrics and
   RBD image metrics. Its ``ceph prometheus file_sd_config`` command
   prints the Manager endpoints in the Prometheus file-based service
   discovery format. In a cephadm deployment, the service discovery
   endpoint that Prometheus uses is served by the ``cephadm`` module
   (see :ref:`mgr-cephadm-monitoring`). See
   :ref:`monitoring` for an overview of the monitoring stack and
   `Ceph daemon performance counters metrics`_ below for how to
   re-enable the old behavior.

Enabling Prometheus output
==========================

Enable the ``prometheus`` module by running the below command :

.. prompt:: bash #

   ceph mgr module enable prometheus

ceph-exporter
=============

``ceph-exporter`` works alongside the Prometheus manager module. The two
components have distinct responsibilities:

- The **Prometheus manager module** exposes all cluster-level metrics. By
  default it does not export Ceph daemon performance counters. To export
  them from the module as well, set the module option
  :confval:`mgr/prometheus/exclude_perf_counters` to ``false``.
- The **ceph-exporter daemon** runs on each host in the cluster. It reads the
  performance counters of the Ceph daemons on that host, other than Manager
  daemons, from their admin sockets and exposes them as Prometheus metrics.
  It also exposes a few metrics of its own, such as
  ``ceph_exporter_scrape_time`` and, in Tentacle and later releases,
  ``ceph_daemon_socket_up``.

Configuration
-------------

.. note::

    The ``prometheus`` Manager module must be restarted to apply configuration changes.

.. mgr_module:: prometheus
.. confval:: server_addr
.. confval:: server_port
.. confval:: scrape_interval
.. confval:: cache
.. confval:: stale_cache_strategy
.. confval:: rbd_stats_pools
.. confval:: rbd_stats_pools_refresh_interval
.. confval:: standby_behaviour
.. confval:: standby_error_status_code
.. confval:: exclude_perf_counters
.. confval:: healthcheck_history_max_entries
.. confval:: ssl
.. confval:: ssl_server_port
.. confval:: crt_file
.. confval:: key_file

By default the module will accept HTTP requests on port ``9283`` on all IPv4
and IPv6 addresses on the host.  The port and listen address are
configurable with ``ceph config set``, with keys
``mgr/prometheus/server_addr`` and ``mgr/prometheus/server_port``.  This port
is registered with Prometheus's `registry
<https://github.com/prometheus/prometheus/wiki/Default-port-allocations>`_.

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/server_addr 0.0.0.0
   ceph config set mgr mgr/prometheus/server_port 9283

SSL/TLS Support
^^^^^^^^^^^^^^^

.. note::

   Native TLS for the metrics endpoint is available in Vampire and later
   releases. Earlier releases do not have the ``ssl``,
   ``ssl_server_port``, ``crt_file`` and ``key_file`` options or the
   ``ceph prometheus set-ssl-certificate`` commands.

.. note::

   For cephadm deployments, TLS for the monitoring stack is managed by
   cephadm itself. Use the ``secure_monitoring_stack`` option instead of
   the manual configuration described below. See "Enabling Security for the
   Monitoring Stack" in :ref:`mgr-cephadm-monitoring` for details.

The Prometheus module can be configured to serve metrics over HTTPS
(HTTP secured with TLS). This is intended for non-cephadm deployments
(e.g., Rook or standalone). TLS is disabled by default. To enable it,
provide a certificate and key, then set the ``ssl`` option to ``true``:

.. prompt:: bash #

   ceph prometheus set-ssl-certificate -i /path/to/cert.pem
   ceph prometheus set-ssl-certificate-key -i /path/to/key.pem
   ceph config set mgr mgr/prometheus/ssl true

When TLS is enabled, the module will listen on port ``9284`` by default instead
of ``9283``. The TLS port is configurable:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/ssl_server_port 9284

Alternatively, instead of injecting certificates via the CLI, you can point
to certificate files on disk:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/crt_file /path/to/cert.pem
   ceph config set mgr mgr/prometheus/key_file /path/to/key.pem
   ceph config set mgr mgr/prometheus/ssl true

.. note::

   Certificates configured with ``ceph prometheus set-ssl-certificate`` and
   ``ceph prometheus set-ssl-certificate-key`` take precedence over
   ``crt_file`` and ``key_file``. To switch to file-based certificates, clear
   the stored certificate and key first:

   .. prompt:: bash #

      ceph prometheus clear-ssl-certificate

To set a certificate for one Manager daemon, pass its ID without the
``mgr.`` prefix. For example, the ID for ``mgr.a`` is ``a``:

.. prompt:: bash #

   ceph prometheus set-ssl-certificate a -i /path/to/cert.pem
   ceph prometheus set-ssl-certificate-key a -i /path/to/key.pem

To disable TLS and revert to HTTP:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/ssl false

.. note::

   The module must be restarted after changing TLS settings:

   .. prompt:: bash #

      ceph mgr module disable prometheus
      ceph mgr module enable prometheus

.. note::

   When TLS is enabled, the module listens on a different port (``9284``
   by default). Update your Prometheus scrape configuration to use
   ``https`` and the new port.

.. warning::

    The :confval:`mgr/prometheus/scrape_interval` of this module should match
    Prometheus' scrape interval to work properly.

The scrape interval in the module is used for caching purposes
and to determine when a cache is stale.

It is not recommended to use a scrape interval below 10 seconds.  It is
recommended to use 15 seconds as scrape interval, though, in some cases it
might be useful to increase the scrape interval.

To set a different scrape interval in the Prometheus module, set
``scrape_interval`` to the desired value:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/scrape_interval 20

On large clusters (>1000 OSDs), the time to fetch the metrics may become
significant.  Without the cache, the Prometheus manager module could, especially
in conjunction with multiple Prometheus instances, overload the manager and lead
to unresponsive or crashing Ceph Manager instances.  Hence, the cache is enabled
by default.  This means that there is a possibility that the cache becomes
stale.  The cache is considered stale when the time to fetch the metrics from
Ceph exceeds the configured :confval:`mgr/prometheus/scrape_interval`.

If that is the case, **a warning will be logged** and the module will either
respond with a 503 HTTP status code (service unavailable) or
it will return the content of the cache, even though it might be stale.

This behavior is set by ``mgr/prometheus/stale_cache_strategy``. Its default
value, ``log``, behaves like ``fail``: the module returns a 503 HTTP status
code (service unavailable). Any value other than ``return`` also behaves like
``fail``. You can set other options using the ``ceph config
set`` commands.

To configure the module to respond with possibly stale data, set
the cache strategy to ``return``:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/stale_cache_strategy return

To configure the module to respond with "service unavailable", set it to ``fail``:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/stale_cache_strategy fail

If you are confident that you don't require the cache, you can disable it:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/cache false

If you are using the ``prometheus`` module behind a reverse proxy or
load balancer, you can simplify discovery of the active instance by switching
to ``error``-mode:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/standby_behaviour error

If set, the ``prometheus`` module will respond with a HTTP error when requesting ``/``
from the standby instance. The default error code is 500, but you can configure
the HTTP response code with:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/standby_error_status_code 503

Valid error codes are between 400-599.

To switch back to the default behaviour, simply set the config key to ``default``:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/standby_behaviour default

Ceph Health Checks
------------------

The Manager ``prometheus`` module tracks and maintains a history of Ceph health checks,
exposing them to the Prometheus server as discrete metrics. This lets you write
Prometheus alerting rules for specific health checks. Prometheus sends the
alerts that these rules raise to Alertmanager.

The metrics take the following form:

::

    # HELP ceph_health_detail healthcheck status by type (0=inactive, 1=active)
    # TYPE ceph_health_detail gauge
    ceph_health_detail{name="OSDMAP_FLAGS",severity="HEALTH_WARN",message=""} 0.0
    ceph_health_detail{name="OSD_DOWN",severity="HEALTH_WARN",message=""} 1.0
    ceph_health_detail{name="PG_DEGRADED",severity="HEALTH_WARN",message=""} 1.0

The ``message`` label is in Umbrella and later releases. It is empty except
for a few health checks, such as ``CEPHADM_CERT_ERROR``, for which it holds
details of the check.

The module also maintains an in-memory history of health-check states.
It saves the history in the Monitors' configuration key store, so the
history survives a Manager restart or failover. The
:confval:`mgr/prometheus/healthcheck_history_max_entries` option limits the
number of entries (default: 1000); when the history is full, the oldest entry
is dropped. The module reads this option only when it starts, so restart the
module after you change it.

This setting helps avoid unbounded memory growth in large or long-lived clusters.

The health check history may be retrieved and cleared by running the following commands:

.. prompt:: bash #

   ceph healthcheck history ls [--format {plain|json|json-pretty|yaml}]
   ceph healthcheck history clear

The ``ceph healthcheck history ls`` command provides an overview of the health checks that the cluster has
encountered since the last ``clear`` command was issued:

.. prompt:: bash #

   ceph healthcheck history ls

::

    Healthcheck Name          First Seen (UTC)      Last seen (UTC)       Count  Active
    OSDMAP_FLAGS              2021/09/16 03:17:47   2021/09/16 22:07:40       2    No
    OSD_DOWN                  2021/09/17 00:11:59   2021/09/17 00:11:59       1   Yes
    PG_DEGRADED               2021/09/17 00:11:59   2021/09/17 00:11:59       1   Yes
    3 health check(s) listed


.. _prometheus-rbd-io-statistics:
.. _rbd-io-statistics:

RBD I/O statistics
------------------

The ``prometheus`` module can optionally collect RBD per-image I/O statistics by enabling
dynamic OSD performance counters. Statistics are gathered for all images
in the pools that are named in the ``mgr/prometheus/rbd_stats_pools``
configuration parameter and have the ``rbd`` application enabled. The module
ignores any other pool in the list. The parameter is a comma or space separated list
of ``pool[/namespace]`` entries. If the RBD namespace is not specified,
statistics are collected for all namespaces in the pool.

To enable collection of stats for RBD pools named ``pool1``, ``pool2`` and ``poolN``:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/rbd_stats_pools "pool1,pool2,poolN"

A wildcard can be used to indicate all pools or namespaces:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/rbd_stats_pools "*"

The module maintains a list of all available images by scanning the specified
pools and namespaces. The refresh period is
configurable via the ``mgr/prometheus/rbd_stats_pools_refresh_interval``
parameter, which defaults to 300 seconds (5 minutes). The module will
force refresh earlier if it detects statistics from a previously unknown
RBD image.

To set the sync interval to 10 minutes run the following command:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/rbd_stats_pools_refresh_interval 600

Ceph daemon performance counters metrics
-----------------------------------------

With the introduction of the ``ceph-exporter`` daemon, the ``prometheus`` module will no longer export Ceph daemon
perf counters as Prometheus metrics by default. However, one may re-enable exporting these metrics by setting
the module option ``exclude_perf_counters`` to ``false``:

.. prompt:: bash #

   ceph config set mgr mgr/prometheus/exclude_perf_counters false

Statistic names and labels
==========================

Prometheus metric names are the Ceph native names with ``ceph_`` prepended.
The characters ``.``, ``/``, ``-``, spaces and the sequence ``::`` become
``_``. A ``+`` becomes ``_plus``, and a ``-`` at the end of a name becomes
``_minus``: for example, the MDS counter ``mds_mem.ino-`` is exported as
``ceph_mds_mem_ino_minus``.

Daemon statistics have a ``ceph_daemon`` label with a value
that identifies the type and ID of the daemon they come from,
for example ``osd.123``. Statistics from RGW daemons have an ``instance_id``
label instead, and ``ceph_rgw_metadata`` maps each ``instance_id`` to its
``ceph_daemon`` name.
A given metric may be reported by multiple types of daemon, so for
example when querying an OSD's RocksDB stats, you may constrain
the query with a pattern of the form ``ceph_daemon=~'osd.*'`` so that Monitor
RocksDB metrics are excluded.

Cluster statistics (i.e. those global to the Ceph cluster)
have labels appropriate to the entity for which they are reported.  For example,
metrics relating to pools have a ``pool_id`` label.

Long-running averages, such as latency counters, are exported as a pair of
metrics: ``<name>_sum``, the total (in seconds for daemon time counters), and
``<name>_count``, the number of events.
This is similar to how histograms are represented in `Prometheus <https://prometheus.io/docs/concepts/metric_types/#histogram>`_
and they are  treated `similarly <https://prometheus.io/docs/practices/histograms/>`_.

Pool and OSD metadata series
----------------------------

Series are exported to facilitate displaying and querying on
certain metadata fields.

Pools have a ``ceph_pool_metadata`` metric of the following form:

::

    ceph_pool_metadata{pool_id="2",name="cephfs_metadata_a",type="replicated",description="replica:3",compression_mode="none",application="Filesystem"} 1.0

The ``application`` label exists in Tentacle and later releases.

OSDs have a ``ceph_osd_metadata`` metric of the following form:

::

    ceph_osd_metadata{back_iface="eth1",ceph_daemon="osd.0",cluster_addr="172.21.9.34",device_class="ssd",front_iface="eth0",hostname="senta04",objectstore="bluestore",public_addr="172.21.9.34",ceph_version="ceph version 20.2.4 (<sha1>) tentacle (stable)"} 1.0

.. _prometheus-osd-crush-location:

OSD CRUSH location
------------------

Beginning with the Vampire release, the ``ceph_osd_crush_location`` metric
gives the location of each OSD in the CRUSH hierarchy. It has one series for
each OSD in the OSD map. The ``ceph_daemon`` label names the OSD. Each of the
other labels is named for a CRUSH bucket type, and its value is the name of the
OSD's ancestor bucket of that type. For example, in a cluster with two hosts in
one rack:

::

    ceph_osd_crush_location{ceph_daemon="osd.0",host="node1",rack="rack1",root="default"} 1.0
    ceph_osd_crush_location{ceph_daemon="osd.1",host="node2",rack="rack1",root="default"} 1.0

The labels are the :ref:`bucket types <crush_map_default_types>` that the
cluster's CRUSH map uses, so a cluster that defines its own types gets labels
named for them. A type that no bucket uses gets no label. In a type name that
is not a valid Prometheus label name, each character other than a letter, a
digit, or ``_`` becomes ``_``. A name that is still not valid, that begins with
``__``, that would be ``ceph_daemon``, ``cluster``, ``instance``, or ``job``, or
that another type already has gets the prefix ``crush_``, and then trailing
``_`` characters until it is unique.

The location is the one that ``ceph osd find`` reports:

- Device-class shadow buckets, whose names contain ``~``, are ignored, as are
  any other buckets whose names are not valid CRUSH names. The
  ``device_class`` label of ``ceph_osd_metadata`` gives each OSD's device
  class.
- If an OSD or one of its ancestors is linked under more than one bucket, for
  example a host under two roots, only the parent with the highest (least
  negative) bucket ID is reported.
- If an OSD has more than one ancestor of the same type, the one nearest the
  OSD is reported.
- OSDs that are down or out keep their series, because they keep their CRUSH
  location. An OSD that is in the OSD map but in no CRUSH bucket has a series
  whose location labels are all empty.

Like the other metadata series, ``ceph_osd_crush_location`` has the value
``1``. The PromQL ``*`` operator with ``group_left`` therefore adds its labels
to any series that has a ``ceph_daemon`` label, whether the series comes from
the ``prometheus`` module or from ``ceph-exporter``, without changing the
series' values. For example, to list the OSDs that have slow operations along
with their host, rack, and root:

::

    ceph_daemon_health_metrics{type="SLOW_OPS"}
      * on (ceph_daemon) group_left(host, rack, root) ceph_osd_crush_location
      > 0

To count slow operations by rack and host:

::

    sum by (rack, host) (
      ceph_daemon_health_metrics{type="SLOW_OPS"}
        * on (ceph_daemon) group_left(host, rack) ceph_osd_crush_location
    )

Monitors also report slow operations in ``ceph_daemon_health_metrics``. They
have no CRUSH location, so these queries leave them out. If one Prometheus
server scrapes more than one cluster, also match on the label that tells the
clusters apart, for example ``on (cluster, ceph_daemon)``.

A CRUSH type can share its name with a label that Prometheus attaches, for
example a ``zone`` or ``region`` target label or external label. If Prometheus
scrapes the Manager with ``honor_labels: true``, the CRUSH label wins over a
target label. Without ``honor_labels``, Prometheus renames the CRUSH label to
``exported_<name>``, and joins must use that name. Prometheus adds an external
label only to series that do not already have it, so these series keep their
CRUSH value.


Correlating drive statistics with node_exporter
-----------------------------------------------

Ceph cluster Prometheus metrics are used in conjunction
with generic host metrics from the Prometheus ``node_exporter``.

To enable correlation of Ceph OSD statistics with ``node_exporter``'s
drive statistics, Ceph creates series of the below form:

::

    ceph_disk_occupation_human{ceph_daemon="osd.0", device="/dev/sdd", instance="myhost"}

If Prometheus scrapes the Manager without ``honor_labels``, it renames the
``instance`` label of these series to ``exported_instance``.

To query drive metrics by OSD ID, use either the ``and`` operator or
the ``*`` operator in your Prometheus query. All metadata
metrics (like ``ceph_disk_occupation_human``) have the value ``1`` so that they
combine in a neutral fashion with the PromQL ``*`` operator. Using ``*``
allows the use of the ``group_left`` and ``group_right`` grouping modifiers
so that the results have additional labels from one side of the query.

See the `prometheus documentation`__ for more information about constructing
PromQL queries and exploring interactively via the Prometheus expression browser..

__ https://prometheus.io/docs/prometheus/latest/querying/basics/

For example we can run a query like the below:

::

    rate(node_disk_written_bytes_total[30s]) and
    on (device,instance) label_replace(ceph_disk_occupation_human{ceph_daemon="osd.0"}, "device", "$1", "device", "/dev/(.*)")

The ``device`` labels of the two series differ: Ceph reports the full device
path, such as ``/dev/sdd``, and ``node_exporter`` reports ``sdd``. The example
queries on this page remove the ``/dev/`` prefix with ``label_replace``.

The ``instance`` labels of the two series must match as well. In a cephadm
deployment they do, because both are the host name. In other deployments they
usually differ, so the above query returns nothing.

The following sections outline two approaches to remedy this.

.. note::

    If you need to group on the ``ceph_daemon`` label instead of ``device`` and
    ``instance`` labels, using ``ceph_disk_occupation_human`` may not work reliably.
    It is advised that you use ``ceph_disk_occupation`` instead.

    The difference is that ``ceph_disk_occupation_human`` may group several OSDs
    into the value of a single ``ceph_daemon`` label in cases where multiple OSDs
    share a device.

Use label_replace
=================

The ``label_replace`` function (cp.
`label_replace documentation <https://prometheus.io/docs/prometheus/latest/querying/functions/#label_replace>`_)
can add a label to, or alter a label of, a metric within a query.

To correlate an OSD with its drives' write rate, rewrite both labels, as the
Ceph Grafana dashboards do. The query reads the ``instance`` label that the
module sets, so Prometheus must scrape the Manager with ``honor_labels: true``
(see below):

::

    label_replace(
        rate(node_disk_written_bytes_total[30s]),
        "instance",
        "$1",
        "instance",
        "([^:.]*).*"
    ) and on (instance, device)
    label_replace(label_replace(ceph_disk_occupation_human{ceph_daemon="osd.0"}, "device", "$1", "device", "/dev/(.*)"), "instance", "$1", "instance", "([^:.]*).*")

Prometheus can instead rewrite these labels at ingest, with
`metric_relabel_configs <https://prometheus.io/docs/prometheus/latest/configuration/configuration/#metric_relabel_configs>`_
in the scrape jobs, so that queries need no ``label_replace``.

Configuring Prometheus server
=============================

honor_labels
------------

To enable Ceph to output properly-labeled data relating to any host,
use the ``honor_labels`` setting when adding the Manager endpoints
to your Prometheus configuration.

``honor_labels: true`` tells Prometheus to keep the ``instance`` label that
the module puts on a series (for example, on ``ceph_disk_occupation``)
instead of replacing it with the address of the scraped Manager. Without
this setting, Prometheus applies an ``instance`` label
that includes the hostname and port of the endpoint from which each metric is scraped.
Because Ceph clusters have multiple Manager daemons, this results in an
``instance`` label that changes  when the active Manager daemon
changes.

If this is undesirable, a custom ``instance`` label can be set in the
Prometheus target configuration. You might wish to set it to the hostname
of your first Manager, or something arbitrary like ``ceph_cluster``.

node_exporter hostname labels
-----------------------------

Set the ``instance`` label of each ``node_exporter`` target to the host name
that Ceph records for the OSDs on that host: the ``hostname`` field of
``ceph osd metadata``. This is generally the short hostname of the node. The
module exports this value as the ``instance`` label of
``ceph_disk_occupation`` and ``ceph_disk_occupation_human``.

This is only necessary if you want to correlate Ceph stats with host stats,
but you may find it useful to do so to facilitate correlation of
historical data in the future.

Example configuration
---------------------

This example shows a deployment with a Manager and ``node_exporter`` placed
on a server named ``senta04``. Note that this requires one
to add an appropriate and unique ``instance`` label to each ``node_exporter`` target.

This is just an example: there are other ways to configure Prometheus
scrape targets and label rewrite rules.

prometheus.yml
^^^^^^^^^^^^^^

::

    global:
      scrape_interval:     15s
      evaluation_interval: 15s

    scrape_configs:
      - job_name: 'node'
        file_sd_configs:
          - files:
            - node_targets.yml
      - job_name: 'ceph'
        honor_labels: true
        file_sd_configs:
          - files:
            - ceph_targets.yml


ceph_targets.yml
^^^^^^^^^^^^^^^^


::

    [
        {
            "targets": [ "senta04.mydomain.com:9283" ],
            "labels": {}
        }
    ]


node_targets.yml
^^^^^^^^^^^^^^^^

::

    [
        {
            "targets": [ "senta04.mydomain.com:9100" ],
            "labels": {
                "instance": "senta04"
            }
        }
    ]


Notes
=====

Counters, gauges and long-running averages are exported; each long-running
average becomes a ``<name>_sum`` and a ``<name>_count`` metric. Ceph's
two-dimensional histogram counters are not exported.

Timestamps, as with many exporters, are set by Prometheus at ingest to
the Prometheus server's scrape time. Prometheus expects that it is polling the
actual counter process synchronously.  It is possible to supply a
timestamp along with the stat report, but the Prometheus team strongly
advises against this.  This would mean that timestamps would be delayed by
an unpredictable amount. It is not clear if this would be problematic,
but it is worth knowing about.
