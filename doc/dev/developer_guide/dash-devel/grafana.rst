.. _dashdevel-grafana:

====================================
Change Grafana Dashboards and Alerts
====================================

.. meta::
   :description: Edit the Grafana dashboards and Prometheus alerts of Ceph in Jsonnet, generate the output and run the tests.
   :ceph-page-type: procedure

We are using ``jsonnet`` and ``grafonnet-lib`` to write code for the grafana dashboards.
All the dashboards are written inside ``grafana_dashboards.jsonnet`` file in the
monitoring/grafana/dashboards/jsonnet directory.

We generate the dashboard json files directly from this jsonnet file by running this
command in the grafana/dashboards directory:
``jsonnet -m . jsonnet/grafana_dashboards.jsonnet``.
(For the above command to succeed we need ``jsonnet`` package installed and ``grafonnet-lib``
directory cloned in our machine. Please refer -
``https://grafana.github.io/grafonnet-lib/getting-started/`` in case you have some trouble.)

To update an existing grafana dashboard or to create a new one, we need to update
the ``grafana_dashboards.jsonnet`` file and generate the new/updated json files using the
above mentioned command. For people who are not familiar with grafonnet or jsonnet implementation
can follow this doc - ``https://grafana.github.io/grafonnet-lib/``.

Example grafana dashboard in jsonnet format:

To specify the grafana dashboard properties such as title, uid etc we can create a local function -

::

    local dashboardSchema(title, uid, time_from, refresh, schemaVersion, tags,timezone, timepicker)

To add a graph panel we can specify the graph schema in a local function such as -

::

    local graphPanelSchema(title, nullPointMode, stack, formatY1, formatY2, labelY1, labelY2, min, fill, datasource)

and then use these functions inside the dashboard definition like -

::

    {
        radosgw-sync-overview.json: //json file name to be generated

        dashboardSchema(
          'RGW Sync Overview', 'rgw-sync-overview', 'now-1h', '15s', .., .., ..
        )

        .addPanels([
          graphPanelSchema(
            'Replication (throughput) from Source Zone', 'Bps', null, .., .., ..)
        ])
    }

The valid grafonnet-lib attributes can be found here - ``https://grafana.github.io/grafonnet-lib/api-docs/``.
