.. _dashdevel-grafana:

====================================
Change Grafana Dashboards and Alerts
====================================

.. meta::
   :description: Edit the Grafana dashboards and Prometheus alerts of Ceph in Jsonnet, generate the output and run the tests.
   :ceph-page-type: procedure

The Grafana dashboards and Prometheus alerts of Ceph are written in `Jsonnet
<https://jsonnet.org/>`_, in the directory ``monitoring/ceph-mixin``:

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Path
     - Content
   * - ``dashboards/*.libsonnet``
     - The source of the dashboards
   * - ``dashboards_out``
     - The generated dashboards
   * - ``prometheus_alerts.libsonnet``
     - The source of the alerts
   * - ``prometheus_alerts.yml``
     - The generated alerts
   * - ``tests_dashboards``, ``tests_alerts``
     - The tests

To make a change:

#. Install ``jsonnet``, ``jsonnet-bundler`` and ``tox``.
#. Edit the ``.libsonnet`` file. Never edit the generated files.
#. Generate the output and run the checks in ``monitoring/ceph-mixin``:

   .. prompt:: bash $

      make generate
      make lint
      make test

#. Commit the source and the generated files together.

If you add a query to a dashboard, add a test for it in ``tests_dashboards``. If
you add an alert, add a test in ``tests_alerts`` and describe the alert in
:ref:`the monitoring documentation <monitoring>`, so that users can find out what
to do about it.

See the ``README.md`` file in that directory for more.
