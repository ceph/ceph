.. _dashboard-monitoring:

=========================
Turn On Charts and Alerts
=========================

.. meta::
   :description: Connect the Ceph Dashboard to Grafana, Prometheus and Alertmanager for embedded charts and alert management.
   :ceph-page-type: procedure

The charts, trends and alerts in the Dashboard come from Prometheus,
Alertmanager and Grafana. If :ref:`cephadm deployed them <mgr-cephadm-monitoring>`,
they are already connected and you can skip this page.

.. _dashboard-grafana:

Enabling the Embedding of Grafana Dashboards
--------------------------------------------

`Grafana`_ pulls data from `Prometheus <https://prometheus.io/>`_. Although
Grafana can use other data sources, the Grafana dashboards we provide contain
queries that are specific to Prometheus. The Ceph Manager :ref:`mgr-prometheus`
exports its data in the Prometheus exposition format. These Grafana
dashboards use metrics from the Prometheus module, from the
``ceph-exporter`` daemon, which exports the performance counters of the Ceph
daemons on each host, and from the `Node exporter
<https://prometheus.io/docs/guides/node-exporter/>`_, a separate application
that provides machine metrics.

.. note::

  Prometheus' security model presumes that untrusted users have access to the
  Prometheus HTTP endpoint and logs. Untrusted users have access to all the
  (meta)data Prometheus collects that is contained in the database, plus a
  variety of operational and debugging information.

  However, Prometheus' HTTP API is limited to read-only operations.
  Configurations can *not* be changed using the API and secrets are not
  exposed. Moreover, Prometheus has some built-in measures to mitigate the
  impact of denial of service attacks.

  Please see `Prometheus' Security model
  <https://prometheus.io/docs/operating/security/>`_ for more detailed
  information.

Installation and Configuration using cephadm
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Grafana and Prometheus can be installed using :ref:`cephadm`. They will
automatically be configured by ``cephadm``. Please see
:ref:`mgr-cephadm-monitoring` documentation for more details on how to use
``cephadm`` for installing and configuring Prometheus and Grafana.

Manual Installation and Configuration
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The following process describes how to configure Grafana and Prometheus
manually. After you have installed Prometheus, Grafana, and the Node exporter
on appropriate hosts, proceed with the following steps.

#.  Enable the Ceph Manager ``prometheus`` module by running:

    .. prompt:: bash #

       ceph mgr module enable prometheus

    More details can be found in the documentation of the :ref:`mgr-prometheus`.

#.  Add the corresponding scrape configuration to Prometheus. This may look
    like::

      global:
        scrape_interval: 15s

      scrape_configs:
        - job_name: 'prometheus'
          static_configs:
            - targets: ['localhost:9090']
        - job_name: 'ceph'
          honor_labels: true
          static_configs:
            - targets: ['localhost:9283']
        - job_name: 'ceph-exporter'
          static_configs:
            - targets: ['localhost:9926']
        - job_name: 'node-exporter'
          static_configs:
            - targets: ['localhost:9100']

    .. note::

      Please note that in the above example, Prometheus is configured
      to scrape data from itself (port 9090), the Ceph manager module
      ``prometheus`` (port 9283), which exports Ceph internal data, the
      ``ceph-exporter`` daemon (port 9926), which exports the performance
      counters of the Ceph daemons on its host, and the Node Exporter (port
      9100), which provides OS and hardware metrics for each host. Add a
      ``ceph-exporter`` and a Node Exporter target for every host.

      Depending on your configuration, you may need to change the hostname in
      or add additional configuration entries for the Node
      Exporter. It is unlikely that you will need to change the default TCP ports.

      By default the ``prometheus`` module does not export Ceph daemon
      performance counters (``mgr/prometheus/exclude_perf_counters`` is
      ``true``). If no ``ceph-exporter`` daemons run in your cluster, set it
      to ``false``.

      Moreover, you don't *need* to have more than one target for Ceph specific
      data, provided by the ``prometheus`` mgr module. But it is recommended to
      configure Prometheus to scrape Ceph specific data from all existing Ceph
      managers. Only the active Ceph Manager serves metrics. A standby Manager
      returns an empty response. Scraping every Manager host means that
      Prometheus keeps receiving metrics after a Manager failover.

#. Add Prometheus as data source to Grafana `using the Grafana Web UI <https://grafana.com/docs/grafana/latest/administration/data-source-management/>`_.

   .. IMPORTANT::
      The data source must be named "Dashboard1".

#.  Add Dashboards to Grafana:

    Dashboards can be added to Grafana by importing dashboard JSON files.
    Use the following command to download the JSON files:

    .. prompt:: bash #

       wget https://raw.githubusercontent.com/ceph/ceph/main/monitoring/ceph-mixin/dashboards_out/<Dashboard-name>.json

    You can find various dashboard JSON files `here <https://github.com/ceph/ceph/tree/
    main/monitoring/ceph-mixin/dashboards_out>`_.

    For example, for ceph-cluster overview you can use:

    .. prompt:: bash #

       wget https://raw.githubusercontent.com/ceph/ceph/main/monitoring/ceph-mixin/dashboards_out/ceph-cluster.json

    You may also author your own dashboards.

#.  Configure anonymous mode in ``/etc/grafana/grafana.ini``::

      [auth.anonymous]
      enabled = true
      org_name = Main Org.
      org_role = Viewer

    Grafana does not allow embedding by default (``allow_embedding`` is
    ``false``). Set it to ``true`` for the Grafana integration in the Ceph
    Dashboard to work:

    ::

      [security]
      allow_embedding = true

Enabling RBD-Image monitoring
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Monitoring of RBD images is disabled by default, as it can significantly impact
performance. For more information please see :ref:`prometheus-rbd-io-statistics`.
When disabled, the overview and details dashboards will be empty in Grafana and
metrics will not be visible in Prometheus.

Configuring Dashboard
^^^^^^^^^^^^^^^^^^^^^

After you have set up Grafana and Prometheus, you will need to configure the
connection information that the Ceph Dashboard will use to access Grafana.

You need to tell the dashboard on which URL the Grafana instance is
running/deployed:

.. prompt:: bash #

   ceph dashboard set-grafana-api-url <grafana-server-url>  # default: ''

The format of the URL is ``<protocol>://<IP-address>:<port>``.

.. note::

  The Ceph Dashboard embeds Grafana dashboards via ``iframe`` HTML elements.
  If Grafana is configured without SSL/TLS support, most browsers will block the
  embedding of insecure content if SSL support is
  enabled for the dashboard (which is the default). If you
  can't see the embedded Grafana dashboards after enabling them as outlined
  above, check your browser's documentation on how to unblock mixed content.
  Alternatively, consider enabling SSL/TLS support in Grafana.

If you are using a self-signed certificate for Grafana,
disable certificate verification in the dashboard to avoid refused connections,
which can be a result of certificates signed by an unknown CA or that do not
match the host name:

.. prompt:: bash #

   ceph dashboard set-grafana-api-ssl-verify False

You can also access Grafana directly to monitor your cluster.

.. note::

  Ceph Dashboard configuration information can also be unset. For example, to
  clear the Grafana API URL we configured above:

  .. prompt:: bash #

     ceph dashboard reset-grafana-api-url

Alternative URL for Browsers
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The Ceph Dashboard backend requires the Grafana URL to be able to verify the
existence of Grafana Dashboards before the frontend even loads them. Due to the
nature of how Grafana is implemented in Ceph Dashboard, this means that two
working connections are required in order to be able to see Grafana graphs in
Ceph Dashboard:

- The backend (Ceph Mgr module) needs to verify the existence of the requested
  graph. If this request succeeds, it lets the frontend know that it can safely
  access Grafana.
- The frontend then requests the Grafana graphs directly from the user's
  browser using an iframe. The Grafana instance is accessed directly without any
  detour through Ceph Dashboard.

Now, it might be the case that your environment makes it difficult for the
user's browser to directly access the URL configured in Ceph Dashboard. To solve
this issue, a separate URL can be configured which will solely be used to tell
the frontend (the user's browser) which URL it should use to access Grafana.
This setting won't ever be changed automatically, unlike the GRAFANA_API_URL
which is set by :ref:`cephadm` (only if cephadm is used to deploy monitoring
services).

To change the URL that is returned to the frontend issue the following command:

.. prompt:: bash #

   ceph dashboard set-grafana-frontend-api-url <grafana-server-url>

If no value is set for that option, it will simply fall back to the value of the
GRAFANA_API_URL option. If set, it will instruct the browser to use this URL to
access Grafana.

.. _dashboard-alerting:

Enabling Prometheus Alerting
----------------------------

To use Prometheus for alerting, define `alerting rules
<https://prometheus.io/docs/prometheus/latest/configuration/alerting_rules/>`_
in Prometheus. Prometheus evaluates the rules and sends firing alerts to the
`Alertmanager <https://prometheus.io/docs/alerting/latest/alertmanager/>`_,
which deduplicates, groups and routes them, and handles silences. If you are
not yet using the Alertmanager, `install it
<https://github.com/prometheus/alertmanager#install>`_.

Alertmanager capabilities can be consumed by the dashboard in three different
ways:

#. Use the notification receiver of the dashboard.

#. Use the Prometheus Alertmanager API.

#. Use both sources simultaneously.

All three methods notify you about alerts. To manage silences, you need at
least the Alertmanager API.

#. Use the notification receiver of the dashboard

   This allows you to get notifications as `configured
   <https://prometheus.io/docs/alerting/latest/configuration/>`_ from the
   Alertmanager. You will get notified inside the dashboard once a
   notification is sent, but you are not able to manage alerts.

   Add the dashboard receiver and the new route to your Alertmanager
   configuration. This should look like::

     route:
       receiver: 'ceph-dashboard'
     ...
     receivers:
       - name: 'ceph-dashboard'
         webhook_configs:
         - url: '<url-to-dashboard>/api/prometheus_receiver'

   Ensure that the Alertmanager considers your SSL certificate in terms
   of the dashboard as valid. For more information about the correct
   configuration check out the `<http_config> documentation
   <https://prometheus.io/docs/alerting/latest/configuration/#http_config>`_.

#. Use the API of Prometheus and the Alertmanager

   This allows you to manage alerts and silences. It enables the **Active
   Alerts**, **Silences** and **Alert Rules** tabs (in Squid and Tentacle
   20.2.0: **Active Alerts**, **Alerts** and **Silences**) under
   **Observability** > **Alerts**.

   Alerts can be sorted by name, severity, state and start time.
   Unfortunately it's not possible to know when an alert was sent out through a
   notification by the Alertmanager based on your configuration, that's why the
   dashboard will notify the user on any visible change to an alert and will
   notify the changed alert.

   Silences can be sorted by id, creator, status, start, updated and end time.
   Silences can be created in various ways, it's also possible to expire them.

   * Create from scratch
   * Based on a selected alert
   * Recreate from expired silence
   * Update a silence (which will recreate and expire it (default Alertmanager
     behavior))

   To use it, specify the host and port of the Alertmanager server:

   .. prompt:: bash #

      ceph dashboard set-alertmanager-api-host <protocol>://<alertmanager-host>:<port>  # default: ''

   For example:

   .. prompt:: bash #

      ceph dashboard set-alertmanager-api-host 'http://localhost:9093'

   To be able to see all configured alerts, you will need to configure the URL
   to the Prometheus API. Using this API, the UI will also help you in
   verifying that a new silence will match a corresponding alert.

   .. prompt:: bash #

      ceph dashboard set-prometheus-api-host <protocol>://<prometheus-host>:<port>  # default: ''

   For example:

   .. prompt:: bash #

      ceph dashboard set-prometheus-api-host 'http://localhost:9090'

   After setting up the hosts, refresh your browser's dashboard window or tab.

#. Use both methods

   The behaviors of both methods are configured in a way that they
   should not disturb each other.

If you are using a self-signed certificate in your Prometheus or your
Alertmanager setup, you should disable certificate verification in the
dashboard to avoid refused connections caused by certificates signed by
an unknown CA or that do not match the host name.

- For Prometheus:

.. prompt:: bash #

   ceph dashboard set-prometheus-api-ssl-verify False

- For Alertmanager:

.. prompt:: bash #

   ceph dashboard set-alertmanager-api-ssl-verify False

.. _Grafana: https://grafana.com/
