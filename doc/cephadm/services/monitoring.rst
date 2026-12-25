.. _mgr-cephadm-monitoring:

===============================================
 Deploying and Configuring Monitoring Services
===============================================

.. meta::
   :description: Deploy, secure, customize and remove the cephadm monitoring stack: Prometheus, Grafana, Alertmanager, exporters, centralized logging and Pushgateway.
   :ceph-page-type: procedure

The :term:`Ceph Dashboard` uses a monitoring stack to store and visualize
detailed metrics on cluster utilization and performance: `Prometheus
<https://prometheus.io/>`_, the Prometheus exporters (:ref:`mgr-prometheus`,
the ``ceph-exporter`` daemon and `Node exporter
<https://prometheus.io/docs/guides/node-exporter/>`_), `Prometheus
Alertmanager <https://prometheus.io/docs/alerting/alertmanager/>`_ and
`Grafana <https://grafana.com/>`_. Cluster administrators deploy, secure,
customize and remove the stack with :term:`cephadm`.

Prerequisites
-------------

- A cluster that cephadm manages: bootstrapped with cephadm (see
  :ref:`cephadm_deploying_new_cluster`), or converted to cephadm (see
  :ref:`cephadm-adoption`).
- Access to the ``ceph`` command with an admin keyring. See
  :ref:`cephadm-enable-cli`.

Choosing How to Run the Monitoring Stack
----------------------------------------

.. list-table::
   :header-rows: 1
   :widths: 30 40 30

   * - Choice
     - When to use it
     - Where to go
   * - Cephadm deploys and configures the stack
     - The default: bootstrapping a new cluster deploys the stack unless the
       ``--skip-monitoring-stack`` option is used.
     - `Deploying Monitoring with Cephadm`_
   * - Deploy and configure the stack yourself
     - Recommended when your environment already has Prometheus services,
       and when Ceph runs in Kubernetes with Rook.
     - `Deploying Monitoring without Cephadm`_
   * - Skip the monitoring stack completely
     - Some Ceph Dashboard graphs are not available.
     - Bootstrap with ``--skip-monitoring-stack``, or see
       `Disabling Monitoring`_

Deploying Monitoring with Cephadm
---------------------------------

Cephadm deploys a basic monitoring stack by default. Follow these steps on a
cluster that has none: one bootstrapped with the ``--skip-monitoring-stack``
option, or an existing cluster without a monitoring stack that was converted
to cephadm management.

#. Deploy a ``ceph-exporter`` service on every host. It exports the
   performance counters of the Ceph daemons on each host:

   .. prompt:: bash #

      ceph orch apply ceph-exporter

   The command prints ``Scheduled ceph-exporter update...``.

#. Deploy a ``node-exporter`` service on every host of the cluster. It
   provides host-level metrics such as CPU and memory utilization:

   .. prompt:: bash #

      ceph orch apply node-exporter

   The command prints ``Scheduled node-exporter update...``.

#. Deploy Alertmanager:

   .. prompt:: bash #

      ceph orch apply alertmanager

   The command prints ``Scheduled alertmanager update...``.

#. Deploy Prometheus. A single Prometheus instance is sufficient:

   .. prompt:: bash #

      ceph orch apply prometheus

   For high availability (HA), you might want to deploy two instead:

   .. prompt:: bash #

      ceph orch apply prometheus --placement 'count:2'

   Either command prints ``Scheduled prometheus update...``.

#. Deploy Grafana:

   .. prompt:: bash #

      ceph orch apply grafana

   The command prints ``Scheduled grafana update...``.

There is a delay before the services are deployed. To check them, see
`Verification`_.

.. _cephadm-monitoring-stack-security:

Enabling Security for the Monitoring Stack
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. note::

  Prometheus' security model presumes that untrusted users have access to the
  Prometheus HTTP endpoint and logs. Untrusted users have access to all the
  data and metadata that Prometheus collects in its database, and to a
  variety of operational and debugging information.

  The administrative and lifecycle endpoints of the Prometheus HTTP API are
  disabled by default, and cephadm does not enable them. Configurations cannot
  be changed through the API, and secrets are not exposed. Prometheus also has
  some built-in measures to limit the impact of denial of service attacks.

  For details, see `Prometheus' Security model
  <https://prometheus.io/docs/operating/security/>`_.

By default, cephadm sets up and configures the monitoring components without
security measures. Deployments with strict security needs can protect the
monitoring stack against unauthorized access with one option,
:confval:`mgr/cephadm/secure_monitoring_stack`, which switches security on
for all monitoring components.

#. Set the option to ``true``:

   .. prompt:: bash #

      ceph config set mgr mgr/cephadm/secure_monitoring_stack true

   This change triggers a reconfiguration of every monitoring daemon. It
   typically takes a few minutes until all components are fully operational
   again. The secure configuration changes the components as follows:

   .. list-table::
      :header-rows: 1
      :widths: 25 55 20

      * - Component
        - Authentication
        - TLS
      * - Prometheus
        - Basic authentication is required to access the web portal.
        - Enabled
      * - Alertmanager
        - Basic authentication is required to access the web portal.
        - Enabled
      * - Node Exporter
        - No basic authentication. When a ``mgmt-gateway`` service is
          deployed, clients need a certificate signed by the cephadm root CA.
        - Enabled
      * - Grafana
        - Authentication is required to access the datasource information.
        - Enabled
      * - Cephadm service discovery endpoint
        - Basic authentication is required to access service discovery
          information.
        - Enabled

   When a ``mgmt-gateway`` service is deployed, Prometheus and Alertmanager
   also require clients to present a certificate signed by the cephadm root
   CA, as Node Exporter does.

#. Set the user name and password for Prometheus and Alertmanager, which
   both require them in this setup. By default, the user name and password
   are ``admin`` and ``admin``. To change them, run commands of the
   following form:

   .. prompt:: bash #

      ceph orch prometheus set-credentials <username> <password>
      ceph orch alertmanager set-credentials <username> <password>

   The commands print ``"prometheus credentials updated correctly"`` and
   ``"alertmanager credentials updated correctly"``.

   To keep the password off the command line, which is more secure, pass the
   credentials in a JSON file with the keys ``username`` and ``password``
   instead:

   .. code-block:: json

      {
        "username": "<username>",
        "password": "<password>"
      }

   Then pass the file with ``-i``, in commands of the following form:

   .. prompt:: bash #

      ceph orch prometheus set-credentials -i <credentials_json_file>
      ceph orch alertmanager set-credentials -i <credentials_json_file>

   To read the current credentials, run the following commands:

   .. prompt:: bash #

      ceph orch prometheus get-credentials
      ceph orch alertmanager get-credentials

The cephadm service discovery endpoint (see
`Deploying Monitoring without Cephadm`_) has its own credentials. To read
them, run the following commands:

.. prompt:: bash #

   ceph config-key get mgr/cephadm/service_discovery/root/username
   ceph config-key get mgr/cephadm/service_discovery/root/password

To update the credentials (user name and password) for service discovery, run
commands of the following form:

.. prompt:: bash #

   ceph config-key set mgr/cephadm/service_discovery/root/username <username>
   ceph config-key set mgr/cephadm/service_discovery/root/password <password>

After changing these credentials, redeploy the Manager so that the changes
take effect:

.. prompt:: bash #

   ceph orch redeploy mgr

.. _cephadm-monitoring-centralized-logs:

Centralized Logging in Ceph
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Centralized Log Management (CLM) consolidates all log data and pushes it to a
central repository, with an accessible and easy-to-use interface. Its
advantages:

- **Linear event timeline**: it is easier to troubleshoot issues by analyzing
  a single chain of events than thousands of different logs from a hundred
  nodes.
- **Real-time live log monitoring**: it is impractical to follow logs from
  thousands of different sources.
- **Flexible retention policies**: with per-daemon logs, log rotation is
  usually set to a short interval (one to two weeks) to save storage space.
- **Increased security and backup**: logs can contain sensitive information
  and expose usage patterns. Centralized logging also allows for high
  availability (HA).

Ceph implements centralized logging with the following services:

.. list-table::
   :header-rows: 1
   :widths: 15 60 25

   * - Service
     - What it does
     - Releases
   * - ``loki``
     - A log aggregation system, used to query logs. It can be configured as
       a ``datasource`` in Grafana.
     - Squid and later
   * - ``alloy``
     - An agent that gathers logs from each host and forwards them to Loki.
     - Umbrella and later
   * - ``promtail``
     - The agent in place of Alloy.
     - Squid and Tentacle

These services are not deployed by default. Bootstrapping with
``--with-centralized-logging`` deploys ``loki`` and ``alloy`` (in Squid and
Tentacle, ``loki`` and ``promtail``). To deploy them on an existing cluster:

#. Deploy Loki:

   .. prompt:: bash #

      ceph orch apply loki

   The command prints ``Scheduled loki update...``.

#. Deploy Alloy. In Squid and Tentacle, run ``ceph orch apply promtail``
   instead:

   .. prompt:: bash #

      ceph orch apply alloy

   The command prints ``Scheduled alloy update...``.

#. Enable logging to files and follow the remaining steps in
   :ref:`centralized-logging`.

.. _cephadm-monitoring-networks-ports:

Networks and Ports
~~~~~~~~~~~~~~~~~~

The ``networks`` and ``port`` fields of a service specification set the
address and port that Prometheus, Alertmanager and Grafana listen on. They do
not change where Loki, Promtail or Alloy listen: the Loki and Promtail
configuration templates fix ports 3100 and 9080. In Tentacle and later, they
do not change where node-exporter listens either, because cephadm starts it
without a ``--web.listen-address`` argument. By default, cephadm uses the
``https`` protocol when it configures Grafana daemons, unless the user
explicitly sets the protocol to ``http``.

The following example spec file sets a network, a port and the ``http``
protocol for Grafana:

.. code-block:: yaml

    service_type: grafana
    service_name: grafana
    placement:
      count: 1
    networks:
    - 192.168.142.0/24
    spec:
      port: 4200
      protocol: http

.. _cephadm_monitoring-images:

.. _cephadm_default_images:

Default Images
~~~~~~~~~~~~~~

To list the default container images, run the following command:

.. prompt:: bash #

   cephadm list-images

``/src/python-common/ceph/cephadm/images.py`` sets the default image of each
service that cephadm does not run from the Ceph container image, including
the monitoring services:

.. autoclass:: ceph.cephadm.images.DefaultImages
   :members:
   :undoc-members:
   :exclude-members: desc, image_ref, key

The cephadm Manager module copies the ``cephadm`` binary to each managed host
as ``/var/lib/ceph/{FSID}/cephadm.{DIGEST}``. ``{DIGEST}`` is the SHA-256 hash
of that binary, written in hexadecimal.

*The information in this section was developed by Eugen Block in a thread on
the [ceph-users] mailing list in April of 2024.* See the `mailing list thread
<https://lists.ceph.io/hyperkitty/list/ceph-users@ceph.io/thread/QGC66QIFBKRTPZAQMQEYFXOGZJ7RLWBN/>`_.

Using Custom Images
~~~~~~~~~~~~~~~~~~~

You can install or upgrade monitoring components, and the other services in
the list below, from images other than the defaults.

.. note::

   Setting a custom image overrides the default value but does not overwrite
   it. The default value changes when an update becomes available, but a
   component that uses a custom image is not updated automatically. To
   install updates, update the configuration option (the image name and the
   tag) by hand.

The following configuration options are available:

- ``container_image_prometheus``
- ``container_image_grafana``
- ``container_image_alertmanager``
- ``container_image_node_exporter``
- ``container_image_loki``
- ``container_image_alloy`` (Umbrella and later releases)
- ``container_image_promtail``
- ``container_image_haproxy``
- ``container_image_keepalived``
- ``container_image_pushgateway``
- ``container_image_snmp_gateway``
- ``container_image_elasticsearch``
- ``container_image_jaeger``

Custom images can be set with the ``ceph config`` command. To set custom images, run a command of the following form:
 
.. prompt:: bash #

   ceph config set mgr mgr/cephadm/<option_name> <value>

For example:

.. prompt:: bash #

   ceph config set mgr mgr/cephadm/container_image_prometheus quay.io/prometheus/prometheus:v3.6.0

If daemons of the image type that you changed are already running, redeploy
them so that they use the new image. For example, after changing the
Prometheus image, run the following command:

.. prompt:: bash #

   ceph orch redeploy prometheus

To go back to the default image, reset the custom image with
``ceph config rm``, in a command of the following form:

.. prompt:: bash #

   ceph config rm mgr mgr/cephadm/<option_name>

For example:

.. prompt:: bash #

   ceph config rm mgr mgr/cephadm/container_image_prometheus

See also :ref:`cephadm-airgap`.

.. _cephadm-overwrite-jinja2-templates:

Using Custom Configuration Files
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By overriding cephadm templates, you can completely customize the
configuration files for monitoring services. Internally, cephadm uses `Jinja2
<https://jinja.palletsprojects.com/en/stable/>`_ templates to generate the
configuration files for all monitoring components. It configures the
Prometheus daemons that it deploys through its Prometheus HTTP service
discovery endpoint (see `Deploying Monitoring without Cephadm`_).

To customize the configuration of Prometheus, Grafana or Alertmanager, store a
Jinja2 template for the service. Cephadm evaluates the template every time it
deploys or reconfigures a service of that kind, so the custom configuration is
preserved and applied automatically on future deployments of the service.

.. note::

  The custom template is also preserved when the default configuration of
  cephadm changes. To use the updated default configuration, migrate the
  custom template *manually* after each upgrade of Ceph.

  When cephadm deploys or reconfigures Prometheus and nothing is stored
  under ``mgr/cephadm/services/prometheus/prometheus.yml``, it stores its
  default Prometheus template there. From then on, cephadm uses that copy as
  a custom template, so the Prometheus configuration does not change when the
  default template changes in an upgrade. Squid, Tentacle and Umbrella do not
  store the default template.

Option Names
""""""""""""

The following templates for files that cephadm generates can be overridden.
Store a template with ``ceph config-key set`` under the name in the first
column:

.. list-table::
   :header-rows: 1
   :widths: 50 50

   * - Name to store under ``mgr/cephadm/``
     - Default template in ``src/pybind/mgr/cephadm/templates``
   * - ``services/alertmanager/alertmanager.yml``
     - ``services/alertmanager/alertmanager.yml.j2``
   * - ``services/alertmanager/web.yml``
     - ``services/alertmanager/web.yml.j2``
   * - ``services/alloy``
     - ``services/alloy.j2``
   * - ``services/grafana/ceph-dashboard.yml``
     - ``services/grafana/ceph-dashboard.yml.j2``
   * - ``services/grafana/grafana.ini``
     - ``services/grafana/grafana.ini.j2``
   * - ``services/grafana/providers.yml``
     - ``services/grafana/providers.yml.j2``
   * - ``services/ingress/haproxy.cfg``
     - ``services/ingress/haproxy.cfg.j2``
   * - ``services/ingress/keepalived.conf``
     - ``services/ingress/keepalived.conf.j2``
   * - ``services/iscsi/iscsi-gateway.cfg``
     - ``services/iscsi/iscsi-gateway.cfg.j2``
   * - ``services/jaeger.config.yaml`` (not in Squid, Tentacle or Umbrella)
     - ``services/jaeger.config.yaml.j2``
   * - ``services/mgmt-gateway/external_server.conf``
     - ``services/mgmt-gateway/external_server.conf.j2``
   * - ``services/mgmt-gateway/internal_server.conf``
     - ``services/mgmt-gateway/internal_server.conf.j2``
   * - ``services/mgmt-gateway/nginx.conf``
     - ``services/mgmt-gateway/nginx.conf.j2``
   * - ``services/nfs/ganesha.conf``
     - ``services/nfs/ganesha.conf.j2``
   * - ``services/node-exporter/web.yml``
     - ``services/node-exporter/web.yml.j2``
   * - ``services/nvmeof/ceph-nvmeof.conf``
     - ``services/nvmeof/ceph-nvmeof.conf.j2``
   * - ``services/oauth2-proxy/oauth2-proxy.conf``
     - ``services/oauth2-proxy/oauth2-proxy.conf.j2``
   * - ``services/prometheus/prometheus.yml``
     - ``services/prometheus/prometheus.yml.j2``
   * - ``services/prometheus/web.yml``
     - ``services/prometheus/web.yml.j2``
   * - ``services/pushgateway/web.yml``
     - ``services/pushgateway/web.yml.j2``
   * - ``services/loki.yml``
     - ``services/loki.yml.j2``
   * - ``services/promtail.yml``
     - ``services/promtail.yml.j2``

Usage
"""""

#. Store the template. To store a single-line value, run a command of the
   following form:

   .. prompt:: bash #

      ceph config-key set mgr/cephadm/<option_name> <value>

   To store the contents of a file as the template, use the ``-i`` argument:

   .. prompt:: bash #

      ceph config-key set mgr/cephadm/<option_name> -i $PWD/<filename>

   The ``ceph`` command opens the file at the path given with ``-i``. A
   relative path is resolved against the directory in which you run the
   command.

#. Recreate the configuration file of the service with ``reconfig``, in a
   command of the following form:

   .. prompt:: bash #

      ceph orch reconfig <service_name>

   The command prints one line for each daemon of the service, of the form
   ``Scheduled to reconfig <daemon_name> on host '<host>'``.

Example
"""""""

To use the contents of ``./prometheus.yml.j2`` as the Prometheus template, run
the following command:

.. prompt:: bash #

   ceph config-key set mgr/cephadm/services/prometheus/prometheus.yml -i $PWD/prometheus.yml.j2

Then reconfigure the Prometheus service:

.. prompt:: bash #

   ceph orch reconfig prometheus

To set additional custom alerting rules for Prometheus, run the following
command. Custom alerting rules are not parsed by Jinja2, so escaping is not an
issue:

.. prompt:: bash #

   ceph config-key set mgr/cephadm/services/prometheus/alerting/custom_alerts.yml -i $PWD/custom_alerts.yml

Then run ``ceph orch reconfig prometheus``, as for any template.

The ``ceph orch prometheus set-custom-alerts`` command stores the same file
and schedules the reconfiguration of the Prometheus daemons itself:

.. prompt:: bash #

   ceph orch prometheus set-custom-alerts -i $PWD/custom_alerts.yml

The command prints
``"Updated alerts file and scheduled reconfig of prometheus daemon(s)"``.

Deploying Monitoring without Cephadm
------------------------------------

If you have an existing Prometheus monitoring infrastructure, or want to
manage it yourself, configure it to integrate with your Ceph cluster:

#. Enable the ``prometheus`` module in the Manager daemon:

   .. prompt:: bash #

      ceph mgr module enable prometheus

   By default, the active Manager daemon serves Prometheus metrics on port
   9283. Standby Manager daemons listen on the same port but return no
   metrics, so configure Prometheus to scrape every host that runs a Manager
   daemon.

#. Configure Prometheus to retrieve its targets from the cephadm service
   discovery endpoint. The endpoint listens on ``http://<mgr-ip>:8765/sd/``
   and returns the scrape target information for a specific service, in the
   format of the Prometheus `http_sd_config option
   <https://prometheus.io/docs/prometheus/latest/configuration/configuration/#http_sd_config>`_.
   The port is set by :confval:`mgr/cephadm/service_discovery_port`. A
   Prometheus job definition that uses the endpoint looks like this:

   .. code-block:: yaml

        - job_name: 'ceph-exporter'
          http_sd_configs:
          - url: http://<mgr-ip>:8765/sd/prometheus/sd-config?service=ceph-exporter

   If ``mgr/cephadm/secure_monitoring_stack`` is ``true``, or if a
   ``mgmt-gateway`` service is deployed, the endpoint listens on
   ``https://<mgr-ip>:8765/sd/`` and requires basic authentication with the
   service discovery credentials (see
   `Enabling Security for the Monitoring Stack`_). The endpoint then uses a
   certificate signed by the cephadm root CA. To get the root CA
   certificate, run the following command:

   .. prompt:: bash #

      ceph orch certmgr cert get cephadm_root_ca_cert

   In Squid, run ``ceph orch sd dump cert`` instead.

   With security enabled, use a job definition of the following form:

   .. code-block:: yaml

        - job_name: 'ceph-exporter'
          http_sd_configs:
          - url: https://<mgr-ip>:8765/sd/prometheus/sd-config?service=ceph-exporter
            basic_auth:
              username: '<username>'
              password: '<password>'
            tls_config:
              ca_file: '/path/to/ca.crt'

Setting Up RBD-Image Monitoring
-------------------------------

Monitoring of RBD images is disabled by default, for performance reasons.
While it is disabled, the overview and details dashboards stay empty in
Grafana, and the metrics are not visible in Prometheus. To enable it, see
:ref:`prometheus-rbd-io-statistics`.

Setting Up Prometheus
---------------------

Setting Prometheus Retention Size and Time
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Cephadm configures Prometheus TSDB retention from the ``retention_time`` and
``retention_size`` values in the Prometheus service spec:

.. list-table::
   :header-rows: 1
   :widths: 25 25 50

   * - Spec field
     - Default
     - Supported units
   * - ``retention_time``
     - ``15d`` (15 days)
     - ``y``, ``w``, ``d``, ``h``, ``m``, ``s``
   * - ``retention_size``
     - ``0`` (disabled)
     - ``B``, ``KB``, ``MB``, ``GB``, ``TB``, ``PB``, ``EB``

The following example spec sets the retention time to 1 year and the size to
1 GB:

.. code-block:: yaml

    service_type: prometheus
    placement:
      count: 1
    spec:
      retention_time: "1y"
      retention_size: "1GB"

Save the spec in a file, for example ``prometheus.yaml``, and apply it:

.. prompt:: bash #

   ceph orch apply -i prometheus.yaml

The command prints ``Scheduled prometheus update...``.

If Prometheus daemons were already deployed, redeploy them to put the change
into effect:

.. prompt:: bash #

   ceph orch redeploy prometheus

Setting Up Grafana
------------------

Manually Setting the Grafana URL
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Cephadm configures Prometheus, Grafana and Alertmanager automatically in all
cases except one: in some setups, the browser of a Ceph Dashboard user might
not be able to reach the Grafana URL that is configured in Ceph Dashboard, for
example when the cluster and the user are in different DNS zones. In that
case, set the URL that the user's browser uses to access Grafana with a Ceph
Dashboard configuration option. Cephadm never changes this value. Run a
command of the following form:

.. prompt:: bash #

   ceph dashboard set-grafana-frontend-api-url <grafana-server-api>

Configuring SSL/TLS for Grafana
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. versionadded:: Umbrella

``cephadm`` deploys Grafana with a certificate managed by the cephadm
Certificate Manager (certmgr). See :ref:`orchestrator-cli-cert-management`.
The certificate comes from one of two sources:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Certificate
     - What happens
   * - **Default (cephadm-signed)**
     - If no certificate is specified, cephadm generates and signs a
       certificate for each host where Grafana runs.
   * - **User-provided (as reference)**
     - You add your own certificate and private key with certmgr and
       reference them in the Grafana spec.

A Grafana service spec with a user-provided certificate looks like this:

.. code-block:: yaml

   service_type: grafana
   placement:
     hosts:
       - host1701
   spec:
     ssl: true
     certificate_source: reference

To register a custom certificate and key with certmgr, put the private key and
the certificate in one PEM file and pass the host name, as shown by
``ceph orch host ls``, with ``--hostname``:

.. prompt:: bash #

   ceph orch certmgr cert-key set grafana --hostname host1701 -i $PWD/key-and-certificate.pem

Grafana certificates are **per host**: repeat the command for every host
Grafana is placed on. Certificates registered under the fully qualified domain
name (FQDN) that the host reports are also used. If a host has a certificate
and key registered under both names, the ones registered under the host name
are used.

If Grafana is already deployed, run ``reconfig`` on the service to apply the
updated certificate:

.. prompt:: bash #

   ceph orch reconfig grafana

The ``reconfig`` command also sets the Grafana URL in the Ceph Dashboard. Each
time cephadm generates the Grafana configuration while the dashboard module is
enabled, it runs ``ceph dashboard set-grafana-api-ssl-verify false``.

Setting the Initial Admin Password
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, Grafana does not create an initial admin user. To create the admin
user, create a file ``grafana.yaml`` with this content:

.. code-block:: yaml

  service_type: grafana
  spec:
    initial_admin_password: mypassword

Apply the specification:

.. prompt:: bash #

   ceph orch apply -i grafana.yaml

Then redeploy Grafana:

.. prompt:: bash #

   ceph orch redeploy grafana

Grafana creates an admin user called ``admin`` with the given password.

Turning Off Anonymous Access
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, cephadm allows anonymous users (users who have not provided any
login information) limited, viewer-only access to the Grafana dashboard. To
allow viewing only by logged-in users, set ``anonymous_access: False`` in
your Grafana spec. Deploying Grafana with anonymous access set to false and no
initial admin password would make the dashboard inaccessible, so cephadm
requires ``initial_admin_password`` whenever ``anonymous_access`` is false:

.. code-block:: yaml

  service_type: grafana
  placement:
    hosts:
    - host1701
  spec:
    anonymous_access: False
    initial_admin_password: "mypassword"

Setting Up Pushgateway
----------------------

Prometheus `Pushgateway <https://prometheus.io/docs/instrumenting/pushing/>`_
acts as a metric cache for batch jobs. Short-lived or periodic jobs push their
metrics to the Pushgateway, and Prometheus scrapes them from there. Pushgateway
is **not** deployed automatically during bootstrap, and it is not available in
Squid, Tentacle or Umbrella. To deploy it, run the following command:

.. prompt:: bash #

  ceph orch apply pushgateway

The command prints ``Scheduled pushgateway update...``.

The default port is ``9091``. Pushed metrics persist across container
restarts. Prometheus automatically discovers Pushgateway through the HTTP
service discovery endpoint, so no manual Prometheus configuration is needed.

Pushgateway uses TLS when ``secure_monitoring_stack`` is enabled or a
``mgmt-gateway`` service is deployed. Mutual TLS (client-certificate
authentication) is required only when ``mgmt-gateway`` is deployed.

To remove the service, run the following command:

.. prompt:: bash #

  ceph orch rm pushgateway

The command prints ``Removed service pushgateway``.

Setting Up Alertmanager
-----------------------

Adding Alertmanager Webhooks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

To add new webhooks to the Alertmanager configuration, list their URLs under
``webhook_urls`` in the Alertmanager spec:

.. code-block:: yaml

    service_type: alertmanager
    spec:
      user_data:
        webhook_urls:
        - "https://host1701.example.com/alerts"
        - "https://host1702.example.com/alerts"

``webhook_urls`` is a list of additional URLs. Cephadm writes them to the
``webhook_configs`` of a receiver named ``custom-receiver`` and adds a route to
that receiver, so alerts go to the Ceph Dashboard and to these URLs. The older
key ``default_webhook_urls`` is still accepted.

In Squid, and in Tentacle 20.2.4 and earlier, cephadm reads only
``default_webhook_urls`` and adds the URLs to the ``default`` receiver.

Run ``reconfig`` on the service to update its configuration:

.. prompt:: bash #

  ceph orch reconfig alertmanager

Sending Alerts to Slack
~~~~~~~~~~~~~~~~~~~~~~~

The Alertmanager spec adds only webhook receivers. To send alerts to Slack, or
to another receiver type such as email or PagerDuty, override the Alertmanager
template as described in :ref:`cephadm-overwrite-jinja2-templates`.

Start from the default template,
``src/pybind/mgr/cephadm/templates/services/alertmanager/alertmanager.yml.j2``,
and keep all of it, including its Jinja2 blocks, so that the Ceph Dashboard and
any ``webhook_urls`` still receive alerts. Add a route at the top of the
``routes`` list. ``continue: true`` passes each alert on to the routes after
it:

.. code-block:: yaml

    route:
      receiver: 'default'
      routes:
        - group_by: ['alertname']
          receiver: 'slack'
          continue: true
        - group_by: ['alertname']
          group_wait: 10s
          ...

Then add a receiver to the ``receivers`` list, using the URL of a Slack
incoming webhook:

.. code-block:: yaml

    - name: 'slack'
      slack_configs:
      - api_url: 'https://hooks.slack.com/services/<webhook-path>'
        send_resolved: true

Cephadm renders the template with Jinja2 before Alertmanager reads it. To use
Alertmanager template expressions such as ``{{ .CommonAnnotations.summary }}``
in fields like ``text``, wrap them in ``{% raw %}`` and ``{% endraw %}``. See
the `Alertmanager configuration documentation
<https://prometheus.io/docs/alerting/latest/configuration/#slack_config>`_ for
the other ``slack_configs`` fields.

Store the template:

.. prompt:: bash #

  ceph config-key set mgr/cephadm/services/alertmanager/alertmanager.yml -i $PWD/alertmanager.yml.j2

Then reconfigure Alertmanager:

.. prompt:: bash #

  ceph orch reconfig alertmanager

Turn On Certificate Validation
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If you use certificates for Alertmanager and want them to be verified, set the
``secure`` option to true in your Alertmanager spec (it defaults to false):

.. code-block:: yaml

    service_type: alertmanager
    spec:
      secure: true

If Alertmanager daemons were already running before you applied the spec,
reconfigure them to update their configuration:

.. prompt:: bash #

  ceph orch reconfig alertmanager

Disabling Monitoring
--------------------

.. warning::

   These commands remove the monitoring daemons from all hosts. Removing
   ``grafana`` also deletes the Grafana database on each Grafana host. If you
   add ``--force-delete-data`` as described in the next paragraph, the stored
   Prometheus metrics are deleted too.

By default, cephadm moves Prometheus data aside under ``<fsid>/removed/`` on
the host. To delete that data instead, use
``ceph orch rm prometheus --force --force-delete-data`` in place of
``ceph orch rm prometheus`` (``--force-delete-data`` requires ``--force``).
The ``--force-delete-data`` option is not available in Squid, Tentacle or
Umbrella.

To disable monitoring and remove the software that supports it, run the
following commands:

.. prompt:: bash #

  ceph orch rm grafana
  ceph orch rm prometheus
  ceph orch rm node-exporter
  ceph orch rm alertmanager
  ceph orch rm ceph-exporter
  ceph mgr module disable prometheus

Each ``ceph orch rm`` command prints ``Removed service`` followed by the
service name.

See also :ref:`orch-rm`.

Verification
------------

- Check that the services are deployed. After the deployment delay,
  ``ceph orch ls`` lists them:

  .. prompt:: bash #

     ceph orch ls

  The columns are ``NAME``, ``PORTS``, ``RUNNING``, ``REFRESHED``, ``AGE`` and
  ``PLACEMENT``. Each service that you deployed is listed, and in its
  ``RUNNING`` column the number of running daemons equals the number expected,
  as in ``1/1``.

- In Tentacle and later, check the security configuration after you enable
  security:

  .. prompt:: bash #

     ceph orch get-security-config

  With no ``mgmt-gateway`` service deployed, the command prints
  ``{"security_enabled": true, "mgmt_gw_enabled": false}``.

- Check the Prometheus credentials:

  .. prompt:: bash #

     ceph orch prometheus get-credentials

  When security is enabled, the command prints a JSON object with the keys
  ``user``, ``password`` and ``certificate`` (the cephadm root CA
  certificate).

Troubleshooting
---------------

- **"{}" from "ceph orch prometheus get-credentials" or "ceph orch
  alertmanager get-credentials".** Security is off:
  ``mgr/cephadm/secure_monitoring_stack`` is ``false`` and no
  ``mgmt-gateway`` service is deployed. Enable security as described in
  `Enabling Security for the Monitoring Stack`_.
- **"Invalid arguments. Please provide arguments <username> <password> or -i
  <credentials_json_file>" from "set-credentials".** The command got no user
  name or no password. Pass both, or pass a JSON file with ``-i``.
- **"json provided for credentials did not include all necessary fields"
  from "set-credentials -i".** The file is not valid JSON, or it lacks the
  ``username`` or the ``password`` key. Fix the file as shown in
  `Enabling Security for the Monitoring Stack`_ and run the command again.
- **"Either initial_admin_password must be set or anonymous_access must be
  set to true. Otherwise the grafana dashboard will be inaccessible." from
  "ceph orch apply".** The Grafana spec sets ``anonymous_access`` to false
  without ``initial_admin_password``. Add ``initial_admin_password`` to the
  spec, as in `Turning Off Anonymous Access`_, and apply it again.
- **"Invalid retention time. Valid units are: y, w, d, h, m, s" or "Invalid
  retention size. Valid units are: B, KB, MB, GB, TB, PB, EB" from "ceph orch
  apply".** The value in the Prometheus spec is not a whole number followed
  by one of those units, for example ``1.5GB``. Correct the value and apply
  the spec again.
- **"--force-delete-data requires --force" from "ceph orch rm".** Add
  ``--force`` to the command.
- **'This command requires passing a file with "-i <filepath>"' from "ceph
  orch prometheus set-custom-alerts".** The command was run without a file.
  Pass the alerts file with ``-i``.

Next Steps
----------

- To enable the dashboard's Prometheus-based alerting, see
  :ref:`dashboard-alerting`.
- To enable dashboard integration with Grafana, see :ref:`dashboard-grafana`.
- To view centralized logs in the dashboard, see :ref:`centralized-logging`.

Additional Resources
--------------------

- :ref:`mgr-prometheus`
- :ref:`monitoring`
- :ref:`cephadm-config-options`
- :ref:`orchestrator-cli-cert-management`
- :ref:`deploy-cephadm-mgmt-gateway`
- :doc:`snmp-gateway`
- :ref:`cephadm-tracing`
