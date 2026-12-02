====================
RGW Gap List Service
====================

.. _cephadm-rgw-gap-list:

The ``rgw-gap-list`` service runs the RGW gap scanner on a schedule.
The scanner compares bucket index entries with the RADOS objects that
back them and records missing objects in the cluster.

The daemon container stays up by running ``sleep infinity``. A running
daemon in ``ceph orch ps`` means the container is up. It does not mean
a scan has finished, or that the scan found no gaps. A systemd timer
on the same host runs ``/usr/bin/rgw-gap-list`` inside that
container. The container image must contain that program.

Deploying
=========

``pool`` and ``sync_pool`` are required. Pool names include the zone
name (``<zone>.rgw.buckets.data``, and the matching index pool). There
is no default, including for the ``default`` zone. ``ceph orch apply``
rejects a spec that leaves either field empty.

One daemon is deployed by default. Further daemons coordinate through
RADOS, so more than one may be placed, including more than one on the
same host.

.. code-block:: yaml

    service_type: rgw-gap-list
    placement:
      count: 1
    spec:
      pool: myzone.rgw.buckets.data myzone.rgw.buckets.non-ec
      sync_pool: myzone.rgw.buckets.index

.. prompt:: bash #

    ceph orch apply -i rgw-gap-list.yaml

``radosgw-admin zone get`` shows the data pools and the index pool for
the zone. Use those names. A space-separated list is accepted for
``pool`` when a zone has more than one data pool.

This service does not take a ``service_id``. Scanner flags go in
``extra_opts``. ``extra_entrypoint_args`` is rejected: those arguments
would be appended to ``sleep infinity``, and the container would exit.

Service specification
=====================

.. py:currentmodule:: ceph.deployment.service_spec

``pool``
    Required. Data pool or pools to scan, separated by spaces.

``sync_pool``
    Required. Pool where the scanner stores its coordination data and
    its results.

``namespace``
    RADOS namespace for those objects. Default: ``rgw-gap-list``.
    The value may contain only ASCII letters, digits, ``_``, ``.``,
    ``/``, and ``-``.

``scan_interval``
    Seconds between scans. Default: ``1296000`` (15 days). Minimum:
    ``300``. The first scan is scheduled about 10 minutes after the
    daemon starts, or sooner when ``scan_interval`` is shorter. A
    reboot of the host starts that wait again.

``scan_timeout``
    Maximum seconds a scan may run. Default: ``86400`` (24 hours).
    Minimum: ``60``. Must be less than ``scan_interval``.

``max_age``
    A bucket scanned more recently than this many seconds is skipped.
    Default: ``604800`` (7 days). ``0`` scans every bucket.

``inflight``
    Maximum number of in-flight RADOS stat operations. Default:
    ``15000``. Minimum: ``1``.

``bucket_list``
    Optional space-separated list of buckets to scan.

``exclude_list``
    Optional space-separated list of buckets to skip.

``extra_opts``
    Extra arguments passed to ``rgw-gap-list``, for example ``-vv``.

Metrics
=======

When a Pushgateway service is deployed, each successful scan runs
``rgw-gap-list --promexport`` and posts the text to
``/metrics/job/rgw-gap-list``. Prometheus scrapes that job from
Pushgateway. The post replaces the previous group.

The scan still finishes when Pushgateway is absent or the post fails.
``--promexport`` is not part of the scan command: that flag prints the
gauges and does not scan.

The dashboard Object Gateway page shows these gauges on the Gap List
tab when Grafana is configured. The dashboard uid is ``rgw-gap-list``.

Scan status
===========

The timer writes a one-line JSON file on the host that runs the daemon:

.. code-block:: none

    /var/lib/ceph/<fsid>/rgw-gap-list.<daemon-id>/gap-list.status

``ceph orch ps --daemon_type rgw-gap-list`` shows the daemon name. The
daemon id is the part after ``rgw-gap-list.``.

``status`` is one of:

``running``
    A scan is in progress.

``ok``
    The scanner process exited 0. This does not mean that zero gaps
    were found. Gaps are stored in RADOS. When a Pushgateway is
    deployed, ``export`` is ``ok`` or ``error``. ``error`` means the
    scan finished and the metrics post did not. ``export_rc`` or
    ``export_http`` says why.

``error``
    The scanner process exited non-zero. ``rc`` is the exit code.

``skipped``
    The scan did not run. With no ``reason``, the container was not
    running. ``reason`` ``script_missing`` means
    ``/usr/bin/rgw-gap-list`` is not in the container image.

The scan's own output is in the timer service journal, not in
``cephadm logs`` for the daemon. The daemon unit is only ``sleep``.

.. prompt:: bash #

    journalctl -u 'ceph-<fsid>-gap-list@rgw-gap-list.<daemon-id>.service'

Reading results
===============

Results and per-bucket scan state are objects in ``sync_pool``, in the
configured namespace. To print them, enter the daemon container and run
the scanner with the same pools. The container has no ``client.admin``
key. Use the daemon key:

.. prompt:: bash #

    cephadm enter --name rgw-gap-list.<daemon-id>

Inside the container:

.. prompt:: bash #

    /usr/bin/rgw-gap-list \
      --ceph_client_name client.rgw-gap-list.<daemon-id> \
      --ceph_client_keyring /var/lib/ceph/rgw-gap-list/ceph-<daemon-id>/keyring \
      -p '<pool>' \
      -s '<sync_pool>' \
      --namespace rgw-gap-list \
      -r

``-r`` prints the scan report. ``-g`` prints the recorded gaps. Add
``-j`` for JSON. The program's own manual page describes the remaining
flags.

Removing the service
====================

.. prompt:: bash #

    ceph orch rm rgw-gap-list

This removes the daemon, the timer, and the daemon's key.
