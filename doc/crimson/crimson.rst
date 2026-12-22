.. _crimson_doc:

======================
Crimson (Tech Preview)
======================

.. meta::
   :description: Deploy Crimson OSDs, a tech preview not for production use, with cephadm: set the required flags and CPU allocation, choose an object store backend, and read metrics.
   :ceph-page-type: procedure

Crimson is the next generation ``ceph-osd``. It is designed to deliver enhanced
performance on fast network and storage devices by leveraging modern
technologies including DPDK and SPDK.

Crimson is intended to be a drop-in replacement for the
classic :ref:`Object Storage Daemon (OSD)<ceph_osd-daemon>`, aiming to allow
seamless migration from existing ``ceph-osd`` deployments.

The second phase of the project introduces :ref:`seastore`, a complete redesign
of the object storage backend built around Crimson's native architecture.
SeaStore is optimized for high-performance storage devices like NVMe and may
not be suitable for traditional HDDs. Crimson will continue to support
BlueStore ensuring compatibility with HDDs and slower SSDs.

For more details, see `Crimson Project <https://ceph.io/en/news/crimson/>`_ in
the Ceph blog.

Crimson is in a tech-preview stage.
See :ref:`Crimson's Developer Guide <crimson_dev_doc>` for
developer information.

.. note::
   Cephadm SeaStore support is in `early stages <https://tracker.ceph.com/issues/71946>`_.

Deploying Crimson with Cephadm
==============================

.. note::
   Crimson is in a tech-preview stage and is **not suitable for
   production use**.

The Ceph CI/CD pipeline builds containers with both ``ceph-osd-crimson`` (the
Crimson OSD binary) and the standard ``ceph-osd`` (the classic OSD binary).

Once a branch at commit <sha1> has been built and is available in
Shaman / Quay, you can deploy it using the cephadm instructions outlined
in :ref:`cephadm` with the following adaptations.

The latest `main` branch is built `daily <https://shaman.ceph.com/builds/ceph/main>`_
and the images are available in `quay <https://quay.ceph.io/repository/ceph-ci/ceph?tab=tags>`_.
We recommend using one of the latest available builds, as Crimson
evolves rapidly.

The cephadm :ref:`bootstrap command <cephadm_bootstrap_a_new_cluster>` can be
used as is and no further changes are needed for Crimson OSDs. You'll likely
need to include the ``--allow-mismatched-release`` flag to use a
non-release branch.

.. prompt:: bash #

   cephadm --image quay.ceph.io/ceph-ci/ceph:<sha1> --allow-mismatched-release bootstrap ...

.. _crimson-required-flags:

Crimson Required Flags
----------------------

After starting your cluster and prior to deploying OSDs (in cephadm terms,
after bootstrap is done and hosts are added), enable Crimson by setting the
following flags:

.. prompt:: bash #

   ceph config set global 'enable_experimental_unrecoverable_data_corrupting_features' crimson
   ceph osd set-allow-crimson --yes-i-really-mean-it
   ceph config set mon osd_pool_default_crimson true
   ceph config set osd crimson_cpu_num <SUITABLE_INT>

The first command enables the ``crimson`` experimental feature.

The second enables the ``allow_crimson`` OSDMap flag. The monitor will not
allow Crimson OSD to boot without that flag.

The third causes pools to be created by default with the ``crimson`` flag.
Crimson pools are restricted to operations supported by Crimson. Crimson OSD
won't instantiate PGs from non-Crimson pools.

The fourth ensures that :ref:`crimson-cpu-allocation` flags were
set appropriately.

Optionally, you can also enable :ref:`io_uring<enable-io-uring>`.

Now you're ready to deploy :ref:`Crimson OSDs<deploying-crimson-osd>`!

.. _crimson-cpu-allocation:

Crimson CPU allocation
----------------------

.. note::
   #. Allocation options **cannot** be changed after deployment.
   #. :ref:`vstart.sh <dev_crimson_vstart>` sets these options using
      the ``--crimson-smp`` flag.

The :confval:`crimson_cpu_num` parameter defines the number of CPUs used to
serve `Seastar <https://seastar.io/>`_ reactors. Each reactor is expected to
run on a dedicated CPU core.

This parameter **does not have a default value**. Admins must configure it at
the OSD level based on system resources and cluster requirements **before**
deploying the OSDs.

We recommend setting a value for :confval:`crimson_cpu_num` that is less than
the host's number of CPU cores (``nproc``) divided by the **number of OSDs on
that host**.

For example, for deploying a node with eight CPU cores per OSD:

.. prompt:: bash #

   ceph config set osd crimson_cpu_num 8

Note that :confval:`crimson_cpu_num` does **not** pin threads to specific CPU
cores. To explicitly assign CPU cores to Crimson OSDs, use
the :confval:`crimson_cpu_set` parameter. This enables CPU pinning, which *may*
improve performance. However, using this option requires manually setting the
CPU set for each OSD and is generally less recommended due to its complexity.

By default (:confval:`crimson_cpu_placement` ``auto``), each OSD pins its
:confval:`crimson_cpu_num` reactors itself. To keep them unpinned instead:

.. prompt:: bash #

   ceph config set osd crimson_cpu_placement none

At startup the OSD reads the CPU topology from ``/sys``, and pins its reactors
to CPUs that share as few L3 caches as possible: it fills one L3 domain's
cores, then their SMT siblings (if present), before using the next domain. OSDs on the same
host take different physical cores, which they claim with lock files in
:confval:`run_dir`; when no free core is left, an OSD shares one with another
OSD instead of failing to start. OSDs whose :confval:`run_dir` differs,
such as those of two vstart clusters on one host, do not see each other's
claims and may pin to the same cores: give them ``none`` or a
:confval:`crimson_cpu_set` each. ``auto_whole_cores`` uses the cores of every
L3 domain before any SMT sibling, which can suit workloads with little traffic
between reactors. The OSD logs the CPUs it chose. The option has no effect
when :confval:`crimson_cpu_set` is set.

.. _enable-io-uring:

Enabling io_uring
-----------------

Crimson can benefit significantly from Linux's io_uring interface, providing
lower latency and higher throughput. io_uring is the default reactor backend
(see the ``crimson_reactor_backend`` option). On some conservative
distributions, io_uring may be disabled, preventing Crimson from using it. If
this configuration change is acceptable in your environment, you may enable
io_uring support by running:

.. prompt:: bash #

   sudo sysctl -w kernel.io_uring_disabled=0

.. _deploying-crimson-osd:

Deploying Crimson OSDs
----------------------

Before deploying a Crimson OSD, ensure the :ref:`required flags <crimson-required-flags>`
are set.

When :ref:`deploying OSDs <cephadm-deploy-osds>`, use the ``--osd-type`` flag
to specify Crimson OSDs. By default this value is set to ``classic``. To deploy
a Crimson OSD, set this flag to ``crimson``.

.. prompt:: bash #

   ceph orch apply osd --osd-type crimson ...

Alternatively, you can also set the :attr:`~ceph.deployment.drive_group.DriveGroupSpec.osd_type`
to ``crimson`` in the :ref:`OSD Service Specification <drivegroups>` file
like so:

.. code-block:: yaml

   service_type: osd
   service_id: default_drive_group
   placement:
     host_pattern: '*'
   spec:
     data_devices:
       all: true
     osd_type: crimson   # osd_type should be set to crimson

If the above file is named ``osd-spec.yaml``, it can be used to deploy OSDs
like so:

.. prompt:: bash #

   ceph orch apply -i /path/to/osd_spec.yml

.. _crimson-backends:

Object Store Backends
=====================

``crimson-osd`` supports two categories of object store backends: **native**
and **non-native**.

Native Backends
---------------

Native backends perform I/O operations using the **Seastar reactor**. These are
tightly integrated with the Seastar framework and follow its design principles:

.. describe:: seastore

   SeaStore is the primary native object store for Crimson OSD, though it is
   not the default as the support is in early stages. It is built with the
   Seastar framework and adheres to its asynchronous, shard-based architecture.

   When :ref:`deploying OSDs <cephadm-deploy-osds>`, use the ``--objectstore``
   flag to specify the object store type. The default value is ``bluestore``.
   To deploy a Crimson OSD with SeaStore, set this flag to ``seastore``.

   .. prompt:: bash #

      ceph orch apply osd --osd-type crimson --objectstore seastore ...

   Alternatively, you can also set the ``objectstore`` to ``seastore`` in
   the :ref:`OSD Service Specification <drivegroups>` file like so:

   .. code-block:: yaml

      service_type: osd
      service_id: default_drive_group
      placement:
        host_pattern: '*'
      spec:
        data_devices:
          all: true
        osd_type: crimson
        objectstore: seastore # objectstore should be set to seastore

   .. note::
      The Orchestrator's ``apply osd --method`` command does not currently
      support deploying Crimson OSDs with SeaStore directly on the physical
      device with ``--method raw``. Use the default ``lvm`` method instead.

.. describe:: cyanstore

   CyanStore is inspired by ``memstore`` from the classic OSD, offering a
   lightweight, in-memory object store model. CyanStore **does not store data**
   and should be used only for measuring OSD overhead, without the cost of
   actually storing data.

Non-Native Backends
-------------------

Non-native backends operate through a **thread pool proxy**, which interfaces
with object stores running in **alien threads**: worker threads not managed by
Seastar. These backends allow Crimson to interact with legacy or external
object store implementations:

.. describe:: bluestore

   The default object store. It provides robust, production-grade
   storage capabilities.

   The :confval:`crimson_bluestore_num_threads` option needs to be set
   according to the CPU set available. This defines the number of threads
   dedicated to serving the BlueStore object store on each OSD.

   If :confval:`crimson_cpu_num` is used from :ref:`crimson-cpu-allocation`,
   the counterpart :confval:`crimson_bluestore_cpu_set` should also be used
   accordingly to allow the two sets to be mutually exclusive.

.. describe:: memstore

   An in-memory object store backend, primarily used for testing and
   development purposes.

Metrics and Tracing
===================

Crimson offers three ways to report stats and metrics.

PG Stats Reported to the Manager
--------------------------------

Crimson collects the per-PG, per-pool, and per-OSD stats in a `MPGStats`
message which is sent to the Ceph Managers. Manager modules can query them
using the ``MgrModule.get()`` method.

Asock Command
-------------

An admin socket command is offered for dumping metrics:

.. prompt:: bash #

   ceph tell osd.0 dump_metrics
   ceph tell osd.0 dump_metrics reactor_utilization

Here ``reactor_utilization`` is an optional string allowing us to filter
the dumped metrics by prefix.

Prometheus Text Protocol
------------------------

The endpoint is active only when :confval:`crimson_prometheus_port_base`
is set to a non-zero value. OSD ``N`` listens on the TCP port
``base + N``. Set the base before deploying the OSDs, the same way as
:confval:`crimson_cpu_num`. A restart is required only when the value
changes after an OSD is already running. Each ``base + N`` port must be
unbound.

Ports below 1024 are privileged. Choose a base so that every
``base + N`` is at least 1024. If the range crosses 1024, an OSD that
would bind a privileged port fails to start unless it can bind
privileged ports, while an OSD with a higher id starts normally.

.. prompt:: bash #

   ceph config set osd crimson_prometheus_port_base 29180

``osd.0`` then serves ``http://<host>:29180/metrics`` and ``osd.1`` serves
port 29181. With the default :confval:`crimson_prometheus_prefix`,
``reactor_utilization`` from ``dump_metrics`` appears as
``osd_reactor_utilization``. :confval:`crimson_prometheus_address` sets
the bind address. The default ``0.0.0.0`` listens on every network
interface. Set a specific address to expose the endpoint on that
interface only. The endpoint does not authenticate clients.

After the OSDs are up:

.. prompt:: bash #

   curl -s http://<host>:29180/metrics | grep osd_reactor_utilization
   ceph tell osd.0 dump_metrics reactor_utilization

A scrape contains lines of the following form::

   # HELP osd_reactor_utilization CPU utilization
   # TYPE osd_reactor_utilization gauge
   osd_reactor_utilization{shard="0"} 12.500000
   osd_reactor_utilization{shard="1"} 100.000000
   osd_reactor_utilization{shard="2"} 100.000000


``dump_metrics`` prints the same family without the ``osd_`` prefix.

See `Prometheus`_ in the Seastar documentation for ``/metrics`` query
parameters such as ``__name__``, ``shard``, and ``__aggregate__``.

.. _Prometheus: https://github.com/scylladb/seastar/blob/master/doc/prometheus.md
