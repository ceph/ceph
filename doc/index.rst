=================
 Welcome to Ceph
=================

.. meta::
   :description: Ceph documentation. Ceph delivers object, block, and file storage in one unified system.
   :ceph-page-type: assembly

Ceph delivers **object, block, and file storage in one unified system**. It
runs on ordinary servers, keeps redundant copies of your data, and has no
single point of failure.

**New to Ceph?** Go to :ref:`Start Here <start-here>`.

.. list-table::
   :header-rows: 1
   :widths: 22 78

   * - I want to
     - Go to
   * - Learn what Ceph is
     - :ref:`Start Here <start-here>`, :ref:`Architecture <architecture>`
   * - Deploy a cluster
     - :ref:`Installing Ceph <install-overview>`,
       :ref:`Cephadm <cephadm>`,
       :doc:`Upgrading <cephadm/upgrade>`
   * - Operate a cluster
     - :ref:`Operate <operate>`,
       :ref:`Cluster Operations <rados-operations>`,
       :ref:`Manager Modules <ceph-manager-daemon>`,
       :ref:`Dashboard <mgr-dashboard>`,
       :ref:`Monitoring <monitoring>`
   * - Use a storage service
     - :ref:`Storage Services <storage-services>`,
       :ref:`Block Device (RBD) <ceph_block_device>`,
       :ref:`File System (CephFS) <ceph-file-system>`,
       :ref:`Object Gateway (RGW) <object-gateway>`,
       :ref:`Kubernetes (CSI) <ceph-csi>`
   * - Fix a problem
     - :ref:`Troubleshoot <troubleshoot>`,
       :ref:`Troubleshooting <rados_troubleshooting>`,
       :doc:`Health Checks <rados/operations/health-checks>`,
       :doc:`CephFS Troubleshooting <cephfs/troubleshooting>`,
       :doc:`RGW Troubleshooting <radosgw/troubleshooting>`
   * - Look something up
     - :ref:`Reference <reference>`,
       :doc:`Configuration <rados/configuration/index>`,
       :doc:`APIs <api/index>`,
       `Releases`_,
       :doc:`Glossary <glossary>`
   * - Contribute
     - :ref:`Develop and Contribute <develop>`,
       :doc:`Developer Guide <dev/developer_guide/index>`,
       :ref:`Documenting Ceph <documenting_ceph>`,
       :ref:`Ceph Community Channels <get-involved>`

Additional Resources
====================

- `Ceph Releases`_
- :doc:`Ceph Foundation <foundation>`

.. toctree::
   :maxdepth: 3
   :hidden:

   start/index
   install/index
   cephadm/index
   rados/index
   cephfs/index
   rbd/index
   radosgw/index
   csi/index
   mgr/index
   mgr/dashboard
   monitoring/index
   api/index
   architecture/index
   Developer Guide <dev/developer_guide/index>
   dev/internals
   governance
   Technical Charter <technical-charter>
   foundation
   ceph-volume/index
   crimson/crimson
   releases/index
   security/index
   hardware-monitoring/index
   Glossary <glossary>
   Tracing <jaegertracing/index>

.. Need to be external links because doc/releases/general.rst is not in
   stable branches and we want to always use the main branch version
.. _Releases: https://docs.ceph.com/en/latest/releases/general/
.. _Ceph Releases: https://docs.ceph.com/en/latest/releases/general/
