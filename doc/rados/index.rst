.. _rados-index:

======================
 Ceph Storage Cluster
======================

.. meta::
   :description: The Ceph Storage Cluster (RADOS): deploy and configure it, operate it, troubleshoot it, and look up its man pages and APIs.
   :ceph-page-type: assembly

The :term:`Ceph Storage Cluster`, based on
:abbr:`RADOS (Reliable Autonomic Distributed Object Store)`, is the foundation
for all Ceph deployments: the Ceph File System, Ceph Object Storage, and Ceph
Block Devices read data from and write data to it. It runs
:term:`Ceph OSD Daemons <Ceph OSD Daemon>` (OSDs),
:term:`Ceph Monitors <Ceph Monitor>`, and :term:`Ceph Managers <Ceph Manager>`,
and can grow to thousands of storage nodes. A minimal system runs at least one
Ceph Monitor, one Ceph Manager, and as many Ceph OSD Daemons as the number of
object replicas or shards in its pools (three for the default pool size). See
:ref:`ceph-cluster-components`.

.. toctree::
   :maxdepth: 1
   :hidden:

   Configuration <configuration/index>
   Operations <operations/index>
   troubleshooting/index
   Man Pages <man/index>
   APIs <api/index>

Deploy and Configure the Cluster
================================

- :ref:`Cephadm <cephadm>`: define and deploy a cluster, bootstrap a Monitor,
  and manage the cluster.
- :doc:`Configuration <configuration/index>`: the settings of the cluster's
  daemons; a few are required, and most have default values.

Operate the Cluster
===================

- :ref:`Cluster Operations <rados-operations>`: start and stop daemons, check
  health and monitor the cluster, manage users, :term:`pools <Pools>`,
  :term:`placement groups <Placement Groups (PGs)>`, and :term:`CRUSH`, and
  add or remove OSDs and Monitors.

Troubleshoot the Cluster
========================

- :ref:`Troubleshooting <rados_troubleshooting>`: change logging and
  debugging levels, troubleshoot Monitors, OSDs, and placement groups, profile
  memory and CPU use, and ask the Ceph community for help.

Build Applications on the Cluster
=================================

Most Ceph deployments use :ref:`Ceph Block Devices <ceph_block_device>`,
:ref:`Ceph Object Storage <object-gateway>`, or the
:ref:`Ceph File System <ceph-file-system>`. Applications can also talk to the
Ceph Storage Cluster directly:

- :doc:`APIs <api/index>`: ``librados`` for C, C++, and Python,
  ``libcephsqlite`` for SQLite, and the object class SDK.

Look Up
========

- :doc:`Man Pages <man/index>`: ``ceph``, ``rados``, ``ceph-osd``,
  ``ceph-mon``, ``ceph-volume``, ``crushtool``, ``monmaptool``,
  ``osdmaptool``, and the other cluster commands.

Next Steps
==========

- Monitor and manage the cluster with :ref:`Ceph Manager modules
  <ceph-manager-daemon>`, the :ref:`Dashboard <mgr-dashboard>`, and the
  :ref:`monitoring stack <monitoring>`.

Additional Resources
====================

- :ref:`The Ceph Storage Cluster <arch-ceph-storage-cluster>`: which daemons
  the cluster consists of, and how it stores data as objects.
- :doc:`Glossary </glossary>`: definitions of the terms used throughout this
  documentation.
- :ref:`Documenting Ceph <documenting_ceph>`: how to fix or improve this
  documentation.
