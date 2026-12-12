:orphan:

.. _develop:

========================
 Develop and Contribute
========================

.. meta::
   :description: Contribute code or documentation to Ceph, extend it with modules and object classes, learn how it works inside, and find its release process, governance, and security process.
   :ceph-page-type: assembly

The developer guide and the internals pages are the two tracks for people
who work on Ceph itself. This page links their hubs, and the contributor
pages that sit outside them, by what you want to do.

.. rubric:: Contribute Code

- :doc:`Contributing to Ceph: A Guide for Developers
  </dev/developer_guide/index>`: the developer guide, from the essentials and
  the basic workflow to tests, teuthology, and merging.
- :doc:`Essentials </dev/developer_guide/essentials>`: the leads, the
  tracker, the mailing lists, and the rules that every contributor needs.
- :ref:`Basic Workflow <basic workflow dev guide>`: fork, branch, commit,
  open a pull request, and respond to review.
- :ref:`AI Coding Assistants <ai_coding_assistants>`: the project's rules
  for contributions made with AI tools, including the ``Assisted-by``
  trailer and who signs off.
- :ref:`Cloning the Ceph Source Code Repository <install-clone-source>`:
  get the source with Git.
- :doc:`Build Ceph </install/build-ceph>`: the prerequisites, compiling,
  and building packages.
- :doc:`Developer Guide (Quick) </dev/quick_guide>`: ``run-make-check.sh``,
  and building and testing one component.
- :ref:`Deploying a Development Cluster
  <dev_deploying_a_development_cluster>`: a ``vstart.sh`` cluster on one
  machine.
- :ref:`Fault Injection on a vstart Cluster <dev_vstart_chaos>`: inject
  faults into a vstart cluster while workloads run, and check that it
  recovers.
- :ref:`Hacking on Ceph in Kubernetes with Rook <kubernetes-dev>`: a
  development cluster inside Kubernetes.

.. rubric:: Contribute Documentation

- :ref:`Documenting Ceph <documenting_ceph>`: how to fix or improve this
  documentation, from a one-line correction to a pull request, and the
  conventions that the pages follow.
- :doc:`Documentation for Developers </dev/documenting>`: what a change to
  user-facing behavior must document, and how to document code and draw
  diagrams.
- :doc:`Building Ceph Documentation </dev/generatedocs>`: build the
  documentation locally and view it.

.. rubric:: Extend Ceph

- :ref:`ceph-mgr Module Developer's Guide <mgr-module-dev>`: write a
  Manager module.
- :ref:`ceph-mgr Orchestrator Modules <orchestrator-modules>`: write an
  orchestrator back end.
- :doc:`Hello World Module </mgr/hello>`: the module skeleton to start from.
- :doc:`Ceph Object Classes </architecture/extending-ceph>`: extend the OSD
  with your own object methods.
- :doc:`SDK for Ceph Object Classes </rados/api/objclass-sdk>`: build object
  classes outside the Ceph tree.
- :ref:`Introduction to librados <librados-intro>`: write an application
  that talks to the cluster directly.
- :ref:`Ceph Dashboard Developer Documentation <dashdevel>`: develop the
  dashboard's front end and back end.
- :doc:`Cephadm Developer Documentation </dev/cephadm/index>`: developing
  cephadm, and its design notes.

.. rubric:: Learn How Ceph Works Inside

- :doc:`Ceph Internals </dev/internals>`: the internals hub: development
  setup, logging, encoding, the object store, OSDs, Monitors, the MDS, the
  Object Gateway, block devices, networking, and CephX.
- :doc:`Ceph Protocol </architecture/ceph-protocol>`: how clients talk to
  the cluster with librados, watch/notify, and striping.
- :doc:`OSD Developer Documentation </dev/osd_internals/index>`: peering,
  recovery, backfill, scrub, snapshots, and erasure coding inside the OSD.
- :doc:`BlueStore </dev/bluestore/index>`: BlueStore internals, and the
  guidelines for BlueStore contributors who use AI tools.
- :ref:`Crimson Developer Documentation <crimson_dev_doc>`: building,
  running, and testing Crimson.
- :doc:`MDS Developer Documentation </dev/mds_internals/index>`: locking,
  exports, and the data structures of the Metadata Server.
- :doc:`RADOS Gateway Developer Documentation </dev/radosgw/index>`: usage
  logging, S3 API compliance, and the bucket index.

.. rubric:: Release Ceph

- :doc:`Ceph Release Process </dev/release-process>`: how a release is
  built, signed, and published.
- :doc:`Release Checklists </dev/release-checklists>`: the steps for a new
  major release and for a point release.
- :ref:`Ceph Release Manager <crm>`: the role that coordinates releases.

.. rubric:: Governance and Community

- :ref:`Ceph Community Channels <get-involved>`: mailing lists, chat
  channels, events, and trackers.
- :ref:`The Ceph Steering Committee Bylaws <governance>`: how the project
  is governed, and how decisions are made.
- :ref:`Technical Charter <technical-charter>`: the charter of Ceph as a
  series of LF Projects, LLC.
- :ref:`Ceph Foundation <foundation>`: the foundation and its members.

.. rubric:: Security Process

- :doc:`Security </security/index>`: how to report a vulnerability, and the
  security pages.
- :doc:`Ceph Vulnerability Handling </security/process>`: what happens after
  a report: acknowledgement, fix, embargo, and disclosure.
- :doc:`Security Lead </security/securitylead>` and :doc:`Security Working
  Group </security/workinggroup>`: the roles behind the process.
- :doc:`Decide </security/stage1_decide>`, :doc:`Fix
  </security/stage2_fix>`, and :doc:`Disclose </security/stage3_disclose>`:
  the checklist for each stage of handling a vulnerability.

.. rubric:: Next Steps

- Open your first pull request. See :ref:`basic workflow dev guide`.
- Fix a documentation page. See :ref:`documenting_ceph`.

.. rubric:: Additional Resources

- :doc:`API Documentation </api/index>`: the APIs for applications that use
  Ceph.
- :ref:`Start Here <start-here>`: what Ceph is, and a single-host test
  cluster to develop against.
- :doc:`Glossary </glossary>`: definitions of the terms used throughout this
  documentation.
