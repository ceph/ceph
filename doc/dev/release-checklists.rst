==================
Release checklists
==================

Dev Kickoff
===========

These steps should be taken when starting a new major release, just after
the previous release has been tagged (vX.2.0) and that tag has been merged
back into ``main``.

X is the release we are just starting development on.  X-1 is the one
that was just released (X-1).2.0.

Versions and tags
-----------------

- [x] Update CMakeLists.txt VERSION (right at the top to X.0.0)
- [x] Update src/librbd/CMakeLists.txt VERSION (librbd target at the bottom to 1.X.0)
- [x] Update src/ceph_release with the new release name, number, and type ('dev')
- [ ] Initial tag vX.0.0 so that we can distinguish from (and sort after) the backported (X-1).2.Z versions.

.. note::

    - Tags must be annotated as CMake determines ``CEPH_GIT_NICE_VER`` by calling ``git describe --always``.
    - vX.0.0 are special ones in the sense they are pushed manually (unlike vX.1.Z and vX.2.Z which are handled by Jenkins).
    - vX.0.0 should point to a commit before the first one in a kickoff branch.

Define release names and constants
----------------------------------

Make sure X (and, ideally, X+1) is defined:

- [x] src/common/ceph_releases.h (`ceph_release_t`)
- [x] src/common/ceph_strings.cc (`ceph_release_name()`)
- [x] src/include/ceph_release_numbers.h (`CEPH_RELEASE_*` and `MAX`)
- [x] src/include/rbd/librbd.h (`LIBRBD_VER_MINOR` to X)
- [x] src/mds/cephfs_features.h (`CEPHFS_CURRENT_RELEASE`)
- [x] src/mon/mon_feature_t.h (`ceph::features::mon::FEATURE_*` and related structs and helpers)

Github Actions
~~~~~~~~~~~~~~

- [x] ``.github/workflows/*.yml`` add release branch to pull_request_target trigger

Misc
~~~~
- [x] update src/ceph-volume/ceph_volume/__init__.py (`__release__`)
- [x] update src/cephadm/cephadmlib/constants.py (`DEFAULT_IMAGE_RELEASE` and `LATEST_STABLE_RELEASE` to X)

Feature bits
------------

- [x] ensure that `SERVER_X` is defined
- [x] change any features `DEPRECATED` in release X-3 are now marked `RETIRED`.
- [x] look for features that (1) were present in X-2 and (2) have no
  client dependency and mark them `DEPRECATED` as of X.


Compatsets
----------

- [x] mon/Monitor.h (`CEPH_MON_FEATURE_INCOMPAT_X`)
- [x] mon/Monitor.cc (include in `get_supported_features()`)
- [x] mon/Monitor.cc (`apply_monmap_to_compatset_features()`)
- [x] mon/Monitor.cc (`calc_quorum_requirements()`)
- [x] test/cli/monmaptool/feature-set-unset-list.t (`supported`, `persistent`)
- [x] test/cli/monmaptool/feature-set-unset-list.t Update "unknown(X)" to next unused and update monmaptool --feature-unset examples

Mon
---

- [x] src/tools/monmaptool.cc: bump min_mon_release to X for created (new) clusters
- [x] src/test/cli/monmaptool/8.t: update output for monmaptool to X
- [x] qa/standalone/mon/misc adjust `TEST_mon_features` (add X cases and adjust `--mon-debug-no-require-X`)
- [x] qa/standalone/mon/misc bump up `jqfilter='.monmap.features.persistent | length == N'` to `N+1`
- [x] mon/MgrMonitor.cc adjust `always_on_modules`
- [x] common/options/global.yaml.in define `mon_debug_no_require_X`
- [x] common/options/global.yaml.in remove `mon_debug_no_require_X-2`
- [x] mon/OSDMonitor.cc `create_initial`: adjust new `require_osd_release`, and add associated `mon_debug_no_require_X`
- [x] mon/OSDMonitor.cc `preprocess_boot`: adjust "disallow boot of " condition to disallow X if `require_osd_release` < X-2.
- [x] common/ceph_releases.cc `ceph_release_server_feature`: return `SERVER_X` for X, so that `preprocess_boot` refuses OSDs of earlier releases once `require_osd_release` is X (`unittest_features` fails until it does)
- [x] mon/OSDMonitor.cc: adjust "osd require-osd-release" to (1) allow setting X, and (2) check that all mons *and* OSDs have X
- [x] mon/MonCommands.h: adjust "osd require-osd-release" allows options to include X
- [x] qa/workunits/cephtool/test.sh: adjust `require-osd-release` test

OSDMap
------

- [x] src/osd/OSDMap.cc add release name mapping for `SERVER_X` in `pending_require_osd_release()`
- [?] OSDMap::get_min_compat_client: core team evaluate

Code cleanup
------------

- [x] search code for "after X-1" or "X" for conditional checks
- [x] search code for X-2 and X-3 (`CEPH_FEATURE_SERVER_*` and
  `ceph_release_t::*`)
- [?] search code for `require_osd_release` ... and do what?
- [?] search code for `min_mon_release` ... and do what?
- [?] check include/denc.h if DENC_START macro still needs reference to squid

QA suite
--------

- [x] create qa/workunits/test_telemetry_(X-1).sh
- [x] create qa/workunits/test_telemetry_(X-1)_x.sh
- [x] create qa/suites/upgrade/(X-1)-x
- [x] remove qa/suites/upgrade/(X-3)-x-*
- [x] update qa/fs/upgrade/ to remove (X-3) and add (X-1); check with fs team to confirm / help
- [x] update qa/ upgrade suites require-osd-release calls to X
- [x] create qa/releases/X.yaml
- [x] create qa/suites/rados/thrash-old-clients/1-install/(X-1).yaml
- [x] update qa/suites/rados/encoder/1-task.yaml to remove (X-3) and add X
- [x] update qa/suites/rados/upgrade/require-osd-release/tasks.yaml to install (X-1) and set require-osd-release X
- [x] update upgrade:telemetry-upgrade


ceph-build
----------
In the `ceph/ceph-build.git` repo:

- [x] add the version -> X mapping (`release_from_version()` in `scripts/build_utils.sh`)
- [x] add the option for X (`case $RELEASE_BRANCH` in `ceph-dev-build/build/build_osc`)
- [x] add the option for X (`case $RELEASE_BRANCH` in `ceph-dev-build/build/setup_osc`)
- [x] grep for previous release and add relevant build targets (e.g. for reef https://github.com/ceph/ceph-build/pull/2076 and https://github.com/ceph/ceph-build/pull/2119 and https://github.com/ceph/ceph-build/pull/2315)

CBT
---
Completed once ``src/ceph_release`` has been updated to X:

- [x] create CBT branch for new release at https://github.com/ceph/cbt/tree/main
- [x] add mapping X -> release name to `CBT_RELEASE_MAP` in `ceph/qa/tasks/cbt.py`
- [ ] schedule teuthology runs against ``main`` with all suites using CBT 
  `rados/perf` (12 workloads), `crimson-rados/perf` (12 workloads), `perf-basic` (3 workloads);
  if FAIL, identify issue and request fixes from CBT team

After dev freeze
================

- [ ] create branch for new release
- [ ] in the same step as the creation of the branch, on ``main``, run ``git rm --ignore-unmatch 'ReleaseNotes/next/*.yaml' 'ReleaseNotes/next/*.yml'`` and commit. These notes belong to the new release branch. See :ref:`dev-release-notes` for a late deletion.
- [ ] open the Branch Protection settings of the Ceph repo.  Duplicate settings to the new release branch.
- [ ] create vX.3.0 annotated tag on ``main`` so upgrades from new release to main are not wrongly considered downgrades.
- [ ] remove ``doc/releases/*.rst``. This should leave behind ``doc/releases/releases.yml`` which is used for doc building purposes. See also commit 33d63c3 ("doc: remove release notes for release branch") for details.
- [ ] remove ``.github/workflows``. ``main`` is authoritative for workflows; avoid possible confusion/conflicts.
- [ ] remove ``.github/pull_request_template.md``. Backports do not use it.
- [ ] cherry-pick 8cf9ad62949516666ad0f2c0bb7726ef68e4d666 ("doc: add releases links to toc"). There will be trivial conflicts.
- [ ] add redirect for new major release at `RTD <https://readthedocs.org/dashboard/ceph/redirects/>`_.
- [ ] add release name to redmine (using https://tracker.ceph.com/custom_fields/16/edit)
- [ ] add release name to .github/milestone.yml for github actions to automatically add milestone to backports (this commit must be backported to the release branch)
- [ ] add release branch to nightlies: qa/crontab/teuthology-cronjobs

First release candidate
=======================

- [ ] src/ceph_release: change type to `rc`
- [ ] opt-in to all telemetry channels, generate telemetry reports, and verify no sensitive details (like pools names) are collected
- [ ] check if new pool flags exist in pg_pool_t (osd/osd_types.h), and add them to telemetry's basic_pool_flags collection, in case they are not sensitive


First stable release
====================

- [ ] src/ceph_release: change type `stable`
- [ ] make sure that the tag commit has ``ReleaseNotes/release/vX.2.0.yaml``, and no note file and no ``prelude.yaml`` in ``ReleaseNotes/next/``. The step that makes the tag commit runs ``ReleaseNotes/generate-release-doc.py release vX.2.0``. See :ref:`dev-release-notes`.
- [ ] after the tag, in one pull request to ``main``: copy ``ReleaseNotes/release/vX.2.0.yaml`` with ``ReleaseNotes/generate-release-doc.py import vX.2.0``, make ``ReleaseNotes/changelog/vX.2.0.yaml`` from git and the GitHub API with ``ReleaseNotes/generate-release-doc.py changelog vX.2.0`` (set ``GITHUB_TOKEN``), and add ``.. ceph-release-notes:: vX.2.0`` to ``doc/releases/<name>.rst``. See :ref:`dev-release-notes`.
- [ ] in the branch of that pull request, make the e-mail text and the blog Markdown with ``generate ReleaseNotes/release/vX.2.0.yaml``. They show the changelog as the last section. See :ref:`dev-release-notes`.
- [ ] generate new object corpus for encoding/decoding tests - see :doc:`corpus`
- [ ] src/cephadm/cephadmlib/constants.py: update `LATEST_STABLE_RELEASE`
- [ ] src/cephadm/cephadmlib/constants.py: set DEFAULT_IMAGE 'quay.io/ceph/ceph:vX' (e.g. v21 for Umbrella)
- [ ] src/cephadm/cephadmlib/constants.py: set DEFAULT_IMAGE_IS_MAIN to False
- [ ] src/cephadm/cephadmlib/constants.py: set DEFAULT_IMAGE_RELEASE to 'release' (e.g. 'umbrella')
- [ ] add release to doc/releases/releases.yml
- [ ] add release to doc/releases/index.rst
- [ ] activate latest release in readthedocs, as described in `the readthedocs
  documentation <https://docs.readthedocs.io/en/stable/versions.html>`_ 
- [ ] add release and supported distros to tables in `doc/start/os-recommendations.rst`
