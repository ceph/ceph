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

- [x] Update the VERSION file at the top of the tree to X.0.0-dev. CMake reads this file. See :ref:`dev-release-versioning`.
- [x] Update src/librbd/CMakeLists.txt VERSION (librbd target at the bottom to 1.X.0)
- [x] Add the new release name to ``ceph_release_t`` in src/common/ceph_releases.h. The release number and the type ('dev') come from the VERSION file.
- [x] Do not tag the start of development: no tag vX.0.0 and no tag vX.0.0-dev. ``src/script/ceph_version.py check-tag`` refuses a tag vX.0.0-dev. The VERSION file sorts ``main`` after the backported (X-1) versions. A tag vX.0.0 marks a stable release for ``src/script/redmine-upkeep.py`` and for the container tools. See "Git tags" in :ref:`dev-release-versioning`.

.. note::

    - CMake takes the version from the ``VERSION`` file. It does not use tag ancestry.
      A commit with the exact tag ``v<VERSION>`` builds with no ``+<N>.g<sha>`` build metadata.
      ``N`` is the number of commits of ``HEAD``. SemVer ignores build metadata when it compares versions.
    - Create an annotated tag ``v<VERSION>`` only for a version that is released, for example ``vX.0.0-rc.1`` or ``vX.1.0``.
      After you create the tag, run ``src/script/ceph_version.py check-tag --require`` before the build.
      Use a full clone. Fetch all tags first.

Define release names and constants
----------------------------------

Make sure X (and, ideally, X+1) is defined:

- [x] src/common/ceph_releases.h (`ceph_release_t`)
- [x] src/common/ceph_strings.cc (`ceph_release_name()`)
- [x] src/include/rados.h (`CEPH_RELEASE_*` and `MAX`)
- [x] src/include/rbd/librbd.h (`LIBRBD_VER_MINOR` to X)
- [x] src/mds/cephfs_features.h (`CEPHFS_CURRENT_RELEASE`)
- [x] src/mon/mon_types.h (`ceph::features::mon::FEATURE_*` and related structs and helpers)

Github Actions
~~~~~~~~~~~~~~

- [x] ``.github/workflows/*.yml`` add release branch to pull_request_target trigger

Scripts
~~~~~~~

- [x] src/script/ceph-release-notes (up to X)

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
- [x] run ``src/script/check_qa_upgrade_suites.py``. It reports upgrade suites that are older than N-2 for the new VERSION.
- [x] update qa/fs/upgrade/ to remove (X-3) and add (X-1); check with fs team to confirm / help
- [x] update qa/ upgrade suites require-osd-release calls to X (``src/script/check_qa_upgrade_suites.py`` lists the calls that still name an older release)
- [x] create qa/releases/X.yaml (``src/script/check_qa_upgrade_suites.py`` reports a missing file)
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
- [x] make sure that the release jobs change the ``VERSION`` file and use a full clone. See "Tools outside the tree" in :ref:`dev-release-versioning`.
- [x] grep for previous release and add relevant build targets (e.g. for reef https://github.com/ceph/ceph-build/pull/2076 and https://github.com/ceph/ceph-build/pull/2119 and https://github.com/ceph/ceph-build/pull/2315)

CBT
---
Completed once the VERSION file and ``ceph_release_t`` have been updated to X:

- [x] create CBT branch for new release at https://github.com/ceph/cbt/tree/main
- [x] add mapping X -> release name to `CBT_RELEASE_MAP` in `ceph/qa/tasks/cbt.py`
- [ ] schedule teuthology runs against ``main`` with all suites using CBT 
  `rados/perf` (12 workloads), `crimson-rados/perf` (12 workloads), `perf-basic` (3 workloads);
  if FAIL, identify issue and request fixes from CBT team

After dev freeze
================

- [ ] create branch for new release
- [ ] open the Branch Protection settings of the Ceph repo.  Duplicate settings to the new release branch.
- [ ] set VERSION on ``main`` to (X+1).0.0-dev so upgrades from the new release to ``main`` are not considered downgrades. No tag is necessary. Add the name of release X+1 to ``ceph_release_t`` in the same commit.
- [ ] After the bump, run ``src/script/check_qa_upgrade_suites.py``. cephadm upgrade checks accept ``-dev`` and ``-rc.N`` versions (see ``CephVersion`` in ``src/pybind/mgr/cephadm/utils.py``).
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

- [ ] VERSION: change the pre-release part to `-rc.1` (X.0.0-rc.1). The release type becomes `rc`.
- [ ] opt-in to all telemetry channels, generate telemetry reports, and verify no sensitive details (like pools names) are collected
- [ ] check if new pool flags exist in pg_pool_t (osd/osd_types.h), and add them to telemetry's basic_pool_flags collection, in case they are not sensitive


First stable release
====================

- [ ] VERSION: set the version to X.1.0, the first stable version of the scheme. The release type becomes `stable`.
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

Minor and hotfix releases
=========================

- [ ] after each hotfix release ``vX.Y.Z``, bring each fix into the release branch. Merge the hotfix branch ``vX.Y.x``, or use ``git cherry-pick -x`` for each fix. Keep the ``VERSION`` file of the release branch. See :ref:`dev-release-versioning`.
- [ ] after the tag of a minor release ``vX.Y.0`` or ``vX.Y.0-rc.N`` (``Y`` > 0), run ``src/script/ceph_version.py check-tag --require`` before the build. Use a full clone. Fetch all tags first. The command fails if ``HEAD`` does not contain a change of an earlier release of ``X``.
