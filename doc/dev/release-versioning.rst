.. _dev-release-versioning:

==================================
Release version numbers (VERSION)
==================================

Ceph takes its version from the ``VERSION`` file at the top of the source tree.
Ceph does not use the ancestry of git tags to find the version.
See `tracker issue 78900 <https://tracker.ceph.com/issues/78900>`_ for the proposal.

The first line of the ``VERSION`` file holds the version.
The version follows `Semantic Versioning 2.0 <https://semver.org>`_, with the limits below.
Examples are ``22.0.0-dev``, ``23.0.0-rc.1`` and ``23.1.0``.

The format is ``X.Y.Z[-P1[.P2]...]``:

* ``X``, ``Y`` and ``Z`` are decimal numbers without leading zeros.
* Each pre-release identifier ``P`` has one or more characters of ``[0-9A-Za-z]``.
  An identifier cannot contain ``-``.
* The first pre-release identifier starts with an ASCII letter, for example ``dev``, ``rc`` or ``stream``.
  A later identifier can be a number, as in ``rc.1``.
* The file cannot contain build metadata (``+...``).
* The tools ignore spaces, tabs and carriage returns at the end of the line.
  The tools also ignore all lines after the first line.

SemVer permits a number at the start of the pre-release part, but the Ceph scheme does not.
A number directly after ``X.Y.Z-`` is not a pre-release.
It is the commit count of an earlier ``git describe`` version (``19.3.0-7462-g565e5c65``)
or a downstream package release (``18.2.1-123.el9``).
The configure step and ``src/script/ceph_version.py`` refuse a ``VERSION`` file such as ``23.0.0-1``, ``23.0.0-1.rc`` or ``23.0.0-0rc``.
For such a string as an explicit version, for example the argument of ``make-dist``, the tools keep their earlier rules.

The Ceph flavor of SemVer
=========================

Ceph uses the syntax and the precedence rules of SemVer 2.0.
Ceph does not use the SemVer rules that connect the numbers to one public API.
Ceph is a set of daemons, libraries and tools that ship together as one release.
One API change cannot set the version of the full set.

* ``X`` (major) is the release number, for example 23 for Whiplash.
  A new major version is a new named release.
  It does not mean that each API of Ceph has an incompatible change.
  The promise between major versions is the N-2 upgrade rule.
  See `Upgrades and the N-2 limit`_.
* ``Y`` (minor) is a scheduled release of the major release ``X``.
  A minor release can add backward-compatible features.
  Ceph does not change the minor version for each feature that merges.
  ``VERSION`` changes only at the steps of the release process.
* ``Z`` (patch) is a fix release or a snapshot of a release stream.
* The pre-release part marks a version that is not stable: ``-dev``, ``-rc.N`` or ``-stream``.
* Each library has its own API version in its soname, for example ``librados.so.2``.
  Use the soname to check the API compatibility of a library, not the Ceph version.
* SemVer gives build metadata no precedence. Ceph adds one rule for two builds of one ``VERSION``.
  A build with the release tag (no build metadata) is lower than a build with ``+<N>.g<sha>``.
  Two builds with build metadata compare by the commit count ``N``.
  This order is correct only for builds of one history,
  because ``N`` is the number of commits of ``HEAD``.
  The RPM ``Release``, the Debian revision and the ``DAEMON_OLD_VERSION`` health check use this rule.
  The rule does not apply to a build with ``+g<sha>`` (no commit count, for example from a shallow clone).
  The order of such a build is not defined, and the tools do not agree on it.
  cephadm ignores the build metadata. It accepts an upgrade between two builds of one ``VERSION`` in both directions.

The tools do not depend on the minor version of the first stable release (GA).
A version without a pre-release part is a stable release, also ``X.0.0``.
The tools also do not depend on the branch that has a release tag.
The plan of tracker issue 78900 has ``X.1.0`` as the GA version and ``X.0.Z-stream`` versions on a release branch.
If the release team selects ``X.0.0`` as the GA version, or tags the stream versions on ``main``,
only the release checklists change.

Git tags
========

Each released version has the annotated tag ``v<VERSION>`` on the commit that sets ``VERSION``.
This applies to stable releases and to pre-releases, for example ``v23.0.0-rc.1``, ``v23.0.0-stream`` and ``v23.1.0``.
A build of that commit has no build metadata.
The build does not use other tags.
``src/script/ceph_version.py check-tag`` checks that the version tags on ``HEAD`` agree with ``VERSION``.

``git describe`` stays useful for people, for example to name a commit relative to the nearest release.
The build does not use it, because the nearest tag of a commit on ``main`` belongs to an older version.

Never give the output of ``git describe`` to ``make-dist`` as the version.
``make-dist`` then uses the earlier rules, and the packages get a wrong version.
See `Tools outside the tree`_.

Do not tag the start of development on ``main``, for example with ``v24.0.0`` or ``v24.0.0-dev``.
The tools take a tag ``vX.0.0`` as a stable release, for example ``src/script/redmine-upkeep.py``.
The build ignores a tag ``v24.0.0-dev``: a build of a development version always has build metadata.
The tag also makes the output of ``git describe`` look like a version of the build, for example ``v24.0.0-dev-12-gabcdef123``.
A development version gets no tag.
``ceph_version.py check-tag`` refuses the tag ``v<VERSION>`` when ``VERSION`` is a development version, for example ``24.0.0-dev``.

Hotfix releases
===============

The release branch, for example ``whiplash``, has the scheduled minor releases ``X.Y.0``.
A hotfix release ``X.Y.Z`` (``Z`` > 0) comes from the hotfix branch ``vX.Y.x``.
The hotfix branch starts at the tag ``vX.Y.0``.
After each hotfix release, bring each fix into the release branch.
Merge the hotfix branch, and keep the ``VERSION`` file of the release branch in the merge.
Or use ``git cherry-pick -x`` for each fix.
A fix can go into the release branch first.
Then the hotfix branch gets the fix with ``git cherry-pick -x``, and the release branch already has the fix.
The next minor release then contains the fixes of the hotfix release.
Thus an upgrade from ``X.Y.Z`` to ``X.(Y+1).0`` does not lose a fix.

``src/script/ceph_version.py check-tag`` refuses a minor release that does not have a change of an earlier release.
These rules apply:

* The check applies only if ``HEAD`` has the annotated tag ``v<VERSION>``.
* The check applies only to a minor release ``X.Y.0`` with ``Y`` > 0.
  This includes a pre-release such as ``X.Y.0-rc.1``.
  The check does not apply to a hotfix release ``X.Y.Z`` with ``Z`` > 0.
  The check also does not apply to a major release ``X.0.0`` or to its pre-releases,
  for example ``X.0.0-rc.1``. No earlier release of ``X`` exists.
  A development version, for example ``X.Y.0-dev``, has no release tag, so the check does not apply.
* An earlier release is an annotated tag ``vX.A.B`` with the major version ``X`` of ``VERSION``.
  The tag has no pre-release part, and its version is lower than ``VERSION``.
  Thus for ``VERSION`` ``23.2.0-rc.1``, the tag ``v23.2.0`` is not an earlier release.
  The command ignores lightweight tags, pre-release tags and tags of other major versions.
* The tagger date of an earlier release is not later than the tagger date of ``v<VERSION>``.
  An equal date counts as earlier.
  Thus a release job can run again for an old minor release
  after a hotfix of an older minor release gets its tag.
  A tag without a tagger date counts as an earlier release.
  If ``v<VERSION>`` has no tagger date, the date limit does not apply.
* A change of an earlier release is a commit of the release that ``HEAD`` does not contain.
  If ``HEAD`` contains the release tag, the release has no such change.
* A change is in ``HEAD`` if ``HEAD`` has a commit with the same patch.
* A change is also in ``HEAD`` if a ``(cherry picked from commit <sha>)`` line connects it to a commit of ``HEAD``.
  ``git cherry-pick -x`` writes this line.
  The line of one commit can name the other commit.
  The lines of the two commits can also name the same commit, for example a commit on ``main``.
  The line connects the two commits also if the patches are different, for example after a conflict.
* The check ignores merges, the commit of each annotated version tag and the commits that change only ``VERSION``.
  The commit of a version tag can also change other files, for example ``debian/changelog``.
  Do not put a fix in the commit of a version tag, because the check ignores that commit.
* The command reports each change that ``HEAD`` does not have, and fails.
  It reports a change once, for the lowest release that has it.
* To leave out the changes of a release on purpose, run ``git merge -s ours vX.A.B`` on the release branch.
  The merge records the decision. Then ``HEAD`` contains the release tag.

The check uses the tags of the local clone. Fetch all tags before you run ``check-tag``.
The check also needs the full history of ``HEAD``.
In a shallow clone, the command reports a problem and fails.

How the version is used
=======================

``CMakeLists.txt``
  CMake reads ``VERSION`` and checks the format. The build fails if the string is not valid.
  CMake uses the numeric ``X.Y.Z`` part as the project version.
  ``cmake/modules/CephVersion.cmake`` has the helper functions.

Release number, name and type
  The release number is the major version of ``VERSION``.
  The release type is ``dev`` for ``-dev``, ``rc`` for any other pre-release, and ``stable`` for a release.
  The release name is the entry of ``ceph_release_t`` in ``src/common/ceph_releases.h`` at the release number.
  CMake stops if the enum has no entry for the release number.
  There is no separate release file. Add the new name to the enum when ``VERSION`` moves to a new major version.

``ceph --version``
  The version string is the content of ``VERSION``.
  If ``HEAD`` does not have the release tag ``v<VERSION>``, CMake adds build metadata: ``+<N>.g<short sha>``.
  A development version (``-dev`` or ``-dev.<N>``) has no release tag, so its build always has build metadata.
  ``N`` is the number of commits of ``HEAD`` (``git rev-list --count HEAD``).
  The short sha has 9 characters.
  Example: ``ceph version 22.0.0-dev+170123.g0123456ab``.
  If git cannot count the commits, the build metadata is ``+g<short sha>``.
  This is also the result in a shallow clone, where the count of the fetched commits is too small.
  Such versions do not sort by age. Use a full clone for builds that you publish.
  With ``-DENABLE_GIT_VERSION=OFF``, the version string is the content of ``VERSION`` and the sha is ``no_version``.
  SemVer ignores build metadata when it compares versions.
  ``make-dist`` puts the same string in the tarball name and in ``src/.git_version``.

``src/script/ceph_version.py``
  The script prints the version strings for the packaging tools.
  The commands are ``full``, ``core``, ``nice``, ``rpm-version``, ``rpm-release``,
  ``deb-upstream``, ``deb-version``, ``release``, ``release-name``, ``release-type`` and ``check-tag``.
  With ``--git``, the script reads the sha, the commit count and the release tag from git.
  The script uses git only if the directory of the ``VERSION`` file is the top directory of a git work tree.
  If it is not, the script reads ``src/.git_version``, which ``make-dist`` writes into a source tarball.
  If that file does not exist, the script fails. It does not print a version without a git state.
  Only an annotated tag ``v<VERSION>`` on ``HEAD`` is a release tag.
  With ``--version <string>``, the script uses an explicit ``X.Y.Z[-pre][+build]`` string
  in place of the ``VERSION`` file and git.
  The first pre-release identifier of an explicit string must start with a letter.
  The script rejects all other strings, for example ``19.3.0-7462-g565e5c65`` and ``18.2.1-123.el9``.
  The command ``check-tag`` checks the version tags on ``HEAD``.
  A version tag is ``v`` followed by a string of the ``VERSION`` grammar, for example ``v23.1.0`` or ``v23.0.0-rc.1``.
  The command ignores other tags, for example ``wip-foo`` and ``v1-experiment``.
  The command fails if ``HEAD`` has a version tag other than ``v<VERSION>``,
  or if ``v<VERSION>`` on ``HEAD`` is a lightweight tag.
  With ``--require``, the command also fails if ``HEAD`` does not have the annotated tag ``v<VERSION>``.
  A development version, for example ``24.0.0-dev``, gets no tag.
  For such a version, the command fails if ``HEAD`` has the tag ``v<VERSION>``.
  With ``--require``, the command always fails for a development version.
  For a minor release ``X.Y.0`` with ``Y`` > 0, the command also checks that ``HEAD`` has each change of each earlier release of ``X``.
  See `Hotfix releases`_.
  The command always uses git. It fails if the directory of the ``VERSION`` file is not the top directory of a git work tree.
  It does not read ``src/.git_version``, and it does not accept ``--git``, ``--version``, ``--sha``, ``--count`` or ``--tagged``.
  It reports each problem on stderr and prints nothing if there is no problem.
  The exit status is ``0`` for success, ``1`` for a version or a git state that is not valid,
  ``2`` for a usage error and ``3`` for an internal error.

RPM packages
  ``Version`` is ``X.Y.Z[~pre]``. The ``-`` of the pre-release part becomes ``~``.
  The ``~`` sorts the pre-release before the release: ``23.0.0~dev`` < ``23.0.0~rc.1`` < ``23.0.0``.
  ``Release`` is the build metadata, for example ``170123.g0123456ab``.
  ``Release`` is ``0`` for a build of the release tag, and ``g<short sha>`` for a build without a commit count.

Debian packages
  The upstream version is ``X.Y.Z[~pre]``, as for RPM.
  The build metadata goes into the Debian revision, before the packaging revision.
  Examples are ``22.0.0~dev-170123.g0123456ab.1jammy`` and ``23.1.0-1jammy``.
  The orig tarball has the name ``ceph_<upstream version>.orig.tar.bz2``.

``make-dist``, ``make-srpm.sh`` and ``make-debs.sh``
  Without a version argument, ``make-dist`` and ``make-debs.sh`` use ``ceph_version.py --git``.
  The tarball and its top directory have the name ``ceph-<version>``,
  for example ``ceph-22.0.0-dev+170123.g0123456ab``.
  An explicit ``X.Y.Z[-pre][+build]`` argument gives the same package versions.
  For an argument that ``ceph_version.py`` rejects with exit status ``1``, the scripts keep the earlier rules:
  ``19.3.0-7462-g565e5c65`` gives the RPM version ``19.3.0`` and the release ``7462.g565e5c65``.
  The scripts then print a message that they use the old rules.
  The scripts stop on each other failure of ``ceph_version.py``, and on each failure without a version argument.

``src/script/build-with-container.py``
  With ``--srpm-match versionglob``, the script finds the SRPM by its file name:
  ``ceph-<RPM version>-<RPM release>.*.src.rpm``.
  Without ``--ceph-version``, the script computes the name from ``VERSION`` and git, as ``make-dist`` does.
  If the script cannot get the git state, it stops. Then give the version with ``--ceph-version``.

Container images
  A container image tag cannot contain ``+``. The tools replace it with ``-``.
  ``container/build.sh`` gives a release image the tag ``v<version>-<build date>``.
  Its default version is the output of ``ceph_version.py nice --git``.
  If that command fails, the script stops. Then set ``VERSION`` in the environment.
  An image of a commit without the release tag is a development build.
  Its tag has a build part, for example ``v23.1.0-5.gabcdef123-20261201``.

  ``container/make-manifest-list.py`` pushes these tags:

  * For a release: ``vX``, ``vX.Y``, ``vX.Y.Z`` and ``vX.Y.Z-<date>``.
  * For a pre-release: ``vX.Y.Z-<pre>`` and ``vX.Y.Z-<pre>-<date>``.
  * For a development build: its own tag, with and without the date.

  Thus a pre-release or a development build does not move the tags ``vX``, ``vX.Y`` and ``vX.Y.Z``.
  ``--version vX.Y.Z`` selects only the release builds of that version.
  ``--version vX.Y.Z-<pre>`` selects only the builds of that pre-release.
  A version with a build part selects only that development build.
  A prefix such as ``v20.2`` selects the newest release that starts with it.
  The script ignores a tag of an unknown form and prints a warning.
  It does not select a tag of the earlier ``vX.Y.Z-N-g<sha>-<date>`` form.
  The exit status is ``1`` if no tag matches.

Daemons
  ``ceph_version_short`` in the daemon metadata is the version string of ``ceph --version``.
  ``src/common/short_version.h`` has the functions that check and compare these strings.
  ``ceph osd ok-to-upgrade`` accepts ``X.Y.Z[-pre][+build]``,
  the earlier ``X.Y.Z-N-g<sha>`` format and the downstream ``X.Y.Z-N.el<N><text>`` format.
  The ``DAEMON_OLD_VERSION`` health check finds the newest version with SemVer precedence.
  For one ``X.Y.Z``, a pre-release is lower than the release,
  and a build of the earlier format is higher than the release.
  If two versions differ only in the build metadata, the build metadata gives the order.
  A string with an unknown suffix after ``X.Y.Z``, for example ``19.2.1.5``, is ordered by its ``X.Y.Z`` part.
  It is lower than the other versions with the same ``X.Y.Z`` part.

Other tools
  ``cephadm add-repo --version`` accepts ``X.Y.Z[-pre]`` and refuses build metadata.
  The dashboard upgrade page shows a development build without its build metadata.
  ``src/script/redmine-upkeep.py`` sets "Released In" from the stable release tags:
  ``vX.2.Z`` up to release 22, and each ``vX.Y.Z`` without a pre-release part from release 23.
  ``src/test/encoding/generate-corpus-objects.sh`` names the corpus directory after the version,
  so the directory name can contain ``+``.

cephadm
  ``CephVersion`` in ``src/pybind/mgr/cephadm/utils.py`` parses and compares versions.
  The upgrade checks accept ``-dev``, ``-rc.N`` and ``-stream`` versions.
  The checks also accept the old ``X.Y.Z-N-g<sha>`` strings of earlier releases and downstream strings.
  A suffix that starts with a digit is not a pre-release. Such a version is higher than its ``X.Y.Z`` release.
  For a target that is not a valid version, for example ``19.2``, cephadm uses the leading numbers.
  In one major release, cephadm refuses a downgrade to an earlier minor release
  and a downgrade to a pre-release that is lower than the current version.
  See :ref:`cephadm-downgrading`.
  A container image tag cannot contain ``+``.
  For ``ceph orch upgrade start --ceph-version`` and ``ceph orch upgrade check --ceph-version``,
  cephadm replaces the ``+`` of the build metadata with ``-`` in the image tag.
  Example: ``22.0.0-dev+170123.g0123456ab`` gives the image tag ``v22.0.0-dev-170123.g0123456ab``.

Precedence
==========

SemVer gives this order::

  23.0.0-dev < 23.0.0-rc.1 < 23.0.0-rc.2 < 23.0.0-stream < 23.0.0 < 23.1.0

For two development builds of one ``VERSION``, Ceph adds the order of the commit count.
See `The Ceph flavor of SemVer`_::

  23.0.1-dev < 23.0.1-dev+18.g1234567ab < 23.0.1-dev+25.g89abcdef0 < 23.0.1-rc.1

For builds of different branches, only ``VERSION`` gives the order.
Thus each branch must bump ``VERSION`` after each tag,
and ``main`` must have a higher ``VERSION`` than each release branch.
For example, a build of ``main`` at ``24.0.0-dev`` is higher than each build of a release branch at ``23.0.1-dev``.
The version order does not show if ``main`` has all the fixes of the release branch.
The merge rules of the release process control that.

Upgrades and the N-2 limit
==========================

Ceph supports an upgrade from the two previous major releases.
For example, a cluster on release 20 (tentacle) can upgrade to 22 but not to 23.

The limit comes from the release number, which is the major version of ``VERSION``,
and from the ``min_mon_release`` and ``require_osd_release`` values of the cluster.
The limit does not depend on the pre-release part of ``VERSION``.
A change of ``VERSION`` from ``22.0.0-dev`` to ``22.0.0-rc.1`` does not move the limit.
A change to ``23.0.0-dev`` moves the limit.

``main`` can be up to three releases ahead of the oldest stable release.
Upgrade tests from a release older than N-2 must be removed when ``VERSION`` moves.

A new major version on ``main`` is a new release for feature bits, encoding versions and ``require_osd_release``.
Thus each move of ``main`` to a new major version has the cost of a release.
The ``-dev`` part does not change that.

Upgrades of pre-releases
------------------------

Ceph checks only the N-2 rule of the release numbers, with ``min_mon_release`` and ``require_osd_release``.
cephadm also refuses most downgrades. See the cephadm item in `How the version is used`_.
Ceph does not block other upgrades between pre-releases.
A block also stops the testers of a stream version, who upgrade to ``main``.

QA tests and supports only these upgrades of a pre-release:

* From the newest ``-rc.N`` or ``-stream`` version of release ``X`` to a later pre-release or stable version of ``X``.
* From the newest ``-stream`` version of release ``X`` to ``main``.
* From the stable versions of the two major releases before the major version of ``main`` to ``main``.

QA does not test other upgrades between pre-releases, and Ceph does not support them.
An example is an upgrade from an old ``-dev`` build of ``X`` to a ``-dev`` build of ``X+1``.
Upgrade such a cluster through a supported version first.

Test the version logic
======================

The tests below do not need a cluster:

* ``src/pybind/mgr/cephadm/tests/test_ceph_version.py``: parsing, ordering,
  and the cephadm upgrade checks for upgrades from tentacle and umbrella.
* ``src/script/test_ceph_version.py``: ``src/script/ceph_version.py`` and packaging versions.
  The package order tests need the ``rpm`` and ``debian`` Python modules. Without them, pytest skips these tests.
* ``src/script/test_build_with_container.py``: the SRPM file name pattern of ``build-with-container.py``.
* ``src/script/test_package_scripts_version.py``: the version blocks of ``make-dist`` and ``make-debs.sh``.
* ``container/test_make_manifest_list.py``: the tag rules of ``make-manifest-list.py``.
* ``src/script/test_redmine_upkeep.py``: the stable release tags.
* ``src/test/common/test_short_version.cc``: the version check and the version order
  of the daemons (ctest ``unittest_short_version``).
* ``src/test/cmake/test_ceph_version.cmake``: CMake helpers (ctest ``cmake_ceph_version``).
* ``src/script/check_qa_upgrade_suites.py``: ctest ``check_qa_upgrade_suites``.
  Its unit tests are in ``src/script/test_check_qa_upgrade_suites.py``.
  The script checks that the ``qa/suites/upgrade/*-x`` suites match ``VERSION``,
  that ``qa/releases/<name>.yaml`` exists for each release from N-2 up to ``VERSION``,
  that each start point of the ``fs``, ``orch/cephadm`` and ``rados`` upgrade suites is in the N-2 span,
  and that each ``ceph osd require-osd-release`` command in an upgrade suite
  names the release of ``VERSION``.

The ctest ``run-tox-script`` runs the pytest files of ``src/script`` in the list above
and ``container/test_make_manifest_list.py``.
It uses ``src/script/tox.ini``. Run the same tests without a build directory:

.. prompt:: bash $

   tox -c src/script/tox.ini

To run one file, give it after ``--``, for example ``tox -c src/script/tox.ini -- test_ceph_version.py``.
tox installs the packages of ``src/script/requirements.tests.txt`` from the package index:
``pytest``, ``python-debian``, ``GitPython``, ``python-redmine`` and ``requests``.
In ``make check``, ``install-deps.sh`` loads these packages into ``src/script/wheelhouse`` first.
pip cannot install the ``rpm`` Python module, so the tox environment uses the system site packages.
Thus ``test_rpm_ticket_order`` and ``test_rpm_build_metadata_order`` run only where the OS package ``python3-rpm`` is installed,
for example on a host with ``dnf``.
``install-deps.sh``, ``debian/control`` and ``ceph.spec.in`` do not install ``python3-rpm``.
Without the module, for example on Ubuntu, pytest skips these tests.

These standalone tests start daemons and need a build:

* ``qa/standalone/misc/ok-to-upgrade.sh``: ``ceph osd ok-to-upgrade`` with the version formats.
* ``qa/standalone/misc/ver-health.sh``: the version order of ``DAEMON_OLD_VERSION``.

QA suites
=========

The upgrade suites write the name of the release on ``main`` in each
``ceph osd require-osd-release`` command. For example:

.. code-block:: bash

   ceph osd require-osd-release vampire

Change the name in all upgrade suites when ``VERSION`` moves to a new
major version. Run ``src/script/check_qa_upgrade_suites.py`` to find the commands
that still name an older release. Run the ``require-osd-release`` command
only after all monitors run the new release.

Tools outside the tree
======================

The release jobs of ``ceph-build`` must agree with this scheme:

* A release job changes the ``VERSION`` file. ``CMakeLists.txt`` has no ``VERSION X.Y.Z`` line to edit,
  and ``src/ceph_release`` does not exist.
* A build job calls ``make-dist`` without a version, or with the output of ``ceph_version.py nice --git``.
  A ``git describe`` string as the version selects the earlier rules, and the package version then does not come from ``VERSION``.
* A build job uses a full clone, so that the build metadata has the commit count.
* The release tag is the annotated tag ``v<VERSION>`` on the commit that sets ``VERSION``.
* A release job uses a full clone and fetches all tags.
  Then it runs ``ceph_version.py check-tag --require`` after it creates the tag and before it builds.
