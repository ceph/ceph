#!/usr/bin/env python3
"""Check that the QA upgrade suites match the version in the VERSION file.

A version bump on main must not leave a stale upgrade suite behind.
Ceph supports upgrades from at most two releases back (N-2). This script checks:

1. Each qa/suites/upgrade/<release>-x directory (and the matching directory
   in telemetry-upgrade) has a source release inside the supported span:
   not older than the N-2 floor, and older than VERSION.
2. The qa/releases/<release>.yaml file exists for each release from the
   N-2 floor up to the release of VERSION. These are the releases that an
   upgrade suite can still start from or end at.
3. The major version in VERSION has a release name in ceph_release_t
   (src/common/ceph_releases.h). The C++ code and "ceph --version" take the
   release from VERSION, so a version bump needs a new name in the enum.
4. Each "ceph osd require-osd-release <name>" command in an upgrade suite
   uses the release name of VERSION. An older name means that a release
   bump left the suite behind. A command in a YAML comment does not count.
5. Each start point of an upgrade suite is inside the supported span:
   - qa/suites/fs/upgrade/**/0-from/<release>.yaml
   - qa/suites/orch/cephadm/upgrade/1-from/<release>.yaml
   - qa/suites/rados/upgrade/**/00-from/v<major>.<minor>.<patch>.yaml
   A start point older than the N-2 floor, or not older than VERSION, is
   an error. A file name that is not a release is also an error.

Run it from the top of the source tree. Exit status 1 means a check failed.
"""
import argparse
import os
import re
import sys
from typing import Dict, List, Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ceph_version  # noqa: E402

UPGRADE_SPAN = 2  # N-2

# suites that run upgrades, relative to qa/suites
UPGRADE_SUITE_DIRS = ('upgrade', 'fs/upgrade', 'orch/cephadm/upgrade', 'rados/upgrade')

# start points of upgrade suites: (directory relative to qa/suites, name of
# the directories that hold the start points, file name pattern)
NAME_FROM = re.compile(r'^([a-z]+)\.yaml$')
VERSION_FROM = re.compile(r'^v([0-9]+)\.[0-9]+\.[0-9]+\.yaml$')
START_POINTS = (
    ('fs/upgrade', '0-from', NAME_FROM),
    ('orch/cephadm/upgrade', '1-from', NAME_FROM),
    ('rados/upgrade', '00-from', VERSION_FROM),
)


def release_names(root: str) -> Dict[str, int]:
    """Map release names to major numbers using ceph_release_t."""
    names = ceph_version.release_names(
        os.path.join(root, 'src', 'common', 'ceph_releases.h'))
    # "unknown" is 0 and "max" is the last entry
    return {n: i for i, n in enumerate(names) if n not in ('unknown', 'max')}


def check(root: str) -> List[str]:
    errors: List[str] = []
    version = ceph_version.read_version(os.path.join(root, 'VERSION'))
    major = version.major
    releases = release_names(root)
    by_major = {v: k for k, v in releases.items()}
    floor = major - UPGRADE_SPAN

    def check_source(where: str, src: str, src_major: Optional[int]) -> None:
        """Check that the source release of an upgrade is in the span."""
        if src_major is None:
            errors.append(f'{where}: unknown release "{src}"')
        elif src_major < floor:
            errors.append(
                f'{where}: {src} ({src_major}) is older than '
                f'the N-{UPGRADE_SPAN} floor ({floor}) for VERSION {version}; remove it')
        elif src_major >= major:
            errors.append(
                f'{where}: {src} ({src_major}) is not older than VERSION {version}')

    # 1. source releases of the upgrade suites
    for parent in ('upgrade', 'upgrade/telemetry-upgrade'):
        d = os.path.join(root, 'qa', 'suites', parent)
        if not os.path.isdir(d):
            continue
        for entry in sorted(os.listdir(d)):
            m = re.match(r'^([a-z]+)-x$', entry)
            if not m:
                continue
            src = m.group(1)
            check_source(f'qa/suites/{parent}/{entry}', src, releases.get(src))

    # 2. release fragments, from the floor up to the release of VERSION
    for n in range(floor, major + 1):
        name = by_major.get(n)
        if name:
            if not os.path.exists(os.path.join(root, 'qa', 'releases', f'{name}.yaml')):
                errors.append(f'qa/releases/{name}.yaml is missing')

    # 3. VERSION has a release name
    rel_name = by_major.get(major)
    if rel_name is None:
        errors.append(
            f'src/common/ceph_releases.h has no release {major} for VERSION {version}; '
            'add the new release name to ceph_release_t')

    # 4. require-osd-release names the release on main
    pat = re.compile(r'ceph osd require-osd-release\s+([a-z]+)\b')
    # a YAML comment starts with "#" at the start of a line or after white space
    comment = re.compile(r'(^|\s)#.*$')
    for suite in UPGRADE_SUITE_DIRS:
        base = os.path.join(root, 'qa', 'suites', suite)
        for dirpath, dirnames, files in os.walk(base):
            dirnames.sort()
            for fn in sorted(files):
                if not fn.endswith(('.yaml', '.yml')):
                    continue
                path = os.path.join(dirpath, fn)
                with open(path) as f:
                    for lineno, line in enumerate(f, 1):
                        for m in pat.finditer(comment.sub('', line)):
                            if rel_name and m.group(1) in releases and m.group(1) != rel_name:
                                errors.append(
                                    f'{os.path.relpath(path, root)}:{lineno}: '
                                    f'require-osd-release uses "{m.group(1)}", '
                                    f'but the release of VERSION is "{rel_name}"')

    # 5. start points of the upgrade suites
    for suite, from_dir, pattern in START_POINTS:
        base = os.path.join(root, 'qa', 'suites', suite)
        for dirpath, dirnames, files in os.walk(base):
            dirnames.sort()
            if os.path.basename(dirpath) != from_dir:
                continue
            for fn in sorted(files):
                if not fn.endswith(('.yaml', '.yml')):
                    continue
                where = os.path.relpath(os.path.join(dirpath, fn), root)
                m = pattern.match(fn)
                if not m:
                    errors.append(f'{where}: the file name is not a release')
                elif pattern is VERSION_FROM:
                    check_source(where, fn[:-len('.yaml')], int(m.group(1)))
                else:
                    check_source(where, m.group(1), releases.get(m.group(1)))
    return errors


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('--root', default=os.path.join(
        os.path.dirname(os.path.abspath(__file__)), '..', '..'))
    args = ap.parse_args(argv)
    errors = check(args.root)
    for e in errors:
        print(f'error: {e}', file=sys.stderr)
    return 1 if errors else 0


if __name__ == '__main__':
    sys.exit(main())
