#!/usr/bin/python3
#
# in default mode:
# make a combined "manifest-list" container out of two arch-specific containers
# searches for latest tags on HOST/{AMD,ARM}64_REPO, makes sure they refer
# to the same Ceph SHA1, and creates a manifest-list ("fat") image on
# MANIFEST_HOST/MANIFEST_REPO with the 'standard' set of tags:
# v<major>
# v<major>.<minor>
# v<major>.<minor>.<micro>
# v<major>.<minor>.<micro>-<YYYYMMDD>
#
# The arch-specific tags have the form
# v<major>.<minor>.<micro>[-<pre>][-<build>]-<date> (see container/build.sh,
# which changes the '+' of the version to '-'):
# - <pre> is a SemVer pre-release part, for example rc.1, stream or dev.
#   Its first identifier starts with a letter and is not g<hex>.  It
#   contains no '-'.
# - <build> is the build part of a development build: <count>.g<sha> or,
#   from a shallow clone, g<sha>.  A tag with <build> is a development
#   build, also if the version has no <pre> (v23.1.0-5.gabcdef123-<date>).
# - <date> is the build date, digits only.
# For example: v23.1.0-20261201, v23.1.0-rc.1-20261201,
# v23.1.0-5.gabcdef123-20261201, v22.0.0-dev-170123.g0123456ab-20261201.
#
# For a pre-release, the manifest-list image gets only these tags:
# v<major>.<minor>.<micro>-<pre>
# v<major>.<minor>.<micro>-<pre>-<YYYYMMDD>
# For a development build, it gets only its own full tag:
# v<major>.<minor>.<micro>[-<pre>]-<build>
# v<major>.<minor>.<micro>[-<pre>]-<build>-<YYYYMMDD>
# A pre-release or a development build does not move the tags v<major>,
# v<major>.<minor> and v<major>.<minor>.<micro>.  A development build also
# does not move v<major>.<minor>.<micro>-<pre>.
#
# --version selects the tags ('+' in --version is changed to '-'):
# - v23.1.0 selects only the release builds of 23.1.0: not
#   v23.1.0-rc.1-<date> and not v23.1.0-5.gabcdef123-<date>.
# - v23.1.0-rc.1 selects only the builds of 23.1.0-rc.1 without <build>.
# - v23.1.0-5.gabcdef123 or v23.1.0-rc.1-5.gabcdef123 selects only the tags
#   of exactly that development build.
# - other strings (for example v20.2) select the release builds that start
#   with the string.  The string must not end in the middle of a number of
#   the tag: v20.2 selects v20.2.1-<date>, but not v20.20.0-<date>.
# Of the selected tags, the script uses the tag of the highest version and,
# for one version, of the newest date.  A tag that starts with --version
# but has none of the forms above gets a warning and is ignored.  The script
# fails only if no tag is selected.
#
# uses scratch local manifest LOCALMANIFEST, defined here; will be destroyed if present
#
# in promote mode (by adding the --promote argument):
# instead of building the manifest-list container, copy it
# (and all of its tags) from the prerelease repo to the release repo
#
# Assumes valid logins to the necessary hosts/repos with permission to write images
#
# Environment variables to set:
# ARCH_SPECIFIC_HOST (default 'quay.ceph.io'): host of prerelease repos
# AMD64_REPO (default 'ceph/prerelease-amd64') prerelease amd64 repo
# ARM64_REPO (default 'ceph/prerelease-arm64') prerelease arm64 repo
# MANIFEST_HOST (default 'quay.ceph.io') prerelease manifest-list host
# MANIFEST_REPO (default 'ceph/prerelease') prerelease manifest-list repo
# RELEASE_MANIFEST_HOST (default 'quay.io') release host
# RELEASE_MANIFEST_REPO (default 'ceph/ceph') release repo


import argparse
from datetime import datetime
import functools
import json
import os
import re
import subprocess
import sys
from typing import NamedTuple

# Manifest image.  Will be destroyed if already present.
LOCALMANIFEST = 'localhost/m'


def dump_vars(names, vardict):
    for name in names:
        print(f'{name}: {vardict[name]}', file=sys.stderr)


def run_command(args):
    print(f'running {args}', file=sys.stderr)
    if not isinstance(args, list):
        args = args.split()
    try:
        result = subprocess.run(
            args,
            capture_output=True,
            text=True,
            check=True)
        return True, result.stdout, result.stderr

    except subprocess.CalledProcessError as e:
        return False, e.output, e.stderr


def get_command_output(args):
    success, stdout, stderr = run_command(args)
    return (stdout if success else None)


def run_command_show_failure(args):
    success, stdout, stderr = run_command(args)
    if not success:
        print(f'{args} failed:', file=sys.stderr)
        print(f'stdout:\n{stdout}')
        print(f'stderr:\n{stderr}')
    return success


# A SemVer pre-release part: identifiers [0-9A-Za-z]+ joined by '.'.  The
# first identifier starts with a letter (rc.1, stream, dev).  It is not
# g<hex>: after a '-', g<hex> is the build part of a shallow clone.
_PRE_RE = r'(?!g[0-9a-f]+(?:[.-]|$))[A-Za-z][0-9A-Za-z]*(?:\.[0-9A-Za-z]+)*'
# The build part of a development build, as ceph_version.py gives it after
# '+' is changed to '-': <count>.g<sha> or g<sha>.
_BUILD_RE = r'(?:\d+\.)?g[0-9a-f]+'
_VERSION_RE = (r'v(?P<major>\d+)\.(?P<minor>\d+)\.(?P<micro>\d+)'
               rf'(?:-(?P<pre>{_PRE_RE}))?(?:-(?P<build>{_BUILD_RE}))?')
# a complete version, as given with --version
VERSION_RE = re.compile(rf'^{_VERSION_RE}$')
# the tag of one build: version and build date
TAG_RE = re.compile(rf'^{_VERSION_RE}-(?P<date>\d+)$')
# the tags that this script pushes in addition to the build tag
FLOATING_TAG_RE = re.compile(rf'^(?:v\d+(?:\.\d+)?|{_VERSION_RE})$')


class Tag(NamedTuple):
    major: str
    minor: str
    micro: str
    pre: str    # '' for a release
    build: str  # '' if not a development build
    date: str

    @property
    def version(self):
        """Return the version without the date, as in the tags."""
        v = f'{self.major}.{self.minor}.{self.micro}'
        if self.pre:
            v += f'-{self.pre}'
        if self.build:
            v += f'-{self.build}'
        return v

    def sort_key(self):
        return (int(self.major), int(self.minor), int(self.micro),
                int(self.date))


def parse_tag(tag):
    """Return the Tag of a build tag, or None if tag is not a build tag."""
    mo = TAG_RE.match(tag)
    if not mo:
        return None
    return Tag(mo['major'], mo['minor'], mo['micro'], mo['pre'] or '',
               mo['build'] or '', mo['date'])


def starts_with_version(tag, version):
    """Return True if tag starts with version, and version does not end in
    the middle of a number of tag.

    Thus v20.2 matches v20.2.1-20250901, but not v20.20.0-20260101.
    """
    if not tag.startswith(version):
        return False
    following = tag[len(version):len(version) + 1]
    return not (version[-1:].isdigit() and following.isdigit())


def select_tags(tags, version):
    """Return the build tags in tags that --version selects, in order.

    Ignore the floating tags that this script pushes (v23, v23.1, v23.1.0,
    v23.1.0-rc.1, v23.1.0-5.gabcdef123).  Print a warning for a tag that
    starts with version but is not a build tag, and ignore it.
    """
    vmo = VERSION_RE.match(version)
    selected = list()
    for t in tags:
        if not starts_with_version(t, version):
            continue
        tag = parse_tag(t)
        if tag is None:
            if not FLOATING_TAG_RE.match(t):
                print(f'warning: ignoring tag {t}: it is not in the form '
                      'v<major>.<minor>.<micro>[-<pre>][-<build>]-<date>',
                      file=sys.stderr)
            continue
        if vmo:
            # a complete version: the same version, pre-release part and
            # build part
            if (tag.major, tag.minor, tag.micro, tag.pre, tag.build) != (
                    vmo['major'], vmo['minor'], vmo['micro'],
                    vmo['pre'] or '', vmo['build'] or ''):
                continue
        elif tag.pre or tag.build:
            # a version prefix selects only releases
            continue
        selected.append(t)
    return selected


@functools.lru_cache
def get_tags(path):
    cmdout = get_command_output(f'skopeo list-tags docker://{path}')
    return json.loads(cmdout)['Tags']


def get_latest_tag(path, version):
    """Return the newest tag of path that version selects, or None.

    The newest tag has the highest version and, for one version, the
    newest date.  For equal tags, use the last one in the list.
    """
    selected = select_tags(get_tags(path), version)
    if not selected:
        return None
    return max(reversed(selected), key=lambda t: parse_tag(t).sort_key())


def manifest_tags(tag, date):
    """Return the tags of the manifest-list image for the Tag tag."""
    if tag.pre or tag.build:
        # a pre-release or a development build does not move v<major>,
        # v<major>.<minor> and v<major>.<minor>.<micro>.  A development
        # build gets only its own tag.
        return [
            f'v{tag.version}',
            f'v{tag.version}-{date}',
        ]
    return [
        f'v{tag.major}',
        f'v{tag.major}.{tag.minor}',
        f'v{tag.major}.{tag.minor}.{tag.micro}',
        f'v{tag.major}.{tag.minor}.{tag.micro}-{date}',
    ]


@functools.lru_cache
def get_image_inspect(path):
    info = json.loads(
        get_command_output(f'skopeo inspect docker://{path}')
    )
    return info


def get_sha1(info):
    labels = info.get('Labels', None)
    if not labels:
        return None
    return labels.get('CEPH_SHA1', None)


@functools.lru_cache
def get_all_matching_digest_tags(path, tag):

    matching_tags = list()
    digest = get_image_inspect(f'{path}:{tag}')['Digest']

    for t in get_tags(path):
        this_digest = get_image_inspect(f'{path}:{t}')['Digest']
        if this_digest == digest:
            matching_tags.append(t)

    return matching_tags


def parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', '-n', action='store_true', help='do all local manipulations but do not push final containers to MANIFEST_HOST, or in --promote, calculate but do not copy images to release host')
    ap.add_argument('--promote', '-P', action='store_true', help='promote newest prerelease manifest container to released (move from MANIFEST_HOST to RELEASE_MANIFEST_HOST')
    ap.add_argument('--version', '-v', required=True, help='operate on this version: a complete version like v20.2.0 or v23.1.0-rc.1 selects only the tags of that version; a development build like v23.1.0-5.gabcdef123 selects only the tags of that build; a leading string of the container tag like v20.2 selects the newest release tag that starts with it, but no pre-release tag (v20.2 does not select v20.20.0). A "+" is changed to "-", as in container/build.sh')
    args = ap.parse_args()
    return args

def build_prerelease(sysargs):

    arch_specific_host = os.environ.get('ARCH_SPECIFIC_HOST', 'quay.ceph.io')
    amd64_repo = os.environ.get('AMD64_REPO', 'ceph/prerelease-amd64')
    arm64_repo = os.environ.get('ARM64_REPO', 'ceph/prerelease-arm64')
    manifest_host = os.environ.get('MANIFEST_HOST', 'quay.ceph.io')
    manifest_repo = os.environ.get('MANIFEST_REPO', 'ceph/prerelease')

    dump_vars(
        ('arch_specific_host',
         'amd64_repo',
         'arm64_repo',
         'manifest_host',
         'manifest_repo',
         ),
        locals())
    repopaths = (
        f'{arch_specific_host}/{amd64_repo}',
        f'{arch_specific_host}/{arm64_repo}',
    )
    tags = list()
    for p in repopaths:
        latest = get_latest_tag(p, sysargs.version)
        if latest is None:
            print(f'no {sysargs.version} tag in {p}', file=sys.stderr)
            return(1)
        tags.append(latest)

    print(f'latest tags: amd64:{tags[0]} arm64:{tags[1]}')

    # check that version of latest tag matches
    parsed = [parse_tag(t) for t in tags]
    versions = [t.version for t in parsed]
    if versions[0] != versions[1]:
        print(
            f'version mismatch: amd64:{versions[0]} arm64:{versions[1]}',
            file=sys.stderr,
        )
        return(1)

    print(f'Ceph version: {versions[0]}', file=sys.stderr)

    # check that ceph sha1 of two arch images matches
    paths_with_tags = [f'{p}:{t}' for (p, t) in zip(repopaths, tags)]
    info = [get_image_inspect(p) for p in paths_with_tags]
    sha1s = [get_sha1(i) for i in info]
    if sha1s[0] != sha1s[1]:
        print(
            f'sha1 mismatch: amd64: {sha1s[0]} arm64: {sha1s[1]}',
            file=sys.stderr,
        )
        builddate = [i['Created'] for i in info]
        print(
            f'Build dates: amd64: {builddate[0]} arm64: {builddate[1]}',
            file=sys.stderr,
        )
        return(1)

    # create manifest list image with the standard list of tags
    # ignore failure on manifest rm
    run_command(f'podman manifest rm {LOCALMANIFEST}')
    run_command_show_failure(f'podman manifest create {LOCALMANIFEST}')
    for p in paths_with_tags:
        run_command_show_failure(f'podman manifest add m {p}')
    base = f'{manifest_host}/{manifest_repo}'
    for t in manifest_tags(parsed[0], datetime.today().strftime("%Y%m%d")):
        if sysargs.dry_run:
            print(f'skipping podman manifest push {LOCALMANIFEST} {base}:{t}')
        else:
            run_command_show_failure(
              f'podman manifest push {LOCALMANIFEST} {base}:{t}')
    return 0

def promote(sysargs):
    manifest_host = os.environ.get('MANIFEST_HOST', 'quay.ceph.io')
    manifest_repo = os.environ.get('MANIFEST_REPO', 'ceph/prerelease')
    release_manifest_host = os.environ.get('RELEASE_MANIFEST_HOST', 'quay.io')
    release_manifest_repo = os.environ.get('RELEASE_MANIFEST_REPO', 'ceph/ceph')
    dump_vars(
        ('manifest_host',
         'manifest_repo',
         'release_manifest_host',
         'release_manifest_repo',
         ),
        locals())

    manifest_path = f'{manifest_host}/{manifest_repo}'
    release_path = f'{release_manifest_host}/{release_manifest_repo}'
    latest_tag = get_latest_tag(manifest_path, sysargs.version)
    if latest_tag is None:
        print(f'no {sysargs.version} tag in {manifest_path}', file=sys.stderr)
        return 1
    all_tags = get_all_matching_digest_tags(manifest_path, latest_tag)

    copypaths = list()
    for t in all_tags:
        from_path = f'{manifest_path}:{t}'
        to_path = f'{release_path}:{t}'
        copypaths.append((from_path, to_path))

    if sysargs.dry_run:
        for f, t in copypaths:
            print(f'dry-run: Would copy: {f} -> {t}')
        return(0)

    for f, t in copypaths:
        print(f'Will copy: {f} -> {t}')

    for f, t in copypaths:
        run_command_show_failure(f'skopeo copy --multi-arch=all docker://{f} docker://{t}')
    return 0


def main():
    args = parse_args()
    if args.version[0] != 'v':
        args.version = f'v{args.version}'
    # an image tag cannot contain '+'; see container/build.sh
    args.version = args.version.replace('+', '-')

    if args.promote:
        return promote(args)
    return build_prerelease(args)


if (__name__ == '__main__'):
    sys.exit(main())
