#!/usr/bin/env python3
"""Derive Ceph version strings from the top-level VERSION file.

The VERSION file holds the Ceph version, for example "22.0.0-dev".
Use this script in packaging tools such as make-dist and make-debs.sh.

Grammar of the VERSION file. The first line holds one version string:
    X.Y.Z[-P1[.P2]...]
- X, Y and Z are decimal numbers without leading zeros.
- Each pre-release identifier Pn is one or more characters of [0-9A-Za-z].
  An identifier cannot contain "-". A numeric identifier can have leading
  zeros.
- The first pre-release identifier P1 starts with an ASCII letter, for
  example "dev", "rc.1" or "stream". A later identifier can be a number. In
  "23.0.0-1" or "19.3.0-7462", the number after "-" is a package release or
  an old "git describe" commit count, not a Ceph pre-release.
- Build metadata ("+...") is not permitted.
- Trailing spaces, tabs and carriage returns are ignored. Leading whitespace
  is not permitted. The lines after the first line are ignored.
This grammar is close to SemVer 2.0, but it is not the same. Keep it in sync
with cmake/modules/CephVersion.cmake.

With --git, the script reads the sha, the commit count and the release tag
from git, but only if the directory of the VERSION file is the top
directory of a git work tree. Else, if src/.git_version exists (a source
tarball of make-dist), the script takes the version from that file. Else
it fails.

The command check-tag checks the version tags on HEAD of the git work tree
of the VERSION file. A version tag is "v" followed by a string of the VERSION
grammar, for example v23.1.0 or v23.0.0-rc.1. The command ignores other
tags. Each version tag on HEAD must be the annotated tag "v<VERSION>". With
--require, HEAD must have that tag. A development version such as
22.0.0-dev gets no tag: check-tag refuses its tag v<VERSION>, and with
--require it always fails. check-tag always uses git, and it fails if the
directory of the VERSION file is not the top directory of a git work tree.
It prints nothing if there is no problem.

Exit status:
    0  success
    1  a version or a git state that is not valid for the command: a bad
       VERSION file, a bad --version string, no git state for --git or
       check-tag, a version tag that check-tag does not accept
    2  a usage error
    3  an unexpected internal error

Examples, for the VERSION "22.0.0-dev":
    ceph_version.py nice --sha 0123456789abcdef --count 170123
        prints 22.0.0-dev+170123.g012345678
    ceph_version.py rpm-version --sha 0123456789abcdef --count 170123
        prints 22.0.0~dev
    ceph_version.py rpm-release --sha 0123456789abcdef --count 170123
        prints 170123.g012345678
    ceph_version.py nice --git
        reads the sha, the commit count and the release tag from git
    ceph_version.py deb-version --deb-revision 1jammy \\
            --version 22.0.0-dev+170123.g0123456ab
        prints 22.0.0~dev-170123.g0123456ab.1jammy
    ceph_version.py check-tag
        fails if HEAD has a version tag, also v22.0.0-dev: a development
        version gets no tag
    ceph_version.py check-tag --require
        always fails for a development version. For the VERSION 23.1.0,
        it fails if HEAD does not have the annotated tag v23.1.0, or if
        HEAD has a different version tag
"""
import argparse
import os
import re
import subprocess
import sys
import traceback
from typing import List, NamedTuple, Optional, Tuple

_CORE_RE = r'(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)'
# The pre-release part starts with a letter (dev, rc.1, stream). A digit
# there is an old "git describe" commit count or a downstream package
# release, for example 19.3.0-7462 or 18.2.1-123.el9.
_PRE_RE = r'(?:-([A-Za-z][0-9A-Za-z]*(?:\.[0-9A-Za-z]+)*))?'
_BUILD_RE = r'(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?'
_VERSION_RE = re.compile(_CORE_RE + _PRE_RE)
_NICE_RE = re.compile(_CORE_RE + _PRE_RE + _BUILD_RE)
# A version with a digit at the start of the pre-release part
_NUMERIC_PRE_RE = re.compile(_CORE_RE + r'-[0-9]')
_BUILD_ONLY_RE = re.compile(r'[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*')
_DEB_REVISION_RE = re.compile(r'[0-9A-Za-z+.~]+')

# The number of sha characters in the build metadata, for example
# "g012345678". Keep this in sync with ceph_nice_version() in
# cmake/modules/CephVersion.cmake.
SHA_LEN = 9

DEFAULT_VERSION_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), '..', '..', 'VERSION')


class VersionError(ValueError):
    """A version or a git state that is not valid. The exit status is 1."""


class Version(NamedTuple):
    major: int
    minor: int
    patch: int
    pre: str  # pre-release identifiers without the leading "-"

    @property
    def core(self) -> str:
        return f'{self.major}.{self.minor}.{self.patch}'

    def __str__(self) -> str:
        return self.core + (f'-{self.pre}' if self.pre else '')


def is_dev(v: Version) -> bool:
    """Return True for a development version: "-dev" or "-dev.<N>".

    A development version gets no release tag.
    """
    return re.match(r'dev(\.|$)', v.pre) is not None


def parse(text: str) -> Version:
    """Parse a version of the VERSION file grammar.

    Ignore trailing whitespace. Raise VersionError if invalid.
    """
    m = _VERSION_RE.fullmatch(text.rstrip(' \t\r\n'))
    if not m:
        why = ''
        if _NUMERIC_PRE_RE.match(text):
            why = ('; the pre-release part must start with a letter, for '
                   'example -dev or -rc.1')
        raise VersionError(
            f'invalid version string in VERSION file: {text!r}{why}')
    return Version(int(m.group(1)), int(m.group(2)), int(m.group(3)),
                   m.group(4) or '')


def parse_nice(text: str) -> Tuple[Version, str]:
    """Parse "X.Y.Z[-pre][+build]", for example the output of "nice".

    The first pre-release identifier must start with a letter, for example
    "dev", "rc.1" or "stream". Thus the function rejects an old "git
    describe" version such as "19.3.0-7462" and a downstream version such
    as "18.2.1-123.el9", although SemVer permits them. parse() has the
    same rule for the VERSION file.

    Return the version and the build metadata ('' if there is none).
    Raise VersionError if invalid.
    """
    m = _NICE_RE.fullmatch(text.strip())
    if not m:
        raise VersionError(f'not a version of the Ceph version scheme: {text!r}')
    v = Version(int(m.group(1)), int(m.group(2)), int(m.group(3)),
                m.group(4) or '')
    return v, m.group(5) or ''


def read_version(path: str = DEFAULT_VERSION_FILE) -> Version:
    """Read the VERSION file: the text before the first line feed.

    Keep this in sync with ceph_read_version_file() in
    cmake/modules/CephVersion.cmake. Raise VersionError if invalid.
    """
    with open(path, 'rb') as f:
        line = f.read().split(b'\n', 1)[0]
    try:
        text = line.decode('ascii')
    except UnicodeDecodeError:
        raise VersionError(f'invalid version string in VERSION file: {line!r}')
    return parse(text.rstrip(' \t\r'))


def _git(cwd: str, *args: str) -> Optional[str]:
    """Run git in cwd. Return its output, or None if git fails."""
    # A path or a tag name can contain bytes that are not UTF-8. Keep these
    # bytes as surrogates, as Python does for the paths of argv. Then the
    # paths of git and of argv agree, and the decoding does not fail.
    try:
        res = subprocess.run(['git', *args], cwd=cwd, stdout=subprocess.PIPE,
                             stderr=subprocess.DEVNULL, text=True,
                             errors='surrogateescape')
    except OSError:
        return None
    if res.returncode != 0:
        return None
    return res.stdout.strip()


def git_state(v: Version,
              cwd: str) -> Optional[Tuple[str, Optional[int], bool]]:
    """Return (sha, count, tagged) of HEAD of the git work tree at cwd.

    Return None if cwd is not the top directory of a git work tree, or if
    HEAD has no commit. Thus a VERSION file in a directory inside a
    different repository (for example an unpacked tarball) does not get
    the sha of that repository. A worktree or a submodule is a work tree
    with its own top directory.

    count is None if "git rev-list --count HEAD" fails, and in a shallow
    clone, where the count of the fetched commits is too small. tagged is
    True only if HEAD has the annotated tag "v<v>", as in src/CMakeLists.txt.
    A development version (is_dev()) gets no release tag, so tagged is
    False for it. Keep this in sync with ceph_is_release_tag() in
    cmake/modules/CephVersion.cmake.
    """
    top = _git(cwd, 'rev-parse', '--show-toplevel')
    if not top or os.path.realpath(top) != os.path.realpath(cwd):
        return None
    sha = _git(cwd, 'rev-parse', '--verify', '--quiet', 'HEAD^{commit}')
    if not sha:
        return None
    count = None
    if _git(cwd, 'rev-parse', '--is-shallow-repository') != 'true':
        out = _git(cwd, 'rev-list', '--count', sha)
        count = int(out) if out and out.isdigit() else None
    tag = f'v{v}'
    tagged = (not is_dev(v) and
              _git(cwd, 'describe', '--exact-match', '--match', tag, sha) == tag)
    return sha, count, tagged


def check_tags(v: Version, cwd: str, require: bool = False) -> List[str]:
    """Check the version tags on HEAD of the git work tree at cwd.

    A version tag is "v" followed by a string that parse() accepts. Ignore
    the other tags. Each version tag on HEAD must be the annotated tag
    "v<v>". If require is True, HEAD must have that tag. As in git_state(),
    cwd must be the top directory of a git work tree.

    A development version (release_type() gives "dev") gets no tag. For
    such a version v, the tag "v<v>" on HEAD is a problem, and require
    always gives a problem.

    Return the list of problems. An empty list means that the tags agree
    with v.
    """
    top = _git(cwd, 'rev-parse', '--show-toplevel')
    if not top or os.path.realpath(top) != os.path.realpath(cwd):
        return [f'{cwd} is not the top directory of a git work tree; '
                'cannot read the tags of HEAD']
    sha = _git(cwd, 'rev-parse', '--verify', '--quiet', 'HEAD^{commit}')
    if not sha:
        return [f'the git work tree {cwd} has no HEAD commit; '
                'cannot read the tags of HEAD']
    out = _git(cwd, 'for-each-ref', '--points-at', sha,
               '--format=%(objecttype) %(refname:strip=2)', 'refs/tags')
    if out is None:
        return [f'git cannot list the tags of HEAD in {cwd}']
    release_tag = f'v{v}'
    dev = release_type(v) == 'dev'
    problems = []
    annotated = False
    for line in sorted(out.splitlines()):
        kind, _, name = line.partition(' ')
        if not name.startswith('v'):
            continue
        try:
            parse(name[1:])
        except VersionError:
            continue
        if name != release_tag:
            problems.append(f'HEAD has the version tag {name}, but VERSION '
                            f'is {v}; the version tag must be {release_tag}')
        elif dev:
            problems.append(f'HEAD has the tag {name}, but {v} is a '
                            'development version; a development version '
                            'gets no tag: remove the tag')
        elif kind != 'tag':
            problems.append(f'the tag {name} on HEAD is a lightweight tag; '
                            'a release tag must be an annotated tag')
        else:
            annotated = True
    if require and dev:
        problems.append(f'VERSION {v} is a development version, which gets '
                        'no release tag; set VERSION to the version of the '
                        'release before you create the tag')
    elif require and not annotated:
        problems.append(f'HEAD does not have the annotated tag {release_tag} '
                        f'of VERSION {v}')
    return problems


def git_version_file(v: Version, path: str) -> Tuple[str, str]:
    """Read src/.git_version of a make-dist tarball.

    Line 1 is the sha and line 2 is the "nice" version. Return the "nice"
    version and its build metadata. Raise VersionError if the file is not
    valid, or if its version is not the version v of the VERSION file.
    """
    with open(path) as f:
        lines = f.read().splitlines()
    nice = lines[1].strip() if len(lines) > 1 else ''
    base, plus, build = nice.partition('+')
    try:
        same = parse(base) == v and (not plus or _BUILD_ONLY_RE.fullmatch(build))
    except VersionError:
        same = False
    if not same:
        raise VersionError(
            f'{path}: the version {nice!r} does not agree with VERSION {v}')
    return nice, build


def source_version(v: Version, version_dir: str) -> Tuple[str, str]:
    """Return the "nice" version and the build metadata of a source tree.

    version_dir is the directory of the VERSION file. Use git if
    version_dir is the top directory of a git work tree. Else use
    src/.git_version of a make-dist tarball. Else raise VersionError.
    """
    state = git_state(v, version_dir)
    if state is not None:
        sha, count, tagged = state
        return nice_version(v, sha, count, tagged), build_metadata(sha, count, tagged)
    path = os.path.join(version_dir, 'src', '.git_version')
    if os.path.exists(path):
        return git_version_file(v, path)
    raise VersionError(
        f'{version_dir} is not the top directory of a git work tree, and '
        f'{path} does not exist; cannot get the git state')


DEFAULT_RELEASES_HEADER = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), '..', 'common', 'ceph_releases.h')
_ENUM_RE = re.compile(r'enum class ceph_release_t[^{]*\{(.*?)\};', re.S)


def release_names(header: str = DEFAULT_RELEASES_HEADER) -> List[str]:
    """Return the release names of ceph_release_t. The index is the release number.

    Keep this in sync with ceph_release_name() in cmake/modules/CephVersion.cmake.
    """
    with open(header) as f:
        m = _ENUM_RE.search(f.read())
    if not m:
        raise VersionError(f'cannot find ceph_release_t in {header}')
    body = re.sub(r'//[^\n]*', '', m.group(1))
    # "unknown" is 0 and "max" is the last entry
    return [n.split('=')[0].strip() for n in body.split(',') if n.strip()]


def release_name(v: Version, header: str = DEFAULT_RELEASES_HEADER) -> str:
    """Return the release name for the major version of v.

    Raise VersionError for release 0 ("unknown") and for a release that is
    not in ceph_release_t. Keep this in sync with ceph_release_name() in
    cmake/modules/CephVersion.cmake.
    """
    if v.major == 0:
        raise VersionError(
            f'release 0 is the "unknown" entry of ceph_release_t in {header}, '
            'not a release')
    names = release_names(header)
    if v.major >= len(names) or names[v.major] == 'max':
        raise VersionError(
            f'release {v.major} is not in ceph_release_t in {header}; '
            'add the new release name')
    return names[v.major]


def release_type(v: Version) -> str:
    """Return "dev", "rc" or "stable".

    Keep this in sync with ceph_release_type() in cmake/modules/CephVersion.cmake.
    """
    if not v.pre:
        return 'stable'
    return 'dev' if is_dev(v) else 'rc'


def nice_version(v: Version, sha: Optional[str], count: Optional[int] = None,
                 tagged: bool = False) -> str:
    """Return the string for "ceph --version".

    count is the number of commits of HEAD ("git rev-list --count HEAD").
    Return "<v>+<count>.g<sha9>", or "<v>+g<sha9>" if count is None.
    Return only "<v>" if HEAD has the release tag or if sha is empty.

    Keep this in sync with ceph_nice_version() in cmake/modules/CephVersion.cmake.
    """
    if tagged or not sha:
        return str(v)
    if count is None:
        return f'{v}+g{sha[:SHA_LEN]}'
    return f'{v}+{count}.g{sha[:SHA_LEN]}'


def build_metadata(sha: Optional[str], count: Optional[int],
                   tagged: bool = False) -> str:
    """Return the package build metadata of a build from git, or ''.

    Return "<count>.g<sha9>", "<count>" or "g<sha9>" from the values that
    are known. Return '' for a tagged build.
    """
    if tagged:
        return ''
    parts = []
    if count is not None:
        parts.append(str(count))
    if sha:
        parts.append(f'g{sha[:SHA_LEN]}')
    return '.'.join(parts)


def package_version(v: Version) -> str:
    """Return the RPM Version and the Debian upstream version.

    RPM and dpkg sort "~" before the empty string, so
    23.0.0~dev < 23.0.0~rc.1 < 23.0.0.
    """
    return v.core + (f'~{v.pre}' if v.pre else '')


def rpm_release(build: str) -> str:
    """Return the RPM Release for the build metadata.

    RPM does not permit "-" in the Release, so replace it with ".".
    """
    return build.replace('-', '.') or '0'


def rpm_fields(v: Version, sha: Optional[str], count: Optional[int],
               tagged: bool = False) -> Tuple[str, str]:
    """Return (Version, Release) for the RPM spec file.

    Build metadata goes into the Release field.
    """
    return package_version(v), rpm_release(build_metadata(sha, count, tagged))


def deb_version(v: Version, build: str, revision: str) -> str:
    """Return the full Debian version with the packaging revision.

    Return "<upstream>-<revision>" without build metadata and
    "<upstream>-<build>.<revision>" with build metadata. A Debian revision
    cannot contain "-", so replace "-" in the build metadata with ".".
    """
    if not _DEB_REVISION_RE.fullmatch(revision):
        raise VersionError(f'invalid Debian revision: {revision!r}')
    if build:
        revision = f'{build.replace("-", ".")}.{revision}'
    return f'{package_version(v)}-{revision}'


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ap.add_argument('kind', choices=['full', 'core', 'nice', 'rpm-version',
                                     'rpm-release', 'deb-upstream',
                                     'deb-version', 'release',
                                     'release-name', 'release-type',
                                     'check-tag'])
    ap.add_argument('--file',
                    help=f'the VERSION file (default: {DEFAULT_VERSION_FILE})')
    ap.add_argument('--releases-header', default=DEFAULT_RELEASES_HEADER,
                    help='ceph_releases.h, for release-name')
    ap.add_argument('--sha')
    ap.add_argument('--count', type=int)
    ap.add_argument('--tagged', action='store_true',
                    help='HEAD has the release tag for this version')
    ap.add_argument('--git', action='store_true',
                    help='read the sha, the commit count and the release tag '
                    'from the git work tree of the VERSION file')
    ap.add_argument('--version', dest='explicit', metavar='VERSION',
                    help='use this "X.Y.Z[-pre][+build]" version, not the '
                    'VERSION file and git. The pre-release part must start '
                    'with a letter (dev, rc.1, stream): a number there is an '
                    'old commit count or a downstream package release, and '
                    'the script rejects it')
    ap.add_argument('--deb-revision',
                    help='the Debian packaging revision, for deb-version')
    ap.add_argument('--require', action='store_true',
                    help='for check-tag: fail if HEAD does not have the '
                    'annotated tag v<VERSION>')
    args = ap.parse_args(argv)
    git_args = args.sha is not None or args.count is not None or args.tagged
    if args.kind == 'check-tag':
        # check-tag always reads git. --git also permits src/.git_version,
        # and check-tag must not accept that file in place of the tags.
        if args.explicit is not None or args.git or git_args:
            ap.error('check-tag excludes --version, --git, --sha, --count '
                     'and --tagged')
    elif args.require:
        ap.error('--require is only for check-tag')
    if args.git and git_args:
        ap.error('--git excludes --sha, --count and --tagged')
    if args.explicit is not None and (args.file is not None or args.git or git_args):
        ap.error('--version excludes --file, --git, --sha, --count and --tagged')
    if args.kind == 'deb-version' and args.deb_revision is None:
        ap.error('deb-version needs --deb-revision')
    if args.kind != 'deb-version' and args.deb_revision is not None:
        ap.error('--deb-revision is only for deb-version')
    try:
        if args.kind == 'check-tag':
            path = args.file if args.file is not None else DEFAULT_VERSION_FILE
            problems = check_tags(read_version(path),
                                  os.path.dirname(os.path.abspath(path)),
                                  args.require)
            for problem in problems:
                print(f'error: {problem}', file=sys.stderr)
            return 1 if problems else 0
        if args.explicit is not None:
            v, build = parse_nice(args.explicit)
            nice = args.explicit.strip()
        else:
            path = args.file if args.file is not None else DEFAULT_VERSION_FILE
            v = read_version(path)
            if args.git:
                nice, build = source_version(v, os.path.dirname(os.path.abspath(path)))
            else:
                build = build_metadata(args.sha, args.count, args.tagged)
                nice = nice_version(v, args.sha, args.count, args.tagged)
        if args.kind == 'full':
            print(v)
        elif args.kind == 'core':
            print(v.core)
        elif args.kind == 'release':
            print(v.major)
        elif args.kind == 'release-type':
            print(release_type(v))
        elif args.kind == 'release-name':
            print(release_name(v, args.releases_header))
        elif args.kind == 'nice':
            print(nice)
        elif args.kind == 'rpm-version':
            print(package_version(v))
        elif args.kind == 'rpm-release':
            print(rpm_release(build))
        elif args.kind == 'deb-upstream':
            print(package_version(v))
        else:
            print(deb_version(v, build, args.deb_revision))
    except (OSError, VersionError) as e:
        print(f'error: {e}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception:
        # Do not give status 1 for a bug: status 1 means "not valid".
        traceback.print_exc()
        sys.exit(3)
