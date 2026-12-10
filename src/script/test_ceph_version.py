import os
import shutil
import subprocess
import sys

import pytest

sys.path.insert(0, os.path.dirname(__file__))
import ceph_version as cv  # noqa: E402

SHA = '0123456789abcdef0123456789abcdef01234567'
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')


@pytest.mark.parametrize('text', [
    '', 'v22.0.0', '22.0', '22.0.0+build', '22.0.0-', '01.0.0', '22.0.0-a..b',
    # the same cases as src/test/cmake/test_ceph_version.cmake
    '22.0.0.1', '22.0.x', '22.00.0', '22.0.00', '22.0.0-a-b', '22.0.0-.a',
    '22.0.0-a.', ' 22.0.0',
    # a number at the start of the pre-release part
    '23.0.0-1', '23.0.0-1.rc', '23.0.0-0rc', '23.0.0-01', '19.3.0-7462',
    '18.2.1-123.el9',
    # only ASCII digits and letters
    '\uff12\uff12.0.0', '22.0.\u0663', '23.0.0-\u00e9', '23.0.0-\uff44ev',
])
def test_parse_invalid(text):
    with pytest.raises(ValueError):
        cv.parse(text)


def test_parse_valid():
    v = cv.parse('23.1.0-rc.2\n')
    assert (v.major, v.minor, v.patch, v.pre) == (23, 1, 0, 'rc.2')
    assert v.core == '23.1.0'
    assert str(v) == '23.1.0-rc.2'


# The first pre-release identifier starts with a letter. A later identifier
# can be a number. The same cases as src/test/cmake/test_ceph_version.cmake.
@pytest.mark.parametrize('pre', ['dev', 'rc.1', 'stream', 'pre.ibm.1', 'rc1',
                                 'r.1.2'])
def test_parse_valid_pre_release(pre):
    v = cv.parse(f'23.0.0-{pre}')
    assert (v.core, v.pre) == ('23.0.0', pre)
    assert cv.parse_nice(f'23.0.0-{pre}') == (v, '')


@pytest.mark.parametrize('text', ['23.0.0-1', '23.0.0-0rc', '19.3.0-7462'])
def test_parse_numeric_pre_release_message(text):
    # The error tells the user that the pre-release part needs a letter.
    with pytest.raises(ValueError, match='must start with a letter'):
        cv.parse(text)


@pytest.mark.parametrize('text', ['22.0.0-a-b', 'v23.0.0-1', '23.0.0-',
                                  # the leading zero is the first error
                                  '023.0.0-1', '23.00.0-1'])
def test_parse_other_invalid_message(text):
    with pytest.raises(ValueError) as e:
        cv.parse(text)
    assert 'invalid version string in VERSION file' in str(e.value)
    assert 'must start with a letter' not in str(e.value)


def test_repo_version_file_is_valid():
    assert cv.read_version(os.path.join(ROOT, 'VERSION')).major >= 22


@pytest.mark.parametrize('ver, count, tagged, expected', [
    # a sha and a commit count: "+<count>.g<sha9>"
    ('22.0.0-dev', 170123, False, '22.0.0-dev+170123.g012345678'),
    ('23.0.0-rc.1', 170123, False, '23.0.0-rc.1+170123.g012345678'),
    ('23.1.0', 170123, False, '23.1.0+170123.g012345678'),
    # a count of zero is a valid count
    ('23.1.0', 0, False, '23.1.0+0.g012345678'),
    # a sha without a commit count: "+g<sha9>"
    ('22.0.0-dev', None, False, '22.0.0-dev+g012345678'),
    ('23.1.0', None, False, '23.1.0+g012345678'),
    # a tagged build has no build metadata
    ('22.0.0-dev', 170123, True, '22.0.0-dev'),
    ('22.0.0-dev', None, True, '22.0.0-dev'),
    ('23.1.0', 170123, True, '23.1.0'),
])
def test_nice_version(ver, count, tagged, expected):
    assert cv.nice_version(cv.parse(ver), SHA, count, tagged) == expected


@pytest.mark.parametrize('sha', [None, ''])
@pytest.mark.parametrize('count', [None, 170123])
def test_nice_version_without_sha(sha, count):
    assert cv.nice_version(cv.parse('22.0.0-dev'), sha, count) == '22.0.0-dev'


def test_nice_version_build_metadata_is_rpm_release():
    # The build metadata of "ceph --version" and the RPM release are the same.
    v = cv.parse('22.0.0-dev')
    release = cv.rpm_fields(v, SHA, 170123)[1]
    assert cv.nice_version(v, SHA, 170123) == f'22.0.0-dev+{release}'


def test_rpm_fields():
    assert cv.rpm_fields(cv.parse('22.0.0-dev'), SHA, 142) == (
        '22.0.0~dev', '142.g012345678')
    assert cv.rpm_fields(cv.parse('23.1.0-rc.1'), SHA, 5, tagged=True) == (
        '23.1.0~rc.1', '0')
    assert cv.rpm_fields(cv.parse('23.1.0'), None, None) == ('23.1.0', '0')


def test_deb_version():
    assert cv.deb_version(cv.parse('22.0.0-dev'), '142.g012345678', '1') == (
        '22.0.0~dev-142.g012345678.1')
    assert cv.deb_version(cv.parse('23.1.0'), '', '1jammy') == '23.1.0-1jammy'


def test_package_version_precedence():
    # The packaged versions must keep the SemVer ordering.
    order = ['23.0.0-dev', '23.0.0-rc.1', '23.0.0-stream', '23.0.0', '23.1.0']
    # "~" sorts before everything else in dpkg and rpm; emulate with a key.

    def key(s):
        core, _, pre = s.partition('~')
        return (tuple(int(x) for x in core.split('.')), 1 if not pre else 0, pre)
    # 'rc.1' < 'stream' by plain string order, same as SemVer.
    versions = [cv.rpm_fields(cv.parse(v), None, None)[0] for v in order]
    assert versions == sorted(versions, key=key)


def test_cli(tmp_path):
    f = tmp_path / 'VERSION'
    f.write_text('23.0.0-rc.1\n')
    out = subprocess.run(
        [sys.executable, os.path.join(os.path.dirname(__file__), 'ceph_version.py'),
         'nice', '--file', str(f), '--sha', SHA, '--count', '170123'],
        capture_output=True, text=True, check=True)
    assert out.stdout.strip() == '23.0.0-rc.1+170123.g012345678'


def test_cli_invalid_file(tmp_path):
    f = tmp_path / 'VERSION'
    f.write_text('bogus\n')
    assert cv.main(['full', '--file', str(f)]) == 1


@pytest.mark.parametrize('kind, args, expected', [
    ('full', [], '22.0.0-dev'),
    ('core', [], '22.0.0'),
    ('nice', ['--sha', SHA, '--count', '170123'], '22.0.0-dev+170123.g012345678'),
    ('nice', ['--sha', SHA], '22.0.0-dev+g012345678'),
    ('nice', ['--sha', SHA, '--count', '170123', '--tagged'], '22.0.0-dev'),
    ('nice', ['--sha', SHA, '--tagged'], '22.0.0-dev'),
    ('nice', ['--count', '170123'], '22.0.0-dev'),
    ('nice', [], '22.0.0-dev'),
    ('rpm-version', ['--sha', SHA, '--count', '142'], '22.0.0~dev'),
    ('rpm-release', ['--sha', SHA, '--count', '142'], '142.g012345678'),
    ('rpm-release', ['--sha', SHA, '--count', '142', '--tagged'], '0'),
    ('rpm-release', [], '0'),
    ('deb-upstream', ['--sha', SHA, '--count', '142'], '22.0.0~dev'),
    ('deb-upstream', [], '22.0.0~dev'),
    ('deb-version', ['--sha', SHA, '--count', '142', '--deb-revision', '1'],
     '22.0.0~dev-142.g012345678.1'),
    ('deb-version', ['--sha', SHA, '--count', '142', '--tagged', '--deb-revision', '1jammy'],
     '22.0.0~dev-1jammy'),
])
def test_cli_kinds(tmp_path, capsys, kind, args, expected):
    f = tmp_path / 'VERSION'
    f.write_text('22.0.0-dev\n')
    assert cv.main([kind, '--file', str(f)] + args) == 0
    assert capsys.readouterr().out == expected + '\n'


@pytest.mark.parametrize('content', [
    '', '\n', '22.0.0-dev+170123.g012345678\n', '22.0.0-dev+g012345678\n',
    'v22.0.0\n', '22.0\n',
])
def test_cli_rejects_invalid_content(tmp_path, capsys, content):
    f = tmp_path / 'VERSION'
    f.write_text(content)
    assert cv.main(['full', '--file', str(f)]) == 1
    captured = capsys.readouterr()
    assert captured.out == ''
    assert 'VERSION' in captured.err


@pytest.mark.parametrize('kind', ['full', 'nice', 'rpm-version', 'deb-upstream'])
def test_cli_rejects_numeric_pre_release(tmp_path, capsys, kind):
    f = tmp_path / 'VERSION'
    f.write_text('23.0.0-1\n')
    rc, out, err = cli(capsys, kind, '--file', str(f))
    assert (rc, out) == (1, '')
    assert "'23.0.0-1'" in err
    assert 'must start with a letter' in err


def test_cli_missing_file(tmp_path, capsys):
    assert cv.main(['full', '--file', str(tmp_path / 'nothing')]) == 1
    assert capsys.readouterr().out == ''


def test_read_version_uses_first_line_only(tmp_path):
    f = tmp_path / 'VERSION'
    f.write_text('23.0.0-rc.1\nignored\n')
    assert str(cv.read_version(str(f))) == '23.0.0-rc.1'


def test_parse_numeric_identifier_with_leading_zero():
    assert cv.parse('23.1.0-rc.01').pre == 'rc.01'


# VERSION files. Keep these cases in sync with
# src/test/cmake/test_ceph_version.cmake, so that CMake and this script
# accept the same files.
VALID_FILES = [
    (b'23.1.0-rc.2\n', '23.1.0-rc.2'),
    (b'23.1.0-rc.2\r\n', '23.1.0-rc.2'),
    (b'23.1.0-rc.2 \t\r\n', '23.1.0-rc.2'),
    (b'23.1.0', '23.1.0'),
    (b'23.1.0\nsecond line\n', '23.1.0'),
    (b'23.1.0\n\n', '23.1.0'),
    # a NUL byte after the first line, as each other byte there
    (b'23.1.0\n\x00\n', '23.1.0'),
    (b'23.1.0\r\n\x00', '23.1.0'),
]
INVALID_FILES = [
    b'', b'\n', b'\n23.1.0\n', b' 23.1.0\n', b'\t23.1.0\n', b'23.1.0\rfoo\n',
    b'23.1.0+build\n', b'v23.1.0\n', b'23.1.\xd9\xa3\n', b'23.0.0-1\n',
    b'23.0.0-1.rc\n', b'23.0.0-0rc\n',
    # a NUL byte in the first line
    b'23.0.0\x00-1\n', b'23.0.0-dev\x00\n', b'\x0023.0.0\n', b'23.0.0-dev\x00',
]


@pytest.mark.parametrize('content, expected', VALID_FILES)
def test_read_version_file(tmp_path, content, expected):
    f = tmp_path / 'VERSION'
    f.write_bytes(content)
    assert str(cv.read_version(str(f))) == expected


@pytest.mark.parametrize('content', INVALID_FILES)
def test_read_version_file_invalid(tmp_path, capsys, content):
    f = tmp_path / 'VERSION'
    f.write_bytes(content)
    with pytest.raises(ValueError):
        cv.read_version(str(f))
    rc, out, err = cli(capsys, 'full', '--file', str(f))
    assert (rc, out) == (1, '')
    assert 'VERSION' in err


@pytest.mark.skipif(shutil.which('cmake') is None, reason='cmake is not installed')
@pytest.mark.parametrize('content', [c for c, _ in VALID_FILES] + INVALID_FILES)
def test_read_version_file_matches_cmake(tmp_path, content):
    # ceph_read_version_file() and ceph_parse_version() in CephVersion.cmake
    # must accept and refuse the same files as this script.
    f = tmp_path / 'VERSION'
    f.write_bytes(content)
    out = subprocess.run(
        ['cmake', f'-DCEPH_SOURCE_DIR={ROOT}', f'-DVERSION_FILE={f}', '-P',
         os.path.join(ROOT, 'src', 'test', 'cmake', 'parse_ceph_version.cmake')],
        capture_output=True, text=True)
    try:
        v = cv.read_version(str(f))
    except ValueError:
        assert out.returncode != 0
    else:
        assert out.returncode == 0
        assert f'core={v.core} pre={"-" + v.pre if v.pre else ""}' in out.stdout


def test_rpm_and_deb_build_ids():
    v = cv.parse('23.1.0')
    # only a count
    assert cv.rpm_fields(v, None, 7) == ('23.1.0', '7')
    assert cv.deb_version(v, cv.build_metadata(None, 7), '1') == '23.1.0-7.1'
    # only a sha
    assert cv.rpm_fields(v, SHA, None) == ('23.1.0', 'g012345678')
    assert cv.deb_version(v, cv.build_metadata(SHA, None), '1') == '23.1.0-g012345678.1'
    # a count of zero is a valid count
    assert cv.rpm_fields(v, SHA, 0) == ('23.1.0', '0.g012345678')


def cli(capsys, *args):
    """Run ceph_version.py in this process. Return (status, stdout, stderr)."""
    try:
        rc = cv.main(list(args))
    except SystemExit as e:
        rc = e.code
    out, err = capsys.readouterr()
    return rc, out, err


# --version: an explicit version in place of the VERSION file and git

@pytest.mark.parametrize('version, kind, extra, expected', [
    ('22.0.0-dev+170123.g0123456ab', 'full', [], '22.0.0-dev'),
    ('22.0.0-dev+170123.g0123456ab', 'core', [], '22.0.0'),
    ('22.0.0-dev+170123.g0123456ab', 'nice', [], '22.0.0-dev+170123.g0123456ab'),
    ('22.0.0-dev+170123.g0123456ab', 'rpm-version', [], '22.0.0~dev'),
    ('22.0.0-dev+170123.g0123456ab', 'rpm-release', [], '170123.g0123456ab'),
    ('22.0.0-dev+170123.g0123456ab', 'deb-upstream', [], '22.0.0~dev'),
    ('22.0.0-dev+170123.g0123456ab', 'deb-version', ['--deb-revision', '1jammy'],
     '22.0.0~dev-170123.g0123456ab.1jammy'),
    ('22.0.0-dev+g0123456ab', 'rpm-release', [], 'g0123456ab'),
    # a pre-release without build metadata
    ('23.1.0-rc.1', 'full', [], '23.1.0-rc.1'),
    ('23.1.0-rc.1', 'nice', [], '23.1.0-rc.1'),
    ('23.1.0-rc.1', 'rpm-version', [], '23.1.0~rc.1'),
    ('23.1.0-rc.1', 'rpm-release', [], '0'),
    ('23.1.0-rc.1', 'deb-upstream', [], '23.1.0~rc.1'),
    ('23.1.0-rc.1', 'deb-version', ['--deb-revision', '1'], '23.1.0~rc.1-1'),
    # a release without build metadata
    ('23.1.0', 'full', [], '23.1.0'),
    ('23.1.0', 'nice', [], '23.1.0'),
    ('23.1.0', 'rpm-version', [], '23.1.0'),
    ('23.1.0', 'rpm-release', [], '0'),
    ('23.1.0', 'deb-upstream', [], '23.1.0'),
    ('23.1.0', 'deb-version', ['--deb-revision', '1jammy'], '23.1.0-1jammy'),
    # a release with build metadata
    ('23.1.0+5.gabcdef012', 'nice', [], '23.1.0+5.gabcdef012'),
    ('23.1.0+5.gabcdef012', 'rpm-version', [], '23.1.0'),
    ('23.1.0+5.gabcdef012', 'rpm-release', [], '5.gabcdef012'),
    ('23.1.0+5.gabcdef012', 'deb-version', ['--deb-revision', '1'],
     '23.1.0-5.gabcdef012.1'),
    # "-" is valid in SemVer build metadata, but not in an RPM release or a
    # Debian revision
    ('23.1.0+build-7.x-y', 'nice', [], '23.1.0+build-7.x-y'),
    ('23.1.0+build-7.x-y', 'rpm-release', [], 'build.7.x.y'),
    ('23.1.0+build-7.x-y', 'deb-version', ['--deb-revision', '1noble'],
     '23.1.0-build.7.x.y.1noble'),
])
def test_cli_explicit_version(capsys, version, kind, extra, expected):
    assert cli(capsys, kind, '--version', version, *extra) == (0, expected + '\n', '')


@pytest.mark.parametrize('version', [
    # an old "git describe" version and downstream versions
    '19.3.0-7462-g565e5c65', '18.2.4-1-g1234567', '18.2.1-dev-1',
    'v22.0.0', '22.0', '22.0.0.1', '01.0.0', '', ' ',
    '22.0.0-', '22.0.0+', '22.0.0-dev+', '22.0.0-a..b', '22.0.0+a..b',
    '22.0.0-dev+170123.g0123456ab+1', '22.0.0~dev', '22.0.0-dev_1',
    # SemVer permits a number at the start of the pre-release part, but an
    # explicit version must start it with a letter. A number there is an old
    # commit count or a downstream package release.
    '18.2.1-123.el9', '19.3.0-7462', '23.0.0-1', '23.0.0-1.dev',
    '23.0.0-0rc', '18.2.1-123.el9+5.gabcdef012',
])
@pytest.mark.parametrize('kind', ['nice', 'rpm-version', 'rpm-release',
                                  'deb-upstream'])
def test_cli_explicit_version_invalid(capsys, version, kind):
    rc, out, err = cli(capsys, kind, '--version', version)
    assert rc == 1
    assert out == ''
    assert 'error' in err


def test_parse_nice():
    assert cv.parse_nice('22.0.0-dev+170123.g0123456ab') == (
        cv.parse('22.0.0-dev'), '170123.g0123456ab')
    assert cv.parse_nice('23.1.0') == (cv.parse('23.1.0'), '')
    assert cv.parse_nice('23.1.0-rc.1') == (cv.parse('23.1.0-rc.1'), '')
    assert cv.parse_nice('23.0.0-stream') == (cv.parse('23.0.0-stream'), '')
    assert cv.parse_nice('23.0.0-rc.1.2') == (cv.parse('23.0.0-rc.1.2'), '')
    with pytest.raises(ValueError):
        cv.parse_nice('19.3.0-7462-g565e5c65')


@pytest.mark.parametrize('text', ['18.2.1-123.el9', '19.3.0-7462', '23.0.0-1'])
def test_parse_nice_rejects_numeric_pre_release(text):
    with pytest.raises(ValueError):
        cv.parse_nice(text)
    # The VERSION file has the same rule.
    with pytest.raises(ValueError):
        cv.parse(text)


@pytest.mark.parametrize('args', [
    ['--version', '23.1.0', '--file', 'VERSION'],
    ['--version', '23.1.0', '--git'],
    ['--version', '23.1.0', '--sha', SHA],
    ['--version', '23.1.0', '--count', '1'],
    ['--version', '23.1.0', '--tagged'],
    ['--git', '--sha', SHA],
    ['--git', '--count', '1'],
    ['--git', '--tagged'],
])
def test_cli_excluded_options(capsys, args):
    rc, out, err = cli(capsys, 'nice', *args)
    assert rc not in (0, None)
    assert out == ''
    assert 'exclude' in err


def test_cli_deb_version_needs_revision(capsys):
    rc, out, err = cli(capsys, 'deb-version', '--version', '23.1.0')
    assert rc not in (0, None)
    assert out == ''
    assert '--deb-revision' in err


@pytest.mark.parametrize('kind', ['nice', 'rpm-release', 'deb-upstream'])
def test_cli_deb_revision_only_for_deb_version(capsys, kind):
    rc, out, err = cli(capsys, kind, '--version', '23.1.0', '--deb-revision', '1')
    assert rc not in (0, None)
    assert out == ''
    assert '--deb-revision' in err


@pytest.mark.parametrize('revision', ['', '1-2', '1 jammy', '1_jammy'])
def test_cli_deb_version_invalid_revision(capsys, revision):
    rc, out, err = cli(capsys, 'deb-version', '--version', '23.1.0',
                       '--deb-revision', revision)
    assert rc == 1
    assert out == ''
    assert 'revision' in err


# --git: the sha, the commit count and the release tag from git

def git(cwd, *args):
    return subprocess.run(['git', *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


@pytest.fixture
def git_env(monkeypatch):
    """Use git without the configuration of the user, for example tag.gpgSign."""
    if shutil.which('git') is None:
        pytest.skip('git is not installed')
    monkeypatch.setenv('GIT_CONFIG_GLOBAL', os.devnull)
    monkeypatch.setenv('GIT_CONFIG_NOSYSTEM', '1')
    for name in ('AUTHOR', 'COMMITTER'):
        monkeypatch.setenv(f'GIT_{name}_NAME', 'Test')
        monkeypatch.setenv(f'GIT_{name}_EMAIL', 'test@example.com')


@pytest.fixture
def repo(tmp_path, monkeypatch, git_env):
    """A git repository with a VERSION file and two commits."""
    monkeypatch.setenv('GIT_CEILING_DIRECTORIES', str(tmp_path))
    d = tmp_path / 'repo'
    d.mkdir()
    git(d, 'init', '-q')
    (d / 'VERSION').write_text('23.1.0-rc.1\n')
    git(d, 'add', 'VERSION')
    git(d, 'commit', '-q', '-m', 'one')
    (d / 'other').write_text('x\n')
    git(d, 'add', 'other')
    git(d, 'commit', '-q', '-m', 'two')
    return d


def git_kinds(capsys, version_file):
    result = {}
    for kind in ('full', 'nice', 'rpm-version', 'rpm-release', 'deb-upstream'):
        rc, out, err = cli(capsys, kind, '--file', str(version_file), '--git')
        assert (rc, err) == (0, '')
        result[kind] = out.strip()
    rc, out, err = cli(capsys, 'deb-version', '--file', str(version_file), '--git',
                       '--deb-revision', '1')
    assert (rc, err) == (0, '')
    result['deb-version'] = out.strip()
    return result


def test_cli_git_untagged(capsys, repo):
    sha9 = git(repo, 'rev-parse', 'HEAD')[:9]
    assert git_kinds(capsys, repo / 'VERSION') == {
        'full': '23.1.0-rc.1',
        'nice': f'23.1.0-rc.1+2.g{sha9}',
        'rpm-version': '23.1.0~rc.1',
        'rpm-release': f'2.g{sha9}',
        'deb-upstream': '23.1.0~rc.1',
        'deb-version': f'23.1.0~rc.1-2.g{sha9}.1',
    }


def test_cli_git_annotated_tag(capsys, repo):
    git(repo, 'tag', '-a', '-m', 'release', 'v23.1.0-rc.1')
    assert git_kinds(capsys, repo / 'VERSION') == {
        'full': '23.1.0-rc.1',
        'nice': '23.1.0-rc.1',
        'rpm-version': '23.1.0~rc.1',
        'rpm-release': '0',
        'deb-upstream': '23.1.0~rc.1',
        'deb-version': '23.1.0~rc.1-1',
    }


@pytest.mark.parametrize('tag_args', [
    # a lightweight tag is not a release tag
    ['v23.1.0-rc.1'],
    # an annotated tag of a different version
    ['-a', '-m', 'release', 'v23.1.0'],
    ['-a', '-m', 'release', 'v23.1.0-rc.10'],
    # an annotated tag of an earlier commit
    ['-a', '-m', 'release', 'v23.1.0-rc.1', 'HEAD~1'],
])
def test_cli_git_not_tagged(capsys, repo, tag_args):
    git(repo, 'tag', *tag_args)
    sha9 = git(repo, 'rev-parse', 'HEAD')[:9]
    result = git_kinds(capsys, repo / 'VERSION')
    assert result['nice'] == f'23.1.0-rc.1+2.g{sha9}'
    assert result['rpm-release'] == f'2.g{sha9}'


# A development version gets no release tag, so its build keeps the build
# metadata. The same cases as the release tag cases of
# src/test/cmake/test_ceph_version.cmake.
@pytest.mark.parametrize('version, tagged', [
    ('23.1.0', True), ('23.2.0-rc.1', True),
    # release type "rc", not "dev"
    ('24.0.0-devel', True),
    ('24.0.0-dev', False), ('24.0.0-dev.2', False),
])
def test_cli_git_release_tag_of_dev_version(capsys, repo, version, tagged):
    (repo / 'VERSION').write_text(version + '\n')
    git(repo, 'commit', '-q', '-a', '-m', f'version {version}')
    git(repo, 'tag', '-a', '-m', 'x', f'v{version}')
    sha9 = git(repo, 'rev-parse', 'HEAD')[:9]
    assert cv.git_state(cv.parse(version), str(repo))[2] is tagged
    result = git_kinds(capsys, repo / 'VERSION')
    if tagged:
        assert (result['nice'], result['rpm-release']) == (version, '0')
    else:
        assert result['nice'] == f'{version}+3.g{sha9}'
        assert result['rpm-release'] == f'3.g{sha9}'
        assert result['deb-version'].endswith(f'-3.g{sha9}.1')


@pytest.mark.parametrize('version, dev', [
    ('24.0.0-dev', True), ('24.0.0-dev.2', True), ('24.0.0-dev.rc', True),
    ('24.0.0-devel', False), ('24.0.0-rc.1', False), ('24.0.0', False),
    ('24.0.0-rc.dev', False),
])
def test_is_dev(version, dev):
    assert cv.is_dev(cv.parse(version)) is dev


def test_cli_git_uses_directory_of_version_file(capsys, repo, tmp_path, monkeypatch):
    # The current directory is in a different repository.
    other = tmp_path / 'other'
    other.mkdir()
    git(other, 'init', '-q')
    (other / 'f').write_text('f\n')
    git(other, 'add', 'f')
    git(other, 'commit', '-q', '-m', 'other')
    monkeypatch.chdir(other)
    sha9 = git(repo, 'rev-parse', 'HEAD')[:9]
    assert git_kinds(capsys, repo / 'VERSION')['nice'] == f'23.1.0-rc.1+2.g{sha9}'


def test_cli_git_count_is_commit_count(capsys, repo):
    for i in range(3):
        git(repo, 'commit', '-q', '--allow-empty', '-m', f'more {i}')
    count = git(repo, 'rev-list', '--count', 'HEAD')
    assert count == '5'
    sha9 = git(repo, 'rev-parse', 'HEAD')[:9]
    assert git_kinds(capsys, repo / 'VERSION')['rpm-release'] == f'5.g{sha9}'


GIT_KINDS = ('full', 'nice', 'rpm-version', 'rpm-release', 'deb-upstream')


def git_fails(capsys, version_file):
    """Check that --git fails with status 1 and prints nothing on stdout."""
    for kind in GIT_KINDS:
        rc, out, err = cli(capsys, kind, '--file', str(version_file), '--git')
        assert (rc, out) == (1, '')
        assert err.startswith('error: ')


def test_cli_git_not_a_repository(capsys, tmp_path, monkeypatch, git_env):
    # Without git and without src/.git_version, the script cannot know if
    # HEAD has the release tag. It must not print the bare VERSION.
    monkeypatch.setenv('GIT_CEILING_DIRECTORIES', str(tmp_path))
    d = tmp_path / 'plain'
    d.mkdir()
    (d / 'VERSION').write_text('23.1.0-rc.1\n')
    git_fails(capsys, d / 'VERSION')
    rc, out, _ = cli(capsys, 'deb-version', '--file', str(d / 'VERSION'), '--git',
                     '--deb-revision', '1')
    assert (rc, out) == (1, '')


def test_cli_git_not_a_repository_subprocess(tmp_path, monkeypatch, git_env):
    # The same through the command line, as make-dist runs the script.
    monkeypatch.setenv('GIT_CEILING_DIRECTORIES', str(tmp_path))
    (tmp_path / 'VERSION').write_text('23.1.0\n')
    out = subprocess.run(
        [sys.executable, os.path.join(os.path.dirname(__file__), 'ceph_version.py'),
         'rpm-release', '--git', '--file', str(tmp_path / 'VERSION')],
        capture_output=True, text=True)
    assert (out.returncode, out.stdout) == (1, '')
    assert 'error' in out.stderr


def test_cli_git_repository_without_commits(capsys, tmp_path, git_env):
    d = tmp_path / 'empty'
    d.mkdir()
    git(d, 'init', '-q')
    (d / 'VERSION').write_text('23.1.0\n')
    git_fails(capsys, d / 'VERSION')


def test_cli_git_nested_in_unrelated_repository(capsys, repo):
    # A VERSION file in a subdirectory of a different repository, for
    # example an unpacked tarball inside some checkout. The script must not
    # use the sha and the count of that repository.
    d = repo / 'vendor' / 'ceph'
    d.mkdir(parents=True)
    (d / 'VERSION').write_text('24.0.0-dev\n')
    git_fails(capsys, d / 'VERSION')


def test_cli_git_nested_tarball_uses_git_version_file(capsys, repo):
    d = repo / 'vendor' / 'ceph'
    (d / 'src').mkdir(parents=True)
    (d / 'VERSION').write_text('24.0.0-dev\n')
    (d / 'src' / '.git_version').write_text(
        f'{SHA}\n24.0.0-dev+170123.g012345678\n')
    assert git_kinds(capsys, d / 'VERSION') == {
        'full': '24.0.0-dev',
        'nice': '24.0.0-dev+170123.g012345678',
        'rpm-version': '24.0.0~dev',
        'rpm-release': '170123.g012345678',
        'deb-upstream': '24.0.0~dev',
        'deb-version': '24.0.0~dev-170123.g012345678.1',
    }


def tarball(tmp_path, monkeypatch, version, git_version):
    """A source tree of a make-dist tarball: VERSION and src/.git_version."""
    monkeypatch.setenv('GIT_CEILING_DIRECTORIES', str(tmp_path))
    d = tmp_path / 'ceph-tarball'
    (d / 'src').mkdir(parents=True)
    (d / 'VERSION').write_text(version + '\n')
    if git_version is not None:
        (d / 'src' / '.git_version').write_text(git_version)
    return d / 'VERSION'


@pytest.mark.parametrize('version, git_version, expected', [
    ('23.1.0-rc.1', f'{SHA}\n23.1.0-rc.1+170123.g012345678\n', {
        'full': '23.1.0-rc.1',
        'nice': '23.1.0-rc.1+170123.g012345678',
        'rpm-version': '23.1.0~rc.1',
        'rpm-release': '170123.g012345678',
        'deb-upstream': '23.1.0~rc.1',
        'deb-version': '23.1.0~rc.1-170123.g012345678.1',
    }),
    # a tarball of the release tag
    ('23.1.0', f'{SHA}\n23.1.0\n', {
        'full': '23.1.0',
        'nice': '23.1.0',
        'rpm-version': '23.1.0',
        'rpm-release': '0',
        'deb-upstream': '23.1.0',
        'deb-version': '23.1.0-1',
    }),
    # a build without a commit count
    ('23.1.0', f'{SHA}\n23.1.0+g012345678\n', {
        'full': '23.1.0',
        'nice': '23.1.0+g012345678',
        'rpm-version': '23.1.0',
        'rpm-release': 'g012345678',
        'deb-upstream': '23.1.0',
        'deb-version': '23.1.0-g012345678.1',
    }),
])
def test_cli_git_tarball(capsys, tmp_path, monkeypatch, git_env, version, git_version,
                         expected):
    assert git_kinds(capsys, tarball(tmp_path, monkeypatch, version, git_version)) == expected


@pytest.mark.parametrize('version, git_version', [
    # the version of .git_version must agree with VERSION
    ('23.1.0-rc.1', f'{SHA}\n23.1.0-rc.2+170123.g012345678\n'),
    ('23.1.0-rc.1', f'{SHA}\n23.1.0+170123.g012345678\n'),
    ('23.1.0', f'{SHA}\n23.1.1\n'),
    # an old "git describe" version or a downstream version
    ('19.3.0', f'{SHA}\n19.3.0-7462-g565e5c65\n'),
    ('18.2.1', f'{SHA}\n18.2.1-123.el9\n'),
    # bad build metadata, no second line, an empty file
    ('23.1.0', f'{SHA}\n23.1.0+a..b\n'),
    ('23.1.0', f'{SHA}\n23.1.0+\n'),
    ('23.1.0', f'{SHA}\n'),
    ('23.1.0', ''),
])
def test_cli_git_tarball_invalid(capsys, tmp_path, monkeypatch, git_env, version,
                                 git_version):
    git_fails(capsys, tarball(tmp_path, monkeypatch, version, git_version))


def test_cli_git_prefers_git_to_git_version_file(capsys, repo):
    # In a git work tree, git decides. A stale src/.git_version is ignored.
    (repo / 'src').mkdir()
    (repo / 'src' / '.git_version').write_text(f'{SHA}\n23.1.0-rc.1\n')
    sha9 = git(repo, 'rev-parse', 'HEAD')[:9]
    assert git_kinds(capsys, repo / 'VERSION')['nice'] == f'23.1.0-rc.1+2.g{sha9}'


def test_cli_git_worktree(capsys, repo, tmp_path):
    # A git worktree is a work tree with its own top directory.
    wt = tmp_path / 'wt'
    git(repo, 'worktree', 'add', '-q', '-b', 'side', str(wt))
    git(wt, 'commit', '-q', '--allow-empty', '-m', 'three')
    sha9 = git(wt, 'rev-parse', 'HEAD')[:9]
    result = git_kinds(capsys, wt / 'VERSION')
    assert result['nice'] == f'23.1.0-rc.1+3.g{sha9}'
    assert result['rpm-release'] == f'3.g{sha9}'


def test_cli_git_worktree_tagged(capsys, repo, tmp_path):
    git(repo, 'tag', '-a', '-m', 'release', 'v23.1.0-rc.1')
    wt = tmp_path / 'wt'
    git(repo, 'worktree', 'add', '-q', '--detach', str(wt), 'v23.1.0-rc.1')
    assert git_kinds(capsys, wt / 'VERSION')['nice'] == '23.1.0-rc.1'


def test_cli_git_non_utf8_directory(capsys, tmp_path, monkeypatch, git_env):
    # The name of the work tree has the byte 0xe9, which is not UTF-8.
    monkeypatch.setenv('GIT_CEILING_DIRECTORIES', str(tmp_path))
    d = tmp_path / os.fsdecode(b'caf\xe9')
    try:
        d.mkdir()
    except (OSError, UnicodeError):
        pytest.skip('the file system refuses a name that is not UTF-8')
    git(d, 'init', '-q')
    (d / 'VERSION').write_text('23.1.0-rc.1\n')
    git(d, 'add', 'VERSION')
    git(d, 'commit', '-q', '-m', 'one')
    sha9 = git(d, 'rev-parse', 'HEAD')[:9]
    result = git_kinds(capsys, d / 'VERSION')
    assert result['nice'] == f'23.1.0-rc.1+1.g{sha9}'
    assert result['rpm-release'] == f'1.g{sha9}'


def test_cli_git_shallow_clone(capsys, repo, tmp_path):
    # In a shallow clone, "git rev-list --count" counts only the fetched
    # commits. The count is unknown, so the build metadata is only g<sha>.
    clone = tmp_path / 'shallow'
    git(tmp_path, 'clone', '-q', '--depth', '1', f'file://{repo}', str(clone))
    assert git(clone, 'rev-parse', '--is-shallow-repository') == 'true'
    assert git(clone, 'rev-list', '--count', 'HEAD') == '1'
    sha9 = git(clone, 'rev-parse', 'HEAD')[:9]
    result = git_kinds(capsys, clone / 'VERSION')
    assert result['nice'] == f'23.1.0-rc.1+g{sha9}'
    assert result['rpm-release'] == f'g{sha9}'
    assert result['deb-version'] == f'23.1.0~rc.1-g{sha9}.1'


def test_cli_git_full_clone_has_count(capsys, repo, tmp_path):
    clone = tmp_path / 'full'
    git(tmp_path, 'clone', '-q', f'file://{repo}', str(clone))
    sha9 = git(clone, 'rev-parse', 'HEAD')[:9]
    assert git_kinds(capsys, clone / 'VERSION')['nice'] == f'23.1.0-rc.1+2.g{sha9}'


def test_cli_unexpected_error_is_not_status_1(tmp_path, repo):
    # Status 1 means "not valid". A bug must give a different status, so
    # that make-dist does not take it for an argument of the old scheme.
    site = tmp_path / 'site'
    site.mkdir()
    (site / 'sitecustomize.py').write_text(
        'import subprocess\n'
        'def run(*args, **kwargs):\n'
        '    raise RuntimeError("unexpected")\n'
        'subprocess.run = run\n')
    env = dict(os.environ, PYTHONPATH=str(site))
    out = subprocess.run(
        [sys.executable, os.path.join(os.path.dirname(__file__), 'ceph_version.py'),
         'nice', '--git', '--file', str(repo / 'VERSION')],
        capture_output=True, text=True, env=env)
    assert out.returncode not in (0, 1, 2)
    assert out.stdout == ''
    assert 'RuntimeError' in out.stderr


def test_cli_git_matches_explicit_version(capsys, repo):
    # make-debs.sh gives the "nice" version of --git to --version. Both
    # paths must give the same package versions.
    result = git_kinds(capsys, repo / 'VERSION')
    for kind in ('full', 'nice', 'rpm-version', 'rpm-release', 'deb-upstream'):
        assert cli(capsys, kind, '--version', result['nice'])[1] == result[kind] + '\n'
    assert deb_of(capsys, result['nice']) == result['deb-version']


# check-tag: the version tags on HEAD must agree with VERSION

def set_version(repo, version):
    """Commit a new VERSION file. Return the sha of the new HEAD."""
    (repo / 'VERSION').write_text(version + '\n')
    git(repo, 'commit', '-q', '-a', '-m', f'version {version}')
    return git(repo, 'rev-parse', 'HEAD')


def check_tag(capsys, version_file, *args):
    """Run check-tag. Return (status, stdout, the lines of stderr)."""
    rc, out, err = cli(capsys, 'check-tag', '--file', str(version_file), *args)
    return rc, out, err.splitlines()


@pytest.fixture
def release_repo(repo):
    """The repository of the fixture repo with VERSION 23.1.0 at HEAD."""
    set_version(repo, '23.1.0')
    return repo


@pytest.mark.parametrize('require', [[], ['--require']])
def test_check_tag_annotated_release_tag(capsys, release_repo, require):
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0')
    assert check_tag(capsys, release_repo / 'VERSION', *require) == (0, '', [])


def test_check_tag_no_tag(capsys, release_repo):
    # Without --require, a commit without a version tag is correct.
    assert check_tag(capsys, release_repo / 'VERSION') == (0, '', [])


def test_check_tag_no_tag_require(capsys, release_repo):
    rc, out, err = check_tag(capsys, release_repo / 'VERSION', '--require')
    assert (rc, out) == (1, '')
    assert len(err) == 1
    assert err[0].startswith('error: ')
    assert 'v23.1.0' in err[0]


@pytest.mark.parametrize('require', [[], ['--require']])
def test_check_tag_lightweight_release_tag(capsys, release_repo, require):
    git(release_repo, 'tag', 'v23.1.0')
    rc, out, err = check_tag(capsys, release_repo / 'VERSION', *require)
    assert (rc, out) == (1, '')
    assert all(line.startswith('error: ') for line in err)
    assert 'v23.1.0' in err[0]
    assert 'lightweight' in err[0]
    # With --require, the missing annotated tag is a second problem.
    assert len(err) == (2 if require else 1)


@pytest.mark.parametrize('tag_args', [
    ['-a', '-m', 'release', 'v23.0.0'],
    ['v23.0.0'],
])
@pytest.mark.parametrize('require', [[], ['--require']])
def test_check_tag_other_version_tag(capsys, release_repo, tag_args, require):
    git(release_repo, 'tag', *tag_args)
    rc, out, err = check_tag(capsys, release_repo / 'VERSION', *require)
    assert (rc, out) == (1, '')
    assert err[0].startswith('error: ')
    assert 'v23.0.0' in err[0]
    assert '23.1.0' in err[0]
    assert len(err) == (2 if require else 1)


@pytest.mark.parametrize('require', [[], ['--require']])
def test_check_tag_other_version_tag_with_release_tag(capsys, release_repo,
                                                      require):
    # The correct tag does not hide a wrong version tag on the same commit.
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0')
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.0.0')
    rc, out, err = check_tag(capsys, release_repo / 'VERSION', *require)
    assert (rc, out) == (1, '')
    assert len(err) == 1
    assert 'v23.0.0' in err[0]
    assert '23.1.0' in err[0]


def test_check_tag_reports_all_problems(capsys, release_repo):
    git(release_repo, 'tag', 'v23.1.0')
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.0.0')
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0-rc.1')
    rc, out, err = check_tag(capsys, release_repo / 'VERSION', '--require')
    assert (rc, out) == (1, '')
    assert all(line.startswith('error: ') for line in err)
    assert len(err) == 4
    text = '\n'.join(err)
    assert 'v23.0.0' in text
    assert 'v23.1.0-rc.1' in text
    assert 'lightweight' in text


NOT_VERSION_TAGS = [
    'wip-foo', 'v1-experiment', 'v23.1', 'v23.1.0.1', 'v023.1.0', '23.1.0',
    'V23.1.0', 'vv23.1.0', 'v23.1.0-', 'v23.0.0+build', 'v23.0.0-a_b',
    'release-v23.0.0',
    # a number at the start of the pre-release part
    'v23.1.0-1', 'v23.1.0-0rc',
]


@pytest.mark.parametrize('tag', NOT_VERSION_TAGS)
@pytest.mark.parametrize('annotated', [False, True])
def test_check_tag_ignores_other_tags(capsys, release_repo, tag, annotated):
    git(release_repo, 'tag', *(['-a', '-m', 'x'] if annotated else []), tag)
    assert check_tag(capsys, release_repo / 'VERSION') == (0, '', [])
    rc, out, err = check_tag(capsys, release_repo / 'VERSION', '--require')
    # The only problem is the missing release tag.
    assert (rc, out, len(err)) == (1, '', 1)
    assert 'v23.1.0' in err[0]
    assert 'lightweight' not in err[0]


def test_check_tag_ignores_other_tags_with_release_tag(capsys, release_repo):
    for tag in NOT_VERSION_TAGS:
        git(release_repo, 'tag', tag)
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0')
    result = check_tag(capsys, release_repo / 'VERSION', '--require')
    assert result == (0, '', [])


# A tag name with the byte 0xe9, which is not UTF-8. It is not a version tag.
NON_UTF8_TAG = 'v23.1-' + os.fsdecode(b'caf\xe9')


def test_check_tag_ignores_non_utf8_tag(capsys, release_repo):
    git(release_repo, 'tag', '-a', '-m', 'x', NON_UTF8_TAG)
    assert check_tag(capsys, release_repo / 'VERSION') == (0, '', [])
    rc, out, err = check_tag(capsys, release_repo / 'VERSION', '--require')
    # The only problem is the missing release tag.
    assert (rc, out, len(err)) == (1, '', 1)
    assert 'v23.1.0' in err[0]


def test_check_tag_ignores_non_utf8_tag_with_release_tag(capsys, release_repo):
    git(release_repo, 'tag', '-a', '-m', 'x', NON_UTF8_TAG)
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0')
    result = check_tag(capsys, release_repo / 'VERSION', '--require')
    assert result == (0, '', [])


def test_check_tag_ignores_tags_of_other_commits(capsys, release_repo):
    # The fixture repo has VERSION 23.1.0-rc.1 at HEAD~1.
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0-rc.1', 'HEAD~1')
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.0.0', 'HEAD~1')
    assert check_tag(capsys, release_repo / 'VERSION') == (0, '', [])


def test_check_tag_release_tag_on_other_commit(capsys, release_repo):
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0', 'HEAD~1')
    rc, out, err = check_tag(capsys, release_repo / 'VERSION', '--require')
    assert (rc, out, len(err)) == (1, '', 1)
    assert 'v23.1.0' in err[0]


@pytest.mark.parametrize('version', ['23.0.0-rc.1', '23.0.0-stream',
                                     # release type "rc", not "dev"
                                     '23.0.0-devel'])
def test_check_tag_pre_release(capsys, repo, version):
    set_version(repo, version)
    git(repo, 'tag', '-a', '-m', 'release', f'v{version}')
    assert check_tag(capsys, repo / 'VERSION', '--require') == (0, '', [])


DEV_VERSIONS = ['24.0.0-dev', '23.2.0-dev', '23.1.1-dev', '24.0.0-dev.2']


@pytest.mark.parametrize('version', DEV_VERSIONS)
@pytest.mark.parametrize('annotated', [False, True])
@pytest.mark.parametrize('require', [[], ['--require']])
def test_check_tag_dev_version_tag(capsys, repo, version, annotated, require):
    # A development version gets no tag, also not an annotated tag.
    set_version(repo, version)
    git(repo, 'tag', *(['-a', '-m', 'x'] if annotated else []), f'v{version}')
    rc, out, err = check_tag(capsys, repo / 'VERSION', *require)
    assert (rc, out) == (1, '')
    assert all(line.startswith('error: ') for line in err)
    assert f'v{version}' in err[0]
    assert 'development version' in err[0]
    assert 'lightweight' not in err[0]
    # With --require, the development version is a second problem.
    assert len(err) == (2 if require else 1)
    if require:
        assert 'development version' in err[1]


@pytest.mark.parametrize('version', DEV_VERSIONS)
def test_check_tag_dev_version_without_tag(capsys, repo, version):
    set_version(repo, version)
    assert check_tag(capsys, repo / 'VERSION') == (0, '', [])
    # A release job must not build a development version.
    rc, out, err = check_tag(capsys, repo / 'VERSION', '--require')
    assert (rc, out, len(err)) == (1, '', 1)
    assert err[0].startswith('error: ')
    assert f'VERSION {version} is a development version' in err[0]


def test_check_tag_dev_version_subprocess(repo):
    set_version(repo, '24.0.0-dev')
    git(repo, 'tag', '-a', '-m', 'x', 'v24.0.0-dev')
    out = run_script('check-tag', '--file', str(repo / 'VERSION'))
    assert (out.returncode, out.stdout) == (1, '')
    assert 'v24.0.0-dev' in out.stderr
    assert 'development version' in out.stderr


@pytest.mark.parametrize('version, tag', [
    ('24.0.0-dev', 'v24.0.0'),
    ('24.0.0', 'v24.0.0-dev'),
    ('23.0.0-rc.2', 'v23.0.0-rc.1'),
    # the same precedence in SemVer, but not the string of VERSION
    ('23.0.0-rc.1', 'v23.0.0-rc.01'),
])
def test_check_tag_pre_release_mismatch(capsys, repo, version, tag):
    set_version(repo, version)
    git(repo, 'tag', '-a', '-m', 'release', tag)
    rc, out, err = check_tag(capsys, repo / 'VERSION')
    assert (rc, out, len(err)) == (1, '', 1)
    assert tag in err[0]
    assert version in err[0]


def test_check_tag_worktree(capsys, release_repo, tmp_path):
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0')
    wt = tmp_path / 'wt'
    git(release_repo, 'worktree', 'add', '-q', '--detach', str(wt), 'v23.1.0')
    assert check_tag(capsys, wt / 'VERSION', '--require') == (0, '', [])


@pytest.mark.parametrize('require', [[], ['--require']])
def test_check_tag_not_a_repository(capsys, release_repo, tmp_path, require):
    # A copy of VERSION in a plain directory has no git state, also
    # without --require. A src/.git_version file does not replace git.
    d = tmp_path / 'plain'
    (d / 'src').mkdir(parents=True)
    shutil.copy(release_repo / 'VERSION', d / 'VERSION')
    (d / 'src' / '.git_version').write_text(f'{SHA}\n23.1.0\n')
    rc, out, err = check_tag(capsys, d / 'VERSION', *require)
    assert (rc, out, len(err)) == (1, '', 1)
    assert err[0].startswith('error: ')


@pytest.mark.parametrize('require', [[], ['--require']])
def test_check_tag_nested_in_unrelated_repository(capsys, release_repo,
                                                  require):
    # The tags of the enclosing repository are not the tags of this VERSION.
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0')
    d = release_repo / 'vendor' / 'ceph'
    d.mkdir(parents=True)
    (d / 'VERSION').write_text('23.1.0\n')
    rc, out, err = check_tag(capsys, d / 'VERSION', *require)
    assert (rc, out, len(err)) == (1, '', 1)


def test_check_tag_repository_without_commits(capsys, tmp_path, git_env):
    d = tmp_path / 'empty'
    d.mkdir()
    git(d, 'init', '-q')
    (d / 'VERSION').write_text('23.1.0\n')
    rc, out, err = check_tag(capsys, d / 'VERSION')
    assert (rc, out, len(err)) == (1, '', 1)


@pytest.mark.parametrize('content', ['bogus\n', 'v23.1.0\n'])
def test_check_tag_invalid_version_file(capsys, release_repo, content):
    (release_repo / 'VERSION').write_text(content)
    git(release_repo, 'commit', '-q', '-a', '-m', 'bad')
    rc, out, err = check_tag(capsys, release_repo / 'VERSION')
    assert (rc, out) == (1, '')
    assert 'VERSION' in err[0]


@pytest.mark.parametrize('args', [
    ['--version', '23.1.0'],
    ['--git'],
    ['--sha', SHA],
    ['--count', '1'],
    ['--tagged'],
    ['--require', '--version', '23.1.0'],
])
def test_check_tag_usage_errors(capsys, release_repo, args):
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0')
    rc, out, err = cli(capsys, 'check-tag', *args)
    assert (rc, out) == (2, '')
    assert 'check-tag' in err
    version_file = str(release_repo / 'VERSION')
    rc, out, err = cli(capsys, 'check-tag', '--file', version_file, *args)
    assert (rc, out) == (2, '')


@pytest.mark.parametrize('kind', ['full', 'nice', 'rpm-release'])
def test_require_only_for_check_tag(capsys, release_repo, kind):
    rc, out, err = cli(capsys, kind, '--file', str(release_repo / 'VERSION'),
                       '--require')
    assert (rc, out) == (2, '')
    assert '--require' in err


def run_script(*args, env=None):
    script = os.path.join(os.path.dirname(__file__), 'ceph_version.py')
    return subprocess.run([sys.executable, script, *args],
                          capture_output=True, text=True, env=env)


def test_check_tag_subprocess(release_repo):
    # The exit status through the command line, as a release job runs it.
    version_file = str(release_repo / 'VERSION')
    out = run_script('check-tag', '--require', '--file', version_file)
    assert (out.returncode, out.stdout) == (1, '')
    assert 'v23.1.0' in out.stderr
    git(release_repo, 'tag', '-a', '-m', 'release', 'v23.1.0')
    out = run_script('check-tag', '--require', '--file', version_file)
    assert (out.returncode, out.stdout, out.stderr) == (0, '', '')
    out = run_script('check-tag', '--git', '--file', version_file)
    assert (out.returncode, out.stdout) == (2, '')


def test_check_tag_unexpected_error_is_status_3(tmp_path, release_repo):
    # A bug must not give status 1 ("the tags are not correct") or 0.
    site = tmp_path / 'site'
    site.mkdir()
    (site / 'sitecustomize.py').write_text(
        'import subprocess\n'
        'def run(*args, **kwargs):\n'
        '    raise RuntimeError("unexpected")\n'
        'subprocess.run = run\n')
    out = run_script('check-tag', '--file', str(release_repo / 'VERSION'),
                     env=dict(os.environ, PYTHONPATH=str(site)))
    assert (out.returncode, out.stdout) == (3, '')
    assert 'RuntimeError' in out.stderr


# Package version ordering. The ticket gives this order of package versions.
TICKET_ORDER = [
    ('23.0.0-dev', '23.0.0~dev'),
    ('23.0.0-rc.1', '23.0.0~rc.1'),
    ('23.0.0-stream', '23.0.0~stream'),
    ('23.0.1-dev', '23.0.1~dev'),
    ('23.0.1-rc.1', '23.0.1~rc.1'),
    ('23.0.1-stream', '23.0.1~stream'),
    ('23.1.0-dev', '23.1.0~dev'),
    ('23.1.0-rc.1', '23.1.0~rc.1'),
    ('23.1.0', '23.1.0'),
    ('23.1.1-dev', '23.1.1~dev'),
    ('23.1.1', '23.1.1'),
    ('23.1.2', '23.1.2'),
    ('23.2.0-dev', '23.2.0~dev'),
    ('23.2.0-rc.1', '23.2.0~rc.1'),
    ('23.2.0', '23.2.0'),
    ('24.0.0-dev', '24.0.0~dev'),
]
ADJACENT = list(zip(TICKET_ORDER, TICKET_ORDER[1:]))


@pytest.mark.parametrize('semver, package', TICKET_ORDER)
def test_package_version_of_ticket_order(capsys, semver, package):
    assert cli(capsys, 'rpm-version', '--version', semver)[1] == package + '\n'
    assert cli(capsys, 'deb-upstream', '--version', semver)[1] == package + '\n'


def rpm_cmp(a, b):
    """Compare two (version, release) tuples with RPM."""
    rpm = pytest.importorskip('rpm')
    return rpm.labelCompare(('0', a[0], a[1]), ('0', b[0], b[1]))


def deb_lt(a, b):
    """Return True if Debian version a sorts before Debian version b."""
    debian_support = pytest.importorskip('debian.debian_support')
    return debian_support.Version(a) < debian_support.Version(b)


def rpm_of(capsys, version):
    return (cli(capsys, 'rpm-version', '--version', version)[1].strip(),
            cli(capsys, 'rpm-release', '--version', version)[1].strip())


def deb_of(capsys, version, revision='1'):
    return cli(capsys, 'deb-version', '--version', version,
               '--deb-revision', revision)[1].strip()


@pytest.mark.parametrize('lower, higher', ADJACENT)
def test_rpm_ticket_order(capsys, lower, higher):
    assert rpm_cmp(rpm_of(capsys, lower[0]), rpm_of(capsys, higher[0])) == -1


@pytest.mark.parametrize('lower, higher', ADJACENT)
def test_deb_ticket_order(capsys, lower, higher):
    lo = cli(capsys, 'deb-upstream', '--version', lower[0])[1].strip()
    hi = cli(capsys, 'deb-upstream', '--version', higher[0])[1].strip()
    assert deb_lt(lo, hi)
    assert deb_lt(deb_of(capsys, lower[0]), deb_of(capsys, higher[0]))


@pytest.mark.parametrize('lower, higher', ADJACENT)
def test_rpm_build_metadata_order(capsys, lower, higher):
    # A build from git sorts after the tagged version and before the next
    # version. A later commit sorts after an earlier commit.
    tagged = rpm_of(capsys, lower[0])
    build = rpm_of(capsys, lower[0] + '+170123.g0123456ab')
    later = rpm_of(capsys, lower[0] + '+170124.gfedcba987')
    assert rpm_cmp(tagged, build) == -1
    assert rpm_cmp(build, later) == -1
    assert rpm_cmp(later, rpm_of(capsys, higher[0])) == -1
    assert rpm_cmp(later, rpm_of(capsys, higher[0] + '+1.g0123456ab')) == -1


@pytest.mark.parametrize('revision', ['1', '1jammy'])
@pytest.mark.parametrize('lower, higher', ADJACENT)
def test_deb_build_metadata_order(capsys, lower, higher, revision):
    tagged = deb_of(capsys, lower[0], revision)
    build = deb_of(capsys, lower[0] + '+170123.g0123456ab', revision)
    later = deb_of(capsys, lower[0] + '+170124.gfedcba987', revision)
    assert deb_lt(tagged, build)
    assert deb_lt(build, later)
    assert deb_lt(later, deb_of(capsys, higher[0], revision))
    assert deb_lt(later, deb_of(capsys, higher[0] + '+1.g0123456ab', revision))


@pytest.mark.skipif(shutil.which('cmake') is None, reason='cmake is not installed')
@pytest.mark.parametrize('ver, sha, count, tagged', [
    ('22.0.0-dev', SHA, 170123, False),
    ('22.0.0-dev', SHA, None, False),
    ('22.0.0-dev', SHA, 170123, True),
    ('22.0.0-dev', None, 170123, False),
    ('23.0.0-rc.1', SHA, 170123, False),
    ('23.1.0', SHA, 0, False),
    ('23.1.0', SHA, None, True),
])
def test_nice_version_matches_cmake(tmp_path, ver, sha, count, tagged):
    # ceph_nice_version() in CephVersion.cmake and nice_version() must agree.
    # CMake builds "ceph --version" and make-dist builds the tarball name.
    script = tmp_path / 'nice.cmake'
    cmake_count = '' if count is None else str(count)
    script.write_text(
        f'list(APPEND CMAKE_MODULE_PATH "{ROOT}/cmake/modules")\n'
        'include(CephVersion)\n'
        f'ceph_nice_version(v "{ver}" "{sha or ""}" "{cmake_count}" '
        f'{"TRUE" if tagged else "FALSE"})\n'
        'message("${v}")\n')
    out = subprocess.run(['cmake', '-P', str(script)],
                         capture_output=True, text=True, check=True)
    # "message" writes to stderr
    assert out.stderr.strip() == cv.nice_version(cv.parse(ver), sha, count, tagged)


HEADER = os.path.join(ROOT, 'src', 'common', 'ceph_releases.h')


def write_header(tmp_path, body):
    h = tmp_path / 'ceph_releases.h'
    h.write_text('enum class ceph_release_t : std::uint8_t {\n' + body + '};\n')
    return str(h)


def test_release_names_of_repo():
    names = cv.release_names(HEADER)
    assert names[0] == 'unknown'
    assert names[19] == 'squid'
    assert names[22] == 'vampire'
    assert names[-1] == 'max'


def test_release_name_of_repo_version():
    v = cv.read_version(os.path.join(ROOT, 'VERSION'))
    assert cv.release_name(v, HEADER) not in ('unknown', 'max')


@pytest.mark.parametrize('ver, name', [
    ('20.2.1', 'tentacle'), ('21.0.0-dev', 'umbrella'), ('22.1.0-rc.1', 'vampire'),
])
def test_release_name(ver, name):
    assert cv.release_name(cv.parse(ver), HEADER) == name


def test_release_names_ignore_comments_and_values(tmp_path):
    h = write_header(tmp_path, '  unknown = 0,\n  a, // the first\n  b,\n  max,\n')
    assert cv.release_names(h) == ['unknown', 'a', 'b', 'max']
    assert cv.release_name(cv.parse('2.0.0'), h) == 'b'


@pytest.mark.parametrize('ver', ['3.0.0', '4.0.0', '99.0.0'])
def test_release_name_missing(tmp_path, ver):
    # "max" is not a release and an unknown release is an error.
    h = write_header(tmp_path, '  unknown = 0,\n  a,\n  b,\n  max,\n')
    with pytest.raises(ValueError, match='ceph_release_t'):
        cv.release_name(cv.parse(ver), h)


@pytest.mark.parametrize('ver', ['0.0.0', '0.1.0', '0.1.0-dev'])
def test_release_name_zero(ver):
    # Release 0 is the "unknown" entry, not a release.
    with pytest.raises(cv.VersionError, match='unknown'):
        cv.release_name(cv.parse(ver), HEADER)


def test_cli_release_name_zero(tmp_path, capsys):
    f = tmp_path / 'VERSION'
    f.write_text('0.1.0\n')
    assert cv.main(['release-name', '--file', str(f), '--releases-header', HEADER]) == 1
    assert capsys.readouterr().out == ''


def test_release_names_no_enum(tmp_path):
    h = tmp_path / 'ceph_releases.h'
    h.write_text('// nothing\n')
    with pytest.raises(ValueError, match='ceph_release_t'):
        cv.release_names(str(h))


@pytest.mark.parametrize('ver, expected', [
    ('22.0.0-dev', 'dev'), ('22.0.0-dev.2', 'dev'), ('22.0.0-devel', 'rc'),
    ('23.0.0-rc.1', 'rc'), ('23.0.0-stream', 'rc'), ('23.1.0', 'stable'),
])
def test_release_type(ver, expected):
    assert cv.release_type(cv.parse(ver)) == expected


@pytest.mark.parametrize('kind, expected', [
    ('release', '22'), ('release-name', 'vampire'), ('release-type', 'dev'),
])
def test_cli_release_kinds(tmp_path, capsys, kind, expected):
    f = tmp_path / 'VERSION'
    f.write_text('22.0.0-dev\n')
    assert cv.main([kind, '--file', str(f), '--releases-header', HEADER]) == 0
    assert capsys.readouterr().out == expected + '\n'


@pytest.mark.parametrize('version, kind, expected', [
    ('22.1.0-rc.1+170123.g0123456ab', 'release', '22'),
    ('22.1.0-rc.1+170123.g0123456ab', 'release-name', 'vampire'),
    ('22.1.0-rc.1+170123.g0123456ab', 'release-type', 'rc'),
    ('20.2.1', 'release-type', 'stable'),
])
def test_cli_release_kinds_explicit_version(capsys, version, kind, expected):
    assert cv.main([kind, '--version', version, '--releases-header', HEADER]) == 0
    assert capsys.readouterr().out == expected + '\n'


def test_cli_release_name_missing(tmp_path, capsys):
    f = tmp_path / 'VERSION'
    f.write_text('99.0.0-dev\n')
    assert cv.main(['release-name', '--file', str(f), '--releases-header', HEADER]) == 1
    assert capsys.readouterr().out == ''


@pytest.mark.skipif(shutil.which('cmake') is None, reason='cmake is not installed')
@pytest.mark.parametrize('ver', ['20.2.1', '22.0.0-dev', '22.0.0-dev.2', '22.1.0-rc.1',
                                 '22.1.0-stream', '22.1.0'])
def test_release_fields_match_cmake(tmp_path, ver):
    # CMake sets CEPH_RELEASE_NAME and CEPH_RELEASE_TYPE for the C++ code and for
    # "ceph --version". They must match this script.
    v = cv.parse(ver)
    script = tmp_path / 'release.cmake'
    script.write_text(
        f'list(APPEND CMAKE_MODULE_PATH "{ROOT}/cmake/modules")\n'
        'include(CephVersion)\n'
        f'ceph_parse_version("{ver}" core pre)\n'
        f'ceph_release_name(name {v.major} "{HEADER}")\n'
        'ceph_release_type(type "${pre}")\n'
        'message("${name} ${type}")\n')
    out = subprocess.run(['cmake', '-P', str(script)],
                         capture_output=True, text=True, check=True)
    assert out.stderr.split() == [cv.release_name(v, HEADER), cv.release_type(v)]


def cmake_release_name(tmp_path, major, header):
    """Return the result of ceph_release_name() in CMake, or None if CMake fails."""
    script = tmp_path / 'release_name.cmake'
    script.write_text(
        f'list(APPEND CMAKE_MODULE_PATH "{ROOT}/cmake/modules")\n'
        'include(CephVersion)\n'
        f'ceph_release_name(name {major} "{header}")\n'
        'message("name=${name}")\n')
    out = subprocess.run(['cmake', '-P', str(script)], capture_output=True, text=True)
    if out.returncode != 0:
        return None
    return out.stderr.strip().removeprefix('name=')


def python_release_name(major, header):
    """Return the result of release_name(), or None if it raises VersionError."""
    try:
        return cv.release_name(cv.parse(f'{major}.0.0'), header)
    except cv.VersionError:
        return None


@pytest.mark.skipif(shutil.which('cmake') is None, reason='cmake is not installed')
@pytest.mark.parametrize('body', [
    '  unknown = 0,\n  a,\n  b = 2, // a value\n  c,\n  max\n',
    '  unknown=0,\n  a,\n  b,\n  c = 3,\n  max,\n',
])
def test_release_name_with_values_matches_cmake(tmp_path, body):
    # An explicit value in the enum must give the same names in CMake and in
    # Python. Release 0 ("unknown") and "max" are not releases in both.
    h = write_header(tmp_path, body)
    expected = [None, 'a', 'b', 'c', None, None]
    assert [python_release_name(m, h) for m in range(6)] == expected
    assert [cmake_release_name(tmp_path, m, h) for m in range(6)] == expected
