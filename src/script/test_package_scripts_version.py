"""Test the version blocks of make-dist and make-debs.sh.

Run the real scripts in a temporary copy of only the files that the
version blocks need. The CI job ceph-dev-pipeline runs make-debs.sh in such
a partial copy of the source tarball, without the VERSION file. Stubs stop
each script after its version block: wget for make-dist, and dch and
make-dist for make-debs.sh. The tests thus use no network and build
nothing.

Run with:

    python3 -m pytest src/script/test_package_scripts_version.py
"""

import os
import re
import shutil
import subprocess

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))

SEMVER = '22.0.0-dev+170123.g0123456ab'
DESCRIBE = '22.0.0-2109-gfc6176af'  # the CI argument of QA ticket 84015
OLD_RULES = 'is not a version of the Ceph version scheme; use the old rules'


def os_release(name):
    if not os.path.exists('/etc/os-release'):
        return ''
    return subprocess.run(
        ['bash', '-c', f'. /etc/os-release; echo "${name}"'],
        check=True, capture_output=True, text=True).stdout.strip()


def git(cwd, *args):
    return subprocess.run(['git', *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


def write_exe(path, text):
    path.write_text(text)
    path.chmod(0o755)


@pytest.fixture
def env(tmp_path, monkeypatch):
    """The environment of the scripts: stubs first in PATH, no user git config.

    The git variables are also in the environment of the test, because
    git() does not get the returned environment.
    """
    for tool in ('bash', 'git', 'tar', 'bzip2', 'python3'):
        if shutil.which(tool) is None:
            pytest.skip(f'{tool} is not installed')
    stubs = tmp_path / 'stubs'
    stubs.mkdir()
    log = tmp_path / 'log'
    log.mkdir()
    # Each stub writes its arguments, one in each line, to log/<name>.
    for name in ('wget', 'dch'):
        write_exe(stubs / name,
                  '#!/bin/sh\n'
                  f'printf "%s\\n" "$@" > "{log}/{name}"\n'
                  'exit 1\n')
    monkeypatch.setenv('GIT_CONFIG_GLOBAL', os.devnull)
    monkeypatch.setenv('GIT_CONFIG_NOSYSTEM', '1')
    monkeypatch.setenv('GIT_CEILING_DIRECTORIES', str(tmp_path))
    for who in ('AUTHOR', 'COMMITTER'):
        monkeypatch.setenv(f'GIT_{who}_NAME', 'Test')
        monkeypatch.setenv(f'GIT_{who}_EMAIL', 'test@example.com')
    e = dict(os.environ)
    e['PATH'] = f'{stubs}:{e["PATH"]}'
    for name in ('JENKINS_URL', 'SKIP_DEBUG_PACKAGES', 'CEPH_BUILD_NORMALIZE_PATHS'):
        e.pop(name, None)
    return {'env': e, 'stubs': stubs, 'log': log}


def make_tree(tmp_path, env, script, version_file=None, git_repo=True):
    """Copy script and src/script/ceph_version.py to a new directory.

    Write the VERSION file only if version_file is given.
    """
    tree = tmp_path / 'ceph'
    (tree / 'src' / 'script').mkdir(parents=True)
    shutil.copy2(os.path.join(ROOT, script), tree / script)
    shutil.copy2(os.path.join(ROOT, 'src', 'script', 'ceph_version.py'),
                 tree / 'src' / 'script' / 'ceph_version.py')
    if version_file is not None:
        (tree / 'VERSION').write_text(version_file + '\n')
    if script == 'make-dist':
        (tree / 'bin').mkdir()
        write_exe(tree / 'bin' / 'git-archive-all.sh',
                  '#!/bin/sh\n'
                  'for last in "$@"; do :; done\n'
                  ': > "$last"\n')
        (tree / 'ceph.spec.in').write_text(
            'Version: @PROJECT_VERSION@\n'
            'Release: @RPM_RELEASE@%{?dist}\n'
            'Source0: @TARBALL_BASENAME@.tar.bz2\n')
    else:
        # make-debs.sh calls ./make-dist only to make the tarball.
        write_exe(tree / 'make-dist',
                  '#!/bin/sh\n'
                  'set -e\n'
                  f'printf "%s\\n" "$@" > "{env["log"]}/make-dist"\n'
                  'mkdir "ceph-$1"\n'
                  'tar cjf "ceph-$1.tar.bz2" "ceph-$1"\n'
                  'rm -r "ceph-$1"\n')
        (tree / 'debian').mkdir()
        (tree / 'debian' / 'changelog').write_text(
            'ceph (0.0.0-0) stable; urgency=medium\n')
    if git_repo:
        git(tree, 'init', '-q')
        git(tree, 'add', '-A')
        git(tree, 'commit', '-q', '-m', 'one')
    return tree


def run(tree, env, script, *args):
    return subprocess.run([f'./{script}', *args], cwd=tree, env=env['env'],
                          capture_output=True, text=True, timeout=120)


def stub_args(env, name):
    """The arguments of the last call of a stub, or None if not called."""
    path = env['log'] / name
    if not path.exists():
        return None
    return path.read_text().splitlines()


def spec_fields(tree):
    fields = {}
    for line in (tree / 'ceph.spec').read_text().splitlines():
        key, value = line.split(': ', 1)
        fields[key] = value
    return fields


def skip_on_suse():
    # make-dist moves the RPM release into the Version on SUSE.
    if re.match(r'(opensuse.*|suse|sles)$', os_release('ID')):
        pytest.skip('make-dist changes the RPM fields on SUSE')


def break_script(tree, env, how):
    """Make ceph_version.py fail to start."""
    if how == 'no-python3':
        # Python exits with status 1 if it cannot start the script. A
        # python3 that exits with 1 is the same for the caller.
        write_exe(env['stubs'] / 'python3', '#!/bin/sh\nexit 1\n')
    else:
        (tree / 'src' / 'script' / 'ceph_version.py').unlink()


# make-dist

@pytest.mark.parametrize('with_version_file', [False, True])
@pytest.mark.parametrize('arg, old_rules, rpm_version, rpm_release', [
    # versions of the Ceph version scheme
    (SEMVER, False, '22.0.0~dev', '170123.g0123456ab'),
    ('23.1.0-rc.1', False, '23.1.0~rc.1', '0'),
    ('23.1.0', False, '23.1.0', '0'),
    # the old rules: "git describe", a downstream release, no "-"
    (DESCRIBE, True, '22.0.0', '2109.gfc6176af'),
    ('19.3.0-7462-g565e5c65', True, '19.3.0', '7462.g565e5c65'),
    ('18.2.1-123.el9', True, '18.2.1', '123.el9'),
    ('19.2', True, '19.2', '0'),
])
def test_make_dist_version_argument(tmp_path, env, with_version_file, arg,
                                    old_rules, rpm_version, rpm_release):
    # A version argument does not need the VERSION file. A CI job can run
    # make-dist in a partial copy of the source tarball.
    skip_on_suse()
    tree = make_tree(tmp_path, env, 'make-dist',
                     version_file='22.0.0-dev' if with_version_file else None)
    out = run(tree, env, 'make-dist', arg)
    assert f'version {arg}\n' in out.stdout, out.stdout + out.stderr
    assert spec_fields(tree) == {
        'Version': rpm_version,
        'Release': rpm_release + '%{?dist}',
        'Source0': f'ceph-{arg}.tar.bz2',
    }
    assert (tree / 'src' / '.git_version').read_text().splitlines() == [
        git(tree, 'rev-parse', 'HEAD'), arg]
    assert (OLD_RULES in out.stdout) == old_rules
    # the stub of wget stops make-dist after the version block
    assert stub_args(env, 'wget') is not None


def test_make_dist_without_argument(tmp_path, env):
    skip_on_suse()
    tree = make_tree(tmp_path, env, 'make-dist', version_file='22.0.0-dev')
    out = run(tree, env, 'make-dist')
    sha9 = git(tree, 'rev-parse', 'HEAD')[:9]
    version = f'22.0.0-dev+1.g{sha9}'
    assert f'version {version}\n' in out.stdout, out.stdout + out.stderr
    assert spec_fields(tree) == {
        'Version': '22.0.0~dev',
        'Release': f'1.g{sha9}%{{?dist}}',
        'Source0': f'ceph-{version}.tar.bz2',
    }


def test_make_dist_without_argument_tagged(tmp_path, env):
    skip_on_suse()
    tree = make_tree(tmp_path, env, 'make-dist', version_file='23.1.0')
    git(tree, 'tag', '-a', '-m', 'v23.1.0', 'v23.1.0')
    out = run(tree, env, 'make-dist')
    assert 'version 23.1.0\n' in out.stdout, out.stdout + out.stderr
    assert spec_fields(tree) == {
        'Version': '23.1.0',
        'Release': '0%{?dist}',
        'Source0': 'ceph-23.1.0.tar.bz2',
    }


def test_make_dist_without_argument_dev_version_tag(tmp_path, env):
    # A development version gets no release tag. A tag of it does not
    # remove the build metadata.
    skip_on_suse()
    tree = make_tree(tmp_path, env, 'make-dist', version_file='22.0.0-dev')
    git(tree, 'tag', '-a', '-m', 'v22.0.0-dev', 'v22.0.0-dev')
    out = run(tree, env, 'make-dist')
    sha9 = git(tree, 'rev-parse', 'HEAD')[:9]
    version = f'22.0.0-dev+1.g{sha9}'
    assert f'version {version}\n' in out.stdout, out.stdout + out.stderr
    assert spec_fields(tree) == {
        'Version': '22.0.0~dev',
        'Release': f'1.g{sha9}%{{?dist}}',
        'Source0': f'ceph-{version}.tar.bz2',
    }


def test_make_dist_without_argument_and_version_file(tmp_path, env):
    tree = make_tree(tmp_path, env, 'make-dist')
    out = run(tree, env, 'make-dist')
    assert out.returncode != 0
    assert 'cannot get the version from the VERSION file and git' in out.stdout
    assert not (tree / 'ceph.spec').exists()
    assert stub_args(env, 'wget') is None


@pytest.mark.parametrize('version_file', ['23.0.0-1', '23.0.0-1.rc', '23.0.0-0rc'])
def test_make_dist_without_argument_numeric_pre_release(
        tmp_path, env, version_file):
    # A VERSION file with a number at the start of the pre-release part is
    # not valid. make-dist stops, and it does not use the old rules.
    tree = make_tree(tmp_path, env, 'make-dist', version_file=version_file)
    out = run(tree, env, 'make-dist')
    assert out.returncode != 0
    assert 'cannot get the version from the VERSION file and git' in out.stdout
    assert 'must start with a letter' in out.stderr
    assert OLD_RULES not in out.stdout
    assert not (tree / 'ceph.spec').exists()
    assert stub_args(env, 'wget') is None


@pytest.mark.parametrize('how', ['no-python3', 'no-script'])
@pytest.mark.parametrize('arg', [SEMVER, DESCRIBE])
def test_make_dist_stops_if_script_fails(tmp_path, env, how, arg):
    # A script that does not start must not give the old rules.
    tree = make_tree(tmp_path, env, 'make-dist', version_file='22.0.0-dev')
    break_script(tree, env, how)
    out = run(tree, env, 'make-dist', arg)
    assert out.returncode != 0
    assert 'src/script/ceph_version.py failed with status' in out.stdout
    assert OLD_RULES not in out.stdout
    assert not (tree / 'ceph.spec').exists()
    assert stub_args(env, 'wget') is None


# make-debs.sh

def debs_result(tmp_path, env):
    """Return (make-dist argument, orig tarball names, dch -v argument)."""
    tarballs = sorted(p.name for p in
                      (tmp_path / 'release').glob('*/WORKDIR/ceph_*.orig.tar.bz2'))
    dch = stub_args(env, 'dch')
    dvers = dch[dch.index('-v') + 1] if dch is not None else None
    make_dist = stub_args(env, 'make-dist')
    return make_dist, tarballs, dvers


@pytest.mark.parametrize('with_version_file', [False, True])
@pytest.mark.parametrize('arg, old_rules, upstream, dvers', [
    # versions of the Ceph version scheme
    (SEMVER, False, '22.0.0~dev', '22.0.0~dev-170123.g0123456ab.1{codename}'),
    ('23.1.0-rc.1', False, '23.1.0~rc.1', '23.1.0~rc.1-1{codename}'),
    ('23.1.0', False, '23.1.0', '23.1.0-1{codename}'),
    # the old rules: the argument is the upstream version
    (DESCRIBE, True, DESCRIBE, DESCRIBE + '-1{codename}'),
    ('18.2.1-123.el9', True, '18.2.1-123.el9', '18.2.1-123.el9-1{codename}'),
    ('19.2', True, '19.2', '19.2-1{codename}'),
])
def test_make_debs_version_argument(tmp_path, env, with_version_file, arg,
                                    old_rules, upstream, dvers):
    # ceph-dev-pipeline runs make-debs.sh in a partial copy of the source
    # tarball without the VERSION file and without git.
    tree = make_tree(tmp_path, env, 'make-debs.sh', git_repo=False,
                     version_file='22.0.0-dev' if with_version_file else None)
    out = run(tree, env, 'make-debs.sh', str(tmp_path / 'release'), arg)
    codename = os_release('VERSION_CODENAME')
    assert debs_result(tmp_path, env) == (
        [arg], [f'ceph_{upstream}.orig.tar.bz2'], dvers.format(codename=codename)), \
        out.stdout + out.stderr
    assert (OLD_RULES in out.stdout) == old_rules


def test_make_debs_without_argument(tmp_path, env):
    tree = make_tree(tmp_path, env, 'make-debs.sh', version_file='22.0.0-dev')
    out = run(tree, env, 'make-debs.sh', str(tmp_path / 'release'))
    sha9 = git(tree, 'rev-parse', 'HEAD')[:9]
    # Without an argument, the packaging revision has no codename.
    assert debs_result(tmp_path, env) == (
        [f'22.0.0-dev+1.g{sha9}'], ['ceph_22.0.0~dev.orig.tar.bz2'],
        f'22.0.0~dev-1.g{sha9}.1'), out.stdout + out.stderr


@pytest.mark.parametrize('version_file, git_repo', [
    (None, True),
    ('22.0.0-dev', False),
])
def test_make_debs_without_argument_fails(tmp_path, env, version_file, git_repo):
    tree = make_tree(tmp_path, env, 'make-debs.sh', version_file=version_file,
                     git_repo=git_repo)
    out = run(tree, env, 'make-debs.sh', str(tmp_path / 'release'))
    assert out.returncode != 0
    assert 'cannot get the version from the VERSION file and git' in out.stderr
    assert debs_result(tmp_path, env) == (None, [], None)


@pytest.mark.parametrize('version_file', ['23.0.0-1', '23.0.0-1.rc', '23.0.0-0rc'])
def test_make_debs_without_argument_numeric_pre_release(
        tmp_path, env, version_file):
    # A VERSION file with a number at the start of the pre-release part is
    # not valid. make-debs.sh stops, and it does not use the old rules.
    tree = make_tree(tmp_path, env, 'make-debs.sh', version_file=version_file)
    out = run(tree, env, 'make-debs.sh', str(tmp_path / 'release'))
    assert out.returncode != 0
    assert 'cannot get the version from the VERSION file and git' in out.stderr
    assert 'must start with a letter' in out.stderr
    assert OLD_RULES not in out.stdout
    assert debs_result(tmp_path, env) == (None, [], None)


@pytest.mark.parametrize('how', ['no-python3', 'no-script'])
@pytest.mark.parametrize('arg', [SEMVER, DESCRIBE])
def test_make_debs_stops_if_script_fails(tmp_path, env, how, arg):
    # A script that does not start must not give the old rules.
    tree = make_tree(tmp_path, env, 'make-debs.sh', git_repo=False)
    break_script(tree, env, how)
    out = run(tree, env, 'make-debs.sh', str(tmp_path / 'release'), arg)
    assert out.returncode != 0
    assert 'src/script/ceph_version.py failed with status' in out.stderr
    assert OLD_RULES not in out.stdout
    assert debs_result(tmp_path, env) == (None, [], None)
