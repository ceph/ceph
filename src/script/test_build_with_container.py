"""
Unit tests for the SRPM glob of build-with-container.py.

Run with:
    python3 -m pytest src/script/test_build_with_container.py
"""
import fnmatch
import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).parent / "build-with-container.py"
SHA = "0123456789abcdef0123456789abcdef01234567"


@pytest.fixture(scope="module")
def bwc():
    # The file name has a "-", so load the script from its path.
    spec = importlib.util.spec_from_file_location("build_with_container", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules["build_with_container"] = module
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        del sys.modules["build_with_container"]


@pytest.mark.parametrize("version, expected", [
    # a build from git, with build metadata
    ("22.0.0-dev+170123.g0123456ab", "ceph-22.0.0~dev-170123.g0123456ab.*.src.rpm"),
    ("23.1.0+5.gabcdef012", "ceph-23.1.0-5.gabcdef012.*.src.rpm"),
    # a tagged pre-release and a tagged release have the RPM release 0
    ("23.1.0-rc.1", "ceph-23.1.0~rc.1-0.*.src.rpm"),
    ("23.1.0", "ceph-23.1.0-0.*.src.rpm"),
    # a pre-release with build metadata
    ("23.1.0-rc.1+170123.g0123456ab", "ceph-23.1.0~rc.1-170123.g0123456ab.*.src.rpm"),
])
def test_semver_version(bwc, version, expected):
    assert bwc._srpm_version_glob(version, "") == expected


@pytest.mark.parametrize("version, srpm, other", [
    ("22.0.0-dev+170123.g0123456ab",
     "ceph-22.0.0~dev-170123.g0123456ab.el9.src.rpm",
     "ceph-22.0.0~dev-170124.g0123456ab.el9.src.rpm"),
    ("23.1.0", "ceph-23.1.0-0.fc44.src.rpm", "ceph-23.1.0-1.fc44.src.rpm"),
    ("23.1.0-rc.1", "ceph-23.1.0~rc.1-0.el10.src.rpm",
     "ceph-23.1.0~rc.10-0.el10.src.rpm"),
])
def test_semver_version_matches_srpm(bwc, version, srpm, other):
    pattern = bwc._srpm_version_glob(version, "")
    assert fnmatch.fnmatchcase(srpm, pattern)
    # the SRPM of a different build does not match
    assert not fnmatch.fnmatchcase(other, pattern)


@pytest.mark.parametrize("version, expected", [
    # an old "git describe" version: the same result as before SemVer
    ("19.3.0-7462-g565e5c65", "ceph-19.3.0-7462.g565e5c65.*.src.rpm"),
    ("18.2.4-1-g1234567", "ceph-18.2.4-1.g1234567.*.src.rpm"),
    # a version that is not SemVer and that the regex does not change
    ("18.2.1-dev-1", "ceph-18.2.1-dev-1.*.src.rpm"),
    # a number at the start of the pre-release part is not a Ceph
    # pre-release: an old commit count or a downstream package release
    ("19.3.0-7462", "ceph-19.3.0-7462.*.src.rpm"),
    ("18.2.1-123.el9", "ceph-18.2.1-123.el9.*.src.rpm"),
])
def test_old_version(bwc, version, expected):
    assert bwc._srpm_version_glob(version, "") == expected


@pytest.mark.parametrize("version, srpm", [
    ("19.3.0-7462-g565e5c65", "ceph-19.3.0-7462.g565e5c65.el9.src.rpm"),
    # make-dist gives a downstream version the Version 18.2.1 and the
    # Release 123.el9
    ("18.2.1-123.el9", "ceph-18.2.1-123.el9.el9.src.rpm"),
])
def test_old_version_matches_srpm(bwc, version, srpm):
    pattern = bwc._srpm_version_glob(version, "")
    assert fnmatch.fnmatchcase(srpm, pattern)


# Without --ceph-version: the version of the checkout, from the VERSION
# file and git, as make-dist computes it without an argument.

def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True,
                          text=True).stdout.strip()


@pytest.fixture
def checkout(tmp_path, monkeypatch):
    """Return a function that makes a git checkout with a VERSION file."""
    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    for name in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{name}_NAME", "Test")
        monkeypatch.setenv(f"GIT_{name}_EMAIL", "test@example.com")

    def make(version):
        d = tmp_path / "ceph"
        d.mkdir()
        git(d, "init", "-q")
        (d / "VERSION").write_text(version + "\n")
        git(d, "add", "VERSION")
        git(d, "commit", "-q", "-m", "one")
        git(d, "commit", "-q", "--allow-empty", "-m", "two")
        return d
    return make


@pytest.mark.parametrize("version, rpm_version", [
    ("23.1.0", "23.1.0"),
    ("22.0.0-dev", "22.0.0~dev"),
])
def test_no_version_untagged(bwc, checkout, version, rpm_version):
    d = checkout(version)
    sha9 = git(d, "rev-parse", "HEAD")[:9]
    pattern = bwc._srpm_version_glob("", d)
    assert pattern == f"ceph-{rpm_version}-2.g{sha9}.*.src.rpm"
    assert fnmatch.fnmatchcase(f"ceph-{rpm_version}-2.g{sha9}.el9.src.rpm", pattern)
    # an old SRPM of a different VERSION with the same sha does not match
    assert not fnmatch.fnmatchcase(f"ceph-21.0.0~dev-2.g{sha9}.el9.src.rpm", pattern)
    # an SRPM of a different commit does not match
    assert not fnmatch.fnmatchcase(f"ceph-{rpm_version}-3.g012345678.el9.src.rpm", pattern)


@pytest.mark.parametrize("ceph_version", [None, ""])
def test_no_version_ignores_empty_value(bwc, checkout, ceph_version):
    d = checkout("23.1.0")
    sha9 = git(d, "rev-parse", "HEAD")[:9]
    assert bwc._srpm_version_glob(ceph_version, d) == f"ceph-23.1.0-2.g{sha9}.*.src.rpm"


def test_no_version_tagged(bwc, checkout):
    # A build of the release tag has the release 0 and no sha.
    d = checkout("23.1.0")
    git(d, "tag", "-a", "-m", "release", "v23.1.0")
    pattern = bwc._srpm_version_glob("", d)
    assert pattern == "ceph-23.1.0-0.*.src.rpm"
    assert fnmatch.fnmatchcase("ceph-23.1.0-0.el9.src.rpm", pattern)
    assert not fnmatch.fnmatchcase("ceph-23.1.0-2.g012345678.el9.src.rpm", pattern)


def test_no_version_dev_version_tag(bwc, checkout):
    # A development version gets no release tag, so the SRPM of a commit
    # with a tag v<VERSION> of it has the build metadata.
    d = checkout("22.0.0-dev")
    git(d, "tag", "-a", "-m", "x", "v22.0.0-dev")
    sha9 = git(d, "rev-parse", "HEAD")[:9]
    assert bwc._srpm_version_glob("", d) == f"ceph-22.0.0~dev-2.g{sha9}.*.src.rpm"


@pytest.mark.parametrize("version", ["23.0.0-1", "23.0.0-0rc"])
def test_no_version_numeric_pre_release(bwc, checkout, version):
    # A VERSION file with a number at the start of the pre-release part is
    # not valid. The error tells the user why.
    d = checkout(version)
    with pytest.raises(RuntimeError, match="must start with a letter"):
        bwc._srpm_version_glob("", d)


def test_no_version_shallow_clone(bwc, checkout, tmp_path):
    # Without a commit count, the release is only g<sha>.
    d = checkout("23.1.0")
    clone = tmp_path / "shallow"
    git(tmp_path, "clone", "-q", "--depth", "1", f"file://{d}", str(clone))
    sha9 = git(clone, "rev-parse", "HEAD")[:9]
    pattern = bwc._srpm_version_glob("", clone)
    assert pattern == f"ceph-23.1.0-g{sha9}.*.src.rpm"


def test_no_version_tarball(bwc, tmp_path, monkeypatch):
    # A source tree of a make-dist tarball has src/.git_version.
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    (tmp_path / "src").mkdir()
    (tmp_path / "VERSION").write_text("22.0.0-dev\n")
    (tmp_path / "src" / ".git_version").write_text(
        f"{SHA}\n22.0.0-dev+170123.g012345678\n")
    assert (bwc._srpm_version_glob("", tmp_path)
            == "ceph-22.0.0~dev-170123.g012345678.*.src.rpm")


@pytest.mark.parametrize("version_file", ["23.1.0\n", None, "bogus\n"])
def test_no_version_without_git_state(bwc, tmp_path, monkeypatch, version_file):
    # Without git, without src/.git_version or without a valid VERSION
    # file, the version of the checkout is not known: fail and tell the
    # user to give --ceph-version.
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    if version_file is not None:
        (tmp_path / "VERSION").write_text(version_file)
    with pytest.raises(RuntimeError, match="--ceph-version"):
        bwc._srpm_version_glob("", tmp_path)


def test_no_version_agrees_with_ceph_version_py(bwc, checkout):
    # make-dist takes the RPM version and release from these commands.
    d = checkout("22.0.0-dev")
    script = Path(__file__).parent / "ceph_version.py"

    def run(kind):
        return subprocess.run(
            [sys.executable, str(script), kind, "--git", "--file", str(d / "VERSION")],
            check=True, capture_output=True, text=True).stdout.strip()
    expected = f"ceph-{run('rpm-version')}-{run('rpm-release')}.*.src.rpm"
    assert bwc._srpm_version_glob("", d) == expected
