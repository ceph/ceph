"""
Unit tests for the tag selection of make-manifest-list.py.

The tests replace the commands that run skopeo and podman with a fake
registry.

Run with:
    python3 -m pytest container/test_make_manifest_list.py
"""
import importlib.util
import json
import sys
from datetime import datetime
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).parent / "make-manifest-list.py"
TODAY = "20261204"

AMD64 = "quay.ceph.io/ceph/prerelease-amd64"
ARM64 = "quay.ceph.io/ceph/prerelease-arm64"
PRERELEASE = "quay.ceph.io/ceph/prerelease"
RELEASE = "quay.io/ceph/ceph"


class FakeDatetime:
    @classmethod
    def today(cls):
        return datetime(2026, 12, 4, 10, 0, 0)


class FakeRegistry:
    """The images of all repositories: {path: {tag: (digest, sha1)}}."""

    def __init__(self):
        self.repos = {}
        self.commands = []

    def add(self, path, tag, digest, sha1="sha-" + "0" * 36):
        self.repos.setdefault(path, {})[tag] = (digest, sha1)

    def run_command(self, args):
        if isinstance(args, list):
            args = " ".join(args)
        self.commands.append(args)
        words = args.split()
        if words[:2] == ["skopeo", "list-tags"]:
            path = words[2][len("docker://"):]
            return True, json.dumps({"Tags": list(self.repos[path])}), ""
        if words[:2] == ["skopeo", "inspect"]:
            path, tag = words[2][len("docker://"):].rsplit(":", 1)
            digest, sha1 = self.repos[path][tag]
            return True, json.dumps({
                "Digest": digest,
                "Labels": {"CEPH_SHA1": sha1},
                "Created": "2026-12-01T00:00:00Z",
            }), ""
        if words[0] == "podman" or words[:2] == ["skopeo", "copy"]:
            return True, "", ""
        raise AssertionError(f"unexpected command: {args}")

    def pushed_tags(self):
        prefix = "podman manifest push localhost/m "
        return [c[len(prefix):] for c in self.commands if c.startswith(prefix)]

    def copies(self):
        prefix = "skopeo copy --multi-arch=all "
        return [c[len(prefix):] for c in self.commands if c.startswith(prefix)]


@pytest.fixture
def mml(monkeypatch):
    # The file name has a "-", so load the script from its path.  Load it
    # again for each test, because the script caches registry data.
    spec = importlib.util.spec_from_file_location("make_manifest_list", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules["make_manifest_list"] = module
    try:
        spec.loader.exec_module(module)
        monkeypatch.setattr(module, "datetime", FakeDatetime)
        for name in ("ARCH_SPECIFIC_HOST", "AMD64_REPO", "ARM64_REPO",
                     "MANIFEST_HOST", "MANIFEST_REPO",
                     "RELEASE_MANIFEST_HOST", "RELEASE_MANIFEST_REPO"):
            monkeypatch.delenv(name, raising=False)
        yield module
    finally:
        del sys.modules["make_manifest_list"]


@pytest.fixture
def registry(mml, monkeypatch):
    reg = FakeRegistry()
    monkeypatch.setattr(mml, "run_command", reg.run_command)
    return reg


def run_main(mml, monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["make-manifest-list.py", *args])
    return mml.main()


def add_arch_tags(registry, *tags):
    """Add the same build tags to the amd64 and arm64 repositories."""
    for i, tag in enumerate(tags):
        registry.add(AMD64, tag, f"amd64-digest-{i}", sha1=f"sha-{tag}")
        registry.add(ARM64, tag, f"arm64-digest-{i}", sha1=f"sha-{tag}")


def manifest_adds(registry):
    prefix = "podman manifest add m "
    return [c[len(prefix):] for c in registry.commands if c.startswith(prefix)]


# build mode

@pytest.mark.parametrize("version", ["v23.1.0", "23.1.0"])
def test_release_pushes_four_tags(mml, registry, monkeypatch, version):
    add_arch_tags(registry, "v23.1.0-20261201")
    assert run_main(mml, monkeypatch, "--version", version) == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-20261201",
        f"{ARM64}:v23.1.0-20261201",
    ]
    assert registry.pushed_tags() == [
        f"{PRERELEASE}:v23",
        f"{PRERELEASE}:v23.1",
        f"{PRERELEASE}:v23.1.0",
        f"{PRERELEASE}:v23.1.0-{TODAY}",
    ]


def test_old_release_pushes_four_tags(mml, registry, monkeypatch):
    add_arch_tags(registry, "v20.2.0-20250601", "v20.2.1-20250901")
    assert run_main(mml, monkeypatch, "--version", "v20.2.1") == 0
    assert registry.pushed_tags() == [
        f"{PRERELEASE}:v20",
        f"{PRERELEASE}:v20.2",
        f"{PRERELEASE}:v20.2.1",
        f"{PRERELEASE}:v20.2.1-{TODAY}",
    ]


@pytest.mark.parametrize("version, build_tag, expected", [
    ("v23.1.0-rc.1", "v23.1.0-rc.1-20261201",
     ["v23.1.0-rc.1", f"v23.1.0-rc.1-{TODAY}"]),
    ("v23.0.0-stream", "v23.0.0-stream-20261201",
     ["v23.0.0-stream", f"v23.0.0-stream-{TODAY}"]),
    ("v24.0.0-dev-142.gabcdef1", "v24.0.0-dev-142.gabcdef1-20261201",
     ["v24.0.0-dev-142.gabcdef1", f"v24.0.0-dev-142.gabcdef1-{TODAY}"]),
    # the SemVer form of a development version, as "ceph --version" prints it
    ("24.0.0-dev+142.gabcdef1", "v24.0.0-dev-142.gabcdef1-20261201",
     ["v24.0.0-dev-142.gabcdef1", f"v24.0.0-dev-142.gabcdef1-{TODAY}"]),
])
def test_prerelease_pushes_two_tags(mml, registry, monkeypatch,
                                    version, build_tag, expected):
    add_arch_tags(registry, build_tag)
    assert run_main(mml, monkeypatch, "--version", version) == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:{build_tag}",
        f"{ARM64}:{build_tag}",
    ]
    # a pre-release does not move v<major>, v<major>.<minor> and
    # v<major>.<minor>.<micro>
    assert registry.pushed_tags() == [f"{PRERELEASE}:{t}" for t in expected]


def test_release_version_does_not_select_rc(mml, registry, monkeypatch):
    # the release candidates are after the release in the tag list
    add_arch_tags(registry, "v23.1.0-rc.1-20261101", "v23.1.0-20261201",
                  "v23.1.0-rc.2-20261205")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-20261201",
        f"{ARM64}:v23.1.0-20261201",
    ]
    assert f"{PRERELEASE}:v23.1.0" in registry.pushed_tags()


def test_rc_version_selects_only_that_rc(mml, registry, monkeypatch):
    add_arch_tags(registry, "v23.1.0-rc.1-20261101", "v23.1.0-rc.10-20261110",
                  "v23.1.0-20261201")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0-rc.1") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-rc.1-20261101",
        f"{ARM64}:v23.1.0-rc.1-20261101",
    ]
    assert registry.pushed_tags() == [
        f"{PRERELEASE}:v23.1.0-rc.1",
        f"{PRERELEASE}:v23.1.0-rc.1-{TODAY}",
    ]


def test_latest_build_of_version(mml, registry, monkeypatch):
    add_arch_tags(registry, "v23.1.0-20261201", "v23.1.0-20261203")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-20261203",
        f"{ARM64}:v23.1.0-20261203",
    ]


@pytest.mark.parametrize("version", ["v20.2", "v20"])
def test_prefix_version_selects_latest_release(mml, registry, monkeypatch,
                                               version):
    add_arch_tags(registry, "v20.2.0-20250601", "v20.2.1-20250901",
                  "v20.2.2-rc.1-20251001")
    assert run_main(mml, monkeypatch, "--version", version) == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v20.2.1-20250901",
        f"{ARM64}:v20.2.1-20250901",
    ]
    assert registry.pushed_tags() == [
        f"{PRERELEASE}:v20",
        f"{PRERELEASE}:v20.2",
        f"{PRERELEASE}:v20.2.1",
        f"{PRERELEASE}:v20.2.1-{TODAY}",
    ]


@pytest.mark.parametrize("version, expected", [
    # v20.2 ends in the middle of the number 20 of v20.20.0
    ("v20.2", "v20.2.1-20250901"),
    # v20 selects v20.2.1 and v20.20.0, but not v200.0.0
    ("v20", "v20.20.0-20260101"),
])
def test_prefix_version_does_not_end_in_a_number(mml, registry, monkeypatch,
                                                 version, expected):
    add_arch_tags(registry, "v20.2.1-20250901", "v20.20.0-20260101",
                  "v200.0.0-20260201")
    assert run_main(mml, monkeypatch, "--version", version) == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:{expected}",
        f"{ARM64}:{expected}",
    ]


def test_prefix_version_that_ends_in_each_number(mml, registry, monkeypatch,
                                                 capsys):
    add_arch_tags(registry, "v20.20.0-20260101", "v200.0.0-20260201")
    assert run_main(mml, monkeypatch, "--version", "v2") == 1
    assert "no v2 tag" in capsys.readouterr().err
    assert registry.pushed_tags() == []


def test_prefix_version_with_only_prereleases(mml, registry, monkeypatch,
                                              capsys):
    add_arch_tags(registry, "v23.1.0-rc.1-20261101")
    assert run_main(mml, monkeypatch, "--version", "v23.1") == 1
    assert "no v23.1 tag" in capsys.readouterr().err
    assert registry.pushed_tags() == []


def test_no_tag_for_version(mml, registry, monkeypatch, capsys):
    add_arch_tags(registry, "v23.1.0-20261201")
    assert run_main(mml, monkeypatch, "--version", "v23.2.0") == 1
    assert "no v23.2.0 tag" in capsys.readouterr().err
    assert registry.pushed_tags() == []


def test_newest_date_wins(mml, registry, monkeypatch):
    # the order of the list does not matter
    add_arch_tags(registry, "v23.1.0-20261203", "v23.1.0-20261205",
                  "v23.1.0-20261201")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-20261205",
        f"{ARM64}:v23.1.0-20261205",
    ]
    assert f"{PRERELEASE}:v23.1.0-{TODAY}" in registry.pushed_tags()


# development builds: build.sh changes the "+" of the version to "-"

@pytest.mark.parametrize("version, build_tag", [
    # a build of a release version
    ("v23.1.0-5.gabcdef123", "v23.1.0-5.gabcdef123-20261201"),
    ("23.1.0+5.gabcdef123", "v23.1.0-5.gabcdef123-20261201"),
    # a build of a release version from a shallow clone
    ("v23.1.0-gabcdef123", "v23.1.0-gabcdef123-20261201"),
    ("23.1.0+gabcdef123", "v23.1.0-gabcdef123-20261201"),
    # a build of a pre-release version
    ("v23.0.0-rc.1-5.gabcdef123", "v23.0.0-rc.1-5.gabcdef123-20261201"),
    ("23.0.0-rc.1+5.gabcdef123", "v23.0.0-rc.1-5.gabcdef123-20261201"),
    ("v22.0.0-dev-170123.g0123456ab", "v22.0.0-dev-170123.g0123456ab-20261201"),
    ("22.0.0-dev+170123.g0123456ab", "v22.0.0-dev-170123.g0123456ab-20261201"),
    ("v24.0.0-dev-gabcdef123", "v24.0.0-dev-gabcdef123-20261201"),
])
def test_development_build_pushes_only_its_own_tag(mml, registry, monkeypatch,
                                                   version, build_tag):
    add_arch_tags(registry, build_tag)
    assert run_main(mml, monkeypatch, "--version", version) == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:{build_tag}",
        f"{ARM64}:{build_tag}",
    ]
    own_tag = build_tag[:-len("-20261201")]
    # no v<major>, v<major>.<minor>, v<major>.<minor>.<micro> and
    # v<major>.<minor>.<micro>-<pre>
    assert registry.pushed_tags() == [
        f"{PRERELEASE}:{own_tag}",
        f"{PRERELEASE}:{own_tag}-{TODAY}",
    ]


def test_development_build_selects_exactly_that_build(mml, registry,
                                                      monkeypatch):
    add_arch_tags(registry, "v23.1.0-5.gabcdef123-20261201",
                  "v23.1.0-6.g0123456ab-20261202",
                  "v23.1.0-5.gabcdef123-20261203", "v23.1.0-20261204")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0-5.gabcdef123") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-5.gabcdef123-20261203",
        f"{ARM64}:v23.1.0-5.gabcdef123-20261203",
    ]


def test_release_version_does_not_select_development_build(mml, registry,
                                                           monkeypatch):
    # the development builds are newer and after the release in the list
    add_arch_tags(registry, "v23.1.0-20261201",
                  "v23.1.0-5.gabcdef123-20261205",
                  "v23.1.0-gabcdef123-20261206")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-20261201",
        f"{ARM64}:v23.1.0-20261201",
    ]
    assert registry.pushed_tags() == [
        f"{PRERELEASE}:v23",
        f"{PRERELEASE}:v23.1",
        f"{PRERELEASE}:v23.1.0",
        f"{PRERELEASE}:v23.1.0-{TODAY}",
    ]


def test_release_version_with_only_development_builds(mml, registry,
                                                      monkeypatch, capsys):
    add_arch_tags(registry, "v23.1.0-5.gabcdef123-20261205")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0") == 1
    assert "no v23.1.0 tag" in capsys.readouterr().err
    assert registry.pushed_tags() == []


def test_prerelease_version_does_not_select_development_build(
        mml, registry, monkeypatch):
    add_arch_tags(registry, "v23.0.0-rc.1-20261201",
                  "v23.0.0-rc.1-5.gabcdef123-20261205")
    assert run_main(mml, monkeypatch, "--version", "v23.0.0-rc.1") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.0.0-rc.1-20261201",
        f"{ARM64}:v23.0.0-rc.1-20261201",
    ]
    assert registry.pushed_tags() == [
        f"{PRERELEASE}:v23.0.0-rc.1",
        f"{PRERELEASE}:v23.0.0-rc.1-{TODAY}",
    ]


def test_prefix_version_does_not_select_development_build(mml, registry,
                                                          monkeypatch):
    add_arch_tags(registry, "v23.1.0-20261201",
                  "v23.1.1-5.gabcdef123-20261205")
    assert run_main(mml, monkeypatch, "--version", "v23.1") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-20261201",
        f"{ARM64}:v23.1.0-20261201",
    ]


# tags that the script does not know

UNKNOWN_TAGS = [
    "latest",
    "main",
    "minimal-test",
    "v23.1.0-foo_bar",
    "v23.1.0.20261201",           # "." before the build date
    "v23.1.0-rc.1+g12-20261201",  # "+" in the tag
    "v23.1.0-20261201-old",       # text after the build date
    "v23.1.0-1-20261201",         # pre-release part starts with a digit
    "v19.2.3-10-g1234abcd-20250101",  # the old "git describe" form
]


@pytest.mark.parametrize("unknown_tag", UNKNOWN_TAGS)
def test_unknown_tag_is_ignored(mml, registry, monkeypatch, capsys,
                                unknown_tag):
    # the unknown tag is after the release in the list
    add_arch_tags(registry, "v23.1.0-20261201", unknown_tag)
    assert run_main(mml, monkeypatch, "--version", "v23") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-20261201",
        f"{ARM64}:v23.1.0-20261201",
    ]
    assert len(registry.pushed_tags()) == 4
    err = capsys.readouterr().err
    if unknown_tag.startswith("v23"):
        assert f"warning: ignoring tag {unknown_tag}" in err


def test_mixed_list_with_unknown_tags(mml, registry, monkeypatch, capsys):
    add_arch_tags(registry, *UNKNOWN_TAGS[:5], "v23.1.0-20261201",
                  *UNKNOWN_TAGS[5:])
    assert run_main(mml, monkeypatch, "--version", "v23.1.0") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v23.1.0-20261201",
        f"{ARM64}:v23.1.0-20261201",
    ]
    err = capsys.readouterr().err
    assert "warning: ignoring tag v23.1.0-foo_bar" in err
    assert "warning: ignoring tag v23.1.0-20261201-old" in err


def test_legacy_describe_tag_is_not_selected(mml, registry, monkeypatch,
                                             capsys):
    # the newer legacy tag is a development build of the old scheme
    add_arch_tags(registry, "v19.2.3-20250101",
                  "v19.2.3-10-g1234abcd-20250201")
    assert run_main(mml, monkeypatch, "--version", "v19.2.3") == 0
    assert manifest_adds(registry) == [
        f"{AMD64}:v19.2.3-20250101",
        f"{ARM64}:v19.2.3-20250101",
    ]
    assert ("warning: ignoring tag v19.2.3-10-g1234abcd-20250201"
            in capsys.readouterr().err)


def test_only_unknown_tags_gives_error(mml, registry, monkeypatch, capsys):
    add_arch_tags(registry, *UNKNOWN_TAGS)
    assert run_main(mml, monkeypatch, "--version", "v19.2") == 1
    err = capsys.readouterr().err
    assert "warning: ignoring tag v19.2.3-10-g1234abcd-20250101" in err
    assert "no v19.2 tag" in err
    assert registry.pushed_tags() == []


def test_other_tags_are_ignored(mml, registry, monkeypatch):
    # build.sh pushes "minimal-test" to the arch repositories.  The floating
    # tags (v23.1.0-stream) have no build date and are not build tags.
    add_arch_tags(registry, "minimal-test", "v23.1.0-20261201", "latest",
                  "v23.1.0", "v23.1.0-stream")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0") == 0
    assert len(registry.pushed_tags()) == 4


def test_version_mismatch(mml, registry, monkeypatch, capsys):
    registry.add(AMD64, "v23.1.0-20261201", "a")
    registry.add(ARM64, "v23.1.1-20261201", "b")
    assert run_main(mml, monkeypatch, "--version", "v23.1") == 1
    err = capsys.readouterr().err
    assert "version mismatch" in err
    assert "23.1.0" in err and "23.1.1" in err
    assert registry.pushed_tags() == []


def test_sha1_mismatch(mml, registry, monkeypatch, capsys):
    registry.add(AMD64, "v23.1.0-20261201", "a", sha1="sha-a")
    registry.add(ARM64, "v23.1.0-20261201", "b", sha1="sha-b")
    assert run_main(mml, monkeypatch, "--version", "v23.1.0") == 1
    assert "sha1 mismatch" in capsys.readouterr().err
    assert registry.pushed_tags() == []


@pytest.mark.parametrize("version, build_tag, expected", [
    ("v23.1.0", "v23.1.0-20261201",
     ["v23", "v23.1", "v23.1.0", f"v23.1.0-{TODAY}"]),
    ("v23.1.0-rc.1", "v23.1.0-rc.1-20261201",
     ["v23.1.0-rc.1", f"v23.1.0-rc.1-{TODAY}"]),
])
def test_dry_run(mml, registry, monkeypatch, capsys,
                 version, build_tag, expected):
    add_arch_tags(registry, build_tag)
    assert run_main(mml, monkeypatch, "--dry-run", "--version", version) == 0
    assert registry.pushed_tags() == []
    out = capsys.readouterr().out
    for t in expected:
        assert f"skipping podman manifest push localhost/m {PRERELEASE}:{t}\n" in out
    assert out.count("skipping podman manifest push") == len(expected)


# promote mode

def add_manifest_tags(registry):
    """Add the tags of a release and of a later release candidate."""
    for t in ("v23", "v23.1", "v23.1.0", "v23.1.0-20261201"):
        registry.add(PRERELEASE, t, "digest-release")
    for t in ("v23.1.0-rc.1", "v23.1.0-rc.1-20261101"):
        registry.add(PRERELEASE, t, "digest-rc1")
    for t in ("v23.2.0-rc.1", "v23.2.0-rc.1-20261202"):
        registry.add(PRERELEASE, t, "digest-23.2-rc1")
    # a newer development build of 23.1.0
    for t in ("v23.1.0-5.gabcdef123", "v23.1.0-5.gabcdef123-20261205"):
        registry.add(PRERELEASE, t, "digest-dev")


def test_promote_release(mml, registry, monkeypatch):
    add_manifest_tags(registry)
    assert run_main(mml, monkeypatch, "--promote", "--version", "v23.1.0") == 0
    assert registry.copies() == [
        f"docker://{PRERELEASE}:{t} docker://{RELEASE}:{t}"
        for t in ("v23", "v23.1", "v23.1.0", "v23.1.0-20261201")
    ]


def test_promote_rc(mml, registry, monkeypatch):
    add_manifest_tags(registry)
    assert run_main(mml, monkeypatch, "--promote", "--version",
                    "v23.1.0-rc.1") == 0
    assert registry.copies() == [
        f"docker://{PRERELEASE}:{t} docker://{RELEASE}:{t}"
        for t in ("v23.1.0-rc.1", "v23.1.0-rc.1-20261101")
    ]


def test_promote_prefix_version(mml, registry, monkeypatch):
    add_manifest_tags(registry)
    assert run_main(mml, monkeypatch, "--promote", "--version", "v23") == 0
    # the newest release, not the release candidate of 23.2.0
    assert registry.copies() == [
        f"docker://{PRERELEASE}:{t} docker://{RELEASE}:{t}"
        for t in ("v23", "v23.1", "v23.1.0", "v23.1.0-20261201")
    ]


def test_promote_prefix_version_does_not_end_in_a_number(mml, registry,
                                                         monkeypatch):
    for t in ("v20", "v20.20", "v20.20.0", "v20.20.0-20260101"):
        registry.add(PRERELEASE, t, "digest-20.20.0")
    for t in ("v20.2", "v20.2.1", "v20.2.1-20250901"):
        registry.add(PRERELEASE, t, "digest-20.2.1")
    assert run_main(mml, monkeypatch, "--promote", "--version", "v20.2") == 0
    assert registry.copies() == [
        f"docker://{PRERELEASE}:{t} docker://{RELEASE}:{t}"
        for t in ("v20.2", "v20.2.1", "v20.2.1-20250901")
    ]


def test_promote_dry_run(mml, registry, monkeypatch, capsys):
    add_manifest_tags(registry)
    assert run_main(mml, monkeypatch, "--promote", "--dry-run", "--version",
                    "v23.2.0-rc.1") == 0
    assert registry.copies() == []
    out = capsys.readouterr().out
    for t in ("v23.2.0-rc.1", "v23.2.0-rc.1-20261202"):
        assert f"dry-run: Would copy: {PRERELEASE}:{t} -> {RELEASE}:{t}" in out


def test_promote_no_tag(mml, registry, monkeypatch, capsys):
    add_manifest_tags(registry)
    assert run_main(mml, monkeypatch, "--promote", "--version", "v24") == 1
    assert "no v24 tag" in capsys.readouterr().err
    assert registry.copies() == []


def test_promote_development_build(mml, registry, monkeypatch):
    add_manifest_tags(registry)
    assert run_main(mml, monkeypatch, "--promote", "--version",
                    "23.1.0+5.gabcdef123") == 0
    assert registry.copies() == [
        f"docker://{PRERELEASE}:{t} docker://{RELEASE}:{t}"
        for t in ("v23.1.0-5.gabcdef123", "v23.1.0-5.gabcdef123-20261205")
    ]


def test_promote_unknown_tag_is_ignored(mml, registry, monkeypatch, capsys):
    add_manifest_tags(registry)
    registry.add(PRERELEASE, "v23.1.0-20261201-old", "digest-old")
    assert run_main(mml, monkeypatch, "--promote", "--version", "v23.1.0") == 0
    assert "warning: ignoring tag v23.1.0-20261201-old" in capsys.readouterr().err
    assert registry.copies() == [
        f"docker://{PRERELEASE}:{t} docker://{RELEASE}:{t}"
        for t in ("v23", "v23.1", "v23.1.0", "v23.1.0-20261201")
    ]
