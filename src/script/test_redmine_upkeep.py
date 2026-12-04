"""
Unit tests for the stable release detection of redmine-upkeep.py.

The tests need GitPython, python-redmine and requests
(requirements.redmine-upkeep.txt) and git.

Run with:
    python3 -m pytest src/script/test_redmine_upkeep.py
"""
import importlib.util
import logging
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPT_PATH = Path(__file__).parent / "redmine-upkeep.py"

pytest.importorskip("git")
pytest.importorskip("redminelib")
pytest.importorskip("requests")


@pytest.fixture(scope="module")
def upkeep():
    # The file name has a "-", so load the script from its path.
    spec = importlib.util.spec_from_file_location("redmine_upkeep", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules["redmine_upkeep"] = module
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        del sys.modules["redmine_upkeep"]


@pytest.mark.parametrize("tag, expected", [
    # up to major version 22: only vX.2.Z
    ("v17.2.8", True),
    ("v19.2.0", True),
    ("v19.2.1", True),
    ("v22.2.0", True),
    ("v19.0.0", False),
    ("v19.1.0", False),
    ("v19.1.1", False),
    ("v22.1.0", False),
    ("v22.3.0", False),
    # from major version 23: vX.Y.Z with Y >= 1
    ("v23.1.0", True),
    ("v23.1.1", True),
    ("v23.2.0", True),
    ("v23.10.4", True),
    ("v100.1.0", True),
    ("v23.0.0", False),
    ("v23.0.5", False),
    # pre-release tags
    ("v23.0.0-stream", False),
    ("v23.0.0-dev", False),
    ("v23.1.0-rc.1", False),
    ("v19.2.0-rc.1", False),
    # not a release tag
    ("19.2.1", False),
    ("v19.2", False),
    ("v19.2.1~12^2", False),
    ("v23.1.0+142.gabcdef1", False),
    ("", False),
])
def test_is_stable_release_tag(upkeep, tag, expected):
    assert upkeep.is_stable_release_tag(tag) is expected


def _git(repo, *args):
    env = dict(os.environ,
               GIT_CONFIG_GLOBAL=os.devnull,
               GIT_CONFIG_NOSYSTEM="1",
               GIT_AUTHOR_NAME="Test", GIT_AUTHOR_EMAIL="test@example.com",
               GIT_COMMITTER_NAME="Test",
               GIT_COMMITTER_EMAIL="test@example.com")
    return subprocess.run(["git", *args], cwd=repo, env=env, check=True,
                          stdout=subprocess.PIPE, text=True).stdout.strip()


@pytest.fixture(scope="module")
def history(tmp_path_factory):
    """
    Make a linear history with the release tags. Return the repository
    path and the commits by name.
    """
    repo = tmp_path_factory.mktemp("repo")
    _git(repo, "init", "-q", "-b", "main")
    commits = {}

    def commit(name, tag=None):
        _git(repo, "commit", "-q", "--allow-empty", "-m", name)
        commits[name] = _git(repo, "rev-parse", "HEAD")
        if tag:
            _git(repo, "tag", "-a", "-m", tag, tag)

    commit("before-19.1.0")
    commit("19.1.0", "v19.1.0")      # old release candidate
    commit("between-19.1.0-and-19.2.0")
    commit("19.2.0", "v19.2.0")
    commit("before-22.2.0")
    commit("22.2.0", "v22.2.0")
    commit("between-22.2.0-and-stream")
    commit("23.0.0-stream", "v23.0.0-stream")
    commit("between-stream-and-rc")
    commit("23.1.0-rc.1", "v23.1.0-rc.1")
    commit("between-rc-and-23.1.0")
    commit("23.1.0", "v23.1.0")
    commit("between-23.1.0-and-23.1.1")
    commit("23.1.1", "v23.1.1")
    commit("between-23.1.1-and-23.2.0")
    commit("23.2.0", "v23.2.0")
    commit("after-last-tag")
    return repo, commits


def get_released(upkeep, repo, commit):
    import git
    issue_update = SimpleNamespace(
        logger=logging.getLogger("test_redmine_upkeep"),
        git_repo=git.Repo(repo),
    )
    return upkeep.IssueUpdate.get_released(issue_update, commit)


@pytest.mark.parametrize("name, expected", [
    # old releases: the next vX.2.Z tag, not the old release candidate.
    # "git describe --contains" names an annotated tag commit "<tag>^0".
    ("before-19.1.0", "v19.2.0~3"),
    ("19.1.0", "v19.2.0~2"),
    ("between-19.1.0-and-19.2.0", "v19.2.0~1"),
    ("19.2.0", "v19.2.0^0"),
    ("before-22.2.0", "v22.2.0~1"),
    ("22.2.0", "v22.2.0^0"),
    # the stream and the release candidate tags are not stable releases
    ("between-22.2.0-and-stream", "v23.1.0~5"),
    ("23.0.0-stream", "v23.1.0~4"),
    ("between-stream-and-rc", "v23.1.0~3"),
    ("23.1.0-rc.1", "v23.1.0~2"),
    ("between-rc-and-23.1.0", "v23.1.0~1"),
    ("23.1.0", "v23.1.0^0"),
    ("between-23.1.0-and-23.1.1", "v23.1.1~1"),
    ("23.1.1", "v23.1.1^0"),
    ("between-23.1.1-and-23.2.0", "v23.2.0~1"),
    ("23.2.0", "v23.2.0^0"),
])
def test_get_released(upkeep, history, name, expected):
    repo, commits = history
    assert get_released(upkeep, repo, commits[name]) == expected


def test_not_released(upkeep, history):
    repo, commits = history
    assert get_released(upkeep, repo, commits["after-last-tag"]) is None
