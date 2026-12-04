# SPDX-License-Identifier: LGPL-2.1-or-later
#
# This is free software; you can redistribute it and/or modify it under the
# terms of the GNU Lesser General Public License version 2.1, as published by
# the Free Software Foundation.  See file COPYING.
"""
Unit tests for redmine-upkeep.py.

The tests cover the "Merged Open" filter, the preselect hook of the filters
and the PR head ancestry check. The tests do not use the network: they use a
temporary git repository and mock objects for Redmine and ls-remote.

Run with:
    python3 -m venv /tmp/upkeep-test-venv
    /tmp/upkeep-test-venv/bin/pip install GitPython python-redmine requests pytest
    /tmp/upkeep-test-venv/bin/pytest src/script/test_redmine_upkeep.py -v
"""
import importlib.util
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import git
import pytest
import redminelib

SCRIPT_PATH = Path(__file__).parent / "redmine-upkeep.py"

OPEN_STATUSES = {1, 2, 18, 11, 13}
CLOSED_STATUSES = {3, 5, 6, 8, 9, 10, 14, 19, 40}
CF_PULL_REQUEST_ID = 21
CF_MERGE_COMMIT = 33


@pytest.fixture(scope="module")
def upkeep_mod():
    """
    Load redmine-upkeep.py from its path. The file name has a hyphen, so
    it is not a valid module name.
    """
    spec = importlib.util.spec_from_file_location("redmine_upkeep", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules["redmine_upkeep"] = module
    spec.loader.exec_module(module)
    yield module
    sys.modules.pop("redmine_upkeep", None)


def _git(cwd, *args):
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    out = subprocess.run(["git", *args], cwd=cwd, env=env, check=True,
                         capture_output=True, text=True)
    return out.stdout.strip()


@pytest.fixture
def repo(tmp_path):
    """
    Make a repository with this history. "main" and "release" are the
    remote heads. Each merge is a --no-ff merge.

        main:     root -- c1 -- M1 ------- M2
                     |         /          /
        merged:      +-- m1 --+          /
        stacked:     +-- a1 -- b1 ------+   (only b1 is merged)
        open:        +-- o1                 (not merged)
        release:     +-- r1 -- RM
                     |        /
        relpr:       +-- p1 -+
    """
    path = tmp_path / "repo"
    path.mkdir()
    _git(path, "init", "-q", "-b", "main")
    _git(path, "commit", "-q", "--allow-empty", "-m", "root")
    root = _git(path, "rev-parse", "HEAD")

    def branch(name, *messages):
        _git(path, "checkout", "-q", "-b", name, root)
        shas = []
        for msg in messages:
            _git(path, "commit", "-q", "--allow-empty", "-m", msg)
            shas.append(_git(path, "rev-parse", "HEAD"))
        return shas

    (m1,) = branch("merged", "m1")
    (a1, b1) = branch("stacked", "a1", "b1")
    (o1,) = branch("open", "o1")
    (p1,) = branch("relpr", "p1")
    (r1,) = branch("release", "r1")
    _git(path, "merge", "-q", "--no-ff", "-m", "RM", "relpr")
    release = _git(path, "rev-parse", "HEAD")

    _git(path, "checkout", "-q", "main")
    _git(path, "commit", "-q", "--allow-empty", "-m", "c1")
    c1 = _git(path, "rev-parse", "HEAD")
    _git(path, "merge", "-q", "--no-ff", "-m", "M1", "merged")
    _git(path, "merge", "-q", "--no-ff", "-m", "M2", "stacked")
    main = _git(path, "rev-parse", "HEAD")

    return SimpleNamespace(path=path, root=root, c1=c1, m1=m1, a1=a1, b1=b1,
                           o1=o1, p1=p1, r1=r1, release=release, main=main)


MISSING_SHA = "0123456789abcdef0123456789abcdef01234567"


def _ls_remote_output(heads):
    return "\n".join(f"{sha}\trefs/pull/{pr}/head" for pr, sha in heads.items())


@pytest.fixture
def make_upkeep(upkeep_mod, repo):
    """
    Return a function that makes a RedmineUpkeep object without network
    access. The object uses the temporary repository. Its remote heads
    are "main" and "release".
    """
    def make(**attrs):
        upkeep = upkeep_mod.RedmineUpkeep.__new__(upkeep_mod.RedmineUpkeep)
        upkeep.G = git.Repo(repo.path)
        upkeep.remote_url = "https://example.invalid/ceph/ceph"
        upkeep.remote_heads = [upkeep.G.commit(repo.main),
                               upkeep.G.commit(repo.release)]
        upkeep.pr_heads = None
        upkeep.merged_pr_heads = None
        for k, v in attrs.items():
            setattr(upkeep, k, v)
        return upkeep
    return make


@pytest.fixture
def git_mocks(repo):
    """
    Replace ls-remote and fetch of git.cmd.Git with mock objects, and
    count the git log commands. The instances of git.cmd.Git have
    __slots__, so patch the class.
    """
    heads = {
        100: repo.m1,       # second parent of M1 in main
        101: repo.main,     # equal to the main head, not a second parent
        102: repo.c1,       # ancestor of main, first parent of M1
        103: repo.o1,       # in the local repository, not merged
        104: MISSING_SHA,   # not in the local repository
        105: repo.root,     # ancestor of all heads
        106: repo.a1,       # ancestor of b1, not a second parent
        107: repo.b1,       # second parent of M2 in main
        108: repo.p1,       # second parent of RM, only in release
        109: repo.r1,       # first parent of RM
        110: repo.release,  # equal to the release head
    }
    real_git = git.cmd.Git(repo.path)
    ls_remote = mock.Mock(return_value=_ls_remote_output(heads))
    fetch = mock.Mock(side_effect=AssertionError("fetch must not run"))
    log = mock.Mock(side_effect=lambda *a, **kw: real_git._call_process("log", *a, **kw))
    with mock.patch.object(git.cmd.Git, "ls_remote", ls_remote, create=True), \
         mock.patch.object(git.cmd.Git, "fetch", fetch, create=True), \
         mock.patch.object(git.cmd.Git, "log", log, create=True):
        yield SimpleNamespace(ls_remote=ls_remote, fetch=fetch, log=log,
                              heads=heads)


# _is_pr_head_merged

def test_head_second_parent_of_merge_is_merged(make_upkeep, git_mocks):
    upkeep = make_upkeep()
    assert upkeep._is_pr_head_merged(100) is True
    assert upkeep._is_pr_head_merged(107) is True


def test_head_merged_only_into_second_remote_head(make_upkeep, git_mocks, repo):
    upkeep = make_upkeep()
    assert upkeep._is_pr_head_merged(108) is True
    # The merge is not in main.
    only_main = make_upkeep(remote_heads=[upkeep.G.commit(repo.main)])
    assert only_main._is_pr_head_merged(108) is False


def test_head_ancestor_but_not_second_parent_is_not_merged(make_upkeep, git_mocks):
    upkeep = make_upkeep()
    # a1 is in main through the merge of b1, which is a different PR.
    assert upkeep._is_pr_head_merged(106) is False
    assert upkeep._is_pr_head_merged(102) is False
    assert upkeep._is_pr_head_merged(105) is False
    assert upkeep._is_pr_head_merged(109) is False


def test_head_equal_to_remote_head_is_not_merged(make_upkeep, git_mocks):
    upkeep = make_upkeep()
    assert upkeep._is_pr_head_merged(101) is False
    assert upkeep._is_pr_head_merged(110) is False


def test_head_on_unmerged_branch_is_not_merged(make_upkeep, git_mocks):
    upkeep = make_upkeep()
    assert upkeep._is_pr_head_merged(103) is False


def test_head_missing_locally_is_not_merged_and_not_fetched(make_upkeep, git_mocks):
    upkeep = make_upkeep()
    assert upkeep._is_pr_head_merged(104) is False
    git_mocks.fetch.assert_not_called()


def test_pr_without_head_ref_is_not_merged(make_upkeep, git_mocks):
    upkeep = make_upkeep()
    assert upkeep._is_pr_head_merged(999) is False
    git_mocks.fetch.assert_not_called()


def test_no_remote_heads_is_not_merged(make_upkeep, git_mocks):
    upkeep = make_upkeep(remote_heads=[])
    for pr in git_mocks.heads:
        assert upkeep._is_pr_head_merged(pr) is False
    # Without a revision, git log uses HEAD. It must not run.
    git_mocks.log.assert_not_called()


def test_git_commands_run_once(make_upkeep, git_mocks, repo):
    upkeep = make_upkeep()
    for pr in list(git_mocks.heads) + [999, 1000]:
        upkeep._is_pr_head_merged(pr)
    upkeep._is_pr_head_merged(100)
    git_mocks.ls_remote.assert_called_once()
    args = git_mocks.ls_remote.call_args.args
    assert upkeep.remote_url in args
    assert "refs/pull/*/head" in args
    git_mocks.log.assert_called_once()
    log_args = git_mocks.log.call_args.args
    assert repo.main in log_args
    assert repo.release in log_args
    git_mocks.fetch.assert_not_called()


def test_ls_remote_failure_is_not_cached(make_upkeep, git_mocks):
    upkeep = make_upkeep()
    ok_output = git_mocks.ls_remote.return_value
    git_mocks.ls_remote.side_effect = git.exc.GitCommandError("ls-remote", 128)
    with pytest.raises(git.exc.GitCommandError):
        upkeep._is_pr_head_merged(100)
    assert upkeep.pr_heads is None
    git_mocks.ls_remote.side_effect = None
    git_mocks.ls_remote.return_value = ok_output
    assert upkeep._is_pr_head_merged(100) is True


def test_git_log_failure_is_not_cached(make_upkeep, git_mocks):
    upkeep = make_upkeep()
    real = git_mocks.log.side_effect
    git_mocks.log.side_effect = git.exc.GitCommandError("log", 128)
    with pytest.raises(git.exc.GitCommandError):
        upkeep._is_pr_head_merged(100)
    assert upkeep.merged_pr_heads is None
    git_mocks.log.side_effect = real
    assert upkeep._is_pr_head_merged(100) is True


def test_init_does_not_fetch_pr_heads(upkeep_mod, repo, git_mocks):
    args = SimpleNamespace(git=str(repo.path), limit=10, issue=None,
                           revision_range=None, pull_request=None,
                           merge_commit=None, filter=None)
    R = mock.Mock()
    R.project.get.return_value = {"id": 1}
    cls = upkeep_mod.RedmineUpkeep
    with mock.patch.object(cls, "_redmine_connect", return_value=R), \
         mock.patch.object(cls, "_fetch_heads"):
        upkeep = cls(args)
    assert upkeep.pr_heads is None
    assert upkeep.merged_pr_heads is None
    git_mocks.ls_remote.assert_not_called()
    git_mocks.log.assert_not_called()
    assert cls.FilterMergedOpen in upkeep.filters


@pytest.mark.parametrize("output", ["", "\n"])
def test_empty_ls_remote_output(make_upkeep, git_mocks, output):
    upkeep = make_upkeep()
    git_mocks.ls_remote.return_value = output
    assert upkeep._is_pr_head_merged(100) is False
    assert upkeep._is_pr_head_merged(107) is False
    git_mocks.ls_remote.assert_called_once()
    git_mocks.fetch.assert_not_called()


# FilterMergedOpen.get_filters

def test_merged_open_filter_queries_open_statuses(upkeep_mod):
    f = upkeep_mod.RedmineUpkeep.FilterMergedOpen
    filters = list(f.get_filters())
    assert len(filters) == 5
    statuses = [int(q["status_id"]) for q in filters]
    assert sorted(statuses) == sorted(OPEN_STATUSES)
    assert not (set(statuses) & CLOSED_STATUSES)
    assert len({id(q) for q in filters}) == 5
    for q in filters:
        assert isinstance(q["status_id"], str)
        assert q[f"cf_{CF_PULL_REQUEST_ID}"] == ">=0"
        assert q[f"cf_{CF_MERGE_COMMIT}"] == "!*"
        assert set(q) == {"status_id", f"cf_{CF_PULL_REQUEST_ID}",
                          f"cf_{CF_MERGE_COMMIT}"}


def test_merged_open_filter_attributes(upkeep_mod):
    f = upkeep_mod.RedmineUpkeep.FilterMergedOpen
    assert issubclass(f, upkeep_mod.RedmineUpkeep.Filter)
    assert f.PRESELECT is True
    assert f.NAME == "Merged Open"
    assert f.PRIORITY == 900
    assert f.requires_github_api() is True
    assert not f.disabled()


# FilterMergedOpen.preselect

class _CustomFields:
    def __init__(self, fields):
        self.fields = fields

    def get(self, field_id):
        return self.fields.get(field_id)


class _NoValue:
    @property
    def value(self):
        raise redminelib.exceptions.ResourceAttrError()


def _issue(pr_value=None, missing=False, no_value=False):
    fields = {}
    if no_value:
        fields[CF_PULL_REQUEST_ID] = _NoValue()
    elif not missing:
        fields[CF_PULL_REQUEST_ID] = SimpleNamespace(value=pr_value)
    return SimpleNamespace(id=1, custom_fields=_CustomFields(fields))


@pytest.mark.parametrize("issue", [
    _issue(missing=True),
    _issue(no_value=True),
    _issue(""),
    _issue(None),
    _issue("abc"),
    _issue("12x"),
], ids=["missing", "no-value", "empty", "none", "non-numeric", "mixed"])
def test_preselect_rejects_invalid_pr_id(upkeep_mod, issue):
    upkeep = mock.Mock()
    f = upkeep_mod.RedmineUpkeep.FilterMergedOpen
    assert f.preselect(upkeep, issue) is False
    upkeep._is_pr_head_merged.assert_not_called()


@pytest.mark.parametrize("result", [True, False])
def test_preselect_delegates_valid_pr_id(upkeep_mod, result):
    upkeep = mock.Mock()
    upkeep._is_pr_head_merged.return_value = result
    f = upkeep_mod.RedmineUpkeep.FilterMergedOpen
    assert f.preselect(upkeep, _issue("12345")) is result
    upkeep._is_pr_head_merged.assert_called_once_with(12345)


def test_preselect_with_real_repository(make_upkeep, git_mocks, upkeep_mod):
    upkeep = make_upkeep()
    f = upkeep_mod.RedmineUpkeep.FilterMergedOpen
    assert f.preselect(upkeep, _issue("100")) is True
    assert f.preselect(upkeep, _issue("103")) is False
    assert f.preselect(upkeep, _issue("104")) is False
    assert f.preselect(upkeep, _issue("106")) is False
    git_mocks.fetch.assert_not_called()


# Filter defaults

def test_filter_defaults(upkeep_mod):
    base = upkeep_mod.RedmineUpkeep.Filter
    assert base.PRESELECT is False
    assert base.preselect(mock.Mock(), _issue("1")) is True


def test_existing_filters_do_not_preselect(upkeep_mod):
    for name in ("FilterMerged", "FilterUnresolvedMerged", "FilterReleased"):
        f = getattr(upkeep_mod.RedmineUpkeep, name)
        assert f.PRESELECT is False


# _execute_filters

def _make_filter(upkeep_mod, name, preselect, query_sets, accept=None,
                 github_api=False):
    attrs = {
        "NAME": name,
        "PRIORITY": 1,
        "PRESELECT": preselect,
        "get_filters": staticmethod(lambda: iter([dict(q) for q in query_sets])),
        "requires_github_api": staticmethod(lambda: github_api),
    }
    if accept is not None:
        attrs["preselect"] = staticmethod(lambda upkeep, issue: accept(issue))
    return type(name, (upkeep_mod.RedmineUpkeep.Filter,), attrs)


def _executor(upkeep_mod, filters, limit, results):
    """
    Make a RedmineUpkeep for _execute_filters(). Each Redmine query
    returns the next list from results.
    """
    upkeep = upkeep_mod.RedmineUpkeep.__new__(upkeep_mod.RedmineUpkeep)
    upkeep.R = mock.Mock()
    upkeep.R.issue.filter.side_effect = [list(r) for r in results]
    upkeep.project_id = 1
    upkeep.limit = limit
    upkeep.filters = filters
    upkeep.filter_name = None
    upkeep._process_issue_transformations = mock.Mock()
    return upkeep


def _issues(*ids):
    return [SimpleNamespace(id=i) for i in ids]


def _processed(upkeep):
    return [c.args[0].id for c in upkeep._process_issue_transformations.call_args_list]


def test_execute_preselect_filter_query_has_no_limit(upkeep_mod):
    f = _make_filter(upkeep_mod, "Pre", True, [{"status_id": "1"}],
                     accept=lambda issue: True)
    upkeep = _executor(upkeep_mod, [f], 10, [_issues(1, 2)])
    upkeep._execute_filters()
    query = upkeep.R.issue.filter.call_args.kwargs
    assert "limit" not in query
    assert query["status_id"] == "1"
    assert _processed(upkeep) == [1, 2]


def test_execute_preselect_rejected_issues_not_processed(upkeep_mod):
    f = _make_filter(upkeep_mod, "Pre", True, [{"status_id": "1"}],
                     accept=lambda issue: issue.id % 2 == 0)
    upkeep = _executor(upkeep_mod, [f], 10, [_issues(1, 2, 3, 4, 5)])
    upkeep._execute_filters()
    assert _processed(upkeep) == [2, 4]


def test_execute_preselect_rejected_issues_do_not_consume_limit(upkeep_mod):
    f = _make_filter(upkeep_mod, "Pre", True, [{"status_id": "1"}],
                     accept=lambda issue: issue.id % 2 == 0)
    upkeep = _executor(upkeep_mod, [f], 2,
                       [_issues(1, 3, 5, 7, 2, 9, 4, 6, 8)])
    upkeep._execute_filters()
    # Rejected issues 1, 3, 5, 7 and 9 do not count; stop after 2 and 4.
    assert _processed(upkeep) == [2, 4]


def test_execute_preselect_stops_at_limit_across_queries(upkeep_mod):
    f = _make_filter(upkeep_mod, "Pre", True,
                     [{"status_id": "1"}, {"status_id": "2"}],
                     accept=lambda issue: issue.id != 0)
    upkeep = _executor(upkeep_mod, [f], 2,
                       [_issues(0, 1, 2, 3), _issues(4, 5)])
    upkeep._execute_filters()
    assert _processed(upkeep) == [1, 2]
    # The limit is reached, so the second query does not run.
    assert upkeep.R.issue.filter.call_count == 1


def test_execute_preselect_limit_carries_to_next_query(upkeep_mod):
    f = _make_filter(upkeep_mod, "Pre", True,
                     [{"status_id": "1"}, {"status_id": "2"}],
                     accept=lambda issue: issue.id % 2 == 0)
    upkeep = _executor(upkeep_mod, [f], 3,
                       [_issues(1, 2, 3), _issues(5, 4, 6, 8)])
    upkeep._execute_filters()
    assert _processed(upkeep) == [2, 4, 6]
    assert upkeep.R.issue.filter.call_count == 2
    for c in upkeep.R.issue.filter.call_args_list:
        assert "limit" not in c.kwargs


def test_execute_normal_filter_query_has_limit(upkeep_mod):
    f = _make_filter(upkeep_mod, "Normal", False, [{"status_id": "3"}])
    upkeep = _executor(upkeep_mod, [f], 10, [_issues(1, 2, 3)])
    upkeep._execute_filters()
    query = upkeep.R.issue.filter.call_args.kwargs
    assert query["limit"] == 10
    assert query["status_id"] == "3"
    assert _processed(upkeep) == [1, 2, 3]


def test_execute_normal_filter_ignores_preselect(upkeep_mod):
    reject_all = mock.Mock(return_value=False)
    f = _make_filter(upkeep_mod, "Normal", False, [{"status_id": "3"}],
                     accept=reject_all)
    upkeep = _executor(upkeep_mod, [f], 10, [_issues(1, 2)])
    upkeep._execute_filters()
    assert _processed(upkeep) == [1, 2]
    reject_all.assert_not_called()


def test_execute_mixed_filters_share_limit(upkeep_mod):
    pre = _make_filter(upkeep_mod, "Pre", True, [{"status_id": "1"}],
                       accept=lambda issue: issue.id > 10)
    normal = _make_filter(upkeep_mod, "Normal", False, [{"status_id": "3"}])
    upkeep = _executor(upkeep_mod, [pre, normal], 3,
                       [_issues(1, 11, 2, 12), _issues(21, 22, 23)])
    upkeep._execute_filters()
    calls = upkeep.R.issue.filter.call_args_list
    assert "limit" not in calls[0].kwargs
    # Two issues were processed, so one remains for the normal filter.
    assert calls[1].kwargs["limit"] == 1
    assert _processed(upkeep) == [11, 12, 21]


def test_execute_preselect_filter_stops_when_rate_limited(upkeep_mod):
    accept = mock.Mock(return_value=True)
    f = _make_filter(upkeep_mod, "Pre", True, [{"status_id": "1"}],
                     accept=accept, github_api=True)
    upkeep = _executor(upkeep_mod, [f], 10, [_issues(1, 2, 3)])
    with mock.patch.object(upkeep_mod.RedmineUpkeep, "GITHUB_RATE_LIMITED", True):
        upkeep._execute_filters()
    assert upkeep_mod.RedmineUpkeep.GITHUB_RATE_LIMITED is False
    accept.assert_not_called()
    assert _processed(upkeep) == []
