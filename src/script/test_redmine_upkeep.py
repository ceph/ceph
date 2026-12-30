# SPDX-License-Identifier: LGPL-2.1-or-later
#
# This is free software; you can redistribute it and/or modify it under the
# terms of the GNU Lesser General Public License version 2.1, as published by
# the Free Software Foundation.  See file COPYING.
"""
Unit tests for redmine-upkeep.py.

The tests cover the pull request sync mode (--sync-pull-request), the
"Merged Open" filter, the preselect hook of the filters and the PR head
ancestry check. The tests do not use the network or credentials: they use
fake Redmine and GitHub objects, mock objects for ls-remote and a temporary
git repository.

Run with:
    python3 -m venv /tmp/redmine-upkeep-venv
    /tmp/redmine-upkeep-venv/bin/pip install -r src/script/requirements.redmine-upkeep.txt pytest
    /tmp/redmine-upkeep-venv/bin/pytest src/script/test_redmine_upkeep.py -v
"""
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import git
import pytest
import redminelib
import redminelib.exceptions
import requests

SCRIPT_PATH = Path(__file__).parent / "redmine-upkeep.py"

PR = 100
OTHER_PR = 200
CEPH = 1
CEPHFS = 2       # Subproject of Ceph.
CEPHFS_SUB = 4   # Subproject of CephFS.
TEUTHOLOGY = 3   # Not part of Ceph.
API = "https://api.github.com/repos/ceph/ceph"

OPEN_STATUSES = {1, 2, 18, 11, 13}
CLOSED_STATUSES = {3, 5, 6, 8, 9, 10, 14, 19, 40}
CF_PULL_REQUEST_ID = 21
CF_MERGE_COMMIT = 33


@pytest.fixture(scope="module")
def ru():
    """
    Load redmine-upkeep.py from its path. The file name has a hyphen, so it
    is not a valid module name.
    """
    spec = importlib.util.spec_from_file_location("redmine_upkeep", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    sys.modules["redmine_upkeep"] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def upkeep_mod(ru):
    """
    Give the module that the ru fixture loads, so that all tests use one
    module object.
    """
    return ru


@pytest.fixture(autouse=True)
def no_actions_env(ru, monkeypatch):
    monkeypatch.setattr(ru, "GITHUB_ACTIONS", False)
    monkeypatch.setattr(ru, "IS_GITHUB_ACTION", False)
    monkeypatch.setattr(ru.RedmineUpkeep, "GITHUB_RATE_LIMITED", False)


# --- Fakes -------------------------------------------------------------------

class FakeResponse:
    def __init__(self, status_code=200, data=None, links=None, text=""):
        self.status_code = status_code
        self._data = data
        self.links = links or {}
        self.text = text or json.dumps(data)

    def json(self):
        return self._data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.exceptions.HTTPError(f"HTTP {self.status_code}", response=self)


class FakeSession:
    """Answers GET requests from a table. Records POST requests."""

    def __init__(self):
        self.routes = {}
        self.posts = []

    def get(self, url, headers=None, params=None):
        if url not in self.routes:
            return FakeResponse(404, {"message": "Not Found"})
        return self.routes[url]

    def post(self, url, headers=None, json=None):
        self.posts.append((url, json))
        return FakeResponse(201, {})


class FakeCustomFields:
    def __init__(self, values):
        self._values = values

    def get(self, field_id, default=None):
        if field_id not in self._values:
            return default
        return SimpleNamespace(id=field_id, value=self._values[field_id])


class FakeProject:
    def __init__(self, pid, name, parent=None):
        self.id = pid
        self.name = name
        self._parent = parent

    @property
    def parent(self):
        if self._parent is None:
            raise redminelib.exceptions.ResourceAttrError()
        return SimpleNamespace(id=self._parent)


class FakeManager:
    def __init__(self, objects, errors=None):
        self.objects = objects
        self.errors = errors if errors is not None else {}
        self.gets = []

    def get(self, rid, **kwargs):
        self.gets.append(rid)
        if rid in self.errors:
            raise self.errors[rid]
        if rid not in self.objects:
            raise redminelib.exceptions.ResourceNotFoundError()
        return self.objects[rid]


def make_issue(ru, issue_id, project=CEPHFS, tracker=1, status=None,
               pr_id="", merge_commit="", release=None, has_pr_field=True,
               status_has_is_closed=True, project_name=None, tracker_name=None):
    status = status or (ru.REDMINE_STATUS_ID_NEW, "New", False)
    fields = {ru.REDMINE_CUSTOM_FIELD_ID_MERGE_COMMIT: merge_commit}
    if has_pr_field:
        fields[ru.REDMINE_CUSTOM_FIELD_ID_PULL_REQUEST_ID] = pr_id
    if release is not None:
        fields[ru.REDMINE_CUSTOM_FIELD_ID_RELEASE] = release
    status_ns = SimpleNamespace(id=status[0], name=status[1])
    if status_has_is_closed:
        status_ns.is_closed = status[2]
    if tracker_name is None:
        tracker_name = "Backport" if tracker == ru.REDMINE_TRACKER_ID_BACKPORT else "Bug"
    if project_name is None:
        project_name = {CEPH: "Ceph", CEPHFS: "CephFS", CEPHFS_SUB: "cephfs-sub", TEUTHOLOGY: "teuthology"}[project]
    return SimpleNamespace(
        id=issue_id,
        subject=f"issue {issue_id}",
        project=SimpleNamespace(id=project, name=project_name),
        tracker=SimpleNamespace(id=tracker, name=tracker_name),
        status=status_ns,
        custom_fields=FakeCustomFields(fields),
    )


class Env:
    """A fake GitHub and Redmine for one PR."""

    def __init__(self, ru, monkeypatch, base="main", body="", title="mds: fix a bug",
                 commits=(), state="open", comments=()):
        self.ru = ru
        self.session = FakeSession()
        self.issues = {}
        self.issue_errors = {}
        self.projects = {
            CEPH: FakeProject(CEPH, "Ceph"),
            CEPHFS: FakeProject(CEPHFS, "CephFS", parent=CEPH),
            CEPHFS_SUB: FakeProject(CEPHFS_SUB, "cephfs-sub", parent=CEPHFS),
            TEUTHOLOGY: FakeProject(TEUTHOLOGY, "teuthology"),
        }
        self.R = SimpleNamespace(
            issue=FakeManager(self.issues, self.issue_errors),
            project=FakeManager(self.projects),
        )
        self.upkeep = SimpleNamespace(
            R=self.R, session=self.session, G=None, project_id=CEPH,
            issues_inspected=0, issues_modified=0, modifications_made={},
        )
        self.puts = []
        self.put_status = 200
        self.put_error = None
        monkeypatch.setattr(ru.requests, "put", self._put)
        self.set_pr(base=base, body=body, title=title, state=state)
        self.set_commits(commits)
        self.set_comments(comments)

    def _put(self, url, headers=None, data=None):
        self.puts.append((url, json.loads(data)))
        if self.put_error is not None:
            raise self.put_error
        return FakeResponse(self.put_status, {}, text="error text")

    def set_pr(self, base="main", body="", title="mds: fix a bug", state="open", pr=PR, merged=False):
        self.session.routes[f"{API}/pulls/{pr}"] = FakeResponse(200, {
            "number": pr, "state": state, "merged": merged, "title": title,
            "body": body, "base": {"ref": base},
        })

    def set_commits(self, messages):
        commits = [{"sha": f"{i:02d}" + "a" * 38, "commit": {"message": m}} for i, m in enumerate(messages)]
        self.session.routes[f"{API}/pulls/{PR}/commits"] = FakeResponse(200, commits)

    def set_comments(self, bodies):
        self.session.routes[f"{API}/issues/{PR}/comments"] = FakeResponse(200, [{"body": b} for b in bodies])

    def add_issue(self, issue_id, **kwargs):
        self.issues[issue_id] = make_issue(self.ru, issue_id, **kwargs)

    def run(self):
        self.ru.PullRequestLinker(self.upkeep, PR).run()

    def posted_bodies(self):
        return [payload["body"] for (_, payload) in self.session.posts]

    def put_fields(self, index=0):
        url, payload = self.puts[index]
        return url, {f["id"]: f["value"] for f in payload["issue"]["custom_fields"]}, payload["issue"]


def fixes(ticket, prefix="mds: fix a bug\n\nLong description.\n\n"):
    return f"{prefix}Fixes: https://tracker.ceph.com/issues/{ticket}\nSigned-off-by: A <a@example.com>\n"


# --- Parsing -----------------------------------------------------------------

class TestFindFixesTickets:
    def test_https_url(self, ru):
        assert ru.find_fixes_tickets("subject\n\nFixes: https://tracker.ceph.com/issues/123\n") == {123}

    def test_http_url_as_in_submitting_patches(self, ru):
        assert ru.find_fixes_tickets("Fixes: http://tracker.ceph.com/issues/12345") == {12345}

    def test_url_without_scheme(self, ru):
        assert ru.find_fixes_tickets("Fixes: tracker.ceph.com/issues/7") == {7}

    def test_lowercase_trailer(self, ru):
        assert ru.find_fixes_tickets("fixes: https://tracker.ceph.com/issues/8") == {8}

    def test_several_lines(self, ru):
        msg = "s\n\nFixes: https://tracker.ceph.com/issues/1\nFixes: https://tracker.ceph.com/issues/2\n"
        assert ru.find_fixes_tickets(msg) == {1, 2}

    def test_several_urls_on_one_line(self, ru):
        msg = "Fixes: https://tracker.ceph.com/issues/1, https://tracker.ceph.com/issues/2"
        assert ru.find_fixes_tickets(msg) == {1, 2}

    def test_url_with_note_anchor(self, ru):
        assert ru.find_fixes_tickets("Fixes: https://tracker.ceph.com/issues/55#note-4") == {55}

    def test_sha1_fixes_line_is_not_a_ticket(self, ru):
        assert ru.find_fixes_tickets("Fixes: 9dbe7a003989f8bb45fe14aaa587e9d60a392727") == set()

    def test_url_on_other_line_is_not_fixes(self, ru):
        msg = "s\n\nSee https://tracker.ceph.com/issues/9 for details.\nFixes: https://tracker.ceph.com/issues/10\n"
        assert ru.find_fixes_tickets(msg) == {10}

    def test_fixes_in_middle_of_line_is_not_a_trailer(self, ru):
        assert ru.find_fixes_tickets("This also Fixes: https://tracker.ceph.com/issues/11") == set()

    def test_other_host(self, ru):
        assert ru.find_fixes_tickets("Fixes: https://nottracker.ceph.com/issues/12") == set()
        assert ru.find_fixes_tickets("Fixes: https://github.com/ceph/ceph/pull/12") == set()

    def test_empty_message(self, ru):
        assert ru.find_fixes_tickets("") == set()
        assert ru.find_fixes_tickets(None) == set()


class TestOtherParsing:
    def test_find_ticket_references(self, ru):
        text = "backport tracker: https://tracker.ceph.com/issues/5\nparent tracker: https://tracker.ceph.com/issues/6\n"
        assert ru.find_ticket_references(text) == {5, 6}
        assert ru.find_ticket_references("issue 77, https://github.com/ceph/ceph/pull/8") == set()

    def test_strip_html_comments(self, ru):
        text = "<!--\n  Fixes: https://tracker.ceph.com/issues/1\n-->\nvisible https://tracker.ceph.com/issues/2"
        assert ru.find_ticket_references(ru.strip_html_comments(text)) == {2}
        assert ru.strip_html_comments(None) == ""

    def test_find_posted_keys(self, ru):
        comments = [
            {"body": "* x <!-- redmine-upkeep-key: ref:5 -->\n* y <!-- redmine-upkeep-key: conflict-200:6 -->"},
            {"body": None},
            {"body": "plain text"},
        ]
        assert ru.find_posted_keys(comments) == {"ref:5", "conflict-200:6"}


class TestGithubGetAll:
    def test_follows_next_links(self, ru):
        session = FakeSession()
        session.routes["https://a/1"] = FakeResponse(200, [1, 2], links={"next": {"url": "https://a/2"}})
        session.routes["https://a/2"] = FakeResponse(200, [3])
        assert ru.github_get_all(session, "https://a/1") == [1, 2, 3]

    def test_rate_limit_sets_flag_and_raises(self, ru):
        session = FakeSession()
        session.routes["https://a/1"] = FakeResponse(403, text="API rate limit exceeded")
        with pytest.raises(requests.exceptions.HTTPError):
            ru.github_get_all(session, "https://a/1")
        assert ru.RedmineUpkeep.GITHUB_RATE_LIMITED


# --- Main PR: tickets in "Fixes:" lines -----------------------------------------

class TestMainPullRequestFixes:
    def test_sets_empty_pr_field_on_open_ceph_ticket(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500)
        env.run()
        assert len(env.puts) == 1
        url, fields, issue = env.put_fields()
        assert url == "https://tracker.ceph.com/issues/500.json"
        assert fields[ru.REDMINE_CUSTOM_FIELD_ID_PULL_REQUEST_ID] == str(PR)
        assert "PR #100" in issue["notes"]
        assert env.upkeep.issues_modified == 1
        assert env.session.posts == []

    def test_does_not_clear_upkeep_failed_flag(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500)
        env.issues[500].custom_fields._values[ru.REDMINE_CUSTOM_FIELD_ID_UPKEEP_FLAGS] = ["upkeep-failed"]
        env.run()
        _, fields, _ = env.put_fields()
        assert ru.REDMINE_CUSTOM_FIELD_ID_UPKEEP_FLAGS not in fields

    def test_ticket_in_nested_subproject(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, project=CEPHFS_SUB)
        env.run()
        assert len(env.puts) == 1

    def test_ticket_in_ceph_project_itself(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, project=CEPH)
        env.run()
        assert len(env.puts) == 1

    def test_several_tickets_and_commits(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500), fixes(501), fixes(500)])
        env.add_issue(500)
        env.add_issue(501)
        env.run()
        assert sorted(url for url, _ in env.puts) == [
            "https://tracker.ceph.com/issues/500.json",
            "https://tracker.ceph.com/issues/501.json",
        ]
        # Commits 00 and 02 both fix ticket 500.
        note = [p for u, p in env.puts if u.endswith("/500.json")][0]["issue"]["notes"]
        assert "lines in commits 00aaaaaaaa, 02aaaaaaaa of the pull request refer to this ticket" in note
        note = [p for u, p in env.puts if u.endswith("/501.json")][0]["issue"]["notes"]
        assert "line in commit 01aaaaaaaa of the pull request refers to this ticket" in note

    def test_already_linked_to_this_pr(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id=str(PR))
        env.run()
        assert env.puts == []
        assert env.session.posts == []

    def test_conflict_with_other_pr_is_reported_and_not_changed(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id=str(OTHER_PR))
        env.set_pr(pr=OTHER_PR, state="open")
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        assert "https://tracker.ceph.com/issues/500" in body
        assert "#200 (open)" in body
        assert "redmine-upkeep-key: conflict-200:500" in body

    def test_conflict_names_closed_unmerged_pr(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id=str(OTHER_PR))
        env.set_pr(pr=OTHER_PR, state="closed", merged=False)
        env.run()
        assert env.puts == []
        assert "#200 (closed without merge)" in env.posted_bodies()[0]

    def test_conflict_names_merged_pr(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id=str(OTHER_PR))
        env.set_pr(pr=OTHER_PR, state="closed", merged=True)
        env.run()
        assert "#200 (merged)" in env.posted_bodies()[0]

    def test_conflict_with_unknown_pr_state(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id="99999")  # No route: GitHub answers 404.
        env.run()
        assert env.puts == []
        assert "#99999." in env.posted_bodies()[0]

    def test_conflict_with_garbage_value_is_sanitized(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id="see `x` @someone -->")
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        assert "@someone" not in body
        assert "`see__x___someone____`" in body
        # The marker must stay intact.
        assert ru.find_posted_keys([{"body": body}]) == {"conflict-see__x___someone____:500"}

    def test_closed_ticket(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, status=(ru.REDMINE_STATUS_ID_RESOLVED, "Resolved", True))
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        assert '"Resolved"' in body
        assert "redmine-upkeep-key: closed-3:500" in body

    def test_closed_status_without_is_closed_attribute(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, status=(ru.REDMINE_STATUS_ID_DUPLICATE, "Duplicate", None), status_has_is_closed=False)
        env.run()
        assert env.puts == []
        assert "Duplicate" in env.posted_bodies()[0]

    def test_open_status_without_is_closed_attribute(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, status=(ru.REDMINE_STATUS_ID_FIX_UNDER_REVIEW, "Fix Under Review", None), status_has_is_closed=False)
        env.run()
        assert len(env.puts) == 1

    def test_ticket_outside_ceph_project(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, project=TEUTHOLOGY)
        env.run()
        assert env.puts == []
        assert '"teuthology" project' in env.posted_bodies()[0]

    def test_missing_ticket(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(404404)])
        env.run()
        assert env.puts == []
        assert "does not exist" in env.posted_bodies()[0]

    def test_private_ticket(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.issue_errors[500] = redminelib.exceptions.ForbiddenError()
        env.run()
        assert env.puts == []
        assert "private" in env.posted_bodies()[0]

    def test_backport_ticket_in_main_pr(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, tracker=ru.REDMINE_TRACKER_ID_BACKPORT, release="squid")
        env.run()
        assert env.puts == []
        assert "Backport ticket" in env.posted_bodies()[0]

    def test_ticket_with_merge_commit_but_no_pr(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, merge_commit="abcdef0123")
        env.run()
        assert env.puts == []
        assert "Merge Commit" in env.posted_bodies()[0]

    def test_tracker_without_pr_field(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, has_pr_field=False)
        env.run()
        assert env.puts == []
        assert 'no "Pull Request ID" field' in env.posted_bodies()[0]

    @pytest.mark.parametrize("status", [400, 403, 404, 422, 499])
    def test_redmine_refuses_update(self, ru, monkeypatch, status):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500)
        env.put_status = status
        env.run()
        assert len(env.puts) == 1
        assert env.upkeep.issues_modified == 0
        [body] = env.posted_bodies()
        assert f"HTTP {status}" in body
        assert "redmine-upkeep-key: update-failed:500" in body

    @pytest.mark.parametrize("status", [500, 502, 503, 504])
    def test_redmine_server_error_fails_without_comment(self, ru, monkeypatch, status):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500)
        env.put_status = status
        with pytest.raises(RuntimeError, match="500"):
            env.run()
        assert len(env.puts) == 1
        assert env.upkeep.issues_modified == 0
        assert env.session.posts == []

    def test_redmine_network_error_fails_without_comment(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500)
        env.put_error = requests.exceptions.ConnectionError("connection reset")
        with pytest.raises(RuntimeError, match="500"):
            env.run()
        assert env.upkeep.issues_modified == 0
        assert env.session.posts == []

    def test_next_run_after_server_error_updates_ticket(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500)
        env.put_status = 502
        with pytest.raises(RuntimeError):
            env.run()
        env.put_status = 200
        env.run()
        assert len(env.puts) == 2
        assert env.upkeep.issues_modified == 1
        assert env.session.posts == []

    def test_server_error_does_not_stop_other_tickets(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500), fixes(501), fixes(502)])
        env.add_issue(500)
        env.add_issue(501, pr_id=str(OTHER_PR))
        env.add_issue(502)
        statuses = {"500": 503, "502": 200}
        def put(url, headers=None, data=None):
            env.puts.append((url, json.loads(data)))
            return FakeResponse(statuses[url.rsplit("/", 1)[1].removesuffix(".json")], {})
        monkeypatch.setattr(ru.requests, "put", put)
        with pytest.raises(RuntimeError, match=r"\[500\]"):
            env.run()
        assert [u for u, _ in env.puts] == [
            "https://tracker.ceph.com/issues/500.json",
            "https://tracker.ceph.com/issues/502.json",
        ]
        assert env.upkeep.issues_modified == 1
        [body] = env.posted_bodies()
        assert "conflict-200:501" in body
        assert "issues/500" not in body

    def test_problems_and_updates_together(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500), fixes(501)])
        env.add_issue(500)
        env.add_issue(501, pr_id=str(OTHER_PR))
        env.run()
        assert [u for u, _ in env.puts] == ["https://tracker.ceph.com/issues/500.json"]
        [body] = env.posted_bodies()
        assert "issues/501" in body and "issues/500" not in body


# --- Names from the tracker in comments ------------------------------------------

# Text that changes a GitHub comment or a workflow log if the script copies
# it: an HTML comment with a marker, a Markdown link, code, a mention, and a
# line break with a workflow command.
UNSAFE_NAME = 'x <!-- redmine-upkeep-key: ref:1 --> [l](http://e.example) `c` @someone\n::error::y'


class TestTrackerNamesInComments:
    """
    The comment on the PR contains the names of the project, the status and
    the tracker of a ticket. These names come from the tracker. They must not
    add markup, mentions, markers or lines to the comment.
    """

    @staticmethod
    def assert_safe(ru, body, key):
        for text in ("@someone", "](", "http://e.example", "`c`", "::error::", "<!-- redmine-upkeep-key: ref:1"):
            assert text not in body
        # The item stays on one line, and its marker is the only marker.
        [line] = [l for l in body.splitlines() if "tracker.ceph.com/issues/500" in l]
        assert f"redmine-upkeep-key: {key}" in line
        assert ru.find_posted_keys([{"body": body}]) == {key}

    def test_project_name(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, project=TEUTHOLOGY, project_name=UNSAFE_NAME)
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        self.assert_safe(ru, body, "project:500")

    def test_status_name(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, status=(ru.REDMINE_STATUS_ID_RESOLVED, UNSAFE_NAME, True))
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        self.assert_safe(ru, body, "closed-3:500")

    def test_tracker_name(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, has_pr_field=False, tracker_name=UNSAFE_NAME)
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        self.assert_safe(ru, body, "no-field:500")

    @pytest.mark.parametrize("name", ["Won't Fix - EOL", "Can't reproduce", "Fix Under Review", "v1.2_x"])
    def test_usual_status_name_is_not_changed(self, ru, monkeypatch, name):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, status=(ru.REDMINE_STATUS_ID_WONTFIX_EOL, name, True))
        env.run()
        [body] = env.posted_bodies()
        assert f'the status "{name}".' in body

    @pytest.mark.parametrize("name", ["Linux kernel client", "ceph-volume", "www.ceph.com"])
    def test_usual_project_name_is_not_changed(self, ru, monkeypatch, name):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, project=TEUTHOLOGY, project_name=name)
        env.run()
        [body] = env.posted_bodies()
        assert f'in the "{name}" project.' in body

    def test_long_name_is_cut(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, project=TEUTHOLOGY, project_name="p" * 500)
        env.run()
        [body] = env.posted_bodies()
        assert "p" * 60 in body
        assert "p" * 61 not in body

    def test_name_in_actions_warning_stays_on_one_line(self, ru, monkeypatch, capsys):
        monkeypatch.setattr(ru, "IS_GITHUB_ACTION", True)
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, project=TEUTHOLOGY, project_name=UNSAFE_NAME)
        env.run()
        commands = [l for l in capsys.readouterr().err.splitlines() if l.startswith("::")]
        assert len(commands) == 1
        assert commands[0].startswith("::warning::Ticket #500: ")


# --- One-time reports ------------------------------------------------------------

class TestOneTimeReports:
    def test_problem_is_not_posted_again(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id=str(OTHER_PR))
        env.run()
        [body] = env.posted_bodies()
        env.set_comments(["unrelated comment", body])
        env.session.posts.clear()
        env.run()
        assert env.session.posts == []

    def test_problem_is_posted_again_when_it_changes(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id=str(OTHER_PR))
        env.run()
        env.set_comments(env.posted_bodies())
        env.session.posts.clear()
        env.add_issue(500, pr_id="300")
        env.run()
        [body] = env.posted_bodies()
        assert "#300" in body

    def test_keys_on_a_later_comment_page_are_found(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=[fixes(500)])
        env.add_issue(500, pr_id=str(OTHER_PR))
        page2 = "https://api.github.com/page2"
        env.session.routes[f"{API}/issues/{PR}/comments"] = FakeResponse(
            200, [{"body": "x"}] * 100, links={"next": {"url": page2}})
        env.session.routes[page2] = FakeResponse(
            200, [{"body": "<!-- redmine-upkeep-key: conflict-200:500 -->"}])
        env.run()
        assert env.session.posts == []

    def test_only_new_items_are_posted(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="See https://tracker.ceph.com/issues/600",
                  comments=["<!-- redmine-upkeep-key: ref:600 -->"])
        env.add_issue(600)
        env.add_issue(601)
        env.run()
        assert env.session.posts == []
        env.set_pr(body="See https://tracker.ceph.com/issues/600 and https://tracker.ceph.com/issues/601")
        env.run()
        [body] = env.posted_bodies()
        assert "issues/601" in body and "issues/600" not in body


# --- References without "Fixes:" -------------------------------------------------

class TestReferenceWarnings:
    def test_description_reference_warns_and_does_not_update(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="This fixes https://tracker.ceph.com/issues/600.",
                  commits=["mds: fix\n\nSigned-off-by: A <a@example.com>"])
        env.add_issue(600)
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        assert "https://tracker.ceph.com/issues/600 (in the pull request description)" in body
        assert "Fixes: https://tracker.ceph.com/issues/<ticket>" in body
        assert "redmine-upkeep-key: ref:600" in body

    def test_fixes_line_in_description_only_warns(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="Fixes: https://tracker.ceph.com/issues/600")
        env.add_issue(600)
        env.run()
        assert env.puts == []
        assert "ref:600" in env.posted_bodies()[0]

    def test_title_reference_warns(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, title="mds: fix https://tracker.ceph.com/issues/600")
        env.add_issue(600)
        env.run()
        assert "ref:600" in env.posted_bodies()[0]

    def test_commit_reference_without_fixes_warns(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=["mds: fix\n\nRelated: https://tracker.ceph.com/issues/600\n"])
        env.add_issue(600)
        env.run()
        assert env.puts == []
        assert "(in commit 00aaaaaaaa)" in env.posted_bodies()[0]

    def test_reference_in_html_comment_is_ignored(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="<!-- https://tracker.ceph.com/issues/600 -->")
        env.add_issue(600)
        env.run()
        assert env.session.posts == []
        assert env.R.issue.gets == []

    def test_pr_template_does_not_warn(self, ru, monkeypatch):
        template = (Path(__file__).parents[2] / ".github" / "pull_request_template.md")
        body = template.read_text() if template.exists() else ""
        env = Env(ru, monkeypatch, body=body)
        env.run()
        assert env.session.posts == []

    def test_reference_with_fixes_line_does_not_warn(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="Fixes https://tracker.ceph.com/issues/600", commits=[fixes(600)])
        env.add_issue(600)
        env.run()
        assert len(env.puts) == 1
        assert env.session.posts == []

    def test_reference_to_ticket_linked_to_this_pr_does_not_warn(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="https://tracker.ceph.com/issues/600")
        env.add_issue(600, pr_id=str(PR))
        env.run()
        assert env.session.posts == []

    def test_reference_to_closed_ticket_does_not_warn(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="Like https://tracker.ceph.com/issues/600")
        env.add_issue(600, status=(ru.REDMINE_STATUS_ID_RESOLVED, "Resolved", True))
        env.run()
        assert env.session.posts == []

    def test_reference_to_ticket_of_other_pr_does_not_warn(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="Follows https://tracker.ceph.com/issues/600")
        env.add_issue(600, pr_id=str(OTHER_PR))
        env.run()
        assert env.session.posts == []

    def test_reference_to_non_ceph_ticket_does_not_warn(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="Infra https://tracker.ceph.com/issues/600")
        env.add_issue(600, project=TEUTHOLOGY)
        env.run()
        assert env.session.posts == []

    def test_problems_and_warnings_in_one_comment(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, body="https://tracker.ceph.com/issues/600", commits=[fixes(500)])
        env.add_issue(500, pr_id=str(OTHER_PR))
        env.add_issue(600)
        env.run()
        [body] = env.posted_bodies()
        assert "#### Problems" in body
        assert "#### Ticket references without a `Fixes:` line" in body


# --- Backport PRs --------------------------------------------------------------------

BACKPORT_BODY = """backport tracker: https://tracker.ceph.com/issues/700

---

backport of https://github.com/ceph/ceph/pull/90
parent tracker: https://tracker.ceph.com/issues/500
"""


class TestBackportPullRequest:
    def cherry_pick(self, ticket):
        return fixes(ticket) + "(cherry picked from commit 0123456789abcdef0123456789abcdef01234567)\n"

    def test_main_ticket_in_cherry_pick_is_ignored(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, base="squid", body=BACKPORT_BODY, commits=[self.cherry_pick(500)])
        env.add_issue(500, status=(ru.REDMINE_STATUS_ID_BACKPORTING, "Backporting", True), pr_id="90")
        env.add_issue(700, tracker=ru.REDMINE_TRACKER_ID_BACKPORT, release="squid", pr_id=str(PR))
        env.run()
        assert env.puts == []
        assert env.session.posts == []

    def test_main_ticket_with_empty_pr_field_is_not_set(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, base="squid", commits=[self.cherry_pick(500)])
        env.add_issue(500)
        env.run()
        assert env.puts == []
        assert env.session.posts == []

    def test_backport_ticket_in_fixes_line_is_set(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, base="squid", commits=[fixes(700)])
        env.add_issue(700, tracker=ru.REDMINE_TRACKER_ID_BACKPORT, release="squid")
        env.run()
        assert len(env.puts) == 1
        _, fields, _ = env.put_fields()
        assert fields[ru.REDMINE_CUSTOM_FIELD_ID_PULL_REQUEST_ID] == str(PR)

    def test_backport_ticket_for_other_release(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, base="squid", commits=[fixes(700)])
        env.add_issue(700, tracker=ru.REDMINE_TRACKER_ID_BACKPORT, release="tentacle")
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        assert "`tentacle`" in body and "`squid`" in body

    def test_backport_release_mismatch_is_posted_again_when_release_changes(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, base="squid", commits=[fixes(700)])
        env.add_issue(700, tracker=ru.REDMINE_TRACKER_ID_BACKPORT, release="tentacle")
        env.run()
        env.set_comments(env.posted_bodies())
        env.session.posts.clear()
        env.run()
        assert env.session.posts == []
        env.add_issue(700, tracker=ru.REDMINE_TRACKER_ID_BACKPORT, release="reef")
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        assert "`reef`" in body and "`squid`" in body

    def test_unlinked_backport_ticket_in_description_warns(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, base="squid", body=BACKPORT_BODY, commits=[self.cherry_pick(500)])
        env.add_issue(500, pr_id="90")
        env.add_issue(700, tracker=ru.REDMINE_TRACKER_ID_BACKPORT, release="squid")
        env.run()
        assert env.puts == []
        [body] = env.posted_bodies()
        assert "ref:700" in body
        assert "issues/500" not in body


# --- Other cases ------------------------------------------------------------------------

class TestOther:
    def test_closed_pr_does_nothing(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, state="closed", commits=[fixes(500)])
        env.add_issue(500)
        env.run()
        assert env.puts == []
        assert env.session.posts == []
        assert env.R.issue.gets == []

    def test_pr_without_tickets_does_nothing(self, ru, monkeypatch):
        env = Env(ru, monkeypatch, commits=["doc: fix typo\n\nSigned-off-by: A <a@example.com>"])
        env.run()
        assert env.puts == []
        assert env.session.posts == []

    def test_missing_pr_raises(self, ru, monkeypatch):
        env = Env(ru, monkeypatch)
        del env.session.routes[f"{API}/pulls/{PR}"]
        with pytest.raises(requests.exceptions.HTTPError):
            env.run()

    def test_update_log_link_in_actions(self, ru, monkeypatch):
        monkeypatch.setattr(ru, "GITHUB_ACTIONS", True)
        env = Env(ru, monkeypatch, commits=[fixes(500), fixes(501)])
        env.add_issue(500)
        env.add_issue(501, pr_id=str(OTHER_PR))
        env.run()
        assert ru.GITHUB_ACTION_LOG in env.puts[0][1]["issue"]["notes"]
        assert ru.GITHUB_ACTION_LOG in env.posted_bodies()[0]


# --- Command line ---------------------------------------------------------------------------

class TestCommandLine:
    @pytest.fixture
    def captured(self, ru, monkeypatch):
        captured = {}

        class FakeUpkeep:
            GITHUB_RATE_LIMITED = False

            def __init__(self, args):
                captured["args"] = args
                self.issues_inspected = self.issues_modified = self.upkeep_failures = 0
                self.modifications_made = {}

            def filter_and_process_issues(self):
                captured["ran"] = True

        monkeypatch.setattr(ru, "RedmineUpkeep", FakeUpkeep)
        monkeypatch.setattr(ru, "REDMINE_API_KEY", "key")
        monkeypatch.setattr(ru, "GITHUB_TOKEN", "token")
        return captured

    def test_sync_pull_request_argument(self, ru, monkeypatch, captured):
        monkeypatch.setattr(sys, "argv", ["redmine-upkeep.py", "--sync-pull-request=123"])
        with pytest.raises(SystemExit) as e:
            ru.main()
        assert e.value.code == 0
        assert captured["args"].sync_pull_request == 123
        assert captured["ran"]

    @pytest.mark.parametrize("other", ["--issue=5", "--pull-request=5", "--revision-range=a..b"])
    def test_sync_pull_request_excludes_other_modes(self, ru, monkeypatch, captured, other):
        monkeypatch.setattr(sys, "argv", ["redmine-upkeep.py", "--sync-pull-request=123", other])
        with pytest.raises(SystemExit) as e:
            ru.main()
        assert e.value.code == 2
        assert "args" not in captured

    def test_sync_pull_request_must_be_a_number(self, ru, monkeypatch, captured):
        monkeypatch.setattr(sys, "argv", ["redmine-upkeep.py", "--sync-pull-request=abc"])
        with pytest.raises(SystemExit) as e:
            ru.main()
        assert e.value.code == 2


# --- Merged Open filter and preselect hook -----------------------------------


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
                           sync_pull_request=None, merge_commit=None,
                           filter=None)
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
