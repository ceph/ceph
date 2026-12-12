"""
Unit tests for redmine-upkeep.py: the pull request sync mode
(--sync-pull-request) and the stable release detection.

The tests of the sync mode use fake Redmine and GitHub objects. They do
not need network access, credentials, or a git checkout. The tests of
the stable release detection make temporary git repositories. They need
the git command.

Run with:
    python3 -m venv /tmp/redmine-upkeep-venv
    /tmp/redmine-upkeep-venv/bin/pip install -r src/script/requirements.redmine-upkeep.txt pytest
    /tmp/redmine-upkeep-venv/bin/pytest src/script/test_redmine_upkeep.py -v
"""
import importlib.util
import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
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


# --- Stable release detection --------------------------------------------------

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
    # from major version 23: each vX.Y.Z, for each minor version Y. The
    # rule does not depend on the minor version of GA (vX.0.0 or vX.1.0).
    ("v23.0.0", True),
    ("v23.0.1", True),
    ("v23.0.5", True),
    ("v24.0.0", True),
    ("v23.1.0", True),
    ("v23.1.1", True),
    ("v23.2.0", True),
    ("v23.10.4", True),
    ("v100.0.0", True),
    ("v100.1.0", True),
    # pre-release tags
    ("v23.0.0-stream", False),
    ("v23.0.0-dev", False),
    ("v23.0.0-rc.1", False),
    ("v23.0.1-rc.1", False),
    ("v23.1.0-rc.1", False),
    ("v24.0.0-dev", False),
    ("v19.2.0-rc.1", False),
    # not a release tag
    ("19.2.1", False),
    ("v19.2", False),
    ("v19.2.1~12^2", False),
    ("v23.1.0+142.gabcdef1", False),
    ("", False),
    # digits of other scripts are not version digits
    ("v\uff12\uff13.1.0", False),     # fullwidth "23"
    ("v23.\u0661.0", False),           # Arabic-Indic "1"
    ("v19.2.\u0967", False),           # Devanagari "1"
])
def test_is_stable_release_tag(ru, tag, expected):
    assert ru.is_stable_release_tag(tag) is expected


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


def get_released(ru, repo, commit):
    import git
    issue_update = SimpleNamespace(
        logger=logging.getLogger("test_redmine_upkeep"),
        git_repo=git.Repo(repo),
    )
    return ru.IssueUpdate.get_released(issue_update, commit)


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
def test_get_released(ru, history, name, expected):
    repo, commits = history
    assert get_released(ru, repo, commits[name]) == expected


def test_not_released(ru, history):
    repo, commits = history
    assert get_released(ru, repo, commits["after-last-tag"]) is None


@pytest.fixture(scope="module")
def history_ga_x00(tmp_path_factory):
    """
    Make a linear history in which GA is vX.0.0: the pre-release tags of
    a version come before its release tag. Return the repository path and
    the commits by name.
    """
    repo = tmp_path_factory.mktemp("repo-ga-x00")
    _git(repo, "init", "-q", "-b", "main")
    commits = {}

    def commit(name, tag=None):
        _git(repo, "commit", "-q", "--allow-empty", "-m", name)
        commits[name] = _git(repo, "rev-parse", "HEAD")
        if tag:
            _git(repo, "tag", "-a", "-m", tag, tag)

    commit("19.0.0", "v19.0.0")      # old development tag
    commit("19.1.0", "v19.1.0")      # old release candidate
    commit("between-19.1.0-and-19.2.0")
    commit("19.2.0", "v19.2.0")
    commit("22.1.0", "v22.1.0")      # old release candidate
    commit("between-22.1.0-and-22.2.0")
    commit("22.2.0", "v22.2.0")
    commit("between-22.2.0-and-dev")
    commit("23.0.0-dev", "v23.0.0-dev")
    commit("23.0.0-stream", "v23.0.0-stream")
    commit("between-stream-and-rc")
    commit("23.0.0-rc.1", "v23.0.0-rc.1")
    commit("between-rc-and-23.0.0")
    commit("23.0.0", "v23.0.0")
    commit("between-23.0.0-and-23.0.1-rc.1")
    commit("23.0.1-rc.1", "v23.0.1-rc.1")
    commit("23.0.1", "v23.0.1")
    commit("between-23.0.1-and-24.0.0-dev")
    commit("24.0.0-dev", "v24.0.0-dev")
    commit("between-24.0.0-dev-and-24.0.0")
    commit("24.0.0", "v24.0.0")
    commit("after-24.0.0")
    commit("24.0.1-rc.1", "v24.0.1-rc.1")
    commit("after-last-tag")
    return repo, commits


@pytest.mark.parametrize("name, expected", [
    # the old development and release candidate tags are not stable
    ("19.0.0", "v19.2.0~3"),
    ("19.1.0", "v19.2.0~2"),
    ("between-19.1.0-and-19.2.0", "v19.2.0~1"),
    ("19.2.0", "v19.2.0^0"),
    ("22.1.0", "v22.2.0~2"),
    ("between-22.1.0-and-22.2.0", "v22.2.0~1"),
    ("22.2.0", "v22.2.0^0"),
    # v23.0.0 is the stable release, not the nearer pre-release tags
    ("between-22.2.0-and-dev", "v23.0.0~6"),
    ("23.0.0-dev", "v23.0.0~5"),
    ("23.0.0-stream", "v23.0.0~4"),
    ("between-stream-and-rc", "v23.0.0~3"),
    ("23.0.0-rc.1", "v23.0.0~2"),
    ("between-rc-and-23.0.0", "v23.0.0~1"),
    ("23.0.0", "v23.0.0^0"),
    ("between-23.0.0-and-23.0.1-rc.1", "v23.0.1~2"),
    ("23.0.1-rc.1", "v23.0.1~1"),
    ("23.0.1", "v23.0.1^0"),
    ("between-23.0.1-and-24.0.0-dev", "v24.0.0~3"),
    ("24.0.0-dev", "v24.0.0~2"),
    ("between-24.0.0-dev-and-24.0.0", "v24.0.0~1"),
    ("24.0.0", "v24.0.0^0"),
])
def test_get_released_ga_x00(ru, history_ga_x00, name, expected):
    repo, commits = history_ga_x00
    assert get_released(ru, repo, commits[name]) == expected


@pytest.mark.parametrize("name", ["after-24.0.0", "24.0.1-rc.1",
                                  "after-last-tag"])
def test_not_released_ga_x00(ru, history_ga_x00, name):
    # a pre-release tag after the last stable release is not a release
    repo, commits = history_ga_x00
    assert get_released(ru, repo, commits[name]) is None


@pytest.mark.parametrize("stray", ["v23.1", "v23.foo", "v23.1.0+build",
                                   "v23.2.x", "v19.2.1+build"])
@pytest.mark.parametrize("annotated", [True, False])
def test_stray_tag_does_not_hide_release(ru, tmp_path, monkeypatch, stray,
                                         annotated):
    # A tag that is not a stable release tag can be older than v23.1.0 and
    # contain the commit. It must not hide v23.1.0.
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    commits = {}
    when = iter(range(1700000000, 1700100000, 1000))

    def commit(name, tag=None, tag_annotated=True):
        date = f"@{next(when)} +0000"
        monkeypatch.setenv("GIT_AUTHOR_DATE", date)
        monkeypatch.setenv("GIT_COMMITTER_DATE", date)
        _git(repo, "commit", "-q", "--allow-empty", "-m", name)
        commits[name] = _git(repo, "rev-parse", "HEAD")
        if tag:
            if tag_annotated:
                _git(repo, "tag", "-a", "-m", tag, tag)
            else:
                _git(repo, "tag", tag)

    commit("22.2.0", "v22.2.0")
    commit("fix")
    commit("stray", stray, annotated)
    commit("23.1.0", "v23.1.0")
    assert get_released(ru, repo, commits["fix"]) == "v23.1.0~2"
    assert get_released(ru, repo, commits["stray"]) == "v23.1.0~1"
