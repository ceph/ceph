"""
Unit tests for ptl-tool.py's credential-failure handling.

ptl-tool.py has no existing automated test suite; this file targets only the
two code paths touched by the "fail fast on invalid credentials" fix so a
regression can be caught without needing live GitHub/Redmine access or a
real git checkout.

Run with:
    python3 -m venv /tmp/ptl-test-venv
    /tmp/ptl-test-venv/bin/pip install GitPython python-redmine requests pytest
    /tmp/ptl-test-venv/bin/pytest src/script/test_ptl_tool.py -v
"""
import builtins
import importlib.util
import logging
import sys
from pathlib import Path
from unittest import mock

import pytest

SCRIPT_PATH = Path(__file__).parent / "ptl-tool.py"


@pytest.fixture(scope="module")
def ptl_tool():
    """
    ptl-tool.py's filename isn't a valid module name (hyphen), so it's loaded
    directly from its file path. Its module-level code only performs local,
    side-effect-free work when imported from within a git checkout (which
    this test file always is, since it lives next to ptl-tool.py in the repo).
    """
    spec = importlib.util.spec_from_file_location("ptl_tool", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    # Dataclass field resolution (used by AuditContext/AuditLabels below) looks
    # the module up via sys.modules[cls.__module__], so it must be registered
    # there before exec_module() runs the class bodies.
    sys.modules["ptl_tool"] = module
    spec.loader.exec_module(module)
    return module


class FakeResponse:
    def __init__(self, status_code, text=""):
        self.status_code = status_code
        self.text = text


# ---------------------------------------------------------------------------
# verify_redmine_auth(): invalid/expired Redmine API key must fail fast, with
# a clear message, before any PR merging or branch pushing can happen.
# ---------------------------------------------------------------------------

def test_verify_redmine_auth_raises_systemexit_on_invalid_key(ptl_tool):
    R = mock.Mock()
    R.user.get.side_effect = ptl_tool.redminelib.exceptions.AuthError()
    with pytest.raises(SystemExit) as exc_info:
        ptl_tool.verify_redmine_auth(R)
    message = str(exc_info.value)
    assert "Redmine authentication failed" in message
    assert "before any PRs are merged or branches pushed" in message


def test_verify_redmine_auth_raises_systemexit_on_forbidden_key(ptl_tool):
    """A key that authenticates but lacks permission should fail the same way."""
    R = mock.Mock()
    R.user.get.side_effect = ptl_tool.redminelib.exceptions.ForbiddenError()
    with pytest.raises(SystemExit):
        ptl_tool.verify_redmine_auth(R)


def test_verify_redmine_auth_passes_on_valid_key(ptl_tool):
    R = mock.Mock()
    R.user.get.return_value = {"id": 1, "login": "yuriw"}
    ptl_tool.verify_redmine_auth(R)  # must not raise
    R.user.get.assert_called_once_with('current')


def test_verify_redmine_auth_does_not_swallow_other_errors(ptl_tool):
    """Only auth/permission failures are handled here; anything else should
    propagate normally rather than being misreported as a credentials issue."""
    R = mock.Mock()
    R.user.get.side_effect = ptl_tool.redminelib.exceptions.ServerError()
    with pytest.raises(ptl_tool.redminelib.exceptions.ServerError):
        ptl_tool.verify_redmine_auth(R)


# ---------------------------------------------------------------------------
# AuditReport.post_consolidated_review(): a failed GitHub write (bad/expired
# token, insufficient scope) must be logged, not silently dropped.
# ---------------------------------------------------------------------------

def _report_with_one_issue(ptl_tool):
    report = ptl_tool.AuditReport()
    report.add("Conflict/Deviation", "some finding that needs a reviewer's attention")
    return report


def test_post_consolidated_review_logs_success_on_2xx(ptl_tool, caplog):
    report = _report_with_one_issue(ptl_tool)
    session = mock.Mock()
    session.post.return_value = FakeResponse(201)
    with caplog.at_level(logging.INFO, logger=ptl_tool.log.name):
        report.post_consolidated_review(session, pr=12345, dry_run=False)
    session.post.assert_called_once()
    assert any(
        "Successfully posted consolidated review to PR #12345" in r.message
        for r in caplog.records
    )


def test_post_consolidated_review_logs_error_on_failure(ptl_tool, caplog):
    report = _report_with_one_issue(ptl_tool)
    session = mock.Mock()
    session.post.return_value = FakeResponse(401, "Bad credentials")
    with caplog.at_level(logging.ERROR, logger=ptl_tool.log.name):
        report.post_consolidated_review(session, pr=12345, dry_run=False)
    assert any(
        "Failed to post consolidated review to PR #12345" in r.message
        and "401" in r.message
        for r in caplog.records
    )


def test_post_consolidated_review_dry_run_never_calls_session(ptl_tool):
    report = _report_with_one_issue(ptl_tool)
    session = mock.Mock()
    report.post_consolidated_review(session, pr=12345, dry_run=True)
    session.post.assert_not_called()


def test_post_consolidated_review_noop_when_no_issues(ptl_tool):
    """An empty report has nothing to post, so the GitHub call should be skipped
    entirely -- this stays true whether or not credentials are valid."""
    report = ptl_tool.AuditReport()
    session = mock.Mock()
    report.post_consolidated_review(session, pr=12345, dry_run=False)
    session.post.assert_not_called()


# ---------------------------------------------------------------------------
# merge_pr_or_abort(): merge conflicts must be handled gracefully with
# automatic abort and clear error messaging
# ---------------------------------------------------------------------------

def test_merge_pr_or_abort_success(ptl_tool):
    """Successful merge should complete without calling abort."""
    G = mock.Mock()
    tip = mock.Mock()
    tip.hexsha = "abc123"
    message = "Merge PR #123"
    
    ptl_tool.merge_pr_or_abort(G, tip, message, 123)
    
    G.git.merge.assert_called_once_with("abc123", '--no-ff', m=message)


def test_merge_pr_or_abort_conflict_aborts_and_exits(ptl_tool, caplog):
    """Merge conflict should trigger abort and raise SystemExit with clear message."""
    G = mock.Mock()
    tip = mock.Mock()
    tip.hexsha = "abc123"
    message = "Merge PR #456"
    
    # Simulate merge conflict
    G.git.merge.side_effect = [
        ptl_tool.git.exc.GitCommandError('merge', 'CONFLICT'),
        None  # abort succeeds
    ]
    
    with caplog.at_level(logging.ERROR, logger=ptl_tool.log.name):
        with pytest.raises(SystemExit) as exc_info:
            ptl_tool.merge_pr_or_abort(G, tip, message, 456)
    
    # Verify merge was attempted
    assert G.git.merge.call_count == 2
    G.git.merge.assert_any_call("abc123", '--no-ff', m=message)
    G.git.merge.assert_any_call('--abort')
    
    # Verify error message mentions the PR number
    message = str(exc_info.value)
    assert "456" in message
    assert "merge conflict" in message.lower()
    
    # Verify error was logged
    assert any(
        "Failed to merge PR #456" in r.message
        for r in caplog.records
    )


# ---------------------------------------------------------------------------
# audit_tracker_and_relabel(): the --qe-label prompt's 'a' option. Verifies a
# matched tracker is QA Approved before swapping its PR label for the
# hardcoded 'needs-merge' label on every open PR still carrying it.  Mutates
# real GitHub labels when actually applied, so every path that could reach
# session.delete/session.post is tested for exactly when those calls should
# (and should not) happen.
# ---------------------------------------------------------------------------

def _fake_issue(ptl_tool, status_name="QA Approved", issue_id=78399, owned_prs=(100, 111, 222, 333)):
    """owned_prs seeds the tracker's own '"PR #N":' description markers (the
    same format manage_qa_tracker() builds and later re-parses) -- defaults
    to every PR number used across the existing tests below so none of them
    need to know about ownership-filtering to keep passing."""
    issue = mock.Mock()
    issue.status.name = status_name
    issue.id = issue_id
    issue.description = "\n".join(
        f'|"PR #{n}":https://github.com/ceph/ceph/pull/{n}|author|labels|title|'
        for n in owned_prs
    )
    return issue


def _patch_get(ptl_tool, monkeypatch, prs):
    """Patch the module-level get() generator to yield one page of PR-shaped
    GitHub issue-search results, sidestepping response/pagination plumbing
    that's a separate concern from this function's own logic."""
    items = [
        {"number": num, "title": title, "pull_request": {}}
        for num, title in prs
    ]
    monkeypatch.setattr(ptl_tool, "get", lambda *a, **k: iter([items]))


def test_audit_not_approved_returns_without_prompting(ptl_tool, monkeypatch):
    """A tracker that isn't QA Approved yet must bail out before the first
    input() call -- nothing to relabel, nothing to ask about."""
    issue = _fake_issue(ptl_tool, status_name="QA Testing")
    session = mock.Mock()
    inputs = mock.Mock(side_effect=AssertionError("input() should not be called"))
    with mock.patch("builtins.input", inputs):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "not_approved"
    session.delete.assert_not_called()
    session.post.assert_not_called()


def test_audit_cancel_at_label_prompt(ptl_tool, monkeypatch):
    """Typing 'q' at the very first prompt cancels before any GitHub call."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    with mock.patch("builtins.input", side_effect=["q"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "cancelled"
    session.get.assert_not_called()
    session.delete.assert_not_called()
    session.post.assert_not_called()


def test_audit_no_open_prs_is_a_noop(ptl_tool, monkeypatch):
    """An approved tracker whose label has zero open PRs left (already
    relabeled, or merged) has nothing to do -- must not prompt for target
    labels or touch GitHub write endpoints."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [])
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "cancelled"
    session.delete.assert_not_called()
    session.post.assert_not_called()


def test_audit_dry_run_never_calls_session_write_methods(ptl_tool, monkeypatch):
    """--dry-run must show the full plan but never touch delete/post, same
    guarantee as post_consolidated_review's own dry-run test above."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "PR one"), (222, "PR two")])
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(
            session, issue, "wip-yuri-testing", dry_run=True
        )
    assert result == "completed"
    session.delete.assert_not_called()
    session.post.assert_not_called()


def test_audit_declining_final_confirm_changes_nothing(ptl_tool, monkeypatch):
    """Reaching the plan and then answering anything but 'y' at the final
    [y/N] confirm must not mutate any labels."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    with mock.patch("builtins.input", side_effect=["", "n"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "cancelled"
    session.delete.assert_not_called()
    session.post.assert_not_called()


def test_audit_default_label_accepted_on_blank_input(ptl_tool, monkeypatch):
    """Pressing Enter at the label prompt must use the tracker's own
    --qe-label value, not something re-derived from the branch name."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "t")])
    session.delete.return_value = FakeResponse(200)
    session.post.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    del_url = session.delete.call_args.args[0]
    assert "labels/wip-yuri-testing" in del_url


def test_audit_custom_label_overrides_default(ptl_tool, monkeypatch):
    """Typing a different label at the first prompt must be used instead of
    the default -- this is the 'allow a different label' requirement."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    monkeypatch.setattr(ptl_tool, "get", lambda session, url, params=None, paging=True: iter(
        [[{"number": 111, "title": "t", "pull_request": {}}]]
        if params.get("labels") == "wip-someone-else-testing" else []
    ))
    session.delete.return_value = FakeResponse(200)
    session.post.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["wip-someone-else-testing", "y"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    del_url = session.delete.call_args.args[0]
    assert "labels/wip-someone-else-testing" in del_url


def test_audit_applies_to_every_pr_when_confirmed(ptl_tool, monkeypatch):
    """The real apply path must delete the old label and add the default
    target labels on every PR found, not just the first."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "PR one"), (222, "PR two"), (333, "PR three")])
    session.delete.return_value = FakeResponse(200)
    session.post.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    assert session.delete.call_count == 3
    assert session.post.call_count == 3
    posted = session.post.call_args.kwargs["json"]
    assert posted == {"labels": ["needs-merge"]}


def test_audit_clears_ceph_pr_label_when_R_given(ptl_tool, monkeypatch):
    """When R is supplied and the relabel actually completes, the tracker's
    own 'Ceph PR Label' custom field must be cleared -- that field is what
    the --qe-label gate filters open trackers on, so clearing it (not the
    tracker's status) is what frees the label for a new round."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    R = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    session.delete.return_value = FakeResponse(200)
    session.post.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing", R=R)
    assert result == "completed"
    R.issue.update.assert_called_once_with(
        issue.id,
        custom_fields=[{'id': ptl_tool.REDMINE_CUSTOM_FIELD_ID_CEPH_PR_LABEL, 'value': ''}],
    )


def test_audit_does_not_touch_redmine_when_R_not_given(ptl_tool, monkeypatch):
    """R is optional -- omitting it (the default) must not raise or attempt
    any Redmine call, only the PR relabel."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    session.delete.return_value = FakeResponse(200)
    session.post.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"


def test_audit_dry_run_never_clears_ceph_pr_label(ptl_tool, monkeypatch):
    """--dry-run must not touch Redmine either, even when R is given."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    R = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "PR one"), (222, "PR two")])
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(
            session, issue, "wip-yuri-testing", dry_run=True, R=R
        )
    assert result == "completed"
    R.issue.update.assert_not_called()


def test_audit_redmine_update_failure_logs_warning_but_still_completes(ptl_tool, monkeypatch, caplog):
    """If clearing the tracker's Ceph PR Label raises (network blip, expired
    auth), the PR relabel already happened and must not be reported as a
    crash -- log a warning and still return 'completed'."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    R = mock.Mock()
    R.issue.update.side_effect = Exception("Redmine unreachable")
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    session.delete.return_value = FakeResponse(200)
    session.post.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        with caplog.at_level(logging.WARNING, logger=ptl_tool.log.name):
            result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing", R=R)
    assert result == "completed"
    assert any("failed to clear tracker" in r.message and "Redmine unreachable" in r.message for r in caplog.records)


def test_audit_partial_delete_failures_still_clears_label_but_warns(ptl_tool, monkeypatch, caplog):
    """A PR stuck in PARTIAL state (old label removal failed) still counts
    toward 'updated', so the tracker's Ceph PR Label is still cleared (that's
    the field the --qe-label gate actually checks) -- but it must warn that
    some PR(s) are still visibly wearing the old label."""
    issue = _fake_issue(ptl_tool, owned_prs=(111,))
    session = mock.Mock()
    R = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    session.post.return_value = FakeResponse(200)
    session.delete.return_value = FakeResponse(500, "server error")
    with mock.patch("builtins.input", side_effect=["", "y"]):
        with caplog.at_level(logging.WARNING, logger=ptl_tool.log.name):
            result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing", R=R)
    assert result == "completed"
    R.issue.update.assert_called_once()
    assert any("still wearing" in r.message and "1 PR(s)" in r.message for r in caplog.records)


def test_audit_all_prs_failed_does_not_clear_ceph_pr_label(ptl_tool, monkeypatch):
    """If every PR update failed (function exits nonzero before returning),
    the tracker's Ceph PR Label must be left alone -- nothing was actually
    relabeled, so the label must not be reported as free."""
    issue = _fake_issue(ptl_tool, owned_prs=(111, 222))
    session = mock.Mock()
    R = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "PR one"), (222, "PR two")])
    session.post.return_value = FakeResponse(403, "Resource not accessible")
    with mock.patch("builtins.input", side_effect=["", "y"]):
        with pytest.raises(SystemExit):
            ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing", R=R)
    R.issue.update.assert_not_called()


def test_audit_post_failure_for_one_pr_skips_its_delete_but_continues_others(ptl_tool, monkeypatch, caplog):
    """New labels go on FIRST: if adding them to one PR fails outright, that
    PR's old label must be left alone (nothing to clean up on a failed add),
    but the run should keep going for the remaining PRs, not abort entirely."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "bad PR"), (222, "good PR")])
    session.post.side_effect = [FakeResponse(500, "server error"), FakeResponse(200)]
    session.delete.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        with caplog.at_level(logging.ERROR, logger=ptl_tool.log.name):
            result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    assert session.post.call_count == 2
    # only the second (successful-add) PR should have gotten a DELETE
    assert session.delete.call_count == 1
    assert any("Failed to add labels to #111" in r.message for r in caplog.records)


def test_audit_delete_failure_after_post_success_does_not_undo_new_labels(ptl_tool, monkeypatch, caplog):
    """The core no-orphaning guarantee: if adding the new labels succeeds
    but removing the old one then fails, the new labels must NOT be rolled
    back -- the PR just keeps both labels until a retry, it's never left
    with neither."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    session.post.return_value = FakeResponse(200)
    session.delete.return_value = FakeResponse(500, "server error")
    with mock.patch("builtins.input", side_effect=["", "y"]):
        with caplog.at_level(logging.ERROR, logger=ptl_tool.log.name):
            result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    session.post.assert_called_once()
    posted = session.post.call_args.kwargs["json"]
    assert posted == {"labels": ["needs-merge"]}
    assert any("failed to remove" in r.message and "#111" in r.message for r in caplog.records)


def test_audit_exits_nonzero_when_no_pr_actually_updated(ptl_tool, monkeypatch, caplog):
    """If every PR in the batch fails to get its new labels added, the
    function must not report 'completed' -- the caller treats that as
    unconditional success and would exit 0 having changed nothing."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "PR one"), (222, "PR two")])
    session.post.return_value = FakeResponse(403, "Resource not accessible")
    with mock.patch("builtins.input", side_effect=["", "y"]):
        with caplog.at_level(logging.ERROR, logger=ptl_tool.log.name):
            with pytest.raises(SystemExit) as exc_info:
                ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert exc_info.value.code == 1
    session.delete.assert_not_called()


def test_audit_delete_404_is_treated_as_already_gone(ptl_tool, monkeypatch):
    """A 404 on DELETE (label already removed by a previous partial run)
    is not a real failure -- the PR should still get the new labels added."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    session.delete.return_value = FakeResponse(404)
    session.post.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    session.post.assert_called_once()


def test_audit_delete_404_logs_distinctly_from_a_real_removal(ptl_tool, monkeypatch, caplog):
    """A 404-on-delete (label already gone) must be distinguishable in the
    log from a genuine 200 removal -- both count toward `updated` (the PR
    still got its new labels), but silently treating them identically would
    hide a first-run-vs-retry distinction from anyone reading real output."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    session.post.return_value = FakeResponse(200)
    session.delete.return_value = FakeResponse(404)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        with caplog.at_level(logging.INFO, logger=ptl_tool.log.name):
            result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    assert any(
        "#111" in r.message and "already gone" in r.message and r.levelname == "INFO"
        for r in caplog.records
    )


def test_audit_post_failure_logs_status_and_body(ptl_tool, monkeypatch, caplog):
    """A failed add-labels call's status code and response body must both
    land in the log, matching the existing post_consolidated_review
    error-handling convention. (This particular batch also has a second,
    successful PR, so it exercises the log message without triggering the
    all-failed SystemExit covered separately above.)"""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "bad PR"), (222, "good PR")])
    session.post.side_effect = [FakeResponse(403, "Resource not accessible"), FakeResponse(200)]
    session.delete.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["", "y"]):
        with caplog.at_level(logging.ERROR, logger=ptl_tool.log.name):
            result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    assert any(
        "Failed to add labels to #111" in r.message and "403" in r.message
        for r in caplog.records
    )


def test_merge_pr_or_abort_conflict_abort_fails(ptl_tool, caplog):
    """If abort also fails, original error should still be reported."""
    G = mock.Mock()
    tip = mock.Mock()
    tip.hexsha = "abc123"
    message = "Merge PR #789"
    
    # Simulate merge conflict AND abort failure
    merge_error = ptl_tool.git.exc.GitCommandError('merge', 'CONFLICT')
    abort_error = ptl_tool.git.exc.GitCommandError('merge --abort', 'fatal: no merge to abort')
    G.git.merge.side_effect = [merge_error, abort_error]
    
    with caplog.at_level(logging.WARNING, logger=ptl_tool.log.name):
        with pytest.raises(SystemExit) as exc_info:
            ptl_tool.merge_pr_or_abort(G, tip, message, 789)
    
    # Verify both merge and abort were attempted
    assert G.git.merge.call_count == 2
    
    # Verify the SystemExit message still references the original PR
    message = str(exc_info.value)
    assert "789" in message
    
    # Verify warning about abort failure was logged
    assert any(
        "Failed to abort merge" in r.message
        for r in caplog.records if r.levelname == "WARNING"
    )

# ---------------------------------------------------------------------------
# ensure_clean_checkout(): leftover in-progress merges from previous runs
# must be detected and automatically cleaned up before any operations begin
# ---------------------------------------------------------------------------

def _fake_exists_for_multiple(path_results):
    """os.path.exists side_effect that validates exact paths checked and returns
    appropriate results for each. path_results is a dict mapping expected paths
    to their return values."""
    def fake_exists(path):
        if path not in path_results:
            raise AssertionError(f"unexpected exists() check on {path!r}, expected one of {list(path_results.keys())}")
        return path_results[path]
    return fake_exists


def test_ensure_clean_checkout_clean_repo(ptl_tool):
    """When no MERGE_HEAD, no CHERRY_PICK_HEAD, and worktree is clean, function should be a no-op."""
    G = mock.Mock()
    G.git_dir = "/fake/repo/.git"
    G.is_dirty.return_value = False

    path_results = {
        "/fake/repo/.git/MERGE_HEAD": False,
        "/fake/repo/.git/CHERRY_PICK_HEAD": False,
    }
    
    with mock.patch("os.path.exists", side_effect=_fake_exists_for_multiple(path_results)):
        ptl_tool.ensure_clean_checkout(G)

    # Should check if worktree is dirty
    G.is_dirty.assert_called_once()
    
    # Should not attempt to abort anything
    G.git.merge.assert_not_called()


def test_ensure_clean_checkout_merge_in_progress(ptl_tool):
    """When MERGE_HEAD exists, function should raise SystemExit without attempting abort."""
    G = mock.Mock()
    G.git_dir = "/fake/repo/.git"

    path_results = {
        "/fake/repo/.git/MERGE_HEAD": True,
    }
    
    with mock.patch("os.path.exists", side_effect=_fake_exists_for_multiple(path_results)):
        with pytest.raises(SystemExit) as exc_info:
            ptl_tool.ensure_clean_checkout(G)

    # Should NOT call merge --abort (key behavioral change)
    G.git.merge.assert_not_called()
    
    # Should raise SystemExit with helpful message
    message = str(exc_info.value)
    assert "in-progress merge" in message.lower()
    assert "git merge --abort" in message


def test_ensure_clean_checkout_cherry_pick_in_progress(ptl_tool):
    """When CHERRY_PICK_HEAD exists (but not MERGE_HEAD), function should raise SystemExit."""
    G = mock.Mock()
    G.git_dir = "/fake/repo/.git"

    path_results = {
        "/fake/repo/.git/MERGE_HEAD": False,
        "/fake/repo/.git/CHERRY_PICK_HEAD": True,
    }
    
    with mock.patch("os.path.exists", side_effect=_fake_exists_for_multiple(path_results)):
        with pytest.raises(SystemExit) as exc_info:
            ptl_tool.ensure_clean_checkout(G)

    # Should NOT call any git commands
    G.git.merge.assert_not_called()
    
    # Should raise SystemExit with cherry-pick-specific message
    message = str(exc_info.value)
    assert "cherry-pick" in message.lower()
    assert "git cherry-pick --abort" in message


def test_ensure_clean_checkout_dirty_worktree(ptl_tool):
    """When worktree is dirty (no HEAD files), function should raise SystemExit."""
    G = mock.Mock()
    G.git_dir = "/fake/repo/.git"
    G.is_dirty.return_value = True

    path_results = {
        "/fake/repo/.git/MERGE_HEAD": False,
        "/fake/repo/.git/CHERRY_PICK_HEAD": False,
    }
    
    with mock.patch("os.path.exists", side_effect=_fake_exists_for_multiple(path_results)):
        with pytest.raises(SystemExit) as exc_info:
            ptl_tool.ensure_clean_checkout(G)

    # Should have checked is_dirty
    G.is_dirty.assert_called_once()
    
    # Should NOT call any git commands
    G.git.merge.assert_not_called()
    
    # Should raise SystemExit with uncommitted changes message
    message = str(exc_info.value)
    assert "uncommitted changes" in message.lower()
    assert "commit" in message.lower() or "stash" in message.lower()


def test_log_flag_adds_filehandler(ptl_tool, tmp_path, monkeypatch):
    """Without a label, the log file should be the generic ptl-tool.log in cwd."""
    logger = ptl_tool.log
    handlers_before = list(logger.handlers)
    monkeypatch.chdir(tmp_path)
    try:
        ret = ptl_tool.add_file_log_handler(logger)

        file_handlers = [
            h for h in logger.handlers
            if isinstance(h, logging.FileHandler)
        ]
        assert len(file_handlers) == 1
        expected = str(tmp_path / 'ptl-tool.log')
        assert file_handlers[0].baseFilename == expected
        assert ret == expected
    finally:
        logger.handlers = handlers_before


def test_log_flag_uses_label_for_filename(ptl_tool, tmp_path, monkeypatch):
    """When a label is provided, the log file should be <label>.log in cwd."""
    logger = ptl_tool.log
    handlers_before = list(logger.handlers)
    monkeypatch.chdir(tmp_path)
    try:
        ptl_tool.add_file_log_handler(logger, label='wip-bharath8-testing')

        file_handlers = [
            h for h in logger.handlers
            if isinstance(h, logging.FileHandler)
        ]
        assert len(file_handlers) == 1
        assert file_handlers[0].baseFilename == str(
            tmp_path / 'wip-bharath8-testing.log')
    finally:
        logger.handlers = handlers_before


def test_prompt_logged_exactly_once(ptl_tool, tmp_path, monkeypatch):
    """logged_input() must record the prompt exactly once in the log file."""
    logger = ptl_tool.log
    handlers_before = list(logger.handlers)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(builtins, "input", lambda prompt='': 'the-answer')
    try:
        log_path = ptl_tool.add_file_log_handler(logger, label="prompt-once")
        result = ptl_tool.logged_input("ask> ")
        assert result == "the-answer"
    finally:
        logger.handlers = handlers_before

    contents = Path(log_path).read_text()
    assert "ask> the-answer" in contents
    assert contents.count("ask> ") == 1


def test_logged_input_records_prompt_and_response_with_filehandler(ptl_tool, tmp_path, monkeypatch):
    """logged_input() should capture both prompt text and typed response."""
    logger = ptl_tool.log
    handlers_before = list(logger.handlers)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(builtins, "input", lambda prompt='': 'user-answer')
    try:
        log_path = ptl_tool.add_file_log_handler(logger, label="capture")
        result = ptl_tool.logged_input("prompt> ")
        assert result == "user-answer"
    finally:
        logger.handlers = handlers_before

    contents = Path(log_path).read_text()
    assert "prompt> user-answer" in contents


def test_logged_input_without_filehandler_preserves_behavior(ptl_tool, monkeypatch):
    """Without a FileHandler, logged_input() should behave like plain input()."""
    monkeypatch.setattr(builtins, "input", lambda prompt='': 'plain-answer')
    assert ptl_tool.logged_input("plain> ") == "plain-answer"


# ---------------------------------------------------------------------------
# subject_for_update(): on --update-qa the new branch anchors the subject and
# earlier branches (read from the SHAMAN_BUILD journals) follow newest-first.
# ---------------------------------------------------------------------------

B1 = "wip-yuri-testing-20261002.125630-umbrella"
B2 = "wip-yuri-testing-20261003.180813-umbrella"
B3 = "wip-yuri-testing-20261005.175703-umbrella"
B4 = "wip-yuri-testing-20261006.163134-umbrella"
DEFAULT = "wip-yuri-testing-20261006.163134"  # default TEST_BRANCH, no suffix


def _issue(*changes):
    """Fake issue; each change is (old_value, new_value) of SHAMAN_BUILD."""
    def journal(i, old, new):
        d = {'property': 'cf', 'name': '26', 'old_value': old, 'new_value': new}
        return mock.Mock(id=i, details=[{'property': 'cf', 'name': '27'}, d])
    return mock.Mock(journals=[journal(i, o, n) for i, (o, n) in enumerate(changes, 1)])


def test_subject_first_update(ptl_tool):
    assert ptl_tool.subject_for_update(_issue((B1, B2)), B1, B2) == f"{B2} ({B1})"


def test_subject_accumulates_newest_first(ptl_tool):
    """Replays the real tracker 81324 sequence."""
    issue = _issue((B1, B2), (B2, B3), (B3, B4))
    assert ptl_tool.subject_for_update(issue, B3, B4) == f"{B4} ({B3}, {B2}, {B1})"


def test_subject_ignores_hand_edited_subject_and_default_branch_names(ptl_tool):
    issue = _issue((DEFAULT, B2))
    assert ptl_tool.subject_for_update(issue, DEFAULT, B2) == f"{B2} ({DEFAULT})"


def test_subject_no_journals_falls_back_to_old_branch(ptl_tool):
    assert ptl_tool.subject_for_update(_issue(), B1, B2) == f"{B2} ({B1})"
    assert ptl_tool.subject_for_update(_issue(), "unknown", B2) == B2


def test_subject_same_branch_and_repeats_not_duplicated(ptl_tool):
    issue = _issue((B1, B2), (B2, B1), (B1, B2))
    assert ptl_tool.subject_for_update(issue, B1, B2) == f"{B2} ({B1})"


def test_format_subject_length_cap_marks_truncation(ptl_tool):
    prev = [B3, B2, B1]
    cap = 2 * len(B4) + 10
    s = ptl_tool.format_subject(B4, prev, max_len=cap)
    assert len(s) <= cap
    assert s == f"{B4} ({B3}, ...)"


def test_format_subject_overlong_current_is_cut(ptl_tool):
    assert ptl_tool.format_subject(B4, [B1], max_len=10) == B4[:10]


# ---------------------------------------------------------------------------
# pr_metadata_trailers() and merge_message(): the metadata trailers of the
# merge message of a pull request. No network and no repository.
# ---------------------------------------------------------------------------

import subprocess
from types import SimpleNamespace


def _commit(name, email, subject, body=""):
    message = subject + "\n" + ("\n" + body + "\n" if body else "")
    return SimpleNamespace(
        author=SimpleNamespace(name=name, email=email),
        message=message,
        summary=subject,
    )


def _response(body, title="a title", number=1):
    return {
        "title": title,
        "html_url": f"https://github.com/ceph/ceph/pull/{number}",
        "body": body,
    }


def _round_trip_fixture():
    response = _response(
        "backport tracker: https://tracker.ceph.com/issues/70001\n\n---\n\n"
        "backport of https://github.com/ceph/ceph/pull/72000\n"
        "parent tracker: https://tracker.ceph.com/issues/70000",
        title="umbrella: rgw: radoslist skips the head stat of delete markers",
        number=72629,
    )
    commits = [
        _commit("Jane Doe", "jdoe@example.com",
                "rgw: radoslist skips the head stat of delete markers",
                "Fixes: https://tracker.ceph.com/issues/70000"),
        _commit("Jo Roe", "jroe@example.com", "rgw: add a test for radoslist"),
    ]
    return response, commits


ROUND_TRIP_MESSAGE = (
    "Merge PR #72629 into umbrella\n"
    "\n"
    "* refs/pull/72629/head:\n"
    "\trgw: add a test for radoslist\n"
    "\trgw: radoslist skips the head stat of delete markers\n"
    "\n"
    "PR-Title: umbrella: rgw: radoslist skips the head stat of delete markers\n"
    "PR-URL: https://github.com/ceph/ceph/pull/72629\n"
    "PR-Author: Jane Doe <jdoe@example.com>\n"
    "PR-Author: Jo Roe <jroe@example.com>\n"
    "Fixes: https://tracker.ceph.com/issues/70000\n"
    "Fixes-Backport: https://tracker.ceph.com/issues/70001\n"
    "Reviewed-by: Adam C. Emerson <aemerson@redhat.com>"
)


def _round_trip_message(ptl_tool, credits):
    response, commits = _round_trip_fixture()
    trailers = ptl_tool.pr_metadata_trailers(response, commits)
    return ptl_tool.merge_message(72629, "umbrella", "refs/pull/72629/head",
                                  commits, trailers, credits)


def _parse_trailers(message, tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    out = subprocess.run(
        ["git", "-C", str(tmp_path), "interpret-trailers", "--parse"],
        input=message, capture_output=True, text=True, check=True)
    return out.stdout.splitlines()


def test_merge_message_round_trip_fixture(ptl_tool):
    message = _round_trip_message(
        ptl_tool, "Reviewed-by: Adam C. Emerson <aemerson@redhat.com>")
    assert message == ROUND_TRIP_MESSAGE


def test_merge_message_trailers_parse_with_git(ptl_tool, tmp_path):
    message = _round_trip_message(
        ptl_tool, "Reviewed-by: Adam C. Emerson <aemerson@redhat.com>\n"
                  "Acked-by: Jo Roe <jroe@example.com>")
    last_paragraph = message.split("\n\n")[-1].splitlines()
    assert len(last_paragraph) == 8
    assert _parse_trailers(message, tmp_path) == last_paragraph


def test_merge_message_without_credits(ptl_tool, tmp_path):
    message = _round_trip_message(ptl_tool, "")
    expected = ROUND_TRIP_MESSAGE.rsplit("\n", 1)[0]
    assert message == expected
    assert not message.endswith("\n")
    assert _parse_trailers(message, tmp_path) == expected.split("\n\n")[-1].splitlines()


def test_merge_message_keeps_the_old_parts(ptl_tool):
    """The parts before the trailers are as before: the subject, the ref
    line and the subjects, the newest commit first, with a tab."""
    commits = [_commit("A", "a@example.com", "first"),
               _commit("B", "b@example.com", "second")]
    message = ptl_tool.merge_message(5, "main", "refs/pull/5/head", commits,
                                     ["PR-Title: t"], "Reviewed-by: X <x@example.com>")
    assert message == ("Merge PR #5 into main\n\n* refs/pull/5/head:\n"
                       "\tsecond\n\tfirst\n\n"
                       "PR-Title: t\nReviewed-by: X <x@example.com>")


def test_trailers_order_and_keys(ptl_tool):
    response, commits = _round_trip_fixture()
    trailers = ptl_tool.pr_metadata_trailers(response, commits)
    assert [t.split(":", 1)[0] for t in trailers] == [
        "PR-Title", "PR-URL", "PR-Author", "PR-Author", "Fixes", "Fixes-Backport"]


def test_trailers_body_lines_and_ticket_forms(ptl_tool):
    # Fixes has only the tickets of the commits. The "Fixes:" and
    # "parent tracker:" lines of the description give no ticket.
    body = ("Some text about #1 that is not a ticket line.\n"
            "  Backport Tracker: #300, http://tracker.ceph.com/issues/301\r\n"
            "PARENT TRACKER: http://tracker.ceph.com/issues/200\r\n"
            "\tfixes: #20, https://tracker.ceph.com/issues/10\n"
            "Fixes: #0\n")
    commits = [_commit("A", "a@example.com", "s",
                       "Fixes: https://tracker.ceph.com/issues/5\n"
                       "  fixes: #20, http://tracker.ceph.com/issues/30\n"
                       "Fixes: #0")]
    trailers = ptl_tool.pr_metadata_trailers(_response(body), commits)
    assert trailers[2:] == [
        "PR-Author: A <a@example.com>",
        "Fixes: https://tracker.ceph.com/issues/5",
        "Fixes: https://tracker.ceph.com/issues/20",
        "Fixes: https://tracker.ceph.com/issues/30",
        "Fixes-Backport: https://tracker.ceph.com/issues/300",
        "Fixes-Backport: https://tracker.ceph.com/issues/301",
    ]


def test_trailers_description_fixes_lines_give_no_ticket(ptl_tool):
    # src/script/redmine-upkeep.py reads "Fixes: <URL>" in merge^..merge.
    # The merge must not add a ticket of the PR description: the commits
    # do not have it, and redmine-upkeep.py would comment on the PR.
    body = ("Fixes: https://tracker.ceph.com/issues/7\n"
            "parent tracker: https://tracker.ceph.com/issues/8\n")
    commits = [_commit("A", "a@example.com", "s")]
    trailers = ptl_tool.pr_metadata_trailers(_response(body), commits)
    assert not [t for t in trailers if t.startswith("Fixes")]


def test_trailers_ignore_non_tracker_references(ptl_tool):
    message = ("Fixes: https://github.com/ceph/ceph/pull/7 and a&#8 and x#9\n"
               "Fixes: https://example.com/issues/11\n")
    body = "backport tracker: https://github.com/ceph/ceph/pull/12 x#13\n"
    trailers = ptl_tool.pr_metadata_trailers(
        _response(body), [_commit("A", "a@example.com", "s", message)])
    assert not [t for t in trailers if t.startswith("Fixes")]


def test_trailers_duplicates_written_once(ptl_tool):
    body = ("Fixes: #7\nparent tracker: https://tracker.ceph.com/issues/7\n"
            "backport tracker: #8\nbackport tracker: #8\n")
    commits = [_commit("A", "a@example.com", "s", "Fixes: #7"),
               _commit("A", "a@example.com", "t", "Fixes: https://tracker.ceph.com/issues/7")]
    trailers = ptl_tool.pr_metadata_trailers(_response(body), commits)
    assert trailers[2:] == [
        "PR-Author: A <a@example.com>",
        "Fixes: https://tracker.ceph.com/issues/7",
        "Fixes-Backport: https://tracker.ceph.com/issues/8",
    ]


def test_trailers_ticket_in_both_lists_is_a_backport(ptl_tool):
    body = "backport tracker: #8\nparent tracker: #8\nFixes: #10\n"
    commits = [_commit("A", "a@example.com", "s", "Fixes: #8\nFixes: #9")]
    trailers = ptl_tool.pr_metadata_trailers(_response(body), commits)
    assert [t for t in trailers if t.startswith("Fixes")] == [
        "Fixes: https://tracker.ceph.com/issues/9",
        "Fixes-Backport: https://tracker.ceph.com/issues/8",
    ]


def test_trailers_body_none(ptl_tool):
    commits = [_commit("A", "a@example.com", "s", "Fixes: #3")]
    trailers = ptl_tool.pr_metadata_trailers(_response(None), commits)
    assert trailers == [
        "PR-Title: a title",
        "PR-URL: https://github.com/ceph/ceph/pull/1",
        "PR-Author: A <a@example.com>",
        "Fixes: https://tracker.ceph.com/issues/3",
    ]


def test_trailers_without_fixes(ptl_tool):
    commits = [_commit("A", "a@example.com", "s", "Reviewed-by: B <b@example.com>")]
    trailers = ptl_tool.pr_metadata_trailers(_response("no tickets here"), commits)
    assert trailers == [
        "PR-Title: a title",
        "PR-URL: https://github.com/ceph/ceph/pull/1",
        "PR-Author: A <a@example.com>",
    ]


def test_trailers_authors_deduplicated_in_commit_order(ptl_tool):
    commits = [
        _commit("Zed", "z@example.com", "1"),
        _commit("Amy", "a@example.com", "2"),
        _commit("Zed", "z@example.com", "3"),
        _commit("Zed", "zed@example.com", "4"),
        _commit("", "nobody@example.com", "5"),
        _commit("Amy", "a@example.com", "6"),
    ]
    trailers = ptl_tool.pr_metadata_trailers(_response(None), commits)
    assert [t for t in trailers if t.startswith("PR-Author")] == [
        "PR-Author: Zed <z@example.com>",
        "PR-Author: Amy <a@example.com>",
        "PR-Author: Zed <zed@example.com>",
    ]


def test_trailers_title_on_one_line(ptl_tool):
    response = _response(None, title="  mds: fix\r\nthe thing\n")
    trailers = ptl_tool.pr_metadata_trailers(response, [])
    assert trailers[0] == "PR-Title: mds: fix  the thing"
    assert trailers == ["PR-Title: mds: fix  the thing",
                        "PR-URL: https://github.com/ceph/ceph/pull/1"]


def test_audit_requests_only_open_prs(ptl_tool, monkeypatch):
    """The GitHub issue-search call must ask for state='open' explicitly --
    this is the only thing keeping closed/merged PRs that still carry the
    label out of the relabel plan, since the response is never otherwise
    filtered by state client-side."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    seen_params = {}

    def fake_get(session, url, params=None, paging=True):
        seen_params.update(params)
        return iter([[{"number": 111, "title": "t", "pull_request": {}}]])

    monkeypatch.setattr(ptl_tool, "get", fake_get)
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(
            session, issue, "wip-yuri-testing", dry_run=True
        )
    assert result == "completed"
    assert seen_params.get("state") == "open"


def test_audit_skips_non_pr_items_in_mixed_response(ptl_tool, monkeypatch, capsys):
    """A plain issue (no 'pull_request' key) sharing the label with real PRs
    must be excluded from the plan -- only items GitHub itself tags as PRs
    should ever be touched."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    items = [
        {"number": 100, "title": "just a tracking issue, not a PR"},
        {"number": 111, "title": "PR one", "pull_request": {}},
        {"number": 222, "title": "PR two", "pull_request": {}},
    ]
    monkeypatch.setattr(ptl_tool, "get", lambda *a, **k: iter([items]))
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(
            session, issue, "wip-yuri-testing", dry_run=True
        )
    assert result == "completed"
    out = capsys.readouterr().out
    assert "#111" in out
    assert "#222" in out
    assert "#100" not in out
    assert "2 PR(s)" in out


def test_audit_delete_url_quotes_label_with_special_characters(ptl_tool, monkeypatch):
    """A label containing characters that aren't URL-safe (space, slash)
    must be percent-encoded in the DELETE path -- not interpolated raw,
    which would build a broken or wrong URL."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    session.post.return_value = FakeResponse(200)
    session.delete.return_value = FakeResponse(200)
    with mock.patch("builtins.input", side_effect=["wip yuri/testing", "y"]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "completed"
    del_url = session.delete.call_args.args[0]
    assert "wip%20yuri%2Ftesting" in del_url
    assert "wip yuri/testing" not in del_url


def test_audit_handles_non_ascii_pr_titles(ptl_tool, monkeypatch, capsys):
    """A PR title containing non-ASCII characters must not crash the plan
    listing -- this is the same UnicodeEncodeError class already hit once
    for this function's own UI strings under a non-UTF-8 stdout, except
    titles are external, contributor-authored data we can't just rewrite
    as ASCII ourselves, so they need to be normalized defensively."""
    issue = _fake_issue(ptl_tool)
    session = mock.Mock()
    items = [{"number": 111, "title": "fix café 🎉 crash", "pull_request": {}}]
    monkeypatch.setattr(ptl_tool, "get", lambda *a, **k: iter([items]))
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(
            session, issue, "wip-yuri-testing", dry_run=True
        )
    assert result == "completed"
    out = capsys.readouterr().out
    assert "#111" in out
    assert "café" not in out
    assert "🎉" not in out


def test_audit_excludes_labeled_prs_not_in_tracker_description(ptl_tool, monkeypatch, capsys):
    """A label can be reused for a later, unrelated round of testing once a
    ticket is already approved. #222 carries the label but was never part
    of THIS tracker's own PR list -- it must be skipped and reported, while
    #111 (which the tracker's description actually lists) still proceeds."""
    issue = _fake_issue(ptl_tool, owned_prs=(111,))
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "owned PR"), (222, "unrelated later PR")])
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(
            session, issue, "wip-yuri-testing", dry_run=True
        )
    assert result == "completed"
    out = capsys.readouterr().out
    assert "#111" in out
    assert "SKIP #222" in out
    # #222 must not appear in the "PRs to update" plan itself, only in the
    # SKIP listing above it.
    assert "  #222" not in out


def test_audit_cancels_when_tracker_description_has_no_pr_list(ptl_tool, monkeypatch):
    """A tracker whose description has no '\"PR #N\":' entries at all gives
    us nothing to verify ownership against -- refuse to relabel by label
    text alone rather than silently falling back to the unfiltered set."""
    issue = _fake_issue(ptl_tool, owned_prs=())
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "some PR")])
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "cancelled"
    session.delete.assert_not_called()
    session.post.assert_not_called()


def test_audit_noop_when_no_labeled_pr_is_owned_by_tracker(ptl_tool, monkeypatch):
    """The tracker has a real PR list, but none of the currently labeled
    PRs are on it (the label has been fully reused elsewhere) -- must be a
    clean no-op, not an error, and must not prompt for target labels."""
    issue = _fake_issue(ptl_tool, owned_prs=(999,))
    session = mock.Mock()
    _patch_get(ptl_tool, monkeypatch, [(111, "unrelated PR")])
    with mock.patch("builtins.input", side_effect=[""]):
        result = ptl_tool.audit_tracker_and_relabel(session, issue, "wip-yuri-testing")
    assert result == "cancelled"
    session.delete.assert_not_called()
    session.post.assert_not_called()
