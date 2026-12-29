"""
Unit tests for _shell in cephadm.py, run from the qa directory:

pytest tasks/tests/test_cephadm_shell.py
"""
import time
from io import StringIO
from types import SimpleNamespace

import pytest
from teuthology.exceptions import CommandFailedError

from tasks import cephadm

MOUNT_MOVED = (
    'docker: Error response from daemon: failed to create task for container: '
    'failed to create shim task: OCI runtime create failed: runc create '
    'failed: unable to start container process: error during container init: '
    'error mounting "/etc/ceph/ceph.client.admin.keyring" to rootfs at '
    '"/etc/ceph/ceph.keyring": reopen mountpoint after mount: mountpoint '
    '"/etc/ceph/ceph.keyring" was moved while re-opening\n'
)


class Remote:
    """
    Runs a command the way teuthology's remote.run does: stderr is copied to
    the stream given, the streams are rewound, and a failure raises unless
    check_status is False. Each failure writes its stderr and exit status.
    """

    def __init__(self, failures):
        self.failures = list(failures)
        self.calls = []

    def run(self, args, stdout=None, stderr=None, check_status=True, **kwargs):
        self.calls.append(args)
        if self.failures:
            err, status = self.failures.pop(0)
        else:
            err, status = '', 0
            if stdout is not None:
                stdout.write('ok\n')
        if stderr is not None:
            stderr.write(err)
        for f in (stdout, stderr):
            if f is not None:
                f.seek(0)
        if status and check_status:
            raise CommandFailedError(command=args, exitstatus=status)
        return SimpleNamespace(exitstatus=status, stdout=stdout, stderr=stderr)


@pytest.fixture
def ctx(monkeypatch):
    monkeypatch.setattr(time, 'sleep', lambda s: None)
    return SimpleNamespace(
        cephadm='/home/ubuntu/cephtest/cephadm',
        ceph={'ceph': SimpleNamespace(image='image', fsid='fsid')},
    )


def test_mount_moved_is_retried(ctx):
    remote = Remote([(MOUNT_MOVED, 125)])
    out = StringIO()
    proc = cephadm._shell(ctx, 'ceph', remote, ['ceph', 'config-key', 'ls'],
                          stdout=out)
    assert proc.exitstatus == 0
    assert len(remote.calls) == 2
    assert remote.calls[0] == remote.calls[1]
    assert remote.calls[0][-4:] == ['--', 'ceph', 'config-key', 'ls']
    assert out.getvalue() == 'ok\n'


def test_mount_moved_retried_without_check_status(ctx):
    remote = Remote([(MOUNT_MOVED, 126)])
    err = StringIO()
    proc = cephadm._shell(ctx, 'ceph', remote, ['ceph', 'status'],
                          stdout=StringIO(), stderr=err, check_status=False)
    assert proc.exitstatus == 0
    assert len(remote.calls) == 2
    assert proc.stderr is err
    assert err.getvalue() == ''


def test_mount_moved_gives_up(ctx):
    remote = Remote([(MOUNT_MOVED, 125)] * cephadm.SHELL_TRIES)
    with pytest.raises(CommandFailedError):
        cephadm._shell(ctx, 'ceph', remote, ['ceph', 'status'])
    assert len(remote.calls) == cephadm.SHELL_TRIES


def test_command_failure_not_retried(ctx):
    remote = Remote([('Error ECANCELED: operation canceled\n', 125)])
    with pytest.raises(CommandFailedError):
        cephadm._shell(ctx, 'ceph', remote, ['ceph', 'orch', 'apply', 'mon'])
    assert len(remote.calls) == 1

    remote = Remote([('Error ENOENT\n', 2)])
    proc = cephadm._shell(ctx, 'ceph', remote, ['ceph', 'status'],
                          check_status=False)
    assert proc.exitstatus == 2
    assert len(remote.calls) == 1


def test_stdin_string_resent(ctx):
    sent = []

    class StdinRemote(Remote):
        def run(self, args, stdin=None, **kwargs):
            sent.append(stdin)
            return super().run(args, **kwargs)

    remote = StdinRemote([(MOUNT_MOVED, 125)])
    cephadm._shell(ctx, 'ceph', remote, ['ceph', 'orch', 'apply', '-i', '-'],
                   stdin='spec')
    assert sent == ['spec', 'spec']


def test_no_retry_without_wait(ctx):
    remote = Remote([(MOUNT_MOVED, 125)])
    proc = cephadm._shell(ctx, 'ceph', remote, ['ceph', 'status'],
                          wait=False, check_status=False)
    assert proc.exitstatus == 125
    assert len(remote.calls) == 1
