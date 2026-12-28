"""
Unit tests for CephManager.revive_osd on cephadm clusters, run from the qa
directory:

pytest tasks/tests/test_ceph_manager_revive.py
"""
from types import SimpleNamespace

import pytest

from teuthology.exceptions import CommandFailedError
from teuthology.orchestra.daemon.cephadmunit import CephadmUnit
from tasks import ceph_manager

UNIT = 'ceph-fsid@osd.3'


class SystemdRemote:
    """
    A remote whose first `failures` runs of systemctl start fail, as systemd
    does with result 'resources' (tracker 83839).
    """

    def __init__(self, failures):
        self.failures = failures
        self.commands = []

    def sh(self, cmd):
        self.commands.append(cmd)
        if cmd == 'sudo systemctl start ' + UNIT and self.failures:
            self.failures -= 1
            raise CommandFailedError(cmd, 1)

    def run(self, args, **kwargs):
        if args[:3] == ['sudo', 'systemctl', 'reset-failed']:
            self.commands.append(' '.join(args))
        return SimpleNamespace(wait=lambda: None)


def revive(monkeypatch, failures):
    remote = SystemdRemote(failures)
    daemon = CephadmUnit(remote, 'ceph.osd', '3', fsid='fsid')
    manager = ceph_manager.CephManager.__new__(ceph_manager.CephManager)
    manager.config = {}
    manager.cephadm = True
    manager.cluster = 'ceph'
    manager.log = lambda msg: None
    manager.find_remote = lambda type_, id_: remote
    manager.ctx = SimpleNamespace(
        ceph={'ceph': SimpleNamespace(fsid='fsid')},
        daemons=SimpleNamespace(get_daemon=lambda type_, id_, cluster: daemon))
    monkeypatch.setattr(ceph_manager.time, 'sleep', lambda t: None)
    manager.revive_osd(3, skip_admin_check=True)
    return remote.commands, daemon


def test_revive_osd_retries_failed_start(monkeypatch):
    commands, daemon = revive(monkeypatch, failures=1)
    assert commands == [
        'sudo systemctl reset-failed ' + UNIT,
        'sudo systemctl start ' + UNIT,
        'sudo systemctl reset-failed ' + UNIT,
        'sudo systemctl start ' + UNIT,
    ]
    assert daemon.running()


def test_revive_osd_gives_up(monkeypatch):
    with pytest.raises(CommandFailedError):
        revive(monkeypatch, failures=4)
