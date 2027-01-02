"""
Unit tests for the wait after adding a host in cephadm.py, run from the qa
directory:

pytest tasks/tests/test_cephadm_host_add.py
"""
import json
import time

import pytest
from teuthology.exceptions import MaxWhileTries

from tasks import cephadm


class Cluster:
    """
    Answers the commands the wait runs. The host is listed and in the stored
    inventory at once, as after 'ceph orch host add'; its host.<name>
    config-key entry appears only after saved_after polls, as when cephadm
    refreshes the host in a later serve loop pass.
    """

    def __init__(self, hostname, saved_after):
        self.hostname = hostname
        self.saved_after = saved_after
        self.polls = 0

    def shell(self, ctx, cluster_name, remote, args, stdout=None, **kwargs):
        if args[:3] == ['ceph', 'orch', 'host']:
            self.polls += 1
            stdout.write(json.dumps([{'hostname': 'host1'},
                                     {'hostname': self.hostname}]))
        elif args[:3] == ['ceph', 'config-key', 'ls']:
            keys = ['mgr/cephadm/host.host1', 'mgr/cephadm/inventory']
            if self.polls > self.saved_after:
                keys.append(f'mgr/cephadm/host.{self.hostname}')
            stdout.write(json.dumps(keys))
        else:
            stdout.write(json.dumps({'host1': {}, self.hostname: {}}))
        return type('Result', (), {'stdout': stdout})()


@pytest.fixture
def slept(monkeypatch):
    slept = []
    monkeypatch.setattr(time, 'sleep', slept.append)
    return slept


def test_waits_for_a_slow_serve_loop_pass(monkeypatch, slept):
    # 901628: still unsaved when the old 10 tries ran out after 50 seconds
    cluster = Cluster('host2', saved_after=12)
    monkeypatch.setattr(cephadm, '_shell', cluster.shell)
    cephadm._wait_for_host_saved(None, 'ceph', None, 'host2')
    assert cluster.polls == 13
    assert sum(slept) == 60


def test_gives_up_on_a_host_never_saved(monkeypatch, slept):
    cluster = Cluster('host2', saved_after=10000)
    monkeypatch.setattr(cephadm, '_shell', cluster.shell)
    with pytest.raises(MaxWhileTries):
        cephadm._wait_for_host_saved(None, 'ceph', None, 'host2')
    assert 250 < sum(slept) <= 300
