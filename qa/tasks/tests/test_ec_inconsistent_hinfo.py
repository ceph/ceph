"""
Unit tests for the scrub checks in ec_inconsistent_hinfo.py

Run from the qa directory with the packages in tasks/tests/requirements.txt:

pytest tasks/tests/test_ec_inconsistent_hinfo.py
"""
import logging

import pytest

from tasks import ceph_manager, ec_inconsistent_hinfo
from tasks.ceph_manager import CephManager

PGID = '2.0'


class FakeCluster(CephManager):
    """
    One PG. A scrub request completes on the next stats query unless it is
    one of the first 'lost' requests, which never reach the primary.
    """
    def __init__(self, lost, damaged):
        self.log = logging.getLogger('fake-cluster').info
        self.lost = lost
        self.damaged = damaged
        self.requests = []
        self.pending = None
        self.stamp = 0
        self.inconsistent = False

    def get_pool_dump(self, pool):
        return {'pool': 2}

    def raw_cluster_cmd(self, *args, **kwargs):
        assert args[0] == 'pg' and args[2] == PGID
        self.requests.append(args[1])
        if len(self.requests) > self.lost:
            self.pending = args[1]
        return ''

    def flush_pg_stats(self, osds, no_wait=None, wait_for_mon=300):
        pass

    def get_pg_stats(self):
        if self.pending:
            if self.pending == 'repair':
                self.damaged = False
            self.inconsistent = self.damaged
            self.stamp += 1
            self.pending = None
        state = 'active+clean' + ('+inconsistent' if self.inconsistent else '')
        return [{'pgid': PGID,
                 'state': state,
                 'last_scrub_stamp': str(self.stamp)}]


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(ceph_manager.time, 'sleep', lambda s: None)


def test_deep_scrub_then_repair():
    cluster = FakeCluster(lost=0, damaged=True)
    ec_inconsistent_hinfo.scrub_and_check(cluster, 'pool', PGID,
                                          'deep-scrub', True)
    ec_inconsistent_hinfo.scrub_and_check(cluster, 'pool', PGID,
                                          'repair', False)
    assert cluster.requests == ['deep-scrub', 'repair']


def test_lost_repair_is_resent():
    cluster = FakeCluster(lost=0, damaged=True)
    ec_inconsistent_hinfo.scrub_and_check(cluster, 'pool', PGID,
                                          'deep-scrub', True)
    cluster.lost = 2
    ec_inconsistent_hinfo.scrub_and_check(cluster, 'pool', PGID,
                                          'repair', False)
    assert cluster.requests == ['deep-scrub', 'repair', 'repair']


def test_lost_deep_scrub_is_resent():
    cluster = FakeCluster(lost=1, damaged=True)
    ec_inconsistent_hinfo.scrub_and_check(cluster, 'pool', PGID,
                                          'deep-scrub', True)
    assert cluster.requests == ['deep-scrub', 'deep-scrub']


def test_wrong_state_fails():
    cluster = FakeCluster(lost=0, damaged=False)
    with pytest.raises(AssertionError):
        ec_inconsistent_hinfo.scrub_and_check(cluster, 'pool', PGID,
                                              'deep-scrub', True)
