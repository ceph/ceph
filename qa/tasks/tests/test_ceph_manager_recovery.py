"""
Unit tests for the OSD thrasher's wait for recovery, run from the qa
directory:

pytest tasks/tests/test_ceph_manager_recovery.py
"""
import pytest

from tasks import ceph_manager
from tasks.ceph_manager import CephManager, OSDThrasher, CRUSH_ITEM_NONE

NONE = CRUSH_ITEM_NONE


class Clock:
    def __init__(self):
        self.now = 0.0

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(ceph_manager.time, 'time', c.time)
    monkeypatch.setattr(ceph_manager.time, 'sleep', c.sleep)
    return c


def stuck_manager(recovered_after=None):
    """
    A CephManager whose PGs make no recovery progress and stay unrecovered
    until recovered_after() returns True.
    """
    manager = object.__new__(CephManager)
    manager.log = lambda msg: None
    manager.get_is_making_recovery_progress = lambda: False
    manager.get_num_active_recovered = lambda: 24
    manager.dump_pgs_not_active_clean = lambda: None
    manager.is_recovered = recovered_after or (lambda: False)
    return manager


def test_wait_for_recovery_times_out(clock):
    manager = stuck_manager()
    with pytest.raises(AssertionError):
        manager.wait_for_recovery(timeout=1200)
    with pytest.raises(AssertionError):
        manager.wait_for_recovery(timeout=1200, on_stall=lambda: False)


def test_wait_for_recovery_on_stall_restarts_timeout(clock):
    state = {'stalls': 0}

    def on_stall():
        state['stalls'] += 1
        return True

    manager = stuck_manager(recovered_after=lambda: state['stalls'] > 0)
    manager.wait_for_recovery(timeout=1200, on_stall=on_stall)
    assert state['stalls'] == 1
    assert 1200 <= clock.now < 1300


def test_get_pgs_below_min_size():
    manager = object.__new__(CephManager)
    manager.get_osd_dump_json = lambda: {'pools': [
        {'pool': 1, 'min_size': 1}, {'pool': 7, 'min_size': 5}]}
    manager.get_pg_stats = lambda: [
        # job 896614: a pool created with 5 of 16 osds out, MSR rule
        # 3 hosts x 2 osds on 4 hosts
        {'pgid': '7.c', 'state': 'undersized+peered',
         'up': [10, 11, 9, 4, NONE, NONE]},
        {'pgid': '7.d', 'state': 'active+undersized+degraded',
         'up': [10, 11, 9, 4, NONE, NONE]},
        {'pgid': '7.e', 'state': 'peering', 'up': [1, 3, 4, 7, 9, 10]},
        {'pgid': '1.0', 'state': 'active+clean', 'up': [5, 9, 1]},
    ]
    assert manager.get_pgs_below_min_size() == ['7.c']


def thrasher(pgs, out_osds):
    t = object.__new__(OSDThrasher)
    t.log = lambda msg: None
    t.in_osds = [1, 3, 4, 5, 7, 8, 9, 10, 11, 12, 14]
    t.out_osds = list(out_osds)
    t.dead_osds = []
    marked = []
    t.ceph_manager = type('Manager', (), {
        'get_pgs_below_min_size': lambda self: pgs,
        'mark_in_osd': lambda self, osd: marked.append(osd),
    })()
    return t, marked


def test_in_osds_for_pgs_below_min_size():
    t, marked = thrasher(['7.c'], [0, 2, 6, 13, 15])
    assert t.in_osds_for_pgs_below_min_size()
    assert marked == [0, 2, 6, 13, 15]
    assert t.out_osds == []
    assert sorted(t.in_osds) == list(range(16))


def test_in_osds_for_pgs_below_min_size_nothing_to_do():
    t, marked = thrasher([], [0, 2])
    assert not t.in_osds_for_pgs_below_min_size()
    t, marked = thrasher(['7.c'], [])
    assert not t.in_osds_for_pgs_below_min_size()
    assert marked == []
