"""
Unit tests for OSDThrasher.test_pool_min_size, run from the qa directory:

pytest tasks/tests/test_ceph_manager_min_size.py
"""
from unittest import mock

import pytest

from tasks import ceph_manager

NONE = 2147483647


def make_thrasher(acting_sets):
    thrasher = ceph_manager.OSDThrasher.__new__(ceph_manager.OSDThrasher)
    thrasher.log = lambda msg: None
    thrasher.config = {'test_min_size_duration': 2, 'timeout': 1}
    thrasher.ceph_objectstore_tool = False
    thrasher.live_osds = list(range(8))
    thrasher.in_osds = list(range(8))
    thrasher.dead_osds = []
    thrasher.out_osds = []
    thrasher.killed = []

    def all_up_in():
        thrasher.live_osds = list(range(8))
        thrasher.in_osds = list(range(8))
        thrasher.dead_osds = []
        thrasher.out_osds = []

    thrasher.all_up = lambda: None
    thrasher.all_up_in = all_up_in
    thrasher.get_k_m_ec_pool = lambda pool, pool_json: (2, 2)
    thrasher.get_rand_pg_acting_set = mock.Mock(side_effect=acting_sets)
    mgr = mock.MagicMock()
    mgr.get_osd_dump_json.return_value = {
        'pools': [{'pool_name': 'ec', 'pool': 1, 'type': 3, 'min_size': 3}]}
    mgr.all_active_or_peered.return_value = True
    mgr.kill_osd.side_effect = thrasher.killed.append
    thrasher.ceph_manager = mgr
    return thrasher


@pytest.mark.parametrize('first', [
    [1, 1, 2, 3],     # one osd holds two shards
    [NONE, 1, 2, 3],  # a hole
    [1, 2, 3, 4],     # stale stats: osd 1 is already dead
], ids=['repeated', 'hole', 'dead'])
def test_kills_only_live_osds_of_a_whole_acting_set(first):
    thrasher = make_thrasher([first, [4, 5, 6, 7]])
    if first == [1, 2, 3, 4]:
        thrasher.live_osds.remove(1)
        thrasher.dead_osds.append(1)
    clock = iter([0, 0, 0, 5])
    with mock.patch.object(ceph_manager, 'time') as fake_time:
        fake_time.time.side_effect = lambda: next(clock)
        thrasher.test_pool_min_size()
    assert thrasher.killed == [4, 5]
