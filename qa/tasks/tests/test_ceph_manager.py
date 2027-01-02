from unittest.mock import Mock

import pytest

from tasks import ceph_manager


class RecoveryBarrierReached(Exception):
    pass


@pytest.fixture
def thrasher(monkeypatch):
    thrasher = ceph_manager.OSDThrasher.__new__(ceph_manager.OSDThrasher)
    thrasher.config = {'timeout': 1200}
    thrasher.in_osds = [0, 2, 3, 8, 10, 14, 15]
    thrasher.out_osds = [9, 7, 6, 1, 12, 4, 5, 11, 13]
    thrasher.live_osds = list(range(16))
    thrasher.dead_osds = []
    thrasher.stopping = False
    thrasher.random_eio = 0
    thrasher.log = Mock()
    thrasher.ceph_manager = Mock()
    thrasher.ceph_manager.wait_for_recovery.side_effect = RecoveryBarrierReached
    thrasher.test_map_discontinuity = Mock(side_effect=RecoveryBarrierReached)
    thrasher.choose_action = Mock(side_effect=RecoveryBarrierReached)
    thrasher.revive_osd = Mock(side_effect=AssertionError('dead budget exceeded'))
    monkeypatch.setattr(ceph_manager.random, 'uniform', lambda *args: 0)
    return thrasher


@pytest.mark.parametrize('dead', [[], [1, 13]])
@pytest.mark.parametrize('map_discontinuity', [False, True])
def test_recovery_barrier_restores_live_out_osds(thrasher, dead, map_discontinuity):
    thrasher.config['max_dead'] = len(dead)
    thrasher.config['chance_test_map_discontinuity'] = int(map_discontinuity)
    thrasher.dead_osds = dead.copy()
    thrasher.live_osds = [osd for osd in range(16) if osd not in dead]
    live_out = set(thrasher.out_osds) - set(dead)

    with pytest.raises(RecoveryBarrierReached):
        thrasher._do_thrash()

    assert set(thrasher.in_osds) == set(thrasher.live_osds)
    assert set(thrasher.out_osds) == set(dead)
    assert thrasher.dead_osds == dead
    assert {call.args[0] for call in thrasher.ceph_manager.mark_in_osd.call_args_list} == live_out
    thrasher.revive_osd.assert_not_called()


def test_fault_injection_between_recovery_barriers_keeps_out_osds(thrasher, monkeypatch):
    monkeypatch.setattr(ceph_manager.random, 'uniform', lambda *args: 1)
    original_in = thrasher.in_osds.copy()
    original_out = thrasher.out_osds.copy()

    with pytest.raises(RecoveryBarrierReached):
        thrasher._do_thrash()

    assert thrasher.in_osds == original_in
    assert thrasher.out_osds == original_out
    thrasher.ceph_manager.mark_in_osd.assert_not_called()
    thrasher.ceph_manager.wait_for_recovery.assert_not_called()
