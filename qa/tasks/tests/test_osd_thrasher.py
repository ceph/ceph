"""
Unit tests for OSDThrasher in ceph_manager.py, run from the qa directory:

pytest tasks/tests/test_osd_thrasher.py
"""
import logging
import random
from unittest.mock import MagicMock

from tasks.ceph_manager import OSDThrasher


def make_thrasher(num_osds, min_in):
    thrasher = OSDThrasher.__new__(OSDThrasher)
    thrasher.logger = logging.getLogger(__name__)
    thrasher.ceph_manager = MagicMock()
    thrasher.ceph_objectstore_tool = False
    thrasher.random_eio = 0
    thrasher.revive_timeout = 150
    thrasher.minin = min_in
    thrasher.in_osds = list(range(num_osds))[:min_in]
    thrasher.out_osds = list(range(num_osds))[min_in:]
    thrasher.live_osds = list(range(num_osds))
    thrasher.dead_osds = []
    thrasher.test_bluestore_reshard_action = MagicMock()
    return thrasher


def test_bluestore_reshard_keeps_min_in():
    random.seed(0)
    thrasher = make_thrasher(num_osds=8, min_in=2)
    for _ in range(100):
        thrasher.test_bluestore_reshard()
        assert len(thrasher.in_osds) >= 2, thrasher.in_osds
        assert sorted(thrasher.live_osds) == list(range(8))
