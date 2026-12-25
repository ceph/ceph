from unittest import mock

from tasks.ceph_manager import OSDThrasher


class FakeThrasher(object):
    def __init__(self, pgs):
        self.ceph_manager = mock.Mock()
        self.ceph_manager.get_pg_stats.return_value = pgs

    def log(self, msg):
        pass


def pick(pgs, pool_id):
    with mock.patch('teuthology.contextutil.time.sleep'):
        return OSDThrasher.get_rand_pg_acting_set(FakeThrasher(pgs), pool_id)


class TestGetRandPgActingSet(object):
    def test_pool_without_pgs(self):
        # the pool from the osd dump was just created, or just removed
        assert pick([{'pgid': '1.0', 'acting': [0, 1, 2]}], 2) is None

    def test_no_pgs(self):
        assert pick([], None) is None

    def test_pool_pg(self):
        pgs = [{'pgid': '1.0', 'acting': [0, 1, 2]},
               {'pgid': '2.3', 'acting': [3, 4, 5]}]
        assert pick(pgs, 2) == [3, 4, 5]
