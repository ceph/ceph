from io import StringIO
from unittest import mock

from tasks.ceph_manager import OSDThrasher


class Proc(object):
    def __init__(self, stdout=''):
        self.exitstatus = 0
        self.stdout = StringIO(stdout)
        self.stderr = StringIO()


class FakeThrasher(object):
    def __init__(self, live, dead, pgs):
        self.live_osds = list(live)
        self.dead_osds = list(dead)
        self.in_osds = list(live) + list(dead)
        self.out_osds = []
        self.pgs = pgs
        self.chance_move_pg = 1.0
        self.ceph_objectstore_tool = True
        self.tool_calls = []
        self.remote = mock.Mock()
        self.remote.run.return_value = Proc()
        self.ceph_manager = mock.Mock()
        self.ceph_manager.rook = False
        self.ceph_manager.cephadm = False
        self.ceph_manager.get_filepath.return_value = \
            '/var/lib/ceph/osd/ceph-{id}'
        self.ceph_manager.find_remote.return_value = self.remote

    def log(self, msg):
        pass

    def run_ceph_objectstore_tool(self, remote, osd, cmd):
        op = cmd[cmd.index('--op') + 1]
        self.tool_calls.append((osd, op))
        if op == 'list-pgs':
            return Proc(''.join(p + '\n' for p in self.pgs.get(osd, [])))
        return Proc()


def kill(thrasher, osd):
    OSDThrasher.kill_osd(thrasher, osd=osd)
    return thrasher.tool_calls


class TestKillOsdMovePg(object):
    def test_move_keeps_exporter_copy(self):
        # osd.4 died first and may hold the only copy of writes acknowledged
        # while it served the PG alone; the PG moves from it to osd.2
        t = FakeThrasher(live=[0, 1, 2], dead=[4], pgs={'osd.4': ['2.d']})
        calls = kill(t, 2)
        assert ('osd.4', 'export') in calls
        assert ('osd.2', 'import') in calls
        assert ('osd.4', 'remove') not in calls

    def test_same_osd_still_removes(self):
        t = FakeThrasher(live=[0, 1, 2], dead=[], pgs={'osd.2': ['2.d']})
        calls = kill(t, 2)
        assert calls.index(('osd.2', 'export')) < \
            calls.index(('osd.2', 'remove')) < \
            calls.index(('osd.2', 'import'))

    def test_importer_has_pg_imports_back(self):
        # the importer already has the PG, so the export goes back where it
        # came from, which needs the remove first
        t = FakeThrasher(live=[0, 1, 2], dead=[4],
                         pgs={'osd.4': ['2.d'], 'osd.2': ['2.d']})
        calls = kill(t, 2)
        assert calls.index(('osd.4', 'remove')) < \
            calls.index(('osd.4', 'import'))
        assert ('osd.2', 'import') not in calls
