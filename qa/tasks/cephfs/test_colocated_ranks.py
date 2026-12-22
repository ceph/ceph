"""
Several MDS ranks in one ceph-mds process (mds_instances > 1).

Needs a ceph-mds whose mds_instances is at least 3: two active ranks and a
standby in the same process. With vstart:

    MDS=1 MDS_INSTANCES=3 ../src/vstart.sh -n ...
"""

import logging
import os
import signal
import time
from io import StringIO
from textwrap import dedent

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from teuthology.exceptions import CommandFailedError

log = logging.getLogger(__name__)

# rewrites files v0..v<n-1> with an increasing version until <stop> exists
WRITER = dedent("""
    import os, time
    d, stop, n = "{path}", "{stop}", {n}
    os.makedirs(d, exist_ok=True)
    v = 0
    worst = 0
    while not os.path.exists(stop):
        v += 1
        for i in range(n):
            t = time.monotonic()
            with open(os.path.join(d, f"v{{i}}"), "w") as f:
                f.write(str(v))
            worst = max(worst, time.monotonic() - t)
        # an export gives up while a client keeps the dir's locks busy
        time.sleep(0.5)
    print(v, worst)
""")

# fails if a file's version ever goes back: a stale read
READER = dedent("""
    import os, sys, time
    d, stop, n = "{path}", "{stop}", {n}
    seen = [0] * n
    reads = 0
    worst = 0
    while not os.path.exists(stop):
        for i in range(n):
            t = time.monotonic()
            try:
                with open(os.path.join(d, f"v{{i}}")) as f:
                    s = f.read()
            except FileNotFoundError:
                continue
            worst = max(worst, time.monotonic() - t)
            if not s:
                continue
            v = int(s)
            if v < seen[i]:
                print(f"stale read of v{{i}}: {{v}} after {{seen[i]}}")
                sys.exit(1)
            seen[i] = v
            reads += 1
    print(reads, worst)
""")

# creates, writes and unlinks files in <path> until <stop> exists, and
# prints the longest single iteration in seconds
CHURN = dedent("""
    import os, time
    d, stop, size = "{path}", "{stop}", {size}
    os.makedirs(d, exist_ok=True)
    buf = b"x" * size
    i, worst = 0, 0.0
    while not os.path.exists(stop):
        t = time.monotonic()
        p = os.path.join(d, f"f{{i % 64}}")
        with open(p, "wb") as f:
            f.write(buf)
        os.stat(p)
        if {unlink}:
            os.unlink(p)
        worst = max(worst, time.monotonic() - t)
        i += 1
    print(f"{{i}} {{worst:.3f}}")
""")


class TestColocatedRanks(CephFSTestCase):
    MDSS_REQUIRED = 1
    CLIENTS_REQUIRED = 2

    def setUp(self):
        super().setUp()
        self.proc = sorted(self.mds_cluster.mds_ids)[0]
        n = self.fs.mds_asok(['config', 'get', 'mds_instances'],
                             mds_id=self.proc)['mds_instances']
        if int(n) < 3:
            self.skipTest(f"mds.{self.proc} runs {n} MDS daemons, need 3")

        # only this process may hold ranks
        for other in self.mds_cluster.mds_ids:
            if other != self.proc:
                self.mds_cluster.mds_stop(other)
                self.mds_cluster.mds_fail(other)
        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        for rank in (0, 1):
            name = self.fs.get_rank(rank=rank, status=self.status)['name']
            self.assertEqual(self.mds_cluster.mds_process(name), self.proc)
        # a pin moves only a directory with cached entries
        self.mount_a.run_shell(['mkdir', 'r0', 'r1'])
        self.mount_a.run_shell(['touch', 'r0/.keep', 'r1/.keep'])
        self.mount_a.setfattr('r0', 'ceph.dir.pin', '0')
        self.mount_a.setfattr('r1', 'ceph.dir.pin', '1')
        self._wait_subtrees([('/r0', 0), ('/r1', 1)], rank='all',
                            status=self.status, path='/r')

    def _create(self, mount, path, n, sync=False):
        # run_shell: create_n_files' stdin-killer gives up after 5 s in
        # vstart_runner
        script = dedent(f"""
            import os
            os.makedirs("{path}", exist_ok=True)
            for i in range({n}):
                with open(f"{path}/f_{{i}}", "w") as f:
                    f.write(str(i))
                    if {sync}:
                        os.fsync(f.fileno())
        """)
        mount.run_shell(['python3', '-c', script], timeout=900)

    def _count(self, mount, path):
        try:
            return len(mount.ls(path))
        except CommandFailedError:
            return 0

    def _config_set(self, key, value):
        self.config_set('mds', key, value)
        self.addCleanup(self.config_rm, 'mds', key)

    def _pid(self):
        path = self.fs.mds_asok(['config', 'get', 'pid_file'],
                                mds_id=self.proc)['pid_file']
        remote = self.fs.mon_manager.find_remote('mds', self.proc)
        out = remote.run(args=['cat', path], stdout=StringIO())
        return int(out.stdout.getvalue().strip())

    def _gid(self, rank, status=None):
        return self.fs.get_rank(rank=rank, status=status)['gid']

    def _process_inodes(self):
        # mds_mem counts the inodes of every rank of the process
        return self.fs.rank_asok(['perf', 'dump', 'mds_mem'],
                                 rank=0)['mds_mem']['ino']

    def _rank_inodes(self):
        return sum(self.fs.rank_asok(['perf', 'dump', 'mds'],
                                     rank=r)['mds']['inodes'] for r in (0, 1))

    def _assert_no_damage(self):
        for rank in (0, 1):
            self.assertEqual(self.fs.rank_tell(['damage', 'ls'], rank=rank), [])

    def _background(self, mount, script, **kwargs):
        return mount._run_python(script.format(**kwargs))

    def _stop(self, mount, *procs):
        mount.run_shell(['touch', 'stop'])
        out = []
        for p in procs:
            p.wait()
            out.append(p.stdout.getvalue().strip())
        mount.run_shell(['rm', 'stop'])
        return out

    def _paths(self, mount, path):
        return dict(path=os.path.join(mount.hostfs_mntpt, path),
                    stop=os.path.join(mount.hostfs_mntpt, 'stop'))

    def _move(self, path, rank, timeout=60):
        self.mount_a.setfattr(path, 'ceph.dir.pin', str(rank))
        self._wait_subtrees([(f'/{path}', rank)], rank=rank,
                            path=f'/{path}', timeout=timeout)

    def test_export_with_client_io(self):
        """
        Move a directory back and forth between two ranks of the process
        while one client rewrites files in it and another reads them.
        """
        self.mount_a.run_shell(['mkdir', 'd'])
        self._create(self.mount_a, 'd/bulk', 2000)
        writer = self._background(self.mount_a, WRITER, n=50,
                                  **self._paths(self.mount_a, 'd/v'))
        self.wait_until_true(
            lambda: self._count(self.mount_b, 'd/v') == 50, timeout=60)
        reader = self._background(self.mount_b, READER, n=50,
                                  **self._paths(self.mount_b, 'd/v'))
        for rank in (1, 0, 1):
            self._move('d', rank)
            time.sleep(2)
        w, r = self._stop(self.mount_a, writer, reader)
        (versions, wworst), (reads, rworst) = w.split(), r.split()
        log.info(f"writer reached version {versions}, reader read {reads}, "
                 f"slowest open+write {wworst} s, open+read {rworst} s")
        self.assertGreater(int(reads), 0)
        # nothing in an export may wait for the next tick
        tick = float(self.fs.mds_asok(['config', 'get', 'mds_tick_interval'],
                                      mds_id=self.proc)['mds_tick_interval'])
        self.assertLess(max(float(wworst), float(rworst)), tick * 0.8)
        for i in range(50):
            self.assertEqual(self.mount_b.read_file(f'd/v/v{i}'), versions)
        self.assertEqual(len(self.mount_b.ls('d/bulk')), 2000)
        self._assert_no_damage()

    def test_import_journals_only_dirty(self):
        """
        A co-located import of clean dentries without caps writes much less
        to the importer's journal than an ordinary import.
        """
        self._create(self.mount_a, 'd', 2000)
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()

        def import_bytes(rank, dirty_only):
            self._config_set('mds_import_colocated_journal_dirty_only',
                             dirty_only)
            for r in (0, 1):
                self.fs.rank_asok(['flush', 'journal'], rank=r)
            before = self.fs.rank_asok(['perf', 'dump', 'mds_log'],
                                       rank=rank)['mds_log']['wrpos']
            self._move('d', rank)
            self.fs.rank_asok(['flush', 'journal'], rank=rank)
            after = self.fs.rank_asok(['perf', 'dump', 'mds_log'],
                                      rank=rank)['mds_log']['wrpos']
            return after - before

        full = import_bytes(1, False)
        import_bytes(0, False)
        dirty_only = import_bytes(1, True)
        log.info(f"journal bytes of the import: {full} as usual, "
                 f"{dirty_only} with dirty dentries only")
        self.assertLess(dirty_only * 4, full)
        self.assertEqual(len(self.mount_a.ls('d')), 2000)
        self._assert_no_damage()

    def test_lazy_caps_client_without_importer_session(self):
        """
        A client that held caps only from the exporter gets them from the
        importer after the move, and reconnects them to the importer when
        it fails.
        """
        n = 1000
        self._create(self.mount_a, 'd', n)
        client_b = self.mount_b.get_global_id()
        self.assertNotIn(client_b,
                         [s['id'] for s in self._session_list(rank=1)])
        holder = self.mount_b.open_n_background('d', n)
        self.wait_until_true(
            lambda: self._session_caps(client_b, rank=0) >= n, timeout=60)

        self._move('d', 1)
        self.wait_until_true(
            lambda: self._session_caps(client_b, rank=1) >= n, timeout=60)
        self.assertLess(self._session_caps(client_b, rank=0), 10)
        self.mount_b.run_shell(['stat', 'd/file_0'])

        gid0 = self._gid(0)
        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()
        self.wait_until_true(
            lambda: self._session_caps(client_b, rank=1) >= n, timeout=60)
        log.info(f"rank 0 kept its daemon: {gid0 == self._gid(0)}")
        self.mount_b.kill_background(holder)
        self.mount_b.run_shell(['ls', 'd'])
        self._assert_no_damage()

    def _session_caps(self, client_id, rank):
        for s in self._session_list(rank=rank):
            if s['id'] == client_id:
                return s['num_caps']
        return 0

    def test_fail_rank_restarts_daemon_alone(self):
        """
        Failing one co-located rank restarts only its daemon: the process,
        the other rank and its clients go on, and the cache of the failed
        rank is freed.
        """
        n = 5000
        self._create(self.mount_b, 'r1', n)
        self.mount_b.umount_wait()
        self.fs.rank_asok(['flush', 'journal'], rank=1)
        self.wait_until_true(lambda: self._process_inodes() >= n, timeout=60)

        pid, gid0 = self._pid(), self._gid(0)
        rank1 = self.fs.get_rank(rank=1)
        churn = self._background(self.mount_a, CHURN, size=4096, unlink=False,
                                 **self._paths(self.mount_a, 'r0/churn'))
        time.sleep(2)
        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()
        (result,) = self._stop(self.mount_a, churn)
        log.info(f"rank 0 load: {result} (iterations, longest in s)")

        self.assertEqual(self._pid(), pid)
        self.assertEqual(self._gid(0, status=self.status), gid0)
        self.wait_until_true(
            lambda: rank1['name'] in
                [i['name'] for i in self.fs.status().get_all()], timeout=60)
        self.assertNotEqual(
            self.fs.status().get_mds(rank1['name'])['gid'], rank1['gid'])
        # the new rank may load the files again; the old one must be gone
        self.wait_until_true(
            lambda: self._process_inodes() < self._rank_inodes() + n / 2,
            timeout=60)
        self.mount_b.mount_wait()
        self.assertEqual(len(self.mount_b.ls('r1')), n)
        self._assert_no_damage()

    def test_fail_rank_with_busy_purge_queue(self):
        """
        Failing a co-located rank while its purge queue is busy leaves the
        process running (the purge queue's error handler ran twice).
        """
        pid, gid0 = self._pid(), self._gid(0)
        churn = self._background(self.mount_b, CHURN, size=256 * 1024,
                                 unlink=True,
                                 **self._paths(self.mount_b, 'r1/churn'))
        for _ in range(4):
            time.sleep(5)
            self.fs.rank_fail(rank=1)
            self.status = self.fs.wait_for_daemons()
            self.assertTrue(self.mds_cluster.mds_is_running(self.proc))
        (result,) = self._stop(self.mount_b, churn)
        log.info(f"rank 1 load: {result} (iterations, longest in s)")
        self.assertEqual(self._pid(), pid)
        self.assertEqual(self._gid(0, status=self.status), gid0)
        self._assert_no_damage()

    def test_kill_process(self):
        """
        Kill the process that holds both ranks: both recover, and the data
        the clients wrote is there.
        """
        self._create(self.mount_a, 'r0', 500, sync=True)
        self._create(self.mount_a, 'r1', 500)
        holder = self.mount_b.open_n_background('r1/held', 100)
        self.wait_until_true(
            lambda: self._count(self.mount_a, 'r1/held') == 100, timeout=60)

        self.mds_cluster.mds_signal(self.proc, signal.SIGKILL)
        self.wait_until_true(
            lambda: not self.mds_cluster.mds_is_running(self.proc), timeout=60)
        self.mds_cluster.mds_fail(self.proc)
        self.mds_cluster.mds_restart(self.proc)
        self.status = self.fs.wait_for_daemons(timeout=300)

        for rank in (0, 1):
            name = self.fs.get_rank(rank=rank, status=self.status)['name']
            self.assertEqual(self.mds_cluster.mds_process(name), self.proc)
        for d in ('r0', 'r1'):
            self.assertEqual(len(self.mount_a.ls(d)), 501 if d == 'r1' else 500)
            self.assertEqual(self.mount_a.read_file(f'{d}/f_499'), '499')
        self.mount_b.kill_background(holder)
        self._create(self.mount_a, 'r1/after', 10, sync=True)
        self._assert_no_damage()

    def test_pin_moves_after_exporter_trim(self):
        """
        After a co-located export, the exporter trims only what it exported.
        A pinned directory whose dentries are clean and uncapped must still
        move when its pin changes.
        """
        n = 3000
        self.mount_a.run_shell(['mkdir', 'mv'])
        for d in ('a', 'b'):
            self._create(self.mount_a, f'mv/{d}', n)
        self.mount_a.umount_wait()
        self.mount_b.umount_wait()
        for rank in (0, 1):
            self.fs.rank_asok(['flush', 'journal'], rank=rank)
        self.mount_a.mount_wait()

        self._move('mv/a', 1)
        self._move('mv/b', 1, timeout=60)
        self.assertEqual(len(self.mount_a.ls('mv/b')), n)
        self._assert_no_damage()
