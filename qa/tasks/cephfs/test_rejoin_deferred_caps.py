"""
Tests for mds_rejoin_defer_readonly_caps: rejoin does not load the inodes
of clean read-only caps; their caps are attached when the inodes are loaded.
"""

import logging
import os
import signal
import time
from io import StringIO
from textwrap import dedent

from tasks.cephfs.cephfs_test_case import CephFSTestCase

log = logging.getLogger(__name__)

MDS_RESTART_GRACE = 60


class DeferredCapsTestCase(CephFSTestCase):
    def setUp(self):
        super().setUp()
        self.config_set('mds', 'mds_rejoin_defer_readonly_caps', 'true')
        # attach only on demand, unless a test turns the background load on
        self.config_set('mds', 'mds_rejoin_deferred_caps_open_max', '0')

    def tearDown(self):
        for key in ('mds_rejoin_defer_readonly_caps',
                    'mds_rejoin_deferred_caps_open_max',
                    'mds_max_caps_per_client'):
            self.config_rm('mds', key)
        super().tearDown()

    def _cache_perf(self, rank=0):
        return self.fs.rank_asok(['perf', 'dump', 'mds_cache'], rank=rank)['mds_cache']

    def _session(self, mount, rank=0, gid=None):
        ls = self.fs.rank_asok(['session', 'ls'], rank=rank)
        if gid is None:
            gid = mount.get_global_id()
        for s in ls:
            if s['id'] == gid:
                return s
        return None

    def _write_files(self, mount, d, n, content='v1'):
        # write with the other client: the writer keeps buffer caps, which
        # are not deferred
        mount.run_shell(['mkdir', '-p', d])
        mount.run_python(dedent(f"""
            import os
            for i in range({n}):
                with open(os.path.join("{mount.hostfs_mntpt}", "{d}", "f%d" % i), "w") as f:
                    f.write("{content}")
            """))
        return [os.path.join(d, f'f{i}') for i in range(n)]

    def _hold_open(self, mount, paths):
        """
        Open the files read-only, read them, and keep them open until stdin
        closes.
        """
        ready = os.path.join(mount.hostfs_mntpt, '..', f'ready.{mount.client_id}')
        mount.client_remote.run(args=['rm', '-f', ready])
        abs_paths = [os.path.join(mount.hostfs_mntpt, p) for p in paths]
        proc = mount._run_python(dedent(f"""
            import fcntl, os, sys, time
            fcntl.fcntl(sys.stdin, fcntl.F_SETFL,
                        fcntl.fcntl(sys.stdin, fcntl.F_GETFL) | os.O_NONBLOCK)
            fds = []
            for p in {abs_paths!r}:
                fd = os.open(p, os.O_RDONLY)
                os.read(fd, 4096)
                fds.append(fd)
            open("{ready}", "w").close()
            while True:
                try:
                    if os.read(0, 4096) == b"":
                        break
                except BlockingIOError:
                    pass
                time.sleep(1)
            """))
        mount.background_procs.append(proc)
        self.wait_until_true(
            lambda: mount.client_remote.run(args=['test', '-f', ready],
                                            check_status=False).exitstatus == 0,
            timeout=120)
        return proc

    def _flush(self, rank=0):
        # take the opens out of the journal, so that replay does not load them
        for _ in range(2):
            self.fs.rank_asok(['flush', 'journal'], rank=rank)

    def _failover(self, rank=0, flush=True, timeout=MDS_RESTART_GRACE):
        if flush:
            self._flush(rank)
        old = self.fs.get_rank(rank=rank)['gid']
        self.fs.rank_fail(rank=rank)

        def replaced():
            try:
                info = self.fs.get_rank(rank=rank)
            except RuntimeError:
                return False
            return info['gid'] != old and info['state'] == 'up:active'
        self.wait_until_true(replaced, timeout=timeout, period=1)

    def _anchor_opens(self, rank=0):
        """
        The holder's opens were served from the caps its lookups got, so the
        MDS does not know the files are open and has no open file table
        anchors for them. A failover without deferral attaches the caps with
        the wanted caps from the reconnect, which anchors them.
        """
        self.config_set('mds', 'mds_rejoin_defer_readonly_caps', 'false')
        self._failover(rank=rank)
        self.config_set('mds', 'mds_rejoin_defer_readonly_caps', 'true')

    def _signal(self, mount, sig, pid):
        # vstart_runner drops the sudo when it runs as an ordinary user
        mount.client_remote.run(args=['sudo', 'kill', f'-{sig}', str(pid)])


class TestDeferredCaps(DeferredCapsTestCase):
    CLIENTS_REQUIRED = 2
    MDSS_REQUIRED = 2

    def test_attach_on_access(self):
        """
        Read-only caps held across a failover are deferred; another client's
        write attaches them and the holder reads the new data.
        """
        files = self._write_files(self.mount_b, 'd', 20)
        self._hold_open(self.mount_a, files)
        self._failover()

        perf = self._cache_perf()
        self.assertGreaterEqual(perf['deferred_caps'], len(files))
        s = self._session(self.mount_a)
        self.assertGreaterEqual(s['num_deferred_caps'], len(files))
        self.assertGreaterEqual(s['num_caps'], s['num_deferred_caps'] + 1)

        self.mount_b.write_file('d/f0', 'v2')
        self.assertEqual(self.mount_a.read_file('d/f0'), 'v2')
        for f in files[1:]:
            self.assertEqual(self.mount_a.read_file(f), 'v1')

        perf = self._cache_perf()
        self.assertGreaterEqual(perf['deferred_caps_attached'], len(files))
        s = self._session(self.mount_a)
        self.assertEqual(s['num_deferred_caps'], 0)

    def test_background_load(self):
        """
        With mds_rejoin_deferred_caps_open_max > 0 the deferred caps are
        attached in the background after the rank is active.
        """
        self.config_set('mds', 'mds_rejoin_deferred_caps_open_max', '100')
        files = self._write_files(self.mount_b, 'd', 200)
        self._hold_open(self.mount_a, files)
        self._failover()
        self.wait_until_true(lambda: self._cache_perf()['deferred_caps'] == 0,
                             timeout=60, period=1)
        self.assertGreaterEqual(self._cache_perf()['deferred_caps_attached'],
                                len(files))
        self.mount_b.write_file('d/f7', 'v2')
        self.assertEqual(self.mount_a.read_file('d/f7'), 'v2')

    def test_writer_size_recovery(self):
        """
        A writer that does not reconnect still gets its file size recovered:
        the open file table flags the inode as writeable, so rejoin loads it.
        """
        self._write_files(self.mount_b, 'ro', 20)
        self._hold_open(self.mount_a, [f'ro/f{i}' for i in range(20)])

        # write straight to the OSDs so that the data is there but the size
        # only in the client's caps
        self.mount_b.umount_wait()
        self.config_set('client', 'client_oc', 'false')
        self.mount_b.mount_wait()
        self.mount_b.run_shell(['mkdir', 'w'])
        size = 8 * 1024 * 1024
        path = os.path.join(self.mount_b.hostfs_mntpt, 'w', 'file')
        ready = os.path.join(self.mount_b.hostfs_mntpt, '..', 'ready.writer')
        proc = self.mount_b._run_python(dedent(f"""
            import os, time
            fd = os.open("{path}", os.O_WRONLY | os.O_CREAT, 0o644)
            os.write(fd, b"x" * {size})
            open("{ready}", "w").close()
            time.sleep(3600)
            """))
        self.mount_b.background_procs.append(proc)
        self.wait_until_true(
            lambda: self.mount_b.client_remote.run(args=['test', '-f', ready],
                                                   check_status=False).exitstatus == 0,
            timeout=60)
        self._flush()
        self._signal(self.mount_b, 'KILL', self.mount_b.get_client_pid())
        # the killed writer holds up reconnect until it times out
        self._failover(flush=False, timeout=MDS_RESTART_GRACE * 3)

        self.assertGreaterEqual(self._cache_perf()['deferred_caps'], 20)
        self.wait_until_true(lambda: self.mount_a.stat('w/file')['st_size'] == size,
                             timeout=120)
        self.config_rm('client', 'client_oc')
        self.mount_b.kill_cleanup()
        self.mount_b.mount_wait()

    def test_snapshot_while_deferred(self):
        """
        A snapshot taken before the caps are attached: a write after it must
        leave the snapshot's data alone.
        """
        self.mount_a.run_shell(['mkdir', '-p', 's/p'])
        files = self._write_files(self.mount_a, 's/p', 10)
        self.mount_a.run_shell(['mkdir', 's/.snap/s0'])
        # idle cached caps only, held below the snapshot directory
        self.mount_a.umount_wait()
        self.addCleanup(setattr, self.mount_a, 'cephfs_mntpt', '/')
        self.mount_a.mount_wait(cephfs_mntpt='/s/p')
        for i in range(10):
            self.assertEqual(self.mount_a.read_file(f'f{i}'), 'v1')
        self._failover()
        self.assertGreater(self._cache_perf()['deferred_caps'], 0)

        self.mount_b.run_shell(['mkdir', 's/.snap/s1'])
        self.mount_a.write_file('f0', 'v2 after s1')
        self.mount_a.run_shell(['sync'])
        self.assertEqual(self.mount_b.read_file('s/.snap/s1/p/f0'), 'v1')
        self.assertEqual(self.mount_b.read_file('s/.snap/s0/p/f0'), 'v1')
        self.assertEqual(self.mount_b.read_file('s/p/f0'), 'v2 after s1')
        self.assertEqual(self.mount_a.read_file('f1'), 'v1')

        # a snapshot of a directory that is not a snap realm yet
        self.mount_b.run_shell(['mkdir', 's/p/.snap/t1'])
        self.mount_a.write_file('f1', 'v2 after t1')
        self.mount_a.run_shell(['sync'])
        self.assertEqual(self.mount_b.read_file('s/p/.snap/t1/f1'), 'v1')
        self.assertEqual(self.mount_a.read_file('.snap/t1/f1'), 'v1')

    def test_back_to_back_failover(self):
        """
        The open file table keeps the anchors of inodes whose caps are still
        deferred, so a second failover finds them again.
        """
        files = self._write_files(self.mount_b, 'd', 20)
        self._hold_open(self.mount_a, files)
        self._anchor_opens()
        inos = {self.mount_a.path_to_ino(f) for f in files}
        self._failover()
        self.assertGreaterEqual(self._cache_perf()['deferred_caps'], len(files))

        # commit the table while the caps are deferred
        self._flush()
        keys = set()
        for obj in self.fs.radosmo(['ls'], stdout=StringIO()).split():
            if obj.startswith('mds0_openfiles.'):
                keys |= set(self.fs.radosmo(['listomapkeys', obj],
                                            stdout=StringIO()).split())
        for ino in inos:
            self.assertIn('%x' % ino, keys)

        self._failover()
        self.assertGreaterEqual(self._cache_perf()['deferred_caps'], len(files))
        self.mount_b.write_file('d/f3', 'v2')
        self.assertEqual(self.mount_a.read_file('d/f3'), 'v2')
        self.assertEqual(self.mount_a.read_file('d/f4'), 'v1')

    def test_stale_session(self):
        """
        A deferred cap of a stale session is attached as a stale cap: it does
        not hold up another client, and the holder reads fresh data after it
        comes back.
        """
        session_timeout = self.fs.get_var("session_timeout")
        # mark the stopped client stale without a revoke pending on it
        self.config_set('mds', 'mds_defer_session_stale', 'false')
        self.addCleanup(self.config_rm, 'mds', 'mds_defer_session_stale')
        files = self._write_files(self.mount_b, 'd', 10)
        self._hold_open(self.mount_a, files)
        self._failover()
        self.assertGreaterEqual(self._cache_perf()['deferred_caps'], len(files))

        gid = self.mount_a.get_global_id()
        pid = self.mount_a.get_client_pid()
        self._signal(self.mount_a, 'STOP', pid)
        try:
            self.wait_until_true(
                lambda: self._session(self.mount_a, gid=gid)['state'] == 'stale',
                timeout=session_timeout * 3)
            t0 = time.time()
            self.mount_b.write_file('d/f0', 'v2')
            waited = time.time() - t0
            log.info(f"writer waited {waited:.1f}s for the stale cap")
            self.assertLess(waited, session_timeout)
            self.assertIsNotNone(self._session(self.mount_a, gid=gid))
        finally:
            self._signal(self.mount_a, 'CONT', pid)
        self.assertEqual(self.mount_a.read_file('d/f0'), 'v2')

    def test_evicted_session(self):
        """
        Evicting a client drops its deferred caps.
        """
        files = self._write_files(self.mount_b, 'd', 10)
        self._hold_open(self.mount_a, files)
        self._failover()
        perf = self._cache_perf()
        self.assertGreaterEqual(perf['deferred_caps'], len(files))
        dropped = perf['deferred_caps_dropped']

        self.fs.rank_asok(['session', 'evict', str(self.mount_a.get_global_id())])
        self.wait_until_true(lambda: self._cache_perf()['deferred_caps'] == 0,
                             timeout=30, period=1)
        self.assertGreaterEqual(self._cache_perf()['deferred_caps_dropped'],
                                dropped + len(files))
        self.mount_b.write_file('d/f0', 'v2')
        self.assertEqual(self.mount_b.read_file('d/f0'), 'v2')
        self.mount_a.kill_cleanup()
        self.mount_a.mount_wait()

    def test_recall_counts_deferred(self):
        """
        Deferred caps count in the session's caps, so mds_max_caps_per_client
        recalls caps from a client that holds them.
        """
        n = 300
        files = self._write_files(self.mount_b, 'd', n)
        self._hold_open(self.mount_a, files)
        self._failover()
        s = self._session(self.mount_a)
        self.assertGreaterEqual(s['num_deferred_caps'], n)
        self.assertGreaterEqual(s['num_caps'], s['num_deferred_caps'])
        self.assertEqual(s['recall_caps']['value'], 0)

        self.config_set('mds', 'mds_max_caps_per_client', '200')
        self.wait_until_true(
            lambda: self._session(self.mount_a)['recall_caps']['value'] > 0,
            timeout=60, period=2)
        # the files are open, so the client keeps their caps
        self.mount_b.write_file('d/f0', 'v2')
        self.assertEqual(self.mount_a.read_file('d/f0'), 'v2')


    def _dead_writer_extend(self, reader):
        """
        A client extends a file while the MDS cannot journal, and dies
        together with the MDS. Its client range is removed from the
        projected inode only; the open file table must keep the inode, or
        rejoin does not load it and the size is not recovered.
        """
        mib = 1024 * 1024
        self.mount_b.run_shell(['mkdir', 'rg'])
        path = os.path.join(self.mount_b.hostfs_mntpt, 'rg', 'f')
        flag = os.path.join(self.mount_b.hostfs_mntpt, '..', 'flag.')
        for f in ('written', 'go', 'done'):
            self.mount_b.client_remote.run(args=['rm', '-f', flag + f])
        # one open for both writes, so that the writer keeps its client
        # range when the reader opens the file
        proc = self.mount_b._run_python(dedent(f"""
            import os, time
            def wait(f):
                while not os.path.exists(f):
                    time.sleep(0.5)
            fd = os.open("{path}", os.O_WRONLY | os.O_CREAT, 0o644)
            os.write(fd, b"a" * {8 * mib})
            os.fsync(fd)
            open("{flag}written", "w").close()
            wait("{flag}go")
            os.write(fd, b"b" * {4 * mib})
            # the data only: a cap flush would wait for the journal
            os.fdatasync(fd)
            os.close(fd)
            open("{flag}done", "w").close()
            """))
        self.mount_b.background_procs.append(proc)

        def flagged(f):
            return self.mount_b.client_remote.run(
                args=['test', '-f', flag + f], check_status=False).exitstatus == 0
        self.wait_until_true(lambda: flagged('written'), timeout=60)
        ino = self.mount_b.path_to_ino('rg/f')
        if reader:
            self._hold_open(self.mount_a, ['rg/f'])
        self._flush()

        self.fs.rank_asok(['config', 'set', 'mds_log_pause', 'true'])
        self.mount_b.client_remote.run(args=['touch', flag + 'go'])
        # the writer is done, and the table has had time to commit
        self.wait_until_true(lambda: flagged('done'), timeout=60)
        time.sleep(15)

        old = self.fs.get_rank(rank=0)['gid']
        self._signal(self.mount_b, 'KILL', self.mount_b.get_client_pid())
        self.fs.rank_signal(signal.SIGKILL, rank=0)
        self.fs.rank_fail(rank=0)

        def replaced():
            try:
                info = self.fs.get_rank(rank=0)
            except RuntimeError:
                return False
            return info['gid'] != old and info['state'] == 'up:active'
        # the killed writer holds up reconnect until it times out
        self.wait_until_true(replaced, timeout=MDS_RESTART_GRACE * 3, period=1)

        # the file recovery probes the data objects after the rank is up
        def mds_size():
            st = self.mount_a.stat('rg/f')
            size = self.fs.rank_asok(['dump', 'inode', str(ino)])['size']
            log.info(f"size: mds {size}, client {st['st_size']}")
            return size
        self.wait_until_true(lambda: mds_size() == 12 * mib, timeout=60, period=2)
        self.assertEqual(self.mount_a.stat('rg/f')['st_size'], 12 * mib)
        self.mount_b.kill_cleanup()
        self.mount_b.mount_wait()
        self.assertEqual(self.mount_b.stat('rg/f')['st_size'], 12 * mib)

    def test_dead_writer_extend(self):
        self._dead_writer_extend(reader=False)

    def test_dead_writer_extend_reader(self):
        self._dead_writer_extend(reader=True)


class TestDeferredCapsMultiRank(DeferredCapsTestCase):
    CLIENTS_REQUIRED = 2
    MDSS_REQUIRED = 3

    def setUp(self):
        super().setUp()
        self.config_set('mds', 'mds_bal_interval', '0')
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

    def tearDown(self):
        self.config_rm('mds', 'mds_bal_interval')
        super().tearDown()

    def _pin(self, path, rank):
        self.mount_b.setfattr(path, 'ceph.dir.pin', str(rank))

    def test_export_waits_for_attach(self):
        """
        A subtree with deferred caps is exported once its inodes are loaded,
        even with the background load off.
        """
        # an empty directory is not exported
        files = self._write_files(self.mount_b, 'e', 20)
        self._pin('e', 1)
        self._wait_subtrees([('/e', 1)], rank=1, path='/e')
        self._hold_open(self.mount_a, files)
        self._anchor_opens(rank=1)
        self._failover(rank=1)
        self.assertGreaterEqual(self._cache_perf(rank=1)['deferred_caps'], len(files))

        self._pin('e', 0)
        self._wait_subtrees([('/e', 0)], rank=0, path='/e', timeout=60)
        self.assertEqual(self._cache_perf(rank=1)['deferred_caps'], 0)
        self.mount_b.write_file('e/f0', 'v2')
        self.assertEqual(self.mount_a.read_file('e/f0'), 'v2')

    def test_export_before_failure(self):
        """
        Both ranks fail right after a subtree moved: the caps go to the rank
        that has the subtree now.
        """
        files = self._write_files(self.mount_b, 'm', 20) + \
            self._write_files(self.mount_b, 'n', 20)
        self._pin('m', 0)
        self._pin('n', 1)
        self._wait_subtrees([('/m', 0), ('/n', 1)], rank='all', path='/')
        self._hold_open(self.mount_a, files)
        self._anchor_opens(rank=0)
        self._anchor_opens(rank=1)
        self._flush(0)
        self._flush(1)
        self._pin('m', 1)
        self._wait_subtrees([('/m', 1), ('/n', 1)], rank='all', path='/')

        old = {r: self.fs.get_rank(rank=r)['gid'] for r in (0, 1)}
        self.fs.rank_fail(rank=0)
        self.fs.rank_fail(rank=1)

        def replaced():
            try:
                return all(self.fs.get_rank(rank=r)['gid'] != old[r] and
                           self.fs.get_rank(rank=r)['state'] == 'up:active'
                           for r in (0, 1))
            except RuntimeError:
                return False
        self.wait_until_true(replaced, timeout=MDS_RESTART_GRACE * 2, period=1)
        log.info("deferred after the double failure: rank 0 %d, rank 1 %d",
                 self._cache_perf(rank=0)['deferred_caps'],
                 self._cache_perf(rank=1)['deferred_caps'])

        for f in files:
            self.mount_b.write_file(f, 'v2')
        for f in files:
            self.assertEqual(self.mount_a.read_file(f), 'v2')
        for r in (0, 1):
            self.assertEqual(self._cache_perf(rank=r)['deferred_caps'], 0)

    def test_back_to_back_failover(self):
        """
        With several ranks only anchored inodes are deferred: the kept anchors
        let a second failover defer them again.
        """
        files = self._write_files(self.mount_b, 'p', 20)
        # open before the export: after it, rank 0 keeps replicas and can
        # answer the holder's lookups with caps of its own, and the opens
        # never reach rank 1. Rank 1 gets the holder's caps with the export.
        self._hold_open(self.mount_a, files)
        self._pin('p', 1)
        self._wait_subtrees([('/p', 1)], rank=1, path='/p')
        self.wait_until_true(
            lambda: (self._session(self.mount_a, rank=1) or {}).get('num_caps', 0) >= len(files),
            timeout=60)
        self._anchor_opens(rank=1)
        self._failover(rank=1)
        self.assertGreaterEqual(self._cache_perf(rank=1)['deferred_caps'], len(files))
        self._flush(1)
        self._failover(rank=1)
        self.assertGreaterEqual(self._cache_perf(rank=1)['deferred_caps'], len(files))
        self.mount_b.write_file('p/f0', 'v2')
        self.assertEqual(self.mount_a.read_file('p/f0'), 'v2')
        self.assertEqual(self.mount_a.read_file('p/f1'), 'v1')
