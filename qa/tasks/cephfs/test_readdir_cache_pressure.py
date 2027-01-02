from io import StringIO
from logging import getLogger
from textwrap import dedent
import os
import time

from tasks.ceph_test_case import TestTimeoutError
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.fuse_mount import FuseMount

log = getLogger(__name__)


class TestReaddirCachePressure(CephFSTestCase):
    """
    How the MDS serves a client walking a large directory, such as a du or
    find, while its cache is under pressure.
    """

    CLIENTS_REQUIRED = 2
    MDSS_REQUIRED = 1

    # A readdir reply is bounded by max_bytes, which puts about 1000 of these
    # entries in a page: a walk of this directory takes several replies.
    WALK_FILES = 6000
    WALK_PAUSE_AT = 1500

    CONFIGS = ('mds_cache_memory_limit',
               'mds_cache_reservation',
               'mds_readdir_keep_complete_interval',
               'mds_readdir_withhold_caps_over_limit',
               'mds_readdir_withhold_caps_churn_ratio',
               'mds_max_caps_per_client',
               'mds_session_cap_acquisition_throttle')

    def setUp(self):
        super().setUp()
        # Keep a directory in a single dirfrag, so that a walk is partway
        # through it when it pauses. The MDS splits by size, at 100 entries
        # in the qa suites, and by the rate of the creates, so turn off all
        # automatic splits.
        self.fs.rank_asok(['config', 'set', 'mds_bal_fragment_dirs', 'false'])

    def tearDown(self):
        self.fs.rank_asok(['config', 'unset', 'mds_bal_fragment_dirs'])
        for key in self.CONFIGS:
            self.config_rm('mds', key)
        self.config_rm('client', 'client_cache_size')
        super().tearDown()

    def _mds_perf(self, section, key):
        return self.fs.rank_asok(['perf', 'dump', section])[section][key]

    def _is_complete(self, path):
        dirs = self.fs.rank_tell(['dump', 'dir', path])
        return all('complete' in d['states'] for d in dirs)

    def _cache_bytes(self):
        return self.fs.rank_tell(['cache', 'status'])['pool']['bytes']

    def _populate(self, path, count):
        self.mount_a.run_shell_payload(f"""
set -e
mkdir -p {path}
cd {path}
seq 1 {count} | sed 's/^/f/' | xargs -r touch
""")
        # Leave the dentries in the MDS cache with nothing that pins them: no
        # client caps, and not dirty. The unmount flushes the caps, which
        # makes them dirty again, so flush the journal after it.
        self.mount_a.umount_wait()
        self.fs.rank_asok(['flush', 'journal'])
        self.mount_a.mount_wait()

    def _start_walk(self, path):
        """
        Read path in a background process, pausing partway through: the
        process creates ctl/paused once it has read WALK_PAUSE_AT entries,
        then waits for ctl/go before reading the rest, and prints the number
        of entries it read.
        """
        self.mount_a.run_shell(["mkdir", "-p", "ctl"])
        mnt = self.mount_a.hostfs_mntpt
        pyscript = dedent(f"""
            import os
            import time

            n = 0
            with os.scandir("{os.path.join(mnt, path)}") as it:
                for e in it:
                    n += 1
                    if n == {self.WALK_PAUSE_AT}:
                        open("{os.path.join(mnt, 'ctl/paused')}", "w").close()
                        while not os.path.exists("{os.path.join(mnt, 'ctl/go')}"):
                            time.sleep(0.5)
            print(n)
            """)
        p = self.mount_a._run_python(pyscript)
        self.mount_a.background_procs.append(p)
        self.mount_a.wait_for_visible("ctl/paused")
        return p

    def _finish_walk(self, p):
        self.mount_a.run_shell(["touch", "ctl/go"])
        p.wait()
        self.assertEqual(int(p.stdout.getvalue().strip()), self.WALK_FILES)

    def _squeeze_cache(self):
        """
        Leave the cache over its reservation, so that it is trimmed, but
        within mds_cache_memory_limit.
        """
        size = self._cache_bytes()
        self.config_set('mds', 'mds_cache_reservation', '0.5')
        self.config_set('mds', 'mds_cache_memory_limit', str(int(size * 1.3)))

    def _release_cache(self):
        self.config_rm('mds', 'mds_cache_memory_limit')
        self.config_rm('mds', 'mds_cache_reservation')

    def test_walk_keeps_dir_complete(self):
        """
        That trimming for cache pressure leaves alone a dirfrag that a
        readdir is partway through, so that the walk does not have to fetch
        it again.
        """
        # Room to squeeze the cache and resume the walk within the interval.
        self.config_set('mds', 'mds_readdir_keep_complete_interval', '60')
        self._populate("big", self.WALK_FILES)
        self.assertTrue(self._is_complete("big"))

        p = self._start_walk("big")
        spared = self._mds_perf('mds', 'dir_trim_spared')
        refetched = self._mds_perf('mds', 'dir_readdir_refetch')

        self._squeeze_cache()
        self.wait_until_true(
            lambda: self._mds_perf('mds', 'dir_trim_spared') > spared,
            timeout=30)
        self.assertTrue(self._is_complete("big"),
                        "big lost its complete state to trimming")
        self._release_cache()

        self._finish_walk(p)
        self.assertEqual(self._mds_perf('mds', 'dir_readdir_refetch'),
                         refetched,
                         "the walk fetched big again")

    def test_walk_keeps_split_dir_complete(self):
        """
        That the dirfrags of a directory split while a readdir is partway
        through it are left alone by trimming like the one they came from.
        """
        self.config_set('mds', 'mds_readdir_keep_complete_interval', '60')
        self._populate("big", self.WALK_FILES)
        self.assertTrue(self._is_complete("big"))

        p = self._start_walk("big")
        self.fs.rank_asok(["dirfrag", "split", "/big", "0/0", "1"])
        self.wait_until_true(
            lambda: len(self.fs.rank_tell(['dump', 'dir', 'big'])) == 2,
            timeout=30)
        spared = self._mds_perf('mds', 'dir_trim_spared')
        refetched = self._mds_perf('mds', 'dir_readdir_refetch')

        self._squeeze_cache()
        self.wait_until_true(
            lambda: self._mds_perf('mds', 'dir_trim_spared') > spared,
            timeout=30)
        self.assertTrue(self._is_complete("big"),
                        "big lost its complete state to trimming")
        self._release_cache()

        self._finish_walk(p)
        self.assertEqual(self._mds_perf('mds', 'dir_readdir_refetch'),
                         refetched,
                         "the walk fetched big again")

    def test_walk_refetches_when_not_kept(self):
        """
        That with mds_readdir_keep_complete_interval = 0, trimming for cache
        pressure makes a walk partway through a dirfrag fetch it again, and
        that the walk still returns every entry exactly once.
        """
        self.config_set('mds', 'mds_readdir_keep_complete_interval', '0')
        self._populate("big", self.WALK_FILES)

        p = self._start_walk("big")
        refetched = self._mds_perf('mds', 'dir_readdir_refetch')

        self._squeeze_cache()
        self.wait_until_true(lambda: not self._is_complete("big"), timeout=30)
        self._release_cache()

        self._finish_walk(p)
        self.assertGreater(self._mds_perf('mds', 'dir_readdir_refetch'),
                           refetched)

    def _caps_added(self):
        # mds_mem.cap+ is refreshed on the MDS tick.
        return self._mds_perf('mds_mem', 'cap+')

    def _list_caps_added(self, path):
        """The number of caps added by listing path from a fresh mount."""
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        tick = float(self.fs.get_config('mds_tick_interval', service_type='mds'))
        time.sleep(tick * 2)
        before = self._caps_added()
        self.mount_a.run_shell(["find", path, "-maxdepth", "1"],
                               stdout=StringIO())
        time.sleep(tick * 2)
        return self._caps_added() - before

    def test_withhold_caps_over_limit(self):
        """
        That with mds_readdir_withhold_caps_over_limit, a readdir served
        while the cache is over mds_cache_memory_limit gives out no new caps,
        and that one served otherwise, or with the option unset, does.
        """
        files = 500
        self._populate("d", files)

        self.config_set('mds', 'mds_readdir_withhold_caps_over_limit', 'true')
        self.assertGreaterEqual(self._list_caps_added("d"), files)

        # Far below what the cache already holds.
        self.config_set('mds', 'mds_cache_memory_limit', '16384')
        self.assertLess(self._list_caps_added("d"), files // 10)

        self.config_set('mds', 'mds_readdir_withhold_caps_over_limit', 'false')
        self.assertGreaterEqual(self._list_caps_added("d"), files)

    def _relist_caps_added(self, path, times):
        """
        The number of caps added by the last of several listings of path
        from a fresh mount.  The client releases the caps it cannot keep
        between the listings.
        """
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        tick = float(self.fs.get_config('mds_tick_interval', service_type='mds'))
        for _ in range(times - 1):
            self.mount_a.run_shell(["find", path, "-maxdepth", "1"],
                                   stdout=StringIO())
            time.sleep(tick)
        time.sleep(tick * 2)
        before = self._caps_added()
        self.mount_a.run_shell(["find", path, "-maxdepth", "1"],
                               stdout=StringIO())
        time.sleep(tick * 2)
        return self._caps_added() - before

    def test_withhold_caps_churn(self):
        """
        That readdir stops giving new caps to a client that releases them as
        fast as it gets them, because its cache is smaller than the
        directory, and goes on giving them to a client that keeps them.
        """
        if not isinstance(self.mount_a, FuseMount):
            self.skipTest("Needs a client with a configurable cache size")

        files = self.WALK_FILES
        self._populate("big", files)
        # Low enough for a couple of listings of big to cross it.
        self.config_set('mds', 'mds_session_cap_acquisition_throttle',
                        str(files // 2))

        def withheld():
            return self._mds_perf('mds_server', 'readdir_churn_withhold')

        # The default client cache holds all of big: caps keep coming.
        before = withheld()
        self.assertGreaterEqual(self._list_caps_added("big"), files)
        self.assertEqual(withheld(), before)

        # The client keeps the caps of the inodes left in its cache.
        self.config_set('client', 'client_cache_size', str(files // 20))
        self.config_set('mds', 'mds_readdir_withhold_caps_churn_ratio', '0')
        self.assertGreaterEqual(self._relist_caps_added("big", 3),
                                files * 9 // 10)
        self.assertEqual(withheld(), before)

        self.config_rm('mds', 'mds_readdir_withhold_caps_churn_ratio')
        self.assertLess(self._relist_caps_added("big", 3), files // 10)
        self.assertGreater(withheld(), before)

    def _session_caps(self, mount):
        gid = mount.get_global_id()
        sessions = self.fs.rank_tell(['session', 'ls'])
        return [s['num_caps'] for s in sessions if s['id'] == gid][0]

    def test_withhold_caps_churn_recalled(self):
        """
        That readdir goes on giving new caps to a client that keeps them but
        gave them back because the MDS recalled them.
        """
        if not isinstance(self.mount_a, FuseMount):
            self.skipTest("Needs a client that keeps the caps of inodes the "
                          "kernel has dropped")

        files = self.WALK_FILES
        self._populate("big", files)
        self.config_set('mds', 'mds_session_cap_acquisition_throttle',
                        str(files // 2))

        def withheld():
            return self._mds_perf('mds_server', 'readdir_churn_withhold')

        before = withheld()
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        for _ in range(2):
            self.mount_a.run_shell(["find", "big", "-maxdepth", "1"],
                                   stdout=StringIO())
            # The kernel lets go of the inodes; ceph-fuse keeps them, and
            # their caps, in its cache until the MDS recalls them.
            self.mount_a.run_shell(["sudo", "sh", "-c",
                                    "echo 2 > /proc/sys/vm/drop_caches"])
            # Recalls all but mds_min_caps_per_client of the client's caps.
            self.fs.rank_tell(['cache', 'drop', '30'])
            self.wait_until_true(
                lambda: self._session_caps(self.mount_a) < files // 10,
                timeout=60)

        tick = float(self.fs.get_config('mds_tick_interval', service_type='mds'))
        time.sleep(tick * 2)
        added = self._caps_added()
        self.mount_a.run_shell(["find", "big", "-maxdepth", "1"],
                               stdout=StringIO())
        time.sleep(tick * 2)
        self.assertGreaterEqual(self._caps_added() - added, files * 9 // 10)
        self.assertEqual(withheld(), before)

    def test_throttled_readdir_holds_no_locks(self):
        """
        That a readdir held back by the cap acquisition throttle does not
        hold the locks on its path while it waits, so that it does not
        block a rename of the directory being read.
        """
        files = 600
        self._populate("big", files)
        self.mount_b.run_shell(["mkdir", "-p", "p/d"])
        self.mount_b.run_shell(["touch", "p/d/f1", "p/d/f2"])

        # One readdir of big leaves the session acquiring caps several times
        # faster than allowed, and holding more than it may.
        self.config_set('mds', 'mds_max_caps_per_client', '1')
        self.config_set('mds', 'mds_session_cap_acquisition_throttle',
                        str(files // 6))
        self.mount_a.run_shell(["find", "big", "-maxdepth", "1"],
                               stdout=StringIO())

        throttled = self._mds_perf('mds_server', 'cap_acquisition_throttle')
        ls = self.mount_a.run_shell(["ls", "-f", "p/d"], wait=False,
                                    stdout=StringIO())
        self.wait_until_true(
            lambda: self._mds_perf('mds_server', 'cap_acquisition_throttle') > throttled,
            timeout=30)

        mv = self.mount_b.run_shell(["mv", "p/d", "p/e"], wait=False)
        try:
            self.wait_until_true(lambda: mv.finished, timeout=15, period=1)
        except TestTimeoutError:
            self.fail("rename blocked behind a cap-throttled readdir")
        self.assertEqual(mv.exitstatus, 0)

        # Let the readdir through.
        self.config_rm('mds', 'mds_session_cap_acquisition_throttle')
        ls.wait()
        self.assertEqual(sorted(ls.stdout.getvalue().split()),
                         ['.', '..', 'f1', 'f2'])
