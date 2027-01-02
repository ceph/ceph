from io import StringIO

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.fragmented_root import FragmentedRoot
from tasks.ceph_test_case import TestTimeoutError
from teuthology.orchestra import run

import logging
import os
import time
log = logging.getLogger(__name__)

DIRFRAG_KILLPOINTS = [
  # (killpoint, rank), assuming rank=1 is auth
  (1, 1),
  (2, 0),
  (3, 0),
  (4, 1),
  (5, 1),
  (6, 1),
  (7, 1),
  (8, 1),
  (9, 1),
  (10, 1),
]

class TestFragmentation(CephFSTestCase):
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 3

    def get_splits(self, rank=0):
        return self.fs.rank_asok(['perf', 'dump', 'mds'], rank=rank)['mds']['dir_split']

    def get_merges(self, rank=0):
        return self.fs.rank_asok(['perf', 'dump', 'mds'], rank=rank)['mds']['dir_merge']

    def get_dir_ino(self, path, rank=0):
        dir_cache = self.fs.read_cache(path, 0, rank=rank)
        dir_ino = None
        dir_inono = self.mount_a.path_to_ino(path.strip("/"))
        for ino in dir_cache:
            if ino['ino'] == dir_inono:
                dir_ino = ino
                break
        self.assertIsNotNone(dir_ino)
        return dir_ino

    def _configure(self, **kwargs):
        """
        Apply kwargs as MDS configuration settings.
        """

        for k, v in kwargs.items():
            self.config_set('mds', k.__str__(), v.__str__())

    def _test_oversize(self, killpoint=None):
        """
        That a directory is split when it becomes too large.
        """

        split_size = 20
        merge_size = 5

        self.fs.set_max_mds(3)
        status = self.fs.wait_for_daemons()

        confs = {
            'mds_bal_split_size': split_size,
            'mds_bal_merge_size': merge_size,
            'mds_bal_split_bits': 1,
        }
        self._configure(**confs)
        if killpoint is not None:
            log.info(f"testing killpoint {killpoint}")
            kill_rank = next(filter(lambda k: k[0] == killpoint, DIRFRAG_KILLPOINTS))[1]
            self.fs.set_config('mds_kill_dirfrag_at', str(killpoint), rank=kill_rank)

        # In order to exercise MMDSFragmentNotify, we need 3 MDS with 3 nested
        # subtrees. Also, all MDS need to have splitdir replicated, use
        # subtrees for bottom{0,2} below to effect that.
        subtrees = []
        self.mount_a.run_shell_payload("mkdir -p top/splitdir/bottom{0,2}/placeholder")
        self.mount_a.setfattr("top", "ceph.dir.pin", 2)
        subtrees.append(('/top', 2))
        self.mount_a.setfattr("top/splitdir/bottom0", "ceph.dir.pin", 0)
        subtrees.append(('/top/splitdir/bottom0', 0))
        self._wait_subtrees(subtrees, status=status, rank=2)
        self.mount_a.create_n_files("top/splitdir/file", split_size-2) # -2 because bottom{0,2} exist
        self.mount_a.setfattr("top/splitdir", "ceph.dir.pin", 1)
        subtrees.append(('/top/splitdir', 1))
        self.mount_a.setfattr("top/splitdir/bottom2", "ceph.dir.pin", 2)
        subtrees.append(('/top/splitdir/bottom2', 2))
        self._wait_subtrees(subtrees, status=status, rank=1)
        self.assertEqual(self.get_splits(rank=1), 0)
        dir_cache = self.fs.read_cache("top/", rank=1)
        log.info(f"splitdir = {dir_cache}")

        # create the final dentry to trigger split
        self.mount_a.run_shell_payload("touch top/splitdir/fileN")

        if killpoint is not None:
            kill_rank = next(filter(lambda k: k[0] == killpoint, DIRFRAG_KILLPOINTS))[1]
            self.fs.wait_for_death(timeout=60, status=status, rank=kill_rank)
            rinfo = self.fs.get_rank(rank=kill_rank, status=status)
            self.delete_mds_coredump(rinfo['name'])

        self.wait_until_true(
            lambda: self.get_splits(rank=1) >= 1,
            timeout=30
        )

        self.wait_until_true(
            lambda: len(self.get_dir_ino("/top/splitdir", rank=1)['dirfrags']) == 2,
            timeout=30
        )

        ino = self.mount_a.path_to_ino("top/splitdir")
        ino = "0x{:x}".format(ino)
        frags = self.get_dir_ino("/top/splitdir", rank=1)['dirfrags']
        self.assertEqual(len(frags), 2)
        self.assertEqual(frags[0]['dirfrag'], ino+".0*")
        self.assertEqual(frags[1]['dirfrag'], ino+".1*")
        self.assertEqual(
            sum([len(f['dentries']) for f in frags]),
            split_size + 1
        )

        self.assertEqual(self.get_merges(rank=1), 0)

        self.mount_a.run_shell_payload("rm -f top/splitdir/file*")

        self.wait_until_true(
            lambda: self.get_merges(rank=1) == 1,
            timeout=30
        )

        self.assertEqual(len(self.get_dir_ino("/top/splitdir", rank=1)["dirfrags"]), 1)

    def test_oversize(self):
        self._test_oversize()

    def test_rapid_creation(self):
        """
        That the fast-splitting limit of 1.5x normal limit is
        applied when creating dentries quickly.
        """

        split_size = 100
        merge_size = 1

        self._configure(
            mds_bal_split_size=split_size,
            mds_bal_merge_size=merge_size,
            mds_bal_split_bits=3,
            mds_bal_fragment_size_max=int(split_size * 1.5 + 2)
        )

        # We test this only at a single split level.  If a client was sending
        # IO so fast that it hit a second split before the first split
        # was complete, it could violate mds_bal_fragment_size_max -- there
        # is a window where the child dirfrags of a split are unfrozen
        # (so they can grow), but still have STATE_FRAGMENTING (so they
        # can't be split).

        # By writing 4x the split size when the split bits are set
        # to 3 (i.e. 4-ways), I am reasonably sure to see precisely
        # one split.  The test is to check whether that split
        # happens soon enough that the client doesn't exceed
        # 2x the split_size (the "immediate" split mode should
        # kick in at 1.5x the split size).

        self.assertEqual(self.get_splits(), 0)
        self.mount_a.create_n_files("splitdir/file", split_size * 4)
        self.wait_until_equal(
            self.get_splits,
            1,
            reject_fn=lambda s: s > 1,
            timeout=30
        )

    def test_deep_split(self):
        """
        That when the directory grows many times larger than split size,
        the fragments get split again.
        """

        split_size = 100
        merge_size = 1  # i.e. don't merge frag unless its empty
        split_bits = 1

        branch_factor = 2**split_bits

        # Arbitrary: how many levels shall we try fragmenting before
        # ending the test?
        max_depth = 5

        self._configure(
            mds_bal_split_size=split_size,
            mds_bal_merge_size=merge_size,
            mds_bal_split_bits=split_bits
        )

        # Each iteration we will create another level of fragments.  The
        # placement of dentries into fragments is by hashes (i.e. pseudo
        # random), so we rely on statistics to get the behaviour that
        # by writing about 1.5x as many dentries as the split_size times
        # the number of frags, we will get them all to exceed their
        # split size and trigger a split.
        depth = 0
        files_written = 0
        splits_expected = 0
        while depth < max_depth:
            log.info("Writing files for depth {0}".format(depth))
            target_files = branch_factor**depth * int(split_size * 1.5)
            create_files = target_files - files_written

            self.run_ceph_cmd("log",
                "{0} Writing {1} files (depth={2})".format(
                    self.__class__.__name__, create_files, depth
                ))
            self.mount_a.create_n_files("splitdir/file_{0}".format(depth),
                                        create_files)
            self.run_ceph_cmd("log","{0} Done".format(self.__class__.__name__))

            files_written += create_files
            log.info("Now have {0} files".format(files_written))

            splits_expected += branch_factor**depth
            log.info("Waiting to see {0} splits".format(splits_expected))
            try:
                self.wait_until_equal(
                    self.get_splits,
                    splits_expected,
                    timeout=30,
                    reject_fn=lambda x: x > splits_expected
                )

                frags = self.get_dir_ino("/splitdir")['dirfrags']
                self.assertEqual(len(frags), branch_factor**(depth+1))
                self.assertEqual(
                    sum([len(f['dentries']) for f in frags]),
                    target_files
                )
            except:
                # On failures, log what fragmentation we actually ended
                # up with.  This block is just for logging, at the end
                # we raise the exception again.
                frags = self.get_dir_ino("/splitdir")['dirfrags']
                log.info("depth={0} splits_expected={1} files_written={2}".format(
                    depth, splits_expected, files_written
                ))
                log.info("Dirfrags:")
                for f in frags:
                    log.info("{0}: {1}".format(
                        f['dirfrag'], len(f['dentries'])
                    ))
                raise

            depth += 1

        # Remember the inode number because we will be checking for
        # objects later.
        dir_inode_no = self.mount_a.path_to_ino("splitdir")

        self.mount_a.run_shell(["rm", "-rf", "splitdir/"])
        self.mount_a.umount_wait()

        self.fs.mds_asok(['flush', 'journal'])

        def _check_pq_finished():
            num_strays = self.fs.mds_asok(['perf', 'dump', 'mds_cache'])['mds_cache']['num_strays']
            pq_ops = self.fs.mds_asok(['perf', 'dump', 'purge_queue'])['purge_queue']['pq_executing']
            return num_strays == 0 and pq_ops == 0

        # Wait for all strays to purge
        self.wait_until_true(
            lambda: _check_pq_finished(),
            timeout=1200
        )
        # Check that the metadata pool objects for all the myriad
        # child fragments are gone
        metadata_objs = self.fs.radosmo(["ls"], stdout=StringIO()).strip()
        frag_objs = []
        for o in metadata_objs.split("\n"):
            if o.startswith("{0:x}.".format(dir_inode_no)):
                frag_objs.append(o)
        self.assertListEqual(frag_objs, [])

    def test_split_straydir(self):
        """
        That stray dir is split when it becomes too large.
        """
        def _count_fragmented():
            mdsdir_cache = self.fs.read_cache("~mdsdir", 1)
            num = 0
            for ino in mdsdir_cache:
                if ino["ino"] == 0x100:
                    continue
                if len(ino["dirfrags"]) > 1:
                    log.info("straydir 0x{:X} is fragmented".format(ino["ino"]))
                    num += 1;
            return num

        split_size = 50
        merge_size = 5
        split_bits = 1

        self._configure(
            mds_bal_split_size=split_size,
            mds_bal_merge_size=merge_size,
            mds_bal_split_bits=split_bits,
            mds_bal_fragment_size_max=(split_size * 100)
        )

        # manually split/merge
        self.assertEqual(_count_fragmented(), 0)
        self.fs.mds_asok(["dirfrag", "split", "~mdsdir/stray8", "0/0", "1"])
        self.fs.mds_asok(["dirfrag", "split", "~mdsdir/stray9", "0/0", "1"])
        self.wait_until_true(
            lambda: _count_fragmented() == 2,
            timeout=30
        )

        time.sleep(30)

        self.fs.mds_asok(["dirfrag", "merge", "~mdsdir/stray8", "0/0"])
        self.wait_until_true(
            lambda: _count_fragmented() == 1,
            timeout=30
        )

        time.sleep(30)

        # auto merge

        # merging stray dirs is driven by MDCache::advance_stray()
        # advance stray dir 10 times
        for _ in range(10):
            self.fs.mds_asok(['flush', 'journal'])

        self.wait_until_true(
            lambda: _count_fragmented() == 0,
            timeout=30
        )

        # auto split

        # there are 10 stray dirs. advance stray dir 20 times
        self.mount_a.create_n_files("testdir1/file", split_size * 20)
        self.mount_a.run_shell(["mkdir", "testdir2"])
        testdir1_path = os.path.join(self.mount_a.mountpoint, "testdir1")
        for i in self.mount_a.ls(testdir1_path):
            self.mount_a.run_shell(["ln", "testdir1/{0}".format(i), "testdir2/"])

        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        self.mount_a.wait_until_mounted()

        # flush journal and restart mds. after restart, testdir2 is not in mds' cache
        self.fs.mds_asok(['flush', 'journal'])
        self.mds_cluster.mds_fail_restart()
        self.fs.wait_for_daemons()
        # splitting stray dirs is driven by MDCache::advance_stray()
        # advance stray dir after unlink 'split_size' files.
        self.fs.mds_asok(['config', 'set', 'mds_log_events_per_segment', str(split_size)])

        self.assertEqual(_count_fragmented(), 0)
        self.mount_a.run_shell(["rm", "-rf", "testdir1"])
        self.wait_until_true(
            lambda: _count_fragmented() > 0,
            timeout=30
        )

    def test_dir_merge_with_snap_items(self):
        """
        That directory remain fragmented when snapshot items are taken into account.
        """
        split_size = 1000
        merge_size = 100
        self._configure(
            mds_bal_split_size=split_size,
            mds_bal_merge_size=merge_size,
            mds_bal_split_bits=1
        )

        # split the dir
        create_files = split_size + 50
        self.mount_a.create_n_files("splitdir/file_", create_files)

        self.wait_until_true(
            lambda: self.get_splits() == 1,
            timeout=30
        )

        frags = self.get_dir_ino("/splitdir")['dirfrags']
        self.assertEqual(len(frags), 2)
        self.assertEqual(frags[0]['dirfrag'], "0x10000000000.0*")
        self.assertEqual(frags[1]['dirfrag'], "0x10000000000.1*")
        self.assertEqual(
            sum([len(f['dentries']) for f in frags]), create_files
        )

        self.assertEqual(self.get_merges(), 0)

        # flush buffered writes before snapshotting. otherwise the (kernel)
        # client flushes a capsnap per snapshot, each cow'ing a separate
        # snapped dentry, which doubles the snap items and splits the dir.
        self.mount_a.run_shell(["sync"])

        self.mount_a.run_shell(["mkdir", "splitdir/.snap/snap_a"])
        self.mount_a.run_shell(["mkdir", "splitdir/.snap/snap_b"])
        self.mount_a.run_shell(["rm", "-f", run.Raw("splitdir/file*")])

        time.sleep(30)

        self.assertEqual(self.get_merges(), 0)
        self.assertEqual(len(self.get_dir_ino("/splitdir")["dirfrags"]), 2)

    def _run_dir_frag(self, killpoint):
        self._test_oversize(killpoint=killpoint)

def make_test_killpoints(killpoint):
    def test_export_killpoints(self):
        self.init = False
        self._run_dir_frag(killpoint)
        log.info("Test passed for killpoint %d" %killpoint)
    return test_export_killpoints

for (killpoint, rank) in DIRFRAG_KILLPOINTS:
    test_export_killpoints = make_test_killpoints(killpoint)
    setattr(TestFragmentation, "test_dirfrag_killpoints_%d" % (killpoint), test_export_killpoints)


class TestRootDirfrags(CephFSTestCase):
    """
    A fragmented root directory with no drain. The MDS can split and merge
    the root, and export a dirfrag of the root, only when the MDSMap has the
    incompat feature 13 "fragmented root directory".

    "export dir / <rank>" exports the dirfrag 0/0 of a root that is not
    fragmented. It cannot address a dirfrag of a fragmented root. An MDS
    without feature 13 cannot be tested: the monitor adds the feature
    again when it gives rank 0 to a daemon.
    """
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 2

    # The time to wait for a split or a merge by size: longer than
    # mds_bal_fragment_interval
    FRAGMENT_WAIT = 15

    def setUp(self):
        super().setUp()
        FragmentedRoot.configure(self)
        self.root = FragmentedRoot(self.fs, self.mount_a, bits=3,
                                   file_count=24, dir_count=8)
        self.root.write()

    def _leaves(self):
        return [f['str'] for f in self.fs.dirfrag_leaves("/", rank=0)]

    def _rank0_config(self, key):
        return self.fs.rank_asok(['config', 'get', key], rank=0)[key]

    def _config_set(self, key, value):
        """
        Set an MDS option, and wait until rank 0 has the new value: "config
        set" returns before the daemons get the change.
        """
        self.config_set("mds", key, value)
        self.addCleanup(self.config_rm, "mds", key)
        value = str(value).lower()
        self.wait_until_true(lambda: self._rank0_config(key) == value,
                             timeout=30, period=1)

    def _split(self, bits=3):
        """
        Split the root on rank 0, and wait until the split ends: the
        command returns before the fragment tree changes, and the fragment
        tree changes before the end of the operation.
        """
        def splits():
            return self.fs.rank_asok(['perf', 'dump', 'mds'],
                                     rank=0)['mds']['dir_split']
        before = splits()
        self.fs.rank_tell(["dirfrag", "split", "/", "0/0", str(bits)],
                          rank=0)
        self.wait_until_true(lambda: len(self._leaves()) == 2 ** bits and
                             splits() > before, timeout=30, period=1)

    def _merge(self):
        """
        Merge the root on rank 0. The MDS refuses the merge while another
        fragment operation on the root ends: then send it again.
        """
        for _ in range(6):
            self.fs.rank_tell(["dirfrag", "merge", "/", "0/0"], rank=0)
            try:
                self.wait_until_true(lambda: self._leaves() == ["0/0"],
                                     timeout=10, period=1)
                return
            except TestTimeoutError:
                log.info("the root is not merged, send the merge again")
        self.assertEqual(self._leaves(), ["0/0"])

    def _wait_rank0_replaced(self, gid):
        def replaced():
            info = self.fs.get_rank(rank=0)
            return info['gid'] != gid and info['state'] == "up:active"
        self.wait_until_true(replaced, timeout=180, period=1)

    def _check_fs(self):
        """
        Check that no rank is damaged, that each name of the root is there
        with its content, and that a create in each dirfrag of the root
        works.
        """
        mdsmap = self.fs.get_mds_map()
        self.assertEqual(mdsmap['damaged'], [])
        self.assertEqual(self.fs.rank_tell(["damage", "ls"], rank=0), [])
        self.root.validate(self)
        self.root.check_new_files(self)

    def test_feature_in_compat(self):
        """
        The file system has feature 13. When an operator removes it from a
        failed file system, the monitor adds it again when it gives rank 0
        to a daemon.
        """
        FragmentedRoot.check_compat(self, self.fs)
        self.mount_a.umount_wait()
        self.fs.fail()
        self.run_ceph_cmd("fs", "compat", self.fs.name, "rm_incompat", "13")
        self.assertNotIn("feature_13",
                         self.fs.get_mds_map()['compat']['incompat'])
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        FragmentedRoot.check_compat(self, self.fs)

    def test_failover_with_split_root(self):
        """
        Regression test for https://tracker.ceph.com/issues/72043: split the
        root on rank 0, then fail rank 0. The new daemon becomes active,
        and no rank is damaged. The root has its entries, and a create in
        each dirfrag works.
        """
        self._split()
        gid = self.fs.get_rank(rank=0)['gid']
        self.fs.rank_fail(rank=0)
        self._wait_rank0_replaced(gid)
        self._check_fs()

    def test_restart_with_split_root(self):
        """
        Split the root, then stop and start the file system: rank 0 starts
        in up:starting and opens each dirfrag of the root.
        """
        self._split()
        self.mount_a.umount_wait()
        self.fs.set_down(True)
        self.wait_until_true(lambda: self.fs.get_mds_map()['in'] == [],
                             timeout=120, period=1)
        self.fs.set_down(False)
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        self._check_fs()

    def test_export_root_comes_back(self):
        """
        "export dir / 1" gives the root dirfrag to rank 1. Each dirfrag of
        the root belongs on rank 0: rank 1 sends it back, and rank 0 is
        auth for the root again.
        """
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        def counter(rank, name):
            return self.fs.rank_asok(['perf', 'dump', 'mds'],
                                     rank=rank)['mds'][name]

        def root_auth(rank):
            return [s['dir']['dirfrag']
                    for s in self.fs.rank_asok(['get', 'subtrees'], rank=rank)
                    if s['dir']['dirfrag'] == "0x1" and
                    s['auth_first'] == rank]

        imported = counter(1, 'imported')
        exported = counter(1, 'exported')
        out = self.fs.rank_tell(["export", "dir", "/", "1"], rank=0)
        self.assertEqual(out['return_code'], 0)
        self.wait_until_true(lambda: counter(1, 'imported') > imported,
                             timeout=60, period=1)
        self.wait_until_true(lambda: counter(1, 'exported') > exported and
                             root_auth(0) == ["0x1"] and root_auth(1) == [],
                             timeout=60, period=1)
        self._check_fs()

    def test_split_and_merge_by_size(self):
        """
        The root splits when it has more than mds_bal_split_size entries,
        and merges when it has fewer than mds_bal_merge_size entries. The
        split comes in FRAGMENT_WAIT seconds. This is the positive control
        of test_no_split_or_merge_by_size_with_option_off: that test makes
        the same load and waits the same time.
        """
        # setUp wrote 32 entries
        self._config_set("mds_bal_split_size", 50)
        start = time.time()
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 40); do touch big$i; done")
        self.wait_until_true(lambda: len(self._leaves()) > 1,
                             timeout=self.FRAGMENT_WAIT, period=1)
        log.info(f"the root split {time.time() - start:.1f}s after the "
                 f"start of the load")
        self.root.validate(self)
        self.root.check_new_files(self)
        self._config_set("mds_bal_merge_size", 10)
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 40); do rm big$i; done && "
            "rm -rf fr_dir_* && rm -f fr_file_*")
        self.wait_until_true(lambda: self._leaves() == ["0/0"], timeout=120,
                             period=2)
        self.assertEqual(self.mount_a.ls(), [])

    def test_no_split_or_merge_by_size_with_option_off(self):
        """
        With mds_bal_fragment_root false, the root does not split when it
        has more than mds_bal_split_size entries, and a split root does not
        merge when its dirfrags have fewer than mds_bal_merge_size entries.
        "dirfrag split" still splits the root. When the option is true
        again, the root merges. test_split_and_merge_by_size shows that
        with the option true, the same load splits the root in the same
        wait time.
        """
        def splits():
            return self.fs.rank_asok(['perf', 'dump', 'mds'],
                                     rank=0)['mds']['dir_split']

        self._config_set("mds_bal_fragment_root", False)
        # setUp wrote 32 entries
        self._config_set("mds_bal_split_size", 50)
        before = splits()
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 40); do touch big$i; done")
        time.sleep(self.FRAGMENT_WAIT)
        self.assertEqual(self._leaves(), ["0/0"])
        self.assertEqual(splits(), before)

        # 72 entries in 8 dirfrags: each dirfrag has fewer than
        # mds_bal_merge_size entries. setUp sets it to 0, which stops each
        # merge by size.
        self._config_set("mds_bal_split_size", 10000)
        self._config_set("mds_bal_merge_size", 50)
        self._split()
        leaves = self._leaves()
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 20); do rm big$i; done")
        time.sleep(self.FRAGMENT_WAIT)
        self.assertEqual(self._leaves(), leaves)
        self.root.validate(self)
        self.root.check_new_files(self)

        self.config_set("mds", "mds_bal_fragment_root", True)
        self.wait_until_true(
            lambda: self._rank0_config("mds_bal_fragment_root") == "true",
            timeout=30, period=1)
        self.mount_a.run_shell_payload(
            "for i in $(seq 21 40); do rm big$i; done")
        self.wait_until_true(lambda: self._leaves() == ["0/0"], timeout=120,
                             period=2)
        self._check_fs()

    def test_no_split_by_load(self):
        """
        The balancer does not split the root by load: each dirfrag of the
        root stays on rank 0, so a split by load moves no load. With a low
        mds_bal_split_wr, a create load splits a subdirectory (the positive
        control), but the root keeps one dirfrag. setUp keeps the root and
        the subdirectory below mds_bal_split_size.
        """
        def splits():
            return self.fs.rank_asok(['perf', 'dump', 'mds'],
                                     rank=0)['mds']['dir_split']

        self.mount_a.run_shell_payload("mkdir hot")
        self.config_set("mds", "mds_bal_split_wr", 1)
        self.addCleanup(self.config_rm, "mds", "mds_bal_split_wr")
        # "config get" gives the float option as "1.000000"
        self.wait_until_true(
            lambda: float(self._rank0_config("mds_bal_split_wr")) == 1.0,
            timeout=30, period=1)
        before = splits()
        # Each create is a write on the dirfrag of its parent directory.
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 40); do touch hot/f$i big$i; done")
        # The fragment tree changes before the end of the split, and the
        # counter dir_split rises at the end.
        self.wait_until_true(
            lambda: len(self.fs.dirfrag_leaves("/hot", rank=0)) > 1 and
            splits() > before,
            timeout=self.FRAGMENT_WAIT, period=1)
        # A split that the load queued starts after
        # mds_bal_fragment_interval.
        time.sleep(self.FRAGMENT_WAIT)
        self.assertEqual(self._leaves(), ["0/0"])
        self.root.validate(self)

    def test_merge_command(self):
        """
        "dirfrag merge" makes the root one dirfrag again.
        """
        self._split()
        self.root.validate(self)
        self._merge()
        self._check_fs()

    def test_kill_points_of_root_split(self):
        """
        Kill rank 0 at points of a split of the root: before the journal,
        after the journal of the prepare, and after the purge of the old
        dirfrag object. The new daemon becomes active, no rank is damaged,
        and the root has its entries.
        """
        # MDCache::dirfrag_killpoint: FRAGMENT_FREEZE, FRAGMENT_LOGGED,
        # FRAGMENT_OLD_PURGED
        for kill_point in (1, 8, 10):
            log.info(f"kill point {kill_point}")
            info = self.fs.get_rank(rank=0)
            self.fs.rank_asok(["config", "set", "mds_kill_dirfrag_at",
                               str(kill_point)], rank=0)
            self.run_ceph_cmd("tell", f"mds.{self.fs.name}:0", "dirfrag",
                              "split", "/", "0/0", "1", wait=False,
                              check_status=False, stdout=StringIO(),
                              stderr=StringIO())
            self._wait_rank0_replaced(info['gid'])
            self.delete_mds_coredump(info['name'])
            self.fs.mds_restart(info['name'])
            self.wait_for_daemon_start([info['name']])
            leaves = self._leaves()
            log.info(f"leaves of the root after kill point {kill_point}: "
                     f"{leaves}")
            self.assertIn(len(leaves), (1, 2))
            self._check_fs()
            if len(leaves) == 2:
                self._merge()

    def test_scrub_and_snapshot(self):
        """
        A recursive scrub of a fragmented root reports no damage. A
        snapshot of the root has each entry.
        """
        self._split()
        out = self.fs.run_scrub(["start", "/", "recursive"], rank=0)
        self.assertEqual(out["return_code"], 0)
        self.assertTrue(self.fs.wait_until_scrub_complete(
            tag=out["scrub_tag"], rank=0, sleep=5, timeout=300))
        self.assertEqual(self.fs.rank_tell(["damage", "ls"], rank=0), [])

        self.mount_a.run_shell_payload("mkdir .snap/s1")
        self.assertEqual(sorted(self.mount_a.ls(".snap/s1")),
                         sorted(self.root.names))
        self.mount_a.run_shell_payload(
            "rm fr_file_0 && test $(cat .snap/s1/fr_file_0) = fr_file_0 && "
            "cp .snap/s1/fr_file_0 fr_file_0 && rmdir .snap/s1")
        self._check_fs()
