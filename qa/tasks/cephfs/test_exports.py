import json
import logging
import os
import random
import signal
import time
from tasks.cephfs.fuse_mount import FuseMount
from tasks.cephfs.kernel_mount import KernelMount
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from teuthology.exceptions import CommandFailedError
from teuthology.contextutil import safe_while, MaxWhileTries

log = logging.getLogger(__name__)

def _config_set_tmp(test, key, value):
    """
    Set an MDS option for this test only.  tearDown() resets the config to
    the epoch saved in ctx.conf_epoch, but vstart_runner saves that epoch
    again whenever it creates a LocalCephManager (e.g. when a mount is torn
    down in the middle of a test), so the reset can keep the option and
    change the tests that run after this one in the same cluster.
    """
    test.config_set('mds', key, value)
    test.addCleanup(test.config_rm, 'mds', key)

class TestExports(CephFSTestCase):
    MDSS_REQUIRED = 2
    CLIENTS_REQUIRED = 2

    def test_session_race(self):
        """
        Test session creation race.

        See: https://tracker.ceph.com/issues/24072#change-113056
        """

        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()

        rank1 = self.fs.get_rank(rank=1, status=status)

        # Create a directory that is pre-exported to rank 1
        self.mount_a.run_shell(["mkdir", "-p", "a/aa"])
        self.mount_a.setfattr("a", "ceph.dir.pin", "1")
        self._wait_subtrees([('/a', 1)], status=status, rank=1)

        # Now set the mds config to allow the race
        self.fs.rank_asok(["config", "set", "mds_inject_migrator_session_race", "true"], rank=1)

        # Now create another directory and try to export it
        self.mount_b.run_shell(["mkdir", "-p", "b/bb"])
        self.mount_b.setfattr("b", "ceph.dir.pin", "1")

        time.sleep(5)

        # Now turn off the race so that it doesn't wait again
        self.fs.rank_asok(["config", "set", "mds_inject_migrator_session_race", "false"], rank=1)

        # Now try to create a session with rank 1 by accessing a dir known to
        # be there, if buggy, this should cause the rank 1 to crash:
        self.mount_b.run_shell(["ls", "a"])

        # Check if rank1 changed (standby tookover?)
        new_rank1 = self.fs.get_rank(rank=1)
        self.assertEqual(rank1['gid'], new_rank1['gid'])

class TestRenameWitnessDiscover(CephFSTestCase):
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 1

    def test_discover_projected_xlocked_dentry(self):
        """
        A rename witness must not get a replica of a dentry whose linkage
        another rename has already projected.

        Renaming over the primary link of a hard linked inode gets an
        early reply. Renaming over another link of that inode right after
        makes rank 0, the auth of the source inode, a witness, and its
        rename_prep opens the old inode by discovering its primary dentry,
        which the first rename still holds xlocked. If that discover
        returns the pre-rename linkage, the first rename's MDentryLink
        later fails ceph_assert(dnl->is_null()) on rank 0.

        See: https://tracker.ceph.com/issues/81730
        """

        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()
        rank0 = self.fs.get_rank(rank=0, status=status)

        self.mount_a.run_shell(["mkdir", "-p", "d/A", "d/B", "d/C"])
        # an export pin only takes effect once the directory has been
        # loaded, so give the empty /d/C an entry first
        self.mount_a.run_shell(["touch", "d/C/.touch"])
        self.mount_a.setfattr("d", "ceph.dir.pin", "1")
        self.mount_a.setfattr("d/C", "ceph.dir.pin", "0")
        self._wait_subtrees([('/d', 1), ('/d/C', 0)], status=status, rank=1,
                            timeout=60)

        # O is d/A/f with a remote link d/B/f1, created on rank 1 so that
        # rank 0 never has it in cache; U is d/C/u on rank 0 with a remote
        # link d/B/.stg1
        self.mount_a.write_n_mb("d/A/f", 1)
        self.mount_a.run_shell(["ln", "d/A/f", "d/B/f1"])
        self.mount_a.write_n_mb("d/C/u", 1)
        self.mount_a.run_shell(["ln", "d/C/u", "d/B/.stg1"])
        self.mount_a.write_n_mb("d/A/T", 1)
        ino_t = self.mount_a.path_to_ino("d/A/T")
        ino_u = self.mount_a.path_to_ino("d/C/u")

        # keep the first rename's journal entry from committing
        self.fs.rank_asok(["config", "set", "mds_log_pause", "true"], rank=1,
                          status=status)
        self.mount_a.run_shell(["mv", "d/A/T", "d/A/f"])
        p = self.mount_a.run_shell(["mv", "d/B/.stg1", "d/B/f1"], wait=False)
        time.sleep(5)
        # the second rename needs rank 0 as a witness and the first
        # rename's journal entry, so it cannot have finished yet
        self.assertFalse(p.finished)
        self.fs.rank_asok(["config", "set", "mds_log_pause", "false"], rank=1,
                          status=status)
        p.wait()

        # give rank 0 time to handle the first rename's MDentryLink
        time.sleep(5)
        self.assertTrue(self.fs.mds_is_running(rank0['name']))
        self.assertEqual(rank0['gid'], self.fs.get_rank(rank=0)['gid'])

        self.assertEqual(self.mount_a.path_to_ino("d/A/f"), ino_t)
        self.assertEqual(self.mount_a.path_to_ino("d/B/f1"), ino_u)
        self.assertEqual(self.mount_a.path_to_nlink("d/B/f1"), 2)

class TestExportPin(CephFSTestCase):
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 1

    def setUp(self):
        CephFSTestCase.setUp(self)

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()

        self.mount_a.run_shell_payload("mkdir -p 1/2/3/4")

    def test_noop(self):
        self.mount_a.setfattr("1", "ceph.dir.pin", "-1")
        time.sleep(30) # for something to not happen
        self._wait_subtrees([], status=self.status)

    def test_negative(self):
        self.mount_a.setfattr("1", "ceph.dir.pin", "-2341")
        time.sleep(30) # for something to not happen
        self._wait_subtrees([], status=self.status)

    def test_empty_pin(self):
        self.mount_a.setfattr("1/2/3/4", "ceph.dir.pin", "1")
        time.sleep(30) # for something to not happen
        self._wait_subtrees([], status=self.status)

    def test_trivial(self):
        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)

    def test_export_targets(self):
        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)
        self.status = self.fs.status()
        r0 = self.status.get_rank(self.fs.id, 0)
        self.assertTrue(sorted(r0['export_targets']) == [1])

    def test_redundant(self):
        # redundant pin /1/2 to rank 1
        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "1")
        self._wait_subtrees([('/1', 1), ('/1/2', 1)], status=self.status, rank=1)

    def test_reassignment(self):
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "1")
        self._wait_subtrees([('/1/2', 1)], status=self.status, rank=1)
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "0")
        self._wait_subtrees([('/1/2', 0)], status=self.status, rank=0)

    def test_phantom_rank(self):
        self.mount_a.setfattr("1", "ceph.dir.pin", "0")
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "10")
        time.sleep(30) # wait for nothing weird to happen
        self._wait_subtrees([('/1', 0)], status=self.status)

    def test_nested(self):
        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "0")
        self.mount_a.setfattr("1/2/3", "ceph.dir.pin", "2")
        self._wait_subtrees([('/1', 1), ('/1/2', 0), ('/1/2/3', 2)], status=self.status, rank=2)

    def test_nested_unset(self):
        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "2")
        self._wait_subtrees([('/1', 1), ('/1/2', 2)], status=self.status, rank=1)
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "-1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)

    def test_rename(self):
        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self.mount_a.run_shell_payload("mkdir -p 9/8/7")
        self.mount_a.setfattr("9/8", "ceph.dir.pin", "0")
        self._wait_subtrees([('/1', 1), ("/9/8", 0)], status=self.status, rank=0)
        self.mount_a.run_shell_payload("mv 9/8 1/2")
        self._wait_subtrees([('/1', 1), ("/1/2/8", 0)], status=self.status, rank=0)

    def test_getfattr(self):
        # pin /1 to rank 0
        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "0")
        self._wait_subtrees([('/1', 1), ('/1/2', 0)], status=self.status, rank=1)

        if not isinstance(self.mount_a, FuseMount):
            p = self.mount_a.client_remote.sh('uname -r', wait=True)
            dir_pin = self.mount_a.getfattr("1", "ceph.dir.pin")
            log.debug("mount.getfattr('1','ceph.dir.pin'): %s " % dir_pin)
            if str(p) < "5" and not(dir_pin):
                self.skipTest("Kernel does not support getting the extended attribute ceph.dir.pin")
        self.assertEqual(self.mount_a.getfattr("1", "ceph.dir.pin"), '1')
        self.assertEqual(self.mount_a.getfattr("1/2", "ceph.dir.pin"), '0')

    def test_export_pin_many(self):
        """
        That large numbers of export pins don't slow down the MDS in unexpected ways.
        """

        def getlrg():
            return self.fs.rank_asok(['perf', 'dump', 'mds_log'])['mds_log']['evlrg']

        # vstart.sh sets mds_debug_subtrees to True. That causes a ESubtreeMap
        # to be written out every event. Yuck!
        self.config_set('mds', 'mds_debug_subtrees', False)
        # make sure ESubtreeMap is written frequently enough:
        self.config_set('mds', 'mds_log_minor_segments_per_major_segment', '4')
        self.config_rm('mds', 'mds bal split size') # don't split /top
        self.mount_a.run_shell_payload("rm -rf 1")

        # flush everything out so ESubtreeMap is the only event in the log
        self.fs.rank_asok(["flush", "journal"], rank=0)
        lrg = getlrg()

        n = 5000
        self.mount_a.run_shell_payload(f"""
mkdir top
setfattr -n ceph.dir.pin -v 1 top
for i in `seq 0 {n-1}`; do
    path=$(printf top/%08d $i)
    mkdir "$path"
    touch "$path/file"
    setfattr -n ceph.dir.pin -v 0 "$path"
done
""")

        subtrees = []
        subtrees.append(('/top', 1))
        for i in range(0, n):
            subtrees.append((f"/top/{i:08}", 0))
        self._wait_subtrees(subtrees, status=self.status, timeout=300, rank=1)

        self.assertGreater(getlrg(), lrg)

        # flush everything out so ESubtreeMap is the only event in the log
        self.fs.rank_asok(["flush", "journal"], rank=0)

        # now do some trivial work on rank 0, verify journaling is not slowed down by thousands of subtrees
        start = time.time()
        lrg = getlrg()
        self.mount_a.run_shell_payload('cd top/00000000 && for i in `seq 1 10000`; do mkdir $i; done;')
        self.assertLessEqual(getlrg()-1, lrg) # at most one ESubtree separating events
        self.assertLess(time.time()-start, 120)

    def test_export_pin_cache_drop(self):
        """
        That the export pin does not prevent empty (nothing in cache) subtree merging.
        """

        self.mount_a.setfattr("1", "ceph.dir.pin", "0")
        self.mount_a.setfattr("1/2", "ceph.dir.pin", "1")
        self._wait_subtrees([('/1', 0), ('/1/2', 1)], status=self.status)
        self.mount_a.umount_wait() # release all caps
        def _drop():
            self.fs.ranks_tell(["cache", "drop"], status=self.status)
        # drop cache multiple times to clear replica pins
        self._wait_subtrees([], status=self.status, action=_drop)

    def test_open_file(self):
        """
        Test opening a file via a hard link that is not in the same mds as the inode.

        See https://tracker.ceph.com/issues/58411
        """

        self.mount_a.run_shell_payload("mkdir -p target link")
        self.mount_a.touch("target/test.txt")
        self.mount_a.run_shell_payload("ln target/test.txt link/test.txt")
        self.mount_a.setfattr("target", "ceph.dir.pin", "0")
        self.mount_a.setfattr("link", "ceph.dir.pin", "1")
        self._wait_subtrees([("/target", 0), ("/link", 1)], status=self.status)

        # Release client cache, otherwise the bug may not be triggered even if buggy.
        self.mount_a.remount()

        # Open the file with access mode(O_CREAT|O_WRONLY|O_TRUNC),
        # this should cause the rank 1 to crash if buggy.
        # It's OK to use 'truncate -s 0 link/test.txt' here,
        # its access mode is (O_CREAT|O_WRONLY), it can also trigger this bug.
        log.info("test open mode (O_CREAT|O_WRONLY|O_TRUNC)")
        proc = self.mount_a.open_for_writing("link/test.txt")
        time.sleep(1)
        success = proc.finished and self.fs.rank_is_running(rank=1)

        # Test other write modes too.
        if success:
            self.mount_a.remount()
            log.info("test open mode (O_WRONLY|O_TRUNC)")
            proc = self.mount_a.open_for_writing("link/test.txt", creat=False)
            time.sleep(1)
            success = proc.finished and self.fs.rank_is_running(rank=1)
        if success:
            self.mount_a.remount()
            log.info("test open mode (O_CREAT|O_WRONLY)")
            proc = self.mount_a.open_for_writing("link/test.txt", trunc=False)
            time.sleep(1)
            success = proc.finished and self.fs.rank_is_running(rank=1)

        # Test open modes too.
        if success:
            self.mount_a.remount()
            log.info("test open mode (O_RDONLY)")
            proc = self.mount_a.open_for_reading("link/test.txt")
            time.sleep(1)
            success = proc.finished and self.fs.rank_is_running(rank=1)

        if success:
            # All tests done, rank 1 didn't crash.
            return

        if not proc.finished:
            log.warning("open operation is blocked, kill it")
            proc.kill()

        if not self.fs.rank_is_running(rank=1):
            log.warning("rank 1 crashed")

        self.mount_a.umount_wait(force=True)

        self.assertTrue(success, "open operation failed")

class TestEphemeralPins(CephFSTestCase):
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 1

    def setUp(self):
        CephFSTestCase.setUp(self)

        self.config_set('mds', 'mds_export_ephemeral_random', True)
        self.config_set('mds', 'mds_export_ephemeral_distributed', True)
        self.config_set('mds', 'mds_export_ephemeral_random_max', 1.0)

        self.mount_a.run_shell_payload("""
set -e

# Use up a random number of inode numbers so the ephemeral pinning is not the same every test.
mkdir .inode_number_thrash
count=$((RANDOM % 1024))
for ((i = 0; i < count; i++)); do touch .inode_number_thrash/$i; done
rm -rf .inode_number_thrash
""")

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()

    def _setup_tree(self, path="tree", export=-1, distributed=False, random=0.0, count=100, wait=True):
        return self.mount_a.run_shell_payload(f"""
set -ex
mkdir -p {path}
{f"setfattr -n ceph.dir.pin -v {export} {path}" if export >= 0 else ""}
{f"setfattr -n ceph.dir.pin.distributed -v 1 {path}" if distributed else ""}
{f"setfattr -n ceph.dir.pin.random -v {random} {path}" if random > 0.0 else ""}
for ((i = 0; i < {count}; i++)); do
    mkdir -p "{path}/$i"
    echo file > "{path}/$i/file"
done
""", wait=wait)

    def test_ephemeral_pin_dist_override(self):
        """
        That an ephemeral distributed pin overrides a normal export pin.
        """

        self._setup_tree(distributed=True)
        subtrees = self._wait_distributed_subtrees(3 * 2, status=self.status, rank="all")
        for s in subtrees:
            path = s['dir']['path']
            if path == '/tree':
                self.assertTrue(s['distributed_ephemeral_pin'])

    def test_ephemeral_pin_dist_override_pin(self):
        """
        That an export pin overrides an ephemerally pinned directory.
        """

        self._setup_tree(distributed=True)
        subtrees = self._wait_distributed_subtrees(3 * 2, status=self.status, rank="all")
        self.mount_a.setfattr("tree", "ceph.dir.pin", "0")
        time.sleep(15)
        subtrees = self._get_subtrees(status=self.status, rank=0)
        for s in subtrees:
            path = s['dir']['path']
            if path == '/tree':
                self.assertEqual(s['auth_first'], 0)
                self.assertFalse(s['distributed_ephemeral_pin'])
        # it has been merged into /tree

    def test_ephemeral_pin_dist_off(self):
        """
        That turning off ephemeral distributed pin merges subtrees.
        """

        self._setup_tree(distributed=True)
        self._wait_distributed_subtrees(3 * 2, status=self.status, rank="all")
        self.mount_a.setfattr("tree", "ceph.dir.pin.distributed", "0")
        time.sleep(15)
        subtrees = self._get_subtrees(status=self.status, rank=0)
        for s in subtrees:
            path = s['dir']['path']
            if path == '/tree':
                self.assertFalse(s['distributed_ephemeral_pin'])


    def test_ephemeral_pin_dist_conf_off(self):
        """
        That turning off ephemeral distributed pin config prevents distribution.
        """

        self._setup_tree()
        self.config_set('mds', 'mds_export_ephemeral_distributed', False)
        self.mount_a.setfattr("tree", "ceph.dir.pin.distributed", "1")
        time.sleep(15)
        subtrees = self._get_subtrees(status=self.status, rank=0)
        for s in subtrees:
            path = s['dir']['path']
            if path == '/tree':
                self.assertFalse(s['distributed_ephemeral_pin'])

    def _test_ephemeral_pin_dist_conf_off_merge(self):
        """
        That turning off ephemeral distributed pin config merges subtrees.
        FIXME: who triggers the merge?
        """

        self._setup_tree(distributed=True)
        self._wait_distributed_subtrees(3 * 2, status=self.status, rank="all")
        self.config_set('mds', 'mds_export_ephemeral_distributed', False)
        self._wait_subtrees([('/tree', 0)], timeout=60, status=self.status)

    def test_ephemeral_pin_dist_override_before(self):
        """
        That a conventional export pin overrides the distributed policy _before_ distributed policy is set.
        """

        count = 10
        self._setup_tree(count=count)
        test = []
        for i in range(count):
            path = f"tree/{i}"
            self.mount_a.setfattr(path, "ceph.dir.pin", "1")
            test.append(("/"+path, 1))
        self.mount_a.setfattr("tree", "ceph.dir.pin.distributed", "1")
        time.sleep(15) # for something to not happen...
        self._wait_subtrees(test, timeout=60, status=self.status, rank="all", path="/tree/")

    def test_ephemeral_pin_dist_override_after(self):
        """
        That a conventional export pin overrides the distributed policy _after_ distributed policy is set.
        """

        self._setup_tree(distributed=True)
        self._wait_distributed_subtrees(3 * 2, status=self.status, rank="all")
        test = []
        for i in range(10):
            path = f"tree/{i}"
            self.mount_a.setfattr(path, "ceph.dir.pin", "1")
            test.append(("/"+path, 1))
        self._wait_subtrees(test, timeout=60, status=self.status, rank="all", path="/tree/")

    def test_ephemeral_pin_dist_failover(self):
        """
        That MDS failover does not cause unnecessary migrations.
        """

        # pin /tree so it does not export during failover
        self._setup_tree(distributed=True)
        self._wait_distributed_subtrees(3 * 2, status=self.status, rank="all")
        #test = [(s['dir']['path'], s['auth_first']) for s in subtrees]
        before = self.fs.ranks_perf(lambda p: p['mds']['exported'])
        log.info(f"export stats: {before}")
        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()
        time.sleep(10) # waiting for something to not happen
        after = self.fs.ranks_perf(lambda p: p['mds']['exported'])
        log.info(f"export stats: {after}")
        self.assertEqual(before, after)

    def test_ephemeral_pin_distribution(self):
        """
        That ephemerally pinned subtrees are somewhat evenly distributed.
        """

        max_mds = 3
        frags = 128

        self.fs.set_max_mds(max_mds)
        self.status = self.fs.wait_for_daemons()

        self.config_set('mds', 'mds_export_ephemeral_distributed_factor', (frags-1) / max_mds)
        self._setup_tree(count=1000, distributed=True)

        subtrees = self._wait_distributed_subtrees(frags, status=self.status, rank="all")
        nsubtrees = len(subtrees)

        # Check if distribution is uniform
        rank0 = list(filter(lambda x: x['auth_first'] == 0, subtrees))
        rank1 = list(filter(lambda x: x['auth_first'] == 1, subtrees))
        rank2 = list(filter(lambda x: x['auth_first'] == 2, subtrees))
        self.assertGreaterEqual(len(rank0)/nsubtrees, 0.15)
        self.assertGreaterEqual(len(rank1)/nsubtrees, 0.15)
        self.assertGreaterEqual(len(rank2)/nsubtrees, 0.15)

    def _setup_big_dir(self, path="tree/a/big", count=1000, tree=None):
        """
        Create @path with @count files, small split sizes so that it gets
        fragmented, and optionally set ceph.dir.pin.fragtree on
        @tree first.
        """
        _config_set_tmp(self, 'mds_bal_split_size', 100)
        _config_set_tmp(self, 'mds_bal_merge_size', 1)
        _config_set_tmp(self, 'mds_bal_fragment_interval', 1)
        self.mount_a.run_shell_payload(f"""
set -ex
mkdir -p {path}
{f"setfattr -n ceph.dir.pin.fragtree -v 1 {tree}" if tree else ""}
for ((i = 0; i < {count}; i++)); do
    touch "{path}/f$i"
done
""")

    def _dirfrag_auth(self, path):
        """
        The auth rank of each dirfrag of @path that some rank has in cache,
        as {dirfrag: rank}.
        """
        auth = {}
        for info in self.fs.get_ranks(status=self.status):
            try:
                dirs = self.fs.rank_asok(["dump", "dir", path], rank=info['rank'], status=self.status)
            except CommandFailedError:
                continue
            for d in dirs or []:
                if d.get('is_auth'):
                    auth[d['dirfrag']] = info['rank']
        return auth

    def _wait_dist_tree(self, path, nranks, timeout=150):
        """
        Wait until the dirfrags of @path are distributed over @nranks ranks:
        those away from the rank of the parent directory as subtrees on
        their target ranks, the rest in the subtree of the parent.  Returns
        the auth rank of each dirfrag.
        """
        parent = os.path.dirname(path)
        try:
            with safe_while(sleep=5, tries=timeout//5) as proceed:
                while proceed():
                    prank = set(self._dirfrag_auth(parent).values())
                    auth = self._dirfrag_auth(path)
                    subtrees = self._get_subtrees(status=self.status, rank="all", path=path)
                    subtrees = [s for s in subtrees if s['dir']['path'] == path and s['is_auth']]
                    dist = [s for s in subtrees if s['distributed_ephemeral_pin'] and
                                                   s['auth_first'] == s['export_pin_target']]
                    away = [f for f, r in auth.items() if r not in prank]
                    ranks = set(auth.values())
                    log.info(f"{path}: parent on {prank}, {len(auth)} dirfrags on ranks {ranks}, "
                             f"{len(subtrees)} subtrees, {len(dist)} distributed")
                    if (len(prank) == 1 and len(ranks) >= nranks and
                            len(dist) == len(subtrees) and
                            sorted(s['dir']['dirfrag'] for s in dist) == sorted(away)):
                        return auth
        except MaxWhileTries as e:
            raise RuntimeError(f"{path} was not distributed over {nranks} ranks") from e

    @staticmethod
    def _dist_map(auth):
        return sorted(auth.items())

    def _wait_dist_stable(self, path, nranks, timeout=150):
        """
        Like _wait_dist_tree, but also wait until the dirfrags stop
        splitting and moving: the same map twice in a row, 10s apart.
        """
        prev = None
        try:
            with safe_while(sleep=10, tries=timeout//10) as proceed:
                while proceed():
                    dist = self._wait_dist_tree(path, nranks, timeout=timeout)
                    cur = self._dist_map(dist)
                    if cur == prev:
                        return dist
                    prev = cur
        except MaxWhileTries as e:
            raise RuntimeError(f"{path} distribution did not settle") from e

    def _wait_no_dist_tree(self, path, timeout=150):
        """
        Wait until no dirfrag of @path is an ephemerally distributed subtree.
        """
        try:
            with safe_while(sleep=5, tries=timeout//5) as proceed:
                while proceed():
                    subtrees = self._get_subtrees(status=self.status, rank="all", path=path)
                    dist = [s for s in subtrees if s['dir']['path'] == path and
                                                   s['distributed_ephemeral_pin']]
                    log.info(f"{path}: {len(dist)} distributed subtrees left")
                    if not dist:
                        return
        except MaxWhileTries as e:
            raise RuntimeError(f"{path} is still distributed") from e

    def test_ephemeral_pin_dist_tree(self):
        """
        That ceph.dir.pin.fragtree distributes the dirfrags of a
        fragmented directory two levels below it over all the ranks.
        """

        self._setup_big_dir(tree="tree")
        self.mount_a.run_shell_payload("mkdir -p tree/small && touch tree/small/f")
        self._wait_dist_tree("/tree/a/big", 3)
        # a directory that is not fragmented is not distributed
        for s in self._get_subtrees(status=self.status, rank="all", path="/tree/small"):
            self.assertFalse(s['distributed_ephemeral_pin'])

    def test_ephemeral_pin_dist_tree_bal_mask(self):
        """
        That a ceph.dir.bal.mask on the directory of a ceph.dir.pin.fragtree
        policy does not limit the ranks the fragments are distributed over:
        the policy wins on its own directory, as any pin does.
        """

        self.mount_a.run_shell_payload("mkdir -p tree")
        self.mount_a.setfattr("tree", "ceph.dir.bal.mask", "1,2")
        self._setup_big_dir(tree="tree")
        auth = self._wait_dist_stable("/tree/a/big", 3)
        self.assertEqual(set(auth.values()), {0, 1, 2})

    def test_ephemeral_pin_dist_tree_bal_mask_below(self):
        """
        That a ceph.dir.bal.mask between a ceph.dir.pin.fragtree policy and a
        fragmented directory hides the policy, as it hides any pin above
        it: the directory is left to the balancer and its mask.
        """

        self._setup_big_dir(tree="tree")
        self._wait_dist_tree("/tree/a/big", 3)
        self.mount_a.setfattr("tree/a", "ceph.dir.bal.mask", "0")
        self._wait_no_dist_tree("/tree/a/big")
        # and the balancer brings the fragments to the rank of the mask
        self.wait_until_true(
            lambda: set(self._dirfrag_auth("/tree/a/big").values()) == {0},
            timeout=150)

    def _wait_dist_tree_small(self, ino, ranks, timeout=120):
        """
        Wait until none of @ranks holds the directory @ino as large enough
        for its ceph.dir.pin.fragtree policy.
        """
        try:
            with safe_while(sleep=5, tries=timeout//5) as proceed:
                while proceed():
                    large = []
                    for r in ranks:
                        try:
                            out = self.fs.rank_tell(['dump', 'inode', str(ino)], rank=r)
                        except CommandFailedError:
                            continue
                        if 'disttreelarge' in json.dumps(out):
                            large.append(r)
                    log.info(f"{ino}: large on ranks {large}")
                    if not large:
                        return
        except MaxWhileTries as e:
            raise RuntimeError(f"{ino} is still large") from e

    def test_ephemeral_pin_dist_tree_bal_mask_below_small(self):
        """
        That a ceph.dir.bal.mask between a ceph.dir.pin.fragtree policy and
        a fragmented directory hides the policy also once the directory is
        too small for it: the ranks do not gather the fragments to the auth
        of the directory, neither when it turns small nor when the mask
        changes.
        """

        self._setup_big_dir(tree="tree")
        self._wait_dist_stable("/tree/a/big", 3)
        self.mount_a.setfattr("tree/a", "ceph.dir.bal.mask", "0,1,2")
        self._wait_no_dist_tree("/tree/a/big")
        auth = self._dirfrag_auth("/tree/a/big")
        self.assertEqual(set(auth.values()), {0, 1, 2})
        ino = self.mount_a.path_to_ino("tree/a/big")
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 100000)
        self._wait_dist_tree_small(ino, range(3))
        # the same ranks: only the mask is requeued
        self.mount_a.setfattr("tree/a", "ceph.dir.bal.mask", "2,1,0")
        for _ in range(6):
            time.sleep(5)
            auth = self._dirfrag_auth("/tree/a/big")
            log.info(f"/tree/a/big: {self._dist_map(auth)}")
            self.assertEqual(set(auth.values()), {0, 1, 2})

    def test_ephemeral_pin_dist_tree_fs_bal_rank_mask(self):
        """
        That the file system's bal_rank_mask, which is for the balancer,
        does not limit the ranks a ceph.dir.pin.fragtree policy distributes
        the fragments over, as it does not limit a distributed ephemeral
        pin.
        """

        # no cleanup: tearDown removes the file system
        self.fs.set_bal_rank_mask("0x6")
        self._setup_big_dir(tree="tree")
        auth = self._wait_dist_stable("/tree/a/big", 3)
        self.assertEqual(set(auth.values()), {0, 1, 2})

    def _assert_one_rank(self, path, secs=30):
        """
        Wait until @path is fragmented, then check for @secs that all its
        dirfrags stay on one rank and none is a distributed subtree.
        """
        self.wait_until_true(lambda: len(self._dirfrag_auth(path)) > 1, timeout=120)
        for _ in range(secs // 5):
            auth = self._dirfrag_auth(path)
            subtrees = self._get_subtrees(status=self.status, rank="all", path=path)
            dist = [s for s in subtrees if s['dir']['path'] == path and
                                           s['distributed_ephemeral_pin']]
            log.info(f"{path}: {len(auth)} dirfrags on ranks {set(auth.values())}, "
                     f"{len(dist)} distributed subtrees")
            self.assertEqual(len(set(auth.values())), 1)
            self.assertEqual(dist, [])
            time.sleep(5)

    @staticmethod
    def _frag_bits(dirfrag):
        # "0x10000000467.011*" -> "011", "0x10000000467.*" -> ""
        return dirfrag.split('.', 1)[1].rstrip('*')

    @classmethod
    def _dist_moves(cls, before, after):
        """
        The hash ranges that are on another rank in the _dist_map() @after
        than in @before, as (dirfrag, rank before, rank after).  The
        balancer can split or merge the dirfrags in between: each is
        compared with those it overlaps on the other side, and one that
        overlaps none there has rank None on that side.
        """
        def overlap(a, b):
            a, b = cls._frag_bits(a), cls._frag_bits(b)
            return a.startswith(b) or b.startswith(a)
        moves = []
        for f, r in after:
            olds = [(g, q) for g, q in before if overlap(f, g)]
            moves += [(f, q, r) for _, q in olds if q != r]
            if not olds:
                moves.append((f, None, r))
        for g, q in before:
            if not any(overlap(f, g) for f, _ in after):
                moves.append((g, q, None))
        return moves

    def test_ephemeral_pin_dist_tree_distributed_between(self):
        """
        That a ceph.dir.pin.distributed between ceph.dir.pin.fragtree and a
        fragmented directory takes precedence: the directory stays in the
        fragment of its parent, on one rank.  And that a fragmented
        directory pinned by ceph.dir.pin.distributed itself is spread by
        that pin, below a tree policy too.
        """

        self.mount_a.run_shell_payload("""
set -ex
mkdir -p tree/a
setfattr -n ceph.dir.pin.fragtree -v 1 tree
setfattr -n ceph.dir.pin.distributed -v 1 tree/a
""")
        self._setup_big_dir()
        self._assert_one_rank("/tree/a/big")

        self.mount_a.setfattr("tree/a/big", "ceph.dir.pin.distributed", "1")
        self.wait_until_true(
            lambda: len(set(self._dirfrag_auth("/tree/a/big").values())) > 1,
            timeout=150)

    def test_ephemeral_pin_dist_tree_split_keeps_rank(self):
        """
        That a distributed dirfrag that splits further leaves all of its
        fragments on its rank: the fragments are placed by their ancestor at
        the minimum distribution depth.
        """

        self._setup_big_dir(tree="tree")
        before = self._wait_dist_stable("/tree/a/big", 3)
        # The 1000 files of _setup_big_dir() are about 16 in each of the
        # 64 dirfrags of the distribution.  Lower the split size below
        # that: a dirfrag splits the next time it is accessed.  Access
        # them with a few creates and a listing of the directory from a
        # fresh mount; creates in a distributed directory are slow with
        # some clients, so do not rely on many of them.
        self.config_set('mds', 'mds_bal_split_size', 10)
        self.mount_a.run_shell_payload("""
set -e
for ((i = 1000; i < 1100; i++)); do
    touch "tree/a/big/f$i"
done
""")
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        self.mount_a.run_shell_payload("ls -l tree/a/big > /dev/null")
        after = self._wait_dist_stable("/tree/a/big", 3)
        log.info(f"before: {self._dist_map(before)}")
        log.info(f"after: {self._dist_map(after)}")
        self.assertGreater(len(after), len(before))
        old = {self._frag_bits(f): r for f, r in before.items()}
        for f, r in after.items():
            bits = self._frag_bits(f)
            parents = [b for b in old if bits.startswith(b)]
            self.assertEqual(len(parents), 1, f"{f}: no single ancestor in {sorted(old)}")
            self.assertEqual(r, old[parents[0]], f"{f} moved from rank {old[parents[0]]} to {r}")

    def test_ephemeral_pin_dist_tree_grow_mds(self):
        """
        That raising max_mds spreads the distributed dirfrags over the new
        rank too.
        """

        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        self._setup_big_dir(tree="tree")
        auth = self._wait_dist_tree("/tree/a/big", 2)
        self.assertEqual(set(auth.values()), {0, 1})

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()
        self._wait_dist_tree("/tree/a/big", 3)

    def test_ephemeral_pin_dist_tree_distributed_config_off(self):
        """
        That ceph.dir.pin.fragtree follows mds_export_ephemeral_distributed:
        turning it off stops distributing, turning it on again resumes.
        """

        self._setup_big_dir(tree="tree")
        self._wait_dist_tree("/tree/a/big", 3)
        _config_set_tmp(self, 'mds_export_ephemeral_distributed', False)
        self._wait_no_dist_tree("/tree/a/big")
        self.config_set('mds', 'mds_export_ephemeral_distributed', True)
        self._wait_dist_tree("/tree/a/big", 3)

    def test_ephemeral_pin_dist_tree_rename(self):
        """
        That a fragmented directory renamed into the tree of a
        ceph.dir.pin.fragtree policy gets distributed, and that renamed out
        of it, it no longer is.
        """

        self.mount_a.run_shell_payload("""
set -ex
mkdir -p tree/a out
setfattr -n ceph.dir.pin.fragtree -v 1 tree
""")
        self._setup_big_dir(path="out/big")
        self._assert_one_rank("/out/big", secs=15)

        # a rename with no policy above either parent changes nothing
        self.mount_a.run_shell_payload("mkdir out2 && mv out/big out2/big")
        self._assert_one_rank("/out2/big", secs=15)

        self.mount_a.run_shell_payload("mv out2/big tree/a/big")
        self._wait_dist_tree("/tree/a/big", 3)

        self.mount_a.run_shell_payload("mv tree/a/big out/big2")
        self._wait_no_dist_tree("/out/big2")

    def test_ephemeral_pin_dist_tree_getfattr(self):
        """
        That ceph.dir.pin.fragtree can be read back, rejects bad
        values and is only accepted on directories.
        """

        self.mount_a.run_shell_payload("mkdir -p tree && touch tree/file")
        self.assertEqual(self.mount_a.getfattr("tree", "ceph.dir.pin.fragtree"), "0")
        self.mount_a.setfattr("tree", "ceph.dir.pin.fragtree", "1")
        self.assertEqual(self.mount_a.getfattr("tree", "ceph.dir.pin.fragtree"), "1")
        self.mount_a.setfattr("tree", "ceph.dir.pin.fragtree", "0")
        self.assertEqual(self.mount_a.getfattr("tree", "ceph.dir.pin.fragtree"), "0")
        with self.assertRaises(CommandFailedError):
            self.mount_a.setfattr("tree", "ceph.dir.pin.fragtree", "foo")
        with self.assertRaises(CommandFailedError):
            self.mount_a.setfattr("tree/file", "ceph.dir.pin.fragtree", "1")

    def test_ephemeral_pin_dist_tree_set_after(self):
        """
        That setting ceph.dir.pin.fragtree above a directory that is
        already fragmented distributes it.
        """

        self._setup_big_dir()
        self.mount_a.setfattr("tree", "ceph.dir.pin.fragtree", "1")
        self._wait_dist_tree("/tree/a/big", 3)

    def test_ephemeral_pin_dist_tree_off(self):
        """
        That clearing ceph.dir.pin.fragtree stops distributing the
        fragmented directories below it.
        """

        self._setup_big_dir(tree="tree")
        self._wait_dist_tree("/tree/a/big", 3)
        self.mount_a.setfattr("tree", "ceph.dir.pin.fragtree", "0")
        self._wait_no_dist_tree("/tree/a/big")

    def test_ephemeral_pin_dist_tree_override_pin(self):
        """
        That an export pin between the tree policy and a fragmented
        directory takes precedence.
        """

        self._setup_big_dir(tree="tree")
        self._wait_dist_tree("/tree/a/big", 3)
        self.mount_a.setfattr("tree/a", "ceph.dir.pin", "1")
        self._wait_subtrees([("/tree/a", 1)], timeout=120, status=self.status, rank="all", path="/tree/a")

    def test_ephemeral_pin_dist_tree_cache_drop(self):
        """
        That a rank keeps the dirfrags that the tree policy places on it when
        trimming leaves them without entries in cache.  It used to hand them
        back to the rank of the parent, which sent them straight back: under
        cache pressure they went back and forth for as long as clients loaded
        entries into them.
        """

        self._setup_big_dir(tree="tree")
        self._wait_dist_stable("/tree/a/big", 3)

        def placed():
            return sorted((r, s['dir']['dirfrag'])
                          for r in range(3)
                          for s in self._get_subtrees(status=self.status, rank=r, path="/tree/a/big")
                          if s['dir']['path'] == "/tree/a/big" and s['is_auth'] and
                             s['distributed_ephemeral_pin'])
        def exported():
            return [self.perf_dump(rank=r, status=self.status)['mds']['exported'] for r in range(3)]

        before = placed()
        self.assertTrue(before)
        self.mount_a.umount_wait() # release all caps
        moves = exported()
        self.fs.ranks_tell(["cache", "drop"], status=self.status)
        # a few looks at the pins
        time.sleep(30)
        self.assertEqual(exported(), moves, "dirfrags moved after a cache drop")
        self.assertEqual(self._dist_moves([(f, r) for r, f in before],
                                          [(f, r) for r, f in placed()]), [])

    def test_ephemeral_pin_dist_tree_failover(self):
        """
        That after an MDS failover the distributed dirfrags end up on the
        same ranks as before.
        """

        self._setup_big_dir(tree="tree")
        before = self._dist_map(self._wait_dist_stable("/tree/a/big", 3))
        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()
        self.mount_a.run_shell_payload("ls -l tree/a/big > /dev/null")
        try:
            with safe_while(sleep=5, tries=30) as proceed:
                while proceed():
                    after = self._dist_map(self._wait_dist_tree("/tree/a/big", 3))
                    log.info(f"before={before}\nafter={after}")
                    if not self._dist_moves(before, after):
                        break
        except MaxWhileTries as e:
            raise RuntimeError("distribution not restored after failover") from e

    def test_ephemeral_pin_dist_tree_failover_min_entries(self):
        """
        That a rank that fails and comes back learns again from the auth
        of a directory that it is large enough for its
        ceph.dir.pin.fragtree policy, when
        mds_export_ephemeral_fragtree_min_entries is set: the decision
        is not journaled, the auth sends it with the rejoin ack.
        """

        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 500)
        self._setup_big_dir(tree="tree")
        before = self._dist_map(self._wait_dist_stable("/tree/a/big", 3))
        ino = self.mount_a.path_to_ino("tree/a/big")
        auth = self._dirfrag_auth("/tree/a")
        self.assertEqual(set(auth.values()), {0})
        self.assertIn(1, set(dict(before).values()))
        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()
        self.mount_a.run_shell_payload("ls -l tree/a/big > /dev/null")

        def large():
            inode = self.fs.rank_asok(['dump', 'inode', str(ino)], rank=1,
                                      status=self.status)
            log.info(f"rank 1: {inode['states']}")
            return 'disttreelarge' in inode['states']
        self.wait_until_true(large, timeout=60)
        after = self._dist_map(self._wait_dist_stable("/tree/a/big", 3))
        log.info(f"before={before}\nafter={after}")
        self.assertEqual(self._dist_moves(before, after), [])

    def test_ephemeral_pin_dist_tree_failover_idle(self):
        """
        That the filelock of an idle distributed directory comes to rest
        when mds_export_ephemeral_fragtree_min_entries is set, and that a
        rank that fails then learns from the rejoin ack of the auth that
        the directory is large enough, without any other lock message,
        and keeps its dirfrags.
        """

        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 500)
        self._setup_big_dir(tree="tree")
        before = self._dist_map(self._wait_dist_stable("/tree/a/big", 3))
        ino = self.mount_a.path_to_ino("tree/a/big")
        self.assertIn(1, set(dict(before).values()))
        self.mount_a.umount_wait() # no caps: nothing moves the filelock

        def inode(rank):
            return self.fs.rank_asok(['dump', 'inode', str(ino)], rank=rank,
                                     status=self.status)
        def filelock(rank):
            # SimpleLock::dump() leaves out a sync lock that nobody holds
            return inode(rank)['filelock'].get('state', 'sync')
        # the auth stops nudging the filelock once the replicas have the
        # decision: the same stable state on both ranks for 20s.  That is
        # sync if the last request of the client read it, or mix if a
        # replica asked for it to be scattered after that: a directory with
        # subtree dirfrags stays scattered when nobody uses it.
        stable = [0, None]
        def at_rest():
            s0, s1 = filelock(0), filelock(1)
            log.info(f"filelock: rank 0 {s0} rank 1 {s1}")
            same = s0 == s1 and s0 in ('sync', 'mix')
            stable[0] = stable[0] + 1 if same and s0 == stable[1] else 0
            stable[1] = s0 if same else None
            return stable[0] >= 4
        self.wait_until_true(at_rest, timeout=300, period=5)

        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()
        states = inode(1)['states']
        log.info(f"rank 1 after the failover: {states}")
        self.assertIn('disttreelarge', states)
        # a few looks at the pins
        for _ in range(15):
            cur = self._dist_map(self._dirfrag_auth("/tree/a/big"))
            self.assertEqual(self._dist_moves(before, cur), [],
                             "dirfrags moved after the failover")
            time.sleep(2)
        after = self._dist_map(self._wait_dist_stable("/tree/a/big", 3))
        log.info(f"before={before}\nafter={after}")
        self.assertEqual(self._dist_moves(before, after), [])

    def test_ephemeral_pin_dist_tree_shrink_mds(self):
        """
        That shrinking max_mds moves the distributed dirfrags off the
        stopped rank and keeps them distributed over the rest.
        """

        self._setup_big_dir(tree="tree")
        self._wait_dist_tree("/tree/a/big", 3)
        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        auth = self._wait_dist_tree("/tree/a/big", 2)
        self.assertTrue(all(r < 2 for r in auth.values()))

    def test_ephemeral_pin_dist_tree_min_entries(self):
        """
        That a fragmented directory smaller than
        mds_export_ephemeral_fragtree_min_entries stays in the
        subtree of its parent, and is distributed once it grows past it.
        """

        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 1500)
        self._setup_big_dir(tree="tree", count=1000)
        # fragmented, all on the rank of the parent, and no subtree of its own
        for i in range(4):
            time.sleep(5)
            auth = self._dirfrag_auth("/tree/a/big")
            prank = set(self._dirfrag_auth("/tree/a").values())
            subtrees = [s for s in self._get_subtrees(status=self.status, rank="all", path="/tree/a/big")
                        if s['dir']['path'] == "/tree/a/big"]
            log.info(f"dirfrags on {auth}, parent on {prank}, {len(subtrees)} subtrees")
            self.assertGreater(len(auth), 1)
            self.assertEqual(set(auth.values()), prank)
            self.assertEqual(subtrees, [])
        self.mount_a.run_shell_payload("""
set -ex
for ((i = 1000; i < 2000; i++)); do
    touch "tree/a/big/f$i"
done
""")
        self._wait_dist_tree("/tree/a/big", 3)

    def test_ephemeral_pin_dist_tree_min_entries_lowered(self):
        """
        That lowering mds_export_ephemeral_fragtree_min_entries below
        the size of a fragmented directory distributes it, with no further
        change to the directory, and raising it again gathers it back.
        """

        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 100000)
        self._setup_big_dir(tree="tree", count=1000)
        prank = set(self._dirfrag_auth("/tree/a").values())
        self.wait_until_true(
            lambda: len(self._dirfrag_auth("/tree/a/big")) > 1, timeout=60)
        time.sleep(10)
        self.assertEqual(set(self._dirfrag_auth("/tree/a/big").values()), prank)
        self.config_set('mds', 'mds_export_ephemeral_fragtree_min_entries', 500)
        self._wait_dist_tree("/tree/a/big", 3)
        self.config_set('mds', 'mds_export_ephemeral_fragtree_min_entries', 100000)
        self._wait_no_dist_tree("/tree/a/big")
        self.wait_until_true(
            lambda: set(self._dirfrag_auth("/tree/a/big").values()) == prank,
            timeout=150)

    def test_ephemeral_pin_dist_tree_gathered_before_tick(self):
        """
        That a directory that turns small before the ranks that imported its
        fragments ticked once since the import still gathers them back.
        Those ranks mark the fragments that the policy placed on them at
        that tick, and gather back only marked ones.
        """

        path = "/tree/a/big"
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 100000)
        self._setup_big_dir(tree="tree", count=1000)
        prank = set(self._dirfrag_auth("/tree/a").values())
        self.assertEqual(len(prank), 1)
        # Space the ticks of the other ranks out, so that they get the size
        # decision of the auth before they tick after the import.  The
        # tick resets the internal heartbeat of the MDS: raise its grace
        # first, or the MDS reports itself unhealthy and is replaced, and
        # restore it only once a tick at the old interval has passed.
        others = [f"mds.{info['name']}" for info in self.fs.get_ranks(status=self.status)
                  if info['rank'] not in prank]
        for who in others:
            self.config_set(who, 'mds_heartbeat_grace', 300)
            self.addCleanup(self.config_rm, who, 'mds_heartbeat_grace')
        self.addCleanup(time.sleep, 65)
        for who in others:
            self.config_set(who, 'mds_tick_interval', 60)
            self.addCleanup(self.config_rm, who, 'mds_tick_interval')
        # let a tick at the old interval pass
        time.sleep(10)

        self.wait_until_true(lambda: len(self._dirfrag_auth(path)) > 1, timeout=60)
        self.config_set('mds', 'mds_export_ephemeral_fragtree_min_entries', 500)
        self._wait_dist_tree(path, 3)

        # the fragments that no tick has marked yet
        unmarked = []
        for info in self.fs.get_ranks(status=self.status):
            if info['rank'] in prank:
                continue
            dirs = self.fs.rank_asok(["dump", "dir", path], rank=info['rank'],
                                     status=self.status)
            unmarked += [d['dirfrag'] for d in dirs or []
                         if d.get('is_auth') and 'auxsubtree' not in d['states']]
        log.info(f"{path}: {len(unmarked)} fragments not marked yet: {unmarked}")
        self.assertNotEqual(unmarked, [], "the importers ticked after the "
                            "import")
        self.config_set('mds', 'mds_export_ephemeral_fragtree_min_entries', 100000)

        self._wait_no_dist_tree(path)
        # failed if buggy: the unmarked fragments stay on the importers
        self.wait_until_true(
            lambda: set(self._dirfrag_auth(path).values()) == prank,
            timeout=150)

    def test_ephemeral_pin_dist_tree_min_entries_from_zero(self):
        """
        That setting mds_export_ephemeral_fragtree_min_entries from 0 to
        above the size of a distributed directory gathers it back after the
        auth of its inode failed over: the daemon that takes the rank over
        sends its decision on the size to the other ranks in its rejoin acks
        only, while its filelock does not move, and has to send them the new
        one.
        """

        path = "/tree/a/big"
        # no scatter nudge moves the filelock of the directory
        _config_set_tmp(self, 'mds_scatter_nudge_interval', 3600)
        self._setup_big_dir(tree="tree")
        self._wait_dist_stable(path, 3)
        prank = set(self._dirfrag_auth("/tree/a").values())
        self.assertEqual(len(prank), 1)
        self.fs.rank_fail(rank=prank.pop())
        self.status = self.fs.wait_for_daemons()
        self._wait_dist_stable(path, 3)
        prank = set(self._dirfrag_auth("/tree/a").values())
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 100000)
        self._wait_no_dist_tree(path, timeout=60)
        self.wait_until_true(
            lambda: set(self._dirfrag_auth(path).values()) == prank,
            timeout=150)

    def test_ephemeral_pin_dist_tree_min_entries_importer(self):
        """
        That only the auth of a directory decides from its size whether a
        ceph.dir.pin.fragtree policy distributes it.  The directory
        is shrunk to between half of
        mds_export_ephemeral_fragtree_min_entries and the threshold,
        where it stays distributed, and max_mds is grown: the new rank
        imports dirfrags of a directory it has never seen distributed, and
        has to keep them.  On its own it would find the directory too small,
        and the export pin above the policy would send them back to rank 0.
        Once the directory shrinks below half of the threshold, every
        dirfrag goes back to rank 0.
        """

        path = "/top/tree/a/big"
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        self.status = self.fs.status()
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 1500)
        self.mount_a.run_shell_payload("""
set -ex
mkdir -p top/tree
setfattr -n ceph.dir.pin -v 0 top
""")
        self._setup_big_dir(path="top/tree/a/big", count=2000, tree="top/tree")
        self._wait_dist_stable(path, 2)
        self.mount_a.run_shell_payload("""
set -ex
for ((i = 1000; i < 2000; i++)); do
    rm "top/tree/a/big/f$i"
done
""")
        self._wait_dist_stable(path, 2)

        self.fs.set_max_mds(3)
        self.fs.wait_for_daemons()
        self.status = self.fs.status()
        auth = self._wait_dist_stable(path, 3)
        for i in range(6):
            time.sleep(5)
            self.assertEqual(self._dist_moves(self._dist_map(auth),
                                              self._dist_map(self._dirfrag_auth(path))),
                             [])
        ino = self.mount_a.path_to_ino("top/tree/a/big")
        for rank in set(auth.values()) - {0}:
            inode = self.fs.rank_asok(['dump', 'inode', str(ino)], rank=rank, status=self.status)
            log.info(f"rank {rank}: {inode['states']}")
            self.assertIn('disttreelarge', inode['states'])

        self.mount_a.run_shell_payload("""
set -ex
for ((i = 500; i < 1000; i++)); do
    rm "top/tree/a/big/f$i"
done
""")
        try:
            with safe_while(sleep=5, tries=30) as proceed:
                while proceed():
                    auth = self._dirfrag_auth(path)
                    subtrees = [s for s in self._get_subtrees(status=self.status, rank="all", path=path)
                                if s['dir']['path'] == path]
                    log.info(f"dirfrags on {auth}, {len(subtrees)} subtrees")
                    if set(auth.values()) == {0} and not subtrees:
                        break
        except MaxWhileTries as e:
            raise RuntimeError(f"{path} did not go back to rank 0") from e

    def test_ephemeral_pin_dist_tree_min_entries_odd(self):
        """
        That a distributed directory goes back to rank 0 once it shrinks
        below half of mds_export_ephemeral_fragtree_min_entries,
        rounded up.  With a threshold of 3, the directory is emptied but for
        one file in a dirfrag on another rank: one entry is below the half,
        2, so the export pin above the policy takes that dirfrag back to
        rank 0.  Rounded down, the half would be 1, and the directory would
        stay distributed.
        """

        path = "/top/tree/a/big"
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 3)
        self.mount_a.run_shell_payload("""
set -ex
mkdir -p top/tree
setfattr -n ceph.dir.pin -v 0 top
""")
        self._setup_big_dir(path="top/tree/a/big", tree="top/tree")
        self._wait_dist_stable(path, 3)
        keep = None
        for info in self.fs.get_ranks(status=self.status):
            if info['rank'] == 0:
                continue
            dirs = self.fs.rank_asok(['dump', 'dir', path, '--dentry_dump'],
                                     rank=info['rank'], status=self.status)
            for d in dirs or []:
                if not d.get('is_auth'):
                    continue
                names = [os.path.basename(dn['path']) for dn in d.get('dentries', [])]
                names = [n for n in names if n.startswith('f')]
                if names:
                    keep = names[0]
                    log.info(f"keeping {keep} in {d['dirfrag']} on rank {info['rank']}")
                    break
            if keep:
                break
        self.assertIsNotNone(keep)
        self.mount_a.run_shell_payload(f"""
set -ex
for ((i = 0; i < 1000; i++)); do
    [ "f$i" = "{keep}" ] || rm "top/tree/a/big/f$i"
done
""")
        try:
            with safe_while(sleep=5, tries=30) as proceed:
                while proceed():
                    auth = self._dirfrag_auth(path)
                    subtrees = [s for s in self._get_subtrees(status=self.status, rank="all", path=path)
                                if s['dir']['path'] == path]
                    log.info(f"dirfrags on {auth}, {len(subtrees)} subtrees")
                    if set(auth.values()) == {0} and not subtrees:
                        break
        except MaxWhileTries as e:
            raise RuntimeError(f"{path} did not go back to rank 0") from e

    def test_ephemeral_pin_dist_tree_min_entries_gather(self):
        """
        That a distributed directory that shrinks below half of
        mds_export_ephemeral_fragtree_min_entries goes back to the
        rank of its parent without an export pin above the policy: no
        dirfrag is left on another rank, as a subtree of its own.
        """

        path = "/tree/a/big"
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 1500)
        self._setup_big_dir(tree="tree", count=2000)
        self._wait_dist_stable(path, 3)
        self.mount_a.run_shell_payload("""
set -ex
for ((i = 500; i < 2000; i++)); do
    rm "tree/a/big/f$i"
done
""")
        prank = set(self._dirfrag_auth("/tree/a").values())
        try:
            with safe_while(sleep=5, tries=30) as proceed:
                while proceed():
                    auth = self._dirfrag_auth(path)
                    subtrees = [s for s in self._get_subtrees(status=self.status, rank="all", path=path)
                                if s['dir']['path'] == path]
                    log.info(f"dirfrags on {auth}, parent on {prank}, {len(subtrees)} subtrees")
                    if set(auth.values()) <= prank and not subtrees:
                        break
        except MaxWhileTries as e:
            raise RuntimeError(f"{path} did not go back to the rank of its parent") from e
        # and it stays there
        for i in range(6):
            time.sleep(5)
            auth = self._dirfrag_auth(path)
            log.info(f"dirfrags on {auth}")
            self.assertLessEqual(set(auth.values()), prank)

    def test_ephemeral_pin_dist_tree_gather_ratio(self):
        """
        That mds_export_ephemeral_fragtree_gather_ratio sets the size
        below which a distributed directory goes back to the rank of its
        parent.  With a threshold of 1500 and a ratio of 0.9, the directory
        stays distributed at 1400 entries and goes back at 1300, below 1350.
        With the default ratio of 0.5 it would stay distributed down to 750.
        """

        path = "/tree/a/big"
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 1500)
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_gather_ratio', 0.9)
        self._setup_big_dir(tree="tree", count=2000)
        self._wait_dist_stable(path, 3)
        prank = set(self._dirfrag_auth("/tree/a").values())
        self.mount_a.run_shell_payload("""
set -ex
for ((i = 1400; i < 2000; i++)); do
    rm "tree/a/big/f$i"
done
""")
        # still above the gather size: it stays distributed
        for i in range(6):
            time.sleep(5)
            auth = self._dirfrag_auth(path)
            log.info(f"1400 entries: dirfrags on {auth}, parent on {prank}")
            self.assertFalse(set(auth.values()) <= prank)
        self.mount_a.run_shell_payload("""
set -ex
for ((i = 1300; i < 1400; i++)); do
    rm "tree/a/big/f$i"
done
""")
        try:
            with safe_while(sleep=5, tries=30) as proceed:
                while proceed():
                    auth = self._dirfrag_auth(path)
                    subtrees = [s for s in self._get_subtrees(status=self.status, rank="all", path=path)
                                if s['dir']['path'] == path]
                    log.info(f"1300 entries: dirfrags on {auth}, parent on {prank}, {len(subtrees)} subtrees")
                    if set(auth.values()) <= prank and not subtrees:
                        break
        except MaxWhileTries as e:
            raise RuntimeError(f"{path} did not go back to the rank of its parent") from e

    def test_ephemeral_pin_dist_tree_gather_keeps_moved(self):
        """
        That the ranks do not gather to its auth the fragments of a
        directory too small for its ceph.dir.pin.fragtree policy that were
        moved by other means, like the balancer: only the fragments the
        policy put on a rank are its to take back.
        """

        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 100000)
        self.mount_a.run_shell_payload("""
set -ex
mkdir -p tree/a/big
setfattr -n ceph.dir.pin.fragtree -v 1 tree
for ((i = 0; i < 20; i++)); do
    touch "tree/a/big/pre$i"
done
""")
        # move the directory, not fragmented yet, as the balancer would
        self.wait_until_true(
            lambda: set(self._dirfrag_auth("/tree/a/big").values()) == {0},
            timeout=60)
        self.fs.rank_asok(['export', 'dir', '/tree/a/big', '1'], rank=0,
                          status=self.status)
        self.wait_until_true(
            lambda: set(self._dirfrag_auth("/tree/a/big").values()) == {1},
            timeout=60)
        # it fragments on rank 1
        self._setup_big_dir()
        self.wait_until_true(
            lambda: len(self._dirfrag_auth("/tree/a/big")) > 4, timeout=120)
        # requeue every fragmented directory
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 99999)
        # none goes back to rank 0, not even those the policy maps to
        # rank 1
        for _ in range(8):
            time.sleep(5)
            auth = self._dirfrag_auth("/tree/a/big")
            log.info(f"/tree/a/big: {self._dist_map(auth)}")
            self.assertEqual(set(auth.values()), {1})
        self._wait_no_dist_tree("/tree/a/big", timeout=30)

    def test_ephemeral_pin_dist_tree_gather_reversed(self):
        """
        That a fragment that a rank gathers to the auth of its inode, as
        its directory is too small for its ceph.dir.pin.fragtree policy,
        is gathered again when the export is reversed: the fragment stays
        the policy's until the export to the auth finishes.
        """

        path = "/tree/a/big"
        self._setup_big_dir(tree="tree")
        self._wait_dist_stable(path, 3)
        prank = set(self._dirfrag_auth("/tree/a").values())
        self.assertEqual(len(prank), 1)
        prank = prank.pop()
        others = [r for r in range(3) if r != prank]

        # The auth of the inode holds every import at MExportDir, until a
        # client connects.
        self.fs.rank_asok(['config', 'set', 'mds_inject_migrator_session_race',
                           'true'], rank=prank, status=self.status)
        _config_set_tmp(self, 'mds_export_ephemeral_fragtree_min_entries', 100000)

        def exporting():
            n = 0
            for r in others:
                for st in self.fs.rank_asok(['dump_export_states'], rank=r,
                                            status=self.status):
                    if st['state'] == 'exporting' and st['peer'] == prank:
                        n += 1
            log.info(f"{n} gathers held at the auth, mds.{prank}")
            return n > 0
        self.wait_until_true(exporting, timeout=60)

        # The exporters reverse the held exports when the auth fails.  The
        # daemon that takes the rank over does not hold the imports.
        self.fs.rank_fail(rank=prank)
        self.status = self.fs.wait_for_daemons()
        self.wait_until_true(
            lambda: set(self._dirfrag_auth(path).values()) == {prank},
            timeout=120)
        self._wait_no_dist_tree(path, timeout=60)

    def _check_random_between(self, base, setup):
        """
        Create fragmented directories @base/c$c/big after running @setup,
        which sets ceph.dir.pin.random 0.5 above them, and check that each
        big directory whose parent was randomly pinned but which was not
        itself stays with its parent, on one rank, and is not distributed.
        """
        n = 24
        _config_set_tmp(self, 'mds_bal_split_size', 100)
        _config_set_tmp(self, 'mds_bal_merge_size', 1)
        _config_set_tmp(self, 'mds_bal_fragment_interval', 1)
        self.mount_a.run_shell_payload(f"""
set -ex
mkdir -p {base}
{setup}
for ((c = 0; c < {n}; c++)); do
    mkdir -p {base}/c$c/big
    for ((i = 0; i < 400; i++)); do
        touch "{base}/c$c/big/f$i"
    done
done
""")
        top = "/" + base.split("/")[0]
        def random_pinned():
            subtrees = self._get_subtrees(status=self.status, rank="all", path=top)
            return set(s['dir']['path'] for s in subtrees if s['random_ephemeral_pin'])
        # wait until the random pins have all become subtrees
        prev = None
        with safe_while(sleep=10, tries=12) as proceed:
            while proceed():
                pinned = random_pinned()
                if pinned == prev:
                    break
                prev = pinned
        # the directories whose parent was randomly pinned but which were not
        cases = [c for c in range(n)
                 if f"/{base}/c{c}" in pinned and f"/{base}/c{c}/big" not in pinned]
        log.info(f"randomly pinned: {sorted(pinned)}; checking {cases}")
        self.assertTrue(cases)

        def settled():
            pinned = random_pinned()
            for c in cases:
                big = f"/{base}/c{c}/big"
                self.assertNotIn(big, pinned)
                auth = self._dirfrag_auth(big)
                crank = set(self._dirfrag_auth(f"/{base}/c{c}").values())
                dist = [s for s in self._get_subtrees(status=self.status, rank="all", path=big)
                        if s['dir']['path'] == big and s['distributed_ephemeral_pin']]
                log.info(f"{big}: {len(auth)} dirfrags on {set(auth.values())}, parent on {crank}, {len(dist)} distributed")
                if len(auth) < 2 or len(crank) != 1 or set(auth.values()) != crank or dist:
                    return False
            return True
        # and so for 20s in a row
        ok = 0
        with safe_while(sleep=5, tries=40) as proceed:
            while proceed():
                ok = ok + 1 if settled() else 0
                if ok >= 4:
                    break

    def test_ephemeral_pin_dist_tree_random_between(self):
        """
        That a directory randomly pinned by a ceph.dir.pin.random policy
        between ceph.dir.pin.fragtree and a fragmented directory
        takes precedence: a fragmented directory below it that was not
        randomly pinned itself stays with it, on one rank, and is not
        distributed.
        """

        self._check_random_between("tree/r", """
setfattr -n ceph.dir.pin.fragtree -v 1 tree
setfattr -n ceph.dir.pin.random -v 0.5 tree/r
""")

    def test_ephemeral_pin_dist_tree_random_bal_mask(self):
        """
        That a ceph.dir.bal.mask between a ceph.dir.pin.fragtree policy and
        a randomly pinned directory hides the policy, also when the
        ceph.dir.pin.random policy of that pin is above the tree policy: a
        fragmented directory below the randomly pinned one that was not
        randomly pinned itself stays with it, on one rank, and is not
        distributed.
        """

        self._check_random_between("rp/tree/m", """
setfattr -n ceph.dir.pin.random -v 0.5 rp
setfattr -n ceph.dir.pin.fragtree -v 1 rp/tree
setfattr -n ceph.dir.bal.mask -v 0,1,2 rp/tree/m
""")

    def test_ephemeral_random(self):
        """
        That 100% randomness causes all children to be pinned.
        """
        self._setup_tree(random=1.0)
        self._wait_random_subtrees(100, status=self.status, rank="all")

    def test_ephemeral_random_max(self):
        """
        That the config mds_export_ephemeral_random_max is not exceeded.
        """

        r = 0.5
        count = 1000
        self._setup_tree(count=count, random=r)
        subtrees = self._wait_random_subtrees(int(r*count*.75), status=self.status, rank="all")
        self.config_set('mds', 'mds_export_ephemeral_random_max', 0.01)
        self._setup_tree(path="tree/new", count=count)
        time.sleep(30) # for something not to happen...
        subtrees = self._get_subtrees(status=self.status, rank="all", path="tree/new/")
        self.assertLessEqual(len(subtrees), int(.01*count*1.25))

    def test_ephemeral_random_max_config(self):
        """
        That the config mds_export_ephemeral_random_max config rejects new OOB policies.
        """

        self.config_set('mds', 'mds_export_ephemeral_random_max', 0.01)
        try:
            p = self._setup_tree(count=1, random=0.02, wait=False)
            p.wait()
        except CommandFailedError as e:
            log.info(f"{e}")
            self.assertIn("Invalid", p.stderr.getvalue())
        else:
            raise RuntimeError("mds_export_ephemeral_random_max ignored!")

    def test_ephemeral_random_dist(self):
        """
        That ephemeral distributed pin overrides ephemeral random pin
        """

        self._setup_tree(random=1.0, distributed=True)
        self._wait_distributed_subtrees(3 * 2, status=self.status)

        time.sleep(15)
        subtrees = self._get_subtrees(status=self.status, rank=0)
        for s in subtrees:
            path = s['dir']['path']
            if path.startswith('/tree'):
                self.assertFalse(s['random_ephemeral_pin'])

    def test_ephemeral_random_pin_override_before(self):
        """
        That a conventional export pin overrides the random policy before creating new directories.
        """

        self._setup_tree(count=0, random=1.0)
        self._setup_tree(path="tree/pin", count=10, export=1)
        self._wait_subtrees([("/tree/pin", 1)], status=self.status, rank=1, path="/tree/pin")

    def test_ephemeral_random_pin_override_after(self):
        """
        That a conventional export pin overrides the random policy after creating new directories.
        """

        count = 10
        self._setup_tree(count=0, random=1.0)
        self._setup_tree(path="tree/pin", count=count)
        self._wait_random_subtrees(count+1, status=self.status, rank="all")
        self.mount_a.setfattr("tree/pin", "ceph.dir.pin", "1")
        self._wait_subtrees([("/tree/pin", 1)], status=self.status, rank=1, path="/tree/pin")

    def test_ephemeral_randomness(self):
        """
        That the randomness is reasonable.
        """

        r = random.uniform(0.25, 0.75) # ratios don't work for small r!
        count = 1000
        self._setup_tree(count=count, random=r)
        subtrees = self._wait_random_subtrees(int(r*count*.50), status=self.status, rank="all")
        time.sleep(30) # for max to not be exceeded
        subtrees = self._wait_random_subtrees(int(r*count*.50), status=self.status, rank="all")
        self.assertLessEqual(len(subtrees), int(r*count*1.50))

    def test_ephemeral_random_cache_drop(self):
        """
        That the random ephemeral pin does not prevent empty (nothing in cache) subtree merging.
        """

        count = 100
        self._setup_tree(count=count, random=1.0)
        self._wait_random_subtrees(count, status=self.status, rank="all")
        self.mount_a.umount_wait() # release all caps
        def _drop():
            self.fs.ranks_tell(["cache", "drop"], status=self.status)
        self._wait_subtrees([], status=self.status, action=_drop)

    def test_ephemeral_random_failover(self):
        """
        That the random ephemeral pins stay pinned across MDS failover.
        """

        count = 100
        r = 0.5
        self._setup_tree(count=count, random=r)
        # wait for all random subtrees to be created, not a specific count
        time.sleep(30)
        subtrees = self._wait_random_subtrees(1, status=self.status, rank=1)
        before = [(s['dir']['path'], s['auth_first']) for s in subtrees]
        before.sort();

        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()

        time.sleep(30) # waiting for something to not happen
        subtrees = self._wait_random_subtrees(1, status=self.status, rank=1)
        after = [(s['dir']['path'], s['auth_first']) for s in subtrees]
        after.sort();
        log.info(f"subtrees before: {before}")
        log.info(f"subtrees after: {after}")

        self.assertEqual(before, after)

    def test_ephemeral_pin_grow_mds(self):
        """
        That consistent hashing works to reduce the number of migrations.
        """

        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()

        self._setup_tree(random=1.0)
        subtrees_old = self._wait_random_subtrees(100, status=self.status, rank="all")

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()
        
        # Sleeping for a while to allow the ephemeral pin migrations to complete
        time.sleep(30)
        
        subtrees_new = self._wait_random_subtrees(100, status=self.status, rank="all")
        count = 0
        for old_subtree in subtrees_old:
            for new_subtree in subtrees_new:
                if (old_subtree['dir']['path'] == new_subtree['dir']['path']) and (old_subtree['auth_first'] != new_subtree['auth_first']):
                    count = count + 1
                    break

        log.info("{0} migrations have occured due to the cluster resizing".format(count))
        # ~50% of subtrees from the two rank will migrate to another rank
        self.assertLessEqual((count/len(subtrees_old)), (0.5)*1.25) # with 25% overbudget

    def test_ephemeral_pin_shrink_mds(self):
        """
        That consistent hashing works to reduce the number of migrations.
        """

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()

        self._setup_tree(random=1.0)
        subtrees_old = self._wait_random_subtrees(100, status=self.status, rank="all")

        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        time.sleep(30)

        subtrees_new = self._wait_random_subtrees(100, status=self.status, rank="all")
        count = 0
        for old_subtree in subtrees_old:
            for new_subtree in subtrees_new:
                if (old_subtree['dir']['path'] == new_subtree['dir']['path']) and (old_subtree['auth_first'] != new_subtree['auth_first']):
                    count = count + 1
                    break

        log.info("{0} migrations have occured due to the cluster resizing".format(count))
        # rebalancing from 3 -> 2 may cause half of rank 0/1 to move and all of rank 2
        self.assertLessEqual((count/len(subtrees_old)), (1.0/3.0/2.0 + 1.0/3.0/2.0 + 1.0/3.0)*1.25) # aka .66 with 25% overbudget

class TestDistTreeClients(CephFSTestCase):
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 2

    def _wait_dist_tree_settled(self, path, ino, timeout=150):
        """
        Wait until the dirfrags of @path stay on the same ranks for 10s
        and every rank that has the inode @ino has the dirfragtree of its
        auth.
        """
        def state():
            frags = {}
            trees = {}
            for info in self.fs.get_ranks(status=self.status):
                r = info['rank']
                try:
                    dirs = self.fs.rank_asok(["dump", "dir", path], rank=r,
                                             status=self.status) or []
                    i = self.fs.rank_asok(['dump', 'inode', str(ino)], rank=r,
                                          status=self.status)
                except CommandFailedError:
                    continue
                for d in dirs:
                    if d.get('is_auth'):
                        frags[d['dirfrag']] = r
                if i:
                    trees[r] = (i['is_auth'], sorted(
                        (s['frag'], s['children'])
                        for s in i['dirfragtree']['splits']))
            return frags, trees
        prev = None
        try:
            with safe_while(sleep=10, tries=timeout//10) as proceed:
                while proceed():
                    frags, trees = state()
                    auth = [t for a, t in trees.values() if a]
                    agree = (len(auth) == 1 and
                             all(t == auth[0] for _, t in trees.values()))
                    log.info(f"{path}: {len(frags)} dirfrags on ranks "
                             f"{sorted(set(frags.values()))}, trees agree: {agree}")
                    if agree and frags == prev:
                        return frags
                    prev = frags
        except MaxWhileTries as e:
            raise RuntimeError(f"{path} did not settle") from e

    def test_dist_tree_lookups_not_forwarded(self):
        """
        That the lookups clients send for the files of a directory spread
        over the ranks by ceph.dir.pin.fragtree go to the rank of each
        fragment and are not forwarded, and that its hot dirfrags are not
        replicated for read load: they are spread over the ranks already,
        and replies list no replicas that are not there for read load.
        """

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()
        _config_set_tmp(self, 'mds_export_ephemeral_distributed', True)
        _config_set_tmp(self, 'mds_bal_split_size', 100)
        _config_set_tmp(self, 'mds_bal_merge_size', 1)
        _config_set_tmp(self, 'mds_bal_fragment_interval', 1)
        # replicate any dirfrag that gets read
        _config_set_tmp(self, 'mds_bal_replicate_threshold', 1)
        nfiles = 1000
        self.mount_a.run_shell_payload(f"""
set -ex
mkdir -p tree/a/big
setfattr -n ceph.dir.pin.fragtree -v 1 tree
for ((i = 0; i < {nfiles}; i++)); do
    touch "tree/a/big/f$i"
done
""")
        path = "/tree/a/big"

        def ranks():
            auth = {}
            for info in self.fs.get_ranks(status=self.status):
                for d in self.fs.rank_asok(["dump", "dir", path], rank=info['rank'],
                                           status=self.status) or []:
                    if d.get('is_auth'):
                        auth[d['dirfrag']] = (info['rank'], d.get('is_rep'))
            return auth
        self.wait_until_true(lambda: len(set(r for r, _ in ranks().values())) == 3,
                             timeout=150)
        # Count on a settled directory.  The fragments, with about 125
        # entries each, are above the split size, and the ranks they were
        # placed on go on splitting them; until the auth of the inode has
        # gathered those splits, clients get the old dirfragtree and send
        # the lookups of the new fragments to the auth, which forwards
        # them.  test_dist_tree_replicas_get_split_fragtree covers that
        # case; this one is about the routing once the tree is known.
        _config_set_tmp(self, 'mds_bal_split_size', 100000)
        self._wait_dist_tree_settled(path, self.mount_a.path_to_ino("tree/a/big"))

        def counters():
            out = {}
            for info in self.fs.get_ranks(status=self.status):
                c = self.fs.rank_asok(['perf', 'dump', 'mds'], rank=info['rank'],
                                      status=self.status)['mds']
                out[info['rank']] = (c['request'], c['forward'])
            return out
        before = counters()
        for _ in range(3):
            # a new client each pass, so that the lookups go to the MDS
            self.mount_b.umount_wait()
            self.mount_b.mount_wait()
            self.mount_b.run_shell_payload(f"""
for ((i = 0; i < {nfiles}; i++)); do
    stat "tree/a/big/f$i" > /dev/null
done
""")
        after = counters()
        requests = sum(after[r][0] - before[r][0] for r in after)
        forwards = sum(after[r][1] - before[r][1] for r in after)
        log.info(f"{requests} requests, {forwards} forwarded: {before} -> {after}")
        self.assertGreater(requests, nfiles)
        # Each pass is a new client: it learns the rank of a fragment from
        # the first reply for it, and its first lookup there goes to the
        # auth of the directory and is forwarded once.  Without the routing
        # to the fragment auth about two thirds of the lookups would be.
        if isinstance(self.mount_b, KernelMount):
            # A kernel client without "ceph: fix fragtree rebuilds that
            # drop delegated dirfrags" (fs/ceph, not yet in every kernel
            # the suite runs) drops the leaves of the fragments placed
            # on other ranks when it rebuilds an uneven fragtree, and
            # sends up to half of the lookups to the auth of the
            # directory.  Only check that it routes at all.
            self.assertLess(forwards, 3 * nfiles * 55 // 100)
        else:
            self.assertLess(forwards, requests // 4)
        auth = ranks()
        log.info(f"{path}: {auth}")
        self.assertFalse(any(rep for _, rep in auth.values()))

    def test_dist_tree_replicas_get_split_fragtree(self):
        """
        That when a rank that ceph.dir.pin.fragtree placed fragments on
        splits or merges one of them, every rank with a replica of the
        directory inode gets the new dirfragtree, whether that rank is the
        auth of the inode or not.  A replica that kept the old tree made
        clients send the requests of a fragment to a rank that forwards
        them.

        - Another rank: the auth gathers the change through the
          dirfragtreelock, which then stays in LOCK on this subtree root.
        - The auth, in MIX: only the replicas of the fragmented dirfrag
          get a fragment_notify, and the lock may stay in MIX for good.
        """

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()
        _config_set_tmp(self, 'mds_export_ephemeral_distributed', True)
        _config_set_tmp(self, 'mds_bal_split_size', 100)
        _config_set_tmp(self, 'mds_bal_merge_size', 1)
        _config_set_tmp(self, 'mds_bal_fragment_interval', 1)
        path = "/tree/a/big"
        self.mount_a.run_shell_payload("""
set -ex
mkdir -p tree/a/big
setfattr -n ceph.dir.pin.fragtree -v 1 tree
for ((i = 0; i < 1000; i++)); do
    touch "tree/a/big/f$i"
done
""")
        ino = self.mount_a.path_to_ino("tree/a/big")

        def frag_auth():
            auth = {}
            for info in self.fs.get_ranks(status=self.status):
                for d in self.fs.rank_asok(["dump", "dir", path], rank=info['rank'],
                                           status=self.status) or []:
                    if d.get('is_auth'):
                        auth[d['dirfrag'].partition('.')[2] or '*'] = info['rank']
            return auth
        self.wait_until_true(lambda: len(set(frag_auth().values())) == 3,
                             timeout=150)
        # Stop the balancer from splitting the fragments any further: with
        # about 125 entries each they are above the split size, and once
        # every fragment is split the same way the tree folds the splits
        # into one (e.g. "*" by 6 bits instead of "*" by 3 and each of
        # its children by 3), so a split here and there would hide the one
        # made below.  Keep it from merging them too: a merge of the
        # balancer above a fragment split below would leave that one under
        # a leaf, and "dirfrag merge" of it aborts the MDS.
        _config_set_tmp(self, 'mds_bal_split_size', 100000)
        _config_set_tmp(self, 'mds_bal_merge_size', 0)

        # Wait until every fragment is on its rank.  Three ranks have a
        # fragment well before that, and a fragment picked below while
        # still on the rank of the parent moves away under the split or
        # merge sent to that rank, which then never happens.  With 3 ranks
        # the policy deals out the fragments by their 3-bit ancestor (2 *
        # max_mds rounded up to a power of 2), in turn: ancestor i is on
        # rank (h + i) % 3 for some h.
        def placed_by_tree():
            groups = {}
            for f, r in frag_auth().items():
                groups.setdefault(f[:3], set()).add(r)
            log.info(f"{path}: ranks by 3-bit ancestor: {sorted(groups.items())}")
            want = [format(i, '03b') for i in range(8)]
            if sorted(groups) != want or any(len(s) != 1 for s in groups.values()):
                return False
            h = next(iter(groups['000']))
            return all(groups[g] == {(h + i) % 3} for i, g in enumerate(want))
        self.wait_until_true(placed_by_tree, timeout=150)

        def trees():
            # {rank: (is_auth, sorted splits)} of the ranks that have it
            out = {}
            for info in self.fs.get_ranks(status=self.status):
                try:
                    i = self.fs.rank_asok(['dump', 'inode', str(ino)],
                                          rank=info['rank'], status=self.status)
                except CommandFailedError:
                    continue
                if not i:
                    continue
                splits = sorted((s['frag'], s['children'])
                                for s in i['dirfragtree']['splits'])
                out[info['rank']] = (i['is_auth'], splits)
            return out
        def auth_tree(t):
            return [s for a, s in t.values() if a][0]

        before = trees()
        auth_rank = [r for r, (a, _) in before.items() if a][0]
        placed = frag_auth()
        log.info(f"{path}: auth {auth_rank}, fragments {placed}, trees {before}")
        # wait for the trees to settle before the split, so that the check
        # below sees the split and nothing else
        self.wait_until_true(lambda: all(s == auth_tree(trees())
                                         for _, s in trees().values()),
                             timeout=60)

        def idft_state(rank):
            i = self.fs.rank_asok(['dump', 'inode', str(ino)], rank=rank,
                                  status=self.status)
            # a lock in SYNC that nobody holds dumps nothing
            return i['dirfragtreelock'].get('state', 'sync')

        def frag_arg(fg):
            bits = len(fg) - 1
            value = int(fg[:-1], 2) << (24 - bits) if bits else 0
            return f"{value:x}/{bits}"

        def change(op, fg, rank, done):
            log.info(f"{path}: {op} {fg} on rank {rank}, idft on the auth: "
                     f"{idft_state(auth_rank)}")
            args = [fg] if op == 'merge' else [fg, '1']
            args[0] = frag_arg(fg)
            cmd = ['dirfrag', op, path] + args

            def issued():
                if done(set(frag_auth())):
                    return True
                # The MDS drops a split or merge of fragments that are
                # still fragmenting ("already fragmenting"), e.g. a merge
                # sent while the split before it commits: send it again.
                # A merge only while @fg is still split on the auth, never
                # one of a fragment below a leaf.
                if op == 'split' or fg in dict(auth_tree(trees())):
                    log.info(f"{path}: {op} {fg} on rank {rank} not done, "
                             f"sending it again")
                    try:
                        self.fs.rank_asok(cmd, rank=rank, status=self.status)
                    except CommandFailedError:
                        pass
                return False
            self.fs.rank_asok(cmd, rank=rank, status=self.status)
            self.wait_until_true(issued, timeout=60)

            def replicas_agree():
                t = trees()
                log.info(f"{path}: {op} {fg} on rank {rank}: {t}")
                return (len(t) == 3 and
                        all(s == auth_tree(t) for _, s in t.values()))
            self.wait_until_true(replicas_agree, timeout=60)

        # split a fragment on a rank that is not the auth of the inode, and
        # one on the auth, then merge them back, each on the rank that
        # split it
        placed = frag_auth()
        for rank in (sorted(r for r in set(placed.values()) if r != auth_rank)[0],
                     auth_rank):
            if rank == auth_rank:
                # the gather of the changes above scatters the lock again:
                # make the changes of the auth in MIX
                self.wait_until_true(lambda: idft_state(auth_rank) == 'mix',
                                     timeout=60)
            fg = sorted(f for f, r in placed.items() if r == rank)[0]
            kids = {fg[:-1] + '0*', fg[:-1] + '1*'}
            change('split', fg, rank, lambda frags: kids <= frags)
            change('merge', fg, rank,
                   lambda frags: fg in frags and not kids & frags)

    def test_dist_tree_shared_dir_unlink(self):
        """
        That clients unlinking the files of one directory spread over two
        ranks by ceph.dir.pin.fragtree, while they also look it up,
        do not stall: a scatterlock gather on the directory inode, with the
        replica holding the wrlocks of unlinks that early replied, used to
        wait for the next MDS tick for every few unlinks.
        """

        _config_set_tmp(self, 'mds_bal_split_size', 100)
        _config_set_tmp(self, 'mds_bal_merge_size', 1)
        _config_set_tmp(self, 'mds_bal_fragment_interval', 1)
        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        n = 2000
        self.mount_a.run_shell_payload("mkdir -p tree/a/shared && setfattr -n ceph.dir.pin.fragtree -v 1 tree")
        procs = [m.run_shell_payload(f"""
set -e
for ((i = 0; i < {n}; i++)); do touch "tree/a/shared/{m.client_id}.$i"; done
""", wait=False) for m in (self.mount_a, self.mount_b)]
        for p in procs:
            p.wait()

        def ranks():
            subtrees = self._get_subtrees(status=self.status, rank="all", path="/tree/a/shared")
            return set(s['auth_first'] for s in subtrees
                       if s['dir']['path'] == "/tree/a/shared" and s['distributed_ephemeral_pin'])
        with safe_while(sleep=5, tries=30) as proceed:
            while proceed():
                r = ranks()
                log.info(f"distributed subtrees on ranks {r}")
                if r:
                    break

        start = time.time()
        procs = [m.run_shell_payload(f"""
set -e
( while :; do stat tree/a/shared > /dev/null; ls tree/a > /dev/null; sleep 0.01; done ) &
looker=$!
for ((i = 0; i < {n}; i++)); do rm "tree/a/shared/{m.client_id}.$i"; done
kill $looker
""", wait=False) for m in (self.mount_a, self.mount_b)]
        for p in procs:
            p.wait()
        elapsed = time.time() - start
        log.info(f"{2 * n} unlinks took {elapsed:.1f}s")
        self.assertLess(elapsed, 300)
        self.mount_a.run_shell_payload("rmdir tree/a/shared")


class TestDumpExportStates(CephFSTestCase):
    MDSS_REQUIRED = 2
    CLIENTS_REQUIRED = 1

    EXPORT_STATES = ['locking', 'discovering', 'freezing', 'prepping', 'warning', 'exporting']

    def setUp(self):
        super().setUp()

        self.fs.set_max_mds(self.MDSS_REQUIRED)
        self.status = self.fs.wait_for_daemons()

        self.mount_a.run_shell_payload('mkdir -p test/export')

    def tearDown(self):
        super().tearDown()

    def _wait_for_export_target(self, source, target, sleep=2, timeout=10):
        try:
            with safe_while(sleep=sleep, tries=timeout//sleep) as proceed:
                while proceed():
                    info = self.fs.getinfo().get_rank(self.fs.id, source)
                    log.info(f'waiting for rank {target} to be added to the export target')
                    if target in info['export_targets']:
                        return
        except MaxWhileTries as e:
            raise RuntimeError(f'rank {target} has not been added to export target after {timeout}s') from e

    def _dump_export_state(self, rank):
        states = self.fs.rank_asok(['dump_export_states'], rank=rank, status=self.status)
        self.assertTrue(type(states) is list)
        self.assertEqual(len(states), 1)
        return states[0]

    def _test_base(self, path, source, target, state_index, kill):
        self.fs.rank_asok(['config', 'set', 'mds_kill_import_at', str(kill)], rank=target, status=self.status)

        self.fs.rank_asok(['export', 'dir', path, str(target)], rank=source, status=self.status)
        self._wait_for_export_target(source, target)

        target_rank = self.fs.get_rank(rank=target, status=self.status)
        self.delete_mds_coredump(target_rank['name'])

        state = self._dump_export_state(source)

        self.assertTrue(type(state['tid']) is int)
        self.assertEqual(state['path'], path)
        self.assertEqual(state['state'], self.EXPORT_STATES[state_index])
        self.assertEqual(state['peer'], target)

        return state

    def _test_state_history(self, state):
        history = state['state_history']
        self.assertTrue(type(history) is dict)
        size = 0
        for name in self.EXPORT_STATES:
            self.assertTrue(type(history[name]) is dict)
            size += 1
            if name == state['state']:
                break
        self.assertEqual(len(history), size)

    def _test_freeze_tree(self, state, waiters):
        self.assertTrue(type(state['freeze_tree_time']) is float)
        self.assertEqual(state['unfreeze_tree_waiters'], waiters)

    def test_discovering(self):
        state = self._test_base('/test', 0, 1, 1, 1)

        self._test_state_history(state)
        self._test_freeze_tree(state, 0)

        self.assertEqual(state['last_cum_auth_pins'], 0)
        self.assertEqual(state['num_remote_waiters'], 0)

    def test_prepping(self):
        client_id = self.mount_a.get_global_id()

        state = self._test_base('/test', 0, 1, 3, 3)

        self._test_state_history(state)
        self._test_freeze_tree(state, 0)

        self.assertEqual(state['flushed_clients'], [client_id])
        self.assertTrue(type(state['warning_ack_waiting']) is list)

    def test_exporting(self):
        state = self._test_base('/test', 0, 1, 5, 5)

        self._test_state_history(state)
        self._test_freeze_tree(state, 0)

        self.assertTrue(type(state['notify_ack_waiting']) is list)

class TestKillExports(CephFSTestCase):
    MDSS_REQUIRED = 2
    CLIENTS_REQUIRED = 1

    def setUp(self):
        CephFSTestCase.setUp(self)

        self.fs.set_max_mds(self.MDSS_REQUIRED)
        self.status = self.fs.wait_for_daemons()

        self.mount_a.run_shell_payload('mkdir -p test/export')

    def tearDown(self):
        super().tearDown()

    def _kill_export_as(self, rank, kill):
        self.fs.rank_asok(['config', 'set', 'mds_kill_export_at', str(kill)], rank=rank, status=self.status)

    def _export_dir(self, path, source, target):
        self.fs.rank_asok(['export', 'dir', path, str(target)], rank=source, status=self.status)

    def _wait_failover(self):
        self.wait_until_true(lambda: self.fs.status().hadfailover(self.status), timeout=self.fs.beacon_timeout)

    def _clear_coredump(self, rank):
        crash_rank = self.fs.get_rank(rank=rank, status=self.status)
        self.delete_mds_coredump(crash_rank['name'])

    def _run_kill_export(self, kill_at, exporter_rank=0, importer_rank=1, restart=True):
        self._kill_export_as(exporter_rank, kill_at)
        self._export_dir("/test", exporter_rank, importer_rank)
        self._wait_failover()
        self._clear_coredump(exporter_rank)

        if restart:
            self.fs.rank_restart(rank=exporter_rank, status=self.status)
        self.status = self.fs.wait_for_daemons()

    def test_session_cleanup(self):
        """
        Test importer's session cleanup after an export subtree task is interrupted.
        Set 'mds_kill_export_at' to 9 or 10 so that the importer will wait for the exporter
        to restart while the state is 'acking'.

        See https://tracker.ceph.com/issues/61459
        """

        kill_export_at = [9, 10]

        exporter_rank = 0
        importer_rank = 1

        for kill in kill_export_at:
            log.info(f"kill_export_at: {kill}")
            self._run_kill_export(kill, exporter_rank, importer_rank)

            if len(self._session_list(importer_rank, self.status)) > 0:
                client_id = self.mount_a.get_global_id()
                self.fs.rank_asok(['session', 'evict', "%s" % client_id], rank=importer_rank, status=self.status)

                # timeout if buggy
                self.wait_until_evicted(client_id, importer_rank)

            # for multiple tests
            self.mount_a.remount()

    def _client_holds_cap(self, rank, ino, client_id):
        inode = self.fs.rank_asok(['dump', 'inode', str(ino)], rank=rank, status=self.status)
        return any(c['client_id'] == client_id for c in inode.get('client_caps', []))

    def _client_addr(self, rank, client_id):
        session = self._session_by_id(self._session_list(rank, self.status))[client_id]
        addr = session['entity']['addr']
        return f"{addr['addr']}/{addr['nonce']}"

    def test_client_eviction(self):
        """
        Test that the importer does not evict a client whose session it force
        opened for an import that was later reversed.

        With 'mds_kill_export_at' set to 9 or 10, the exporter dies after the
        importer has force opened the client sessions (IMPORT_ACKING) but
        before the client is told about them. The client never renews those
        sessions, so unless the importer closes them in import_reverse() it
        evicts (and blocklists) the client after 'session_autoclose' seconds.

        Note that the client may legitimately open its own session with the
        importer (e.g. a read-only request routed to a replica), so the absence
        of a session on the importer is not what is checked here.
        """

        # modify the timeout so that we don't have to wait too long
        timeout = 30
        autoclose = timeout + 5
        self.fs.set_session_timeout(timeout)
        self.fs.set_session_autoclose(autoclose)

        kill_export_at = [9, 10]

        exporter_rank = 0
        importer_rank = 1

        client_id = self.mount_a.get_global_id()

        for kill in kill_export_at:
            log.info(f"kill_export_at: {kill}")

            # the client must hold caps in the exported subtree so that the
            # importer force opens a session for it
            path = f"test/export/file_{kill}"
            self.mount_a.write_n_mb(path, 1)
            ino = self.mount_a.path_to_ino(path)
            self.assertTrue(self._client_holds_cap(exporter_rank, ino, client_id))

            client_addr = self._client_addr(exporter_rank, client_id)

            self._run_kill_export(kill, exporter_rank, importer_rank)

            # give the importer enough time to close the forced opened session
            time.sleep(autoclose + 10)

            self.assertNotIn(client_addr, self.get_ceph_cmd_stdout("osd", "blocklist", "ls"))

            # a session the client has with the importer must be one that it
            # renews, not a leftover forced opened session
            ls = self.fs.rank_asok(['session', 'ls'], rank=importer_rank, status=self.status)
            session = self._session_by_id(ls).get(client_id)
            if session is not None:
                self.assertEqual(session['state'], 'open')

            # failed if buggy
            self.assertIn(f"file_{kill}", self.mount_a.ls("test/export"))

class TestExportToStoppingRank(CephFSTestCase):
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 1

    def setUp(self):
        super().setUp()

        self.fs.set_max_mds(self.MDSS_REQUIRED)
        self.fs.set_var('balance_automate', False)
        self.status = self.fs.wait_for_daemons()
        self.mount_a.run_shell_payload('mkdir -p a/b && touch a/b/f')

    def _export_dir(self, path, source, target):
        self.fs.rank_asok(['export', 'dir', path, str(target)], rank=source, status=self.status)

    def _traverse_discover(self, rank):
        return self.perf_dump(rank=rank, status=self.status)['mds']['traverse_discover']

    def _export_states(self, rank):
        return self.fs.rank_asok(['dump_export_states'], rank=rank, status=self.status)

    def test_importer_stops_while_discovering(self):
        """
        That an importer which goes up:stopping while its import is waiting
        on a path discover from a third rank does not leak the import state
        and stops cleanly.

        Layout: rank 0 is auth for /a/b's dirfrag but the inode of 'b' lives
        in /a's dirfrag, which rank 1 is auth for. Rank 2 has nothing below
        the root cached, so when rank 0 exports /a/b to rank 2, rank 2 has
        to discover 'b' from rank 1. Rank 1 is paused to hold the importer
        in IMPORT_DISCOVERING, rank 2 is then stopped (max_mds 3 -> 2) and
        rank 1 is resumed. The discover reply retries handle_export_discover
        on a now non-active rank (in up:stopping).
        """

        # rank 1 auth for /a (and therefore the inode of 'b'), rank 0 auth
        # for /a/b's dirfrag.
        self._export_dir('/a', 0, 1)
        self._wait_subtrees([('/a', 1)], status=self.status, rank='all', path='/a')
        self._export_dir('/a/b', 1, 0)
        self._wait_subtrees([('/a', 1), ('/a/b', 0)], status=self.status, rank='all', path='/a')

        rank1 = self.fs.get_rank(rank=1, status=self.status)
        rank2 = self.fs.get_rank(rank=2, status=self.status)
        discovers = self._traverse_discover(2)

        # pause rank 1 so that discovers sent to it are not replied back
        self.fs.rank_freeze(True, rank=1)
        self.fs.mds_signal(rank1['name'], signal.SIGSTOP)
        try:
            self._export_dir('/a/b', 0, 2)

            # the importer must be waiting on a discover
            self.wait_until_true(lambda: self._traverse_discover(2) > discovers, timeout=30)
            # and hence has not acked the exporter's discover
            time.sleep(5)
            states = self._export_states(0)
            self.assertEqual(len(states), 1, f'unexpected export states: {states}')
            self.assertEqual(states[0]['path'], '/a/b')
            self.assertEqual(states[0]['peer'], 2)
            self.assertEqual(states[0]['state'], 'discovering')

            # stop the importer while its discover is outstanding
            self.fs.set_max_mds(2)
            # rank 1 must still be frozen at this point
            info = self.fs.get_rank(rank=1)
            self.assertEqual(info['gid'], rank1['gid'], 'rank 1 was replaced while paused')
            self.assertTrue(info['flags'] & 1, 'rank 1 is not frozen')
            self.fs.wait_for_state('up:stopping', rank=2, timeout=60)
        finally:
            self.fs.mds_signal(rank1['name'], signal.SIGCONT)
            self.wait_until_true(lambda: 'laggy_since' not in self.fs.get_rank(rank=1),
                                 timeout=self.fs.beacon_timeout)
            self.fs.rank_freeze(False, rank=1)

        # rank 2 must finish stopping -- no crashes, not stuck in up:stopping
        def rank2_stopped():
            status = self.fs.status()
            mdsmap = self.fs.get_mds_map(status=status)
            self.assertNotIn(2, mdsmap['failed'], f"mds.{rank2['name']} crashed while stopping")
            if 2 not in mdsmap['in']:
                return True
            info = self.fs.get_rank(rank=2, status=status)
            self.assertEqual(info['gid'], rank2['gid'], f"mds.{rank2['name']} crashed while stopping")
            self.assertTrue(self.fs.mds_is_running(rank2['name']),
                            f"mds.{rank2['name']} crashed while stopping")
            return False
        self.wait_until_true(rank2_stopped, timeout=180)

        # the cancelled export is gone and the stopped daemon is a standby again
        self.wait_until_true(lambda: len(self._export_states(0)) == 0, timeout=30)
        self.wait_until_true(lambda: rank2['name'] in self.mds_cluster.get_standby_daemons(),
                             timeout=60)
        self.status = self.fs.wait_for_daemons()


class TestBalMask(CephFSTestCase):
    MDSS_REQUIRED = 3

    def setUp(self):
        CephFSTestCase.setUp(self)

        self.fs.set_max_mds(self.MDSS_REQUIRED)
        self.status = self.fs.wait_for_daemons()
        if self.fs.get_var("max_mds") < 3:
            self.skipTest("Require three MDSes")
        self.fs.set_balance_automate(True)
        # An empty directory is not moved to the ranks of its mask (the
        # importer would send it back), so give 1/a an entry.
        self.mount_a.run_shell_payload("mkdir -p 1/a && touch 1/a/file")

    def tearDown(self):
        super().tearDown()

    def _assert_mask_rejected(self, path, value):
        """
        That the MDS refuses the value.
        """
        with self.assertRaises(CommandFailedError, msg=f"mask '{value}' on '{path}'"):
            self.mount_a.setfattr(path, "ceph.dir.bal.mask", value)

    def test_set_to_only_invalid_value_for_subdir(self):
        """
        That passing invalid values leads to a command failure.
        """
        MAX_MDS = 256
        invalid_values = list(map(str, [-2, MAX_MDS, MAX_MDS+1]))
        # does not fit an int, is not a number, has an empty entry
        invalid_values += ["99999999999", "1abc", "0x3", "1,,2", "1,"]
        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1")
        for value in invalid_values:
            self._assert_mask_rejected("1", value)
        # and the mask is still the one that was accepted
        self.assertEqual(self.mount_a.getfattr("1", "ceph.dir.bal.mask"), "1")

    def test_set_to_mix_invalid_value_for_subdir(self):
        """
        That combining valid and invalid values results in a command failure.
        """
        MAX_MDS = 256
        valid_values = list(map(str, [0, 1]))
        invalid_values = list(map(str, [-2, MAX_MDS, MAX_MDS+1]))
        for valid in valid_values:
            for invalid in invalid_values:
                self._assert_mask_rejected("1", f'{valid},{invalid}')
                self._assert_mask_rejected("1", f'{invalid},{valid}')

    def test_set_on_regular_file(self):
        """
        That only a directory can have a mask.
        """
        self._assert_mask_rejected("1/a/file", "1")

    def test_read_back(self):
        """
        That a client reads back the mask it has set.

        A kernel client has to ask the MDS for it (getvxattr), the userspace
        client finds it in the xattrs of the inode as well.
        """
        self.assertIsNone(self.mount_a.getfattr("1", "ceph.dir.bal.mask"))
        for value in ["0,1,2", "1,2", "2"]:
            self.mount_a.setfattr("1", "ceph.dir.bal.mask", value)
            # no waiting here: the reply to the set is all it takes
            self.assertEqual(self.mount_a.getfattr("1", "ceph.dir.bal.mask"), value)
        # only the directory that carries the mask shows one
        self.assertIsNone(self.mount_a.getfattr("1/a", "ceph.dir.bal.mask"))
        self.assertIsNone(self.mount_a.getfattr("1/a/file", "ceph.dir.bal.mask"))
        # and it is the same once the directory has moved to rank 2
        self._wait_subtrees([('/1', 2)], status=self.status)
        self.assertEqual(self.mount_a.getfattr("1", "ceph.dir.bal.mask"), "2")
        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "-1")
        self.assertIsNone(self.mount_a.getfattr("1", "ceph.dir.bal.mask"))

    def test_distribute_directory_to_multiple_ranks(self):
        """
        That bal.mask distributes a directory to multiple ranks.
        """
        dirs = 10
        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1,2")
        for i in range(dirs):
            self.mount_a.run_shell_payload(f"mkdir -p 1/{i}")

        rounds = iter(range(1000))

        def spread():
            # The balancer acts on recent load, and an export waits for the
            # MDSMap that makes the importer an export target: keep the
            # directories busy and look again instead of looking once.
            # Each round creates new files: rewriting the files of an earlier
            # round truncates them, and a truncate the OSDs never finish
            # keeps the inodes auth pinned, so their directory never freezes
            # for an export.
            r = next(rounds)
            for i in range(dirs):
                self.mount_a.create_n_files(f"1/{i}/file{r}", 100, sync=True)
            subtrees = self._get_subtrees(status=self.status, rank='all', path="/1")
            hit_ranks = set(s['auth_first'] for s in subtrees)
            log.info(f"subtrees below /1 are on ranks {hit_ranks}")
            return hit_ranks == set([1, 2])

        self.wait_until_true(spread, timeout=120)

    def test_set_to_single_valid_value_for_subdir(self):
        """
        That vaild value is passed.
        """
        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1")
        self._wait_subtrees([('/1', 1)], status=self.status)

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "2")
        self._wait_subtrees([('/1', 2)], status=self.status)

    def test_set_to_multiple_valid_values_for_subdir(self):
        """
        That multiple vaild values are passed.
        The root of the subtree is moved to the lowest rank
        among multiple rank values.
        """
        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "0,1")
        self._wait_subtrees([('/1', 0)], status=self.status)

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1,2")
        self._wait_subtrees([('/1', 1)], status=self.status)

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "0,2")
        self._wait_subtrees([('/1', 0)], status=self.status)

    def test_set_to_invalid_value_for_root(self):
        """
        That the root directory must always include rank 0.
        Otherwise, it will result in a command failure.
        """

        for value in ["1", "2", "1,2"]:
            self._assert_mask_rejected(".", value)

    def test_set_to_valid_value_for_root(self):
        """
        That the root directory must always include rank 0.
        """

        self.mount_a.setfattr(".", "ceph.dir.bal.mask", "0")
        self._wait_subtrees([('', 0)], status=self.status, path='')

        self.mount_a.setfattr(".", "ceph.dir.bal.mask", "0,1")
        self._wait_subtrees([('', 0)], status=self.status, path='')

        self.mount_a.setfattr(".", "ceph.dir.bal.mask", "0,2")
        self._wait_subtrees([('', 0)], status=self.status, path='')

        self.mount_a.setfattr(".", "ceph.dir.bal.mask", "0,1,2")
        self._wait_subtrees([('', 0)], status=self.status, path='')


    def test_override_ceph_fs_set_bal_rank_mask(self):
        """
        That ceph.dir.bal.mask overrides mdsmap's bal_rank_mask.
        The bal_rank_mask is originally set to 0x1, which confines all workloads to rank 0.
        By overriding it with ceph.dir.bal.mask at 0,1, you can now examine sub-trees like /1 on rank 1.
        """
        bal_rank_mask = '0x1'
        self.fs.set_bal_rank_mask(bal_rank_mask)
        self.assertEqual(bal_rank_mask, self.fs.get_var('bal_rank_mask'))
        self._wait_subtrees([('', 0)], status=self.status, path='')

        self.mount_a.setfattr(".", "ceph.dir.bal.mask", "0,1")
        self._wait_subtrees([('', 0)], status=self.status, path='')

        found = False
        for i in range(10):
            # New files each time: see test_distribute_directory_to_multiple_ranks.
            self.mount_a.create_n_files(f"1/file{i}", 100, sync=True)
            self.mount_a.create_n_files(f"file{i}", 100, sync=True)

            try:
                self._wait_subtrees([('/1', 1)], status=self.status, timeout=10)
                found = True
                break
            except RuntimeError:
                # not there yet, add load and look again
                pass

        self.assertEqual(found, True)

    def test_rank_mask_override_pin(self):
        """
        That ceph.dir.bal.mask overrides ceph.dir.pin.
        """
        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)

        self.mount_a.setfattr("1/a", "ceph.dir.bal.mask", "2")
        self._wait_subtrees([('/1', 1), ('/1/a', 2)], status=self.status, rank=2)

    def test_pin_override_rank_mask_simple(self):
        """
        That ceph.dir.pin overrides ceph.dir.bal.mask.
        """
        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)

        self.mount_a.setfattr("1/a", "ceph.dir.pin", "2")
        self._wait_subtrees([('/1', 1),('/1/a', 2)], status=self.status, rank=2)

    def test_pin_override_rank_mask_mix(self):
        """
        That ceph.dir.pin overrides ceph.dir.bal.mask in the same directory.
        ceph.dir.pin has higher priority.
        """
        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)

        self.mount_a.setfattr("1", "ceph.dir.pin", "2")
        self._wait_subtrees([('/1', 2)], status=self.status, rank=2)

        self.mount_a.setfattr("1", "ceph.dir.pin", "-1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "2")
        self._wait_subtrees([('/1', 2)], status=self.status, rank=2)

        self.mount_a.setfattr("1", "ceph.dir.pin", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)

        self.mount_a.setfattr("1", "ceph.dir.pin", "-1")
        self._wait_subtrees([('/1', 2)], status=self.status, rank=2)

    def test_ephemeral_pin_overried_rank_mask(self):
        """
        That ephemeral pin overrides ceph.dir.bal.mask
        """
        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "2")
        self._wait_subtrees([('/1', 2)], status=self.status, rank=2)
        self.mount_a.create_n_files("1/file", 100, sync=True)
        time.sleep(10)

        self.config_set('mds', 'mds_export_ephemeral_distributed', True)
        self.mount_a.setfattr("1", "ceph.dir.pin.distributed", "1")
        # New files, not the ones above again: rewriting them truncates
        # them, and a truncate the OSDs never finish keeps the inodes auth
        # pinned, so /1 never freezes to split for the distributed pin.
        self.mount_a.create_n_files("1/file2", 100, sync=True)
        subtrees = self._wait_distributed_subtrees(3 * 2, status=self.status, rank="all")
        for s in subtrees:
            path = s['dir']['path']
            if path == '/1':
                self.assertTrue(s['distributed_ephemeral_pin'])
                self.assertEqual(s['bal_rank_mask'], "2")

    def test_ephemeral_random_overried_rank_mask(self):
        """
        that ephemeral random overrides ceph.dir.bal.mask.
        """
        self.config_set('mds', 'mds_export_ephemeral_random', True)
        self.config_set('mds', 'mds_export_ephemeral_random_max', 1.0)
        count = 10

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "2")
        # New files each time: see test_distribute_directory_to_multiple_ranks.
        for i in range(count):
            self.mount_a.create_n_files(f"1/file{i}", 10, sync=True)
        self._wait_subtrees([('/1', 2)], status=self.status, rank=2)

        self.mount_a.setfattr("1", "ceph.dir.pin.random", "1.0")
        # timing issue
        # Sometimes, there might be a delay in the synchronization of export_ephemeral_random_pin.
        time.sleep(10)
        for i in range(count):
            self.mount_a.run_shell_payload(f"mkdir -p 1/{i}")
            self.mount_a.create_n_files(f"1/{i}/file", 10, sync=True)

        self._wait_random_subtrees(count, status=self.status, rank="all")

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1")
        for i in range(count):
            self.mount_a.create_n_files(f"1/newfile{i}", 10, sync=True)

        self._wait_random_subtrees(count, status=self.status, rank="all")

    def test_unset_rank_mask(self):
        """
        That ceph.dir.bal.mask is unset with -1.
        """

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "2")
        value = self.mount_a.getfattr("1", "ceph.dir.bal.mask")
        self.assertEqual(value, "2")
        self._wait_subtrees([('/1', 2)], status=self.status)

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "-1")
        value = self.mount_a.getfattr("1", "ceph.dir.bal.mask")
        self.assertEqual(value, None)

    def test_unset_rank_mask_under_nested_root(self):
        """
        That ceph.dir.bal.mask is unset under root directory.
        """

        self.mount_a.setfattr(".", "ceph.dir.bal.mask", "0")
        self._wait_subtrees([('', 0)], status=self.status, path='')

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "2")
        value = self.mount_a.getfattr("1", "ceph.dir.bal.mask")
        self.assertEqual(value, "2")
        self._wait_subtrees([('/1', 2)], status=self.status)

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "-1")
        value = self.mount_a.getfattr("1", "ceph.dir.bal.mask")
        self.assertEqual(value, None)

        """
        After the ceph.dir.bal.mask value of /1 is unset,
        the /1 subtree is merged with the / root .

        """
        self.mount_a.setfattr(".", "ceph.dir.bal.mask", "0")
        self._wait_subtrees([('', 0)], status=self.status, path='')

    def test_unset_rank_mask_under_nested_parent(self):
        """
        That ceph.dir.bal.mask is unset under nested directory.
        """

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)
        self.mount_a.setfattr("1/a", "ceph.dir.bal.mask", "2")
        self._wait_subtrees([('/1', 1), ('/1/a', 2)], status=self.status, rank=2)

        self.mount_a.setfattr("1/a", "ceph.dir.bal.mask", "-1")
        self._wait_subtrees([('/1', 1)], status=self.status, rank=1)

    def test_mds_failover(self):
        """
        That MDS failover does not affect the ceph.dir.bal.mask.
        """

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "2")
        self._wait_xattrs(self.mount_a, "1", "ceph.dir.bal.mask", "2")
        self._wait_subtrees([('/1', 2)], status=self.status)

        for i in range(5):
            self.fs.rank_fail(rank=2)
            self.status = self.fs.wait_for_daemons()

            value = self.mount_a.getfattr("1", "ceph.dir.bal.mask")
            self.assertEqual(value, "2")
            self._wait_subtrees([('/1', 2)], status=self.status)

    def test_mds_shrink(self):
        """
        That ceph.dir.bal.mask is sustained during reducing MDS.
        """

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1")
        self._wait_xattrs(self.mount_a, "1", "ceph.dir.bal.mask", "1")
        self._wait_subtrees([('/1', 1)], status=self.status)

        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        self._wait_subtrees([('/1', 1)], status=self.status)

    def test_mds_shrink_and_grow(self):
        """
        That ceph.dir.bal.mask is sustained during reducing and growing MDS.
        """

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "2")
        self._wait_xattrs(self.mount_a, "1", "ceph.dir.bal.mask", "2")
        self._wait_subtrees([('/1', 2)], status=self.status)

        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        self._wait_subtrees([('/1', 0)], status=self.status)

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()
        self._wait_subtrees([('/1', 2)], status=self.status)

    def test_mds_grow(self):
        """
        That ceph.dir.bal.mask is sustained during growing MDS.
        """

        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()

        self.mount_a.setfattr("1", "ceph.dir.bal.mask", "1")
        self._wait_xattrs(self.mount_a, "1", "ceph.dir.bal.mask", "1")
        self._wait_subtrees([('/1', 1)], status=self.status, timeout=600)

        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()
        self._wait_subtrees([('/1', 1)], status=self.status, timeout=600)


class TestReadReplication(CephFSTestCase):
    """
    Read replication of a hot dirfrag: its replicas keep knowing that they
    are replicated for read load when it splits, and they answer the reads
    clients send them instead of forwarding them to the auth.
    """

    MDSS_REQUIRED = 2
    CLIENTS_REQUIRED = 1
    NFILES = 300

    def setUp(self):
        CephFSTestCase.setUp(self)
        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        # replicate a dirfrag at its first reads, and do not split it for
        # read load: the test splits it itself
        _config_set_tmp(self, 'mds_bal_replicate_threshold', 1)
        _config_set_tmp(self, 'mds_bal_split_rd', 1000000000)
        _config_set_tmp(self, 'mds_bal_split_size', 100000)
        self.mount_a.run_shell_payload(f"""
set -ex
mkdir hot
setfattr -n ceph.dir.pin -v 0 hot
for ((i = 0; i < {self.NFILES}; i++)); do
    touch hot/f$i
done
""")
        self._wait_subtrees([('/hot', 0)], status=self.status, rank=0)

    def _dirfrags(self, rank):
        dirs = self.fs.rank_asok(['dump', 'dir', '/hot'], rank=rank, status=self.status)
        return [d for d in dirs or [] if 'is_auth' in d]

    def _read_all(self, passes=1, prefix="f"):
        """Stat every file from a new client each pass, so that the
        lookups go to the MDS."""
        for _ in range(passes):
            self.mount_a.umount_wait()
            self.mount_a.mount_wait()
            self.mount_a.run_shell_payload(f"""
for ((i = 0; i < {self.NFILES}; i++)); do
    stat hot/{prefix}$i > /dev/null
done
""")

    def _rank1_counters(self):
        c = self.fs.rank_asok(['perf', 'dump', 'mds'], rank=1, status=self.status)['mds']
        return {k: c[k] for k in ('request', 'forward', 'traverse_discover')}

    @staticmethod
    def _delta(a, b):
        return {k: b[k] - a[k] for k in a}

    def _wait_replicated(self):
        """Read /hot until rank 0 replicated it for read load and rank 1
        knows its replica is one."""
        try:
            with safe_while(sleep=1, tries=20) as proceed:
                while proceed():
                    self._read_all()
                    auth = self._dirfrags(0)
                    rep = self._dirfrags(1)
                    log.info(f"rank 0: {[(d['dirfrag'], d['is_auth'], d['is_rep']) for d in auth]}, "
                             f"rank 1: {[(d['dirfrag'], d['is_auth'], d['is_rep']) for d in rep]}")
                    if (auth and all(d['is_auth'] and d['is_rep'] for d in auth) and
                            rep and all(not d['is_auth'] and d['is_rep'] for d in rep)):
                        return
        except MaxWhileTries as e:
            raise RuntimeError("/hot was not read-replicated to rank 1") from e

    def test_read_replication_survives_split(self):
        """
        That the dirfrags a read-replicated dirfrag splits into are
        replicated too, on the auth and on the replica.
        """

        self._wait_replicated()
        self.fs.rank_asok(['dirfrag', 'split', '/hot', '0/0', '2'], rank=0, status=self.status)
        try:
            with safe_while(sleep=2, tries=30) as proceed:
                while proceed():
                    auth = self._dirfrags(0)
                    rep = self._dirfrags(1)
                    log.info(f"rank 0: {[(d['dirfrag'], d['is_rep']) for d in auth]}, "
                             f"rank 1: {[(d['dirfrag'], d['is_rep']) for d in rep]}")
                    if len(auth) == 4 and len(rep) == 4:
                        break
        except MaxWhileTries as e:
            raise RuntimeError("/hot did not split on both ranks") from e
        self.assertTrue(all(d['is_rep'] for d in auth))
        self.assertTrue(all(d['is_rep'] for d in rep))

    def test_read_replication_survives_merge(self):
        """
        That merging the dirfrags of a read-replicated directory keeps the
        merged dirfrag replicated, on the auth and on the replica.
        """

        self._wait_replicated()
        self.fs.rank_asok(['dirfrag', 'split', '/hot', '0/0', '2'], rank=0, status=self.status)
        self.wait_until_true(lambda: len(self._dirfrags(0)) == 4 and len(self._dirfrags(1)) == 4,
                             timeout=60)
        try:
            with safe_while(sleep=2, tries=30) as proceed:
                while proceed():
                    # The auth refuses the merge while it is still
                    # committing the split, which takes until the next
                    # journal flush: ask again until it merges.
                    if len(self._dirfrags(0)) > 1:
                        self.fs.rank_asok(['dirfrag', 'merge', '/hot', '0/0'], rank=0,
                                          status=self.status)
                        time.sleep(1)
                    auth = self._dirfrags(0)
                    rep = self._dirfrags(1)
                    log.info(f"rank 0: {[(d['dirfrag'], d['is_rep']) for d in auth]}, "
                             f"rank 1: {[(d['dirfrag'], d['is_rep']) for d in rep]}")
                    if len(auth) == 1 and len(rep) == 1:
                        break
        except MaxWhileTries as e:
            raise RuntimeError("/hot did not merge on both ranks") from e
        self.assertTrue(auth[0]['is_rep'])
        self.assertTrue(rep[0]['is_rep'])

    def test_replica_answers_enoent(self):
        """
        That a replica of a read-replicated dirfrag answers the lookups of
        names that do not exist itself, with ENOENT, from the null dentries
        it discovers, rather than forwarding them.
        """

        _config_set_tmp(self, 'mds_bal_replica_discover_reads', 1)
        self._wait_replicated()
        missing = f"""
for ((i = 0; i < {self.NFILES}; i++)); do
    stat hot/missing$i > /dev/null 2>&1 && exit 1
done
exit 0
"""
        # the first pass discovers the null dentries on the replica
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        self.mount_a.run_shell_payload(missing)
        before = self._rank1_counters()
        for _ in range(2):
            self.mount_a.umount_wait()
            self.mount_a.mount_wait()
            self.mount_a.run_shell_payload(missing)
        d = self._delta(before, self._rank1_counters())
        log.info(f"rank 1: {d}")
        self.assertGreater(d['request'], self.NFILES // 2)
        self.assertLess(d['forward'], d['request'] // 10)

    def test_replica_answers_reads(self):
        """
        That a replica of a read-replicated dirfrag answers the lookups
        clients send it, fetching the dentries it does not hold from the
        auth, rather than forwarding them.
        """

        # discover at the first read, so that every lookup rank 1 gets is
        # answered there
        _config_set_tmp(self, 'mds_bal_replica_discover_reads', 1)
        # rank 1 gets no client requests for /hot until it is replicated,
        # and may discover its dentries as soon as it is
        before = self.fs.rank_asok(['perf', 'dump', 'mds'], rank=1, status=self.status)['mds']
        self._wait_replicated()
        self._read_all(passes=3)
        after = self.fs.rank_asok(['perf', 'dump', 'mds'], rank=1, status=self.status)['mds']
        requests = after['request'] - before['request']
        forwards = after['forward'] - before['forward']
        discovers = after['traverse_discover'] - before['traverse_discover']
        log.info(f"rank 1: {requests} requests, {forwards} forwarded, {discovers} discovers")
        self.assertGreater(requests, self.NFILES // 2)
        self.assertGreater(discovers, 0)
        self.assertLess(forwards, requests // 10)

    def test_replica_discover_reads_off(self):
        """
        That a replica forwards every read of a dentry it does not hold
        when mds_bal_replica_discover_reads is 0.
        """

        _config_set_tmp(self, 'mds_bal_replica_discover_reads', 0)
        self._wait_replicated()
        before = self._rank1_counters()
        self._read_all(passes=2)
        d = self._delta(before, self._rank1_counters())
        log.info(f"rank 1: {d}")
        self.assertGreater(d['request'], self.NFILES // 2)
        self.assertEqual(d['traverse_discover'], 0)
        self.assertGreater(d['forward'], d['request'] * 9 // 10)

    def test_replica_discover_reads_twice(self):
        """
        That with mds_bal_replica_discover_reads at 2 a replica forwards
        the first read of a dentry, discovers it at the second, and answers
        the next ones.
        """

        _config_set_tmp(self, 'mds_bal_replica_discover_reads', 0)
        self._wait_replicated()
        # dentries created now are not sent to the replica
        self.mount_a.run_shell_payload(f"""
set -e
for ((i = 0; i < {self.NFILES}; i++)); do
    touch hot/g$i
done
""")
        # the lookups before the creates may have gone to the replica too;
        # changing the option forgets them
        _config_set_tmp(self, 'mds_bal_replica_discover_reads', 2)
        c0 = self._rank1_counters()
        self._read_all(prefix="g")
        c1 = self._rank1_counters()
        self._read_all(prefix="g")
        c2 = self._rank1_counters()
        self._read_all(prefix="g")
        c3 = self._rank1_counters()
        first, second, third = self._delta(c0, c1), self._delta(c1, c2), self._delta(c2, c3)
        log.info(f"rank 1: first {first}, second {second}, third {third}")
        self.assertGreater(first['request'], self.NFILES // 4)
        self.assertLess(first['traverse_discover'], first['request'] // 10)
        self.assertGreater(first['forward'], first['request'] * 9 // 10)
        self.assertGreater(second['traverse_discover'], 0)
        # clients pick the rank of each read at random, so a dentry is only
        # discovered once two of its reads came here
        self.assertLess(third['forward'], first['forward'] * 3 // 4)

    def _rand_dirfrags(self):
        """The dirfrags of /rand/d on the rank that is auth for them."""
        for info in self.fs.get_ranks(status=self.status):
            dirs = self.fs.rank_asok(['dump', 'dir', '/rand/d'], rank=info['rank'], status=self.status)
            auth = [d for d in dirs or [] if d.get('is_auth')]
            if auth:
                return info['rank'], auth
        return None, []

    def _read_rand(self, passes=1):
        for _ in range(passes):
            self.mount_a.umount_wait()
            self.mount_a.mount_wait()
            self.mount_a.run_shell_payload(f"""
for ((i = 0; i < {self.NFILES}; i++)); do
    stat rand/d/f$i > /dev/null
done
""")

    def test_skip_replicate_ephemeral_random(self):
        """
        That with mds_bal_skip_replicate_ephemeral_random a randomly pinned
        directory is not replicated for read load, and that it is once the
        option is unset.
        """

        _config_set_tmp(self, 'mds_export_ephemeral_random', True)
        _config_set_tmp(self, 'mds_export_ephemeral_random_max', 1.0)
        _config_set_tmp(self, 'mds_bal_skip_replicate_ephemeral_random', True)
        self.mount_a.run_shell_payload(f"""
set -ex
mkdir rand
setfattr -n ceph.dir.pin.random -v 1.0 rand
mkdir rand/d
for ((i = 0; i < {self.NFILES}; i++)); do
    touch rand/d/f$i
done
""")
        self._read_rand(passes=3)
        rank, dirs = self._rand_dirfrags()
        log.info(f"rank {rank}: {[(d['dirfrag'], d['is_rep']) for d in dirs]}")
        self.assertTrue(dirs)
        self.assertFalse(any(d['is_rep'] for d in dirs))

        _config_set_tmp(self, 'mds_bal_skip_replicate_ephemeral_random', False)
        try:
            with safe_while(sleep=1, tries=20) as proceed:
                while proceed():
                    self._read_rand()
                    rank, dirs = self._rand_dirfrags()
                    log.info(f"rank {rank}: {[(d['dirfrag'], d['is_rep']) for d in dirs]}")
                    if dirs and all(d['is_rep'] for d in dirs):
                        break
        except MaxWhileTries as e:
            raise RuntimeError("/rand/d was not read-replicated") from e
