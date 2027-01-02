"""
Tests that kill the MDS daemon of a draining rank at a kill point.

A killed daemon leaves a crash report, and the cluster has the health
warning RECENT_CRASH. The suite yaml of this module ignores that warning.
The other drain tests are in test_mds_drain, and their yaml does not
ignore it.

See: https://tracker.ceph.com/issues/77994
"""

import logging
from io import StringIO

from tasks.cephfs.fragmented_root import FragmentedRoot
from tasks.cephfs.test_mds_drain import (
    DRAIN_TIMEOUT,
    SHUTDOWN_GLOBALSNAPREALMREMOVAL,
    SHUTDOWN_LOGCAP,
    DrainTestCase,
)

log = logging.getLogger(__name__)


class TestDrainKill(DrainTestCase):
    """
    The kill points at the end of a drain (MDCache::KILL_SHUTDOWN_AT).
    """

    def _kill_at_end_of_drain(self, clear):
        """
        For each kill point at the end of a drain, kill the daemon of rank 2
        there. With `clear`, clear the drain before the kill. A standby
        daemon takes the rank, and the rank never leaves "in". With the
        drain kept, the rank ends drained and held. With the drain cleared,
        the rank ends up:active.
        """
        self._setup_ranks(3)
        self._make_dir("k", files=20)
        self._pin("k", 2)
        for kill_point in range(SHUTDOWN_LOGCAP,
                                SHUTDOWN_GLOBALSNAPREALMREMOVAL + 1):
            log.info(f"kill point {kill_point}, clear {clear}")
            status = self.fs.status()
            name, gid = self._rank_name(2), self._rank_gid(2)
            self.fs.set_config("mds_kill_shutdown_at", str(kill_point),
                               rank=2, status=status)
            self._drain(2)
            if clear:
                self._clear_drain(2)

            def died():
                mdsmap = self._mdsmap()
                self.assertIn(2, mdsmap['in'])
                return self._rank_gid(2, mdsmap) != gid
            self.wait_until_true(died, timeout=180, period=0.5)
            self.delete_mds_coredump(name)
            self.fs.mds_restart(name)

            if clear:
                def started():
                    mdsmap = self._mdsmap()
                    self.assertIn(2, mdsmap['in'])
                    return (self._rank_state(2, mdsmap) == "up:active" and
                            mdsmap['drained'] == [])
                self.wait_until_true(started, timeout=DRAIN_TIMEOUT,
                                     period=0.5)
            else:
                def drained():
                    mdsmap = self._mdsmap()
                    self.assertIn(2, mdsmap['in'])
                    return self._is_drained(2, mdsmap)
                self.wait_until_true(drained, timeout=DRAIN_TIMEOUT,
                                     period=0.5)
                self._clear_drain(2)
                self._wait_rank_state(2, "up:active", timeout=120)
            # the killed daemon is back, as a standby or with a rank
            self.wait_for_daemon_start([name])
            self._wait_auth("/k", 2)
        self.mount_a.run_shell_payload("test $(cat k/f20) = 20")

    def test_kill_at_end_of_drain(self):
        self._kill_at_end_of_drain(clear=False)

    def test_kill_at_end_of_cleared_drain(self):
        self._kill_at_end_of_drain(clear=True)

    def test_kill_at_end_of_stop_with_larger_max_mds(self):
        """
        Kill the daemon of rank 2 at the end of a stop, after the cap of its
        journal, and make max_mds larger again before a standby daemon
        recovers the rank. No drain is requested. The new daemon finds no
        metadata and requests down:drained, because the rank is below
        max_mds (MDSRank::rejoin_done()). The cluster log says that the
        daemon recovered the rank with no metadata. Rank 2 never leaves
        "in", and a standby daemon starts it again: rank 2 ends up:active
        and no rank is drained.

        A quiesce set on k/q keeps rank 2 in up:stopping until the daemon
        of rank 2 has the MDSMap with max_mds 3. Thus the larger max_mds
        comes before the kill.
        """
        self._setup_ranks(3)
        self._make_dir("k/q", files=20)
        self._pin("k", 2)
        self._quiesce("/k/q", "stop")
        status = self.fs.status()
        name, gid = self._rank_name(2), self._rank_gid(2)
        first_epoch = self._fsmap_epoch()
        watcher = self._watch_cluster_log()
        # MDCache::KILL_SHUTDOWN_AT::SHUTDOWN_EMPTYSUBTREES: the journal
        # is capped and on disk, and the cache is empty.
        self.fs.set_config("mds_kill_shutdown_at", "10", rank=2,
                           status=status)
        self.fs.set_max_mds(2)
        self._wait_rank_state(2, "up:stopping", timeout=60)
        self.fs.set_max_mds(3)
        epoch = self._fsmap_epoch()
        self.wait_until_true(
            lambda: self.fs.rank_tell(["status"], rank=2)['mdsmap_epoch']
            >= epoch, timeout=30, period=0.5)
        self.assertEqual(self._rank_gid(2), gid,
                         "rank 2 died before it had the MDSMap with "
                         "max_mds 3")
        self._release("stop")

        def died():
            mdsmap = self._mdsmap()
            self.assertIn(2, mdsmap['in'])
            return self._rank_gid(2, mdsmap) != gid
        self.wait_until_true(died, timeout=180, period=0.5)
        self.delete_mds_coredump(name)
        self.fs.mds_restart(name)

        def started():
            mdsmap = self._mdsmap()
            self.assertIn(2, mdsmap['in'])
            return (self._rank_state(2, mdsmap) == "up:active" and
                    mdsmap['drained'] == [] and mdsmap['draining'] == [])
        self.wait_until_true(started, timeout=DRAIN_TIMEOUT, period=0.5)
        self._wait_cluster_log(
            watcher,
            f"recovered rank 2 in filesystem {self.fs.name} with no "
            f"metadata; rank is now drained; a standby daemon will start "
            f"the rank")
        self.assertFalse(self._cluster_log_has(watcher,
                                               "finished draining rank 2"))
        drained = []
        for epoch in range(first_epoch, self._fsmap_epoch() + 1):
            mdsmap = self.fs.status(epoch=epoch).get_fsmap(
                self.fs.id)['mdsmap']
            self.assertIn(2, mdsmap['in'], f"epoch {epoch}")
            if 2 in mdsmap['drained']:
                drained.append(epoch)
        log.info(f"rank 2 was drained in the epochs {drained}")
        self.assertNotEqual(drained, [])
        self.wait_for_daemon_start([name])
        self.mount_a.run_shell_payload("test $(cat k/q/f20) = 20")


class TestDrainKillRootSplit(DrainTestCase):
    """
    The kill points of a split of a root dirfrag on a rank other than 0.
    """

    def _wait_replaced(self, rank, gid):
        def replaced():
            info = self._rank_info(rank)
            return (info is not None and info['gid'] != gid and
                    info['state'] == "up:active")
        self.wait_until_true(replaced, timeout=180, period=1)

    def _leaves_of(self, rank):
        return sorted(f['str'] for f in self.fs.dirfrag_leaves("/", rank=rank))

    @staticmethod
    def _children_of(leaf):
        """
        Return the two leaves of a split of `leaf` by one bit, in the
        format of "dirfrag ls": for example "400000/2" gives "400000/3"
        and "600000/3".
        """
        value, bits = leaf.split("/")
        value, bits = int(value, 16), int(bits) + 1
        return [f"{value:x}/{bits}", f"{value | 1 << (24 - bits):x}/{bits}"]

    def _scrub_without_damage(self):
        """
        Scrub the file system with no repair, and check that no rank
        reports damage.
        """
        out = self.fs.run_scrub(["start", "/", "recursive"], rank=0)
        self.assertEqual(out['return_code'], 0)
        self.assertTrue(self.fs.wait_until_scrub_complete(
            tag=out['scrub_tag'], rank=0, sleep=5))
        for rank in (0, 1, 2):
            self.assertEqual(self.fs.rank_tell(["damage", "ls"], rank=rank),
                             [], f"rank {rank} reports damage")

    def test_kill_points_of_root_dirfrag_split_on_rank1(self):
        """
        Drain rank 0, so that rank 1 owns root dirfrags. For each kill point
        of a split (before the journal, after the journal of the prepare,
        and after the purge of the old dirfrag object), rank 1 splits one
        of its root dirfrags and its daemon dies there. A standby daemon
        takes rank 1. Rank 1 becomes up:active, no rank is damaged, and each
        leaf of the root has one auth rank. Rank 0, rank 1 and the root
        inode object give the expected leaves of the root: the old leaf
        after the kill before the journal and after the journal of the
        prepare (the recovery rolls the split back), and its two children
        after the purge of the old dirfrag object (the recovery finishes
        the split). A scrub finds no damage, the root has its entries also
        after a remount of the client, and each root dirfrag accepts a new
        file.
        """
        # No split or merge by size: only the commands change the tree
        self._config_set('mds', 'mds_bal_split_size', 100000)
        self._config_set('mds', 'mds_bal_merge_size', 0)
        self._setup_ranks(3)
        names = self._make_root_entries()
        self._drain(0)
        self._wait_root_drained()
        self._wait_rank0_drained()

        # MDCache::dirfrag_killpoint: FRAGMENT_FREEZE, FRAGMENT_LOGGED,
        # FRAGMENT_OLD_PURGED
        root = FragmentedRoot(self.fs, self.mount_a)
        for kill_point in (1, 8, 10):
            frags1 = self._root_frags(1)
            before = self._root_leaves()
            leaf = [f for f in before
                    if self._leaf_to_dirfrag(f) in frags1][0]
            if kill_point == 10:
                expected = sorted([f for f in before if f != leaf] +
                                  self._children_of(leaf))
            else:
                expected = sorted(before)
            info = self._rank_info(1)
            log.info(f"kill point {kill_point}: rank 1 splits the root "
                     f"dirfrag {leaf}")
            self.fs.rank_asok(["config", "set", "mds_kill_dirfrag_at",
                               str(kill_point)], rank=1)
            # The command can wait with no end for the reply of the daemon
            # that dies, so give it a timeout.
            split = self.run_ceph_cmd("tell", f"mds.{self.fs.name}:1",
                                      "dirfrag", "split", "/", leaf, "1",
                                      wait=False, check_status=False,
                                      timeoutcmd=60, stdout=StringIO(),
                                      stderr=StringIO())
            self._wait_replaced(1, info['gid'])
            self.delete_mds_coredump(info['name'])
            self.fs.mds_restart(info['name'])
            self.wait_for_daemon_start([info['name']])

            self._wait_ranks_active([0, 1, 2])
            # The daemon dies in the command: do not check its status.
            self.wait_until_true(lambda: split.finished, timeout=120,
                                 period=1)
            split.wait()
            log.info(f"the split command ended with {split.exitstatus}")
            self.assertEqual(self._mdsmap()['damaged'], [])
            self.wait_until_true(
                lambda: self._leaves_of(0) == self._leaves_of(1),
                timeout=60, period=2)
            self.wait_until_true(self._root_owners_ok, timeout=60, period=2)
            leaves = self._root_leaves()
            log.info(f"leaves of the root after kill point {kill_point}: "
                     f"{leaves}")
            self.assertEqual(self._leaves_of(0), expected)
            self.assertEqual(self._leaves_of(1), expected)
            self.wait_until_true(
                lambda: sorted(root.inode_object_leaves()) == expected,
                timeout=120, period=2)
            self.assertEqual(self._root_frags(0), [])
            self._scrub_without_damage()
            self._check_root_entries(names)
            # a readdir with no cache of the client
            self.mount_a.umount_wait()
            self.mount_a.mount_wait()
            self._check_root_entries(names)
            # each root dirfrag gets some of these files
            self.mount_a.run_shell_payload(
                f"for i in $(seq 1 64); do touch k{kill_point}_$i; done && "
                f"for i in $(seq 1 64); do rm k{kill_point}_$i; done")
