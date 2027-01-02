"""
Tests for mds_journal_context_only: the inodes that only give a journal
event, or a subtree map, its path are journaled without their xattrs and
old inodes.  Replay fills those in before the MDS serves requests.
"""

import logging
import os
import time
from textwrap import dedent
from io import BytesIO

from tasks.cephfs.cephfs_test_case import CephFSTestCase
# as a module, so that the loader does not run its tests here as well
from tasks.cephfs import test_subtree_map_ckpt
from teuthology.contextutil import safe_while
from teuthology.exceptions import CommandFailedError

log = logging.getLogger(__name__)

FEATURE = 14  # MDS_FEATURE_INCOMPAT_CONTEXT_ONLY
FEATURE_NAME = "context-only journal inodes"
BIG = 2048    # bytes in the big xattr of each directory


class JournalContextOnlyTestCase(CephFSTestCase):
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 2

    NDIRS = 20

    def config_set(self, section, key, value):
        super().config_set(section, key, value)
        # tearDown resets the config to an epoch that vstart_runner may move
        # past this change when a test fails: remove it in any case
        self.addCleanup(self.config_rm, section, key)

    def setUp(self):
        super().setUp()
        # a debug subtree map is built twice; keep the counters simple
        self.config_set('mds', 'mds_debug_subtrees', False)
        self.config_set('mds', 'mds_journal_context_only', True)
        self.config_set('mds', 'err_to_stderr', False)
        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        # a file system gets the feature only on request
        self.fs.add_incompat(FEATURE, FEATURE_NAME)

    def _counters(self, rank):
        perf = self.fs.rank_asok(['perf', 'dump', 'mds_cache'], rank=rank)['mds_cache']
        c = {k: perf[f'context_only_{k}'] for k in ('added', 'loaded', 'failed')}
        for k in ('fill_time', 'rejoin_wait'):
            c[k] = perf[f'context_only_{k}']
        return c

    def _fail_and_wait(self, rank):
        self.fs.rank_fail(rank=rank)
        self.status = self.fs.wait_for_daemons()
        c = self._counters(rank)
        log.info(f"rank {rank} after failover: {c}")
        self.assertEqual(c['failed'], 0)
        self._check_cache_xattrs(rank)
        return c

    def _smap_bytes(self, rank):
        perf = self.fs.rank_asok(['perf', 'dump', 'mds_log'], rank=rank)['mds_log']
        return perf['smap_bytes']

    def _make_dirs(self):
        """
        Make d/<i> with a file and two xattrs each, one of them big.  Even
        ones are pinned to rank 0, the rank of d, odd ones to rank 1: the
        odd ones are bounds of rank 0, so the subtree maps of rank 0 carry
        their inodes as path context.
        """
        n = self.NDIRS
        self.mount_a.run_shell_payload(f"""
set -e
mkdir -p d
setfattr -n ceph.dir.pin -v 0 d
big=$(printf %0{BIG}d 0)
for i in $(seq 0 {n - 1}); do
    mkdir -p d/$i
    echo $i > d/$i/f
    setfattr -n user.i -v $i d/$i
    setfattr -n user.big -v $big d/$i
    setfattr -n ceph.dir.pin -v $((i % 2)) d/$i
done
""")
        n_odd = len([i for i in range(n) if i % 2])
        with safe_while(sleep=2, tries=60, action=f"wait for {n_odd} subtrees on rank 1") as proceed:
            while proceed():
                subtrees = self._get_subtrees(rank=1, path="/d/")
                got = [s for s in subtrees if s['auth_first'] == 1]
                if len(got) >= n_odd:
                    return

    def _snap_and_change(self):
        """
        Snapshot d, then change user.i of every directory, so that each one
        keeps its old value in an old inode.
        """
        self.mount_a.run_shell_payload(f"""
set -e
mkdir d/.snap/s1
for i in $(seq 0 {self.NDIRS - 1}); do
    setfattr -n user.i -v new$i d/$i
done
""")

    def _flush(self, ranks=(0, 1)):
        """
        Expire the segments that journaled the changes: the next subtree
        map is then the only place where replay finds these inodes.
        """
        for rank in ranks:
            self.fs.flush(rank=rank)
        # let the scattered stats settle, so that no later event journals
        # these inodes whole, then flush again
        time.sleep(10)
        # The flush of one rank can still journal on the other: expiring a
        # segment nudges the scatterlocks of its dirty dirfrags, and their
        # auth journals a scatter_writebehind of the inode.  Flush until no
        # rank journals anything after its flush.
        def wrpos(rank):
            return self.fs.rank_asok(['perf', 'dump', 'mds_log'],
                                     rank=rank)['mds_log']['wrpos']
        for _ in range(10):
            pos = {}
            for rank in ranks:
                self.fs.flush(rank=rank)
                pos[rank] = wrpos(rank)
            time.sleep(5)
            moved = [r for r in ranks if wrpos(r) != pos[r]]
            if not moved:
                return
            log.info(f"ranks {moved} journaled after the flush, again")
        self.fail("the journals did not settle after the flush")

    def _remount(self):
        # the client must not answer from its own cache
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()

    def _check_xattrs(self, changed=False):
        cur = 'new$i' if changed else '$i'
        snap = """
    test "$(getfattr --only-values -n user.i d/.snap/s1/$i)" = "$i"
""" if changed else ""
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 0 {self.NDIRS - 1}); do
    test "$(getfattr --only-values -n user.i d/$i)" = "{cur}"
    test "$(getfattr --only-values -n user.big d/$i | wc -c)" = "{BIG}"
    test "$(cat d/$i/f)" = "$i"{snap}
done
""")

    def _check_cache_xattrs(self, rank):
        """
        That every directory inode in the cache of a rank has its xattrs,
        also the replicas, which get them with the rejoin ack.
        """
        for i in range(self.NDIRS):
            ino = self.mount_a.path_to_ino(f"d/{i}")
            dump = self.fs.rank_asok(['dump', 'inode', hex(ino)], rank=rank)
            if not dump:
                continue
            names = [x['key'] for x in dump.get('xattrs', [])]
            self.assertIn('user.big', names, f"d/{i} on rank {rank}: {dump}")
            self.assertNotIn('contextonly', dump.get('states', []))

    def _check_xattrs_on(self, mount, cur='$i'):
        mount.run_shell_payload(f"""
set -e
for i in $(seq 0 {self.NDIRS - 1}); do
    test "$(getfattr --only-values -n user.i d/$i)" = "{cur}"
done
""")

    def _scrub_clean(self, ranks=(0, 1)):
        out = self.fs.run_scrub(["start", "/", "recursive,force,scrub_mdsdir"], rank=0)
        self.assertEqual(out['return_code'], 0)
        self.assertTrue(self.fs.wait_until_scrub_complete(tag=out['scrub_tag'], rank=0))
        for rank in ranks:
            self.assertEqual(self.fs.rank_tell(["damage", "ls"], rank=rank), [])


class TestJournalContextOnly(JournalContextOnlyTestCase):
    def test_feature_set(self):
        """
        That an MDS does not add the incompat feature to a file system,
        that the inodes are journaled whole without it, and that the
        feature can be added while the file system is up.
        """
        self.fs.fail()
        self.fs.rm_incompat(FEATURE)
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        mdsmap = self.fs.get_mds_map()
        self.assertNotIn(f"feature_{FEATURE}", mdsmap['compat']['incompat'])

        self._make_dirs()
        self._flush(ranks=(0,))
        whole = self._smap_bytes(0)

        with self.assertRaises(CommandFailedError):
            self.fs.add_incompat(FEATURE, "wrong name")
        self.fs.add_incompat(FEATURE, FEATURE_NAME)
        mdsmap = self.fs.get_mds_map()
        self.assertIn(f"feature_{FEATURE}", mdsmap['compat']['incompat'])
        self.assertEqual(len(mdsmap['up']), 2)

        self._flush(ranks=(0,))
        ctx = self._smap_bytes(0)
        log.info(f"subtree map of rank 0: {whole} bytes without the feature,"
                 f" {ctx} with it")
        self.assertLess(ctx, whole - (self.NDIRS // 2) * BIG * 0.9)

    def test_smaller_subtree_map(self):
        """
        That the subtree map leaves out the xattrs of the subtree roots and
        bounds.
        """
        self._make_dirs()
        self.config_set('mds', 'mds_journal_context_only', False)
        self._flush(ranks=(0,))
        full = self._smap_bytes(0)
        self.config_set('mds', 'mds_journal_context_only', True)
        self._flush(ranks=(0,))
        ctx = self._smap_bytes(0)
        log.info(f"subtree map of rank 0: {full} bytes whole, {ctx} context-only")
        # at least the big xattrs of the bounds (the odd ones) are gone
        self.assertLess(ctx, full - (self.NDIRS // 2) * BIG * 0.9)

    def test_subtree_map_stats(self):
        """
        That mds_debug_subtree_map_stats leaves the journaled subtree map as
        it is: it encodes the map once more for its breakdown.
        """
        self._make_dirs()
        self._flush(ranks=(0,))
        plain = self._smap_bytes(0)
        self.config_set('mds', 'mds_debug_subtree_map_stats', True)
        self._flush(ranks=(0,))
        stats = self._smap_bytes(0)
        self.config_rm('mds', 'mds_debug_subtree_map_stats')
        log.info(f"subtree map of rank 0: {plain} bytes, {stats} with the stats")
        self.assertLess(abs(stats - plain), plain * 0.1)

    def test_failover(self):
        """
        That the auth MDS loads the xattrs and old inodes of the inodes that
        it replayed from context-only fullbits.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()

        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        c = self._counters(0)
        log.info(f"rank 0 after failover: {c}")
        # an inode journaled whole after the subtree map is filled by replay
        self.assertGreater(c['added'], 0)
        self.assertGreater(c['loaded'], 0)
        self.assertEqual(c['failed'], 0)
        self._check_cache_xattrs(0)
        self._remount()
        self._check_xattrs(changed=True)
        self._scrub_clean()

    def test_failover_replica(self):
        """
        That a replica replayed from a context-only fullbit gets its xattrs
        with the rejoin ack: rank 1 holds the inodes of its subtree roots,
        whose auth is rank 0.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()

        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()
        c = self._counters(1)
        log.info(f"rank 1 after failover: {c}")
        self.assertGreater(c['added'], 0)
        self.assertEqual(c['failed'], 0)
        self._check_cache_xattrs(1)
        self._remount()
        self._check_xattrs(changed=True)
        self._scrub_clean()

    def test_changed_after_map(self):
        """
        That a change journaled after the subtree map wins over the dirfrag
        object, which still has the old value.
        """
        self._make_dirs()
        self._flush()
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 0 {self.NDIRS - 1}); do
    setfattr -n user.i -v new$i d/$i
done
""")
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self._remount()
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 0 {self.NDIRS - 1}); do
    test "$(getfattr --only-values -n user.i d/$i)" = "new$i"
done
""")
        self._scrub_clean()

    def test_both_ranks(self):
        """
        That both ranks fail over together.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()
        self.fs.fail()
        self.fs.set_joinable()
        self.status = self.fs.wait_for_daemons()
        for rank in (0, 1):
            self.assertEqual(self._counters(rank)['failed'], 0)
            self._check_cache_xattrs(rank)
        self._remount()
        self._check_xattrs(changed=True)
        self._scrub_clean()

    def test_standby_replay(self):
        """
        That a standby-replay daemon fills the inodes in when it takes over.
        """
        self._make_dirs()
        self.fs.set_allow_standby_replay(True)
        self.status = self.fs.wait_for_daemons()
        # one per rank when there are standbys enough: take any of them
        replays = list(self.fs.get_replays(status=self.status))
        self.assertGreaterEqual(len(replays), 1)
        rank = replays[0]['rank']
        self._snap_and_change()
        self._flush()

        name = replays[0]['name']
        self.fs.rank_fail(rank=rank)
        self.wait_until_true(
            lambda: self.fs.get_rank(rank=rank)['name'] == name and
                    self.fs.get_rank(rank=rank)['state'] == 'up:active',
            timeout=120)
        self.status = self.fs.wait_for_daemons()
        self.assertEqual(self._counters(rank)['failed'], 0)
        self._check_cache_xattrs(rank)
        self.fs.set_allow_standby_replay(False)
        self._remount()
        self._check_xattrs(changed=True)
        self._scrub_clean()

    def test_turn_off(self):
        """
        That a journal with context-only fullbits replays after the option
        is turned off.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()
        self.config_set('mds', 'mds_journal_context_only', False)
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self.assertGreater(self._counters(0)['loaded'], 0)
        self._remount()
        self._check_xattrs(changed=True)
        self._scrub_clean()

    def test_client_keeps_caps(self):
        """
        That clients which hold caps on the inodes across the failover see
        the right xattrs: the one that reconnects keeps its cached copy,
        a new mount reads them from the MDS, and a change made after the
        failover reaches both.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()
        # cache the xattrs and the caps on the directories
        self._check_xattrs_on(self.mount_a, 'new$i')
        self.mount_b.umount_wait()
        self._fail_and_wait(0)
        self._check_xattrs_on(self.mount_a, 'new$i')
        self.mount_b.mount_wait()
        self._check_xattrs_on(self.mount_b, 'new$i')
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 0 {self.NDIRS - 1}); do
    setfattr -n user.i -v again$i d/$i
done
""")
        self._check_xattrs_on(self.mount_b, 'again$i')
        self._scrub_clean()

    def test_mutate_after_failover(self):
        """
        That the filled-in inodes are stored whole: change, remove and
        snapshot after the failover, write everything back, and fail over
        again.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()
        self._fail_and_wait(0)
        self.mount_a.run_shell_payload(f"""
set -e
mkdir d/.snap/s2
for i in $(seq 0 {self.NDIRS - 1}); do
    setfattr -n user.j -v j$i d/$i
    if [ $((i % 4)) = 0 ]; then setfattr -x user.big d/$i; fi
done
""")
        self._flush()
        self.fs.fail()
        self.fs.set_joinable()
        self.status = self.fs.wait_for_daemons()
        for rank in (0, 1):
            self.assertEqual(self._counters(rank)['failed'], 0)
        self._remount()
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 0 {self.NDIRS - 1}); do
    test "$(getfattr --only-values -n user.i d/$i)" = "new$i"
    test "$(getfattr --only-values -n user.j d/$i)" = "j$i"
    test "$(getfattr --only-values -n user.i d/.snap/s1/$i)" = "$i"
    test "$(getfattr --only-values -n user.i d/.snap/s2/$i)" = "new$i"
    if [ $((i % 4)) = 0 ]; then
        ! getfattr -n user.big d/$i 2>/dev/null
    else
        test "$(getfattr --only-values -n user.big d/$i | wc -c)" = "{BIG}"
    fi
    test "$(getfattr --only-values -n user.big d/.snap/s1/$i | wc -c)" = "{BIG}"
done
""")
        self._scrub_clean()

    def test_rename_across_ranks(self):
        """
        That directories renamed between the subtrees of the two ranks keep
        their xattrs through a failover of both ranks.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()
        self.mount_a.run_shell_payload("""
set -e
for i in 1 2 3 4; do mv d/$i d/0/m$i; done
""")
        self._flush()
        self.fs.fail()
        self.fs.set_joinable()
        self.status = self.fs.wait_for_daemons()
        for rank in (0, 1):
            self.assertEqual(self._counters(rank)['failed'], 0)
        self._remount()
        self.mount_a.run_shell_payload(f"""
set -e
for i in 1 2 3 4; do
    test "$(getfattr --only-values -n user.i d/0/m$i)" = "new$i"
    test "$(getfattr --only-values -n user.big d/0/m$i | wc -c)" = "{BIG}"
    test "$(cat d/0/m$i/f)" = "$i"
done
""")
        self._scrub_clean()

    def _wait_killed_replaced(self, name):
        """
        Wait for a standby to take rank 0 from the killed MDS name, then
        start that MDS again: teuthology fails a wait for the daemons
        while one of them has exited.
        """
        self.wait_until_true(
            lambda: self.fs.get_rank(rank=0)['name'] != name and
                    self.fs.get_rank(rank=0)['state'] == 'up:active',
            timeout=180)
        self.delete_mds_coredump(name)
        self.fs.mds_restart(name)
        self.status = self.fs.wait_for_daemons()

    def test_uncommitted_fragment(self):
        """
        That an MDS killed in the middle of splitting the parent dirfrag of
        context-only inodes reads them after the split is rolled back.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()
        name = self.fs.get_rank(rank=0)['name']
        # FRAGMENT_LOGGED: the prepare is journaled, nothing is stored
        self.fs.set_config('mds_kill_dirfrag_at', '8', rank=0)
        try:
            self.fs.rank_asok(['dirfrag', 'split', '/d', '0/0', '1'], rank=0, timeout=30)
        except Exception as e:
            log.info(f"split: {e}")
        self._wait_killed_replaced(name)
        c = self._counters(0)
        log.info(f"rank 0 after the killed split: {c}")
        self.assertEqual(c['failed'], 0)
        self._check_cache_xattrs(0)
        self._remount()
        self._check_xattrs(changed=True)
        self._scrub_clean()

    def test_rollback_before_fill(self):
        """
        That the rollback of an uncommitted split, journaled before the
        xattrs of the split directory are read back, journals that
        directory without them as well: a second failover, which replays
        the rollback, keeps its xattrs.
        """
        self._make_dirs()
        self.mount_a.run_shell_payload("setfattr -n user.d -v dval d")
        self._flush()
        d_ino = self.mount_a.path_to_ino("d")
        name = self.fs.get_rank(rank=0)['name']
        self.fs.set_config('mds_kill_dirfrag_at', '8', rank=0)
        # the next rank 0 rolls the split back in reconnect, before it reads
        # the xattrs of d
        self.config_set('mds', 'mds_inject_context_only_fill_delay', 20)
        try:
            self.fs.rank_asok(['dirfrag', 'split', '/d', '0/0', '1'], rank=0, timeout=30)
        except Exception as e:
            log.info(f"split: {e}")
        self._wait_killed_replaced(name)
        self.config_rm('mds', 'mds_inject_context_only_fill_delay')
        c = self._counters(0)
        log.info(f"rank 0 after the killed split: {c}")
        self.assertEqual(c['failed'], 0)
        self.assertGreater(c['loaded'], 0)

        # replays the rollback
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        dump = self.fs.rank_asok(['dump', 'inode', hex(d_ino)], rank=0)
        names = [x['key'] for x in dump.get('xattrs', [])]
        log.info(f"d on rank 0: xattrs {names}, states {dump.get('states')}")
        self.assertIn('user.d', names, dump)
        self._remount()
        self.mount_a.run_shell_payload(
            'test "$(getfattr --only-values -n user.d d)" = dval')
        self._check_xattrs()
        self._scrub_clean()

    def _break_dentries(self, breaker):
        """
        Break the stored dentries of the odd d/<i> with breaker(oid, key)
        after their inodes were journaled as path context only, fail rank
        0, and check that the damage is recorded and the rank goes
        read-only.

        Only those: rank 0 replays them, so they stay in the cache of the
        dirfrag.  A broken dentry of an even one is left out when rank 0
        fetches the dirfrag, which is then complete without it and no
        longer matches its fragstat, and mds_debug_scatterstat asserts on
        that.
        """
        self._make_dirs()
        self._flush()
        d_ino = self.mount_a.path_to_ino("d")
        oid = "{0:x}.00000000".format(d_ino)
        for i in range(1, self.NDIRS, 2):
            breaker(oid, f"{i}_head")
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        c = self._counters(0)
        log.info(f"rank 0 after failover: {c}")
        self.assertGreater(c['failed'], 0)
        damage = self.fs.rank_tell(["damage", "ls"], rank=0)
        log.info(f"damage: {damage}")
        self.assertTrue(any(d['damage_type'] == 'dentry' and d['ino'] == d_ino
                            for d in damage), damage)
        self.wait_for_health("MDS_READ_ONLY", 60)
        # The rank goes read-only only once reconnect is over: a read-only
        # MDS denies the reconnect of every client, and they get evicted.
        gid = self.mount_a.get_global_id()
        sessions = self.fs.rank_asok(['session', 'ls'], rank=0)
        log.info(f"sessions of rank 0: {[(x['id'], x['state']) for x in sessions]}")
        self.assertTrue(any(x['id'] == gid and x['state'] == 'open'
                            for x in sessions), sessions)
        return oid

    def _try_change(self, i):
        """
        Change d/<i> through the inode the client still has: nothing may
        store it without its xattrs.
        """
        # the error, not the message of a chmod tool: they differ
        path = os.path.join(self.mount_a.hostfs_mntpt, f"d/{i}")
        out = self.mount_a.run_python(dedent(f"""
            import errno
            import os
            try:
                os.chmod("{path}", 0o700)
                print("CHANGED")
            except OSError as e:
                print(errno.errorcode.get(e.errno, e.errno))
            """), timeout=60)
        log.info(f"chmod d/{i}: {out}")
        # The client still has its session: it is told the file system is
        # read-only, or, when it looks the dentry up again, that it is
        # damaged.
        self.assertIn(out, ("EROFS", "EIO"))
        # a read-only rank does not flush; the other one may store d/<i>
        for rank in (0, 1):
            try:
                self.fs.flush(rank=rank)
            except Exception as e:
                log.info(f"flush on rank {rank}: {e}")

    def test_missing_dentry(self):
        """
        That an inode whose dentry is gone from its dirfrag object is
        recorded as damaged, and that the rank goes read-only, so that the
        inode is not stored again without its xattrs.
        """
        def rm(oid, key):
            self.fs.radosm(["rmomapkey", oid, key])
        oid = self._break_dentries(rm)
        self._try_change(1)
        keys = self.fs.radosmo(["listomapkeys", oid], stdout=BytesIO()).decode().split()
        self.assertNotIn("1_head", keys)

    def test_corrupt_dentry(self):
        """
        That an inode whose stored dentry cannot be decoded is recorded as
        damaged, and that the stored dentry is kept as it is rather than
        overwritten with an inode without xattrs.
        """
        def corrupt(oid, key):
            self.fs.radosm(["setomapval", oid, key, "garbage"])
        oid = self._break_dentries(corrupt)
        self._try_change(1)
        val = self.fs.radosmo(["getomapval", oid, "1_head"], stdout=BytesIO()).decode()
        log.info(f"1_head after the change: {val}")
        self.assertIn("(7 bytes)", val)

    def test_fill_counters(self):
        """
        That the fill time and the time rejoin waited are reported.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()
        c = self._fail_and_wait(0)
        self.assertGreater(c['loaded'], 0)
        self.assertGreater(c['fill_time'], 0)
        self.assertLessEqual(c['rejoin_wait'], c['fill_time'])

    def test_journal_tool_reads(self):
        """
        That cephfs-journal-tool decodes a journal with context-only
        fullbits.
        """
        self._make_dirs()
        self._snap_and_change()
        self.fs.fail()
        for rank in (0, 1):
            out = self.fs.journal_tool(["journal", "inspect"], rank)
            self.assertIn("Overall journal integrity: OK", out)
            out = self.fs.journal_tool(["event", "get", "summary"], rank)
            log.info(f"rank {rank}: {out}")
        self.fs.set_joinable()
        self.status = self.fs.wait_for_daemons()

    def test_recover_dentries(self):
        """
        That cephfs-journal-tool recover_dentries keeps the xattrs on disk
        of the inodes that the journal has as context only.
        """
        self._make_dirs()
        self._snap_and_change()
        self._flush()
        # journal more context, with nothing flushed after it
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 0 {self.NDIRS - 1}); do
    echo $i > d/$i/g
done
""")
        self.mount_a.umount_wait()
        self.fs.fail()
        for rank in (0, 1):
            # on the host the tools run on, not necessarily this one
            remote = self.fs.tool_remote
            backup = remote.mktemp()
            remote.run(args=['rm', '-f', backup])
            self.addCleanup(remote.run, args=['rm', '-f', backup])
            self.fs.journal_tool(["journal", "export", backup], rank)
        self.fs.journal_tool(["event", "recover_dentries", "summary"], "all", quiet=True)
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], "all")
        self.fs.table_tool(["all", "reset", "session"])
        self.fs.set_joinable()
        self.status = self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        self._check_xattrs(changed=True)


class TestSubtreeMapCkptContextOnly(test_subtree_map_ckpt.TestSubtreeMapCheckpoint):
    """
    The subtree map checkpoint tests, with context-only fullbits in the
    journal and in the checkpoint objects.
    """
    def setUp(self):
        super().setUp()
        self.config_set('mds', 'mds_journal_context_only', True)
        self.fs.add_incompat(FEATURE, FEATURE_NAME)


class TestSubtreeMapCkptToolsContextOnly(test_subtree_map_ckpt.TestSubtreeMapCheckpointTools):
    """
    The journal tool tests of the checkpoint, with context-only fullbits.
    """
    def setUp(self):
        super().setUp()
        self.config_set('mds', 'mds_journal_context_only', True)
        self.fs.add_incompat(FEATURE, FEATURE_NAME)
