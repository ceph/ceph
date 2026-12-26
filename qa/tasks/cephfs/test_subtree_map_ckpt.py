"""
Tests for mds_subtree_map_checkpoint: the context of the subtree map is
kept in omap objects of the metadata pool and only the changes since the
previous subtree map are journaled.
"""

import json
import logging
import re
import signal
import struct
from io import BytesIO

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from teuthology.contextutil import safe_while
from teuthology.exceptions import CommandFailedError

log = logging.getLogger(__name__)

FEATURE = 13  # MDS_FEATURE_INCOMPAT_SUBTREEMAP_CKPT
FEATURE_NAME = "subtree map checkpoint"


class SubtreeMapCkptTestCase(CephFSTestCase):
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 1

    NDIRS = 40

    def config_set(self, section, key, value):
        super().config_set(section, key, value)
        # tearDown resets the config to an epoch that vstart_runner may move
        # past this change when a test fails: remove it in any case
        self.addCleanup(self.config_rm, section, key)

    def setUp(self):
        super().setUp()
        # A debug subtree map journals its whole context, so replay would
        # start from one of those without reading the checkpoint.
        self.config_set('mds', 'mds_debug_subtrees', False)
        self.config_set('mds', 'mds_subtree_map_checkpoint', True)
        # A repair scrub logs every damaged inode as an error; keep those
        # off stderr, which a foreground daemon may not have drained.
        self.config_set('mds', 'err_to_stderr', False)
        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        # a file system gets the feature only on request
        self.fs.add_incompat(FEATURE, FEATURE_NAME)

    def _ckpt_counters(self, rank):
        log_perf = self.fs.rank_asok(['perf', 'dump', 'mds_log'], rank=rank)['mds_log']
        return {
            'set': log_perf['smap_ckpt_set'],
            'rm': log_perf['smap_ckpt_rm'],
            'commit': log_perf['smap_ckpt_commit']['avgcount'],
            'load': log_perf['smap_ckpt_load']['avgcount'],
        }

    def _wait_ckpt_commit(self, rank, before, timeout=60):
        """
        The checkpoint is committed asynchronously after the journal head
        moves past its segment: wait for it.
        """
        self.wait_until_true(lambda: self._ckpt_counters(rank)['commit'] > before,
                             timeout=timeout)

    def _wait_ckpt_idle(self, rank):
        """
        Wait until no checkpoint commit has happened for a while.
        """
        last = [self._ckpt_counters(rank)['commit']]

        def idle():
            now = self._ckpt_counters(rank)['commit']
            if now == last[0]:
                return True
            last[0] = now
            return False
        self.wait_until_true(idle, timeout=60, period=5)
        return last[0]

    def _ckpt_objects(self, rank):
        out = self.fs.radosmo(['ls'], stdout=BytesIO()).decode()
        prefix = f"mds{rank}_subtreemap."
        return sorted(o for o in out.split() if o.startswith(prefix))

    def _ckpt_keys(self, rank):
        n = 0
        for obj in self._ckpt_objects(rank):
            out = self.fs.radosmo(['listomapkeys', obj], stdout=BytesIO()).decode()
            n += len(out.split())
        return n

    def _make_pins(self, start=0, count=None):
        """
        Make directories d/<i> with one file each.  Even ones are pinned to
        rank 0, the rank of d, so they become auxiliary subtrees; odd ones
        are pinned to rank 1, so they are bounds of rank 0's subtree.
        """
        count = count or self.NDIRS
        self.mount_a.run_shell_payload(f"""
set -e
mkdir -p d
setfattr -n ceph.dir.pin -v 0 d
for i in $(seq {start} {start + count - 1}); do
    mkdir -p d/$i
    echo $i > d/$i/f
    setfattr -n ceph.dir.pin -v $((i % 2)) d/$i
done
""")
        n_odd = len([i for i in range(start, start + count) if i % 2])
        self._wait_odd_on_rank1(n_odd + self._odd_before(start))

    def _odd_before(self, start):
        return len([i for i in range(0, start) if i % 2])

    def _wait_odd_on_rank1(self, n):
        with safe_while(sleep=2, tries=60, action=f"wait for {n} subtrees on rank 1") as proceed:
            while proceed():
                subtrees = self._get_subtrees(rank=1, path="/d/")
                got = [s for s in subtrees if s['auth_first'] == 1]
                log.info(f"rank 1 has {len(got)}/{n} subtrees under /d")
                if len(got) >= n:
                    return

    def _check_files(self, count, sudo=False):
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 0 {count - 1}); do
    test "$(cat d/$i/f)" = "$i"
done
""", sudo=sudo)

    def _scrub_clean(self, ranks=(0, 1)):
        # scrub_mdsdir also scrubs the mds directories of all ranks
        out = self.fs.run_scrub(["start", "/", "recursive,force,scrub_mdsdir"], rank=0)
        self.assertEqual(out['return_code'], 0)
        self.assertTrue(self.fs.wait_until_scrub_complete(tag=out['scrub_tag'], rank=0))
        for rank in ranks:
            self.assertEqual(self.fs.rank_tell(["damage", "ls"], rank=rank), [])

    def _tmpfile(self, directory=False, absent=False):
        """
        A temporary file (or directory) on the host the tools run on: the
        rados and journal tool helpers run on fs.tool_remote, which under
        teuthology is not the host this test runs on.  With absent the
        path is free, for a tool that creates it itself.
        """
        remote = self.fs.tool_remote
        path = remote.mkdtemp() if directory else remote.mktemp()
        self.addCleanup(remote.run, args=['rm', '-rf', path])
        if absent:
            remote.run(args=['rm', '-rf', path])
        return path

    def _read_tmpfile(self, path):
        return self.fs.tool_remote.read_file(path)

    def _write_tmpfile(self, path, data):
        # a bytes stdin, as remote.write_file() uses, breaks vstart_runner
        esc = ''.join('\\%03o' % b for b in data)
        self.fs.tool_remote.run(args=['bash', '-c', f"printf '{esc}' > {path}"])

    def _start(self):
        self.fs.set_joinable()
        self.status = self.fs.wait_for_daemons()

    def _wait_active_or_damaged(self, rank, old_name=None):
        """
        Wait until a new MDS holds the rank active, or the rank is damaged.
        """
        def done():
            if rank in self.fs.get_mds_map()['damaged']:
                return True
            try:
                info = self.fs.get_rank(rank=rank)
            except Exception:
                return False
            return info['state'] == 'up:active' and info['name'] != old_name
        self.wait_until_true(done, timeout=180)

    def _wait_damaged(self, rank):
        def damaged():
            return rank in self.fs.get_mds_map()['damaged']
        self.wait_until_true(damaged, timeout=60)

    def _make_files(self, start, count):
        """
        Create one more file in each of d/<start>..d/<start+count-1>.
        """
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq {start} {start + count - 1}); do
    echo $i > d/$i/g
done
""")

    def _check_more_files(self, count):
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 0 {count - 1}); do
    test "$(cat d/$i/g)" = "$i"
done
""")

    def _scrub_repair(self, ranks=(0, 1)):
        """
        A journal reset leaves stale rstats behind: repair them, then check
        that a second scrub finds nothing.
        """
        out = self.fs.run_scrub(["start", "/", "recursive,repair,force,scrub_mdsdir"], rank=0)
        self.assertEqual(out['return_code'], 0)
        self.assertTrue(self.fs.wait_until_scrub_complete(tag=out['scrub_tag'], rank=0))
        for rank in ranks:
            for d in self.fs.rank_tell(["damage", "ls"], rank=rank):
                self.fs.rank_tell(["damage", "rm", str(d['id'])], rank=rank)
        self._scrub_clean(ranks)

    def _recover_all(self, damaged=()):
        """
        The documented recovery: back up and recover the journals of all
        ranks, reset them, and clear the damaged flags.  A reset journal
        claims the whole tree for its rank, so with several active ranks
        all of them are reset together.
        """
        if self.mount_a.is_mounted():
            self.mount_a.umount_wait()
        self.fs.fail()
        for rank in (0, 1):
            backup = self._tmpfile(absent=True)
            self.fs.journal_tool(["journal", "export", backup], rank)
        self.fs.journal_tool(["event", "recover_dentries", "summary"], "all", quiet=True)
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], "all")
        self.fs.table_tool(["all", "reset", "session"])
        for rank in damaged:
            self.fs.rank_repaired(rank)
        self._start()
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self.mount_a.mount_wait()

    def _flush_ckpt(self, rank=0):
        """
        Flush the journal of a rank twice, waiting for the checkpoint commit
        each time.  The first subtree map after the MDS starts, or after the
        checkpoint is turned on, carries the whole context; the second one
        is a delta, so replay has to read the checkpoint.
        """
        for _ in range(2):
            before = self._ckpt_counters(rank)['commit']
            self.fs.flush(rank=rank)
            self._wait_ckpt_commit(rank, before)


class TestSubtreeMapCheckpoint(SubtreeMapCkptTestCase):
    def test_feature_set(self):
        """
        That an MDS does not add the incompat feature to a file system,
        that the checkpoint is not used without it, and that the feature
        can be added while the file system is up.
        """
        self.fs.fail()
        self.fs.rm_incompat(FEATURE)
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        mdsmap = self.fs.get_mds_map()
        self.assertNotIn(f"feature_{FEATURE}", mdsmap['compat']['incompat'])

        self._make_pins()
        before = self._ckpt_counters(0)
        self.fs.flush(rank=0)
        self.assertEqual(self._ckpt_counters(0)['set'], before['set'])

        with self.assertRaises(CommandFailedError):
            self.fs.add_incompat(FEATURE, "wrong name")
        self.fs.add_incompat(FEATURE, FEATURE_NAME)
        mdsmap = self.fs.get_mds_map()
        self.assertIn(f"feature_{FEATURE}", mdsmap['compat']['incompat'])
        self.assertEqual(len(mdsmap['up']), 2)

        before = self._ckpt_counters(0)
        self.fs.flush(rank=0)
        self._wait_ckpt_commit(0, before['commit'])
        self.assertGreater(self._ckpt_counters(0)['set'], before['set'])

    def test_checkpoint_written(self):
        """
        That flushing the journal moves the checkpoint objects to the new
        subtree map, and that they hold the context of the subtrees.
        """
        self._make_pins()
        before = self._ckpt_counters(0)
        self.fs.flush(rank=0)
        self._wait_ckpt_commit(0, before['commit'])
        self.assertGreater(self._ckpt_counters(0)['set'], 0)
        self.assertEqual(len(self._ckpt_objects(0)), 16)
        # each pinned directory needs at least its dirfrag and its dentry
        self.assertGreaterEqual(self._ckpt_keys(0), self.NDIRS)

    def test_failover(self):
        """
        That a standby replays a journal written with the checkpoint, both
        right after a flush and with changes journaled after it.
        """
        self._make_pins()
        self._flush_ckpt(0)
        # journal more subtree maps with deltas on top of the checkpoint
        self._make_pins(start=self.NDIRS, count=self.NDIRS)
        total = 2 * self.NDIRS

        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self._wait_odd_on_rank1(self._odd_before(total))
        self._check_files(total)
        self._scrub_clean()

    def test_kill_under_load(self):
        """
        That rank 0 recovers when it is killed while it journals subtree
        maps.
        """
        self._make_pins()
        # the first subtree map after the MDS starts carries the whole
        # context; flush so that replay starts at one with a delta
        self._flush_ckpt(0)
        self.config_set('mds', 'mds_log_events_per_segment', 64)
        p = self.mount_a.run_shell_payload("""
set -e
for i in $(seq 0 1999); do
    touch d/$((i % 40))/x$i
    rm -f d/$((i % 40))/x$i
done
""", wait=False)
        name = self.fs.get_rank(rank=0)['name']
        self.fs.rank_signal(signal.SIGKILL, rank=0)
        self.fs.mds_fail_restart(name)
        self.status = self.fs.wait_for_daemons()
        p.wait()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self._check_files(self.NDIRS)
        self._scrub_clean()

    def _ckpt_header_sizes(self, rank):
        sizes = {}
        for obj in self._ckpt_objects(rank):
            out = self.fs.radosmo(['getomapheader', obj], stdout=BytesIO()).decode()
            m = re.search(r'header \((\d+) bytes\)', out)
            sizes[obj] = int(m.group(1)) if m else 0
        return sizes

    def test_kill_during_multi_op_write(self):
        """
        That a rank killed while it writes a delta that needs several ops
        per checkpoint object is replayed, not marked damaged: the objects
        say which map they were on their way to, and replay applies the
        whole delta again.
        """
        self._make_pins()
        self._flush_ckpt(0)
        name = self.fs.get_rank(rank=0, status=self.status)['name']
        # no standby may take the rank before the objects are looked at
        self.fs.set_joinable(False)
        # rank 0 only: one key per op, and abort after the second op (the
        # first one says where the object is going)
        self.fs.rank_asok(['config', 'set', 'mds_subtree_map_checkpoint_op_max_keys', '1'],
                          rank=0, status=self.status)
        self.fs.rank_asok(['config', 'set', 'mds_kill_subtree_map_checkpoint_at', '2'],
                          rank=0, status=self.status)
        # moving the bounds back to rank 0 changes many keys at once
        self.mount_a.run_shell_payload(f"""
set -e
for i in $(seq 1 2 {self.NDIRS - 1}); do
    setfattr -n ceph.dir.pin -v 0 d/$i
done
""")

        def rank0_gone():
            # with no standby to take the rank the monitor keeps the dead
            # MDS in the map, as laggy
            info = self.fs.status().get_mds(name)
            if info is None or 'laggy_since' in info:
                return True
            try:
                self.fs.mds_asok(['flush', 'journal'], mds_id=name, timeout=5)
            except Exception as e:
                log.info(f"flush on rank 0: {e}")
            return False
        self.wait_until_true(rank0_gone, timeout=180, period=5)
        self.fs.rank_fail(rank=0)
        self.delete_mds_coredump(name)

        sizes = self._ckpt_header_sizes(0)
        log.info(f"checkpoint headers after the kill: {sizes}")

        self.fs.mds_restart(name)
        self.fs.set_joinable()
        self._wait_active_or_damaged(0)
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        # 16 bytes: the seq the object is at and the one it moves to
        self.assertIn(16, sizes.values())
        self.status = self.fs.wait_for_daemons()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self._check_files(self.NDIRS)
        # the replayed delta is written once more
        self._flush_ckpt(0)
        self.assertEqual(set(self._ckpt_header_sizes(0).values()), {8})
        self._scrub_clean()

    def test_turn_off(self):
        """
        That the checkpoint can be turned off and on again: the next subtree
        map journals the whole context and a standby replays either.
        """
        self._make_pins()
        before = self._ckpt_counters(0)['commit']
        self.fs.flush(rank=0)
        self._wait_ckpt_commit(0, before)

        # the segments journaled with the checkpoint still commit it
        # before they are trimmed; after that nothing is committed
        self.config_set('mds', 'mds_subtree_map_checkpoint', False)
        self.fs.flush(rank=0)
        self.fs.flush(rank=0)
        commits = self._wait_ckpt_idle(0)
        self.fs.flush(rank=0)
        self.assertEqual(self._ckpt_counters(0)['commit'], commits)

        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self._check_files(self.NDIRS)

        self.config_set('mds', 'mds_subtree_map_checkpoint', True)
        self._flush_ckpt(0)
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self._check_files(self.NDIRS)
        self._scrub_clean()

    def test_shrink(self):
        """
        That rank 1 stops cleanly with the checkpoint on, and rank 0 takes
        its subtrees.
        """
        self._make_pins()
        self.fs.flush(rank=1)
        self.fs.set_max_mds(1)
        self.status = self.fs.wait_for_daemons()
        self._check_files(self.NDIRS)
        self.fs.flush(rank=0)
        self._scrub_clean(ranks=(0,))



    def test_shrink_grow(self):
        """
        That a rank started again after it was stopped does not take the
        checkpoint its earlier journal left behind: the new journal counts
        its subtree maps from the start again.
        """
        self._make_pins()
        # move the checkpoint of rank 1 far ahead of what a new journal
        # reaches soon
        self.mount_a.run_shell_payload("""
set -e
for i in $(seq 0 999); do
    touch d/$((i % 40 | 1))/z$i
    rm -f d/$((i % 40 | 1))/z$i
done
""")
        self._flush_ckpt(1)
        self.fs.set_max_mds(1)
        self.status = self.fs.wait_for_daemons()
        self.fs.set_max_mds(2)
        self.status = self.fs.wait_for_daemons()
        self._make_pins(start=self.NDIRS, count=4)
        self._flush_ckpt(1)
        self.fs.rank_fail(rank=1)
        self.status = self.fs.wait_for_daemons()
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self.assertGreater(self._ckpt_counters(1)['load'], 0)
        # the new rank 1 has none of the old pins' dentries in its cache and
        # sends them back to rank 0 as empty imports; rank 0 pins them to
        # rank 1 again only once a lookup loads their dentries
        self._check_files(self.NDIRS + 4)
        self._wait_odd_on_rank1(self._odd_before(self.NDIRS + 4))
        self._scrub_clean()

    def test_fs_down_up(self):
        """
        That a file system with the checkpoint can be taken down and up
        again: the ranks stop cleanly and replay their journals.
        """
        self._make_pins()
        self._flush_ckpt(0)
        self._make_pins(start=self.NDIRS, count=4)
        # a stopping MDS closes the client sessions
        self.mount_a.umount_wait()
        self.fs.set_down()
        self.wait_until_true(lambda: not self.fs.get_mds_map()['in'], timeout=120)
        self.fs.set_down(False)
        self.status = self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        # the pins take effect again when the directories are loaded
        self._check_files(self.NDIRS + 4)
        self._wait_odd_on_rank1(self._odd_before(self.NDIRS + 4))
        # the ranks started new journals: replay them from a delta
        for rank in (0, 1):
            self._flush_ckpt(rank)
            self.fs.rank_fail(rank=rank)
            self.status = self.fs.wait_for_daemons()
            self.assertGreater(self._ckpt_counters(rank)['load'], 0)
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self._check_files(self.NDIRS + 4)
        self._scrub_clean()

    def test_standby_replay(self):
        """
        That a standby-replay daemon follows a journal written with the
        checkpoint, also across trims, and takes over the rank.
        """
        self._make_pins()
        self.fs.set_allow_standby_replay(True)
        self.status = self.fs.wait_for_daemons()
        # one per rank when there are standbys enough: take any of them
        replays = list(self.fs.get_replays(status=self.status))
        self.assertGreaterEqual(len(replays), 1)
        rank = replays[0]['rank']
        # trim the segments the standby-replay daemon started with
        self._flush_ckpt(rank)
        self._make_pins(start=self.NDIRS, count=4)
        self._flush_ckpt(rank)
        self._make_files(0, self.NDIRS + 4)

        name = replays[0]['name']
        self.fs.rank_fail(rank=rank)
        self.wait_until_true(
            lambda: self.fs.get_rank(rank=rank)['name'] == name and
                    self.fs.get_rank(rank=rank)['state'] == 'up:active',
            timeout=120)
        self.status = self.fs.wait_for_daemons()
        self._check_files(self.NDIRS + 4)
        self._check_more_files(self.NDIRS + 4)
        self.fs.set_allow_standby_replay(False)
        self._scrub_clean()

    def test_standby_replay_behind(self):
        """
        That a standby-replay daemon that reads a subtree map after the
        active moved the checkpoint past it starts again, and does not
        mark the rank damaged.
        """
        self._make_pins()
        self._flush_ckpt(0)
        self._flush_ckpt(1)
        # hold the standby-replay daemon after it read the journal head
        self.config_set('mds', 'mds_delay_journal_replay_for_testing', '20000')
        self.fs.set_allow_standby_replay(True)
        # one per rank when there are standbys enough: follow one of them
        self.wait_until_true(lambda: len(list(self.fs.get_replays())) >= 1, timeout=60)
        replay = list(self.fs.get_replays())[0]
        rank = replay['rank']

        def replays_of_rank():
            return [r for r in self.fs.get_replays() if r['rank'] == rank]
        active = self.fs.get_rank(rank=rank)['gid']
        # meanwhile the active trims and moves the checkpoint on twice
        self._make_files(0, self.NDIRS)
        self._flush_ckpt(rank)
        self._flush_ckpt(rank)
        self.config_rm('mds', 'mds_delay_journal_replay_for_testing')
        # the standby reads its subtree map within the delay; give it time
        # to restart and follow the journal again
        self.wait_until_true(
            lambda: len(replays_of_rank()) == 1 and
                    replays_of_rank()[0]['gid'] != replay['gid'],
            timeout=120)
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self.assertEqual(self.fs.get_rank(rank=rank)['gid'], active)

        self.fs.rank_fail(rank=rank)
        self.status = self.fs.wait_for_daemons()
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self._check_files(self.NDIRS)
        self._check_more_files(self.NDIRS)
        self.fs.set_allow_standby_replay(False)
        self._scrub_clean()

    def _break_and_recover(self, breaker):
        """
        Break the checkpoint objects of rank 0 with breaker(), check that
        the rank is marked damaged, then recover with the documented
        procedure.
        """
        self._make_pins()
        self._flush_ckpt(0)
        self._make_files(0, self.NDIRS)
        self.mount_a.umount_wait()
        self.fs.fail()
        breaker()
        self.fs.set_joinable()
        self._wait_damaged(0)
        self._recover_all(damaged=(0,))
        self._check_files(self.NDIRS)
        self._check_more_files(self.NDIRS)
        self._scrub_repair()

    def test_lost_object(self):
        """
        That a lost checkpoint object marks the rank damaged, and that the
        documented procedure recovers it.
        """
        def lose():
            self.fs.radosm(['rm', self._ckpt_objects(0)[0]])
        self._break_and_recover(lose)

    def test_corrupt_object(self):
        """
        That a corrupt checkpoint object marks the rank damaged, and that
        the documented procedure recovers it.
        """
        def corrupt():
            self.fs.radosm(['setomapheader', self._ckpt_objects(0)[3], 'garbage'])
        self._break_and_recover(corrupt)


class TestSubtreeMapCheckpointTools(SubtreeMapCkptTestCase):
    """
    The offline tools on a file system that uses the checkpoint.
    """

    def test_journal_tool_read(self):
        """
        That the read-only commands of cephfs-journal-tool work on a journal
        written with the checkpoint, and that the JSON dump shows the delta
        of a subtree map.
        """
        self._make_pins()
        self._flush_ckpt(0)
        self._make_pins(start=self.NDIRS, count=4)
        d_ino = self.mount_a.path_to_ino("d")
        f_ino = self.mount_a.path_to_ino("d/0/f")
        client = self.mount_a.get_global_id()
        self.fs.fail()

        for rank in (0, 1):
            out = self.fs.journal_tool(["journal", "inspect"], rank)
            self.assertIn("Overall journal integrity: OK", out)
            # the purge queue does not use the checkpoint; an idle one may
            # report a missing object, so only check that it can be read
            self.fs.journal_tool(["--journal=purge_queue", "journal", "inspect"], rank)
            header = json.loads(self.fs.journal_tool(["header", "get"], rank))
            self.assertGreater(header['write_pos'], header['expire_pos'])
            # a dry run only
            self.fs.journal_tool(["header", "recover"], rank)

        for sel in ([], ["--type=SUBTREEMAP"], ["--type=UPDATE"],
                    ["--path=d/"], [f"--inode={f_ino}"], [f"--frag={d_ino}"],
                    [f"--client={client}"], ["--range=0..0x7fffffffffff"]):
            for out in ("summary", "list"):
                self.fs.journal_tool(["event", "get"] + sel + [out], 0)
        self.fs.journal_tool(["--journal=purge_queue", "event", "get", "summary"], 0)

        bindir = self._tmpfile(directory=True)
        self.fs.journal_tool(["event", "get", "--type=SUBTREEMAP", "binary",
                              "--path", bindir], 0)
        self.assertGreater(len(self.fs.tool_remote.sh(['ls', bindir]).split()), 0)

        path = self._tmpfile()
        self.fs.journal_tool(["event", "get", "--type=SUBTREEMAP", "json",
                              "--path", path], 0)
        dump = json.loads(self._read_tmpfile(path))
        ckpts = [e['checkpoint'] for e in dump if e.get('checkpoint')]
        log.info(f"{len(dump)} subtree maps, {len(ckpts)} with a checkpoint")
        self.assertGreater(len(ckpts), 0)
        self.assertTrue(any(not c['reset'] for c in ckpts))

        # nothing was changed
        self._start()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self._check_files(self.NDIRS + 4)
        self._scrub_clean()

    def test_recover_dentries_reset(self):
        """
        That recover_dentries and a journal reset of all ranks recover the
        changes that are only in the journals, that the table tool works,
        and that an MDS starts with the stale checkpoint objects left behind.
        """
        self._make_pins()
        self._flush_ckpt(0)
        self._flush_ckpt(1)
        # these are only in the journals
        self._make_files(0, self.NDIRS)
        self.mount_a.umount_wait()
        objs = self._ckpt_objects(0)
        self.fs.fail()

        for table in ("session", "inode", "snap"):
            self.fs.table_tool(["all", "show", table])
        self.fs.journal_tool(["event", "recover_dentries", "list"], 0, quiet=True)
        self.fs.journal_tool(["event", "recover_dentries", "summary"], "all", quiet=True)
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], "all")
        self.fs.table_tool(["all", "reset", "session"])
        self.fs.table_tool(["all", "take_inos", str(0x10000000000 + 100000)])
        # the reset does not remove the checkpoint objects
        self.assertEqual(self._ckpt_objects(0), objs)

        self._start()
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self.mount_a.mount_wait()
        self._check_files(self.NDIRS)
        self._check_more_files(self.NDIRS)
        self._scrub_repair()

        # new files get new inode numbers, and the next subtree maps
        # replace the stale checkpoint
        self._make_pins(start=self.NDIRS, count=4)
        self._flush_ckpt(0)
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self._check_files(self.NDIRS + 4)
        self._check_more_files(self.NDIRS)
        self._scrub_clean()

    def _ckpt_versions(self, rank):
        """
        The map each checkpoint object of a rank is at, from its header.
        """
        versions = []
        path = self._tmpfile()
        for obj in self._ckpt_objects(rank):
            self.fs.radosm(['getomapheader', obj, path])
            hdr = self._read_tmpfile(path)
            versions.append(struct.unpack('<Q', hdr[:8])[0] if len(hdr) >= 8 else 0)
        return versions

    def test_force_reset_ahead(self):
        """
        That a forced journal reset, which starts the journal over at its
        first object, does not leave the rank damaged at its next start:
        checkpoint objects of the earlier journal that are at a later map
        than the new journal has are rewritten, not taken as current.
        """
        self._make_pins()
        # unmount first: the client flushes the file sizes at unmount, and
        # the journal reset below drops what only the journal has
        self.mount_a.umount_wait()
        self._flush_ckpt(0)
        self._flush_ckpt(1)
        objs = self._ckpt_objects(0)
        self.fs.fail()
        # what a rank whose journal got that far leaves behind
        ahead = 1 << 40
        path = self._tmpfile()
        self._write_tmpfile(path, struct.pack('<Q', ahead))
        for obj in objs:
            self.fs.radosm(['--input-file', path, 'setomapheader', obj])
        self.assertEqual(self._ckpt_versions(0), [ahead] * len(objs))
        self.fs.journal_tool(["journal", "reset", "--force",
                              "--yes-i-really-really-mean-it"], "all")
        self.fs.table_tool(["all", "reset", "session"])
        self._start()
        self.mount_a.mount_wait()
        # the new journal has no subtrees: the pinned dirs go back to rank 1
        # only once they are loaded again
        self._check_files(self.NDIRS)

        # the subtree maps of the new journal go to the objects
        self._make_pins(start=self.NDIRS, count=4)
        for _ in range(2):
            self.fs.flush(rank=0)
            self._wait_ckpt_idle(0)
        versions = self._ckpt_versions(0)
        log.info(f"checkpoint versions after the reset: {versions}")
        name = self.fs.get_rank(rank=0)['name']
        self.fs.rank_fail(rank=0)
        self._wait_active_or_damaged(0, old_name=name)
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self.assertTrue(all(0 < v < ahead for v in versions), versions)
        self.status = self.fs.wait_for_daemons()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self._check_files(self.NDIRS + 4)
        self._scrub_clean()

    def test_recover_dentries_alternate_pool(self):
        """
        That recover_dentries writes to an alternate metadata pool, and that
        it does not copy the checkpoint objects there.
        """
        self._make_pins()
        self._flush_ckpt(0)
        self._make_files(0, self.NDIRS)
        self.mount_a.umount_wait()
        self.fs.fail()

        pool = "smap_ckpt_recovery"
        self.run_ceph_cmd("osd", "pool", "create", pool, "8")
        self.addCleanup(self.run_ceph_cmd, "osd", "pool", "rm", pool, pool,
                        "--yes-i-really-really-mean-it")
        self.fs.journal_tool(["event", "recover_dentries", "summary",
                              "--alternate-pool", pool], 0, quiet=True)
        buf = BytesIO()
        self.fs.rados(["ls"], pool=pool, stdout=buf)
        out = buf.getvalue().decode().split()
        self.assertGreater(len(out), 0)
        self.assertEqual([o for o in out if "subtreemap" in o], [])

        self._start()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self.mount_a.mount_wait()
        self._check_more_files(self.NDIRS)
        self._scrub_clean()

    def test_import_old_journal(self):
        """
        That importing a journal exported before the checkpoint moved on
        marks the rank damaged, and that the documented procedure recovers
        it.
        """
        self._make_pins()
        self._flush_ckpt(0)
        self.fs.fail()
        backup = self._tmpfile(absent=True)
        self.fs.journal_tool(["journal", "export", backup], 0)

        # importing the journal into an unchanged rank is fine
        self.fs.journal_tool(["journal", "import", backup, "--force"], 0)
        self._start()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)

        # move the checkpoint past the exported journal; unmount first, so
        # the sizes of the new files reach the MDS before the flush writes
        # their dirfrags: an import drops every event after the export
        self._make_files(0, self.NDIRS)
        self.mount_a.umount_wait()
        self._flush_ckpt(0)
        self.fs.fail()
        self.fs.journal_tool(["journal", "import", backup, "--force"], 0)
        self.fs.set_joinable()
        self._wait_damaged(0)

        self._recover_all(damaged=(0,))
        self._check_files(self.NDIRS)
        self._check_more_files(self.NDIRS)
        self._scrub_repair()

    def _event_offsets(self, rank, type_filter=()):
        out = self.fs.journal_tool(["event", "get"] + list(type_filter) + ["list"], rank)
        offs = []
        for line in out.splitlines():
            m = re.search(r" 0x([0-9a-f]+) [A-Z_]+:", line)
            if m:
                offs.append(int(m.group(1), 16))
        return offs

    def _subtree_map_offsets(self, rank):
        return self._event_offsets(rank, ["--type=SUBTREEMAP"])

    def _splice_event(self, rank, off):
        """
        Erase the event at off: a range splice replaces the bytes up to the
        next event with a no-op event.
        """
        offs = self._event_offsets(rank)
        nxt = offs[offs.index(off) + 1]
        self.fs.journal_tool(["event", "splice", f"--range={off}..{nxt}", "summary"], rank)

    def _many_subtree_maps(self):
        """
        Journal several subtree maps with deltas on rank 0.
        """
        self._make_pins()
        self._flush_ckpt(0)
        self.config_set('mds', 'mds_log_events_per_segment', 8)
        self.config_set('mds', 'mds_log_minor_segments_per_major_segment', 4)
        # keep the segments: the ceph.conf of vstart trims beyond 10, and a
        # setting in the file wins over the monitor's, so override it in
        # the daemon
        self.fs.rank_asok(['config', 'set', 'mds_log_max_segments', '1000'], rank=0)
        self._make_files(0, self.NDIRS)
        self._make_pins(start=self.NDIRS, count=4)
        # enough events for several major segments
        self.mount_a.run_shell_payload("""
set -e
for i in $(seq 0 399); do
    touch d/$((i % 40))/y$i
done
""")
        self.mount_a.umount_wait()
        self.fs.fail()
        offs = self._subtree_map_offsets(0)
        log.info(f"subtree maps at {offs}")
        self.assertGreater(len(offs), 2)
        return offs

    def test_splice_middle_subtree_map(self):
        """
        That erasing a subtree map after the first one breaks the chain of
        deltas, and that the MDS journals the whole context again instead
        of committing a wrong checkpoint.
        """
        offs = self._many_subtree_maps()
        self._splice_event(0, offs[1])
        self.assertEqual(len(self._subtree_map_offsets(0)), len(offs) - 1)
        self._start()
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self.mount_a.mount_wait()
        self._flush_ckpt(0)
        # The MDS finds the break when the checkpoint reaches the replayed
        # segments.  That can be after the first flush journaled a delta on
        # the map of the startup, and then the second flush journals the
        # whole context.  The replayed segments are gone by now: one more
        # flush journals a delta on a committed checkpoint.
        before = self._ckpt_counters(0)['commit']
        self.fs.flush(rank=0)
        self._wait_ckpt_commit(0, before)
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self.assertGreater(self._ckpt_counters(0)['load'], 0)
        self._check_files(self.NDIRS + 4)
        self._check_more_files(self.NDIRS)
        self._scrub_clean()

    def test_splice_then_turn_off(self):
        """
        That after the chain of deltas broke, turning the checkpoint off
        lets the journal trim: replay from a map with the whole context
        needs no checkpoint.
        """
        offs = self._many_subtree_maps()
        self._splice_event(0, offs[1])
        self.config_set('mds', 'mds_subtree_map_checkpoint', False)
        self._start()
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        self.mount_a.mount_wait()

        def segments():
            n = self.fs.rank_asok(['perf', 'dump', 'mds_log'], rank=0)['mds_log']['seg']
            log.info(f"rank 0 has {n} log segments")
            return n
        before = segments()
        self.assertGreater(before, 2)

        def flushed_segments():
            # expiring the old segments journals the scatter updates of
            # their dirty dirfrags, which can fill new segments of 8 events
            # after the flush: flush again until those are gone as well
            self.fs.flush(rank=0)
            return segments()
        self.wait_until_true(lambda: flushed_segments() <= 2, timeout=60)
        # the mons refuse to fail an MDS with MDS_TRIM, which clears only
        # with the next beacon after the trim; an idle rank 1 can stay
        # behind too, its expired segments waiting for a newer major
        # segment, so flush it as well
        for info in self.fs.get_ranks():
            if info['rank'] != 0:
                self.fs.flush(rank=info['rank'])
        mon = self.ceph_cluster.mon_manager
        self.wait_until_true(
            lambda: 'MDS_TRIM' not in mon.get_mon_health()['checks'],
            timeout=60)
        self.fs.rank_fail(rank=0)
        self.status = self.fs.wait_for_daemons()
        self._check_files(self.NDIRS + 4)
        self._check_more_files(self.NDIRS)
        self._scrub_clean()

    def test_splice_first_subtree_map(self):
        """
        That erasing the first subtree map leaves a journal that replay
        cannot start, as without the checkpoint, and that the documented
        procedure recovers it.
        """
        offs = self._many_subtree_maps()
        self._splice_event(0, offs[0])
        self.fs.set_joinable()
        self._wait_damaged(0)
        self._recover_all(damaged=(0,))
        self._check_files(self.NDIRS + 4)
        self._check_more_files(self.NDIRS)
        self._scrub_repair()

    def test_data_scan(self):
        """
        That every cephfs-data-scan command skips the checkpoint objects,
        which are in the metadata pool, and leaves them in place, also in a
        rebuild of lost directory objects.
        """
        self._make_pins()
        lost = self.mount_a.path_to_ino("d/0")
        # unmount first: the client flushes the file sizes at unmount, and
        # the journal reset below drops what only the journal has
        self.mount_a.umount_wait()
        self._flush_ckpt(0)
        self._flush_ckpt(1)
        objs = {r: self._ckpt_objects(r) for r in (0, 1)}
        keys = {r: self._ckpt_keys(r) for r in (0, 1)}
        self.fs.fail()

        # lose a directory object, as in a disaster
        self.fs.radosm(['rm', f"{lost:x}.00000000"])
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], "all")
        self.fs.table_tool(["all", "reset", "session"])
        data = self.fs.get_data_pool_name()
        self.fs.data_scan(["scan_extents", data], worker_count=2)
        self.fs.data_scan(["scan_inodes", data], worker_count=2)
        self.fs.data_scan(["scan_links"])
        self.fs.data_scan(["scan_frags"])
        self.fs.data_scan(["cleanup", data])
        for r in (0, 1):
            self.assertEqual(self._ckpt_objects(r), objs[r])
            self.assertEqual(self._ckpt_keys(r), keys[r])

        self._start()
        self.assertEqual(self.fs.get_mds_map()['damaged'], [])
        # pg_files walks the tree through the MDS
        self.fs.data_scan(["pg_files", "/d", f"{self.fs.get_data_pool_id()}.0"])
        self.mount_a.mount_wait()
        # scan_inodes links the files of the lost directory again with mode
        # 0500 and the owner of the root inode (root): read them as root,
        # the test user under teuthology is not root
        self._check_files(self.NDIRS, sudo=True)
        self._scrub_repair()
