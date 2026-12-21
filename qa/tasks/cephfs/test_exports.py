import logging
import random
import signal
import time
from textwrap import dedent
from tasks.cephfs.fuse_mount import FuseMount
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from teuthology.exceptions import CommandFailedError
from teuthology.contextutil import safe_while, MaxWhileTries

log = logging.getLogger(__name__)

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

    def test_export_busy_dir(self):
        """
        Exporting a directory that a client is busy creating files in must
        neither wait for mds_tick_interval while the subtree freezes nor be
        given up once it is frozen.

        The freeze waits for the auth pins of updates that are submitted to
        the journal but not flushed, such as early-replied creates and cap
        flushes, and nothing flushed the journal for it. Once frozen, the
        export was cancelled whenever the directory inode's filelock was in
        the middle of a state change, which a client's caps on the
        directory make common, and an "export dir" is not retried.
        """

        self._export_busy_dir()

    def test_export_busy_dir_read(self):
        """
        As test_export_busy_dir, with a second client reading the busy
        directory's inode all the while.

        The reads move the directory inode's filelock on its auth, mds.0,
        out of mix towards sync again and again.  An export back to mds.0
        was given up whenever mds.0 got the prep in the middle of that,
        though the exporter holds the lock in mix on its replica and so
        holds the change back until the export is over anyway.
        """
        self._export_busy_dir(reader=self.mount_b)

    def _export_busy_dir(self, reader=None):
        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()
        # "export dir" exports the whole dirfrag only, so keep the busy
        # directory in one piece however many files the client creates
        self.config_set('mds', 'mds_bal_fragment_dirs', False)
        self.addCleanup(self.config_rm, 'mds', 'mds_bal_fragment_dirs')

        def on_rank1(path):
            for s in self._get_subtrees(status=status, rank=1):
                if s['dir']['path'] == path:
                    return s['auth_first'] == 1
            return False

        def export(path, to, timeout=60):
            start = time.monotonic()
            out = self.fs.rank_tell(["export", "dir", path, str(to)], rank=1 - to)
            self.assertEqual(out.get('results', out).get('return_code', 0), 0)
            while time.monotonic() - start < timeout:
                if on_rank1(path) == (to == 1):
                    return time.monotonic() - start
                time.sleep(0.2)
            self.fail(f"export of {path} to mds.{to} did not finish in {timeout}s")

        # the first export to a rank waits for it to become an export target
        self.mount_a.run_shell(["mkdir", "-p", "warmup", "busy"])
        export("/warmup", 1)
        export("/warmup", 0)

        mnt = self.mount_a.mountpoint
        writer = self.mount_a._run_python(dedent(f"""
            import os, threading
            def write(w):
                i = 0
                while not os.path.exists("{mnt}/stop"):
                    with open(f"{mnt}/busy/w{{w}}-{{i}}", "wb") as f:
                        f.write(b"x" * 4096)
                    i += 1
            threads = [threading.Thread(target=write, args=(w,)) for w in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        """))
        # a long tick, so that an export that waits for it cannot pass
        self.config_set('mds', 'mds_tick_interval', 20)
        self.addCleanup(self.config_rm, 'mds', 'mds_tick_interval')
        times = []
        readers = []
        if reader:
            rmnt = reader.mountpoint
            readers.append(reader._run_python(dedent(f"""
                import os
                while not os.path.exists("{rmnt}/stop"):
                    os.stat("{rmnt}/busy")
            """)))
        try:
            time.sleep(2)
            for i in range(6):
                times.append(export("/busy", 1 if i % 2 == 0 else 0))
                time.sleep(1)
        finally:
            self.mount_a.run_shell(["touch", "stop"])
            writer.wait()
            for r in readers:
                r.wait()
        log.info(f"exports of a busy directory took {times}")
        self.assertLess(max(times), 10)

class TestExportLockWaitImport(CephFSTestCase):
    """
    An export that cannot wrlock the dir inode's locks once its subtree
    is frozen thaws the subtree and waits for the locks with the subtree
    freezing.  The export dir must not be left a subtree root with the
    same auth as its parent meanwhile: an import of a subtree nested below
    it journals the path up through it, and EMetaBlob::add_dir_context()
    aborts on such a subtree root.
    """
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 2

    def _auth(self, path, rank):
        for s in self._get_subtrees(status=self.status, rank=rank):
            if s['dir']['path'] == path:
                return s['auth_first']
        return None

    def _export(self, path, source, target, merge=False):
        # merge: target is the auth of the parent, so the subtree merges
        # into the parent's there; then wait for the source to give it up
        out = self.fs.rank_tell(["export", "dir", path, str(target)], rank=source)
        self.assertEqual(out.get('results', out).get('return_code', 0), 0)
        with safe_while(sleep=0.5, tries=120,
                        action=f'export {path} to mds.{target}') as proceed:
            while proceed():
                if merge:
                    if self._auth(path, source) != source:
                        return
                elif self._auth(path, target) == target:
                    return

    def _set(self, rank, name, value):
        self.fs.rank_asok(['config', 'set', name, str(value)], rank=rank,
                          status=self.status)

    def test_import_below_lock_wait(self):
        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()
        gids = [self.fs.get_rank(rank=r, status=self.status)['gid']
                for r in range(3)]

        # the first export to a rank waits for it to become an export
        # target, and an empty import is given back at once: warm up the
        # pairs used below with dirs that hold a file
        self.mount_a.run_shell(["mkdir", "-p", "w1", "w2", "p/d/y/z"])
        self.mount_a.run_shell(["touch", "w1/f", "w2/f", "p/d/f",
                                "p/d/y/f", "p/d/y/z/f"])
        self._export("/w1", 0, 1)
        self._export("/w2", 0, 2)
        self._export("/w1", 1, 0, merge=True)
        # mds.2 is the auth of p/d/y, mds.1 of p/d/y/z below it, and mds.0
        # of p/d, so that z's inode is not in the subtree mds.0 freezes
        self._export("/p/d/y", 0, 2)
        self._export("/p/d/y/z", 2, 1)

        # the frozen lock wait gives up after a tick
        self.config_set('mds', 'mds_tick_interval', 30)
        self.addCleanup(self.config_rm, 'mds', 'mds_tick_interval')

        # mds.0 exports p/d and waits frozen before it takes the locks of
        # the dir inode
        self._set(0, 'mds_inject_export_frozen_delay', 8)
        out = self.fs.rank_tell(["export", "dir", "/p/d", "1"], rank=0)
        self.assertEqual(out.get('results', out).get('return_code', 0), 0)
        with safe_while(sleep=0.2, tries=150, action='freezing') as proceed:
            while proceed():
                states = self.fs.rank_asok(['dump_export_states'], rank=0,
                                           status=self.status)
                if states and states[0]['state'] == 'freezing':
                    break
        time.sleep(1)
        self._set(0, 'mds_inject_export_frozen_delay', 0)

        # a client without caps on p/d reads its stats, so the filelock goes
        # to sync, which the export cannot wrlock, and the client gets Fs;
        # it then stops answering, so the lock stays in sync->mix and the
        # export keeps waiting for it with the subtree freezing
        self.mount_b.run_shell(["stat", "p/d"])
        self.mount_b.getfattr("p/d", "ceph.dir.entries")
        self.mount_b.suspend_netns()
        try:
            with safe_while(sleep=0.5, tries=60, action='lock wait') as proceed:
                while proceed():
                    states = self.fs.rank_asok(['dump_export_states'], rank=0,
                                               status=self.status)
                    if states and states[0].get('lock_waits', 0) > 0:
                        break
            # mds.1 exports p/d/y/z to mds.0, which journals the import with
            # the path up through p/d
            self._export("/p/d/y/z", 1, 0)
            states = self.fs.rank_asok(['dump_export_states'], rank=0,
                                       status=self.status)
            self.assertTrue(states and states[0]['state'] == 'freezing',
                            "the export of p/d no longer waits for the locks")
        finally:
            self.mount_b.resume_netns()

        self.mount_a.run_shell(["touch", "p/d/after"], timeout=60)
        for r in range(3):
            self.assertEqual(self.fs.get_rank(rank=r)['gid'], gids[r])
            self.fs.rank_asok(['status'], rank=r, status=self.status)

class TestExportScatterRequest(CephFSTestCase):
    """
    An export whose subtree is frozen may find the filelock of the
    directory inode stable in a state that cannot be wrlocked, and then
    thaws the subtree and asks the auth of the inode to scatter it.
    Unlike a request, the export holds no auth pin on the inode by then,
    so the auth may have frozen the inode in an export of its own, or
    exported it, by the time the scatter request arrives.
    """
    MDSS_REQUIRED = 3
    CLIENTS_REQUIRED = 2

    def setUp(self):
        super().setUp()
        self.fs.set_max_mds(3)
        self.status = self.fs.wait_for_daemons()
        self.gids = [self.fs.get_rank(rank=r, status=self.status)['gid']
                     for r in range(3)]

    def _set(self, rank, name, value):
        self.fs.rank_asok(['config', 'set', name, str(value)], rank=rank,
                          status=self.status)

    def _auth(self, path, rank):
        for s in self._get_subtrees(status=self.status, rank=rank):
            if s['dir']['path'] == path:
                return s['auth_first']
        return None

    def _export(self, path, source, target):
        out = self.fs.rank_tell(['export', 'dir', path, str(target)], rank=source)
        self.assertEqual(out.get('results', out).get('return_code', 0), 0)

    def _wait_export(self, path, source, target, merged=False, timeout=60):
        with safe_while(sleep=1, tries=timeout,
                        action=f'export {path} to mds.{target}') as proceed:
            while proceed():
                if not merged:
                    if self._auth(path, target) == target:
                        return
                # merged into the subtree of its parent on the target
                elif self._auth(path, source) is None and \
                     not self.fs.rank_asok(['dump_export_states'], rank=source,
                                           status=self.status):
                    return

    def _wait_export_state(self, rank, state, timeout=60):
        with safe_while(sleep=0.2, tries=timeout * 5,
                        action=f'export state {state} on mds.{rank}') as proceed:
            while proceed():
                states = self.fs.rank_asok(['dump_export_states'], rank=rank,
                                           status=self.status)
                if state is None and not states:
                    return
                if states and states[0]['state'] == state:
                    return

    def _test_scatter_request(self, auth_frozen):
        # get the export targets in place, so that the exports below go
        # on at once; an empty import is given back to the auth of its
        # inode at once, so the directory moved around holds a file
        self.mount_a.run_shell(['mkdir', '-p', 'warmup', 'p/d'])
        self.mount_a.run_shell(['touch', 'warmup/f'])
        for source, target in ((0, 2), (2, 1), (1, 2)):
            self._export('/warmup', source, target)
            self._wait_export('/warmup', source, target)
        self.mount_a.create_n_files('p/d/f', 100)
        self._export('/p/d', 0, 1)
        self._wait_export('/p/d', 0, 1)

        # mds.1 exports /p/d and waits, frozen, before it takes the locks
        # of the dir inode, whose auth is mds.0
        self._set(1, 'mds_inject_export_frozen_delay', 12 if auth_frozen else 4)
        self._export('/p/d', 1, 2)
        self._wait_export_state(1, 'freezing')
        time.sleep(0.5)
        self._set(1, 'mds_inject_export_frozen_delay', 0)

        # a client without caps on /p/d reads its stats, so mds.0 takes
        # the filelock to sync, which mds.1 cannot wrlock
        self.mount_b.run_shell(['stat', 'p/d'])
        self.mount_b.getfattr('p/d', 'ceph.dir.entries')

        if auth_frozen:
            # mds.0 exports /p, with the dir inode in it, and stays frozen
            # until after mds.1 asks it to scatter the filelock
            self._set(0, 'mds_inject_export_frozen_delay', 20)
            self._export('/p', 0, 2)
            self._wait_export_state(0, 'freezing')
            self._set(0, 'mds_inject_export_frozen_delay', 0)
            self._wait_export('/p', 0, 2)
        else:
            # mds.1's scatter request reaches mds.0 after mds.0 exported
            # /p, with the dir inode in it
            self._set(0, 'mds_inject_scatter_request_delay', 20)
            self._export('/p', 0, 2)
            self._wait_export('/p', 0, 2)
            time.sleep(25)
            self._set(0, 'mds_inject_scatter_request_delay', 0)

        # mds.1 gives up waiting for the filelock after a tick, and the
        # directory can be exported and written to again
        self._wait_export_state(1, None)
        self._export('/p/d', 1, 2)
        self._wait_export('/p/d', 1, 2, merged=True)
        self.mount_a.run_shell(['touch', 'p/d/after'], timeout=60)

        for r in range(3):
            self.assertEqual(self.fs.get_rank(rank=r)['gid'], self.gids[r])
            self.fs.rank_asok(['status'], rank=r)

    def test_scatter_request_auth_frozen(self):
        """
        The auth must not scatter the filelock of an inode that it froze
        in an export of its own; the importer would get the lock in the
        middle of a gather.
        """
        self._test_scatter_request(auth_frozen=True)

    def test_scatter_request_auth_exported(self):
        """
        The auth must not scatter the filelock of an inode that it has
        exported since the request was sent.
        """
        self._test_scatter_request(auth_frozen=False)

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

        def spread():
            # The balancer acts on recent load, and an export waits for the
            # MDSMap that makes the importer an export target: keep the
            # directories busy and look again instead of looking once.
            for i in range(dirs):
                self.mount_a.create_n_files(f"1/{i}/file", 100, sync=True)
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
            self.mount_a.create_n_files("1/file", 100, sync=True)
            self.mount_a.create_n_files("file", 100, sync=True)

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
        self.mount_a.create_n_files("1/file", 100, sync=True)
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
        for i in range(count):
            self.mount_a.create_n_files("1/file", 10, sync=True)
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
            self.mount_a.create_n_files("1/file", 10, sync=True)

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
