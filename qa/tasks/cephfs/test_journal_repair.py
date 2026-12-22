
"""
Test our tools for recovering the content of damaged journals
"""

from io import BytesIO, StringIO
import re
import json
import logging
from textwrap import dedent
import time
import tempfile

from teuthology.exceptions import CommandFailedError, ConnectionLostError
from tasks.cephfs.filesystem import ObjectNotFound, ROOT_INO
from tasks.cephfs.cephfs_test_case import CephFSTestCase, for_teuthology
from tasks.cephfs.fragmented_root import FragmentedRoot
from tasks.workunit import task as workunit

log = logging.getLogger(__name__)


class RootDirfragAuthMixin(object):
    """
    Helpers for the tests of a journal reset when ranks other than rank 0
    own the dirfrags of a fragmented root.
    """

    @staticmethod
    def _dirfrag_name(leaf):
        """
        Return the name of a dirfrag of the root in "get subtrees", for
        example "0x1.010*", for a leaf from dirfrag_leaves().
        """
        bits = leaf['bits']
        if bits == 0:
            return "0x1"
        value = leaf['value'] >> (24 - bits)
        return f"0x1.{value:0{bits}b}*"

    def _root_dirfrag_auths(self, ranks):
        """
        Return {rank: {dirfrag: (auth_first, auth_second)}} for the dirfrags
        of the root in the subtree map of each rank.
        """
        result = {}
        for rank in ranks:
            subtrees = self._get_subtrees(rank=rank, path="")
            result[rank] = {s['dir']['dirfrag']: (s['auth_first'], s['auth_second'])
                            for s in subtrees
                            if re.match(r"^0x1(\.|$)", s['dir']['dirfrag'])}
        return result

    def _root_dirfrag_owners(self, ranks):
        """
        Return {dirfrag: rank} for the dirfrags of the root that a rank of
        `ranks` is the only auth for, in its own subtree map.
        """
        owners = {}
        for rank, frags in self._root_dirfrag_auths(ranks).items():
            for frag, auth in frags.items():
                if auth == (rank, -2):
                    owners[frag] = rank
        log.info(f"owners of the root dirfrags: {owners}")
        return owners

    def _root_frag_of(self, rank, name):
        """
        Return the dirfrag of the root, from the cache of `rank`, that has
        the dentry `name`, or None if the cache of `rank` does not have the
        dentry.
        """
        for d in self.fs.rank_asok(['dump', 'dir', '/', 'true'], rank=rank):
            for dn in d.get('dentries', []):
                if dn['path'].strip("/") == name:
                    return d['dirfrag']
        return None

    def _wait_root_dirfrags_agree(self, ranks, nleaves, exclude=None, only=None,
                                  timeout=120):
        """
        Wait until the ranks agree on the auth of each dirfrag of the root:
        each rank that has a dirfrag in its subtree map gives it the same
        auth, with no second auth, and the auth rank has it. The ranks
        together have `nleaves` dirfrags of the root. No dirfrag is on rank
        `exclude`, and each dirfrag is on rank `only`, if given.

        :return {dirfrag: auth rank}
        """
        result = {}

        def agree():
            auths = self._root_dirfrag_auths(ranks)
            log.info(f"auth of the root dirfrags on each rank: {auths}")
            merged = {}
            for rank, frags in auths.items():
                for frag, auth in frags.items():
                    merged.setdefault(frag, set()).add(auth)
            if len(merged) != nleaves:
                return False
            result.clear()
            for frag, values in merged.items():
                if len(values) != 1:
                    return False
                auth_first, auth_second = values.pop()
                if auth_second != -2 or auth_first not in ranks:
                    return False
                if frag not in auths[auth_first]:
                    return False
                if auth_first == exclude:
                    return False
                if only is not None and auth_first != only:
                    return False
                result[frag] = auth_first
            return True

        self.wait_until_true(agree, timeout=timeout, period=2)
        return result

    def _reset_journals(self, ranks, clear_drain=False, flush=True,
                        before_reset=None):
        """
        Unmount the client, flush the journal of each rank, fail the file
        system, and reset the journal and the session table of each rank in
        `ranks`. Then start the file system again.

        :param flush: if False, do not flush the journals. Then the recent
                      changes are only in the journals.
        :param before_reset: a function to call when the file system is
                             failed, before the reset.
        """
        # Unmount first. The client flushes its dirty caps, for example the
        # sizes of new files, and then closes its sessions. umount_wait()
        # does not always wait for this, so wait for the end of the
        # sessions. A journal reset drops the changes that are only in the
        # journal of a rank that is reset. A rank that is not reset keeps
        # the changes in its journal.
        self.mount_a.umount_wait()
        up_ranks = [r['rank'] for r in self.fs.get_ranks()]
        self.wait_until_true(
            lambda: all(self.fs.rank_tell(["session", "ls"], rank=r) == []
                        for r in up_ranks),
            timeout=60, period=1)
        if flush:
            for rank in up_ranks:
                self.fs.rank_tell(["flush", "journal"], rank=rank)
        self.fs.fail()
        if clear_drain:
            self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        if before_reset is not None:
            before_reset()
        for rank in ranks:
            self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], rank)
            self.fs.table_tool([f"{self.fs.name}:{rank}", "reset", "session"])

        # It may have incorrect dir stats
        self.config_set('mds', 'mds_verify_scatter', 'false')
        self.config_set('mds', 'mds_debug_scatterstat', 'false')

        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()

    def _journal_events(self, rank):
        """
        Return the event types, and the dirfrags of the root in the events,
        of the journal of `rank`. The file system must be failed. The
        dirfrags come from the metablobs that the tool dumps, and from the
        base dirfrags of the import and export events: the tool does not
        dump the metablob of these events.
        """
        out = self.fs.journal_tool(["event", "get", "list"], rank, quiet=True)
        types = re.findall(r" 0x[0-9a-f]+ (\w+): ", out)
        remote = self.fs.tool_remote
        path = remote.mktemp(suffix=".json")
        try:
            self.fs.journal_tool(["event", "get", "json", "--path", path],
                                 rank, quiet=True)
            events = json.loads(remote.sh(["cat", path]))
        finally:
            remote.sh(["rm", "-f", path])
        frags = set()

        def walk(obj):
            if isinstance(obj, dict):
                for key, value in obj.items():
                    if (key in ("dirfrag", "base dirfrag") and
                            isinstance(value, str)):
                        if re.match(r"^0x1(\.|$)", value):
                            frags.add(value)
                    else:
                        walk(value)
            elif isinstance(obj, list):
                for value in obj:
                    walk(value)
        walk(events)
        log.info(f"journal of rank {rank}: events {types}, "
                 f"dirfrags of the root {sorted(frags)}")
        return types, frags

    def _check_root(self, root):
        """
        Check that each entry of the workload is in the root, and that a
        new file in the root is possible.
        """
        if not self.mount_a.is_mounted():
            self.mount_a.mount_wait()
        root.validate(self)
        self.mount_a.run_shell(["sudo", "touch", "new_after_reset"])
        self.assertIn("new_after_reset", self.mount_a.ls(sudo=True))

    def _check_root_stats(self, roots, timeout=30):
        """
        Check that the stats of the root agree with the tree: the root
        holds the entries of each FragmentedRoot of `roots` and nothing
        else, and each directory of a workload holds one file. The client
        mounts again, so that it does not give stats from its cache. Rank
        0 updates the recursive stats of the root from the dirfrags of the
        other ranks some seconds later, so wait up to `timeout` seconds.
        """
        names = [n for root in roots for n in root.names]
        nfiles = sum(len(root.files) for root in roots)
        ndirs = sum(len(root.dirs) for root in roots)
        expected = {
            "ceph.dir.entries": nfiles + ndirs,
            "ceph.dir.files": nfiles,
            "ceph.dir.subdirs": ndirs,
            "ceph.dir.rfiles": nfiles + ndirs,
            # the root counts itself in rsubdirs
            "ceph.dir.rsubdirs": ndirs + 1,
            "ceph.dir.rentries": nfiles + 2 * ndirs + 1,
        }
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        ls = self.mount_a.run_shell(["sudo", "ls", "-A"]).stdout.getvalue()
        self.assertEqual(sorted(ls.split()), sorted(names))

        def stats():
            return {key: int(self.mount_a.getfattr(".", key, sudo=True))
                    for key in expected}

        def correct():
            got = stats()
            log.info(f"stats of the root: {got}, expected: {expected}")
            return got == expected
        self.wait_until_true(correct, timeout=timeout, period=5)

    def _restart(self, roots, before_start=None):
        """
        Fail the file system and start it again. Check that the ranks become
        active, that no MDS daemon stopped, that each entry of `roots` is in
        the root, and that a new file in the root is possible.

        :param before_start: a function to call when the file system is
                             failed, before the start.
        """
        self.mount_a.umount_wait()
        self.fs.fail()
        if before_start is not None:
            before_start()
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        for name, daemon in self.fs.mds_daemons.items():
            self.assertTrue(daemon.running(), f"mds.{name} stopped")
        self.mount_a.mount_wait()
        for root in roots:
            root.validate(self)
        name = f"new_after_restart_{len(roots)}"
        self.mount_a.run_shell(["sudo", "touch", name])
        self.assertIn(name, self.mount_a.ls(sudo=True))

    def _check_rank_0_exported_nothing(self):
        """
        Check that rank 0 exported no subtree since it started. After a
        journal reset of rank 0 only, the other ranks keep the dirfrags of
        the root that their journals claim. If rank 0 took them, rank 0,
        which is in the draining set, would export them again.
        """
        exported = self.fs.rank_tell(["perf", "dump", "mds"], rank=0)['mds']['exported']
        log.info(f"rank 0 exported {exported} subtrees since it started")
        self.assertEqual(exported, 0)

    def _check_daemons_running(self):
        """
        Check that no MDS daemon stopped. With vstart_runner.py, running()
        tests the process. Under teuthology, running() is true while the
        daemon is known, and check_status() returns the exit status of a
        daemon that stopped, or raises an error.
        """
        for name, daemon in self.fs.mds_daemons.items():
            self.assertTrue(daemon.running(), f"mds.{name} stopped")
            self.assertIsNone(daemon.check_status(), f"mds.{name} stopped")

    def _debug_subtrees(self):
        """
        Make each MDS journal a test subtree map after each event
        (mds_debug_subtrees). The replay of a journal compares each subtree
        map after the first one with the cache, and the MDS stops on a
        difference (ESubtreeMap::replay()). So a second restart after a
        journal reset of rank 0 fails if the journal of rank 0 does not
        record the dirfrags of the root that rank 0 gave up. vstart.sh sets
        the option, but teuthology does not: set it in the test. Call this
        before the first restart after the reset.
        """
        self.config_set('mds', 'mds_debug_subtrees', 'true')
        self.addCleanup(self.config_rm, 'mds', 'mds_debug_subtrees')

    def _keep_log_segments(self):
        """
        Make the MDS keep all log segments, so that the journal of rank 0
        still has the reset and the EXPORT events of the give-up at the
        second restart. Each test subtree map starts a new log segment
        (MDLog::_submit_entry()), and vstart_runner.py sets
        mds_log_max_segments to 10: then rank 0 trims the segment of the
        reset some seconds after the restart. Call this before the first
        restart after the reset.

        A value in the configuration file has priority over "ceph config
        set". So set the option in each MDS that runs, because a standby
        does not read the file again before it takes a rank. Also write
        the option to the file, for each MDS that restarts: the file then
        has the key twice, and the last line wins. tearDown() removes only
        this line, and setUp() restarts the MDS daemons. Call this when no
        MDS starts: an MDS that is not in the FSMap reads the file when it
        starts, and an MDS that stops reads the file when it starts again.
        """
        key, value = 'mds_log_max_segments', '100000'
        self.set_conf('mds', key, value)
        for mds_id in self._mds_ids_in_fsmap():
            try:
                self.run_ceph_cmd("tell", f"mds.{mds_id}", "config", "set",
                                  key, value)
            except CommandFailedError:
                log.info(f"mds.{mds_id} does not run: it reads the file "
                         f"when it starts")

    def _stop_root_journal_flush(self):
        """
        Stop the automatic journal flush after a change of the fragment tree
        of the root (mds_flush_journal_after_root_fragment), so that the
        journal of rank 0 keeps the reset and the EXPORT events of the
        give-up. While no command flushes the journal, only this flush and
        the trim of log segments (_keep_log_segments()) remove events from
        the journal. The helper waits until each MDS uses the value. After
        that, an MDS starts no new flush: it tests the option again before
        it starts a flush that it queued. A flush that runs at that time
        ends. The restart after the reset stops each such flush, so call
        this before the first restart after the reset.
        """
        self._set_mds_config('mds_flush_journal_after_root_fragment', 'false')

    def _mds_ids_in_fsmap(self):
        """
        Return the names of the MDS daemons in the FSMap: the daemons that
        run and send beacons to the monitors.
        """
        return sorted(info['name'] for info in self.fs.status().get_all())

    def _set_mds_config(self, key, value):
        """
        Set the option `key` of the MDS in the monitors, and wait until each
        MDS uses the value. None removes the setting.

        A cleanup removes the setting when the test ends.
        """
        if value is None:
            self.config_rm('mds', key)
            value = self.config_get('mds', key)
        else:
            self.config_set('mds', key, value)
            self.addCleanup(self.config_rm, 'mds', key)

        def same(a, b):
            try:
                return float(a) == float(b)
            except ValueError:
                return str(a).lower() == str(b).lower()

        # An MDS that is not in the FSMap, for example after a respawn,
        # reads the value of the monitors when it starts.
        def in_use():
            try:
                return all(
                    same(self.fs.mds_tell(["config", "get", key],
                                          mds_id=mds_id)[key], value)
                    for mds_id in self._mds_ids_in_fsmap())
            except CommandFailedError:
                return False
        self.wait_until_true(in_use, timeout=30, period=1)

    @staticmethod
    def _give_up_line(rank, count):
        """
        Return the cluster log line of rank 0 when it gives up its claim on
        `count` dirfrags of the root that `rank` also claims.
        """
        return (f"mds.{rank} keeps {count} dirfrag(s) of the root directory "
                f"that mds.0 also claims: mds.0 gives up its claim")

    def _check_give_up_events(self, count):
        """
        Return a function that checks, with the file system failed, that
        the journal of rank 0 has one EXPORT event for each of the `count`
        dirfrags of the root that rank 0 gave up after the reset.
        """
        def check():
            types, _ = self._journal_events(0)
            self.assertIn("RESETJOURNAL", types)
            self.assertEqual(types.count("EXPORT"), count)
        return check


class TestJournalRepair(RootDirfragAuthMixin, CephFSTestCase):
    MDSS_REQUIRED = 2

    def test_inject_to_empty(self):
        """
        That when some dentries in the journal but nothing is in
        the backing store, we correctly populate the backing store
        from the journalled dentries.
        """

        # Inject metadata operations
        self.mount_a.run_shell(["touch", "rootfile"])
        self.mount_a.run_shell(["mkdir", "subdir"])
        self.mount_a.run_shell(["touch", "subdir/subdirfile"])
        # There are several different paths for handling hardlinks, depending
        # on whether an existing dentry (being overwritten) is also a hardlink
        self.mount_a.run_shell(["mkdir", "linkdir"])

        # Test inode -> remote transition for a dentry
        self.mount_a.run_shell(["touch", "linkdir/link0"])
        self.mount_a.run_shell(["rm", "-f", "linkdir/link0"])
        self.mount_a.run_shell(["ln", "subdir/subdirfile", "linkdir/link0"])

        # Test nothing -> remote transition
        self.mount_a.run_shell(["ln", "subdir/subdirfile", "linkdir/link1"])

        # Test remote -> inode transition
        self.mount_a.run_shell(["ln", "subdir/subdirfile", "linkdir/link2"])
        self.mount_a.run_shell(["rm", "-f", "linkdir/link2"])
        self.mount_a.run_shell(["touch", "linkdir/link2"])

        # Test remote -> diff remote transition
        self.mount_a.run_shell(["ln", "subdir/subdirfile", "linkdir/link3"])
        self.mount_a.run_shell(["rm", "-f", "linkdir/link3"])
        self.mount_a.run_shell(["ln", "rootfile", "linkdir/link3"])

        # Test an empty directory
        self.mount_a.run_shell(["mkdir", "subdir/subsubdir"])
        self.mount_a.run_shell(["sync"])

        # Before we unmount, make a note of the inode numbers, later we will
        # check that they match what we recover from the journal
        rootfile_ino = self.mount_a.path_to_ino("rootfile")
        subdir_ino = self.mount_a.path_to_ino("subdir")
        linkdir_ino = self.mount_a.path_to_ino("linkdir")
        subdirfile_ino = self.mount_a.path_to_ino("subdir/subdirfile")
        subsubdir_ino = self.mount_a.path_to_ino("subdir/subsubdir")

        self.mount_a.umount_wait()

        # Stop the MDS
        self.fs.fail()

        # Now, the journal should contain the operations, but the backing
        # store shouldn't
        with self.assertRaises(ObjectNotFound):
            self.fs.list_dirfrag(subdir_ino)
        self.assertEqual(self.fs.list_dirfrag(ROOT_INO), [])

        # Execute the dentry recovery, this should populate the backing store
        self.fs.journal_tool(['event', 'recover_dentries', 'list'], 0)

        # Dentries in ROOT_INO are present
        self.assertEqual(sorted(self.fs.list_dirfrag(ROOT_INO)), sorted(['rootfile_head', 'subdir_head', 'linkdir_head']))
        self.assertEqual(self.fs.list_dirfrag(subdir_ino), ['subdirfile_head', 'subsubdir_head'])
        self.assertEqual(sorted(self.fs.list_dirfrag(linkdir_ino)),
                         sorted(['link0_head', 'link1_head', 'link2_head', 'link3_head']))

        # Now check the MDS can read what we wrote: truncate the journal
        # and start the mds.
        self.fs.journal_tool(['journal', 'reset', '--yes-i-really-really-mean-it'], 0)
        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        # List files
        self.mount_a.mount_wait()

        # First ls -R to populate MDCache, such that hardlinks will
        # resolve properly (recover_dentries does not create backtraces,
        # so ordinarily hardlinks to inodes that happen not to have backtraces
        # will be invisible in readdir).
        # FIXME: hook in forward scrub here to regenerate backtraces
        proc = self.mount_a.run_shell(['ls', '-R'])
        self.mount_a.umount_wait()  # remount to clear client cache before our second ls
        self.mount_a.mount_wait()

        proc = self.mount_a.run_shell(['ls', '-R'])
        self.assertEqual(proc.stdout.getvalue().strip(),
                         dedent("""
                         .:
                         linkdir
                         rootfile
                         subdir

                         ./linkdir:
                         link0
                         link1
                         link2
                         link3

                         ./subdir:
                         subdirfile
                         subsubdir

                         ./subdir/subsubdir:
                         """).strip())

        # Check the correct inos were preserved by path
        self.assertEqual(rootfile_ino, self.mount_a.path_to_ino("rootfile"))
        self.assertEqual(subdir_ino, self.mount_a.path_to_ino("subdir"))
        self.assertEqual(subdirfile_ino, self.mount_a.path_to_ino("subdir/subdirfile"))
        self.assertEqual(subsubdir_ino, self.mount_a.path_to_ino("subdir/subsubdir"))

        # Check that the hard link handling came out correctly
        self.assertEqual(self.mount_a.path_to_ino("linkdir/link0"), subdirfile_ino)
        self.assertEqual(self.mount_a.path_to_ino("linkdir/link1"), subdirfile_ino)
        self.assertNotEqual(self.mount_a.path_to_ino("linkdir/link2"), subdirfile_ino)
        self.assertEqual(self.mount_a.path_to_ino("linkdir/link3"), rootfile_ino)

        # Create a new file, ensure it is not issued the same ino as one of the
        # recovered ones
        self.mount_a.run_shell(["touch", "afterwards"])
        new_ino = self.mount_a.path_to_ino("afterwards")
        self.assertNotIn(new_ino, [rootfile_ino, subdir_ino, subdirfile_ino])

        # Check that we can do metadata ops in the recovered directory
        self.mount_a.run_shell(["touch", "subdir/subsubdir/subsubdirfile"])

    def test_reset_trim(self):
        """
        That after forcibly resetting the journal with disaster recovery, the old
        journal objects must be trimmed when fs is back online to recover the size
        of metadata pool
        """

        self.fs.set_joinable(False) # no unintended failover

        # Create dirs
        self.mount_a.run_shell_payload("mkdir {alpha,bravo} && touch {alpha,bravo}/file")

        # Do some IO to create multiple journal objects
        self.mount_a.create_n_files("alpha/file", 5000)
        self.mount_a.create_n_files("bravo/file", 5000)

        # Stop (hard) the  MDS daemon
        self.fs.rank_fail(rank=0)

        # journal objects before reset
        objects = self.fs.radosmo(["ls"], stdout=StringIO()).strip().split("\n")
        journal_objs_before_reset = [
            o for o in objects
            if re.match(r"200\.[0-9A-Fa-f]{8}$", o) and o != "200.00000000"
        ]

        # Kill the mount as dentries isn't being recovered
        log.info("Killing mount, it's blocked on the MDS we killed")
        self.mount_a.kill()
        self.mount_a.kill_cleanup()

        # Run journal reset to validate it doesn't reset journal trim position
        self.fs.fail()
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)

        # It may have incorrect dir stats
        self.config_set('mds', 'mds_verify_scatter', 'false')
        self.config_set('mds', 'mds_debug_scatterstat', 'false')

        # Bring an MDS back online
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()

        # Create few more files to validate that fs is intact
        self.mount_a.run_shell_payload("mkdir dir1 && touch dir1/file_after_reset")
        self.mount_a.create_n_files("dir1/file_after_reset", 100)

        # Flush the journal to verify if the journal objects are trimmed
        self.fs.rank_asok(["flush", "journal"], rank=0)

        # journal objects after reset
        objects = self.fs.radosmo(["ls"], stdout=StringIO()).strip().split("\n")
        journal_objs_after_reset = [
            o for o in objects
            if re.match(r"200\.[0-9A-Fa-f]{8}$", o) and o != "200.00000000"
        ]

        # Validate that the journal flush has trimmed the old journal objects
        self.assertGreater(len(journal_objs_before_reset), len(journal_objs_after_reset))

    def test_reset_flush_before_session(self):
        """
        That the MDS replays its journal after a journal reset and a reset
        of the session table, when the log segment of the reset expired
        before the log segment of the first client session.
        """
        self.mount_a.run_shell_payload(
            "mkdir dir && echo a > dir/file1 && echo b > file2 && sync")
        self.mount_a.umount_wait()
        self.fs.rank_asok(["flush", "journal"], rank=0)

        # Reset the journal and the session table of rank 0
        self.fs.fail()
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.table_tool([f"{self.fs.name}:0", "reset", "session"])

        # It may have incorrect dir stats
        self.config_set('mds', 'mds_verify_scatter', 'false')
        self.addCleanup(self.config_rm, 'mds', 'mds_verify_scatter')
        self.config_set('mds', 'mds_debug_scatterstat', 'false')
        self.addCleanup(self.config_rm, 'mds', 'mds_debug_scatterstat')

        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()

        # Expire the segment of the reset before a client opens a session
        self.fs.rank_asok(["flush", "journal"], rank=0)

        # Journal a client session and an inode allocation in later segments
        self.mount_a.mount_wait()
        self.mount_a.run_shell_payload("echo c > file3 && sync")
        self.mount_a.umount_wait()

        # Replay the journal again
        self.fs.fail()
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons(timeout=120)
        self.assertEqual(self.fs.get_rank(rank=0)['state'], "up:active")
        stopped = [mds_id for mds_id, daemon in self.fs.mds_daemons.items()
                   if not daemon.running()]
        self.assertEqual(stopped, [])

        self.mount_a.mount_wait()
        out = self.mount_a.run_shell(["cat", "dir/file1", "file2", "file3"])
        self.assertEqual(out.stdout.getvalue().split(), ["a", "b", "c"])

    def test_cephfs_journal_tool_recover_dentries_with_huge_journal(self):
        """
        That after having a pile of unflushed dentries and mds crashed,
        invocation of `cephfs-journal-tool recover_dentries summary` can
        flush dentries into RADOS without getting consuming too much RSS
        or getting OOM killed.

        NOTE: this goes through 20 x 2500 iterations of 6 ops each (300K ops)
        which leaves around 1G of journal, i.e. about six batches for the
        --max-rss used below. recover_dentries only gets through some tens of
        journal events a second, so do not make this much bigger - with 20 x
        10000 iterations the tool alone ran for more than 5 hours.
        """

        # Register cleanup of the config_set so that a partial run can still
        # reset the state
        self.addCleanup(self.config_rm, 'mds', 'debug_mds')
        self.addCleanup(self.config_rm, 'mds', 'debug_ms')
        self.addCleanup(self.config_rm, 'mds', 'mds_cache_memory_limit')
        self.addCleanup(self.config_rm, 'mds', 'mds_log_max_segments')
        self.addCleanup(self.config_rm, 'mds', 'mds_log_warn_factor')
        self.addCleanup(self.config_rm, 'mds', 'mds_log_trim_upkeep_interval')
        self.addCleanup(self.config_rm, 'mds', 'mds_verify_scatter')
        self.addCleanup(self.config_rm, 'mds', 'mds_debug_scatterstat')

        # debugging can be too slow given how long the file names are being
        # used in the test case therefore turn off the mds
        self.config_set('mds', 'debug_mds', '0')
        self.config_set('mds', 'debug_ms', '0')

        # We do not want any unintended failover
        self.fs.set_joinable(False)

        # Set the MDS cache limit to 32GiB
        self.config_set('mds', 'mds_cache_memory_limit', '34359738368')

        # 100K segments limit is more than enough for 60M metadata ops
        # with mds_log_events_per_segment being 1024 (default)
        self.config_set('mds', 'mds_log_max_segments', '100000')

        # eases generating heath warnings
        self.config_set('mds', 'mds_log_warn_factor', '1')

        # Sleep trim() for a day
        self.config_set('mds', 'mds_log_trim_upkeep_interval', '86400')

        # Clutter the journal
        self.mount_a.run_shell_payload(
            """
set -u
rm -rf w*
A200=$(printf 'A%.0s' {1..200})
X400=$(printf 'X%.0s' {1..400})
export A200 X400
for w in $(seq 0 19); do
(
    d="w${w}"
    mkdir -p "$d/a" "$d/b" "$d/c"
    for ((i = 0; i < 2500; i++)); do
        touch "$d/a/${A200}_f${i}"
        ln "$d/a/${A200}_f${i}" "$d/b/${A200}_l${i}"
        mv "$d/b/${A200}_l${i}" "$d/c/${A200}_r${i}"
        ln "$d/a/${A200}_f${i}" "$d/c/${A200}_h${i}"
        mv "$d/a/${A200}_f${i}" "$d/b/${A200}_m${i}"
        setfattr -n user.chaos -v "$X400" "$d/b/${A200}_m${i}"
    done
) &
done
wait
""",timeout=43200)
        
        # kill the mds
        self.fs.rank_fail(rank=0)

        # Try to access files from the client
        blocked_ls = self.mount_a.run_shell(["ls", "w0/a"], wait=False)
        log.info("Sleeping to check ls is blocked...")
        time.sleep(60)
        self.assertFalse(blocked_ls.finished)
        self.mount_a.kill()
        self.mount_a.kill_cleanup()

        # flush dentries into RADOS
        self.fs.fail()
        result = self.fs.journal_tool(["event", "recover_dentries", "summary",
                                       "--max-rss", "524288000"], 0,
                                       quiet=True)
        log.info(f"recover_dentries result:\n{result}")

        # test dentries by truncating the journal
        self.fs.journal_tool(['journal', 'reset', '--yes-i-really-really-mean-it'], 0)
        
        # Dir stats maybe inconsistent post journal reset
        self.config_set('mds', 'mds_verify_scatter', 'false')
        self.config_set('mds', 'mds_debug_scatterstat', 'false')

        self.fs.set_joinable(True)
        status = self.fs.wait_for_daemons()
        self.assertEqual(len(list(self.fs.get_ranks(status=status))), 1)
        self.mount_a.mount_wait()
        # checking one of the dirs should be enough
        self.mount_a.run_shell(["ls", "w0"], wait=True)


    @for_teuthology # 308s
    def test_reset(self):
        """
        That after forcibly modifying the backing store, we can get back into
        a good state by resetting the MDSMap.

        The scenario is that we have two active MDSs, and we lose the journals.  Once
        we have completely lost confidence in the integrity of the metadata, we want to
        return the system to a single-MDS state to go into a scrub to recover what we
        can.
        """

        # Set max_mds to 2
        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()
        rank0_gid = self.fs.get_rank(rank=0, status=status)['gid']
        self.fs.set_joinable(False) # no unintended failover

        # Create a dir on each rank
        self.mount_a.run_shell_payload("mkdir {alpha,bravo} && touch {alpha,bravo}/file")
        self.mount_a.setfattr("alpha/", "ceph.dir.pin", "0")
        self.mount_a.setfattr("bravo/", "ceph.dir.pin", "1")

        # Ensure the pinning has taken effect and the /bravo dir is now
        # migrated to rank 1.
        self._wait_subtrees([('/bravo', 1), ('/alpha', 0)], rank=0, status=status)

        # Do some IO (this should be split across ranks according to
        # the rank-pinned dirs)
        self.mount_a.create_n_files("alpha/file", 1000)
        self.mount_a.create_n_files("bravo/file", 1000)

        # Flush the journals so that we have some backing store data
        # belonging to one MDS, and some to the other MDS.
        self.fs.rank_asok(["flush", "journal"], rank=0)
        self.fs.rank_asok(["flush", "journal"], rank=1)

        # Stop (hard) the second MDS daemon
        self.fs.rank_fail(rank=1)

        # Wipe out the tables for MDS rank 1 so that it is broken and can't start
        # (this is the simulated failure that we will demonstrate that the disaster
        #  recovery tools can get us back from)
        self.fs.erase_metadata_objects(prefix="mds1_")

        # Try to access files from the client
        blocked_ls = self.mount_a.run_shell(["ls", "-R"], wait=False)

        # Check that this "ls -R" blocked rather than completing: indicates
        # it got stuck trying to access subtrees which were on the now-dead MDS.
        log.info("Sleeping to check ls is blocked...")
        time.sleep(60)
        self.assertFalse(blocked_ls.finished)

        # This mount is now useless because it will depend on MDS rank 1, and MDS rank 1
        # is not coming back.  Kill it.
        log.info("Killing mount, it's blocked on the MDS we killed")
        self.mount_a.kill()
        self.mount_a.kill_cleanup()
        try:
            # Now that the mount is dead, the ls -R should error out.
            blocked_ls.wait()
        except (CommandFailedError, ConnectionLostError):
            # The ConnectionLostError case is for kernel client, where
            # killing the mount also means killing the node.
            pass

        # See that the second MDS will crash when it starts and tries to
        # acquire rank 1
        self.fs.set_joinable(True)

        # The daemon taking the damaged rank should start starting, then
        # restart back into standby after asking the mon to mark the rank
        # damaged.
        def is_marked_damaged():
            mds_map = self.fs.get_mds_map()
            return 1 in mds_map['damaged']

        self.wait_until_true(is_marked_damaged, 60)
        self.assertEqual(rank0_gid, self.fs.get_rank(rank=0)['gid'])

        # Now give up and go through a disaster recovery procedure
        self.fs.fail()
        # Invoke recover_dentries quietly, because otherwise log spews millions of lines
        self.fs.journal_tool(["event", "recover_dentries", "summary"], 0, quiet=True)
        self.fs.journal_tool(["event", "recover_dentries", "summary"], 1, quiet=True)
        self.fs.table_tool(["0", "reset", "session"])
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.erase_mds_objects(1)
        self.run_ceph_cmd('fs', 'reset', self.fs.name,
                          '--yes-i-really-mean-it')

        # Bring an MDS back online, mount a client, and see that we can walk the full
        # filesystem tree again
        self.fs.set_joinable(True) # redundant with `fs reset`
        status = self.fs.wait_for_daemons()
        self.assertEqual(len(list(self.fs.get_ranks(status=status))), 1)
        self.mount_a.mount_wait()
        self.mount_a.run_shell(["ls", "-R"], wait=True)

    def _journal_expire_pos(self, rank=0):
        """
        Return the expire position in the journal header of `rank` on disk.
        """
        # Give a new buffer: the default buffer of radosmo() keeps the
        # output of earlier calls.
        blob = self.fs.radosmo(["get", f"{0x200 + rank:x}.00000000", "-"],
                               stdout=BytesIO())
        header = json.loads(self.fs.dencoder("Journaler::Header", blob))
        return header['journal_header']['expire_pos']

    def _wait_root_flush(self, root, leaves, expire_pos):
        """
        Wait for the flush of the journal of rank 0 that follows a fragment
        operation on the root: the root inode object has a fragment tree
        with the leaves `leaves`, and the expire position of the journal of
        rank 0 is no longer `expire_pos`. The MDS starts this flush itself.
        """
        def flushed():
            on_disk = sorted(root.inode_object_leaves())
            pos = self._journal_expire_pos()
            log.info(f"root inode object: leaves {on_disk}; journal of rank 0: "
                     f"expire_pos {pos:#x} (before {expire_pos:#x})")
            return on_disk == sorted(leaves) and pos != expire_pos
        self.wait_until_true(flushed, timeout=60, period=2)

    def _wait_journal_flushed(self, rank):
        """
        Wait until no segment of the journal of `rank` expires, and the
        expire position of the journal header on disk is the expire
        position in the memory of the rank, with no change between two
        polls. Then the last flush of the rank ended and wrote the journal
        header. Call this when the last flush is queued already and starts
        with no delay (mds_flush_journal_after_root_fragment_interval is
        0): a flush takes much less time than the two polls.
        """
        last = []

        def flushed():
            mds_log = self.fs.rank_tell(["perf", "dump", "mds_log"],
                                        rank=rank)['mds_log']
            state = (mds_log['segexg'], mds_log['expos'],
                     self._journal_expire_pos(rank))
            log.info(f"journal of rank {rank}: expiring segments {state[0]}, "
                     f"expire_pos {state[1]:#x}, on disk {state[2]:#x}")
            done = state[0] == 0 and state[1] == state[2]
            result = done and last == [state]
            last[:] = [state] if done else []
            return result
        self.wait_until_true(flushed, timeout=60, period=2)

    def test_flush_after_root_fragment(self):
        """
        That the ranks flush their journals after a fragment operation on
        the root, with no other activity: after the split at the start of a
        drain of rank 0, and after the merge when the drain is cleared, the
        root inode object has the new fragment tree, and the journals of
        rank 0 and rank 1 have no event of the operation and no event of a
        dirfrag of the root that the operation replaced. The recovery tools
        read the root inode object and the journals.

        Rank 1 owns a pinned directory below the root, so it has a replica
        of the dirfrag of the root that holds the dentry of the directory.
        A subtree map has the path from each subtree to the root
        (EMetaBlob::TO_ROOT), so a subtree map of rank 1 has a lump of the
        dirfrag 0x1. The test flushes the journal of rank 1 after the pin:
        the new log segment starts with such a subtree map. The test checks
        that lump before the drain. Rank 1 flushes when it gets the notify
        of the split, so after the split its journal must have no lump of
        0x1. Rank 1 also flushes when it gets the notify of the merge and
        when its export of a dirfrag of the root ends. After the merge, its
        journal must have no import of a dirfrag of the root.

        The test checks the journals after the last flush of each rank.
        The flushes of a rank follow each other with no minimum interval,
        so that the last flush starts when the rank queues it.
        """
        FragmentedRoot.configure(self)
        self._set_mds_config('mds_flush_journal_after_root_fragment_interval', 0)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.assertEqual(root.inode_object_leaves(), ["0/0"])

        pinned = root.dirs[0]
        self.mount_a.setfattr(pinned, "ceph.dir.pin", "1")
        self.wait_until_true(
            lambda: any(s['dir']['path'] == f"/{pinned}" and s['auth_first'] == 1
                        for s in self._get_subtrees(rank=1, path=f"/{pinned}")),
            timeout=60, period=2)

        # Start a log segment on rank 1. Its subtree map has the pinned
        # directory and the path to the root.
        self.fs.rank_asok(["flush", "journal"], rank=1)
        self.mount_a.umount_wait()
        self.fs.fail()
        types, frags = self._journal_events(1)
        self.assertIn("0x1", frags)
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        expire_pos = self._journal_expire_pos()

        # Rank 0 splits the root and moves each dirfrag to rank 1. Rank 1
        # queues a flush when it gets the notify of the split.
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        leaves = [f['str'] for f in root.leaves]
        root.wait_dirfrags_on_rank(self, 1)
        self._wait_root_flush(root, leaves, expire_pos)
        self._wait_journal_flushed(1)

        self.mount_a.umount_wait()
        self.fs.fail()
        types, frags = self._journal_events(0)
        self.assertNotIn("FRAGMENT", types)
        self.assertNotIn("0x1", frags)
        types, frags = self._journal_events(1)
        self.assertNotIn("0x1", frags)

        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        expire_pos = self._journal_expire_pos()

        # The dirfrags come back to rank 0, and rank 0 merges them. Rank 1
        # queues its last flush when it gets the notify of the merge.
        self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        self.wait_until_true(
            lambda: [f['str'] for f in self.fs.dirfrag_leaves("/")] == ["0/0"],
            timeout=120, period=2)
        self._wait_root_flush(root, ["0/0"], expire_pos)
        self.wait_until_true(
            lambda: [f['str'] for f in
                     self.fs.dirfrag_leaves("/", rank=1)] == ["0/0"],
            timeout=60, period=2)
        self._wait_journal_flushed(1)

        self.fs.fail()
        types, frags = self._journal_events(0)
        self.assertNotIn("FRAGMENT", types)
        self.assertEqual(sorted(frags - {"0x1"}), [])
        types, frags = self._journal_events(1)
        self.assertNotIn("IMPORTSTART", types)
        self.assertEqual(sorted(frags - {"0x1"}), [])

        # The flushes removed the import and the export of the dirfrags of
        # the root from the journal of rank 1, so this restart does not
        # replay them. TestRootDirfragReplay tests that replay, with the
        # automatic flush off. The file system must start again.
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        root.validate(self)
        self.mount_a.run_shell(["sudo", "touch", "new_after_restart"])
        self.assertIn("new_after_restart", self.mount_a.ls(sudo=True))

    def _wait_inode_object_leaves(self, root, leaves, what, timeout=60):
        """
        Wait until the root inode object on disk has a fragment tree with
        the leaves `leaves`, at most `timeout` seconds, with no other
        activity.
        """
        start = time.time()

        def written():
            on_disk = sorted(root.inode_object_leaves())
            log.info(f"root inode object: leaves {on_disk}")
            return on_disk == sorted(leaves)
        self.wait_until_true(written, timeout=timeout, period=2)
        log.info(f"the root inode object has the fragment tree "
                 f"{time.time() - start:.1f}s after the {what}")

    def _wait_fragment_end(self, rank, counter, before):
        """
        Wait until the perf counter `counter` ("dir_split" or "dir_merge")
        of `rank` is more than `before`. The rank counts a fragment
        operation when it ends. Until then, the MDS refuses a new operation
        on the same dirfrags.
        """
        self.wait_until_true(
            lambda: self.fs.rank_tell(["perf", "dump", "mds"],
                                      rank=rank)['mds'][counter] > before,
            timeout=60, period=1)

    # Lines of the MDS log, at debug level 5, of an automatic journal flush
    # that waits for the end of the minimum interval, and of a queued flush
    # that does not start because the flush is off.
    DELAYED_FLUSH_LINE = "at the end of the minimum interval"
    NO_FLUSH_LINE = "no flush: mds_flush_journal_after_root_fragment is false"

    def _mds_log_count(self, rank, pattern):
        """
        Count the lines that match `pattern` in the log file of the MDS of
        `rank`. The daemon gives the path of its log file, because the path
        is not the same with teuthology and with vstart_runner.py.
        """
        name = self.fs.get_rank(rank=rank)['name']
        log_file = self.fs.rank_tell(['config', 'get', 'log_file'],
                                     rank=rank)['log_file']
        remote = self.fs.mon_manager.find_remote('mds', name)
        out = remote.run(args=['grep', '-c', pattern, log_file],
                         stdout=StringIO(), check_status=False)
        return int(out.stdout.getvalue().strip() or 0)

    def _mds_log_level(self, rank, level):
        """
        Make the MDS of `rank` write the lines of debug level `level` to
        its log file, if its level is lower. setUp() of the next test
        restarts the MDS daemons, which removes the setting.
        """
        value = self.fs.rank_tell(["config", "get", "debug_mds"],
                                  rank=rank)["debug_mds"]
        if int(value.split("/")[0]) < level:
            self.fs.rank_tell(["config", "set", "debug_mds", str(level)],
                              rank=rank)

    def test_flush_interval_after_root_fragment(self):
        """
        That a rank flushes its journal after a second fragment operation
        on the root also when the operation ends in the minimum interval
        between two automatic flushes
        (mds_flush_journal_after_root_fragment_interval). The default
        interval is more than 0, and the test sets it to 60 seconds, so
        that the merge ends in the interval also on a slow node. The rank
        splits the root, and merges it when the flush after the split is
        on disk: the flush after the merge waits for the end of the
        interval, and the root inode object has the final fragment tree at
        most the interval and 20 seconds after the end of the merge.
        """
        FragmentedRoot.configure(self)
        default = float(self.fs.get_config(
            "mds_flush_journal_after_root_fragment_interval",
            service_type="mds"))
        self.assertGreater(default, 0)
        interval = 60
        self._set_mds_config(
            'mds_flush_journal_after_root_fragment_interval', interval)
        self._mds_log_level(0, 5)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        delayed = self._mds_log_count(0, self.DELAYED_FLUSH_LINE)
        counters = self.fs.rank_tell(["perf", "dump", "mds"], rank=0)['mds']
        root.split()
        leaves = [f['str'] for f in root.leaves]
        self._wait_fragment_end(0, "dir_split", counters['dir_split'])
        # The flush after the split starts immediately, and its end starts
        # the interval.
        self._wait_inode_object_leaves(root, leaves, "split")
        self.fs.rank_tell(["dirfrag", "merge", "/", "0/0"], rank=0)
        self._wait_fragment_end(0, "dir_merge", counters['dir_merge'])
        self._wait_inode_object_leaves(root, ["0/0"], "merge",
                                       timeout=interval + 20)
        self.assertGreater(self._mds_log_count(0, self.DELAYED_FLUSH_LINE),
                           delayed, "no flush waited for the interval")

    def test_no_delayed_flush_after_option_off(self):
        """
        That a rank does not start a flush that waits for the end of the
        minimum interval when mds_flush_journal_after_root_fragment becomes
        false before that end. The rank splits the root, and merges it when
        the split ends. The flush after the merge waits for the end of the
        interval, and the test sets the option to false before that end.
        Then the rank logs that it starts no flush, and the root inode
        object keeps the fragment tree of the split.
        """
        FragmentedRoot.configure(self)
        interval = 90
        self._set_mds_config(
            'mds_flush_journal_after_root_fragment_interval', interval)
        self._mds_log_level(0, 5)
        # Keep all log segments: vstart_runner.py sets mds_log_max_segments
        # to 10, and the trim of a log segment writes the root inode and the
        # dirfrags of the root. "config set" of the MDS has priority over the
        # configuration file.
        self.fs.rank_tell(["config", "set", "mds_log_max_segments",
                           "100000"])

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        delayed = self._mds_log_count(0, self.DELAYED_FLUSH_LINE)
        no_flush = self._mds_log_count(0, self.NO_FLUSH_LINE)
        counters = self.fs.rank_tell(["perf", "dump", "mds"], rank=0)['mds']
        root.split()
        leaves = [f['str'] for f in root.leaves]
        self._wait_fragment_end(0, "dir_split", counters['dir_split'])
        # The flush after the split starts immediately, and its end starts
        # the interval. The flush writes the root inode object before it
        # ends, so the interval starts at most one poll before the test
        # sees the tree.
        self._wait_inode_object_leaves(root, leaves, "split")
        split_written = time.time()

        self.fs.rank_tell(["dirfrag", "merge", "/", "0/0"], rank=0)
        self._wait_fragment_end(0, "dir_merge", counters['dir_merge'])
        self.wait_until_true(
            lambda: self._mds_log_count(0, self.DELAYED_FLUSH_LINE) > delayed,
            timeout=30, period=1)
        self._set_mds_config('mds_flush_journal_after_root_fragment', 'false')
        # The option must be off before the end of the interval
        self.assertLess(time.time() - split_written, interval - 5)

        self.wait_until_true(
            lambda: self._mds_log_count(0, self.NO_FLUSH_LINE) > no_flush,
            timeout=interval + 10, period=2)
        self.assertEqual(sorted(root.inode_object_leaves()), sorted(leaves))

    def test_flush_after_root_fragment_other_rank(self):
        """
        That the root inode object gets the new fragment tree, with no
        other activity, when rank 1 splits a dirfrag of the root that it
        owns, and when rank 1 merges it again. Rank 0 gathers the change of
        the fragment tree from rank 1, journals it, and flushes its
        journal.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()

        # Rank 0 splits the root and moves each dirfrag to rank 1
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        leaves = [f['str'] for f in root.leaves]
        root.wait_dirfrags_on_rank(self, 1)
        self._wait_inode_object_leaves(root, leaves, "split of rank 0")

        def rank_1_leaves():
            return sorted(f['str'] for f in self.fs.dirfrag_leaves("/", rank=1))

        counters = self.fs.rank_tell(["perf", "dump", "mds"], rank=1)['mds']
        frag = leaves[0]
        self.fs.rank_tell(["dirfrag", "split", "/", frag, "1"], rank=1)
        self._wait_fragment_end(1, "dir_split", counters['dir_split'])
        split = rank_1_leaves()
        self.assertEqual(len(split), len(leaves) + 1)
        self.assertNotIn(frag, split)
        self._wait_inode_object_leaves(root, split, "split of rank 1")

        self.fs.rank_tell(["dirfrag", "merge", "/", frag], rank=1)
        self._wait_fragment_end(1, "dir_merge", counters['dir_merge'])
        self.assertEqual(rank_1_leaves(), sorted(leaves))
        self._wait_inode_object_leaves(root, leaves, "merge of rank 1")
        root.validate(self)

    def test_recover_dentries_fragmented_root(self):
        """
        That "recover_dentries" writes the entries of a fragmented root from
        the journal into the dirfrag objects of the root, and that after a
        journal reset and "scan_links" the MDS opens each dirfrag of the
        root and each entry is in the root.
        """
        FragmentedRoot.configure(self)
        self.fs.set_joinable(False) # no unintended failover
        # Keep all log segments: vstart_runner.py sets mds_log_max_segments
        # to 10, and the trim of a log segment writes the root inode and the
        # dirfrags of the root. "config set" of the MDS has priority over the
        # configuration file.
        self.fs.rank_tell(["config", "set", "mds_log_max_segments",
                           "100000"])

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        expire_pos = self._journal_expire_pos()
        root.split()

        # Wait for the flush of the journal that the MDS starts after the
        # split. Until this flush, the journal has the events from before
        # the split, with entries for the dirfrag 0/0 of the root.
        # recover_dentries would write these entries into the object
        # 1.00000000, which is not a leaf. The tool does not correct this
        # case.
        self._wait_root_flush(root, [f['str'] for f in root.leaves], expire_pos)

        # These entries are only in the journal
        root2 = FragmentedRoot(self.fs, self.mount_a, prefix="fr2")
        root2.write()
        self.mount_a.umount_wait()
        self.fs.fail()
        on_disk = root2.leaf_of(root2.leaf_entries(root.leaves))
        log.info(f"entries in the journal on disk before recover_dentries: {on_disk}")
        self.assertNotEqual(sorted(on_disk.keys()), sorted(root2.names))

        self.fs.journal_tool(["event", "recover_dentries", "summary"], 0, quiet=True)
        self.assertEqual(self.fs.list_dirfrag(ROOT_INO), [])
        out = self.fs.radosmo(["getomapheader", "1.00000000"], stdout=StringIO())
        self.assertRegex(out, r"header \(0 bytes\)")
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.table_tool(["0", "reset", "session"])
        self.fs.data_scan(["scan_links"])

        # It may have incorrect dir stats
        self.config_set('mds', 'mds_verify_scatter', 'false')
        self.config_set('mds', 'mds_debug_scatterstat', 'false')

        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in root.leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root2.validate(self)
        root.check_new_files(self)

    def test_recover_dentries_root_fragtree_in_journal(self):
        """
        That "recover_dentries" writes the fragment tree of the root from the
        journal into the root inode object, and that after a journal reset
        the MDS opens each dirfrag of a fragmented root.

        This test protects the part of recover_dentries that writes the root
        inode. The MDS does not flush its journal after the split here
        (mds_flush_journal_after_root_fragment is false), so the fragment
        tree of the split is only in the journal when the file system fails.
        A rank that fails before the automatic flush ends leaves this state.
        In test_recover_dentries_fragmented_root the automatic flush writes
        the root inode object before the tool runs.
        """
        FragmentedRoot.configure(self)
        self.config_set('mds', 'mds_flush_journal_after_root_fragment', 'false')
        self.addCleanup(self.config_rm, 'mds',
                        'mds_flush_journal_after_root_fragment')
        self.fs.set_joinable(False) # no unintended failover
        # Keep all log segments: vstart_runner.py sets mds_log_max_segments
        # to 10, and the trim of a log segment writes the root inode and the
        # dirfrags of the root. "config set" of the MDS has priority over the
        # configuration file.
        self.fs.rank_tell(["config", "set", "mds_log_max_segments",
                           "100000"])

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        leaves = sorted(f['str'] for f in root.leaves)
        # One file after the split. The fsync() before the close puts the
        # cap update with the size of the file into the journal, in a lump
        # of a leaf of the split: recover_dentries must apply it.
        after_split = "fr_after_split"
        self.mount_a.run_shell_payload(
            f"echo {after_split} | dd of={after_split} conv=fsync status=none")
        self.mount_a.umount_wait()

        # Do not flush the journal: the fragment tree of the root is only in
        # the journal
        self.fs.fail()
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        self.fs.journal_tool(["event", "recover_dentries", "summary"], 0, quiet=True)
        self.assertEqual(sorted(root.inode_object_leaves()), leaves)
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.table_tool(["0", "reset", "session"])

        # It may have incorrect dir stats
        self.config_set('mds', 'mds_verify_scatter', 'false')
        self.config_set('mds', 'mds_debug_scatterstat', 'false')

        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")), leaves)
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        out = self.mount_a.run_shell(["sudo", "cat", after_split])
        self.assertEqual(out.stdout.getvalue(), f"{after_split}\n")
        root.check_new_files(self)

    def test_reset_fragmented_root(self):
        """
        That the recovery procedure for all ranks gives a file system in
        which each entry of a fragmented root is reachable, when another rank
        owned the dirfrags of the root and its journal held entries of the
        root.

        The procedure: recover_dentries and journal reset for each rank, a
        reset of the session tables, and "fs reset".
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        self._keep_log_segments()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()

        # Rank 0 drains: it moves each dirfrag of the root to rank 1
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        root.wait_dirfrags_on_rank(self, 1)

        # These entries go to the journal of rank 1
        root2 = FragmentedRoot(self.fs, self.mount_a, prefix="fr2")
        root2.write()
        self.mount_a.umount_wait()
        self.fs.fail()

        on_disk = root2.leaf_of(root2.leaf_entries(root.leaves))
        log.info(f"entries of rank 1 on disk before recover_dentries: {on_disk}")
        self.assertNotEqual(sorted(on_disk.keys()), sorted(root2.names))

        # Invoke recover_dentries quietly, because otherwise log spews millions of lines
        self.fs.journal_tool(["event", "recover_dentries", "summary"], 0, quiet=True)
        self.fs.journal_tool(["event", "recover_dentries", "summary"], 1, quiet=True)
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)
        self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 1)
        self.fs.table_tool(["all", "reset", "session"])
        self.run_ceph_cmd('fs', 'reset', self.fs.name, '--yes-i-really-mean-it')
        FragmentedRoot.check_compat(self, self.fs)

        # It may have incorrect dir stats
        self.config_set('mds', 'mds_verify_scatter', 'false')
        self.config_set('mds', 'mds_debug_scatterstat', 'false')

        self.fs.set_joinable(True) # redundant with `fs reset`
        status = self.fs.wait_for_daemons()
        self.assertEqual(len(list(self.fs.get_ranks(status=status))), 1)
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in root.leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root2.validate(self)
        root.check_new_files(self)

    def test_reset_root_rank_fragmented_root(self):
        """
        That after a journal reset of rank 0 only, rank 1 keeps each dirfrag
        of a fragmented root that its intact journal claims, and that the
        file system starts again after that.

        After the reset, rank 0 and rank 1 claim the same dirfrags. The
        claim of rank 1 wins on each rank, and rank 0 records in its journal
        that it gives up its claim. The second restart replays the journals
        again: the subtree maps in the journal of each rank must agree with
        the replayed cache.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        root.wait_dirfrags_on_rank(self, 1)

        self._debug_subtrees()
        self._keep_log_segments()
        self._stop_root_journal_flush()
        with self.assert_cluster_log(self._give_up_line(1, len(root.leaves))):
            self._reset_journals([0])
        self._wait_root_dirfrags_agree([0, 1], len(root.leaves), only=1)
        self._check_rank_0_exported_nothing()
        self._check_root(root)

        log.info("start the file system again after the reset")
        self._restart([root],
                      before_start=self._check_give_up_events(len(root.leaves)))
        self._wait_root_dirfrags_agree([0, 1], len(root.leaves), only=1)
        self._check_rank_0_exported_nothing()

    def test_reset_root_rank_unflushed_journal(self):
        """
        That a journal reset of rank 0 only keeps the changes that are only
        in the journal of rank 1, when rank 1 owns the dirfrags of a
        fragmented root: new entries of the root and the sizes of new
        files. No recover_dentries runs. After the procedure of the
        documentation (a repair scrub of the root), the stats of the root
        agree with the tree, and a second scrub finds no error.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        root.wait_dirfrags_on_rank(self, 1)
        self.fs.rank_tell(["flush", "journal"], rank=1)

        # These entries, and the sizes of the files, go to the journal of
        # rank 1 only: no rank flushes its journal after this.
        root2 = FragmentedRoot(self.fs, self.mount_a, prefix="fr2")
        root2.write()

        def check_on_disk():
            on_disk = root2.leaf_of(root2.leaf_entries(root.leaves))
            log.info(f"entries of rank 1 on disk before the reset: "
                     f"{len(on_disk)} of {len(root2.names)}: {on_disk}")
            self.assertNotEqual(sorted(on_disk.keys()), sorted(root2.names))

        with self.assert_cluster_log(self._give_up_line(1, len(root.leaves))):
            self._reset_journals([0], flush=False, before_reset=check_on_disk)
        self._wait_root_dirfrags_agree([0, 1], len(root.leaves), only=1)
        self._check_rank_0_exported_nothing()
        self.mount_a.mount_wait()
        root.validate(self)
        root2.validate(self)

        # The reset drops the changes of the stats of the root that only
        # the journal of rank 0 has. When rank 0 gathers the scatter locks
        # of the root, it finds the errors, logs "unmatched fragstat" and
        # "inconsistent rstat" for the root, and corrects the stats. This
        # can occur before the repair scrub, so the test does not assert
        # the stats before the scrub. The repair scrub is the procedure of
        # the documentation. The test checks the final stats, and that a
        # second scrub finds no error.
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        before = {key: self.mount_a.getfattr(".", key, sudo=True)
                  for key in ("ceph.dir.entries", "ceph.dir.files",
                              "ceph.dir.subdirs", "ceph.dir.rfiles",
                              "ceph.dir.rsubdirs", "ceph.dir.rentries")}
        log.info(f"stats of the root before the repair scrub: {before}")
        root.scrub(self)
        self._check_root_stats([root, root2])
        with self.assert_cluster_log("Scrub error on", present=False):
            out = self.fs.run_scrub(["start", "/", "recursive"])
            self.assertEqual(out["return_code"], 0)
            self.assertTrue(self.fs.wait_until_scrub_complete(
                tag=out["scrub_tag"], sleep=5))
        for rank in (0, 1):
            self.assertEqual(self.fs.rank_tell(["damage", "ls"], rank=rank),
                             [])

    def _check_old_inode_object(self, root, saved):
        """
        Reset the journal of rank 0 only, after the copy `saved` of the root
        inode object is written back as the root inode object. Its fragment
        tree does not agree with the dirfrags of rank 1. Check that rank 1
        keeps each dirfrag of the root, that the two ranks have the fragment
        tree of rank 1, that rank 0 writes that tree to the root inode
        object, and that the file system starts again.

        In the resolve, rank 0 splits or merges its dirfrags of the root in
        memory to make the dirfrags that rank 1 claims, and gives them up.
        When it is active, it journals the root inode with the new fragment
        tree and flushes its journal, with no other activity.
        """
        leaves = sorted(f['str'] for f in root.leaves)

        def write_back():
            self.fs.radosm(["cp", saved, "1.00000000.inode"])
            self.fs.radosm(["rm", saved])
            log.info(f"root inode object written back: leaves "
                     f"{root.inode_object_leaves()}, leaves of rank 1: {leaves}")

        self._debug_subtrees()
        with self.assert_cluster_log(self._give_up_line(1, len(leaves))):
            self._reset_journals([0], before_reset=write_back)
        self._wait_inode_object_leaves(
            root, leaves, "start of the ranks after the reset", timeout=30)
        self._wait_root_dirfrags_agree([0, 1], len(leaves), only=1)
        self._check_rank_0_exported_nothing()
        for rank in (0, 1):
            self.assertEqual(
                sorted(f['str'] for f in self.fs.dirfrag_leaves("/", rank=rank)),
                leaves)
        self._check_root(root)

        # The flush of rank 0 removed the reset and the EXPORT events of the
        # give-up from its journal: this restart replays a journal that
        # starts after them.
        def check_journal():
            types, _ = self._journal_events(0)
            self.assertNotIn("RESETJOURNAL", types)
            self.assertNotIn("EXPORT", types)
        log.info("start the file system again after the reset")
        self._restart([root], before_start=check_journal)
        self._wait_root_dirfrags_agree([0, 1], len(leaves), only=1)

    def test_reset_root_rank_inode_object_before_split(self):
        """
        That a journal reset of rank 0 only, with a root inode object from
        before the split of the root, keeps each dirfrag of the root on
        rank 1. Rank 0 claims the dirfrag 0/0. It must not merge the
        dirfrags of rank 1.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        # Write the statistics of the workload to the root inode object
        # first. With the statistics of an empty root, the client takes the
        # root as empty and complete, and does not read the entries.
        self.fs.rank_tell(["flush", "journal"], rank=0)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        saved = "saved_root_inode"
        self.fs.radosm(["cp", "1.00000000.inode", saved])

        # Rank 0 splits the root and moves each dirfrag to rank 1
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        root.wait_dirfrags_on_rank(self, 1)

        self._check_old_inode_object(root, saved)

    def test_reset_root_rank_inode_object_more_leaves(self):
        """
        That a journal reset of rank 0 only, with a root inode object that
        has more leaves than the fragment tree of rank 1, keeps each dirfrag
        of the root on rank 1. Rank 0 claims dirfrags inside a dirfrag of
        rank 1. It must not split the dirfrags of rank 1.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        leaves = [f['str'] for f in root.leaves]
        root.wait_dirfrags_on_rank(self, 1)
        self._wait_inode_object_leaves(root, leaves, "split of rank 0")

        # Rank 1 splits a dirfrag of the root, and merges it again. Keep a
        # copy of the root inode object with the split dirfrag.
        counters = self.fs.rank_tell(["perf", "dump", "mds"], rank=1)['mds']
        frag = leaves[0]
        self.fs.rank_tell(["dirfrag", "split", "/", frag, "1"], rank=1)
        self._wait_fragment_end(1, "dir_split", counters['dir_split'])
        split = sorted(f['str'] for f in self.fs.dirfrag_leaves("/", rank=1))
        self.assertEqual(len(split), len(leaves) + 1)
        self._wait_inode_object_leaves(root, split, "split of rank 1")
        saved = "saved_root_inode"
        self.fs.radosm(["cp", "1.00000000.inode", saved])

        self.fs.rank_tell(["dirfrag", "merge", "/", frag], rank=1)
        self._wait_fragment_end(1, "dir_merge", counters['dir_merge'])
        self._wait_inode_object_leaves(root, leaves, "merge of rank 1")

        self._check_old_inode_object(root, saved)

    def test_reset_root_rank_fail_before_tree_write(self):
        """
        That after a journal reset of rank 0 only, with a root inode object
        from before the split of the root, rank 0 writes the fragment tree
        of rank 1 to the root inode object also when rank 0 fails again
        before it writes the tree. At the next start, rank 0 makes the
        dirfrags of rank 1 in the replay of its EXPORT events, and the
        resolve finds no change of the fragment tree. The EXPORT events
        must mark the fragment tree of the root dirty again.

        Rank 0 must not write the tree before the second failure. Only
        Locker::scatter_writebehind() journals the root inode with the new
        tree, and only a nudge of the dirfragtree lock starts it:
        - Locker::scatter_tick() nudges no lock while
          mds_scatter_nudge_interval is larger than the time of the test.
        - LogSegment::try_to_expire() nudges the lock, but rank 0 keeps
          all log segments, and nothing flushes its journal.
        - No client uses the file system until the second start.
        The test checks the journal of rank 0 and the root inode object
        before the second start.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        self._keep_log_segments()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        # See test_reset_root_rank_inode_object_before_split()
        self.fs.rank_tell(["flush", "journal"], rank=0)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        saved = "saved_root_inode"
        self.fs.radosm(["cp", "1.00000000.inode", saved])

        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        leaves = sorted(f['str'] for f in root.leaves)
        root.wait_dirfrags_on_rank(self, 1)

        def write_back():
            self.fs.radosm(["cp", saved, "1.00000000.inode"])
            self.fs.radosm(["rm", saved])

        self._debug_subtrees()
        self._set_mds_config('mds_scatter_nudge_interval', 100000)
        with self.assert_cluster_log(self._give_up_line(1, len(leaves))):
            self._reset_journals([0], before_reset=write_back)
        self._wait_root_dirfrags_agree([0, 1], len(leaves), only=1)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])

        log.info("fail rank 0 again before it writes the fragment tree")
        self.fs.fail()
        types, _ = self._journal_events(0)
        self.assertIn("RESETJOURNAL", types)
        self.assertEqual(types.count("EXPORT"), len(leaves))
        self.assertNotIn("UPDATE", types)
        self.assertEqual(root.inode_object_leaves(), ["0/0"])

        self._set_mds_config('mds_scatter_nudge_interval', None)
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        self._wait_inode_object_leaves(
            root, leaves, "second start after the reset", timeout=30)
        self._wait_root_dirfrags_agree([0, 1], len(leaves), only=1)
        self._check_root(root)

    def test_reset_all_ranks_fragmented_root(self):
        """
        That after a journal reset of all ranks, without "fs reset", rank 0
        owns each dirfrag of a fragmented root that rank 1 owned before the
        reset, and that the root stays split: no dirfrag of the root comes
        back to rank 0 by an import, so rank 0 does not merge the root.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        root.wait_dirfrags_on_rank(self, 1)

        # Clear the drain while the file system is down, so that rank 0
        # keeps the dirfrags that it claims after the reset.
        self._reset_journals([0, 1], clear_drain=True)
        self._wait_root_dirfrags_agree([0, 1], len(root.leaves), only=0)
        # Wait for more than two ticks of rank 0: the root stays split
        tick = float(self.fs.get_config("mds_tick_interval",
                                        service_type="mds"))
        time.sleep(2 * tick + 2)
        self.assertEqual(sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
                         sorted(f['str'] for f in root.leaves))
        self._check_root(root)

    def _check_p_files(self):
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 10); do test $(sudo cat p/f$i) = $i || "
            "exit 1; done")

    def test_reset_all_ranks_root_rank_subtree_below_other_rank(self):
        """
        That a journal reset of all ranks recovers the state of a limit of
        the reset of rank 0 only: rank 0 owns the subtree /p below a dirfrag
        of the root that rank 1 keeps. After a reset of rank 0 only, no rank
        owns /p, and the MDS of rank 1 fails in up:rejoin. After the reset
        of all ranks, rank 0 owns each dirfrag of the root, the files of /p
        are readable, and the file system starts again.

        A "quiesce path" request on rank 1 holds the root dirfrag that has
        the dentry "p" on rank 1 after "fs clear-drain": the request is for
        a directory of the workload in the same dirfrag, and
        Migrator::export_dir() refuses a dirfrag on the path of a quiesce
        root. The other dirfrags of the root go back to rank 0. The fail of
        the file system for the reset ends the request.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        self.mount_a.run_shell_payload(
            "mkdir p && for i in $(seq 1 10); do echo $i > p/f$i; done")
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        root.wait_dirfrags_on_rank(self, 1)

        # Rank 1 keeps the dirfrag of the root that has "p" after the
        # clear-drain, and /p goes to rank 0
        held = self._root_frag_of(1, "p")
        self.assertIsNotNone(held, "the dentry 'p' is not in a root dirfrag "
                                   "of rank 1")
        hold = next((d for d in root.dirs
                     if self._root_frag_of(1, d) == held), None)
        self.assertIsNotNone(hold, f"no directory of the workload is in "
                                   f"the root dirfrag {held} of 'p'")
        op = self.fs.rank_tell(["quiesce", "path", f"/{hold}", "--await"],
                               rank=1)
        log.info(f"quiesce of /{hold}: {op}")
        # "--await" replies when the quiesce is complete or failed
        self.assertEqual(op['op']['result'], 0, f"quiesce of /{hold}: {op}")
        self.assertIn(op['op']['flag_point'],
                      ("quiesce complete",
                       "quiesce complete for non-auth tree"),
                      f"quiesce of /{hold}: {op}")
        self.assertEqual(op['state']['failed'], [],
                         f"quiesce of /{hold}: {op}")
        self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        # Migrator::export_dir() refuses the export with no error while
        # rank 1 has an MDSMap in which rank 0 drains
        epoch = self.fs.status()['epoch']
        self.wait_until_true(
            lambda: self.fs.rank_tell(["status"], rank=1)['mdsmap_epoch']
            >= epoch, timeout=30, period=0.5)
        self.fs.rank_tell(["export", "dir", "/p", "0"], rank=1)

        def p_on_rank_0():
            for rank in (0, 1):
                subtrees = self._get_subtrees(rank=rank, path="/p")
                if not any(s['dir']['path'] == "/p" and
                           s['auth_first'] == 0 and s['auth_second'] == -2
                           for s in subtrees):
                    return False
            return True
        self.wait_until_true(p_on_rank_0, timeout=60, period=2)
        others = sorted(self._dirfrag_name(leaf) for leaf in root.leaves
                        if self._dirfrag_name(leaf) != held)
        self.wait_until_true(
            lambda: self._root_dirfrag_owners([0, 1]) ==
            {**{f: 0 for f in others}, held: 1}, timeout=120, period=2)

        self._reset_journals([0, 1])
        self._check_daemons_running()
        self._wait_root_dirfrags_agree([0, 1], len(root.leaves), only=0)
        self._check_root(root)
        self._check_p_files()

        log.info("start the file system again after the reset")
        self._restart([root])
        self._check_daemons_running()
        self._wait_root_dirfrags_agree([0, 1], len(root.leaves), only=0)
        self._check_p_files()

    def test_reset_root_rank_after_clear_drain(self):
        """
        That a journal reset of rank 0 only is possible after "fs
        clear-drain", when rank 0 owns the root again: the state in which
        disaster-recovery-experts.rst calls this reset safe. Rank 1 owns
        the pinned directory /p, and its journal is intact. After the reset,
        rank 0 owns the root as one dirfrag, and each entry is there. Rank 0
        also takes /p in up:resolve: disaster-recovery-experts.rst gives
        this limit. The export pin then moves /p to rank 1 again. After a
        second start, rank 1 owns /p and each entry is there.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.mount_a.run_shell_payload(
            "mkdir p && for i in $(seq 1 10); do echo $i > p/f$i; done")
        self.mount_a.setfattr("p", "ceph.dir.pin", "1")
        self._wait_subtrees([('/p', 1)], rank=1, path='/p')

        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        root.wait_dirfrags_on_rank(self, 1)
        self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        self.wait_until_true(
            lambda: [f['str'] for f in self.fs.dirfrag_leaves("/")] == ["0/0"],
            timeout=120, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        self._wait_root_dirfrags_agree([0, 1], 1, only=0)
        self._wait_subtrees([('/p', 1)], rank=1, path='/p')

        self._reset_journals([0])
        self._check_daemons_running()
        self._wait_root_dirfrags_agree([0, 1], 1, only=0)
        # The journal of rank 0 has no subtree /p after the reset. Rank 0
        # claims the root with no bounds in up:resolve, and rank 1 gives /p
        # to rank 0. This is the documented limit of a reset of rank 0
        # only: a correction of the limit must change this test and the
        # document together.
        self.assertEqual(self._get_subtrees(rank=1, path='/p'), [])
        self._check_root(root)
        self._check_p_files()
        # The client loaded the inode of /p, and its export pin applies.
        self._wait_subtrees([('/p', 1)], rank=1, path='/p', timeout=60)

        log.info("start the file system again after the reset")
        self._restart([root])
        self._check_daemons_running()
        self._wait_root_dirfrags_agree([0, 1], 1, only=0)
        self._check_p_files()
        self._wait_subtrees([('/p', 1)], rank=1, path='/p', timeout=60)

    def test_table_tool(self):
        self.mount_a.run_shell(["touch", "foo"])
        self.fs.rank_asok(["flush", "journal"])

        log.info(self.fs.table_tool(["all", "show", "inode"]))
        log.info(self.fs.table_tool(["all", "show", "snap"]))
        log.info(self.fs.table_tool(["all", "show", "session"]))

        # Inode table should always be the same because initial state
        # and choice of inode are deterministic.
        # Should see one inode consumed
        self.assertEqual(
            json.loads(self.fs.table_tool(["all", "show", "inode"])),
            {"0": {
                "data": {
                    "version": 2,
                    "inotable": {
                        "projected_free": [
                            {"start": 1099511628777,
                             "len": 1099511626775}],
                        "free": [
                            {"start": 1099511628777,
                             "len": 1099511626775}]}},
                "result": 0}}

        )

        # Should see one session
        session_data = json.loads(self.fs.table_tool(
            ["all", "show", "session"]))
        self.assertEqual(len(session_data["0"]["data"]["sessions"]), 1)
        self.assertEqual(session_data["0"]["result"], 0)

        # Should see no snaps
        self.assertEqual(
            json.loads(self.fs.table_tool(["all", "show", "snap"])),
            {"version": 1,
             "snapserver": {"last_snap": 1,
                            "last_created": 1,
                            "last_destroyed": 1,
                            "pending_noop": [],
                            "snaps": [],
                            "need_to_purge": {},
                            "pending_update": [],
                            "pending_destroy": []},
             "result": 0}
        )

        # Reset everything
        for table in ["session", "inode", "snap"]:
            self.fs.table_tool(["all", "reset", table])

        log.info(self.fs.table_tool(["all", "show", "inode"]))
        log.info(self.fs.table_tool(["all", "show", "snap"]))
        log.info(self.fs.table_tool(["all", "show", "session"]))

        # Should see 0 sessions
        session_data = json.loads(self.fs.table_tool(
            ["all", "show", "session"]))
        self.assertEqual(len(session_data["0"]["data"]["sessions"]), 0)
        self.assertEqual(session_data["0"]["result"], 0)

        # Should see entire inode range now marked free
        self.assertEqual(
            json.loads(self.fs.table_tool(["all", "show", "inode"])),
            {"0": {"data": {"version": 1,
                            "inotable": {"projected_free": [
                                {"start": 1099511627776,
                                 "len": 1099511627776}],
                                 "free": [
                                    {"start": 1099511627776,
                                    "len": 1099511627776}]}},
                   "result": 0}}
        )

        # Should see no snaps
        self.assertEqual(
            json.loads(self.fs.table_tool(["all", "show", "snap"])),
            {"version": 1,
             "snapserver": {"last_snap": 1,
                            "last_created": 1,
                            "last_destroyed": 1,
                            "pending_noop": [],
                            "snaps": [],
                            "need_to_purge": {},
                            "pending_update": [],
                            "pending_destroy": []},
             "result": 0}
        )

    def test_table_tool_take_inos(self):
        initial_range_start = 1099511627776
        initial_range_len = 1099511627776
        # Initially a completely clear range
        self.assertEqual(
            json.loads(self.fs.table_tool(["all", "show", "inode"])),
            {"0": {"data": {"version": 0,
                            "inotable": {"projected_free": [
                                {"start": initial_range_start,
                                 "len": initial_range_len}],
                                "free": [
                                    {"start": initial_range_start,
                                     "len": initial_range_len}]}},
                   "result": 0}}
        )

        # Remove some
        self.assertEqual(
            json.loads(self.fs.table_tool(["all", "take_inos", "{0}".format(initial_range_start + 100)])),
            {"0": {"data": {"version": 1,
                            "inotable": {"projected_free": [
                                {"start": initial_range_start + 101,
                                 "len": initial_range_len - 101}],
                                "free": [
                                    {"start": initial_range_start + 101,
                                     "len": initial_range_len - 101}]}},
                   "result": 0}}
        )

    @for_teuthology  # Hack: "for_teuthology" because .sh doesn't work outside teuth
    def test_journal_smoke(self):
        workunit(self.ctx, {
            'clients': {
                "client.{0}".format(self.mount_a.client_id): [
                    "fs/misc/trivial_sync.sh"],
            },
            "timeout": "1h"
        })

        for mount in self.mounts:
            mount.umount_wait()

        self.fs.fail()

        # journal tool smoke
        workunit(self.ctx, {
            'clients': {
                "client.{0}".format(self.mount_a.client_id): [
                    "suites/cephfs_journal_tool_smoke.sh"],
            },
            "timeout": "1h"
        })



        self.fs.set_joinable()
        self.fs.wait_for_daemons()

        self.mount_a.mount_wait()

        # trivial sync moutn a
        workunit(self.ctx, {
            'clients': {
                "client.{0}".format(self.mount_a.client_id): [
                    "fs/misc/trivial_sync.sh"],
            },
            "timeout": "1h"
        })

    def test_replay_with_one_event_per_segment(self):
        """
        That a journal written with mds_log_events_per_segment=1 is intact
        and replays. Each segment holds its boundary event and one other
        event.
        """
        self.config_set('mds', 'mds_log_events_per_segment', '1')
        self.addCleanup(self.config_rm, 'mds', 'mds_log_events_per_segment')
        self.mount_a.run_shell_payload(
            "mkdir one && for i in $(seq 1 500); do echo $i > one/f$i; done")
        self.mount_a.umount_wait()
        self.fs.fail()
        out = self.fs.journal_tool(["journal", "inspect"], 0)
        self.assertIn("Overall journal integrity: OK", out)
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        self.assertEqual(len(self.mount_a.ls("one")), 500)
        self.mount_a.run_shell_payload(
            "for i in $(seq 1 500); do test $(cat one/f$i) = $i || exit 1; "
            "done")

    def test_journal_import_from_empty_dump_file(self):
        """
        That the 'journal import' recognizes empty file read and errors out.
        """
        fname = tempfile.NamedTemporaryFile(delete=False).name
        self.mount_a.run_shell(["sudo", "touch", fname], omit_sudo=False)
        self.fs.fail()
        import_out = None
        try:
            import_out = self.fs.journal_tool(["journal", "import", fname], 0)
        except CommandFailedError as e:
            self.mount_a.run_shell(["sudo", "rm", fname], omit_sudo=False)
            raise RuntimeError(f"Unexpected journal import error: {str(e)}")
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        try:
            if import_out.endswith("done."):
                assert False
        except AssertionError:
            raise RuntimeError(f"Unexpected journal-tool result: '{import_out}'")
        finally:
            self.mount_a.run_shell(["sudo", "rm", fname], omit_sudo=False)

    def test_journal_import_from_invalid_dump_file(self):
        """
        That the 'journal import' recognizes invalid dump file and errors out.
        """
        # Create an invalid dump file with partial header
        fname = tempfile.NamedTemporaryFile(delete=False).name
        self.mount_a.run_shell(["sudo", "sh", "-c", f'printf "Ceph mds0 journal dump\n\
        start offset 4194304 (0x400000)\n\
        length 940 (0x3ac)\nwrite_pos 4194304 (0x400000)\n" > {fname}'], omit_sudo=False)
        self.fs.fail()
        try:
            self.fs.journal_tool(["journal", "import", fname], 0)
        except CommandFailedError as e:
            self.fs.set_joinable()
            self.fs.wait_for_daemons()
            if e.exitstatus != 234:
                raise RuntimeError(f"Unexpected journal import error: {str(e)}")
        else:
            self.fs.set_joinable()
            self.fs.wait_for_daemons()
            raise RuntimeError("Expected journal import to fail")
        finally:
            self.mount_a.run_shell(["sudo", "rm", fname], omit_sudo=False)

    def test_header_check_after_journal_recovery(self):
        """
        That the 'journal import' recognizes invalid headers post journal recovery and errors out.
        """
        # Create an invalid dump file which doesn't have 'object_size' header
        fname = tempfile.NamedTemporaryFile(delete=False).name
        self.mount_a.run_shell(["sudo", "sh", "-c", f'printf "Ceph mds0 journal dump\n\
        start offset 4194304 (0x400000)\nlength 940 (0x3ac)\nwrite_pos 4194304 (0x400000)\n\
        format 1\ntrimmed_pos 4194304 (0x400000)\nstripe_unit 4194304 (0x400000)\nstripe_count 1 (0x1)\n\
        fsid 41334b86-2666-4269-a8ea-313bc073564c\n" > {fname}'], omit_sudo=False)
        self.fs.fail()
        try:
            self.fs.journal_tool(["journal", "import", fname, "--force"], 0)
        except CommandFailedError as e:
            self.fs.set_joinable()
            self.fs.wait_for_daemons()
            if e.exitstatus != 234:
                raise RuntimeError(f"Unexpected journal import error: {str(e)}")
        else:
            self.fs.set_joinable()
            self.fs.wait_for_daemons()
            raise RuntimeError("Expected journal import to fail")
        finally:
            self.mount_a.run_shell(["sudo", "rm", fname], omit_sudo=False)

    def test_recover_header(self):
        """
        Validates the discovery of segment boundaries, dry-run reporting,
        and header field modification (trimmed_pos, expire_pos, write_pos) via --force.
        after a deliberate journal corruption that breaks MDS replay.
        """
        # Generate metadata events in the journal
        log.info("Creating file system activity to populate the journal...")
        test_dir = "header_recover_test_dir"
        self.mount_a.run_shell(["mkdir", "-p", test_dir])
        for i in range(20):
            self.mount_a.run_shell(["touch", f"{test_dir}/file_{i}"])

        # Force a deep metadata log flush from the MDS to RADOS layers
        log.info("Forcing absolute metadata flush to RADOS storage...")
        self.mount_a.run_shell(["sync"])
        # Follow the file's native multi-rank flush pattern to ensure write_pos > 0
        self.fs.rank_asok(["flush", "journal"], rank=0)

        # Fail the filesystem to run journal operations.
        log.info("Fail the filesystem to run offline journal operations...")
        self.fs.fail()

        # Fetch the real header first to avoid breaking trimmed_pos constraints
        log.info("Fetching healthy header to calculate dynamic corruption offset...")
        header_raw = self.fs.journal_tool(["header", "get"], 0)
        if "{" in header_raw:
            header_raw = header_raw[header_raw.index("{"):]
        header_json = json.loads(header_raw)

        # Calculate a corrupt write position relative to the valid active stream position
        real_write_pos = header_json["write_pos"]
        corrupt_write_pos = real_write_pos - 4096 if real_write_pos > 4096 else real_write_pos + 4096

        log.info(f"Corrupting the journal header by shifting write_pos from {real_write_pos} to {corrupt_write_pos}...")
        self.fs.journal_tool(["header", "set", "write_pos", str(corrupt_write_pos)], 0)

        log.info("Verifying that MDS daemon fails to replay the corrupted journal...")
        self.fs.set_joinable()

        # Capture the status profile while the FS is active/joinable
        # so that the rank dictionary definitions exist.
        time.sleep(10)
        status = self.fs.status()
        try:
            info = status.get_rank(self.fs.id, 0)
            current_state = info.get('state')
            log.info(f"MDS daemon is in state: {current_state} after corruption.")
            self.assertNotEqual(current_state, "up:active", "MDS reached active despite header corruption!")
        except Exception as e:
            log.info(f"MDS rank missing or failed as expected during replay: {e}")

        # Fail the filesystem again to regain exclusive access to the journal
        log.info("Regaining exclusive offline access...")
        self.fs.fail()

        # Test Dry-Run Mode on the corrupted journal
        log.info("Executing recover_header in dry-run mode (without --force)...")
        dry_run_output = self.fs.journal_tool(["header", "recover"], 0)
        log.info(f"Dry-run output:\n{dry_run_output}")

        # Assert against outputs printed in JournalTool::recover_header
        self.assertIn("Proposed Journal Header Updates:", dry_run_output)
        self.assertIn("trimmed_pos:", dry_run_output)
        self.assertIn("expire_pos:", dry_run_output)
        self.assertIn("read_pos:", dry_run_output)
        self.assertIn("write_pos:", dry_run_output)
        self.assertIn("Target event type at proposed read_pos:", dry_run_output)
        self.assertIn("Dry-run mode enabled. Header modifications skipped.", dry_run_output)

        # Test Mutation Mode (--force)
        log.info("Executing recover_header with --force to commit changes to RADOS...")
        mutation_output = self.fs.journal_tool(["header", "recover", "--force"], 0)
        log.info(f"Mutation output:\n{mutation_output}")

        # Verify the success indicators printed upon successful RADOS synchronization
        self.assertIn("Proposed Journal Header Updates:", mutation_output)
        self.assertIn("trimmed_pos:", mutation_output)
        self.assertIn("expire_pos:", mutation_output)
        self.assertIn("read_pos:", mutation_output)
        self.assertIn("write_pos:", mutation_output)
        self.assertIn("Successfully recovered journal header.", mutation_output)
        self.assertNotIn("Dry-run mode enabled", mutation_output)

        log.info("Resetting session and inode allocation tables to prevent boot loops...")
        target_rank = f"{self.fs.name}:0"
        self.fs.table_tool([target_rank, "reset", "session"])
        self.fs.table_tool([target_rank, "reset", "inode"])

        # Bring the filesystem back up and confirm MDS can now replay successfully
        log.info("Verify file system stability post-recovery...")
        self.fs.set_joinable()

        # Explicitly tell the Monitor to clear the "damaged" state record for Rank 0.
        log.info("Clearing damaged rank flag from monitor status...")
        self.fs.mon_manager.raw_cluster_cmd("mds", "repaired", f"{self.fs.name}:0")

        # Wait for the daemons report healthy and active. This should succeed now.
        try:
            self.fs.wait_for_daemons(timeout=60)
            log.info("MDS successfully booted up after journal recovery")
        except Exception as e:
            raise RuntimeError(f"MDS failed to start after journal recovery: {e}")

        # Ensure data can still be read without MDS crashing
        log.info("Verifying that directory contents are readable...")
        dir_list = self.mount_a.run_shell(["ls", test_dir])
        self.assertIn("file_19", dir_list.stdout.getvalue().strip())


class TestRootDirfragReplay(RootDirfragAuthMixin, CephFSTestCase):
    """
    Restart the file system while the journal of rank 1 has the import, and
    the export, of dirfrags of the root. A drain of rank 0 moves the dirfrags
    of the root to rank 1, and a clear-drain moves them back.
    """
    MDSS_REQUIRED = 2

    def setUp(self):
        super().setUp()
        # A rank flushes its journal when the dirfrags of the root change,
        # for example when its export of a dirfrag of the root ends. Then
        # the journal of rank 1 has no import and no export of the dirfrags
        # of the root at the restart, and the tests do not replay them.
        self.config_set('mds', 'mds_flush_journal_after_root_fragment', 'false')
        self.addCleanup(self.config_rm, 'mds',
                        'mds_flush_journal_after_root_fragment')

    def _check_rank_1_journal(self, exported=True):
        """
        Return a function that checks, with the file system failed, that
        the journal of rank 1 has the import of dirfrags of the root, and
        their export if `exported`. The tests replay these events.
        """
        def check():
            types, frags = self._journal_events(1)
            self.assertIn("IMPORTSTART", types)
            if exported:
                self.assertIn("EXPORT", types)
            self.assertNotEqual(sorted(frags - {"0x1"}), [])
        return check

    def _wait_merged(self):
        """
        Wait until rank 0 owns the root as one dirfrag again.
        """
        self.wait_until_true(
            lambda: [f['str'] for f in self.fs.dirfrag_leaves("/")] == ["0/0"],
            timeout=120, period=2)

    def test_restart_after_root_dirfrags_return(self):
        """
        That the file system starts again after rank 1 imported the dirfrags
        of the root and exported them back to rank 0. The replay of the
        import marks the scatter locks of the root inode dirty on rank 1,
        where the root inode is not auth.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        self._keep_log_segments()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        root.wait_dirfrags_on_rank(self, 1)

        self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        self._wait_merged()
        self._restart([root], before_start=self._check_rank_1_journal())

    def test_clear_drain_while_failed(self):
        """
        That the dirfrags of the root go back to rank 0, and that rank 0
        merges them, when the drain of rank 0 is cleared while the file
        system is failed. No rank sees a map that clears the drain: the
        ranks start with the drain cleared. Rank 0 merges the root because
        the dirfrags of the root come back to it.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        root.wait_dirfrags_on_rank(self, 1)

        self.mount_a.umount_wait()
        self.fs.fail()
        self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        self.fs.set_joinable(True)
        self.fs.wait_for_daemons()
        start = time.time()
        self._wait_merged()
        log.info(f"rank 0 owns the root as one dirfrag "
                 f"{time.time() - start:.1f}s after the ranks became active")
        self._wait_root_dirfrags_agree([0, 1], 1, only=0)
        self._check_root(root)

    def test_restart_while_root_dirfrags_move(self):
        """
        That the file system starts again at three points of a drain of
        rank 0 and the clear-drain after it, when rank 1 changed entries of
        the root in its dirfrags: while rank 1 owns the dirfrags of the
        root, after rank 0 merged them, and after a second drain, with the
        drain cleared while the file system is failed. After the last
        restart, rank 1 sends the dirfrags back and rank 0 merges them.

        Each restart unmounts the client first, so no restart catches an
        export in progress.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        self._keep_log_segments()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        root.wait_dirfrags_on_rank(self, 1)

        # Rank 1 journals these entries with the fragstat of its dirfrags
        root2 = FragmentedRoot(self.fs, self.mount_a, prefix="fr2")
        root2.write()
        log.info("restart while rank 1 owns the dirfrags of the root")
        self._restart([root, root2],
                      before_start=self._check_rank_1_journal(exported=False))
        # Rank 0 is still in the draining set: it moves the dirfrags to rank
        # 1 again.
        root.wait_dirfrags_on_rank(self, 1)

        self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        self._wait_merged()
        log.info("restart after rank 0 merged the dirfrags of the root")
        self._restart([root, root2], before_start=self._check_rank_1_journal())

        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        root.wait_dirfrags_on_rank(self, 1)
        root3 = FragmentedRoot(self.fs, self.mount_a, prefix="fr3")
        root3.write()

        # Clear the drain while the file system is failed, so that the
        # ranks start with the drain cleared. After the start, rank 1 sends
        # the dirfrags back, and rank 0 merges them. A restart during the
        # move back is not deterministic: when all dirfrags are back on
        # rank 0 before the restart, the root stays split.
        check_journal = self._check_rank_1_journal(exported=False)

        def clear_drain():
            check_journal()
            self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        log.info("restart with the drain cleared while the file system is failed")
        self._restart([root, root2, root3], before_start=clear_drain)
        self._wait_merged()


class TestJournalResetThreeRanks(RootDirfragAuthMixin, CephFSTestCase):
    MDSS_REQUIRED = 3

    def _pinned_auths(self, pinned):
        """
        Return {rank: [(auth_first, auth_second)]} for the subtree of the
        directory /`pinned` in the subtree map of each rank.
        """
        result = {}
        for rank in (0, 1, 2):
            subtrees = [s for s in self._get_subtrees(rank=rank, path=f"/{pinned}")
                        if s['dir']['path'] == f"/{pinned}"]
            result[rank] = [(s['auth_first'], s['auth_second']) for s in subtrees]
        log.info(f"/{pinned} in the subtree map of each rank: {result}")
        return result

    def _check_after_reset(self, root, auth, pinned):
        """
        Check that ranks 1 and 2 still own the dirfrags of the root in
        `auth`, that rank 0 exported nothing, and that rank 2 owns the
        subtree /`pinned` on each rank that has it in its subtree map.

        Wait for the subtree /`pinned`: after a restart, rank 2 does not
        have the entries of the directory in its cache, and it can export
        this empty import to rank 1, the auth of the inode
        (Migrator::export_empty_import()). Then the export pin moves it
        back to rank 2, but only when rank 1 has entries of the directory
        in its cache (MDBalancer::handle_export_pins()). So read the
        directory while the test waits.
        """
        self.assertEqual(
            self._wait_root_dirfrags_agree([0, 1, 2], len(root.leaves),
                                           exclude=0),
            auth)
        self._check_rank_0_exported_nothing()
        if not self.mount_a.is_mounted():
            self.mount_a.mount_wait()

        def pinned_on_rank_2():
            self.mount_a.run_shell(["sudo", "ls", pinned])
            auths = self._pinned_auths(pinned)
            return ((2, -2) in auths[2] and
                    all(v == (2, -2) for values in auths.values()
                        for v in values))
        self.wait_until_true(pinned_on_rank_2, timeout=60, period=2)

    def test_reset_root_rank_fragmented_root(self):
        """
        That after a journal reset of rank 0 only, ranks 1 and 2 keep the
        dirfrags of a fragmented root that their intact journals claim, and
        rank 2 keeps a directory below a dirfrag of rank 1 that is pinned to
        rank 2.

        Rank 0 claims each dirfrag of the root with no bounds. A rank in
        resolve applies such a claim of rank 0 only after it has the claims
        of all ranks, so that the claim of rank 1, with the pinned directory
        as a bound, is known first in each order of the resolve messages.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(3)
        self.fs.wait_for_daemons()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        auth = self._wait_root_dirfrags_agree([0, 1, 2], len(root.leaves),
                                              exclude=0)
        self.assertEqual(sorted(set(auth.values())), [1, 2])

        # Find a directory of the workload whose dentry is in a dirfrag of
        # rank 1, and pin it to rank 2.
        for rank in (1, 2):
            self.fs.rank_tell(["flush", "journal"], rank=rank)
        leaf_of = root.leaf_of()
        rank_of_leaf = {leaf['str']: auth[self._dirfrag_name(leaf)]
                        for leaf in root.leaves}
        pinned = [d for d in root.dirs if rank_of_leaf.get(leaf_of[d]) == 1][0]
        log.info(f"pin /{pinned} (dentry in {leaf_of[pinned]}) to rank 2")
        self.mount_a.setfattr(pinned, "ceph.dir.pin", "2")
        self.wait_until_true(
            lambda: (2, -2) in self._pinned_auths(pinned)[2],
            timeout=60, period=2)

        self._debug_subtrees()
        self._keep_log_segments()
        self._stop_root_journal_flush()
        counts = {rank: list(auth.values()).count(rank) for rank in (1, 2)}
        with self.assert_cluster_log(self._give_up_line(1, counts[1])), \
                self.assert_cluster_log(self._give_up_line(2, counts[2])):
            self._reset_journals([0])
        self._check_after_reset(root, auth, pinned)
        self._check_root(root)

        log.info("start the file system again after the reset")
        self._restart([root],
                      before_start=self._check_give_up_events(len(root.leaves)))
        self._check_after_reset(root, auth, pinned)


class TestJournalResetStandbyReplay(RootDirfragAuthMixin, CephFSTestCase):
    MDSS_REQUIRED = 4

    def _check_standby_replay_of_reset(self, name, nleaves):
        """
        Check that the standby-replay daemon `name` of rank 0 replayed the
        journal of rank 0 from the reset, with the EXPORT events of the
        `nleaves` dirfrags of the root that rank 0 gave up.

        The daemon of rank 0 started with the journal that the reset made,
        and it expired no log segment, so its journal still starts with
        the reset. A standby-replay daemon reads the journal from its
        start. Its counter of replayed events must reach the reset and the
        EXPORT events, and its cache must have no dirfrag of the root with
        rank 0 as auth: the reset claims each dirfrag for rank 0, and only
        the EXPORT events take them away.
        """
        active = self.fs.get_rank(rank=0)['name']
        mds_log = self.fs.mds_tell(["perf", "dump", "mds_log"],
                                   mds_id=active)['mds_log']
        log.info(f"mds_log counters of mds.{active}: {mds_log}")
        self.assertEqual(mds_log['segex'], 0)
        self.assertEqual(mds_log['segtrm'], 0)

        def replayed():
            counters = self.fs.mds_tell(["perf", "dump", "mds_log"],
                                        mds_id=name)['mds_log']
            subtrees = self.fs.mds_tell(["get", "subtrees"], mds_id=name)
            root_auths = [(s['dir']['dirfrag'], s['auth_first'])
                          for s in subtrees if s['dir']['path'] == ""]
            log.info(f"mds.{name} replayed {counters['replayed']} events, "
                     f"dirfrags of the root in its cache: {root_auths}")
            return (counters['replayed'] >= 1 + nleaves and
                    0 not in [auth for _, auth in root_auths])
        self.wait_until_true(replayed, timeout=60, period=2)

    def test_reset_root_rank_standby_replay(self):
        """
        That a standby-replay daemon of rank 0 follows the journal of rank 0
        after a journal reset of rank 0 only, and takes rank 0 when the
        active daemon fails. After the reset, the journal of rank 0 has the
        EXPORT events of the dirfrags of the root that rank 0 gave up to
        rank 1, and the standby-replay daemon replays them. Rank 1 keeps
        each dirfrag of the root after the takeover.

        Rank 0 keeps all log segments and does not flush its journal, so
        the standby-replay daemon starts at the reset.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        self.fs.set_allow_standby_replay(True)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        root.wait_dirfrags_on_rank(self, 1)
        nleaves = len(root.leaves)

        self._debug_subtrees()
        self._keep_log_segments()
        self._stop_root_journal_flush()
        with self.assert_cluster_log(self._give_up_line(1, nleaves)):
            self._reset_journals([0])
        self._wait_root_dirfrags_agree([0, 1], nleaves, only=1)

        # get_replay() returns only a daemon in up:standby-replay
        def standby_replay():
            replay = self.fs.get_replay(rank=0)
            log.info(f"standby-replay daemon of rank 0: {replay}")
            return replay is not None
        self.wait_until_true(standby_replay, timeout=60, period=2)
        replay = self.fs.get_replay(rank=0)
        self._check_standby_replay_of_reset(replay['name'], nleaves)

        # Events of rank 0 after the start of the standby-replay daemon,
        # for example the session of the client
        self._check_root(root)

        # The daemon stays in standby-replay while it follows the journal
        start = time.time()
        while time.time() - start < 30:
            current = self.fs.get_replay(rank=0)
            self.assertIsNotNone(current)
            self.assertEqual(current['gid'], replay['gid'])
            time.sleep(2)
        self.fs.wait_for_daemons()
        self._check_daemons_running()

        log.info(f"fail the active daemon of rank 0, mds.{replay['name']} "
                 f"takes rank 0")
        self.fs.rank_fail(rank=0)
        status = self.fs.wait_for_daemons()
        self.assertEqual(self.fs.get_rank(rank=0, status=status)['gid'],
                         replay['gid'])
        self._check_daemons_running()
        self._wait_root_dirfrags_agree([0, 1], nleaves, only=1)
        self._check_rank_0_exported_nothing()
        root.validate(self)
        self.mount_a.run_shell(["sudo", "touch", "new_after_takeover"])
        self.assertIn("new_after_takeover", self.mount_a.ls(sudo=True))


class TestRootMergeStandbyReplay(RootDirfragAuthMixin, CephFSTestCase):
    """
    A drain of rank 0 and a clear-drain with a standby-replay daemon of
    rank 0. Only an active daemon of rank 0 merges the dirfrags of the
    root.
    """
    MDSS_REQUIRED = 3

    def _wait_standby_replay(self):
        """
        Wait until rank 0 has a standby-replay daemon, and return its info.
        """
        def standby_replay():
            replay = self.fs.get_replay(rank=0)
            log.info(f"standby-replay daemon of rank 0: {replay}")
            return replay is not None
        self.wait_until_true(standby_replay, timeout=60, period=2)
        return self.fs.get_replay(rank=0)

    def _wait_replayed_root(self, name, nleaves=None):
        """
        Wait until the standby-replay daemon `name` replayed the events
        that gave the dirfrags of the root their current auth. If
        `nleaves` is given, its cache must have `nleaves` dirfrags of the
        root, all with rank 0 as auth. Else no dirfrag of the root in its
        cache has rank 0 as auth: the cache can drop a dirfrag that another
        rank owns.
        """
        def replayed():
            subtrees = self.fs.mds_tell(["get", "subtrees"], mds_id=name)
            auths = [s['auth_first'] for s in subtrees
                     if re.match(r"^0x1(\.|$)", s['dir']['dirfrag'])]
            log.info(f"auth of the root dirfrags on mds.{name}: {auths}")
            if nleaves is None:
                return 0 not in auths
            return len(auths) == nleaves and set(auths) == {0}
        self.wait_until_true(replayed, timeout=60, period=2)

    def _check_standby_replay_stays(self, replay, seconds):
        """
        Check that the daemon `replay` stays the standby-replay daemon of
        rank 0 for `seconds`.
        """
        start = time.time()
        while time.time() - start < seconds:
            current = self.fs.get_replay(rank=0)
            self.assertIsNotNone(current)
            self.assertEqual(current['gid'], replay['gid'])
            time.sleep(2)
        self._check_daemons_running()

    def _take_over_rank_0(self, replay):
        """
        Fail the active daemon of rank 0, and check that the standby-replay
        daemon `replay` becomes the active daemon of rank 0.
        """
        log.info(f"fail the active daemon of rank 0, mds.{replay['name']} "
                 f"takes rank 0")
        self.fs.rank_fail(rank=0)
        status = self.fs.wait_for_daemons()
        self.assertEqual(self.fs.get_rank(rank=0, status=status)['gid'],
                         replay['gid'])
        self._check_daemons_running()

    def test_clear_drain_before_export(self):
        """
        That a standby-replay daemon of rank 0 does not merge the root when
        the drain of rank 0 is cleared before rank 0 exported a dirfrag of
        the root. Each dirfrag of the root is auth in the cache of the
        standby-replay daemon then. Only the active daemon of rank 0 can
        journal the merge.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        self.fs.set_allow_standby_replay(True)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        nleaves = len(root.leaves)
        replay = self._wait_standby_replay()
        self._wait_replayed_root(replay['name'], nleaves)

        # export_dir() refuses a dirfrag of a quiesced inode: the dirfrags
        # of the root stay on rank 0 while the root is quiesced.
        op = self.fs.rank_tell(["quiesce", "path", "/", "--await"], rank=0)
        log.info(f"quiesce of the root: {op}")
        reqid = self._reqid_tostr(op['op']['reqid'])
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        tick = float(self.fs.get_config("mds_tick_interval",
                                        service_type="mds"))
        time.sleep(2 * tick + 1)
        self._wait_root_dirfrags_agree([0, 1], nleaves, only=0)
        self._check_rank_0_exported_nothing()

        self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        self._check_standby_replay_stays(replay, 30)
        self._wait_replayed_root(replay['name'], nleaves)

        # The active daemon of rank 0 merges the root after the quiesce.
        # Rank 0 counts the merge when it ends: a takeover before the end
        # rolls back the merge.
        merges = self.fs.rank_tell(["perf", "dump", "mds"],
                                   rank=0)['mds']['dir_merge']
        self.fs.kill_op(reqid, rank=0)
        self.wait_until_true(
            lambda: self.fs.rank_tell(["perf", "dump", "mds"],
                                      rank=0)['mds']['dir_merge'] > merges,
            timeout=120, period=2)
        self.assertEqual([f['str'] for f in self.fs.dirfrag_leaves("/")],
                         ["0/0"])
        self._wait_root_dirfrags_agree([0, 1], 1, only=0)
        self._check_daemons_running()

        self._take_over_rank_0(replay)
        self._wait_root_dirfrags_agree([0, 1], 1, only=0)
        self._check_root(root)

    def test_takeover_keeps_split_root(self):
        """
        That a standby-replay daemon of rank 0 that takes rank 0 does not
        merge a root that rank 0 split by hand. Before the split, a drain
        of rank 0 and a clear-drain moved the dirfrags of the root to rank
        1 and back, and the standby-replay daemon saw the map that cleared
        the drain. No dirfrag of the root comes back to rank 0 after the
        split, so the root stays split.
        """
        FragmentedRoot.configure(self)
        self.fs.set_max_mds(2)
        self.fs.wait_for_daemons()
        self.fs.set_allow_standby_replay(True)

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        replay = self._wait_standby_replay()
        self.run_ceph_cmd("fs", "drain", self.fs.name, "0")
        self.wait_until_true(lambda: len(self.fs.dirfrag_leaves("/")) > 1,
                             timeout=60, period=2)
        root.leaves = self.fs.dirfrag_leaves("/")
        root.wait_dirfrags_on_rank(self, 1)
        self._wait_replayed_root(replay['name'])

        merges = self.fs.rank_tell(["perf", "dump", "mds"],
                                   rank=0)['mds']['dir_merge']
        self.run_ceph_cmd("fs", "clear-drain", self.fs.name, "0")
        self.wait_until_true(
            lambda: [f['str'] for f in self.fs.dirfrag_leaves("/")] == ["0/0"],
            timeout=120, period=2)
        self._wait_root_dirfrags_agree([0, 1], 1, only=0)
        # Rank 0 counts the merge when it ends. Until then, it refuses the
        # split.
        self.wait_until_true(
            lambda: self.fs.rank_tell(["perf", "dump", "mds"],
                                      rank=0)['mds']['dir_merge'] > merges,
            timeout=60, period=1)

        # A takeover before the end of the split rolls back the split
        splits = self.fs.rank_tell(["perf", "dump", "mds"],
                                   rank=0)['mds']['dir_split']
        root.split()
        nleaves = len(root.leaves)
        self.wait_until_true(
            lambda: self.fs.rank_tell(["perf", "dump", "mds"],
                                      rank=0)['mds']['dir_split'] > splits,
            timeout=60, period=1)
        self._wait_replayed_root(replay['name'], nleaves)
        self._check_daemons_running()

        self._take_over_rank_0(replay)
        # Wait for more than two ticks of the new active daemon
        tick = float(self.fs.get_config("mds_tick_interval",
                                        service_type="mds"))
        time.sleep(2 * tick + 2)
        self.assertEqual(sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
                         sorted(f['str'] for f in root.leaves))
        self._wait_root_dirfrags_agree([0, 1], nleaves, only=0)
        self._check_root(root)
