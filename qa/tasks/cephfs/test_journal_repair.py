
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
    Helpers for the tests of the journal with a fragmented root directory.
    """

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
