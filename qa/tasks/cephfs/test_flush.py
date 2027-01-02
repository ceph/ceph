
from textwrap import dedent
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.filesystem import ObjectNotFound, ROOT_INO

class TestFlush(CephFSTestCase):
    def test_flush(self):
        self.mount_a.run_shell(["mkdir", "mydir"])
        self.mount_a.run_shell(["touch", "mydir/alpha"])
        dir_ino = self.mount_a.path_to_ino("mydir")
        file_ino = self.mount_a.path_to_ino("mydir/alpha")

        # Unmount the client so that it isn't still holding caps
        self.mount_a.umount_wait()

        # Before flush, the dirfrag object does not exist
        with self.assertRaises(ObjectNotFound):
            self.fs.list_dirfrag(dir_ino)

        # Before flush, the file's backtrace has not been written
        with self.assertRaises(ObjectNotFound):
            self.fs.read_backtrace(file_ino)

        # Before flush, there are no dentries in the root
        self.assertEqual(self.fs.list_dirfrag(ROOT_INO), [])

        # Execute flush
        flush_data = self.fs.mds_asok(["flush", "journal"])
        self.assertEqual(flush_data['return_code'], 0)

        # After flush, the dirfrag object has been created
        dir_list = self.fs.list_dirfrag(dir_ino)
        self.assertEqual(dir_list, ["alpha_head"])

        # And the 'mydir' dentry is in the root
        self.assertEqual(self.fs.list_dirfrag(ROOT_INO), ['mydir_head'])

        # ...and the data object has its backtrace
        backtrace = self.fs.read_backtrace(file_ino)
        self.assertEqual(['alpha', 'mydir'], [a['dname'] for a in backtrace['ancestors']])
        self.assertEqual([dir_ino, 1], [a['dirino'] for a in backtrace['ancestors']])
        self.assertEqual(file_ino, backtrace['ino'])

        # ...and the journal is truncated to just a single subtreemap from the
        # newly created segment
        self.fs.fail()
        summary_output = self.fs.journal_tool(["event", "get", "summary"], 0)
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        try:
            self.assertEqual(summary_output,
                             dedent(
                                 """
                                 Events by type:
                                   SUBTREEMAP: 1
                                 Errors: 0
                                 """
                             ).strip())
        except AssertionError:
            # In some states, flushing the journal will leave you
            # an extra event from locks a client held.   This is
            # correct behaviour: the MDS is flushing the journal,
            # it's just that new events are getting added too.
            # In this case, we should nevertheless see a fully
            # empty journal after a second flush.
            self.assertEqual(summary_output,
                             dedent(
                                 """
                                 Events by type:
                                   SUBTREEMAP: 1
                                   UPDATE: 1
                                 Errors: 0
                                 """
                             ).strip())
            flush_data = self.fs.mds_asok(["flush", "journal"])
            self.assertEqual(flush_data['return_code'], 0)

            self.fs.fail()
            self.assertEqual(self.fs.journal_tool(["event", "get", "summary"], 0),
                             dedent(
                                 """
                                 Events by type:
                                   SUBTREEMAP: 1
                                 Errors: 0
                                 """
                             ).strip())
            self.fs.set_joinable()
            self.fs.wait_for_daemons()

        # Now for deletion!
        # We will count the RADOS deletions and MDS file purges, to verify that
        # the expected behaviour is happening as a result of the purge
        initial_dels = self.fs.mds_asok(['perf', 'dump', 'objecter'])['objecter']['osdop_delete']
        initial_purges = self.fs.mds_asok(['perf', 'dump', 'mds_cache'])['mds_cache']['strays_enqueued']

        # Use a client to delete a file
        self.mount_a.mount_wait()
        self.mount_a.run_shell(["rm", "-rf", "mydir"])

        # Flush the journal so that the directory inode can be purged
        flush_data = self.fs.mds_asok(["flush", "journal"])
        self.assertEqual(flush_data['return_code'], 0)

        # We expect to see a single file purge
        self.wait_until_true(
            lambda: self.fs.mds_asok(['perf', 'dump', 'mds_cache'])['mds_cache']['strays_enqueued'] - initial_purges >= 2,
            60)

        # We expect two deletions, one of the dirfrag and one of the backtrace
        self.wait_until_true(
            lambda: self.fs.mds_asok(['perf', 'dump', 'objecter'])['objecter']['osdop_delete'] - initial_dels >= 2,
            60)  # timeout is fairly long to allow for tick+rados latencies

        with self.assertRaises(ObjectNotFound):
            self.fs.list_dirfrag(dir_ino)
        with self.assertRaises(ObjectNotFound):
            self.fs.read_backtrace(file_ino)
        self.assertEqual(self.fs.list_dirfrag(ROOT_INO), [])

    def _set_mds_config(self, opt, val):
        self.addCleanup(self.config_rm, 'mds', opt)
        self.config_set('mds', opt, val)

    def _restart_and_list(self):
        """
        List the file system as the MDS finds it after a restart.
        """
        self.mount_a.umount_wait()
        self.fs.fail()
        self.fs.set_joinable()
        self.fs.wait_for_daemons()
        self.mount_a.mount_wait()
        return self._list()

    def _list(self):
        p = self.mount_a.run_shell(["find", ".", "-mindepth", "1"])
        return sorted(p.stdout.getvalue().splitlines())

    def test_flush_many_dirs(self):
        """
        That the directories an expiring journal segment waits for are
        committed by the log trim thread, in more than one turn.
        """
        ndirs = 100
        nfiles = 50

        def get_turns():
            perf = self.fs.rank_asok(['perf', 'dump', 'mds_phase', 'log_trim'])
            return perf['mds_phase']['log_trim']['avgcount']

        self._set_mds_config('mds_enable_phase_tracker', 'true')
        # Leave the segments to the flush below.
        self._set_mds_config('mds_log_max_segments', 100000)
        self.wait_until_true(lambda: get_turns() > 0, timeout=60)

        self.mount_a.run_shell_payload(
            f"for d in $(seq {ndirs}); do mkdir d_$d && "
            f"(cd d_$d && touch $(seq {nfiles})) || exit 1; done")
        dir_inos = [self.mount_a.path_to_ino(f"d_{d}")
                    for d in (1, ndirs // 2, ndirs)]
        before = self._list()
        self.assertEqual(len(before), ndirs * (nfiles + 1))

        # Keep the periodic trim out of the way.  It adds two turns at most
        # if it starts nevertheless.
        self._set_mds_config('mds_log_trim_upkeep_interval', 60000)
        last = [None]

        def is_idle():
            prev, last[0] = last[0], get_turns()
            return prev == last[0]
        self.wait_until_true(is_idle, timeout=60, period=4)

        flush_data = self.fs.flush()
        self.assertEqual(flush_data['return_code'], 0)
        self.assertGreater(get_turns() - last[0], 2)

        # The flush has waited for the commits.
        for ino in dir_inos:
            self.assertEqual(len(self.fs.list_dirfrag(ino)), nfiles)
        self.assertEqual(self._restart_and_list(), before)

    def test_change_dirs_during_trim(self):
        """
        That directories can be changed, renamed and removed while the log
        trim thread has them queued for a commit, and nothing is lost.
        """
        # Small segments and a short journal, so that it is trimmed all the
        # time.
        self._set_mds_config('mds_log_events_per_segment', 10)
        self._set_mds_config('mds_log_max_segments', 8)

        def get_expired():
            return self.fs.rank_asok(['perf', 'dump', 'mds_log',
                                      'segex'])['mds_log']['segex']

        expired = get_expired()
        self.mount_a.run_shell_payload("""
            set -e
            for r in $(seq 5); do
                for d in $(seq 40); do
                    mkdir r${r}_$d
                    (cd r${r}_$d && touch $(seq 20))
                done
                for d in $(seq 1 4 40); do rm -r r${r}_$d; done
                for d in $(seq 2 4 40); do mv r${r}_$d moved${r}_$d; done
                for d in $(seq 3 4 40); do rm r${r}_$d/1; touch r${r}_$d/new; done
            done
        """)
        before = self._list()
        self.assertEqual(len(before), 5 * 30 * 21)
        self.wait_until_true(lambda: get_expired() - expired > 50, timeout=120)

        self.assertEqual(self._restart_and_list(), before)
        flush_data = self.fs.flush()
        self.assertEqual(flush_data['return_code'], 0)
