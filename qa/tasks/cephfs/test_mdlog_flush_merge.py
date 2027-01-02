"""
Merging of queued journal flushes in the MDS.

With mds_log_flush_merge_max_events > 0 the journal submit thread skips a
queued flush when a later one, which writes the same events and more, is
already queued behind it.

With mds_early_reply off, every mkdir waits for its journal entry and
flushes the journal.  The tests run mkdirs from several processes at once and
check with the mds_log perf counters how many flushes were merged and how many
journal writes there were, and that no request is left waiting for a flush
that never comes.
"""

import logging
import time

from tasks.cephfs.cephfs_test_case import CephFSTestCase

log = logging.getLogger(__name__)


class TestMDLogFlushMerge(CephFSTestCase):
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 1

    WORKERS = 8

    # The MDS tick flushes the journal too.  Keep it out of the way: with
    # this interval a request whose flush got lost waits for longer than
    # TIMEOUT and fails the test.
    TICK_INTERVAL = 900
    TIMEOUT = 300

    def setUp(self):
        super().setUp()
        self._config_set('mds_tick_interval', self.TICK_INTERVAL)
        # the tick that is already scheduled still comes, within 5 seconds
        time.sleep(6)
        # no unsafe replies: each mkdir waits for its journal entry
        self._config_set('mds_early_reply', 'false')

    def _config_set(self, key, value):
        """
        Set an MDS option, remove it again when the test ends, and wait
        until rank 0 has it: the MDS gets the change from the monitors
        some time after the command returns.
        """
        self.config_set('mds', key, value)
        self.addCleanup(self.config_rm, 'mds', key)
        self._wait_config(key, value)

    def _config_change(self, key, value):
        # for an option _config_set() already registered the cleanup of
        self.config_set('mds', key, value)
        self._wait_config(key, value)

    def _wait_config(self, key, value):
        def has_value():
            got = self.fs.rank_tell(["config", "get", key])[key]
            if isinstance(value, int):
                return float(got) == value
            return str(got).lower() == str(value).lower()
        self.wait_until_true(has_value, timeout=60, period=1)

    def _mdlog(self):
        return self.fs.rank_tell(["perf", "dump"])["mds_log"]

    def _count_entries(self, pattern):
        p = self.mount_a.run_shell_payload(f"ls -d {pattern} | wc -l")
        return int(p.stdout.getvalue().strip())

    def _paused_mkdirs(self, name, max_events):
        """
        Queue the entries and the flushes of WORKERS mkdirs while the log
        is paused, let it go, and return how many flushes were merged and
        how many journal writes there were.
        """
        self._config_set('mds_log_flush_merge_max_events', max_events)
        # A parent directory per mkdir: the client's kernel runs only one
        # mkdir at a time in a directory.
        self.mount_a.run_shell_payload(
            f"mkdir -p $(seq -f {name}/w%g {self.WORKERS})",
            timeout=self.TIMEOUT)
        # let the journal settle so that the counts below are of our mkdirs
        self.fs.rank_tell(["flush", "journal"])
        before = self._mdlog()

        self._config_set('mds_log_pause', 'true')
        payload = f"""
            for w in $(seq {self.WORKERS}); do
              mkdir {name}/w$w/d &
            done
            wait
        """
        p = self.mount_a.run_shell_payload(payload, wait=False,
                                           timeout=self.TIMEOUT)
        try:
            self.wait_until_true(
                lambda: (self._mdlog()["evadd"] - before["evadd"]
                         >= self.WORKERS),
                timeout=60, period=1)
            # nothing is written while the log is paused
            self.assertFalse(p.finished)
        finally:
            self._config_change('mds_log_pause', 'false')
        p.wait()
        self.assertEqual(self._count_entries(f"{name}/w*/d"), self.WORKERS)

        after = self._mdlog()
        merged = after["flush_merged"] - before["flush_merged"]
        writes = after["jlat"]["avgcount"] - before["jlat"]["avgcount"]
        log.info("max_events %d: %d mkdirs, %d events, %d flushes merged, "
                 "%d writes", max_events, self.WORKERS,
                 after["evadd"] - before["evadd"], merged, writes)
        return merged, writes

    def test_merge(self):
        """
        That flushes queued behind each other are merged and that this
        saves journal writes.
        """
        merged, writes = self._paused_mkdirs("merge", 64)
        # A new segment, or another flush, may split the queue once.
        self.assertGreaterEqual(merged, self.WORKERS - 2)
        self.assertLess(writes, self.WORKERS // 2)

    def test_merge_deep_queue(self):
        """
        That the limit is on the events between flushes and not on the
        length of the queue: with more events queued than the limit,
        flushes are still merged, that many events at a time.
        """
        merged, writes = self._paused_mkdirs("deep", 3)
        # a mkdir may add two events, so at least every other flush is merged
        self.assertGreaterEqual(merged, self.WORKERS // 2)
        # at least two writes: one flush cannot cover all of them
        self.assertGreaterEqual(writes, 2)
        self.assertLess(writes, self.WORKERS)

    def test_off(self):
        """
        That with 0 no flush is merged and each request has its write.
        """
        merged, writes = self._paused_mkdirs("off", 0)
        self.assertEqual(merged, 0)
        self.assertGreaterEqual(writes, self.WORKERS)

    def test_change_at_runtime(self):
        """
        That no request is left behind when the limit is changed and the
        log is paused and resumed under a steady stream of flushes.
        """
        key = 'mds_log_flush_merge_max_events'
        self._config_set(key, 16)
        self._config_set('mds_log_pause', 'false')
        # no single quotes in here: run_shell_payload() wraps it in them
        payload = f"""
            mkdir -p $(seq -f runtime/w%g {self.WORKERS})
            for w in $(seq {self.WORKERS}); do
              ( i=0
                while [ ! -e runtime/stop ]; do
                  mkdir runtime/w$w/$i || exit 1
                  i=$((i + 1))
                done ) &
            done
            wait
        """
        before = self._mdlog()
        p = self.mount_a.run_shell_payload(payload, wait=False,
                                           timeout=self.TIMEOUT * 2)

        def wait_progress():
            # Every worker waits for its last mkdir, so a flush that got
            # lost stops all of them sooner or later.
            start = self._mdlog()["evadd"]
            self.wait_until_true(
                lambda: (self._mdlog()["evadd"] - start
                         >= 20 * self.WORKERS),
                timeout=60, period=1)

        try:
            for value in (0, 1, 2, 16, 1000, 0, 16):
                self._config_change(key, value)
                wait_progress()
                self._config_change('mds_log_pause', 'true')
                self._config_change('mds_log_pause', 'false')
                wait_progress()
        finally:
            self.mount_a.run_shell_payload("touch runtime/stop")
        p.wait()
        after = self._mdlog()
        self.assertGreater(after["flush_merged"], before["flush_merged"])
