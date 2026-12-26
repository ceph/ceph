
"""
Teuthology task for exercising CephFS client recovery
"""

import logging
import random
import signal
from textwrap import dedent
import time
import distutils.version as version
import re
import string
import os
import unittest
import json
from io import StringIO

from teuthology import contextutil
from teuthology.orchestra import run
from teuthology.exceptions import CommandFailedError
from tasks.cephfs.fuse_mount import FuseMount
from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.ceph_test_case import TestTimeoutError
from teuthology.packaging import get_package_version

log = logging.getLogger(__name__)


# Arbitrary timeouts for operations involving restarting
# an MDS or waiting for it to come up
MDS_RESTART_GRACE = 60


class TestClientNetworkRecovery(CephFSTestCase):
    REQUIRE_ONE_CLIENT_REMOTE = True
    CLIENTS_REQUIRED = 2

    LOAD_SETTINGS = ["mds_reconnect_timeout", "ms_max_backoff"]

    # Environment references
    mds_reconnect_timeout = None
    ms_max_backoff = None

    def test_network_death(self):
        """
        Simulate software freeze or temporary network failure.

        Check that the client blocks I/O during failure, and completes
        I/O after failure.
        """

        session_timeout = self.fs.get_var("session_timeout")
        self.fs.mds_asok(['config', 'set', 'mds_defer_session_stale', 'false'])

        # We only need one client
        self.mount_b.umount_wait()

        # Initially our one client session should be visible
        client_id = self.mount_a.get_global_id()
        ls_data = self._session_list()
        self.assert_session_count(1, ls_data)
        self.assertEqual(ls_data[0]['id'], client_id)
        self.assert_session_state(client_id, "open")

        # ...and capable of doing I/O without blocking
        self.mount_a.create_files()

        # ...but if we turn off the network
        self.fs.set_clients_block(True)

        # ...and try and start an I/O
        write_blocked = self.mount_a.write_background()

        # ...then it should block
        self.assertFalse(write_blocked.finished)
        self.assert_session_state(client_id, "open")
        time.sleep(session_timeout * 1.5)  # Long enough for MDS to consider session stale
        self.assertFalse(write_blocked.finished)
        self.assert_session_state(client_id, "stale")

        # ...until we re-enable I/O
        self.fs.set_clients_block(False)

        # ...when it should complete promptly
        a = time.time()
        self.wait_until_true(lambda: write_blocked.finished, self.ms_max_backoff * 2)
        write_blocked.wait()  # Already know we're finished, wait() to raise exception on errors
        recovery_time = time.time() - a
        log.info("recovery time: {0}".format(recovery_time))
        self.assert_session_state(client_id, "open")


class TestClientRecovery(CephFSTestCase):
    CLIENTS_REQUIRED = 2

    LOAD_SETTINGS = ["mds_reconnect_timeout", "ms_max_backoff"]

    # Environment references
    mds_reconnect_timeout = None
    ms_max_backoff = None

    def test_basic(self):
        # Check that two clients come up healthy and see each others' files
        # =====================================================
        self.mount_a.create_files()
        self.mount_a.check_files()
        self.mount_a.umount_wait()

        self.mount_b.check_files()

        self.mount_a.mount_wait()

        # Check that the admin socket interface is correctly reporting
        # two sessions
        # =====================================================
        ls_data = self._session_list()
        self.assert_session_count(2, ls_data)

        self.assertSetEqual(
            set([l['id'] for l in ls_data]),
            {self.mount_a.get_global_id(), self.mount_b.get_global_id()}
        )

    def test_restart(self):
        # Check that after an MDS restart both clients reconnect and continue
        # to handle I/O
        # =====================================================
        self.fs.mds_fail_restart()
        self.fs.wait_for_state('up:active', timeout=MDS_RESTART_GRACE)

        self.mount_a.create_destroy()
        self.mount_b.create_destroy()

    def _session_num_caps(self, client_id):
        ls_data = self.fs.mds_asok(['session', 'ls'])
        return int(self._session_by_id(ls_data).get(client_id, {'num_caps': None})['num_caps'])

    def test_reconnect_timeout(self):
        # Reconnect timeout
        # =================
        # Check that if I stop an MDS and a client goes away, the MDS waits
        # for the reconnect period

        mount_a_client_id = self.mount_a.get_global_id()

        self.fs.fail()

        self.mount_a.umount_wait(force=True)

        self.fs.set_joinable()

        self.fs.wait_for_state('up:reconnect', reject='up:active', timeout=MDS_RESTART_GRACE)
        # Check that the MDS locally reports its state correctly
        status = self.fs.mds_asok(['status'])
        self.assertIn("reconnect_status", status)

        ls_data = self._session_list()
        self.assert_session_count(2, ls_data)

        # The session for the dead client should have the 'reconnect' flag set
        self.assertTrue(self.get_session(mount_a_client_id)['reconnecting'])

        # Wait for the reconnect state to clear, this should take the
        # reconnect timeout period.
        in_reconnect_for = self.fs.wait_for_state('up:active', timeout=self.mds_reconnect_timeout * 2)
        # Check that the period we waited to enter active is within a factor
        # of two of the reconnect timeout.
        self.assertGreater(in_reconnect_for, self.mds_reconnect_timeout // 2,
                           "Should have been in reconnect phase for {0} but only took {1}".format(
                               self.mds_reconnect_timeout, in_reconnect_for
                           ))

        self.assert_session_count(1)

        # Check that the client that timed out during reconnect can
        # mount again and do I/O
        self.mount_a.mount_wait()
        self.mount_a.create_destroy()

        self.assert_session_count(2)

    def test_reconnect_eviction(self):
        # Eviction during reconnect
        # =========================
        mount_a_client_id = self.mount_a.get_global_id()

        self.fs.fail()

        # The mount goes away while the MDS is offline
        self.mount_a.kill()

        # wait for it to die
        time.sleep(5)

        self.fs.set_joinable()

        # Enter reconnect phase
        self.fs.wait_for_state('up:reconnect', reject='up:active', timeout=MDS_RESTART_GRACE)
        self.assert_session_count(2)

        # Evict the stuck client
        self.fs.mds_asok(['session', 'evict', "%s" % mount_a_client_id])
        self.assert_session_count(1)

        # Observe that we proceed to active phase without waiting full reconnect timeout
        evict_til_active = self.fs.wait_for_state('up:active', timeout=MDS_RESTART_GRACE)
        # Once we evict the troublemaker, the reconnect phase should complete
        # in well under the reconnect timeout.
        self.assertLess(evict_til_active, self.mds_reconnect_timeout * 0.5,
                        "reconnect did not complete soon enough after eviction, took {0}".format(
                            evict_til_active
                        ))

        # We killed earlier so must clean up before trying to use again
        self.mount_a.kill_cleanup()

        # Bring the client back
        self.mount_a.mount_wait()
        self.mount_a.create_destroy()

    def test_session_kill_in_rejoin(self):
        """
        That killing a client session while the MDS sits in up:rejoin does
        not break the size recovery of a file that client had a cap on.
        """

        # mount_a writes the file and then goes away, so the file needs
        # recovery after a failover. mount_b only holds a cap on it.
        writer = self.mount_a.open_background()
        self.mount_b.wait_for_visible()
        reader = self.mount_b.open_background(write=False)

        writer_id = self.mount_a.get_global_id()
        reader_id = self.mount_b.get_global_id()
        ino = self.mount_b.path_to_ino("background_file")

        def dump_inode(mds_id=None):
            return self.fs.mds_asok(['dump', 'inode', hex(ino)], mds_id=mds_id)

        def client_ranges(mds_id=None):
            return [r['client'] for r in dump_inode(mds_id)['client_ranges']]

        def filelock_state(mds_id=None):
            # a lock that is in sync and not held isn't dumped at all
            return dump_inode(mds_id)['filelock'].get('state', 'sync')

        # the writer's range has to be in the journal before the MDS goes
        self.wait_until_true(lambda: writer_id in client_ranges(), timeout=30)

        self.mount_a.suspend_netns()
        try:
            self.fs.fail()

            # Keep the MDS in up:rejoin once identify_files_to_recover() has
            # put the filelock in LOCK_PRE_SCAN, so that the kill gets in
            # before it asks for up:active.
            rejoin_hold = 30
            self.config_set('mds', 'mds_debug_rejoin_ack_delay', rejoin_hold)
            self.fs.set_joinable()

            # the writer never reconnects, so wait out the reconnect timeout
            self.fs.wait_for_state('up:rejoin', reject='up:active',
                                   timeout=MDS_RESTART_GRACE + self.mds_reconnect_timeout * 2)
            mds_id = self.fs.get_rank()['name']
            # LOCK_PRE_SCAN is dumped as "*->scan"
            self.wait_until_true(lambda: filelock_state(mds_id) == '*->scan',
                                 timeout=30)
            # default eviction: blocklist the client, then kill the session
            self.fs.mds_asok(['session', 'kill', "%s" % reader_id], mds_id=mds_id)
            self.assertEqual(self.fs.get_rank()['state'], 'up:rejoin',
                             "session kill did not make it before up:active")
            self.assertEqual(filelock_state(mds_id), '*->scan',
                             "the session kill moved the filelock out of LOCK_PRE_SCAN")

            self.fs.wait_for_state('up:active',
                                   timeout=MDS_RESTART_GRACE + rejoin_hold)
            # The same MDS should recover the file and drop the writer's
            # range. If it asserted in recovery_done() it won't answer.
            self.wait_until_true(lambda: not client_ranges(mds_id), timeout=60)
        finally:
            self.mount_a.resume_netns() # otherwise the background proc is unkillable

        self.mount_a._kill_background(writer)
        self.mount_b.kill_background(reader)

    def _test_stale_caps(self, write):
        session_timeout = self.fs.get_var("session_timeout")

        # Capability release from stale session
        # =====================================
        if write:
            content = ''.join(random.choices(string.ascii_uppercase + string.digits, k=16))
            cap_holder = self.mount_a.open_background(content=content)
        else:
            content = ''
            self.mount_a.run_shell(["touch", "background_file"])
            self.mount_a.umount_wait()
            self.mount_a.mount_wait()
            cap_holder = self.mount_a.open_background(write=False)

        self.assert_session_count(2)
        mount_a_gid = self.mount_a.get_global_id()

        # Wait for the file to be visible from another client, indicating
        # that mount_a has completed its network ops
        self.mount_b.wait_for_visible(size=len(content))

        # Simulate client death
        self.mount_a.suspend_netns()

        # wait for it to die so it doesn't voluntarily release buffer cap
        time.sleep(5)

        try:
            # Now, after session_timeout seconds, the waiter should
            # complete their operation when the MDS marks the holder's
            # session stale.
            cap_waiter = self.mount_b.write_background()
            a = time.time()
            cap_waiter.wait()
            b = time.time()

            # Should have succeeded
            self.assertEqual(cap_waiter.exitstatus, 0)

            if write:
                self.assert_session_count(1)
            else:
                self.assert_session_state(mount_a_gid, "stale")

            cap_waited = b - a
            log.info("cap_waiter waited {0}s".format(cap_waited))
            self.assertTrue(session_timeout / 2.0 <= cap_waited <= session_timeout * 2.0,
                            "Capability handover took {0}, expected approx {1}".format(
                                cap_waited, session_timeout
                            ))
        finally:
            self.mount_a.resume_netns() # allow the mount to recover otherwise background proc is unkillable
        self.mount_a._kill_background(cap_holder)

    def test_stale_read_caps(self):
        self._test_stale_caps(False)

    def test_stale_write_caps(self):
        self._test_stale_caps(True)

    def test_evicted_caps(self):
        # Eviction while holding a capability
        # ===================================

        session_timeout = self.fs.get_var("session_timeout")

        # Take out a write capability on a file on client A,
        # and then immediately kill it.
        cap_holder = self.mount_a.open_background()
        mount_a_client_id = self.mount_a.get_global_id()

        # Wait for the file to be visible from another client, indicating
        # that mount_a has completed its network ops
        self.mount_b.wait_for_visible()

        # Simulate client death
        self.mount_a.suspend_netns()

        # wait for it to die so it doesn't voluntarily release buffer cap
        time.sleep(5)

        try:
            # The waiter should get stuck waiting for the capability
            # held on the MDS by the now-dead client A
            cap_waiter = self.mount_b.write_background()
            time.sleep(5)
            self.assertFalse(cap_waiter.finished)

            self.fs.mds_asok(['session', 'evict', "%s" % mount_a_client_id])
            # Now, because I evicted the old holder of the capability, it should
            # immediately get handed over to the waiter
            a = time.time()
            cap_waiter.wait()
            b = time.time()
            cap_waited = b - a
            log.info("cap_waiter waited {0}s".format(cap_waited))
            # This is the check that it happened 'now' rather than waiting
            # for the session timeout
            self.assertLess(cap_waited, session_timeout / 2.0,
                            "Capability handover took {0}, expected less than {1}".format(
                                cap_waited, session_timeout / 2.0
                            ))

        finally:
            self.mount_a.resume_netns() # allow the mount to recover otherwise background proc is unkillable
        self.mount_a._kill_background(cap_holder)

    def test_trim_caps(self):
        # Trim capability when reconnecting MDS
        # ===================================

        count = 500
        # Create lots of files
        for i in range(count):
            self.mount_a.run_shell(["touch", "f{0}".format(i)])

        # Populate mount_b's cache
        self.mount_b.run_shell(["ls", "-l"])

        client_id = self.mount_b.get_global_id()
        num_caps = self._session_num_caps(client_id)
        self.assertGreaterEqual(num_caps, count)

        # Restart MDS. client should trim its cache when reconnecting to the MDS
        self.fs.mds_fail_restart()
        self.fs.wait_for_state('up:active', timeout=MDS_RESTART_GRACE)

        num_caps = self._session_num_caps(client_id)
        self.assertLess(num_caps, count,
                        "should have less than {0} capabilities, have {1}".format(
                            count, num_caps
                        ))

    def _fuse_package_version(self, client_remote):
        for pkg in ("fuse", "fuse3"):
            ver = get_package_version(client_remote, pkg)
            if ver:
                log.debug(f'using {pkg} package version {ver} for flock check')
                return ver
        return None

    def _is_flockable(self):
        a_version_str = self._fuse_package_version(self.mount_a.client_remote)
        b_version_str = self._fuse_package_version(self.mount_b.client_remote)

        if (a_version_str is None or b_version_str is None):
            log.info("not testing flock locks, could not determine fuse version(s) {av} and {bv}".format(
                av=a_version_str, bv=b_version_str))
            return False

        flock_version_str = "2.9"

        version_regex = re.compile(r"[0-9\.]+")
        a_result = version_regex.match(a_version_str)
        self.assertTrue(a_result)
        b_result = version_regex.match(b_version_str)
        self.assertTrue(b_result)
        a_version = version.StrictVersion(a_result.group())
        b_version = version.StrictVersion(b_result.group())
        flock_version=version.StrictVersion(flock_version_str)

        if (a_version >= flock_version and b_version >= flock_version):
            log.info("flock locks are available")
            return True
        else:
            log.info("not testing flock locks, machines have versions {av} and {bv}".format(
                av=a_version_str,bv=b_version_str))
            return False

    def test_filelock(self):
        """
        Check that file lock doesn't get lost after an MDS restart
        """

        flockable = self._is_flockable()
        self.mount_a.lock_background(do_flock=flockable)

        self.mount_b.wait_for_visible("background_file-2")
        self.mount_b.check_filelock(do_flock=flockable)

        self.fs.mds_fail_restart()
        self.fs.wait_for_state('up:active', timeout=MDS_RESTART_GRACE)

        self.mount_b.check_filelock(do_flock=flockable)

    def test_filelock_eviction(self):
        """
        Check that file lock held by evicted client is given to
        waiting client.
        """
        if not self._is_flockable():
            self.skipTest("flock is not available")

        lock_holder = self.mount_a.lock_background()
        self.mount_b.wait_for_visible("background_file-2")
        self.mount_b.check_filelock()

        lock_taker = self.mount_b.lock_and_release()
        # Check the taker is waiting (doesn't get it immediately)
        time.sleep(2)
        self.assertFalse(lock_holder.finished)
        self.assertFalse(lock_taker.finished)

        try:
            mount_a_client_id = self.mount_a.get_global_id()
            self.fs.mds_asok(['session', 'evict', "%s" % mount_a_client_id])

            # Evicting mount_a should let mount_b's attempt to take the lock
            # succeed
            self.wait_until_true(lambda: lock_taker.finished, timeout=10)
        finally:
            self.mount_a._kill_background(lock_holder)

            # teardown() doesn't quite handle this case cleanly, so help it out
            self.mount_a.kill()
            self.mount_a.kill_cleanup()

        # Bring the client back
        self.mount_a.mount_wait()

    def test_dir_fsync(self):
        self._test_fsync(True);

    def test_create_fsync(self):
        self._test_fsync(False);

    def _test_fsync(self, dirfsync):
        """
        That calls to fsync guarantee visibility of metadata to another
        client immediately after the fsyncing client dies.
        """

        # Leave this guy out until he's needed
        self.mount_b.umount_wait()

        # Create dir + child dentry on client A, and fsync the dir
        path = os.path.join(self.mount_a.mountpoint, "subdir")
        self.mount_a.run_python(
            dedent("""
                import os
                import time

                path = "{path}"

                print("Starting creation...")
                start = time.time()

                os.mkdir(path)
                dfd = os.open(path, os.O_DIRECTORY)

                fd = open(os.path.join(path, "childfile"), "w")
                print("Finished creation in {{0}}s".format(time.time() - start))

                print("Starting fsync...")
                start = time.time()
                if {dirfsync}:
                    os.fsync(dfd)
                else:
                    os.fsync(fd)
                print("Finished fsync in {{0}}s".format(time.time() - start))
            """.format(path=path,dirfsync=str(dirfsync)))
        )

        # Immediately kill the MDS and then client A
        self.fs.fail()
        self.mount_a.kill()
        self.mount_a.kill_cleanup()

        # Restart the MDS.  Wait for it to come up, it'll have to time out in clientreplay
        self.fs.set_joinable()
        log.info("Waiting for reconnect...")
        self.fs.wait_for_state("up:reconnect")
        log.info("Waiting for active...")
        self.fs.wait_for_state("up:active", timeout=MDS_RESTART_GRACE + self.mds_reconnect_timeout)
        log.info("Reached active...")

        # Is the child dentry visible from mount B?
        self.mount_b.mount_wait()
        self.mount_b.run_shell(["ls", "subdir/childfile"])

    def test_unmount_for_evicted_client(self):
        """Test if client hangs on unmount after evicting the client."""
        mount_a_client_id = self.mount_a.get_global_id()
        self.fs.mds_asok(['session', 'evict', "%s" % mount_a_client_id])

        self.mount_a.umount_wait(require_clean=True, timeout=30)

    def test_mount_after_evicted_client(self):
        """Test if a new mount of same fs works after client eviction."""

        # trash this : we need it to use same remote as mount_a
        self.mount_b.umount_wait()

        cl = self.mount_a.__class__

        # create a new instance of mount_a's class with most of the
        # same settings, but mounted on mount_b's mountpoint.
        m = cl(ctx=self.mount_a.ctx,
               client_config=self.mount_a.client_config,
               test_dir=self.mount_a.test_dir,
               client_id=self.mount_a.client_id,
               client_remote=self.mount_a.client_remote,
               client_keyring_path=self.mount_a.client_keyring_path,
               cephfs_name=self.mount_a.cephfs_name,
               cephfs_mntpt= self.mount_a.cephfs_mntpt,
               hostfs_mntpt=self.mount_b.hostfs_mntpt,
               brxnet=self.mount_a.ceph_brx_net)

        # evict mount_a
        mount_a_client_id = self.mount_a.get_global_id()
        self.fs.mds_asok(['session', 'evict', "%s" % mount_a_client_id])

        m.mount_wait()
        m.create_files()
        m.check_files()
        m.umount_wait(require_clean=True)

    def test_stale_renew(self):
        if not isinstance(self.mount_a, FuseMount):
            self.skipTest("Require FUSE client to handle signal STOP/CONT")

        session_timeout = self.fs.get_var("session_timeout")

        self.mount_a.run_shell(["mkdir", "testdir"])
        self.mount_a.run_shell(["touch", "testdir/file1"])
        # populate readdir cache
        self.mount_a.run_shell(["ls", "testdir"])
        self.mount_b.run_shell(["ls", "testdir"])

        # check if readdir cache is effective
        initial_readdirs = self.fs.mds_asok(['perf', 'dump', 'mds_server', 'req_readdir_latency'])
        self.mount_b.run_shell(["ls", "testdir"])
        current_readdirs = self.fs.mds_asok(['perf', 'dump', 'mds_server', 'req_readdir_latency'])
        self.assertEqual(current_readdirs, initial_readdirs);

        mount_b_gid = self.mount_b.get_global_id()
        # stop ceph-fuse process of mount_b
        self.mount_b.suspend_netns()

        self.assert_session_state(mount_b_gid, "open")
        time.sleep(session_timeout * 1.5)  # Long enough for MDS to consider session stale

        self.mount_a.run_shell(["touch", "testdir/file2"])
        self.assert_session_state(mount_b_gid, "stale")

        # resume ceph-fuse process of mount_b
        self.mount_b.resume_netns()
        # Is the new file visible from mount_b? (caps become invalid after session stale)
        self.mount_b.run_shell(["ls", "testdir/file2"])

    def test_abort_conn(self):
        """
        Check that abort_conn() skips closing mds sessions.
        """
        if not isinstance(self.mount_a, FuseMount):
            self.skipTest("Testing libcephfs function")

        self.fs.mds_asok(['config', 'set', 'mds_defer_session_stale', 'false'])
        session_timeout = self.fs.get_var("session_timeout")

        self.mount_a.umount_wait()
        self.mount_b.umount_wait()

        gid_str = self.mount_a.run_python(dedent("""
            import cephfs as libcephfs
            cephfs = libcephfs.LibCephFS(conffile='')
            cephfs.mount()
            client_id = cephfs.get_instance_id()
            cephfs.abort_conn()
            print(client_id)
            """)
        )
        gid = int(gid_str);

        self.assert_session_state(gid, "open")
        time.sleep(session_timeout * 1.5)  # Long enough for MDS to consider session stale
        self.assert_session_state(gid, "stale")

    def test_dont_mark_unresponsive_client_stale(self):
        """
        Test that an unresponsive client holding caps is not marked stale or
        evicted unless another clients wants its caps.
        """
        if not isinstance(self.mount_a, FuseMount):
            self.skipTest("Require FUSE client to handle signal STOP/CONT")

        # XXX: To conduct this test we need at least two clients since a
        # single client is never evcited by MDS.
        SESSION_TIMEOUT = 30
        SESSION_AUTOCLOSE = 50
        time_at_beg = time.time()
        mount_a_gid = self.mount_a.get_global_id()
        _ = self.mount_a.client_pid
        self.fs.set_var('session_timeout', SESSION_TIMEOUT)
        self.fs.set_var('session_autoclose', SESSION_AUTOCLOSE)
        self.assert_session_count(2, self.fs.mds_asok(['session', 'ls']))

        # test that client holding cap not required by any other client is not
        # marked stale when it becomes unresponsive.
        self.mount_a.run_shell(['mkdir', 'dir'])
        self.mount_a.send_signal('sigstop')
        time.sleep(SESSION_TIMEOUT + 2)
        self.assert_session_state(mount_a_gid, "open")

        # test that other clients have to wait to get the caps from
        # unresponsive client until session_autoclose.
        self.mount_b.run_shell(['stat', 'dir'])
        self.assert_session_count(1, self.fs.mds_asok(['session', 'ls']))
        self.assertLess(time.time(), time_at_beg + SESSION_AUTOCLOSE)

        self.mount_a.send_signal('sigcont')

    def test_config_session_timeout(self):
        self.fs.mds_asok(['config', 'set', 'mds_defer_session_stale', 'false'])
        session_timeout = self.fs.get_var("session_timeout")
        mount_a_gid = self.mount_a.get_global_id()

        self.fs.mds_asok(['session', 'config', '%s' % mount_a_gid, 'timeout', '%s' % (session_timeout * 2)])

        self.mount_a.kill();

        self.assert_session_count(2)

        time.sleep(session_timeout * 1.5)
        self.assert_session_state(mount_a_gid, "open")

        time.sleep(session_timeout)
        self.assert_session_count(1)

        self.mount_a.kill_cleanup()

    def test_reconnect_after_blocklisted(self):
        """
        Test reconnect after blocklisted.
        - writing to a fd that was opened before blocklist should return -EBADF
        - reading/writing to a file with lost file locks should return -EIO
        - readonly fd should continue to work
        """

        self.mount_a.umount_wait()

        if isinstance(self.mount_a, FuseMount):
            self.mount_a.mount_wait(mntargs=['--client_reconnect_stale=1', '--fuse_disable_pagecache=1'])
        else:
            try:
                self.mount_a.mount_wait(mntopts=['recover_session=clean'])
            except CommandFailedError:
                self.mount_a.kill_cleanup()
                self.skipTest("Not implemented in current kernel")

        self.mount_a.wait_until_mounted()

        path = os.path.join(self.mount_a.mountpoint, 'testfile_reconnect_after_blocklisted')
        pyscript = dedent("""
            import os
            import sys
            import fcntl
            import errno
            import time

            fd1 = os.open("{path}.1", os.O_RDWR | os.O_CREAT, 0O666)
            fd2 = os.open("{path}.1", os.O_RDONLY)
            fd3 = os.open("{path}.2", os.O_RDWR | os.O_CREAT, 0O666)
            fd4 = os.open("{path}.2", os.O_RDONLY)

            os.write(fd1, b'content')
            os.read(fd2, 1);

            os.write(fd3, b'content')
            os.read(fd4, 1);
            fcntl.flock(fd4, fcntl.LOCK_SH | fcntl.LOCK_NB)

            print("blocklist")
            sys.stdout.flush()

            sys.stdin.readline()

            # wait for mds to close session
            time.sleep(10);

            # trigger 'open session' message. kclient relies on 'session reject' message
            # to detect if itself is blocklisted
            try:
                os.stat("{path}.1")
            except:
                pass

            # wait for auto reconnect
            time.sleep(10);

            try:
                os.write(fd1, b'content')
            except OSError as e:
                if e.errno != errno.EBADF:
                    raise
            else:
                raise RuntimeError("write() failed to raise error")

            os.read(fd2, 1);

            try:
                os.read(fd4, 1)
            except OSError as e:
                if e.errno != errno.EIO:
                    raise
            else:
                raise RuntimeError("read() failed to raise error")
            """).format(path=path)
        rproc = self.mount_a.client_remote.run(
                    args=['python3', '-c', pyscript],
                    wait=False, stdin=run.PIPE, stdout=run.PIPE)

        rproc.stdout.readline()

        mount_a_client_id = self.mount_a.get_global_id()
        self.fs.mds_asok(['session', 'evict', "%s" % mount_a_client_id])

        rproc.stdin.writelines(['done\n'])
        rproc.stdin.flush()

        rproc.wait()
        self.assertEqual(rproc.exitstatus, 0)

    def test_refuse_client_session(self):
        """
        Test that client cannot start session when file system flag
        refuse_client_session is set
        """

        self.mount_a.umount_wait()
        self.fs.set_refuse_client_session(True)
        with self.assertRaises(CommandFailedError):
            self.mount_a.mount_wait()

    def test_refuse_client_session_on_reconnect(self):
        """
        Test that client cannot reconnect when filesystem comes online and
        file system flag refuse_client_session is set
        """

        self.mount_a.create_files()
        self.mount_a.check_files()

        self.fs.fail()
        self.fs.set_refuse_client_session(True)
        self.fs.set_joinable()
        with self.assert_cluster_log('client could not reconnect as'
                                     ' file system flag'
                                     ' refuse_client_session is set'):
            time.sleep(self.fs.get_var("session_timeout") * 1.5)
            self.assertEqual(len(self.fs.mds_tell(["session", "ls"])), 0)
        self.mount_a.umount_wait(force=True)


class TestClientRequestRetry(CephFSTestCase):
    """
    A client sends a request again, with num_retry set, after it lost
    the reply of the first attempt (its session was reset or closed, or
    the MDS failed over).  The MDS must answer the retry.
    """
    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 3

    def _config_set(self, section, key, value):
        self.config_set(section, key, value)
        self.addCleanup(self.config_rm, section, key)

    def _mds_log_count(self, name, pattern):
        """
        Count the lines matching `pattern` in the log of MDS `name`.  The
        daemon reports its own log path, which differs between teuthology
        and vstart_runner.
        """
        if not hasattr(self, '_log_files'):
            self._log_files = {}
        if name not in self._log_files:
            self._log_files[name] = self.fs.mds_tell(
                ['config', 'get', 'log_file'], mds_id=name)['log_file']
        log_file = self._log_files[name]
        remote = self.fs.mon_manager.find_remote('mds', name)
        out = remote.run(args=['grep', '-c', pattern, log_file],
                         stdout=StringIO(), check_status=False)
        return int(out.stdout.getvalue().strip() or 0)

    def _stop_python(self, p):
        """
        Leave a script that still runs to the teardown of the mount.  It
        hangs in a system call that cannot be killed: closing its stdin
        makes stdin-killer give up and exit, and reading the output of
        the script then waits for it forever.  The unmount aborts the call.
        """
        if not p.finished:
            log.warning("the script still runs, left to the mount teardown")

    def test_retry_of_aborted_request(self):
        """
        When a session is killed, a request of it that waits for a peer
        reply (a remote authpin or xlock) cannot be killed at once: it is
        marked aborted and detached from the session.  The client sends the
        request again on a new session, to the same rank (the retry must
        run once the aborted attempt is gone, not be dropped as a
        duplicate) or to the peer rank (which must still answer the
        aborted attempt, so that it goes away).
        """

        # rank 1 is stopped below: it must not be replaced meanwhile
        self._config_set('global', 'mds_beacon_grace', 300)
        # the evicted client must be able to open a new session
        self._config_set('mds', 'mds_session_blocklist_on_evict', False)

        if isinstance(self.mount_a, FuseMount):
            # reopen the session when the MDS resets the connection
            self.mount_a.umount_wait()
            self.mount_a.mount_wait(mntargs=['--client_reconnect_stale=1'])

        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()
        self.mount_a.run_shell_payload("mkdir a b && echo data > b/f")
        self.mount_a.setfattr("b", "ceph.dir.pin", "1")
        self._wait_subtrees([('/b', 1)], status=status, rank=1)
        # A first link makes rank 0 replicate the inode of b/f: rank 0
        # then needs rank 1 only for the xlock of its linklock.  Cache
        # what link() needs, so that only the link request goes out.
        self.mount_a.run_shell_payload("ln b/f a/l0 && ls -l a b/f")

        client_id = self.mount_a.get_global_id()
        rank0 = self.fs.get_rank(rank=0, status=status)['name']
        rank1 = self.fs.get_rank(rank=1, status=status)['name']
        aborted = ("request_kill request(client.{0}:.* -- waiting for peer "
                   "reply, delaying".format(client_id))
        retried = "request_start aborted request(client.{0}".format(client_id)
        dropped = "client.{0}:[0-9]* .*dropping new msg".format(client_id)
        peer_waits = ("local request request(client.{0}:.* not peer to mds.0, "
                      "waiting for finish".format(client_id))
        peer_dropped = ("local request request(client.{0}:.* not peer to "
                        "mds.0$".format(client_id))
        client_waits = ("request_start already had request(client.{0}:"
                        .format(client_id))

        # rank 0 authpins and xlocks the linklock of b/f on rank 1, and waits for it
        self.fs.mds_signal(rank1, signal.SIGSTOP)
        stopped = True
        p = None
        try:
            p = self.mount_a._run_python(dedent("""
                import os
                os.link("{src}", "{dst}")
                """).format(src=os.path.join(self.mount_a.mountpoint, "b/f"),
                            dst=os.path.join(self.mount_a.mountpoint, "a/l")))

            def link_waits():
                ops = self.fs.mds_tell(['ops'], mds_id=rank0)['ops']
                return any(" link " in o['description'] for o in ops)
            self.wait_until_true(link_waits, timeout=60, period=1)

            # the session is killed while its link waits for rank 1
            self.fs.mds_tell(['client', 'evict', 'id={0}'.format(client_id)],
                             mds_id=rank0)

            self.assertGreater(self._mds_log_count(rank0, aborted), 0)

            # The client opens a new session and sends the link again, to
            # rank 0 or to the stopped rank 1, which then gets the retry
            # and the peer request of the aborted attempt in either order.
            try:
                self.wait_until_true(
                    lambda: self._mds_log_count(rank0, retried) +
                            self._mds_log_count(rank0, dropped) > 0,
                    timeout=30, period=2)
            except TestTimeoutError:
                log.info("no retry on rank 0, the client sent it to rank 1")
            self.assertFalse(p.finished)

            self.fs.mds_signal(rank1, signal.SIGCONT)
            stopped = False

            # the aborted attempt is cleaned up, then the retry runs
            try:
                self.wait_until_true(lambda: p.finished, timeout=60, period=2)
            except TestTimeoutError:
                self.fail("link() still blocked 60 s after rank 1 resumed")
            p.wait()
        finally:
            if stopped:
                self.fs.mds_signal(rank1, signal.SIGCONT)
            if p is not None:
                self._stop_python(p)

        counts = {n: self._mds_log_count(r, pat) for n, (r, pat) in {
            'retried': (rank0, retried), 'dropped': (rank0, dropped),
            'peer_waits': (rank1, peer_waits),
            'peer_dropped': (rank1, peer_dropped),
            'client_waits': (rank1, client_waits)}.items()}
        log.info("retry paths: %s", counts)
        self.assertEqual(counts['dropped'], 0)
        self.assertEqual(counts['peer_dropped'], 0)
        self.assertGreater(counts['retried'] + counts['peer_waits'] +
                           counts['client_waits'], 0)
        self.assertEqual(self.mount_a.path_to_ino("a/l"),
                         self.mount_a.path_to_ino("b/f"))
        self.assertEqual(self.mount_a.stat("b/f")['st_nlink'], 3)

    def test_retried_create_of_existing_file(self):
        """
        A CREATE without O_EXCL of an existing file opens it and records
        no created inode in the session's completed requests.  When the
        client sends it again after it lost the reply, the MDS must open
        the file again, not assert that the request created an inode.
        """
        if isinstance(self.mount_a, FuseMount):
            # libcephfs looks the name up first and sends an OPEN for an
            # existing file; the kernel client sends a CREATE for O_CREAT
            # when it has no dentry of the name cached.
            self.skipTest("Requires the kernel client")
        if self.mount_a.nsid == -1:
            # the replies to the client are dropped by its address
            self.skipTest("Requires the client in its own netns")

        self.mount_a.run_shell_payload("mkdir d && echo data > d/f")
        ino = self.mount_a.path_to_ino("d/f")
        # a new mount caches no dentry of d/f; look d up now, so that the
        # CREATE of d/f is the only request sent below
        self.mount_a.umount_wait()
        self.mount_a.mount_wait()
        self.mount_a.stat("d")

        status = self.fs.status()
        rank0 = self.fs.get_rank(rank=0, status=status)['name']
        client_id = self.mount_a.get_global_id()

        def session():
            for s in self.fs.mds_tell(['session', 'ls'], mds_id=rank0):
                if s['id'] == client_id:
                    return s
            self.fail("no session of client.{0}".format(client_id))
        completed = session()['num_completed_requests']
        # "client.4242 192.168.144.1:0/1234", maybe with a "v1:" prefix
        client_addr = session()['inst'].split()[1]
        client_ip = re.sub('^[a-z0-9]+:(?=.*:)', '', client_addr).rsplit(':', 1)[0]

        # Drop what rank 0 sends to the client from now on: the client never
        # gets the reply.  The rules stay until the end of the test: once
        # rank 0 is gone, the kernel still sends what was queued on its
        # sockets, and the client must send the CREATE again instead.
        remote = self.fs.mon_manager.find_remote('mds', rank0)
        for addr in status.get_mds_addrs(rank0):
            rule = ['OUTPUT', '-p', 'tcp', '--sport', addr.split(':')[-1],
                    '-d', client_ip, '-j', 'DROP']
            remote.run(args=['sudo', 'iptables', '-I'] + rule,
                       omit_sudo=False)
            self.addCleanup(remote.run, args=['sudo', 'iptables', '-D'] + rule,
                            omit_sudo=False)

        p = self.mount_a._run_python(dedent("""
            import os
            fd = os.open("{path}", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            os.close(fd)
            """).format(path=os.path.join(self.mount_a.mountpoint, "d/f")))
        try:
            # rank 0 truncates the file and records the request
            self.wait_until_true(
                lambda: session()['num_completed_requests'] > completed,
                timeout=60, period=1)
            self.assertFalse(p.finished)
            # The request is in the session's completed requests once it
            # is replied, but the new rank 0 learns of it only from the
            # journal: let the event reach it first.
            self.fs.rank_tell(['flush', 'journal'], rank=0)

            # the new rank 0 reads the completed request from the journal,
            # and the client sends the CREATE again when it reconnects
            self.fs.rank_fail(rank=0)
            try:
                self.wait_until_true(lambda: p.finished, timeout=180,
                                     period=2)
            except TestTimeoutError:
                self.fail("open() still blocked 180 s after the failover")
            p.wait()
        finally:
            self._stop_python(p)

        status = self.fs.wait_for_daemons()
        new_rank0 = self.fs.get_rank(rank=0, status=status)['name']
        self.assertNotEqual(new_rank0, rank0)
        self.assertGreater(
            self._mds_log_count(new_rank0,
                                "completed create client.{0}:".format(client_id)),
            0)
        self.assertEqual(self.mount_a.path_to_ino("d/f"), ino)
        self.assertEqual(self.mount_a.stat("d/f")['st_size'], 0)


@unittest.skip("Feature is not maintained and requires a full overhaul (see: "
                "https://tracker.ceph.com/issues/64563). Testing it further "
                "serves no purpose, so the entire class is disabled until "
                "the code is either removed or reworked.")
class TestClientOnLaggyOSD(CephFSTestCase):
    CLIENTS_REQUIRED = 2

    def make_osd_laggy(self, osd, sleep=120):
        self.mds_cluster.mon_manager.signal_osd(osd, signal.SIGSTOP)
        time.sleep(sleep)
        self.mds_cluster.mon_manager.signal_osd(osd, signal.SIGCONT)

    def clear_laggy_params(self, osd):
        default_laggy_weight = self.config_get('mon', 'mon_osd_laggy_weight')
        self.config_set('mon', 'mon_osd_laggy_weight', 1)
        self.mds_cluster.mon_manager.revive_osd(osd)
        self.config_set('mon', 'mon_osd_laggy_weight', default_laggy_weight)

    def get_a_random_osd(self):
        osds = self.mds_cluster.mon_manager.get_osd_status()
        return random.choice(osds['live'])

    def test_client_eviction_if_config_is_set(self):
        """
        If any client gets unresponsive/it's session get idle due to lagginess
        with any OSD and if config option defer_client_eviction_on_laggy_osds
        is set true(default true) then make sure clients are not evicted until
        OSD(s) return to normal.
        """

        self.fs.mds_asok(['config', 'set', 'mds_defer_session_stale', 'false'])
        self.config_set('mds', 'defer_client_eviction_on_laggy_osds', 'true')
        self.assertEqual(self.config_get(
            'mds', 'defer_client_eviction_on_laggy_osds'), 'true')

        # make an OSD laggy
        osd = self.get_a_random_osd()
        self.make_osd_laggy(osd)

        try:
            mount_a_gid = self.mount_a.get_global_id()

            self.mount_a.kill()

            # client session should be open, it gets stale
            # only after session_timeout time.
            self.assert_session_state(mount_a_gid, "open")

            # makes session stale
            time.sleep(self.fs.get_var("session_timeout") * 1.5)
            self.assert_session_state(mount_a_gid, "stale")

            # it takes time to have laggy clients entries in cluster log,
            # wait for 6 minutes to see if it is visible, finally restart
            # the client
            with contextutil.safe_while(sleep=5, tries=6) as proceed:
                while proceed():
                    try:
                        with self.assert_cluster_log("1 client(s) laggy due to"
                                                     " laggy OSDs",
                                                     timeout=55):
                            # make sure clients weren't evicted
                            self.assert_session_count(2)
                            break
                    except (AssertionError, CommandFailedError) as e:
                        log.debug(f'{e}, retrying')

            # clear lagginess, expect to get the warning cleared and make sure
            # client gets evicted
            self.clear_laggy_params(osd)
            self.wait_for_health_clear(60)
            self.assert_session_count(1)
        finally:
            self.mount_a.kill_cleanup()
            self.mount_a.mount_wait()
            self.mount_a.create_destroy()

    def test_client_eviction_if_config_is_unset(self):
        """
        If an OSD is laggy but config option defer_client_eviction_on_laggy_osds
        is unset then an unresponsive client does get evicted.
        """

        self.fs.mds_asok(['config', 'set', 'mds_defer_session_stale', 'false'])
        self.config_set('mds', 'defer_client_eviction_on_laggy_osds', 'false')
        self.assertEqual(self.config_get(
            'mds', 'defer_client_eviction_on_laggy_osds'), 'false')

        # make an OSD laggy
        osd = self.get_a_random_osd()
        self.make_osd_laggy(osd)

        try:
            session_timeout = self.fs.get_var("session_timeout")
            mount_a_gid = self.mount_a.get_global_id()

            self.fs.mds_asok(['session', 'config', '%s' % mount_a_gid, 'timeout', '%s' % (session_timeout * 2)])

            self.mount_a.kill()

            self.assert_session_count(2)

            time.sleep(session_timeout * 1.5)
            self.assert_session_state(mount_a_gid, "open")

            time.sleep(session_timeout)
            self.assert_session_count(1)

            # make sure warning wasn't seen in cluster log
            with self.assert_cluster_log("laggy due to laggy OSDs",
                                         timeout=120, present=False):
                pass
        finally:
            self.mount_a.kill_cleanup()
            self.mount_a.mount_wait()
            self.mount_a.create_destroy()
            self.clear_laggy_params(osd)


class TestReplayCapReconnect(CephFSTestCase):
    """
    Two clients hold caps on one inode while a replayed setattr names that
    inode. Rejoin must not load it (it is in cap_imports_missing), so both
    reconnect records are still in cap_imports when clientreplay calls
    try_reconnect_cap().
    https://tracker.ceph.com/issues/60014
    """
    CLIENTS_REQUIRED = 2
    MDSS_REQUIRED = 1
    TEST_FILE = "reconnect_test"
    def _hold_marker(self, mount):
        return os.path.join(mount.test_dir, "replay_cap_reconnect_opened."
                            "{0}".format(mount.client_id))
    def _hold_open(self, mount, lock=False):
        """
        Open TEST_FILE and hold the fd until stdin is closed, with an
        exclusive flock on it if lock is set.
        Wait until the open has completed. open_background() returns as soon
        as the path is visible, which is already true for an existing file.
        """
        path = os.path.join(mount.hostfs_mntpt, self.TEST_FILE)
        # The script reports the open through a file outside the mount.
        # vstart_runner collects the stdout of a process only in wait(), so
        # it cannot be polled while the holder runs.
        marker = self._hold_marker(mount)
        mount.client_remote.run(args=["rm", "-f", marker])
        pyscript = dedent("""
            import fcntl
            import os
            import sys
            import time
            fcntl.fcntl(sys.stdin, fcntl.F_SETFL,
                        fcntl.fcntl(sys.stdin, fcntl.F_GETFL) | os.O_NONBLOCK)
            fd = os.open("{path}", os.O_RDONLY)
            if {lock}:
                fcntl.flock(fd, fcntl.LOCK_EX)
            open("{marker}", "w").close()
            while True:
                try:
                    if os.read(0, 4096) == b"":
                        break
                except BlockingIOError:
                    pass
                time.sleep(1)
            os.close(fd)
            """).format(path=path, marker=marker, lock=lock)
        proc = mount._run_python(pyscript)
        mount.background_procs.append(proc)
        self.wait_until_true(
            lambda: mount.client_remote.run(
                args=["test", "-e", marker],
                check_status=False).exitstatus == 0,
            timeout=30, period=1)
        return proc
    def _release_hold(self, mount, proc):
        if proc is None:
            return
        mount._kill_background(proc)
        if proc in mount.background_procs:
            mount.background_procs.remove(proc)
        mount.client_remote.run(args=["rm", "-f", self._hold_marker(mount)])
    def _client_cap_ids(self, ino):
        last = None
        for _ in range(10):
            try:
                dumped = self.fs.rank_tell(["dump", "inode", str(ino)])
            except json.decoder.JSONDecodeError as exc:
                last = str(exc)
                time.sleep(1)
                continue
            inode = dumped.get("inode", dumped)
            caps = inode.get("client_caps") or []
            if caps:
                return {int(cap["client_id"]) for cap in caps}
            last = dumped
            time.sleep(1)
        self.fail("inode {0} has no client caps: {1}".format(ino, last))
    def _try_flock(self, mount):
        """
        Try a non-blocking exclusive flock on TEST_FILE through a new fd.
        Return True if it was granted.
        """
        path = os.path.join(mount.hostfs_mntpt, self.TEST_FILE)
        pyscript = dedent("""
            import errno
            import fcntl
            import os
            fd = os.open("{path}", os.O_RDONLY)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as e:
                if e.errno != errno.EWOULDBLOCK:
                    raise
                print("busy")
            else:
                print("locked")
            """).format(path=path)
        return mount.run_python(pyscript) == "locked"
    def _test_replay_cap_reconnect(self, flock=False):
        holder_a = holder_b = None
        chmod_proc = None
        log_paused = False
        try:
            self.mount_a.run_shell(["touch", self.TEST_FILE])
            # Drop every cap so the flushed open-file table does not list
            # this inode. Otherwise rejoin prefetches it and imports every
            # cap before clientreplay.
            self.mount_a.umount_wait(require_clean=True)
            self.mount_b.umount_wait(require_clean=True)
            # Stretch trim interval so opens stay out of on-disk open-file table.
            self.fs.mds_asok(["config", "set", "mds_log_trim_upkeep_interval",
                              "3600000"])
            time.sleep(3)
            self.fs.mds_asok(["flush", "journal"])
            self.mount_a.mount_wait(mntopts=["noatime"])
            self.mount_b.mount_wait(mntopts=["noatime"])
            ino = self.mount_a.path_to_ino(self.TEST_FILE)
            # Pause the log before the opens. A kclient open journals an
            # EOpen, and if a tick flushes it before the pause, replay loads
            # the inode and the caps never go through cap_imports.
            self.fs.mds_asok(["config", "set", "mds_log_pause", "1"])
            log_paused = True
            holder_a = self._hold_open(self.mount_a)
            holder_b = self._hold_open(self.mount_b, lock=flock)
            client_a = self.mount_a.get_global_id()
            client_b = self.mount_b.get_global_id()
            log.info("ino=%s client_a=%s client_b=%s", ino, client_a, client_b)
            self.assert_session_count(2)
            # Early-reply setattr, kill MDS before journal → CEPH_MDS_FLAG_REPLAY
            chmod_proc = self.mount_a.run_shell(
                ["timeout", "180", "chmod", "600", self.TEST_FILE], wait=False)
            time.sleep(10)
            with self.assert_cluster_log(
                    "failed to reconnect caps for missing inodes",
                    present=False, timeout=20):
                self.fs.rank_fail()
                log_paused = False
                self.fs.wait_for_daemons()
            crashes = self.get_ceph_cmd_stdout("crash", "ls")
            self.assertEqual(
                crashes.strip(), "",
                "MDS crashed during cap reconnect: {0}".format(crashes))
            mode = self.mount_a.run_shell(
                ["stat", "-c", "%a", self.TEST_FILE]).stdout.getvalue().strip()
            self.assertEqual(mode, "600")
            caps = self._client_cap_ids(ino)
            log.info("client caps on inode %s: %s", ino, caps)
            self.assertIn(int(client_a), caps)
            self.assertIn(int(client_b), caps)
            if flock:
                # The lock came with mount_b's reconnect record and has to
                # be recovered along with its cap.
                self.assertFalse(
                    self._try_flock(self.mount_a),
                    "flock held by client.{0} was lost".format(client_b))
                self._release_hold(self.mount_b, holder_b)
                holder_b = None
                self.wait_until_true(lambda: self._try_flock(self.mount_a),
                                     timeout=30, period=1)
        finally:
            if log_paused:
                try:
                    self.fs.mds_asok(["config", "set", "mds_log_pause", "0"])
                except Exception:
                    log.exception("failed to clear mds_log_pause")
            if chmod_proc is not None:
                try:
                    chmod_proc.wait()
                except CommandFailedError:
                    pass
            self._release_hold(self.mount_a, holder_a)
            self._release_hold(self.mount_b, holder_b)
    def test_multi_client_replay_cap_reconnect(self):
        """
        Fail the MDS with two deferred cap reconnects for one inode and one
        unsafe setattr. Both caps must be imported, and the MDS must not
        abort in remove_replay_cap_reconnect().
        """
        self._test_replay_cap_reconnect()
    def test_multi_client_replay_cap_reconnect_flock(self):
        """
        Same, with the client whose request is not replayed holding an
        exclusive flock on the file. The lock must still be held after the
        failover, and go away when its holder closes the file.
        """
        self._test_replay_cap_reconnect(flock=True)
