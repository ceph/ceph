"""
Test our tools for recovering metadata from the data pool into an alternate pool
"""

import logging
import re
import traceback
from collections import namedtuple
from io import BytesIO, StringIO

from teuthology.exceptions import CommandFailedError
from tasks.cephfs.cephfs_test_case import CephFSTestCase

log = logging.getLogger(__name__)


ValidationError = namedtuple("ValidationError", ["exception", "backtrace"])


class OverlayWorkload(object):
    def __init__(self):
        self._initial_state = None

        # Accumulate backtraces for every failed validation, and return them.  Backtraces
        # are rather verbose, but we only see them when something breaks, and they
        # let us see which check failed without having to decorate each check with
        # a string
        self._errors = []

    def assert_equal(self, a, b):
        try:
            if a != b:
                raise AssertionError("{0} != {1}".format(a, b))
        except AssertionError as e:
            self._errors.append(
                ValidationError(e, traceback.format_exc(3))
            )

    def write(self):
        """
        Write the workload files to the mount
        """
        raise NotImplementedError()

    def validate(self):
        """
        Read from the mount and validate that the workload files are present (i.e. have
        survived or been reconstructed from the test scenario)
        """
        raise NotImplementedError()

    def damage(self, fs):
        """
        Damage the filesystem pools in ways that will be interesting to recover from.  By
        default just wipe everything in the metadata pool
        """

        pool = fs.get_metadata_pool_name()
        fs.rados(["purge", pool, '--yes-i-really-really-mean-it'])

    def flush(self, fs):
        """
        Called after client unmount, after write: flush whatever you want
        """
        fs.rank_asok(["flush", "journal"])


class SimpleOverlayWorkload(OverlayWorkload):
    """
    Single file, single directory, check that it gets recovered and so does its size
    """
    def write(self, mount):
        mount.run_shell(["mkdir", "subdir"])
        mount.write_n_mb("subdir/sixmegs", 6)
        self._initial_state = mount.stat("subdir/sixmegs")

    def validate(self, recovery_mount):
        recovery_mount.run_shell(["ls", "subdir"])
        st = recovery_mount.stat("subdir/sixmegs")
        self.assert_equal(st['st_size'], self._initial_state['st_size'])
        return self._errors

class TestRecoveryPool(CephFSTestCase):
    MDSS_REQUIRED = 2
    CLIENTS_REQUIRED = 1
    REQUIRE_RECOVERY_FILESYSTEM = True

    def is_marked_damaged(self, rank):
        mds_map = self.fs.get_mds_map()
        return rank in mds_map['damaged']

    def _rebuild_metadata(self, workload, other_pool=None, workers=1):
        """
        That when all objects in metadata pool are removed, we can rebuild a metadata pool
        based on the contents of a data pool, and a client can see and read our files.
        """

        # First, inject some files

        workload.write(self.mount_a)

        # Unmount the client and flush the journal: the tool should also cope with
        # situations where there is dirty metadata, but we'll test that separately
        self.mount_a.umount_wait()
        workload.flush(self.fs)
        self.fs.fail()

        # After recovery, we need the MDS to not be strict about stats (in production these options
        # are off by default, but in QA we need to explicitly disable them)
        # Note: these have to be written to ceph.conf to override existing ceph.conf values.
        self.fs.set_ceph_conf('mds', 'mds verify scatter', False)
        self.fs.set_ceph_conf('mds', 'mds debug scatterstat', False)
        self.fs.mds_restart()

        # Apply any data damage the workload wants
        workload.damage(self.fs)

        # Create the alternate pool if requested
        recovery_fs = self.mds_cluster.newfs(name="recovery_fs", create=False)
        recovery_fs.set_data_pool_name(self.fs.get_data_pool_name())
        recovery_fs.create(recover=True, metadata_overlay=True)

        recovery_pool = recovery_fs.get_metadata_pool_name()
        self.run_ceph_cmd('-s')

        # Reset the MDS map in case multiple ranks were in play: recovery procedure
        # only understands how to rebuild metadata under rank 0
        #self.fs.reset()
        #self.fs.table_tool([self.fs.name + ":0", "reset", "session"])
        #self.fs.table_tool([self.fs.name + ":0", "reset", "snap"])
        #self.fs.table_tool([self.fs.name + ":0", "reset", "inode"])

        # Run the recovery procedure
        recovery_fs.data_scan(['init', '--force-init',
                               '--filesystem', recovery_fs.name,
                               '--alternate-pool', recovery_pool])
        recovery_fs.table_tool([recovery_fs.name + ":0", "reset", "session"])
        recovery_fs.table_tool([recovery_fs.name + ":0", "reset", "snap"])
        recovery_fs.table_tool([recovery_fs.name + ":0", "reset", "inode"])
        if False:
            with self.assertRaises(CommandFailedError):
                # Normal reset should fail when no objects are present, we'll use --force instead
                self.fs.journal_tool(["journal", "reset", "--yes-i-really-really-mean-it"], 0)

        recovery_fs.data_scan(['scan_extents', '--alternate-pool',
                           recovery_pool, '--filesystem', self.fs.name,
                           self.fs.get_data_pool_name()])
        recovery_fs.data_scan(['scan_inodes', '--alternate-pool',
                           recovery_pool, '--filesystem', self.fs.name,
                           '--force-corrupt', '--force-init',
                           self.fs.get_data_pool_name()])
        recovery_fs.data_scan(['scan_links', '--filesystem', recovery_fs.name])
        recovery_fs.journal_tool(['event', 'recover_dentries', 'list',
                              '--alternate-pool', recovery_pool], 0)
        recovery_fs.journal_tool(["journal", "reset", "--force", "--yes-i-really-really-mean-it"], 0)

        # Start the MDS
        recovery_fs.set_joinable()
        status = recovery_fs.wait_for_daemons()

        self.config_set('mds', 'debug_mds', '20')
        for rank in recovery_fs.get_ranks(status=status):
            recovery_fs.rank_tell(['scrub', 'start', '/', 'force,recursive,repair'], rank=rank['rank'], status=status)
        log.info(str(recovery_fs.status()))

        # Mount a client
        self.mount_a.mount_wait(cephfs_name=recovery_fs.name)

        # See that the files are present and correct
        errors = workload.validate(self.mount_a)
        if errors:
            log.error("Validation errors found: {0}".format(len(errors)))
            for e in errors:
                log.error(e.exception)
                log.error(e.backtrace)
            raise AssertionError("Validation failed, first error: {0}\n{1}".format(
                errors[0].exception, errors[0].backtrace
            ))

    def test_rebuild_simple(self):
        self._rebuild_metadata(SimpleOverlayWorkload())

    def _keep_log_segments(self):
        # Keep the events of the journal: vstart_runner.py sets
        # mds_log_max_segments to 10. "config set" of the MDS has priority
        # over the configuration file. setUp() restarts the MDS daemons.
        self.fs.rank_tell(["config", "set", "mds_log_max_segments",
                           "100000"])

    def _fail_with_journal(self):
        """
        Fail the file system with the events still in the journal, and
        restart the MDS daemons with the settings for a recovered file
        system.
        """
        # Do not flush the journal
        self.fs.fail()

        # After recovery, the statistics are not correct
        self.set_conf('mds', 'mds verify scatter', False)
        self.set_conf('mds', 'mds debug scatterstat', False)
        self.fs.mds_restart()

    def _rebuild_in_recovery_pool(self):
        """
        Do the procedure of disaster-recovery-experts.rst with an alternate
        metadata pool, up to "recover_dentries". Return the recovery file
        system.
        """
        recovery_fs = self.mds_cluster.newfs(name="recovery_fs", create=False)
        recovery_fs.set_data_pool_name(self.fs.get_data_pool_name())
        recovery_fs.create(recover=True, metadata_overlay=True)
        recovery_pool = recovery_fs.get_metadata_pool_name()

        recovery_fs.table_tool([recovery_fs.name + ":0", "reset", "session"])
        recovery_fs.table_tool([recovery_fs.name + ":0", "reset", "snap"])
        recovery_fs.table_tool([recovery_fs.name + ":0", "reset", "inode"])
        recovery_fs.journal_tool(["journal", "reset", "--force",
                                  "--yes-i-really-really-mean-it"], 0)
        recovery_fs.data_scan(['init', '--force-init',
                               '--filesystem', recovery_fs.name,
                               '--alternate-pool', recovery_pool])
        recovery_fs.data_scan(['scan_extents', '--alternate-pool',
                               recovery_pool, '--filesystem', self.fs.name,
                               self.fs.get_data_pool_name()])
        recovery_fs.data_scan(['scan_inodes', '--alternate-pool',
                               recovery_pool, '--filesystem', self.fs.name,
                               '--force-corrupt',
                               self.fs.get_data_pool_name()])
        recovery_fs.data_scan(['scan_links', '--filesystem',
                               recovery_fs.name])
        return recovery_fs

    def _recover_dentries(self, recovery_fs, output="list"):
        """
        Write the journal of the damaged file system into the recovery pool.
        """
        return self.fs.journal_tool(
            ['event', 'recover_dentries', output,
             '--alternate-pool', recovery_fs.get_metadata_pool_name()], 0)

    def _start_recovery_fs(self, recovery_fs):
        """
        Start the MDS of the recovery file system, check that no rank is
        damaged, and mount the recovery file system.
        """
        recovery_fs.set_joinable()
        status = recovery_fs.wait_for_daemons()
        self.assertEqual(recovery_fs.get_damaged(status=status), [])
        self.mount_a.mount_wait(cephfs_name=recovery_fs.name)

    @staticmethod
    def _omap_header(fs, oid):
        return fs.radosmo(["getomapheader", oid, "-"], stdout=BytesIO())

    def test_recover_dentries_lost_root_dirfrag(self):
        """
        That "recover_dentries --alternate-pool" writes the journal entries
        of the root directory into the recovery pool when the dirfrag object
        of the root does not exist in the damaged metadata pool or in the
        recovery pool.
        """
        self._keep_log_segments()
        # A directory has no data objects: only the journal has its dentry.
        # Thus scan_inodes does not create the dirfrag object of the root in
        # the recovery pool.
        self.mount_a.run_shell(["mkdir", "journal_dir"])
        self.mount_a.umount_wait()
        self._fail_with_journal()

        # Lose the dirfrag object of the root in the damaged file system
        self.fs.radosm(["rm", "1.00000000"])

        recovery_fs = self._rebuild_in_recovery_pool()
        self._recover_dentries(recovery_fs)

        # The tool created the dirfrag object of the root in the recovery
        # pool, with the fnode of the journal and the dentry
        keys = recovery_fs.radosmo(["listomapkeys", "1.00000000"],
                                   stdout=StringIO()).split()
        self.assertIn("journal_dir_head", keys)
        self.assertNotEqual(self._omap_header(recovery_fs, "1.00000000"), b"")

        # The recovery file system shows the directory
        self._start_recovery_fs(recovery_fs)
        self.assertIn("journal_dir", self.mount_a.ls(sudo=True))
        self.assertEqual(self.mount_a.ls("journal_dir", sudo=True), [])

    def test_recover_dentries_lost_root_dirfrag_with_file(self):
        """
        That "recover_dentries --alternate-pool" writes the journal entries
        of the root directory into the dirfrag object of the root that
        scan_inodes created in the recovery pool, and keeps its fnode, when
        the dirfrag object of the root does not exist in the damaged
        metadata pool.
        """
        self._keep_log_segments()
        # A file with data objects. The journal flush writes its backtrace,
        # so scan_inodes puts the file into the root of the recovery pool.
        self.mount_a.run_shell_payload(
            "echo data_file > data_file && sync data_file")
        self.fs.rank_asok(["flush", "journal"])
        # Only the journal has the dentry of this directory
        self.mount_a.run_shell(["mkdir", "journal_dir"])
        self.mount_a.umount_wait()
        self._fail_with_journal()

        # Lose the dirfrag object of the root in the damaged file system
        self.fs.radosm(["rm", "1.00000000"])

        recovery_fs = self._rebuild_in_recovery_pool()
        header = self._omap_header(recovery_fs, "1.00000000")
        self.assertNotEqual(header, b"")
        self._recover_dentries(recovery_fs)

        # The tool kept the fnode that scan_inodes wrote
        self.assertEqual(self._omap_header(recovery_fs, "1.00000000"), header)

        # The recovery file system shows the file and the directory
        self._start_recovery_fs(recovery_fs)
        ls = self.mount_a.ls(sudo=True)
        self.assertIn("data_file", ls)
        self.assertIn("journal_dir", ls)

    def test_recover_dentries_stray_dirfrags(self):
        """
        That "recover_dentries --alternate-pool" writes an fnode into each
        dirfrag object of a stray directory that it creates in the recovery
        pool, and that rank 0 of the recovery file system then starts.

        The recovery pool has no dirfrag object of a stray directory. When
        the journal has an unlink, the tool writes the dentry of the stray
        directory into the MDS directory of the recovery pool. The MDS then
        reads the dirfrag object of the stray directory.
        """
        self._keep_log_segments()
        self.mount_a.run_shell_payload(
            "echo stray_file > stray_file && sync stray_file")
        self.fs.rank_asok(["flush", "journal"])
        # Only the journal has the unlink and the new directory
        self.mount_a.run_shell(["rm", "stray_file"])
        self.mount_a.run_shell(["mkdir", "journal_dir"])
        self.mount_a.umount_wait()
        self._fail_with_journal()

        recovery_fs = self._rebuild_in_recovery_pool()
        self._recover_dentries(recovery_fs)

        objects = recovery_fs.radosmo(["ls"], stdout=StringIO()).split()
        strays = sorted(o for o in objects
                        if re.match(r"^60[0-9]\.00000000$", o))
        log.info(f"stray dirfrag objects of the recovery pool: {strays}")
        self.assertNotEqual(strays, [])
        for oid in strays:
            self.assertNotEqual(self._omap_header(recovery_fs, oid), b"",
                                f"no fnode in {oid}")

        # Rank 0 is not damaged. Do not examine the removed file: the MDS
        # purges the stray entry at any time.
        self._start_recovery_fs(recovery_fs)
        self.assertIn("journal_dir", self.mount_a.ls(sudo=True))
