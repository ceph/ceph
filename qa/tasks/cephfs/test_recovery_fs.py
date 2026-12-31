import logging
from os.path import join as os_path_join

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from tasks.cephfs.fragmented_root import FragmentedRoot

log = logging.getLogger(__name__)

class TestFSRecovery(CephFSTestCase):
    """
    Tests for recovering FS after loss of FSMap
    """

    CLIENTS_REQUIRED = 1
    MDSS_REQUIRED = 3

    def test_recover_fs_after_fsmap_removal(self):
        data_pool = self.fs.get_data_pool_name()
        metadata_pool = self.fs.get_metadata_pool_name()
        # write data in mount, and fsync
        self.mount_a.create_n_files('file_on_fs', 1, sync=True)
        # faild MDSs to allow removing the file system in the next step
        self.fs.fail()
        # Remove file system to lose FSMap and keep the pools intact.
        # This mimics the scenario where the monitor store is rebuilt
        # using  OSDs to recover a cluster with corrupt monitor store.
        # The FSMap is permanently lost, but the FS pools are
        # recovered/intact
        self.fs.rm()
        # Recreate file system with pool and previous fscid
        self.run_ceph_cmd(
            'fs', 'new', self.fs.name, metadata_pool, data_pool,
            '--recover', '--force', '--fscid', f'{self.fs.id}')
        self.fs.set_joinable()
        # Check status of file system
        self.fs.wait_for_daemons()
        # check data in file sytem is intact
        filepath = os_path_join(self.mount_a.hostfs_mntpt, 'file_on_fs_0')
        self.assertEqual(self.mount_a.read_file(filepath), "0")

    def test_recover_fs_fragmented_root(self):
        """
        That after the loss of the FSMap, "fs new --recover" gives a file
        system in which each entry of a fragmented root directory is
        reachable. The fragment tree of the root is only in the journal.
        """
        FragmentedRoot.configure(self)
        # The MDS does not flush its journal after the split, so the root
        # inode object keeps the fragment tree from before the split.
        self.config_set('mds', 'mds_flush_journal_after_root_fragment', 'false')
        self.addCleanup(self.config_rm, 'mds',
                        'mds_flush_journal_after_root_fragment')
        # Keep all log segments: vstart_runner.py sets mds_log_max_segments
        # to 10, and the trim of a log segment writes the root inode object.
        # "config set" of the MDS has priority over the configuration file.
        self.fs.rank_tell(["config", "set", "mds_log_max_segments",
                           "100000"])
        data_pool = self.fs.get_data_pool_name()
        metadata_pool = self.fs.get_metadata_pool_name()

        root = FragmentedRoot(self.fs, self.mount_a)
        root.write()
        root.split()
        self.mount_a.umount_wait()

        # Do not flush the journal. Remove the file system and keep the
        # pools.
        self.fs.fail()
        self.assertEqual(root.inode_object_leaves(), ["0/0"])
        self.fs.rm()
        self.run_ceph_cmd(
            'fs', 'new', self.fs.name, metadata_pool, data_pool,
            '--recover', '--force', '--fscid', f'{self.fs.id}')

        # The new file system allows a fragmented root directory
        FragmentedRoot.check_compat(self, self.fs)

        self.fs.set_joinable()
        status = self.fs.wait_for_daemons()
        self.assertEqual(len(list(self.fs.get_ranks(status=status))), 1)
        self.assertEqual(
            sorted(f['str'] for f in self.fs.dirfrag_leaves("/")),
            sorted(f['str'] for f in root.leaves))
        root.scrub(self)
        self.mount_a.mount_wait()
        root.validate(self)
        root.check_new_files(self)
