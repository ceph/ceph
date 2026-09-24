'''
Test subvolume auto-upgrades from subvolume v2 to subvolume v3 with and without
IO load on subvolume.
'''
from logging import getLogger

from tasks.cephfs.helpers.subvolumes import SubvolAutoUpgrade
from tasks.cephfs.helpers.subvolumes import  SubvolV3Helper, SubvolV2Helper
from tasks.cephfs.helpers.gen_io_load import GenIoLoad


log = getLogger(__name__)


class TestBasic(SubvolAutoUpgrade):
    '''
    Test subvol upgrade from v2 to v3 without IO load.
    '''

    def test_subvol(self):
        '''
        Test subvol upgrade from v2 to v3 when subvol is located in the
        default subvol group.
        '''
        v2_subvol = SubvolV2Helper(self.mon_manager, self.admin_mount,
                                   self.fs.name, uuid=True)
        v2_subvol.custom_create()
        v2_subvol.verify_custom_made_subvol()

        # XXX: triggering auto-upgrade
        v3_sv_path = v2_subvol.getpath()

        # building v3 object, nothing more.
        v3_subvol = SubvolV3Helper(subvol=v2_subvol)
        # verify the path returned by last getpath cmd
        self.assertEqual(v3_sv_path, v3_subvol.gen_mnt_path())

        v3_subvol.verify_uuid()
        v3_subvol.verify_layout()
        v3_subvol.verify_meta_file()
        v3_subvol.verify_subvol_ls_cmd()
        v3_subvol.verify_subvol_getpath_cmd()

        v3_subvol.rm()
        self.wait_till_trash_is_empty()

    def test_custom_group_subvol(self):
        '''
        Test subvol upgrade from v2 to v3 when subvol is located in a
        non-default subvol group.
        '''
        v2_subvol = SubvolV2Helper(self.mon_manager, self.admin_mount,
                                   self.fs.name, uuid=True, grp_name=True)
        v2_subvol.custom_create()
        v2_subvol.verify_custom_made_subvol()

        # XXX: triggering auto-upgrade
        v3_sv_path = v2_subvol.getpath()

        # building v3 object, nothing more.
        v3_subvol = SubvolV3Helper(subvol=v2_subvol)
        # verify the path returned by last getpath cmd
        self.assertEqual(v3_sv_path, v3_subvol.gen_mnt_path())

        v3_subvol.verify_uuid()
        v3_subvol.verify_layout()
        v3_subvol.verify_meta_file()
        v3_subvol.verify_subvol_ls_cmd()
        v3_subvol.verify_subvol_getpath_cmd()

        v3_subvol.rm()
        self.wait_till_trash_is_empty()

    def test_subvol_with_v2_snap(self):
        '''
        Test subvol upgrade from v2 to v3 when it has a snap.
        '''
        v2_subvol = SubvolV2Helper(self.mon_manager, self.admin_mount,
                                   self.fs.name, uuid=True)
        v2_subvol.custom_create()
        snap_name = v2_subvol.custom_create_snap()
        v2_subvol.verify_custom_made_subvol()

        # XXX: triggering auto-upgrade
        v3_sv_path = v2_subvol.getpath()

        # building v3 object, nothing more.
        v3_subvol = SubvolV3Helper(subvol=v2_subvol)
        # verify the path returned by last getpath cmd
        self.assertEqual(v3_sv_path, v3_subvol.gen_mnt_path())

        v3_subvol.verify_uuid()
        v3_subvol.verify_layout()
        v3_subvol.verify_meta_file()
        v3_subvol.verify_subvol_ls_cmd()
        v3_subvol.verify_subvol_getpath_cmd()
        v3_subvol.verify_snap_ls_cmd(snap_name)
        v3_subvol.verify_snap_getpath_cmd(snap_name, version=2)

        v3_subvol.snap_rm(snap_name)
        v3_subvol.rm()
        self.wait_till_trash_is_empty()

    def test_pending_clone(self):
        '''
        Test that subvol upgrade from v2 to v3 is skipped and deferred when
        subvol is a clone in pending state.
        '''
        v2_subvol = SubvolV2Helper(self.mon_manager, self.admin_mount,
                                   self.fs.name, uuid=True)
        v2_subvol.custom_create()
        self.make_pending_clone(v2_subvol)

        # XXX: auto-upgrade is attempted here and deferred
        status = v2_subvol.clone_status()
        self.assertEqual(status['status']['state'], 'pending')
        self.assert_not_upgraded(v2_subvol)

        v2_subvol.rm('--force')
        self.wait_till_trash_is_empty()


class TestWithIoLoad(SubvolAutoUpgrade):
    '''
    Test subvol upgrade from v2 to v3 while IO is being performed on the subvol.
    '''

    INITIAL_WAIT = 5
    CLIENT_ID = 'x1'
    IO_CRASHED_MSG = ('writer threads crashed without causing test to fail! '
                      'this should be impossible!')

    def test_with_fs_client(self):
        '''
        Test subvol upgrade from v2 to v3 when subvol is located in the
        default subvol group and the subvol is under IO load.
        '''
        v2_subvol = SubvolV2Helper(self.mon_manager, self.admin_mount,
                                   self.fs.name, uuid=True)
        v2_subvol.custom_create()
        v2_subvol.verify_custom_made_subvol()

        # default client of this mount has caps for entire FS.
        self.user_mount.remount(cephfs_mntpt=v2_subvol.gen_mnt_path())
        self.writer = GenIoLoad(self.user_mount, '/',
                                initial_wait=self.INITIAL_WAIT,
                                raise_method=self.raise_method)
        self.writer.start()

        # XXX: triggering auto-upgrade
        v3_sv_path = v2_subvol.getpath()

        self.assertEqual(self.writer.is_alive(), True, self.IO_CRASHED_MSG)
        # building v3 object, nothing more.
        v3_subvol = SubvolV3Helper(subvol=v2_subvol)
        # verify the path returned by last getpath cmd
        self.assertEqual(v3_sv_path, v3_subvol.gen_mnt_path())

        v3_subvol.verify_uuid()
        v3_subvol.verify_layout()
        v3_subvol.verify_meta_file()
        v3_subvol.verify_subvol_ls_cmd()
        v3_subvol.verify_subvol_getpath_cmd()

        self.writer.stop()
        # verify number of files written to ensure nothing was lost
        self.writer.verify_num_of_files_written()

        v3_subvol.rm()
        self.wait_till_trash_is_empty()

    def test_with_subvol_client(self):
        '''
        Test subvol upgrade from v2 to v3 when subvol is located in the default
        subvol group and is under IO load via a client that has caps only for
        the data path of the subvol that is being upgraded.
        '''
        v2_subvol = SubvolV2Helper(self.mon_manager, self.admin_mount,
                                   self.fs.name, uuid=True)
        v2_subvol.custom_create()
        v2_subvol.verify_custom_made_subvol()

        keyring = v2_subvol.custom_subvol_auth(self.CLIENT_ID,
                                               self.fs.data_pool_name)
        self.user_mount.remount(client_id=self.CLIENT_ID,
                                client_keyring=keyring,
                                cephfs_mntpt=v2_subvol.gen_mnt_path())
        self.writer = GenIoLoad(self.user_mount, '/',
                                initial_wait=self.INITIAL_WAIT,
                                raise_method=self.raise_method)
        self.writer.start()

        # XXX: triggering auto-upgrade
        v3_sv_path = v2_subvol.getpath()

        self.assertEqual(self.writer.is_alive(), True, self.IO_CRASHED_MSG)
        # building v3 object, nothing more.
        v3_subvol = SubvolV3Helper(subvol=v2_subvol)
        # verify the path returned by last getpath cmd
        self.assertEqual(v3_sv_path, v3_subvol.gen_mnt_path())

        v3_subvol.verify_uuid()
        v3_subvol.verify_layout()
        v3_subvol.verify_meta_file()
        v3_subvol.verify_subvol_ls_cmd()
        v3_subvol.verify_subvol_getpath_cmd()

        self.writer.stop()
        # verify number of files written to ensure nothing was lost
        self.writer.verify_num_of_files_written()

        v3_subvol.rm()
        self.wait_till_trash_is_empty()

    def test_with_subvol_client_with_snap(self):
        '''
        Test subvol upgrade from v2 to v3 when subvol is located in the default
        subvol group, contains a snapshot and is under IO load via a client that
        has caps only for the data path of the subvolume that is being upgraded.
        '''
        v2_subvol = SubvolV2Helper(self.mon_manager, self.admin_mount,
                                   self.fs.name, uuid=True)
        v2_subvol.custom_create()
        snap_name = v2_subvol.custom_create_snap()
        v2_subvol.verify_custom_made_subvol()
        v2_subvol.verify_custom_made_snap(snap_name)

        keyring = v2_subvol.custom_subvol_auth(self.CLIENT_ID,
                                               self.fs.data_pool_name)
        self.user_mount.remount(client_id=self.CLIENT_ID,
                                client_keyring=keyring,
                                cephfs_mntpt=v2_subvol.gen_mnt_path())
        self.writer = GenIoLoad(self.user_mount, '/',
                                initial_wait=self.INITIAL_WAIT,
                                raise_method=self.raise_method)
        self.writer.start()

        # XXX: triggering auto-upgrade
        v3_sv_path = v2_subvol.getpath()

        self.assertEqual(self.writer.is_alive(), True, self.IO_CRASHED_MSG)
        # building v3 object, nothing more.
        v3_subvol = SubvolV3Helper(subvol=v2_subvol)
        # verify the path returned by last getpath cmd
        self.assertEqual(v3_sv_path, v3_subvol.gen_mnt_path())

        v3_subvol.verify_uuid()
        v3_subvol.verify_layout()
        v3_subvol.verify_meta_file()
        v3_subvol.verify_subvol_ls_cmd()
        v3_subvol.verify_subvol_getpath_cmd()
        v3_subvol.verify_snap_ls_cmd(snap_name)
        v3_subvol.verify_snap_getpath_cmd(snap_name, version=2)

        self.writer.stop()
        # verify number of files written to ensure nothing was lost
        self.writer.verify_num_of_files_written()

        v3_subvol.snap_rm(snap_name)
        v3_subvol.rm()
        self.wait_till_trash_is_empty()
