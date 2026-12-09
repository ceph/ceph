'''
Test subvolume auto-upgrades from subvolume v2 to subvolume v3 with and without
IO load on subvolume.
'''
from io import StringIO
from logging import getLogger
from uuid import uuid4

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


class TestAutoDeferredUpgrade(SubvolAutoUpgrade):
    '''
    Test that subvol upgrade from v2 to v3 is skipped and deferred while subvol
    is a clone that is not complete, and done once cloning is over.
    '''

    def setUp(self):
        super().setUp()
        # keep the cloner from picking up hand-made clones till test lets it.
        self.config_set('mgr', 'mgr/volumes/pause_cloning', True)

    def tearDown(self):
        # stop periodic rescans before super().tearDown() deletes the FS,
        # else an async job can get stuck on the deleted FS.
        self.config_set('mgr', 'mgr/volumes/periodic_async_work', False)
        self.config_set('mgr', 'mgr/volumes/pause_cloning', False)
        super().tearDown()

    def list_files(self, path):
        return self.admin_mount.run_shell(
            f"find {path} -mindepth 1 -printf '%P\\n' | sort", sudo=True,
            stdout=StringIO()).stdout.getvalue()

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

        self.cancel_untracked_clone(v2_subvol)
        v2_subvol.rm('--force')
        self.wait_till_trash_is_empty()

    def test_subvol_with_snap_being_cloned(self):
        '''
        Test that subvol upgrade from v2 to v3 is not deferred for a v2 subvol
        whose snap is being cloned, since v2 snaps don't move on auto-upgrade,
        but is deferred for the v2 clone until cloning is complete. And that
        the clone gets the snap's data.
        '''
        src = SubvolV2Helper(self.mon_manager, self.admin_mount, self.fs.name,
                             uuid=True)
        src.custom_create()
        snap_name = src.custom_create_snap()
        src.verify_custom_made_subvol()
        snap_path = src.gen_pre_v3_snap_path(snap_name).lstrip('/')

        clone = SubvolV2Helper(self.mon_manager, self.admin_mount,
                               self.fs.name, uuid=True)
        clone.custom_create(populate_files=False)
        self.make_pending_clone(clone, src, snap_name, track_id=str(uuid4()))

        # XXX: auto-upgrade is attempted here for both; done for the source,
        # deferred for the clone.
        v3_src_path = src.getpath()
        status = clone.clone_status()
        self.assertEqual(status['status']['state'], 'pending')
        self.assert_not_upgraded(clone)

        # building v3 object, nothing more.
        v3_src = SubvolV3Helper(subvol=src)
        # verify the path returned by last getpath cmd
        self.assertEqual(v3_src_path, v3_src.gen_mnt_path())

        # the cloner looks for clones on a volume only after MGR starts or a
        # "snapshot clone" is run on it, none of which happens for a hand-made
        # clone. make it check all volumes periodically to find it.
        self.config_set('mgr', 'mgr/volumes/periodic_async_work', True)
        self.config_set('mgr', 'mgr/volumes/pause_cloning', False)
        self.wait_for_clone(clone)

        # XXX: triggering auto-upgrade of the clone, cloning is over now
        v3_clone_path = clone.getpath()

        # building v3 object, nothing more.
        v3_clone = SubvolV3Helper(subvol=clone)
        # verify the path returned by last getpath cmd
        self.assertEqual(v3_clone_path, v3_clone.gen_mnt_path())

        v3_src.verify_uuid()
        v3_src.verify_layout()
        v3_src.verify_meta_file()
        v3_src.verify_snap_getpath_cmd(snap_name, version=2)
        v3_clone.verify_uuid()
        v3_clone.verify_layout()

        self.assertEqual(self.list_files(snap_path),
                         self.list_files(v3_clone_path.lstrip('/')))

        v3_src.snap_rm(snap_name)
        v3_src.rm()
        v3_clone.rm()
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

    def test_remount_with_pre_v3_caps(self):
        '''
        Test that after v2 to v3 subvol upgrade a client with caps only for
        the v2 data path of the subvol can mount the subvol at its v3 path,
        since MDS allows it as per ceph.dir.subvolume.prevpath, and that the
        same client can't mount another v3 subvol.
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
        self.user_mount.run_shell_payload('echo pre > pre_v3_file', sudo=True)

        # XXX: triggering auto-upgrade
        v3_sv_path = v2_subvol.getpath()
        v3_subvol = SubvolV3Helper(subvol=v2_subvol)
        self.assertEqual(v3_sv_path, v3_subvol.gen_mnt_path())

        other_sv = SubvolV3Helper(self.mon_manager, self.admin_mount,
                                  self.fs.name)
        other_sv.create()
        retval = self.user_mount.remount(client_id=self.CLIENT_ID,
                                         client_keyring=keyring,
                                         cephfs_mntpt=other_sv.getpath(),
                                         check_status=False)
        self.assertIsNotNone(retval, 'client with pre-v3 caps of a subvol '
                             'could mount another subvol')
        self.assertFalse(self.user_mount.is_mounted())

        self.user_mount.remount(client_id=self.CLIENT_ID,
                                client_keyring=keyring,
                                cephfs_mntpt=v3_sv_path)
        out = self.user_mount.get_shell_payload_stdout('cat pre_v3_file',
                                                       sudo=True)
        self.assertEqual(out.strip(), 'pre')
        self.user_mount.run_shell_payload('echo post > post_v3_file',
                                          sudo=True)

        other_sv.rm()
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
