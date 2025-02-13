from errno import EINVAL, EAGAIN, ENOTEMPTY, ENOENT
from os.path import basename
from logging import getLogger
from typing import Final

from cephfs import Error, InvalidValue, ObjectNotFound

from .subvolume_v2 import SubvolumeV2
from .subvolume_attrs import SubvolumeTypes
from .metadata_manager import MetadataManager
from .auth_metadata import AuthMetadataManager
from .op_sm import SubvolumeOpSm
from ..trash import create_trashcan, open_trashcan
from ...utils import gen_uuid, verify_uuid, safe_join, to_str, to_bytes
from ...fs_util import listdir, path_exists, listsnaps
from ...exception import VolumeException, MetadataMgrException, OpSmException


log = getLogger(__name__)


META_FILE_NAME: Final = '.meta'
# incar = incarnation
INCAR_BASE_DIR: Final = 'roots'
RETAINED_DIR: Final = '.retained'
MNT_DIR: Final = 'mnt'


class SubvolHelper:
    '''
    Convenient helpers for fs_util.py functions.
    '''

    def __init__(self, fs, spec):
        self.fs = fs
        self.spec = spec

    def list_dirs(self, path):
        return [to_str(d) for d in listdir(self.fs, path)]

    def path_exists(self, path, follow_symlink=True):
        return path_exists(self.fs, path, follow_symlink=follow_symlink)

    def list_snaps(self, path):
        return [to_str(s) for s in listsnaps(self.fs, self.spec, path)]


class SubvolumeV3(SubvolHelper, SubvolumeV2):
    '''
    Code for v3 subvolumes.
    '''

    VERSION = 3


    # ----- init and related helper methods -----


    def __init__(self, mgr, fs, spec, group, name, uuid=None):
        super().__init__(fs, spec)

        self.mgr = mgr
        self.fs = fs
        self.spec = spec
        self.group = group

        self.name = to_str(name)
        self.uuid = to_str(uuid) if uuid else gen_uuid()
        verify_uuid(self.uuid)

        self.cmode = None
        self.user_id = None
        self.group_id = None

        self._reset_basic_attrs()

        # UUID of retained incar while a new incar is being created
        self._old_uuid = None

    def _reset_basic_attrs(self):
        self._reset_basic_paths()
        self._reset_md_attrs()

    def _reset_basic_paths(self):
        self._base_path = None
        self._incar_base_path = None
        self._meta_symlink_path = None

        self._meta_file_name = None
        self._meta_path = None

    def _reset_md_attrs(self):
        self._md = None
        self._auth_md = None


    # ----- basic subvol helper -----


    @property
    def base_path(self):
        if not self._base_path:
            self._base_path = safe_join(self.spec.VOL_BASE_PATH,
                                        self.group.name, self.name)
        return self._base_path

    @property
    def incar_base_path(self):
        if not self._incar_base_path:
            self._incar_base_path = safe_join(self.base_path, INCAR_BASE_DIR)
        return self._incar_base_path

    @property
    def meta_file_name(self):
        if not self._meta_file_name:
            self._meta_file_name = META_FILE_NAME + '.' + self.uuid
        return self._meta_file_name

    @property
    def meta_path(self):
        if not self._meta_path:
            self._meta_path = safe_join(self.base_path, self.meta_file_name)
        return self._meta_path

    @property
    def meta_symlink_path(self):
        if not self._meta_symlink_path:
            self._meta_symlink_path = safe_join(self.base_path, META_FILE_NAME)
        return self._meta_symlink_path

    @property
    def md(self):
        if not self._md:
            log.debug(f'for subvol {self.name} loading meta {self.meta_path}')
            self._md = MetadataManager(self.fs, self.meta_path, 0o640)
        return self._md

    @property
    def auth_md(self):
        if not self._auth_md:
            self._auth_md = AuthMetadataManager(self.fs)
        return self._auth_md


    # ----- basic helper methods for v3 incars -----


    def gen_meta_file_name(self, uuid=None):
        uuid = uuid if uuid else self.uuid
        return META_FILE_NAME + '.' + uuid

    def gen_meta_path(self, uuid=None):
        return safe_join(self.base_path, self.gen_meta_file_name(uuid))

    def gen_incar_path(self, uuid=None):
        uuid = uuid if uuid else self.uuid
        return safe_join(self.incar_base_path, uuid)

    def gen_mnt_path(self, uuid=None):
        return safe_join(self.gen_incar_path(uuid), MNT_DIR)

    def gen_retained_path(self, uuid=None):
        return safe_join(self.gen_incar_path(uuid), RETAINED_DIR)

    def gen_snap_base_path(self, uuid=None):
        return safe_join(self.gen_incar_path(uuid), self.spec.SNAP_BASE_DIR)

    def gen_snap_path(self, snap_name, uuid=None):
        return safe_join(self.gen_snap_base_path(uuid), snap_name)

    def gen_snap_data_path(self, snap_name, uuid=None):
        return safe_join(self.gen_snap_base_path(uuid), snap_name, MNT_DIR)

    def get_incars(self):
        return self.list_dirs(self.incar_base_path)


    # ----- methods for subvol creation, opening and removal -----


    def stat_subvol_mnt_path(self):
        try:
            self.fs.stat(self.gen_mnt_path())
        except ObjectNotFound:
            # when subvol is present but it has no incars
            self.fs.stat(self.base_path)

    def mark_subvolume(self):
        '''
        Set vxattr ceph.dir.subvolume to 1 on the incar/UUID path.
        '''
        # if subvol has not incar ATM
        if not self.path_exists(self.gen_incar_path()):
            return

        subvol_xattr = 'ceph.dir.subvolume'
        try:
            # MDS treats this as a no-op for already marked subvolume
            self.fs.setxattr(self.gen_incar_path(), subvol_xattr, b'1', 0)
        except InvalidValue:
            raise VolumeException(EINVAL, f'invalid value for "{subvol_xattr}"')
        except Error as e:
            raise VolumeException(exception=e)

    def _cleanup_on_creation_failure(self, exc):
        assert self.uuid and self.creating

        new_uuid = self.uuid
        old_uuid = self._old_uuid
        try:
            if old_uuid:
                # ".meta" might be pointing to new incar's meta file already,
                # point it back to retained incar's meta file before anything
                # of new incar is removed.
                self.uuid = old_uuid
                self._reset_basic_paths()
                self._reset_md_attrs()
                self.set_meta_symlink(old_uuid)

            # when recreating, trash_incar_dir() removes new incar's meta file
            # too since it's not current incar's anymore. otherwise, it goes
            # along with base dir below.
            if self.path_exists(self.gen_incar_path(new_uuid)):
                self.trash_incar_dir(new_uuid)
            if (self.path_exists(self.incar_base_path) and
                len(self.get_incars()) == 0):
                self.trash_base_dir()
        except Exception as e:
            log.error('cleanup after failed subvol creation failure also '
                      'failed')
            raise VolumeException(exception=e)

        log.info('cleanup after failed subvol creation passed, raising '
                  'exception that cause subvol creation to fail...')
        if isinstance(exc, VolumeException):
            raise exc
        elif isinstance(exc, MetadataMgrException):
            raise VolumeException(EINVAL,
                                  f'exception in subvolume metadata: {exc}')
        elif isinstance(exc, Error):
            raise VolumeException(exception=exc)
        else:
            assert False, 'unexpected exception'

    def set_meta_symlink(self, old_uuid):
        if old_uuid:
            assert self.path_exists(self.gen_meta_path(old_uuid)), \
                ('meta file for previous incar is missing, it is to be '
                 f'created first. self.meta_path = {self.meta_path}')
        else:
            assert self.path_exists(self.gen_meta_path()), \
                ('meta file for current incar is missing, it is to be '
                 f'created first. self.meta_path = {self.meta_path}')

        assert self.uuid in self.meta_file_name, \
            (f'self.meta_file_name = {self.meta_file_name} '
             f'self.uuid = {self.uuid}')

        assert self.meta_file_name == to_str(basename(self.meta_path)), \
            (f'self.meta_file_name = {self.meta_file_name} '
             f'self.meta_path = {self.meta_path}')

        # make new link under temp name and rename it over old one, rename
        # being atomic there's no window (e.g. mgr failover) in which ".meta"
        # is missing and subvol looks like a legacy one.
        tmp_path = safe_join(self.base_path, f'{META_FILE_NAME}.tmp')
        if self.path_exists(tmp_path, follow_symlink=False):
            self.fs.unlink(tmp_path)
        self.fs.symlink(self.meta_file_name, tmp_path[1:])
        self.fs.rename(tmp_path, self.meta_symlink_path)

        if old_uuid:
            log.debug(f'subvol {self.name}: meta link updated successfully')
        else:
            log.debug(f'subvol {self.name}: meta link set successfully')

    def _write_meta_file(self, subvol_type):
        assert self.creating

        try:
            initial_state = SubvolumeOpSm.get_init_state(subvol_type)
        except OpSmException as e:
            if subvol_type == SubvolumeTypes.TYPE_NORMAL:
                raise VolumeException(EINVAL,
                                      'subvol creation failed, exception that '
                                      f'was raised: {e}')
            if subvol_type == SubvolumeTypes.TYPE_CLONE:
                raise VolumeException(EINVAL,
                                      f'clone failed, exception raised: {e}')

        if self.creating or len(self.get_incars()) == 1:
            self.init_config(self.VERSION, subvol_type, self.gen_mnt_path(),
                              initial_state)

        else:
            self._set_incarnation_metadata(subvol_type, self.gen_mnt_path(),
                                           initial_state)

    def _create(self, attrs, subvol_type, write_auth_md):
        assert self.creating

        old_uuid = None
        if self.uuid and self._is_cur_incar_retained_or_trashed():
            old_uuid = self.uuid
            self.uuid = gen_uuid()
        self._old_uuid = old_uuid
        self._reset_basic_paths()
        self._reset_md_attrs()

        mode = attrs.pop('mode')
        if not self.path_exists(self.group.path):
            self.fs.mkdirs(self.group.path, self.spec.DEFAULT_MODE)
        self.fs.mkdirs(self.gen_mnt_path(), mode)

        self.mark_subvolume()
        if attrs.get('pool_namespace') is True:
            attrs['pool_namespace'] = self.namespace
        self.set_attrs(self.gen_mnt_path(), attrs)

        self._write_meta_file(subvol_type)
        self.set_meta_symlink(old_uuid)
        if old_uuid:
            self._reset_md_attrs()

        if write_auth_md:
            # Create the subvolume metadata file which manages auth-ids if it
            # doesn't exist
            self.auth_md.create_subvolume_metadata_file(self.group.name,
                                                        self.name)
        log.debug(f'subvol {self.name}: created successfully')

    def _rm_old_incar_meta_file(self):
        '''
        Previous incar's meta file is not needed anymore if that incar has
        been trashed already. Remove it only after new incar has been created
        successfully, cleanup after a failure needs it to point ".meta" back
        to it.
        '''
        if (self._old_uuid and
            not self.path_exists(self.gen_incar_path(self._old_uuid))):
            self.fs.unlink(self.gen_meta_path(self._old_uuid))

    def _is_cur_incar_retained_or_trashed(self):
        '''
        Current incarnation's dir is trashed (while its meta file stays) when
        its last snap is removed while older incarnations still have snaps.
        A new UUID must be used then too, reusing it would clash with the
        trashed dir.
        '''
        if self.path_exists(self.gen_retained_path()):
            return True
        return (not self.path_exists(self.gen_incar_path()) and
                self.path_exists(self.gen_meta_path()))

    def create(self, attrs):  # type: ignore
        # XXX: never create over an active incar, cleanup after a failure
        # would trash it along with subvol's data.
        assert not (self.uuid and self.path_exists(self.gen_mnt_path())), \
            f'subvol {self.name} has an active incar {self.uuid}'

        self.creating = True

        try:
            self._create(attrs, SubvolumeTypes.TYPE_NORMAL, write_auth_md=True)
            self._rm_old_incar_meta_file()
        except (VolumeException, MetadataMgrException, Error) as e:
            self._cleanup_on_creation_failure(e)

    def remove(self, should_retain_snaps=False):  # type: ignore
        if self.has_snap():
            if not should_retain_snaps:
                raise VolumeException(ENOTEMPTY,
                                      f'subvolume {self.name} has snapshots')

            self.retain_mnt_dir_content()
        else:
            if not (self.md and
                    self.safe_to_remove_subvolume_clone(self.state)):
                raise VolumeException(EAGAIN,
                                      f'{self.name} clone in-progress, please '
                                      'cancel the clone and retry')

            if len(self.get_incars()) == 1:
                self.trash_base_dir()

            # Delete the volume meta file, if it's not already deleted
            self.auth_md.delete_subvolume_metadata_file(self.group.name,
                                                        self.name)

    def trash_base_dir(self):
        create_trashcan(self.fs, self.spec)

        with open_trashcan(self.fs, self.spec) as trashcan:
            # it's incorrect to call this method if there are more than one
            # incars.
            assert len(self.get_incars()) in (0, 1)
            assert self.has_snap() is False
            trashcan.dump(self.base_path, unique=True)

    def trash_incar_dir(self, uuid):
        create_trashcan(self.fs, self.spec)
        with open_trashcan(self.fs, self.spec) as trashcan:
            # same UUID may be trashed again before previous one is purged
            trashcan.dump(self.gen_incar_path(uuid), unique=True)

        # meta file of current incar is still in use since ".meta" points to
        # it, meta file of any other incar is not needed anymore.
        if uuid != self.uuid and self.path_exists(self.gen_meta_path(uuid)):
            self.fs.unlink(self.gen_meta_path(uuid))


    # ==================================================================
    # Methods that makes code of this class compatible with SubvolumeV2,
    # SubvolumeV1 and SubvolumeBase.
    # ==================================================================


    @property
    def vol_spec(self):
        return self.spec

    @property
    def subvolname(self):
        return self.name

    @property
    def metadata_mgr(self):  # type: ignore
        return self.md

    @property
    def auth_mdata_mgr(self):  # type: ignore
        return self.auth_md

    @property
    def config_path(self):
        return self.meta_path

    @property
    def retained(self):
        assert False, \
            ('v2 can be retained but in v3 incars can be retained, so this '
             'method doesn\'t work as it is')

    @property
    def has_pending_purges(self):
        # since v3 does not have in-subvol ".trash" dir, this method must always
        # return False.
        return False

    @property
    def trash_dir(self):
        raise RuntimeError('method trash_dir() shouldn\'t be called in '
                           'subvol v3 codebase, since it doesn\'t have a '
                           'in-subvol trash dir (which is named ".trash" in '
                           'subvol v2)')

    def create_trashcan(self):
        raise RuntimeError('method create_trashcan() shouldn\'t be called in '
                           'subvol v3 codebase, since it doesn\'t have a '
                           'in-subvol trash dir (which is named ".trash" in '
                           'subvol v2)')

    def snapshot_base_path(self):
        return self.gen_snap_base_path()

    def snapshot_path(self, snap_name):
        if snap_path := self.get_snap_path(snap_name):
            return snap_path

        raise VolumeException(ENOENT, f'snap "{snap_name}" does not exist')

    def snapshot_data_path(self, snap_name):
        if snap_data_path := self.get_snap_data_path(snap_name):
            return snap_data_path

        raise VolumeException(ENOENT, f'snap "{snap_name}" does not exist')

    def list_snapshots(self):
        '''
        :return: list of snap names
        :rtype: list of bytes
        '''
        # volume.py from main expects bytes
        return [to_bytes(s) for s in self.get_snap_names()]

    def create_snapshot(self, snap_name):
        return self.create_snap(snap_name)

    def remove_snapshot(self, snap_name, force=False):
        return self.rm_snap(snap_name, force)
