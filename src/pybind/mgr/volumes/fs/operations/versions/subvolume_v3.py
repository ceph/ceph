from errno import EINVAL, EAGAIN, ENOTEMPTY, ENOENT
from os import strerror
from os.path import basename, dirname
from logging import getLogger
from typing import Final
from datetime import datetime

from cephfs import Error, InvalidValue, NoData, ObjectNotFound

from .subvolume_v2 import SubvolumeV2
from .subvolume_attrs import SubvolumeTypes, SubvolumeStates
from .metadata_manager import MetadataManager
from .auth_metadata import AuthMetadataManager
from .op_sm import SubvolumeOpSm
from ..trash import create_trashcan, open_trashcan
from ..clone_index import open_clone_index
from ..access import deny_access
from ..rankevicter import RankEvicter
from ..volume import get_mds_map
from ..snapshot_util import mksnap, rmsnap
from ..template import SubvolumeOpType
from ...utils import gen_uuid, verify_uuid, safe_join, to_bytes, to_str
from ...fs_util import (listdir, path_exists, listsnaps, has_snaps,
                        is_inherited_snap)
from ...exception import (VolumeException, MetadataMgrException, OpSmException,
                          IndexException, SubvolAutoUpgradeDeferred,
                          InvalidUuidError, V2UpgradeError, V1UpgradeError,
                          EvictionError)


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

    def has_snaps(self, path):
        return has_snaps(self.fs, self.spec, path)

    def mksnap(self, snap_path):
        return mksnap(self.fs, snap_path)

    def rmsnap(self, snap_path):
        return rmsnap(self.fs, snap_path)


class V1V2Base(SubvolHelper):
    '''
    Base class for methods of V1Incar and V2Incar
    '''

    # set by derived classes
    PRE_V3_VER: str

    def __init__(self, fs, spec, base_path, md):
        super().__init__(fs, spec)

        self.fs = fs
        self.spec = spec
        self.base_path: Final = base_path
        self.md = md

        self.upgrading = False

        self.v3_incar_base_path = safe_join(self.base_path, INCAR_BASE_DIR)
        self.empty = None
        self._uuid = None
        self._meta_path = None
        self._uuid_path = None
        self._snap_base_path = None

    def mark_empty(self):
        assert not self.empty
        self.empty = True

        self.fs = None
        self.spec = None
        self._meta_path = None
        self._uuid_path = None

    def mark_upgraded(self):
        assert self.upgrading
        self.upgrading = False
        self._meta_path = None

    def is_upgraded(self):
        if self.upgrading:
            return False
        else:
            return self.path_exists(self.v3_incar_base_path)

    def fetch_uuid(self):
        if self.is_upgraded():
            self.md.refresh()
            # pre-v3 incar section is for either v1 or v2 incar, not both.
            if self.md.get_pre_v3_version(def_val=None) != self.PRE_V3_VER:
                return None
            return self.md.get_pre_v3_uuid(def_val=None)

        subdirs = self.list_dirs(self.base_path)
        if INCAR_BASE_DIR in subdirs:
            subdirs.remove(INCAR_BASE_DIR)
        if subdirs:
            verify_uuid(subdirs[0])
            return subdirs[0]

    @property
    def uuid(self):
        if self.empty:
            return

        if not self._uuid:
            self._uuid = self.fetch_uuid()
        return self._uuid

    @property
    def uuid_path(self):
        if not self._uuid_path:
            self._uuid_path = safe_join(self.base_path, self.uuid)
        return self._uuid_path

    @property
    def meta_path(self):
        assert not self.is_upgraded(), \
            ('v1/v2 subvolume has been upgraded to v3, v1/v2 meta path is '
             'now invalid and non-existent')

        if not self._meta_path:
            self._meta_path = safe_join(self.base_path, META_FILE_NAME)
        return self._meta_path

    def get_snap_base_path(self):
        raise NotImplementedError('to be overridden by derived classes')

    def get_snap_names(self):
        if self.empty:
            return []

        return self.list_snaps(self.get_snap_base_path())

    def get_snap_path(self, snap_name):
        if self.empty:
            return

        if snap_name in self.get_snap_names():
            return safe_join(self.get_snap_base_path(), snap_name)

    def has_snap(self, snap_name=None):
        if self.empty:
            return False

        if snap_name:
            return snap_name in self.get_snap_names()
        else:
            if not self.path_exists(self.get_snap_base_path()):
                return False
            return self.has_snaps(self.get_snap_base_path())


class V1Incar(V1V2Base):
    '''
    For helping SubvolV3 with its v1 incarnation and v1 subvol layout during
    subvol auto-upgrade.
    '''

    PRE_V3_VER = 'v1'

    def __init__(self, fs, spec, base_path, md, creating_v3):
        super().__init__(fs, spec, base_path, md)

        if creating_v3:
            self.empty = True
        else:
            if uuid := self.fetch_uuid():
                self.empty = False
                self._uuid = uuid
            else:
                self.empty = True

    def mark_upgraded(self):
        super().mark_upgraded()

        self._snap_base_path = None

    def fetch_snap_base_path(self):
        if self.empty:
            return

        if self.is_upgraded():
            # mnt dir is renamed to retained dir when subvol is removed while
            # retaining its snaps, v1 snaps move along with it.
            incar_path = safe_join(self.base_path, INCAR_BASE_DIR, self.uuid)
            if self.path_exists(safe_join(incar_path, RETAINED_DIR)):
                data_dir = RETAINED_DIR
            else:
                data_dir = MNT_DIR
            return safe_join(incar_path, data_dir, self.spec.SNAP_BASE_DIR)
        else:
            return safe_join(self.uuid_path, self.spec.SNAP_BASE_DIR)

    def get_snap_base_path(self):
        if self.empty:
            return

        if not self._snap_base_path:
            self._snap_base_path = self.fetch_snap_base_path()
        return self._snap_base_path

    def get_snap_data_path(self, snap_name):
        if self.empty:
            return

        # in v1, snap path is same snap data path
        return self.get_snap_path(snap_name)

    def is_snap_path(self, path):
        if self.empty:
            return

        # v1 snap path is <base>/roots/<uuid>/<mnt or .retained>/.snap/<snap>.
        # checking for "roots" alone would match v3 snap path of a subvol
        # named "roots" as well.
        uuid_path = dirname(dirname(dirname(path)))
        return (self.uuid == to_str(basename(uuid_path)) and
                INCAR_BASE_DIR == to_str(basename(dirname(uuid_path))))


class V2Incar(V1V2Base):
    '''
    For helping SubvolV3 with its v2 incarnation and v2 subvol layout during
    subvol auto-upgrade.
    '''

    PRE_V3_VER = 'v2'

    def __init__(self, fs, spec, base_path, md, creating_v3):
        super().__init__(fs, spec, base_path, md)

        if creating_v3:
            self.empty = True
        else:
            if uuid := self.fetch_uuid():
                self.empty = False
                self._uuid = uuid
            else:
                self.empty = True

    def get_snap_base_path(self):
        if self.empty:
            return

        if not self._snap_base_path:
            self._snap_base_path = safe_join(self.base_path,
                                             self.spec.SNAP_BASE_DIR)
        return self._snap_base_path

    def get_snap_data_path(self, snap_name):
        if self.empty:
            return

        if snap_name not in self.get_snap_names():
            return

        # each v2 incar had its own UUID, so snaps taken in different v2
        # incars contain different UUID dirs.
        snap_path = safe_join(self.get_snap_base_path(), snap_name)
        uuids = self.list_dirs(snap_path)
        if self.uuid in uuids:
            return safe_join(snap_path, self.uuid)
        for uuid in uuids:
            try:
                verify_uuid(uuid)
            except InvalidUuidError:
                continue
            return safe_join(snap_path, uuid)

    def is_snap_path(self, path):
        if self.empty:
            return

        subvol_name = to_str(basename(self.base_path))
        return (subvol_name == to_str(basename(dirname(dirname(path)))))


class SubvolumeV3(SubvolHelper, SubvolumeV2):
    '''
    Code for v3 subvolumes.
    '''

    VERSION = 3


    # ----- init and related helper methods -----


    def __init__(self, mgr, fs, spec, group, name, uuid=None,
                 disc_version=None):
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

        # TODO: check if we can do without self.creating without too much
        # hassle?
        self.creating = False
        # UUID of retained incar while a new incar is being created
        self._old_uuid = None

        if disc_version is None:
            self.creating = True
        elif disc_version == self.VERSION:
            verify_uuid(self.uuid)
        elif disc_version < self.VERSION:
            self._init_upgrade(disc_version)
        else:
            msg = f'disc_version = {disc_version}'
            log.error(msg)
            assert False, msg

    def _reset_basic_attrs(self):
        self._reset_basic_paths()
        self._reset_md_attrs()
        self._reset_v2_helper()
        self._reset_v1_helper()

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


    # ----- v3 helpers -----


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


    # ----- v2 and v1 helpers -----


    @property
    def v2(self):
        if not self._v2: # type: ignore
            self._v2 = V2Incar(self.fs, self.spec, # type: ignore
                               self.base_path, self.md, self.creating)
        return self._v2

    def _reset_v2_helper(self):
        self._v2 = None # type: ignore

    @property
    def v1(self):
        if not self._v1: # type: ignore
            self._v1 = V1Incar(self.fs, self.spec,  # type: ignore
                               self.base_path, self.md, self.creating)
        return self._v1

    def _reset_v1_helper(self):
        self._v1 = None # type: ignore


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
        if old_uuid:
            # v1/v2 snaps outlive the incar that was upgraded from v1/v2,
            # so pre-v3 incar info is needed in meta file of new incar too.
            self.copy_pre_v3_incar_sec_in_meta(old_uuid)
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

            # already retained, nothing more to do (same as v2), unless a
            # previous attempt was interrupted after updating meta file but
            # before moving mnt dir away.
            if (self.state == SubvolumeStates.STATE_RETAINED and
                not self.path_exists(self.gen_mnt_path())):
                return

            # snaps belong only to older incars; this incar has nothing worth
            # retaining, so trash it rather than leaving behind an empty
            # retained incar that nothing would ever clean up.
            if not self._cur_incar_has_snaps():
                self._clear_prev_path()
                if self.state != SubvolumeStates.STATE_RETAINED:
                    self.update_meta_file_after_retain()
                self.trash_incar_dir(self.uuid)
            else:
                self.retain_mnt_dir_content()

            self.auth_md.delete_subvolume_metadata_file(self.group.name,
                                                        self.name)
        else:
            if not (self.md and
                    self.safe_to_remove_subvolume_clone(self.state)):
                raise VolumeException(EAGAIN,
                                      f'{self.name} clone in-progress, please '
                                      'cancel the clone and retry')

            if len(self.get_incars()) == 1:
                self._clear_prev_path()
                self.trash_base_dir()

            # Delete the volume meta file, if it's not already deleted
            self.auth_md.delete_subvolume_metadata_file(self.group.name,
                                                        self.name)

    def _cur_incar_has_snaps(self):
        '''
        Return True if current incar has v3 snaps or is the upgraded v1/v2
        incar that still holds v1/v2 snaps.
        '''
        if self.has_snaps(self.gen_snap_base_path()):
            return True
        for pre_v3 in (self.v1, self.v2):
            if not pre_v3.empty and pre_v3.uuid == self.uuid:
                return True
        return False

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


    # ----- helper methods for subvol auth code -----


    def _get_prev_path_xattr(self):
        try:
            prev_path = self.fs.getxattr(self.gen_mnt_path(),
                                         'ceph.dir.subvolume.prevpath')
            return to_str(prev_path) if prev_path else None
        except Error:
            return None

    def _get_prev_path(self):
        '''
        Return pre-v3 path of this subvol, so that caps for it can be removed
        and clients that use it can be evicted.
        '''
        if prev_path := self._get_prev_path_xattr():
            return prev_path

        # prevpath xattr is on the mnt dir of the upgraded incarnation, if
        # current incarnation is a newer one, fall back to meta file.
        prev_path = self.md.get_option(self.md.PRE_V3_INCAR_SEC,
                                       self.md.PRE_V3_PATH_KEY, def_val=None)
        if not prev_path:
            return None
        return prev_path if prev_path[0] == '/' else '/' + prev_path

    def _clear_prev_path(self):
        '''
        Clients with pre-v3 caps must not keep access to data that is being
        retained or trashed. Without this, the MDS would keep allowing them
        access since prevpath stays on the srnode of mnt dir across renames.
        '''
        if not self._get_prev_path_xattr():
            return

        try:
            self.fs.removexattr(self.gen_mnt_path(),
                                'ceph.dir.subvolume.prevpath')
        except Error as e:
            raise VolumeException(exception=e)

    def deauthorize(self, auth_id):
        super().deauthorize(auth_id)
        prev_path = self._get_prev_path()
        if not prev_path:
            return
        client_entity = f'client.{auth_id}'

        # pre-v3 caps were granted as per layout of pre-v3 UUID dir, which is
        # mnt dir now.
        mnt_path = self.gen_mnt_path()
        try:
            pool = to_str(self.fs.getxattr(mnt_path, 'ceph.dir.layout.pool'))
        except Error as e:
            raise VolumeException(exception=e)
        try:
            namespace = to_str(self.fs.getxattr(
                mnt_path, 'ceph.dir.layout.pool_namespace'))
        except NoData:
            namespace = None

        # deny_access() pairs MDS and OSD caps by index, keep both lists in
        # sync.
        want_mds_caps = [f'allow rw path={prev_path}',
                         f'allow r path={prev_path}']

        osd_cap_suffix = f'pool={pool}'
        if namespace:
            osd_cap_suffix += f' namespace={namespace}'
        want_osd_caps = [f'allow rw {osd_cap_suffix}',
                         f'allow r {osd_cap_suffix}']

        deny_access(self.mgr, client_entity, want_mds_caps, want_osd_caps)

    def evict(self, volname, auth_id, timeout=30):
        super().evict(volname, auth_id, timeout)
        prev_path = self._get_prev_path()
        if not prev_path:
            return

        client_spec = [f'auth_name={auth_id}',
                       f'client_metadata.root={prev_path}']
        log.info(f'evict clients with {",".join(client_spec)}')

        mds_map = get_mds_map(self.mgr, volname)
        if not mds_map:
            raise VolumeException(ENOENT, f'mdsmap for volume {volname} not '
                                  'found')

        up = {}
        for name, gid in mds_map['up'].items():
            assert name.startswith('mds_')
            up[int(name[4:])] = gid

        threads = []
        for rank,gid in up.items():
            thread = RankEvicter(self.mgr, self.fs, client_spec, volname,
                                 rank, gid, mds_map, timeout)
            thread.start()
            threads.append(thread)

        for t in threads:
            t.join()

        for t in threads:
            if not t.success:
                msg = (f'Failed to evict client with {",".join(client_spec)} '
                       f'from mds {t.rank}/{t.gid}: {t.exception}')
                log.info(msg)
                raise EvictionError(msg)


    # ----- helper methods for snap code -----


    def get_v3_snap_names(self):
        snap_names = []
        for uuid in self.get_incars():
            path = self.gen_snap_base_path(uuid)
            snap_names += self.list_snaps(path)
        return snap_names

    def get_v3_incar_of_snap(self, snap_name):
        for uuid in self.get_incars():
            path = self.gen_snap_base_path(uuid)
            if snap_name in self.list_snaps(path):
                return uuid

    def get_incar_md(self, uuid):
        '''
        Return metadata manager for meta file of the given incar.
        '''
        if not uuid or uuid == self.uuid:
            return self.md

        md = MetadataManager(self.fs, self.gen_meta_path(uuid), 0o640)
        md.refresh()
        return md

    def get_snap_md(self, snap_name):
        '''
        Return metadata manager for meta file of the incar in which the given
        snap was taken. Snap metadata and pending clones of a snap are kept in
        this meta file, since each incar has its own meta file. For a
        non-existent snap, return the one for current incar.
        '''
        # v1/v2 snaps were taken in the incar that was upgraded from v1/v2
        if self.v1.has_snap(snap_name):
            uuid = self.v1.uuid
        elif self.v2.has_snap(snap_name):
            uuid = self.v2.uuid
        else:
            uuid = self.get_v3_incar_of_snap(snap_name)
        return self.get_incar_md(uuid)

    # Listing all snaps to find one can be unncessary and also expensive due to
    # possibility of multiple snaps in multiple incarnations. Therefore, use
    # this method where, instead, listing is stoppped as soon as given snap
    # name is found instead.
    def has_v3_snap(self, snap_name=None):
        if snap_name:
            return (self.get_v3_incar_of_snap(snap_name) is not None)

        for uuid in self.get_incars():
            path = self.gen_snap_base_path(uuid)
            if self.has_snaps(path):
                return True
        else:
            return False

    def is_v3_snap_path(self, path):
        for i in range(3):
            path = dirname(path)
        return (INCAR_BASE_DIR == to_str(basename(path)))


    # ----- methods for snaps -----


    def create_snap(self, snap_name):
        if self.has_snap(snap_name):
            return

        grp_snap_path = safe_join(self.group.path, self.spec.SNAP_BASE_DIR,
                                  snap_name)
        if self.path_exists(grp_snap_path):
            raise VolumeException(EINVAL,
                                  f'subvolumegroup snapshot "{snap_name}" '
                                  'already exists, can not create subvolume '
                                  'snapshot with same name')

        self.mksnap(self.gen_snap_path(snap_name))

    def _rm_base_dir_after_snap_removal(self):
        should_purge = False

        if len(self.get_incars()) == 0:
            self.trash_base_dir()
            should_purge = True

        return should_purge

    def _trash_pre_v3_incar_if_unneeded(self, pre_v3_uuid):
        '''
        After the last pre-v3 snap is gone, trash the incar dir of pre-v3 incar
        if it has been retained and has no v3 snaps either.
        '''
        if (pre_v3_uuid and
            self.path_exists(self.gen_incar_path(pre_v3_uuid)) and
            self.is_incar_retained(pre_v3_uuid) and
            not self.has_snaps(self.gen_snap_base_path(pre_v3_uuid))):
            self.trash_incar_dir(pre_v3_uuid)

    def _rm_incar_dir_after_snap_removal(self, snap_path):
        should_purge = False

        if self.v1.is_snap_path(snap_path):
            if self.v1.has_snap():
                return False
            pre_v3_uuid = self.v1.uuid

            self.md.rm_pre_v3_incar_sec()
            self.md.flush()

            self.v1.mark_empty()
            self._trash_pre_v3_incar_if_unneeded(pre_v3_uuid)
            should_purge = True
        elif self.v2.is_snap_path(snap_path):
            if self.v2.has_snap():
                return False
            pre_v3_uuid = self.v2.uuid

            self.md.rm_pre_v3_incar_sec()
            self.md.flush()

            self.v2.mark_empty()
            self._trash_pre_v3_incar_if_unneeded(pre_v3_uuid)
            should_purge = True
        elif self.is_v3_snap_path(snap_path):
            uuid = to_str(basename(dirname(dirname(snap_path))))
            verify_uuid(uuid)
            if (self.is_incar_retained(uuid) and
                not self.has_snaps(self.gen_snap_base_path(uuid))):
                self.trash_incar_dir(uuid)
                should_purge = True
        else:
            msg = f'snap_path = {snap_path}'
            log.error(msg)
            assert False, msg

        return should_purge

    def _rm_snap(self, snap_name, snap_path, force):
        try:
            md = self.get_snap_md(snap_name)
            md.remove_section(self.get_snap_section_name(snap_name))
            md.flush()
        except MetadataMgrException as e:
            if force:
                log.info('Due to "--force", allowing snapshot removal despite '
                         f'metadata removal failure snap={snap_name} subvol='
                         f'{self.name} group={self.group.name} Exception: {e}')
            else:
                msg = (f'Failed to remove snapshot metadata. snap={snap_name} '
                       f'subvol={self.name} group={self.group.name} '
                       f'Exception: {e}')
                log.error(msg)
                raise VolumeException(EAGAIN, msg)

        # NOTE: don't miss this line to due to big block above
        self.rmsnap(snap_path)

    def check_before_removing_snap(self, snap_name):
        if is_inherited_snap(snap_name):
            raise VolumeException(EINVAL,
                                  f'snapshot name "{snap_name}" is invalid')

        if self.has_pending_clones(snap_name):
            raise VolumeException(EAGAIN,
                                  f'snap "{snap_name}" has pending clones')

        snap_path = self.get_snap_path(snap_name)
        if not snap_path:
            raise VolumeException(ENOENT, f'snap "{snap_name}" does not exist')

        return snap_path

    def rm_snap(self, snap_name, force):
        snap_path = self.check_before_removing_snap(snap_name)

        self._rm_snap(snap_name, snap_path, force)

        should_purge = self._rm_incar_dir_after_snap_removal(snap_path)
        if should_purge:
            self._rm_base_dir_after_snap_removal()

        return should_purge

    def has_snap(self, snap_name=None):
        if self.v1.has_snap(snap_name):
            return True
        elif self.v2.has_snap(snap_name):
            return True
        elif self.has_v3_snap(snap_name):
            return True
        else:
            return False

    def get_snap_names(self):
        all_snap_names = []
        all_snap_names += self.v1.get_snap_names()
        all_snap_names += self.v2.get_snap_names()
        all_snap_names += self.get_v3_snap_names()
        return all_snap_names

    def get_snap_path(self, snap_name):
        '''
        Return path of an existing snapshot. Raise exception if the snapshot
        does not exist.
        '''
        if snap_path := self.v1.get_snap_path(snap_name):
            pass
        elif snap_path := self.v2.get_snap_path(snap_name):
            pass
        elif uuid := self.get_v3_incar_of_snap(snap_name):
            snap_path = self.gen_snap_path(snap_name, uuid)
        else:
            return None

        return snap_path

    def get_snap_data_path(self, snap_name):
        '''
        Return path where the actual data of the snapshot resides. Raise
        exception if the snapshot does not exist.
        '''
        if snap_data_path := self.v1.get_snap_data_path(snap_name):
            pass
        elif snap_data_path := self.v2.get_snap_data_path(snap_name):
            pass
        elif uuid := self.get_v3_incar_of_snap(snap_name):
            snap_data_path = self.gen_snap_data_path(snap_name, uuid)
        else:
            return None

        return snap_data_path

    def get_pending_clones_info(self, snap_name):
        try:
            if not self.has_pending_clones(snap_name):
                return {'has_pending_clones': 'no'}
            else:
                md = self.get_snap_md(snap_name)
                pending_track_id_list = md.filter_keys('clone snaps',
                                                       snap_name)
        except MetadataMgrException as e:
            if e.errno != -ENOENT:
                raise VolumeException(exception=e)
            else:
                pending_track_id_list = []

        try:
            with open_clone_index(self.fs, self.vol_spec) as index:
                index_path = to_str(index.path)
        except IndexException as e:
            log.warning(f'failed to open clone index "{e}" for snapshot '
                        f'"{snap_name}"')
            raise VolumeException(EINVAL, 'failed to open clone index')

        pending_clone_list = []
        orphan_clones_count = 0
        for track_id in pending_track_id_list:
            try:
                track_id_path = safe_join(index_path, track_id)
                snap_data_path = to_str(self.fs.readlink(track_id_path, 4096))
                self.remove_non_existent_pending_clones(track_id_path,
                                                        snap_data_path,
                                                        track_id)
            except Error as e:
                if abs(e.args[0]) == ENOENT:
                    orphan_clones_count += 1
                    continue
                else:
                    raise VolumeException(exception=e)

            # v3 clones are tracked by <base>/roots/<uuid>/mnt, pre-v3 clones
            # by their base path.
            if basename(snap_data_path) == MNT_DIR:
                subvol_base_path = dirname(dirname(dirname(snap_data_path)))
            else:
                subvol_base_path = snap_data_path
            clone_subvol_name = basename(subvol_base_path)
            group_name = basename(dirname(subvol_base_path))

            details = {'name': clone_subvol_name}
            if group_name != self.group.NO_GROUP_NAME:
                details['target_group'] = group_name
            pending_clone_list.append(details)

        pending_clones_info = {}
        if len(pending_clone_list) > 0:
            pending_clones_info['has_pending_clones'] = 'yes'
            pending_clones_info['pending_clones'] = \
                    pending_clone_list # type: ignore
        else:
            pending_clones_info['has_pending_clones'] = 'no'

        if orphan_clones_count > 0:
            pending_clones_info['orphan_clones_count'] = \
                orphan_clones_count # type: ignore

        return pending_clones_info

    def get_snap_info(self, snap_name):
        if is_inherited_snap(snap_name):
            raise VolumeException(EINVAL,
                                  f'snapshot name "{snap_name}" is invalid')
        if not self.has_snap(snap_name):
            raise VolumeException(ENOENT,
                                  f'snapshot "{snap_name}" does not exist')

        snap_path = self.get_snap_data_path(snap_name)
        # XXX: for a v2 snap, read btime from the snap dir (<base>/.snap/
        # <snap>), not from the snap data dir in it. auto-upgrade moves v2
        # UUID dir under roots/<uuid>, which is marked as subvol after the
        # snap was taken, so MDS no longer finds the snap from the UUID dir
        # and returns ENODATA for its btime. same order as in
        # get_snap_data_path(): v1 snaps first.
        btime_path = snap_path
        if not self.v1.get_snap_path(snap_name) and \
           (v2_snap_path := self.v2.get_snap_path(snap_name)):
            btime_path = v2_snap_path

        try:
            created_at = self.fs.getxattr(btime_path, 'ceph.snap.btime')
            created_at = datetime.fromtimestamp(float(created_at))
            created_at = str(created_at)
            data_pool = self.fs.getxattr(snap_path, 'ceph.dir.layout.pool')
            data_pool = to_str(data_pool)

            try:
                bytes_quota = int(to_str(self.fs.getxattr(
                    snap_path, 'ceph.quota.max_bytes')))
            except NoData:
                bytes_quota = 0

            info_dict = {'created_at': created_at, 'data_pool': data_pool,
                         'bytes_quota': bytes_quota if bytes_quota else
                                        'infinite'}
            info_dict.update(self.get_pending_clones_info(snap_name))

            return info_dict
        except Exception as e:
            raise VolumeException(exception=e)

    def has_pending_clones(self, snap_name):
        try:
            return self.get_snap_md(snap_name).section_has_item('clone snaps',
                                                                 snap_name)
        except MetadataMgrException as me:
            if me.errno == -ENOENT:
                return False
            raise

    def set_snapshot_metadata(self, snap_name, key, val):
        try:
            md = self.get_snap_md(snap_name)
            section = self.get_snap_section_name(snap_name)
            md.add_section(section)
            md.update_section(section, key, str(val))
            md.flush()
        except MetadataMgrException as me:
            log.error(f'Failed to set snapshot metadata key={key} value={val} '
                      f'on snap={snap_name} subvolume={self.name} '
                      f'group={self.group.name} reason={me.args[1]}, '
                      f'errno:{-me.args[0]}, {strerror(-me.args[0])}')
            raise VolumeException(-me.args[0], me.args[1])

    def get_snapshot_metadata(self, snap_name, key):
        try:
            md = self.get_snap_md(snap_name)
            val = md.get_option(self.get_snap_section_name(snap_name), key)
        except MetadataMgrException as me:
            if me.errno == -ENOENT:
                raise VolumeException(-ENOENT, f"key '{key}' does not exist.")
            log.error(f'Failed to get snapshot metadata key={key} on '
                      f'snap={snap_name} subvolume={self.name} '
                      f'group={self.group.name} reason={me.args[1]}, '
                      f'errno:{-me.args[0]}, {strerror(-me.args[0])}')
            raise VolumeException(-me.args[0], me.args[1])
        return val

    def list_snapshot_metadata(self, snap_name):
        md = self.get_snap_md(snap_name)
        return md.list_all_options_from_section(
            self.get_snap_section_name(snap_name))

    def remove_snapshot_metadata(self, snap_name, key):
        try:
            md = self.get_snap_md(snap_name)
            ret = md.remove_option(self.get_snap_section_name(snap_name), key)
            if not ret:
                raise VolumeException(-ENOENT, f"key '{key}' does not exist.")
            md.flush()
        except MetadataMgrException as me:
            if me.errno == -ENOENT:
                raise VolumeException(-ENOENT,
                                      'snapshot metadata not does not exist')
            log.error(f'Failed to remove snapshot metadata key={key} on '
                      f'snap={snap_name} subvolume={self.name} '
                      f'group={self.group.name} reason={me.args[1]}, '
                      f'errno:{-me.args[0]}, {strerror(-me.args[0])}')
            raise VolumeException(-me.args[0], me.args[1])


    # ----- methods for subvol removal while retaining snaps -----


    def allowed_ops_by_state(self, vol_state):
        if vol_state == SubvolumeStates.STATE_COMPLETE:
            return {op_type for op_type in SubvolumeOpType}
        elif vol_state == SubvolumeStates.STATE_RETAINED:
            return {
                    SubvolumeOpType.CREATE,
                    SubvolumeOpType.REMOVE,
                    SubvolumeOpType.REMOVE_FORCE,
                    SubvolumeOpType.LIST,
                    SubvolumeOpType.INFO,
                    SubvolumeOpType.SNAP_REMOVE,
                    SubvolumeOpType.SNAP_REMOVE_FORCE,
                    SubvolumeOpType.SNAP_LIST,
                    SubvolumeOpType.SNAP_GETPATH,
                    SubvolumeOpType.SNAP_INFO,
                    SubvolumeOpType.SNAP_PROTECT,
                    SubvolumeOpType.SNAP_UNPROTECT,
                    SubvolumeOpType.CLONE_SOURCE,
                    SubvolumeOpType.CLONE_FAILED
            }
        else:
            return {
                    SubvolumeOpType.REMOVE_FORCE,
                    SubvolumeOpType.LIST,
                    SubvolumeOpType.CLONE_CREATE,
                    SubvolumeOpType.CLONE_STATUS,
                    SubvolumeOpType.CLONE_CANCEL,
                    SubvolumeOpType.CLONE_INTERNAL,
                    SubvolumeOpType.CLONE_SOURCE,
                    SubvolumeOpType.CLONE_FAILED
            }

    def is_incar_retained(self, uuid):
        if self.creating:
            return False

        if self.path_exists(self.gen_retained_path(uuid)):
            return True
        elif self.path_exists(self.gen_mnt_path(uuid)):
            return False
        else:
            # possible only for a corrupted subvol, e.g. when mnt dir was
            # removed behind volumes plugin's back.
            log.warning(f'subvol {self.name}: incar dir {uuid} contains '
                        'neither "mnt" nor ".retained" dir')
            return False

    def update_meta_file_after_retain(self):
        self.md.remove_section(self.md.USER_METADATA_SECTION)

        self.md.update_global_section('path', self.gen_retained_path())
        self.md.update_global_section('state',
                                      SubvolumeStates.STATE_RETAINED.value)

        self.md.flush()

    def retain_mnt_dir_content(self):
        try:
            self._clear_prev_path()
            # meta file is already updated if a previous attempt was
            # interrupted before mnt dir was renamed.
            if self.state != SubvolumeStates.STATE_RETAINED:
                self.update_meta_file_after_retain()
            self.fs.rename(self.gen_mnt_path(), self.gen_retained_path())
        except MetadataMgrException as e:
            log.error(f"failed to write config: {e}")
            raise VolumeException(exception=e)


    # ----- methods for subvol snap clone op -----


    def add_clone_src_to_meta_file(self, volname, subvolume, snap_name):
        self.md.add_section("source")
        self.md.update_section("source", "volume", volname)
        if not subvolume.group.is_default_group():
            self.md.update_section("source", "group", subvolume.group.name)
        self.md.update_section("source", "subvolume", subvolume.name)
        src_incar = (subvolume.get_v3_incar_of_snap(snap_name)
                     if hasattr(subvolume, 'get_v3_incar_of_snap') else None)
        if src_incar:
            self.md.update_section('source', 'incar', src_incar)
        self.md.update_section("source", "snapshot", snap_name)
        self.md.flush()

    def add_clone_failure_to_meta_file(self, errno, errmsg):
        try:
            self.md.add_section(self.md.CLONE_FAILURE_SECTION)
            self.md.update_section(self.md.CLONE_FAILURE_SECTION,
                                   self.md.CLONE_FAILURE_META_KEY_ERRNO, errno)
            self.md.update_section(self.md.CLONE_FAILURE_SECTION,
                                   self.md.CLONE_FAILURE_META_KEY_ERROR_MSG,
                                   errmsg)
            self.md.flush()
        except MetadataMgrException as e:
            raise VolumeException(exception=e)

    def _add_snap_clone(self, track_id, snap_name):
        md = self.get_snap_md(snap_name)
        md.add_section('clone snaps')
        md.update_section('clone snaps', track_id, snap_name)
        md.flush()

    def _remove_snap_clone(self, track_id):
        # track ID is in meta file of the incar in which clone's source snap
        # was taken, look for it in current incar's meta file first.
        uuids = [self.uuid] + [uuid for uuid in self.get_incars()
                               if uuid != self.uuid]
        for uuid in uuids:
            md = self.get_incar_md(uuid)
            if md.get_option('clone snaps', track_id, def_val=None):
                break
        else:
            md = self.md

        md.remove_option('clone snaps', track_id)
        md.flush()

    def create_as_clone(self, pool, src_volname, src_subvol, snap_name):
        try:
            # source snapshot attrs are used to create clone subvolume
            # attributes of subvolume's content though, are synced during the
            # cloning process.
            attrs = src_subvol.get_attrs(
                    src_subvol.snapshot_data_path(snap_name))

            # The source of the clone may have exceeded its quota limit as
            # CephFS quotas are imprecise. Cloning such a source may fail if
            # the quota on the destination is set before starting the clone
            # copy. So always set the quota on destination after cloning is
            # successful.
            attrs["quota"] = None

            # override snapshot pool setting, if one is provided for the clone
            if pool is not None:
                attrs["data_pool"] = pool
                attrs["pool_namespace"] = None

            self._create(attrs, SubvolumeTypes.TYPE_CLONE, write_auth_md=False)
            self.add_clone_src_to_meta_file(src_volname, src_subvol, snap_name)
            self._rm_old_incar_meta_file()
        except (VolumeException, MetadataMgrException, Error) as e:
            self._cleanup_on_creation_failure(e)
        except Exception as e:
            raise VolumeException(exception=e)


    # ----- methods for compatibility with pre-v3 subvolume code -----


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
    def purgeable(self):
        # purge queue checks this after purging an entry of in-subvol ".trash"
        # dir of a v2 subvol, which can still be pending after the subvol has
        # been upgraded. v3 code trashes base dir itself once subvol has no
        # incar left, purge queue mustn't purge it.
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

    def snapshot_info(self, snap_name):
        return self.get_snap_info(snap_name)

    def create_clone(self, pool, src_volname, src_subvol, snap_name):
        self.create_as_clone(pool, src_volname, src_subvol, snap_name)


    # ----- methods for subvol auto-upgrade -----


    def _init_upgrade(self, disc_version):
        if disc_version == 2:
            self._upgrade_v2_subvol()
        elif disc_version == 1:
            self._upgrade_v1_subvol()
        else:
            assert False, \
                f'disc_version = {disc_version}'

    def defer_upgrade_if_cloning(self):
        '''
        Skip and defer auto-upgrade, by raising SubvolAutoUpgradeDeferred,
        while subvol is involved in an ongoing clone. Auto-upgrade moves pre-v3
        UUID dir and the cloner would lose track of paths it is working on,
        making the clone fail.

        Subvol is a clone that hasn't completed yet: its UUID dir is where
        the cloner is copying data to.
        '''
        md = MetadataManager(self.fs, self.get_pre_v3_meta_path(), 0o640)
        md.refresh()

        sv_type = md.get_global_option(MetadataManager.GLOBAL_META_KEY_TYPE)
        state = md.get_global_option(MetadataManager.GLOBAL_META_KEY_STATE)
        if (sv_type == SubvolumeTypes.TYPE_CLONE.value and
            state in (SubvolumeStates.STATE_PENDING.value,
                      SubvolumeStates.STATE_INPROGRESS.value)):
            raise SubvolAutoUpgradeDeferred(
                f'subvol "{to_str(self.name)}": auto-upgrade skipped and '
                'deferred since it is a clone that hasn\'t completed yet '
                f'(state "{state}")')

    def defer_upgrade_if_snap_is_cloned(self):
        '''
        Skip and defer auto-upgrade, by raising SubvolAutoUpgradeDeferred,
        while a snap of v1 subvol is the source of an ongoing clone. v1 snaps
        are located under v1 UUID dir and move along with it, the cloner would
        lose track of the snap it is copying data from. v2 snaps are not moved
        by auto-upgrade.
        '''
        md = MetadataManager(self.fs, self.get_pre_v3_meta_path(), 0o640)
        md.refresh()

        tracked = md.list_all_options_from_section('clone snaps')
        if not tracked:
            return

        try:
            with open_clone_index(self.fs, self.vol_spec) as index:
                index_path = index.path
        except IndexException as e:
            # cloner works off clone index, no clone is ongoing without it.
            log.warning(f'subvol {self.name}: failed to open clone index '
                        f'"{e}", not deferring auto-upgrade')
            return

        for track_id, snap_name in tracked.items():
            try:
                clone_path = to_str(self.fs.readlink(
                    safe_join(index_path, track_id), 4096))
            except ObjectNotFound:
                # stale tracking, clone is not ongoing.
                continue
            if not self.path_exists(clone_path):
                continue

            # v3 clones are tracked by <base>/roots/<uuid>/mnt, pre-v3 clones
            # by their base path.
            if basename(clone_path) == MNT_DIR:
                clone_base_path = dirname(dirname(dirname(clone_path)))
            else:
                clone_base_path = clone_path
            clone_name = basename(clone_base_path)
            group_name = basename(dirname(clone_base_path))

            raise SubvolAutoUpgradeDeferred(
                f'subvol "{to_str(self.name)}": auto-upgrade skipped and '
                f'deferred since its snapshot "{snap_name}" is the source of '
                f'ongoing clone "{group_name}/{clone_name}"')

    def set_prev_path(self, prev_subvol_mnt_path):
        xattr = 'ceph.dir.subvolume.prevpath'

        prev_path = to_str(prev_subvol_mnt_path)
        # caps will have '/' prefixing path, so ensure prev_path also has it.
        if prev_path[0] != '/':
            prev_path = '/' + prev_path

        # XXX: needs to be done as **early** as possible to keep the possibility
        # of client IO interruption minimum, keeping subvol upgrade seamless.
        #
        # XXX: applying prevpath vxattr on v1/v2 UUID path as it would be
        # renamed to mnt path. setting it after renaming v1/v2 UUID path to mnt
        # path create a minute period between them during which MDS will reject
        # client requests, causing client IO interruption.
        try:
            self.fs.setxattr(prev_subvol_mnt_path, xattr, to_bytes(prev_path),
                             0)
        except InvalidValue:
            # TODO: better to cache "mds is not upgraded yet somewhere" than
            # requesting MDS to apply prevpath xattr everytime.
            raise SubvolAutoUpgradeDeferred(
                f'subvol "{to_str(self.name)}": auto-upgrade skipped and '
                f'deferred since MDS did not recognize "{xattr}" xattr, '
                'perhaps cluster is under upgrade and MGR has been upgraded '
                'but MDS hasn\'t been')

    def get_pre_v3_meta_path(self):
        '''
        Return path of meta file that has pre-v3 content. It is ".meta.<uuid>"
        if previous attempt of auto-upgrade has renamed it already, otherwise
        ".meta".
        '''
        if self.path_exists(self.meta_path):
            return self.meta_path
        return self.meta_symlink_path

    def add_pre_v3_incar_sec(self, pre_v3_ver, pre_v3_uuid_path):
        '''
        Add pre-v3 incar section to meta file, unless previous attempt of
        auto-upgrade has added it already.
        '''
        md = MetadataManager(self.fs, self.get_pre_v3_meta_path(), 0o640)
        md.refresh()
        if md.config.has_section(md.PRE_V3_INCAR_SEC):
            return

        md.add_pre_v3_incar_sec(pre_v3_ver, self.uuid, pre_v3_uuid_path)
        md.flush()

    def copy_pre_v3_incar_sec_in_meta(self, old_uuid):
        '''
        Copy pre-v3 incar section from meta file of previous incar to meta
        file of current incar, if there's one.
        '''
        old_md = MetadataManager(self.fs, self.gen_meta_path(old_uuid), 0o640)
        old_md.refresh()

        sec = old_md.PRE_V3_INCAR_SEC
        if not old_md.config.has_section(sec):
            return

        self.md.add_pre_v3_incar_sec(
            old_md.get_option(sec, old_md.PRE_V3_VERSION_KEY),
            old_md.get_option(sec, old_md.PRE_V3_UUID_KEY),
            old_md.get_option(sec, old_md.PRE_V3_PATH_KEY))
        self.md.flush()

    def link_pre_v3_meta_file(self):
        '''
        Rename pre-v3 meta file to v3 meta file and create ".meta" symlink to
        it, unless previous attempt of auto-upgrade has done it already.
        '''
        if not self.path_exists(self.meta_path):
            self.fs.rename(self.meta_symlink_path, self.meta_path)
        if not self.path_exists(self.meta_symlink_path, follow_symlink=False):
            self.fs.symlink(self.meta_file_name, self.meta_symlink_path[1:])
        for path in (self.meta_path, self.meta_symlink_path):
            self.fs.chown(path, 0, 0)
            self.fs.chmod(path, 0o644)


    # ----- methods for subvol auto-upgrade from v2 -----


    def _add_v2_incar_to_meta_file(self, v2_uuid_path):
        '''
        Add v2 incar to meta file, if v2 subvol has snaps.

        XXX: this is done before upgrading layout so that this info is not
        lost in case auto-upgrade is interrupted.
        '''
        log.info(f'subvol {self.name}: adding v2 incar to meta file as part of '
                 'v2 to v3 auto-upgrade...')

        try:
            v2_snap_base_path = safe_join(self.base_path,
                                          self.spec.SNAP_BASE_DIR)
            if self.has_snaps(v2_snap_base_path):
                self.add_pre_v3_incar_sec('v2', v2_uuid_path)
        except (MetadataMgrException, VolumeException, Error) as e:
            raise V2UpgradeError(e)

        log.info(f'subvol {self.name}: adding v2 incar to meta file as part of '
                 'v2 to v3 auto-upgrade was successful')

    def _update_v2_meta_file(self):
        '''
        Update subvolume meta file from v2 to v3.

        XXX: this must be the last step of auto-upgrade. until this is done,
        subvol is discovered as v2 subvol and auto-upgrade is attempted again.
        '''
        log.info(f'subvol {self.name}: updating meta file as part of v2 to v3'
                 'auto-upgrade...')

        try:
            self.md.refresh()

            self.md.update_global_section('version', self.VERSION)
            # incar of a retained v2 subvol is retained after upgrade
            if self.path_exists(self.gen_mnt_path()):
                self.md.update_global_section('path', self.gen_mnt_path())
            else:
                self.md.update_global_section('path', self.gen_retained_path())

            self.md.flush()
        except MetadataMgrException as e:
            raise V2UpgradeError(e)

        log.info(f'subvol {self.name}: meta file update as part of v2 to v3 '
                 'upgrade was successful')

    def _give_incar_snaprealm(self):
        '''
        Give incar dir a snaprealm of its own, before v2 UUID dir is moved
        under it, by creating and removing a snapshot on it.

        XXX: the rename then crosses snaprealms, so MDS records the snaps of
        base dir (v2 snaps and older) as past parent snaps of the moved dir.
        Otherwise, MDSs without the fix for it lose these snaps for the
        moved dir's content once incar dir is marked as subvol, which
        creates a snaprealm that has only the snaps newer than incar dir:
        its entries disappear from v2 snaps and its data isn't cloned for
        them anymore. Safe to redo on resume: mksnap() ignores an existing
        snap and the snaprealm stays after the snap is removed.
        '''
        snap_path = safe_join(self.gen_snap_base_path(), '_upgrade_realm')
        try:
            mksnap(self.fs, snap_path)
            rmsnap(self.fs, snap_path)
        except VolumeException as e:
            # e.g. snapshots are disabled; v2 snaps are safe anyway with an
            # MDS that has the fix.
            log.warning(f'subvol {self.name}: could not give incar dir a '
                        f'snaprealm before moving v2 UUID dir under it: {e}')

    def _upgrade_v2_layout(self, v2_uuid_path):
        '''
        Upgrade subvolume layout from v2 to v3.
        '''
        log.info(f'subvol {self.name}: upgrading layout from v2 to v3...')

        try:
            # v2 UUID dir is absent if previous attempt of auto-upgrade has
            # renamed it already.
            if self.path_exists(v2_uuid_path):
                self.fs.mkdirs(self.gen_incar_path(), 0o755)
                # unmark base dir already, MDS doesn't allow a snapshot of
                # incar dir while it is inside a subvol.
                self.fs.setxattr(self.base_path, 'ceph.dir.subvolume', b'0',
                                 0)
                self._give_incar_snaprealm()
                self.fs.rename(v2_uuid_path, self.gen_mnt_path())

            # retained v2 subvol has no UUID dir, v3 needs an incar that is
            # retained to represent it.
            if not self.path_exists(self.gen_mnt_path()):
                self.fs.mkdirs(self.gen_retained_path(), 0o755)

            # v2 subvol is marked as subvol at its base dir whereas v3 subvol
            # is marked at incar dir. unmark base dir first since MDS doesn't
            # allow marking a dir as subvol inside another subvol.
            self.fs.setxattr(self.base_path, 'ceph.dir.subvolume', b'0', 0)
            self.mark_subvolume()

            self.link_pre_v3_meta_file()
        except Exception as e:
            raise V2UpgradeError(e)

        log.info(f'subvol {self.name}: layout upgrade from v2 to v3 was '
                 'successful')

    def _upgrade_v2_subvol(self):
        '''
        Upgrade v2 subvolume to v3 subvolume.
        '''
        log.info(f'subvol {self.name}: initiating v2 to v3 auto-upgrade')

        # XXX: every step of auto-upgrade is skipped if it has been done
        # already, so that auto-upgrade that was interrupted earlier (due to
        # MGR crash, MGR failover or an exception) can be resumed. v1/v2
        # helpers can't be used here since they can't deal with partially
        # upgraded layout.
        v2_uuid_path = safe_join(self.base_path, self.uuid)
        # prevpath was set by previous attempt of auto-upgrade if v2 UUID dir
        # is absent, it moves along with the dir. and auto-upgrade can be
        # deferred only if it hasn't begun yet.
        if self.path_exists(v2_uuid_path):
            self.defer_upgrade_if_cloning()
            self.set_prev_path(v2_uuid_path)

        self._reset_basic_paths()

        self._add_v2_incar_to_meta_file(v2_uuid_path)
        self._upgrade_v2_layout(v2_uuid_path)
        self._reset_md_attrs()
        self._update_v2_meta_file()

        self._reset_md_attrs()
        self._reset_v2_helper()
        self._reset_v1_helper()
        self.clean_stale_snapshot_metadata()

        log.info(f'subvol {self.name}: auto-upgrade from v2 to v3 was '
                 'successful')


    # ----- methods for subvol auto-upgrade from v1 -----


    def _add_v1_incar_to_meta_file(self, v1_uuid_path):
        '''
        Add v1 incar to meta file, if v1 subvol has snaps.

        XXX: this is done before upgrading layout so that this info is not
        lost in case auto-upgrade is interrupted.
        '''
        log.info(f'subvol {self.name}: adding v1 incar to meta file as part of '
                 'v1 to v3 auto-upgrade...')

        try:
            # v1 snaps are located inside v1 UUID dir, which is renamed to mnt
            # dir during auto-upgrade.
            if self.path_exists(v1_uuid_path):
                v1_data_path = v1_uuid_path
            else:
                v1_data_path = self.gen_mnt_path()
            v1_snap_base_path = safe_join(v1_data_path, self.spec.SNAP_BASE_DIR)
            if self.has_snaps(v1_snap_base_path):
                self.add_pre_v3_incar_sec('v1', v1_uuid_path)
        except (MetadataMgrException, VolumeException, Error) as e:
            raise V1UpgradeError(e)

        log.info(f'subvol {self.name}: adding v1 incar to meta file as part of '
                 'v1 to v3 auto-upgrade was successful')

    def _update_v1_meta_file(self):
        '''
        Update subvolume meta file from v1 to v3.

        XXX: this must be the last step of auto-upgrade. until this is done,
        subvol is discovered as v1 subvol and auto-upgrade is attempted again.
        '''
        log.info(f'subvol {self.name}: updating meta file as part of v1 to v3'
                 'auto-upgrade...')

        try:
            self.md.refresh()

            self.md.update_global_section('version', self.VERSION)
            self.md.update_global_section('path', self.gen_mnt_path())

            self.md.flush()
        except MetadataMgrException as e:
            raise V1UpgradeError(e)

        log.info(f'subvol {self.name}: meta file update as part of v1 to v3 '
                 'upgrade was successful')

    def _upgrade_v1_layout(self, v1_uuid_path):
        '''
        Upgrade subvolume layout from v1 to v3.
        '''
        log.info(f'subvol {self.name}: upgrading layout from v1 to v3...')

        try:
            # v1 UUID dir is absent if previous attempt of auto-upgrade has
            # renamed it already.
            if self.path_exists(v1_uuid_path):
                self.fs.mkdirs(self.gen_incar_path(), 0o755)
                self.fs.rename(v1_uuid_path, self.gen_mnt_path())

            self.mark_subvolume()
            self.fs.setxattr(self.gen_mnt_path(), 'ceph.dir.subvolume', b'0', 0)

            self.link_pre_v3_meta_file()
        except Exception as e:
            raise V1UpgradeError(e)

        log.info(f'subvol {self.name}: layout upgrade from v1 to v3 was '
                 'successful')

    def _upgrade_v1_subvol(self):
        '''
        Upgrade v1 subvolume to v3 subvolume.
        '''
        log.info(f'subvol {self.name}: initiating v1 to v3 auto-upgrade')

        # XXX: every step of auto-upgrade is skipped if it has been done
        # already, so that auto-upgrade that was interrupted earlier (due to
        # MGR crash, MGR failover or an exception) can be resumed. v1/v2
        # helpers can't be used here since they can't deal with partially
        # upgraded layout.
        v1_uuid_path = safe_join(self.base_path, self.uuid)
        v1_uuid_path_exists = self.path_exists(v1_uuid_path)
        # prevpath was set by previous attempt of auto-upgrade if v1 UUID dir
        # is absent, it moves along with the dir. and auto-upgrade can be
        # deferred only if it hasn't begun yet.
        if v1_uuid_path_exists:
            self.defer_upgrade_if_cloning()
            self.defer_upgrade_if_snap_is_cloned()
            self.set_prev_path(v1_uuid_path)

        self._reset_basic_paths()

        if not (v1_uuid_path_exists or self.path_exists(self.gen_mnt_path())):
            raise V1UpgradeError(errmsg=f'subvol {self.name}: neither v1 '
                                 f'UUID dir {to_str(v1_uuid_path)} nor mnt '
                                 f'dir {to_str(self.gen_mnt_path())} exists')

        self._add_v1_incar_to_meta_file(v1_uuid_path)
        self._upgrade_v1_layout(v1_uuid_path)
        self._reset_md_attrs()
        self._update_v1_meta_file()

        self._reset_md_attrs()
        self._reset_v2_helper()
        self._reset_v1_helper()
        self.clean_stale_snapshot_metadata()

        log.info(f'subvol {self.name}: auto-upgrade from v1 to v3 was '
                 'successful')
