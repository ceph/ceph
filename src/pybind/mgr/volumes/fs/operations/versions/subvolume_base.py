import os
import stat

import errno
import logging
import hashlib
from typing import Dict, Union

import cephfs

from ..charmap_util import charmap_get, charmap_set, charmap_rm
from ..pin_util import pin
from .subvolume_attrs import SubvolumeTypes
from .metadata_manager import MetadataManager
from ..trash import create_trashcan, open_trashcan
from ...utils import verify_uuid, to_str, to_utf8b
from ...fs_util import get_ancestor_xattr, path_exists, listdir, listsnaps
from ...exception import (MetadataMgrException, VolumeException,
                          InvalidUuidError)
from .auth_metadata import AuthMetadataManager
from .subvolume_attrs import SubvolumeStates

from ceph.fs.earmarking import CephFSVolumeEarmarking, EarmarkException
from ceph.fs.enctag import CephFSVolumeEncryptionTag, EncryptionTagException

log = logging.getLogger(__name__)


class SubvolumeBase(object):
    LEGACY_CONF_DIR = "_legacy"

    @staticmethod
    def validate_subvolume_name(subvolname):
        """
        Reject names that would resolve to the group directory or outside it:
        empty names, '.', '..', and names containing '/'. Bytes names are decoded
        as UTF-8; returns the name as str.
        """
        try:
            name = (subvolname.decode('utf-8')
                    if isinstance(subvolname, bytes) else subvolname)
        except UnicodeDecodeError:
            raise VolumeException(-errno.EINVAL,
                                  f"invalid subvolume name {subvolname!r}")
        if not name or name in ('.', '..') or '/' in name:
            raise VolumeException(-errno.EINVAL,
                                  f"invalid subvolume name {name!r}")
        return name

    def __init__(self, mgr, fs, spec, group, name, legacy=False):
        self.mgr = mgr
        self.fs = fs
        self.auth_mdata_mgr = AuthMetadataManager(fs)
        self.cmode = None
        self.user_id = None
        self.group_id = None
        self.spec = spec
        self.group = group
        self.name = to_utf8b(self.validate_subvolume_name(name))
        self.legacy_mode = legacy
        self.load_config()

    def _validate_path_within_group(self, path):
        """
        Ensure 'path' is a strict descendant of this subvolume's group
        directory. Used as a last line of defense before marking a
        directory as a subvolume (ceph.dir.subvolume xattr).
        """
        group_path = os.path.normpath(self.group.path)
        path = os.path.normpath(path)
        try:
            contained = os.path.commonpath([group_path, path]) == group_path
        except ValueError:
            contained = False
        if not contained or path == group_path:
            raise VolumeException(
                -errno.EINVAL,
                f"invalid subvolume path resolution for '{self.subvolname}'")

    @property
    def md(self):
        return self.metadata_mgr

    @property
    def subvolname(self):
        return self.name

    @property
    def vol_spec(self):
        return self.spec

    @property
    def uid(self):
        return self.user_id

    @uid.setter
    def uid(self, val):
        self.user_id = val

    @property
    def gid(self):
        return self.group_id

    @gid.setter
    def gid(self, val):
        self.group_id = val

    @property
    def mode(self):
        return self.cmode

    @mode.setter
    def mode(self, val):
        self.cmode = val

    @property
    def base_path(self):
        return os.path.join(self.group.path, bytes(self.subvolname))

    @property
    def config_path(self):
        return os.path.join(self.base_path, b".meta")

    @property
    def legacy_dir(self):
        return (os.path.join(self.vol_spec.base_dir.encode('utf-8'),
                SubvolumeBase.LEGACY_CONF_DIR.encode('utf-8')))

    @property
    def legacy_config_path(self):
        try:
            m = hashlib.md5(self.base_path)
        except ValueError:
            try:
                m = hashlib.md5(self.base_path, usedforsecurity=False) # type: ignore
            except TypeError:
                raise VolumeException(-errno.EINVAL,
                                      "require python's hashlib library to support usedforsecurity flag in FIPS enabled systems")

        meta_config = "{0}.meta".format(m.hexdigest())
        return os.path.join(self.legacy_dir, meta_config.encode('utf-8'))

    @property
    def namespace(self):
        return f'{self.vol_spec.fs_namespace}_{self.group.groupname}_{self.subvolname}'

    @property
    def group_name(self):
        return self.group.group_name

    @property
    def subvol_name(self):
        return self.subvolname

    @property
    def legacy_mode(self):
        return self.legacy

    @legacy_mode.setter
    def legacy_mode(self, mode):
        self.legacy = mode

    @property
    def path(self):
        """ Path to subvolume data directory """
        raise NotImplementedError

    @property
    def features(self):
        """
        List of features supported by the subvolume,
        containing items from SubvolumeFeatures
        """
        raise NotImplementedError

    @property
    def state(self):
        """ Subvolume state, one of SubvolumeStates """
        return SubvolumeStates.from_value(self.metadata_mgr.get_global_option(MetadataManager.GLOBAL_META_KEY_STATE))

    @property
    def subvol_type(self):
        return (SubvolumeTypes.from_value(self.metadata_mgr.get_global_option
                (MetadataManager.GLOBAL_META_KEY_TYPE)))

    @property
    def purgeable(self):
        """ Boolean declaring if subvolume can be purged """
        raise NotImplementedError

    def clean_stale_snapshot_metadata(self):
        """ Clean up stale snapshot metadata """
        raise NotImplementedError

    def load_config(self):
        try:
            self.fs.stat(self.legacy_config_path)
            self.legacy_mode = True
        except cephfs.Error:
            pass

        log.debug("loading config "
                  "'{0}' [mode: {1}]".format(self.subvolname, "legacy"
                                             if self.legacy_mode else "new"))
        if self.legacy_mode:
            self.metadata_mgr = MetadataManager(self.fs,
                                                self.legacy_config_path,
                                                0o640)
        else:
            self.metadata_mgr = MetadataManager(self.fs,
                                                self.config_path, 0o640)

    def get_attrs(self, pathname):
        # get subvolume attributes
        attrs: Dict[str, Union[int, str, None]] = {}
        stx = self.fs.statx(pathname,
                            cephfs.CEPH_STATX_UID | cephfs.CEPH_STATX_GID
                            | cephfs.CEPH_STATX_MODE,
                            cephfs.AT_SYMLINK_NOFOLLOW)

        attrs["uid"] = int(stx["uid"])
        attrs["gid"] = int(stx["gid"])
        attrs["mode"] = int(int(stx["mode"]) & ~stat.S_IFMT(stx["mode"]))

        try:
            attrs["data_pool"] = self.fs.getxattr(pathname,
                                                  'ceph.dir.layout.pool'
                                                  ).decode('utf-8')
        except cephfs.NoData:
            attrs["data_pool"] = None

        try:
            attrs["pool_namespace"] = self.fs.getxattr(pathname,
                                                       'ceph.dir.layout'
                                                       '.pool_namespace'
                                                       ).decode('utf-8')
        except cephfs.NoData:
            attrs["pool_namespace"] = None

        try:
            attrs["quota"] = int(self.fs.getxattr(pathname,
                                                  'ceph.quota.max_bytes'
                                                  ).decode('utf-8'))
        except cephfs.NoData:
            attrs["quota"] = None

        try:
            fs_earmark = CephFSVolumeEarmarking(self.fs, pathname)
            attrs["earmark"] = fs_earmark.get_earmark()
        except cephfs.NoData:
            attrs["earmark"] = ''
        except EarmarkException:
            attrs["earmark"] = ''

        try:
            attrs["normalization"] = self.fs.getxattr(pathname,
                                                      'ceph.dir.normalization'
                                                      ).decode('utf-8')
        except cephfs.NoData:
            attrs["normalization"] = None

        try:
            casesensitive = self.fs.getxattr(pathname, 'ceph.dir.casesensitive').decode('utf-8')
            attrs["casesensitive"] = casesensitive == "1"
        except cephfs.NoData:
            attrs["casesensitive"] = True

        try:
            fs_enctag = CephFSVolumeEncryptionTag(self.fs, pathname)
            attrs["enctag"] = fs_enctag.get_tag()
        except cephfs.NoData:
            attrs["enctag"] = ''
        except EncryptionTagException:
            attrs["enctag"] = ''

        try:
            attrs["fscrypt_auth"] = self.fs.getxattr(pathname,
                                                       'ceph.fscrypt.auth')
        except cephfs.NoData:
            attrs["fscrypt_auth"] = None

        try:
            attrs["fscrypt_file"] = self.fs.getxattr(pathname,
                                                       'ceph.fscrypt.file')
        except cephfs.NoData:
            attrs["fscrypt_file"] = None

        return attrs

    def set_attrs(self, path, attrs):
        # set subvolume attributes
        # set size
        quota = attrs.get("quota")
        if quota is not None:
            try:
                self.fs.setxattr(path, 'ceph.quota.max_bytes',
                                 str(quota).encode('utf-8'), 0)
            except cephfs.InvalidValue:
                raise VolumeException(-errno.EINVAL,
                                      "invalid size specified: '{0}'".format(quota))
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        # set pool layout
        data_pool = attrs.get("data_pool")
        if data_pool is not None:
            try:
                self.fs.setxattr(path, 'ceph.dir.layout.pool',
                                 data_pool.encode('utf-8'), 0)
            except cephfs.InvalidValue:
                raise VolumeException(-errno.EINVAL,
                                      "invalid pool layout '{0}'"
                                      "--need a valid data pool"
                                      .format(data_pool))
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        # isolate namespace
        xattr_key = xattr_val = None
        pool_namespace = attrs.get("pool_namespace")
        # to_utf8b() below turns a bool into b'True'/b'False', which would
        # silently be set as pool namespace.
        assert not isinstance(pool_namespace, bool), \
            f'pool_namespace = {pool_namespace}'
        if pool_namespace is not None:
            # enforce security isolation, use separate namespace
            # for this subvolume
            xattr_key = 'ceph.dir.layout.pool_namespace'
            xattr_val = pool_namespace
        elif not data_pool:
            # If subvolume's namespace layout is not set,
            # then the subvolume's pool
            # layout remains unset and will undesirably change with ancestor's
            # pool layout changes.
            xattr_key = 'ceph.dir.layout.pool'
            xattr_val = None
            try:
                self.fs.getxattr(path, 'ceph.dir.layout.pool').decode('utf-8')
            except cephfs.NoData:
                xattr_val = get_ancestor_xattr(self.fs, os.path.split(path)[0],
                                               "ceph.dir.layout.pool")
        if xattr_key and xattr_val:
            try:
                xattr_val = to_utf8b(xattr_val)
                self.fs.setxattr(path, xattr_key, xattr_val.encode('utf-8'), 0)
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        # set uid/gid
        uid = attrs.get("uid")
        if uid is None:
            uid = self.group.uid
        else:
            try:
                if uid < 0:
                    raise ValueError
            except ValueError:
                raise VolumeException(-errno.EINVAL, "invalid UID")

        gid = attrs.get("gid")
        if gid is None:
            gid = self.group.gid
        else:
            try:
                if gid < 0:
                    raise ValueError
            except ValueError:
                raise VolumeException(-errno.EINVAL, "invalid GID")

        if uid is not None and gid is not None:
            self.fs.chown(path, uid, gid)

        # set mode
        mode = attrs.get("mode", None)
        if mode is not None:
            self.fs.lchmod(path, mode)

        # set earmark
        earmark = attrs.get("earmark")
        if earmark is not None:
            fs_earmark = CephFSVolumeEarmarking(self.fs, path)
            fs_earmark.set_earmark(earmark)

        normalization = attrs.get("normalization")
        if normalization is not None:
            try:
                self.fs.setxattr(path, "ceph.dir.normalization", normalization.encode('utf-8'), 0)
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        casesensitive = attrs.get("casesensitive")
        if casesensitive is False:
            try:
                self.fs.setxattr(path, "ceph.dir.casesensitive", "0".encode('utf-8'), 0)
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        # set encryption tag string identifier
        enctag = attrs.get("enctag", None)
        if enctag is not None:
            fs_enctag = CephFSVolumeEncryptionTag(self.fs, path)
            try:
                fs_enctag.set_tag(enctag)
            except EncryptionTagException:
                raise VolumeException(-errno.EINVAL,
                                      "invalid enctag specified: length '{0} > {1}'".format(len(enctag), fs_enctag.ENCTAG_MAX))


        fscrypt_auth = attrs.get("fscrypt_auth")
        if fscrypt_auth is not None:
            try:
                self.fs.setxattr(path, 'ceph.fscrypt.auth',
                                 fscrypt_auth, 0)
            except cephfs.InvalidValue:
                raise VolumeException(-errno.EINVAL,
                                      "invalid fscrypt_auth specified: '{0}'".format(fscrypt_auth))

        fscrypt_file = attrs.get("fscrypt_file")
        if fscrypt_file is not None:
            try:
                self.fs.setxattr(path, 'ceph.fscrypt.file',
                                 fscrypt_file, 0)
            except cephfs.InvalidValue:
                raise VolumeException(-errno.EINVAL,
                                      "invalid fscrypt_file specified: '{0}'".format(fscrypt_file))

    def convert_to_bytes(self, subvol_size):
        import re
        unit_map = {"B": 1,
                    "K": pow(1024, 1),
                    "M": pow(1024, 2),
                    "G": pow(1024, 3),
                    "T": pow(1024, 4),
                    "P": pow(1024, 5),
                    "E": pow(1024, 6)}
        pattern = r'^(\d+\.\d+|\d+)([KMGTPE]i?B?|B)$'
        match = re.match(pattern, subvol_size)
        if match:
            value = match.group(1)
            unit = match.group(2)
            if unit[0] == "B" and "." in value:
                raise VolumeException(-errno.EINVAL,
                                      f"Invalid byte value: {value}")
            multiplier = unit_map.get(unit[0])
            if multiplier is None:
                raise VolumeException(-errno.EINVAL,
                                      f"Invalid subvolume unit: {unit}")
            else:
                return float(value) * multiplier
        else:
            return None

    def _resize(self, path, newsize, noshrink):
        num = self.convert_to_bytes(newsize)
        if num is not None:
            newsize = num

        try:
            newsize = int(newsize)
            if newsize <= 0:
                raise VolumeException(-errno.EINVAL,
                                      "Invalid subvolume size")
        except ValueError:
            newsize = newsize.lower()
            if not (newsize == "inf" or newsize == "infinite"):
                raise (VolumeException(-errno.EINVAL,
                                       "invalid size option '{0}'"
                                       .format(newsize)))
            newsize = 0
            noshrink = False

        try:
            maxbytes = int(self.fs.getxattr(path,
                                            'ceph.quota.max_bytes'
                                            ).decode('utf-8'))
        except cephfs.NoData:
            maxbytes = 0
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        subvolstat = self.fs.stat(path)
        if 0 < newsize < subvolstat.st_size:
            if noshrink:
                raise VolumeException(-errno.EINVAL,
                                      "Can't resize the subvolume. "
                                      "The new size '{0}' would be "
                                      "lesser than the current "
                                      "used size '{1}'"
                                      .format(newsize,
                                              subvolstat.st_size))

        if not newsize == maxbytes:
            try:
                self.fs.setxattr(path, 'ceph.quota.max_bytes',
                                 str(newsize).encode('utf-8'), 0)
            except cephfs.Error as e:
                raise (VolumeException(-e.args[0],
                                       "Cannot set new size"
                                       "for the subvolume. '{0}'"
                                       .format(e.args[1])))
        return newsize, subvolstat.st_size

    def pin(self, pin_type, pin_setting):
        return pin(self.fs, self.base_path, pin_type, pin_setting)

    def charmap_set(self, setting, value):
        return charmap_set(self.fs, self.path, setting, value)

    def charmap_rm(self):
        return charmap_rm(self.fs, self.path)

    def charmap_get(self, setting):
        return charmap_get(self.fs, self.path, setting)

    def init_config(self, version, subvolume_type,
                    subvolume_path, subvolume_state):
        self.metadata_mgr.init(version, subvolume_type.value,
                               subvolume_path, subvolume_state.value)
        self.metadata_mgr.flush()

    def is_it_retained_v2(self, version, subvol_mnt_path, state):
        return (version == 2 and subvol_mnt_path == '' and
                state == SubvolumeStates.STATE_RETAINED.value)

    def discover_subvol_uuid(self, disc_version):
        '''
        Only for v1, v2 and v3 subvols; not for legacy or pre-legacy subvol.
        '''
        basename = os.path.basename
        dirname = os.path.dirname

        subvol_mnt_path = self.md.get_global_option('path')

        if disc_version == 3:
            disc_uuid = basename(dirname(subvol_mnt_path))
        elif disc_version in (2, 1):
            if self.is_it_retained_v2(disc_version, subvol_mnt_path,
                                   self.md.get_global_option('state')):
                return self._find_v2_uuid_in_snaps()

            disc_uuid = basename(subvol_mnt_path)
        else:
            assert False, f'disc_version = {disc_version}'

        verify_uuid(disc_uuid)
        return disc_uuid

    def _find_v2_uuid_in_snaps(self):
        '''
        A retained v2 subvol has no UUID dir anymore, the UUID survives only
        inside its snaps (".snap/<snap>/<uuid>").
        '''
        snap_base_path = os.path.join(bytes(self.base_path),
                                      self.spec.SNAP_BASE_DIR.encode('utf-8'))
        for snap in sorted(listsnaps(self.fs, self.spec, snap_base_path)):
            snap_path = os.path.join(snap_base_path, snap)
            for entry in listdir(self.fs, snap_path):
                try:
                    verify_uuid(entry)
                except InvalidUuidError:
                    continue
                return to_str(entry)

        msg = (f'subvolume "{self.name}" is a retained v2 subvolume but UUID '
               'could not be found in any of its snapshots')
        log.error(msg)
        raise VolumeException(-errno.EINVAL, msg)

    def is_pre_legacy_subvol(self):
        assert not self.legacy_mode
        '''
        # if it's already legacy mode already, it must imply that this subvolume
        # is being rediscovered once again. hence, abort.
        if self.legacy_mode:
            # subvolume with retained snapshots has empty path, don't mistake
            # it for fabricated metadata.
            msg = 'fabricated .meta'
            log.error(msg)
            raise MetadataMgrException(-errno.ENOENT, msg)
        '''
        assert not path_exists(self.fs, self.legacy_config_path)
        return True

    def is_legacy_subvol(self):
        log.info(f'{self.name}: assuming legacy subvolume discovery')
        self.legacy_mode = True
        self.load_config()
        self.md.refresh()
        assert to_str(self.base_path) == self.md.get_global_option('path')
        return True

    def _is_subvol_layout_sane(self, disc_version, subvol_mnt_path):
        '''
        Only for v1, v2 and v3 subvols; not for legacy or pre-legacy subvol.
        '''
        dirname = os.path.dirname

        if disc_version == 3:
            disc_base_path = dirname(dirname(dirname(subvol_mnt_path)))
        elif disc_version in (2, 1):
            disc_base_path = dirname(subvol_mnt_path)
        else:
            assert False, f'disc_version = {disc_version}'

        if (not self.legacy_mode and
            to_str(self.base_path) != disc_base_path):
            log.debug(f'layout of subvol {self.name} did not match any known '
                      f'version.subvol_mnt_path = {subvol_mnt_path} '
                      f'self.base_path = {self.base_path},'
                      f'disc_base_path = {disc_base_path}')
            return False
        else:
            return True

    def _discover_as_legacy(self):
        '''
        ".meta" in subvol base dir is unparseable or it describes some other
        subvol, so it wasn't created by volumes plugin for this subvol. treat
        this subvol as a legacy subvol, whose meta file is located in legacy
        meta dir instead.
        '''
        if path_exists(self.fs, self.legacy_config_path):
            assert self.is_legacy_subvol()
            return 'legacy'
        assert self.is_pre_legacy_subvol()
        return 'pre-legacy'

    def discover_version(self):
        '''
        Figure out the subvolume version and uuid and returns both.

        :returns: int/str/bool value depending on subvol.
                    False -> subvol does not exist,
                    3 -> v3 subvol,
                    2 -> v2 subvol,
                    1 -> v1 subvol,
                    legacy -> v1 subvol with legacy meta file, and,
                    pre-legacy -> v1 subvol without legacy meta file
        '''
        log.debug(f'{self.name}: discovering subvolume version')

        if not path_exists(self.fs, self.base_path):
            return False

        if not self.legacy_mode:
            if not path_exists(self.fs, self.md.config_path):
                if path_exists(self.fs, self.legacy_config_path):
                    assert self.is_legacy_subvol()
                    return 'legacy'
                assert self.is_pre_legacy_subvol()
                return 'pre-legacy'

        basename = os.path.basename
        dirname = os.path.dirname
        try:
            self.md.refresh()
            subvol_mnt_path = self.md.get_global_option('path')
            subvol_version = int(self.md.get_global_option('version'))
        except MetadataMgrException as e:
            if e.errno not in (-errno.ENOENT, -errno.EINVAL):
                raise
            log.info(f'{self.name}: unparseable meta file '
                     f'"{self.md.config_path}" in subvol base dir, assuming '
                     f'legacy subvol. exception = {e}')
            return self._discover_as_legacy()

        try:
            if basename(subvol_mnt_path) in ('mnt', '.retained'):
                if (subvol_version == 3 and
                    self._is_subvol_layout_sane(subvol_version,
                                                subvol_mnt_path)):
                    return subvol_version
            elif dirname(subvol_mnt_path) == to_str(self.base_path):
                if (subvol_version in (2, 1) and
                    self._is_subvol_layout_sane(subvol_version,
                                                subvol_mnt_path)):
                    return subvol_version
            elif subvol_mnt_path == '':
                if self.is_it_retained_v2(subvol_version, subvol_mnt_path,
                                          self.md.get_global_option('state')):
                    return subvol_version

            log.info(f'{self.name}: meta file "{self.md.config_path}" in subvol '
                     'base dir does not describe this subvol, assuming legacy '
                     f'subvol. subvol version = {subvol_version} subvol base '
                     f'path = {self.base_path} subvol mnt path = '
                     f'{subvol_mnt_path}')
            return self._discover_as_legacy()
        except cephfs.Error as e:
            raise VolumeException(-e.args[0],
                                  f'error accessing subvolume "{self.name}"')

    def _trash_dir(self, path):
        create_trashcan(self.fs, self.vol_spec)
        with open_trashcan(self.fs, self.vol_spec) as trashcan:
            trashcan.dump(path, unique=True)
            log.info("subvolume path '{0}' moved to trashcan".format(path))

    def _link_dir(self, path, bname):
        create_trashcan(self.fs, self.vol_spec)
        with open_trashcan(self.fs, self.vol_spec) as trashcan:
            trashcan.link(path, bname)
            log.info("subvolume path '{0}' "
                     "linked in trashcan bname {1}".format(path, bname))

    def trash_base_dir(self):
        if self.legacy_mode:
            self.fs.unlink(self.legacy_config_path)
        self._trash_dir(self.base_path)

    def create_base_dir(self, mode):
        try:
            self.fs.mkdirs(self.base_path, mode)
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    def _get_clone_source(self):
        try:
            clone_source = {
                'volume'   : self.metadata_mgr.get_option("source", "volume"),
                'subvolume': self.metadata_mgr.get_option("source", "subvolume"),
                'snapshot' : self.metadata_mgr.get_option("source", "snapshot"),
            }

            try:
                clone_source["group"] = self.metadata_mgr.get_option("source", "group")
            except MetadataMgrException as me:
                if me.errno == -errno.ENOENT:
                    pass
                else:
                    raise
        except MetadataMgrException as e:
                if e.errno == -errno.ENOENT:
                    clone_source = {}
                else:
                    raise VolumeException(-errno.EINVAL,
                                          "error fetching subvolume metadata")
        return clone_source

    def get_clone_source(self):
        src = self._get_clone_source()
        return (src['volume'], src.get('group', None), src['subvolume'],
                src['snapshot'])

    def info(self):
        subvolpath = (self.metadata_mgr.get_global_option(
                      MetadataManager.GLOBAL_META_KEY_PATH))
        etype = self.subvol_type
        st = self.fs.statx(subvolpath, cephfs.CEPH_STATX_BTIME
                           | cephfs.CEPH_STATX_SIZE
                           | cephfs.CEPH_STATX_UID | cephfs.CEPH_STATX_GID
                           | cephfs.CEPH_STATX_MODE | cephfs.CEPH_STATX_ATIME
                           | cephfs.CEPH_STATX_MTIME
                           | cephfs.CEPH_STATX_CTIME,
                           cephfs.AT_SYMLINK_NOFOLLOW)
        usedbytes = st["size"]
        try:
            nsize = int(self.fs.getxattr(subvolpath,
                                         'ceph.quota.max_bytes'
                                         ).decode('utf-8'))
        except cephfs.NoData:
            nsize = 0

        try:
            data_pool = self.fs.getxattr(subvolpath,
                                         'ceph.dir.layout.pool'
                                         ).decode('utf-8')
            pool_namespace = self.fs.getxattr(subvolpath,
                                              'ceph.dir.layout.pool_namespace'
                                              ).decode('utf-8')
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        try:
            fs_earmark = CephFSVolumeEarmarking(self.fs, subvolpath)
            earmark = fs_earmark.get_earmark()
        except cephfs.NoData:
            earmark = ''
        except EarmarkException:
            earmark = ''

        try:
            normalization = self.fs.getxattr(subvolpath,
                                             'ceph.dir.normalization'
                                             ).decode('utf-8')
        except cephfs.NoData:
            normalization = "none"

        try:
            casesensitive = self.fs.getxattr(subvolpath,
                                                'ceph.dir.casesensitive'
                                                ).decode('utf-8')
            casesensitive = casesensitive == "1"
        except cephfs.NoData:
            casesensitive = True

        try:
            fs_enctag = CephFSVolumeEncryptionTag(self.fs, subvolpath)
            enctag = fs_enctag.get_tag()
        except cephfs.NoData:
            enctag = ''
        except EncryptionTagException:
            enctag = ''

        subvol_info = {
                'path': subvolpath,
                'type': etype.value,
                'uid': int(st["uid"]),
                'gid': int(st["gid"]),
                'atime': str(st["atime"]),
                'mtime': str(st["mtime"]),
                'ctime': str(st["ctime"]),
                'mode': int(st["mode"]),
                'data_pool': data_pool,
                'created_at': str(st["btime"]),
                'bytes_quota': "infinite" if nsize == 0 else nsize,
                'bytes_used': int(usedbytes),
                'bytes_pcent': "undefined"
                if nsize == 0
                else '{0:.2f}'.format((float(usedbytes) / nsize) * 100.0),
                'pool_namespace': pool_namespace,
                'features': self.features,
                'state': self.state.value,
                'earmark': earmark,
                'normalization': normalization,
                'casesensitive': casesensitive,
                'enctag': enctag,
        }

        subvol_src_info = self._get_clone_source()
        if subvol_src_info:
            if subvol_src_info.get('group', None) == None:
                # group name won't be saved in .meta file in case it's
                # default group
                subvol_src_info['group'] = '_nogroup'
            subvol_info['source'] = subvol_src_info
        else:
            # it could be that the clone was created in previous release of Ceph
            # where its source info used to be deleted after cloning finishes.
            # print "N/A" for such cases.
            if self.subvol_type == SubvolumeTypes.TYPE_CLONE:
                subvol_info['source'] = 'N/A'
            else:
                # only clones can have a source subvol, therefore don't even
                # print "N/A" for source info if subvolume is not a clone.
                pass

        return subvol_info

    def set_user_metadata(self, keyname, value):
        try:
            self.metadata_mgr.add_section(MetadataManager.USER_METADATA_SECTION)
            self.metadata_mgr.update_section(MetadataManager.USER_METADATA_SECTION, keyname, str(value))
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            log.error(f"Failed to set user metadata key={keyname} value={value} on subvolume={self.subvol_name} "
                      f"group={self.group_name} reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            raise VolumeException(-me.args[0], me.args[1])

    def get_user_metadata(self, keyname):
        try:
            value = self.metadata_mgr.get_option(MetadataManager.USER_METADATA_SECTION, keyname)
        except MetadataMgrException as me:
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "key '{0}' does not exist.".format(keyname))
            raise VolumeException(-me.args[0], me.args[1])
        return value

    def list_user_metadata(self):
        return self.metadata_mgr.list_all_options_from_section(MetadataManager.USER_METADATA_SECTION)

    def remove_user_metadata(self, keyname):
        try:
            ret = self.metadata_mgr.remove_option(MetadataManager.USER_METADATA_SECTION, keyname)
            if not ret:
                raise VolumeException(-errno.ENOENT, "key '{0}' does not exist.".format(keyname))
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "subvolume metadata does not exist")
            log.error(f"Failed to remove user metadata key={keyname} on subvolume={self.subvol_name} "
                      f"group={self.group_name} reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            raise VolumeException(-me.args[0], me.args[1])

    def get_snap_section_name(self, snapname):
        return "SNAP_METADATA" + "_" + to_str(snapname)

    def set_snapshot_metadata(self, snapname, keyname, value):
        try:
            section = self.get_snap_section_name(snapname)
            self.metadata_mgr.add_section(section)
            self.metadata_mgr.update_section(section, keyname, str(value))
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            log.error(f"Failed to set snapshot metadata key={keyname} value={value} on snap={snapname} "
                      f"subvolume={self.subvol_name} group={self.group_name} "
                      f"reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            raise VolumeException(-me.args[0], me.args[1])

    def get_snapshot_metadata(self, snapname, keyname):
        try:
            value = self.metadata_mgr.get_option(self.get_snap_section_name(snapname), keyname)
        except MetadataMgrException as me:
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "key '{0}' does not exist.".format(keyname))
            log.error(f"Failed to get snapshot metadata key={keyname} on snap={snapname} "
                      f"subvolume={self.subvol_name} group={self.group_name} "
                      f"reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            raise VolumeException(-me.args[0], me.args[1])
        return value

    def list_snapshot_metadata(self, snapname):
        return self.metadata_mgr.list_all_options_from_section(self.get_snap_section_name(snapname))

    def remove_snapshot_metadata(self, snapname, keyname):
        try:
            ret = self.metadata_mgr.remove_option(self.get_snap_section_name(snapname), keyname)
            if not ret:
                raise VolumeException(-errno.ENOENT, "key '{0}' does not exist.".format(keyname))
            self.metadata_mgr.flush()
        except MetadataMgrException as me:
            if me.errno == -errno.ENOENT:
                raise VolumeException(-errno.ENOENT, "snapshot metadata not does not exist")
            log.error(f"Failed to remove snapshot metadata key={keyname} on snap={snapname} "
                      f"subvolume={self.subvol_name} group={self.group_name} "
                      f"reason={me.args[1]}, errno:{-me.args[0]}, {os.strerror(-me.args[0])}")
            raise VolumeException(-me.args[0], me.args[1])

    def snapshot_visibility_set(self, value):
        if value not in ("true", "false"):
            raise VolumeException(-errno.EINVAL, "snapshot visibility value invalid")

        subvol_root_path = os.path.dirname(self.path)
        subvol_v2_path = self.path
        snaps_visibility_vxattr = "ceph.dir.subvolume.snaps.visible"
        subvolume_size = 0
        try:
            self.fs.setxattr(subvol_root_path, snaps_visibility_vxattr,
                             str(value).encode('utf-8'), 0)
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

        # in case of a sized subvolume, a new srnode will be assigned to the
        # volumes/<group-name>/<subvolume-name>/<uuid>/ path when applying
        # ceph.quota.max_bytes which would assign it with the default value
        # of is_snapdir_visible flag and right now the child snaprealm
        # changes are not being compiled and sent to the client by MDS, so until
        # that gets addressed, as a quick fix apply the vxattr on subvol root
        # and the uuid path. Once the child snaprealm fix is in place, apply
        # the vxattr only to subvolume root.
        try:
            subvolume_size = self.fs.getxattr(
                subvol_v2_path, "ceph.quota.max_bytes").decode('utf-8')
        except cephfs.NoData:
            # should be non-sized subvol v2 path
            pass
        if int(subvolume_size) > 0:
            try:
                self.fs.setxattr(subvol_v2_path, snaps_visibility_vxattr,
                                 str(value).encode('utf-8'), 0)
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

            try:
                 subvol_v2_path_snapshot_visibility = self.fs.getxattr(subvol_v2_path,
                                        snaps_visibility_vxattr).decode('utf-8')
                 if bool(subvol_v2_path_snapshot_visibility) != bool(value):
                     raise VolumeException(-errno.EINVAL, "could not set "
                                           f"{snaps_visibility_vxattr} to {value} "
                                           f"on subvolume v2 path {subvol_v2_path}")
            except cephfs.Error as e:
                raise VolumeException(-e.args[0], e.args[1])

        try:
            return self.fs.getxattr(subvol_root_path,
                                    snaps_visibility_vxattr).decode('utf-8')
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])

    def snapshot_visibility_get(self):
        subvol_parent_path = os.path.dirname(self.path)
        try:
            return self.fs.getxattr(subvol_parent_path,
                                    "ceph.dir.subvolume.snaps.visible").decode('utf-8')
        except cephfs.Error as e:
            raise VolumeException(-e.args[0], e.args[1])
