"""
Subvolume template used to recreate a subvolume layout on another cluster.

The blob records the layout version, UUID, snap root, and the vxattrs
``subvolume info`` needs. It does not record earmark, normalization,
case sensitivity, encryption tag, or fscrypt attributes.
"""

import base64
import errno
import json
import os
import stat
import uuid

import cephfs

from ..exception import MetadataMgrException, VolumeException
from .versions import loaded_subvolumes
from .versions.metadata_manager import MetadataManager
from .versions.subvolume_attrs import SubvolumeStates, SubvolumeTypes
from .versions.subvolume_base import SubvolumeBase

SPEC_FIELDS = (
    'version',
    'uuid',
    'group',
    'subvol',
    'path',
    'snap_root',
    'type',
    'state',
    'uid',
    'gid',
    'mode',
    'quota_bytes',
    'snaps_visible',
    'data_pool',
    'pool_namespace',
)

SUPPORTED_VERSIONS = (1, 2)
SNAP_VISIBILITY_XATTR = 'ceph.dir.subvolume.snaps.visible'
QUOTA_XATTR = 'ceph.quota.max_bytes'
POOL_XATTR = 'ceph.dir.layout.pool'
NAMESPACE_XATTR = 'ceph.dir.layout.pool_namespace'


def _decode_path(path):
    if isinstance(path, bytes):
        return os.fsdecode(path)
    return path


def _invalid(field, value):
    raise VolumeException(
        -errno.EINVAL, f"invalid template field '{field}': {value!r}")


def _require_str(spec, field):
    value = spec.get(field)
    if not isinstance(value, str) or not value:
        _invalid(field, value)
    return value


def _require_int(spec, field):
    value = spec.get(field)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        _invalid(field, value)
    return value


def _validate_spec(spec):
    """Return a spec containing only the known fields, or raise EINVAL."""
    if not isinstance(spec, dict):
        raise VolumeException(-errno.EINVAL, "invalid subvolume template")

    version = spec.get('version')
    if isinstance(version, bool) or version not in SUPPORTED_VERSIONS:
        _invalid('version', version)

    uuid_str = _require_str(spec, 'uuid')
    try:
        uuid.UUID(uuid_str)
    except ValueError:
        _invalid('uuid', uuid_str)

    group = _require_str(spec, 'group')
    subvol = _require_str(spec, 'subvol')
    path = os.path.normpath(_require_str(spec, 'path'))
    snap_root = os.path.normpath(_require_str(spec, 'snap_root'))
    if not path.startswith('/'):
        _invalid('path', path)
    if not snap_root.startswith('/'):
        _invalid('snap_root', snap_root)

    subvol_type = _require_str(spec, 'type')
    if subvol_type not in (SubvolumeTypes.TYPE_NORMAL.value,
                           SubvolumeTypes.TYPE_CLONE.value):
        _invalid('type', subvol_type)
    state = spec.get('state')
    if state != SubvolumeStates.STATE_COMPLETE.value:
        _invalid('state', state)

    name_dir, uuid_component = os.path.split(path)
    group_dir, subvol_component = os.path.split(name_dir)
    _, group_component = os.path.split(group_dir)
    if uuid_component != uuid_str or subvol_component != subvol or group_component != group:
        _invalid('path', path)
    if version == 1 and snap_root != path:
        _invalid('snap_root', snap_root)
    if version == 2 and snap_root != name_dir:
        _invalid('snap_root', snap_root)

    # None means the subvolume is not namespace isolated. An empty string
    # is not the same value: it is a present but unusable namespace.
    pool_namespace = spec.get('pool_namespace')
    if pool_namespace is not None and (
            not isinstance(pool_namespace, str) or pool_namespace == ''):
        _invalid('pool_namespace', pool_namespace)

    snaps_visible = spec.get('snaps_visible')
    if not isinstance(snaps_visible, bool):
        _invalid('snaps_visible', snaps_visible)

    checked = {
        'version': version,
        'uuid': uuid_str,
        'group': group,
        'subvol': subvol,
        'path': path,
        'snap_root': snap_root,
        'type': subvol_type,
        'state': SubvolumeStates.STATE_COMPLETE.value,
        'uid': _require_int(spec, 'uid'),
        'gid': _require_int(spec, 'gid'),
        'mode': _require_int(spec, 'mode'),
        'quota_bytes': _require_int(spec, 'quota_bytes'),
        'snaps_visible': snaps_visible,
        'data_pool': _require_str(spec, 'data_pool'),
        'pool_namespace': pool_namespace,
    }
    if checked['mode'] > 0o7777:
        _invalid('mode', checked['mode'])
    return checked


def _getxattr(fs, path, name):
    try:
        return fs.getxattr(path, name).decode('utf-8')
    except cephfs.NoData:
        return None
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])


def _snaps_visible(fs, name_dir):
    raw = _getxattr(fs, name_dir, SNAP_VISIBILITY_XATTR)
    if raw is None:
        return True
    if raw == 'true':
        return True
    if raw == 'false':
        return False
    raise VolumeException(-errno.EINVAL,
                          f"invalid snapshot visibility '{raw}'")


def build_subvolume_spec(subvolume):
    """Build the template dict for an open subvolume.

    The subvolume must be in state ``complete``. ``quota_bytes`` is 0 when
    no quota is set. ``snaps_visible`` is true when the visibility vxattr
    is absent. ``pool_namespace`` is null when the subvolume is not
    namespace isolated.
    """
    try:
        state = subvolume.state
    except MetadataMgrException as e:
        raise VolumeException(e.errno, e.error_str)
    if state != SubvolumeStates.STATE_COMPLETE:
        raise VolumeException(
            -errno.EINVAL,
            f"subvolume '{subvolume.subvol_name}' is not complete "
            f"(state '{state.value}')")

    data_path = os.path.normpath(_decode_path(subvolume.path))
    try:
        st = subvolume.fs.statx(data_path, cephfs.CEPH_STATX_UID |
                                cephfs.CEPH_STATX_GID | cephfs.CEPH_STATX_MODE,
                                cephfs.AT_SYMLINK_NOFOLLOW)
    except cephfs.Error as e:
        raise VolumeException(-e.args[0], e.args[1])

    quota_raw = _getxattr(subvolume.fs, data_path, QUOTA_XATTR)
    try:
        quota_bytes = 0 if quota_raw is None else int(quota_raw)
    except ValueError:
        raise VolumeException(-errno.EINVAL,
                              f"invalid quota '{quota_raw}' on '{data_path}'")

    data_pool = _getxattr(subvolume.fs, data_path, POOL_XATTR)
    if not data_pool:
        raise VolumeException(
            -errno.EINVAL,
            f"subvolume '{subvolume.subvol_name}' has no data pool layout")
    pool_namespace = _getxattr(subvolume.fs, data_path, NAMESPACE_XATTR) or None

    try:
        subvol_type = subvolume.subvol_type.value
    except MetadataMgrException as e:
        raise VolumeException(e.errno, e.error_str)

    spec = {
        'version': subvolume.version(),
        'uuid': os.path.basename(data_path),
        'group': subvolume.group_name,
        'subvol': subvolume.subvol_name,
        'path': data_path,
        'snap_root': os.path.normpath(_decode_path(subvolume.snap_root)),
        'type': subvol_type,
        'state': state.value,
        'uid': int(st['uid']),
        'gid': int(st['gid']),
        'mode': stat.S_IMODE(int(st['mode'])),
        'quota_bytes': quota_bytes,
        'snaps_visible': _snaps_visible(subvolume.fs, os.path.dirname(data_path)),
        'data_pool': data_pool,
        'pool_namespace': pool_namespace,
    }
    return _validate_spec(spec)


def encode_subvolume_spec(spec):
    """Return the base64 JSON token for a template dict."""
    checked = _validate_spec(spec)
    payload = json.dumps(checked, sort_keys=True, separators=(',', ':')).encode('utf-8')
    return base64.b64encode(payload).decode('ascii')


def decode_subvolume_spec(token):
    """Parse a base64 JSON template token.

    Raises VolumeException (-EINVAL) when the token is not a valid template.
    """
    try:
        raw = token.encode('ascii') if isinstance(token, str) else token
        payload = base64.b64decode(raw, validate=True)
        spec = json.loads(payload.decode('utf-8'))
    except (ValueError, TypeError, json.JSONDecodeError, UnicodeError):
        raise VolumeException(-errno.EINVAL, "invalid subvolume template")
    return _validate_spec(spec)


def export_subvolume_spec(subvolume):
    """Return the base64 template token for an open, complete subvolume."""
    return encode_subvolume_spec(build_subvolume_spec(subvolume))


def _existing_subvolume(mgr, fs, vol_spec, group, subvolname):
    """Return the subvolume at this name, or None when the name is absent.

    Does not upgrade the on-disk version. A v1 subvolume must stay v1 when
    a template is applied to it.
    """
    base = SubvolumeBase(mgr, fs, vol_spec, group, subvolname)
    try:
        base.discover()
    except VolumeException as ve:
        if ve.errno == -errno.ENOENT:
            return None
        raise
    except MetadataMgrException as me:
        raise VolumeException(me.errno, me.error_str)
    if base.legacy_mode:
        raise VolumeException(
            -errno.EINVAL,
            f"subvolume '{subvolname}' has a legacy layout")
    version = int(base.metadata_mgr.get_global_option(
        MetadataManager.GLOBAL_META_KEY_VERSION))
    cls = loaded_subvolumes.get_subvolume_class(version)
    subvolume = cls(mgr, fs, vol_spec, group, subvolname)
    subvolume.metadata_mgr.refresh()
    return subvolume


def create_subvolume_from_template(mgr, fs, vol_spec, group, subvolname, spec,
                                   pool_layout=None):
    """Create or refresh a subvolume from a template on an open filesystem.

    ``fs`` is an already-open libcephfs handle and ``group`` is the group
    object under which ``subvolname`` is created. ``spec`` is a template dict
    from ``decode_subvolume_spec``. ``pool_layout`` selects the data pool;
    when it is omitted the pool is inherited from the filesystem. The
    template's own ``data_pool`` is not applied.

    A complete subvolume with the same UUID has its attributes refreshed.
    A complete subvolume with a different UUID fails with EEXIST. A v2
    subvolume in state ``snapshot-retained`` gains the template UUID as a
    new incarnation.
    """
    spec = _validate_spec(spec)
    subvolname = SubvolumeBase.validate_subvolume_name(subvolname)
    if group.group_name != spec['group'] or subvolname != spec['subvol']:
        raise VolumeException(
            -errno.EINVAL,
            f"subvolume '{group.group_name}/{subvolname}' does not match "
            f"template '{spec['group']}/{spec['subvol']}'")
    if pool_layout == '':
        pool_layout = None

    existing = _existing_subvolume(mgr, fs, vol_spec, group, subvolname)
    if existing is None:
        cls = loaded_subvolumes.get_subvolume_class(spec['version'])
        subvolume = cls(mgr, fs, vol_spec, group, subvolname)
        subvolume.create_from_template(spec, pool_layout)
        return

    if existing.version() != spec['version']:
        raise VolumeException(
            -errno.EINVAL,
            f"subvolume '{subvolname}' is v{existing.version()}, "
            f"template is v{spec['version']}")
    if existing.state == SubvolumeStates.STATE_RETAINED:
        if existing.version() != 2:
            raise VolumeException(
                -errno.EINVAL,
                f"subvolume '{subvolname}' is v{existing.version()} "
                "and cannot gain an incarnation")
        existing.create_from_template(spec, pool_layout)
        return
    if existing.state != SubvolumeStates.STATE_COMPLETE:
        raise VolumeException(
            -errno.EINVAL,
            f"subvolume '{subvolname}' is not complete "
            f"(state '{existing.state.value}')")

    existing_uuid = os.path.basename(os.fsdecode(existing.path))
    if existing_uuid != spec['uuid']:
        raise VolumeException(
            -errno.EEXIST,
            f"subvolume '{subvolname}' already exists with uuid "
            f"'{existing_uuid}', template uuid is '{spec['uuid']}'")
    existing.apply_template_attrs(spec, pool_layout)
