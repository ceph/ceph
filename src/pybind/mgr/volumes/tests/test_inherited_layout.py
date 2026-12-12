import errno

import pytest

from tests import mock  # noqa: F401 -- sets up ceph module mocks

from volumes.fs import fs_util
from volumes.fs.exception import MetadataMgrException, VolumeException
from volumes.fs.operations import group
from volumes.fs.operations.versions.subvolume_v1 import SubvolumeV1


class CephfsError(OSError):
    pass


class CephfsNoData(CephfsError):
    def __init__(self, msg):
        super().__init__(errno.ENODATA, msg)


@pytest.fixture(autouse=True)
def cephfs_errors():
    # the mocked cephfs module has no exception classes; give every module
    # under test real ones so `except cephfs.NoData` works.
    with mock.patch.multiple(fs_util.cephfs, Error=CephfsError,
                             NoData=CephfsNoData, create=True):
        yield


class FakeFS:
    """
    Minimal libcephfs stand-in: getxattr() serves `xattrs` and raises
    NoData for anything else, like a directory without that vxattr.
    """
    def __init__(self, xattrs):
        self.xattrs = xattrs

    def getxattr(self, path, name):
        if isinstance(path, bytes):
            path = path.decode('utf-8')
        try:
            return self.xattrs[(path, name)].encode('utf-8')
        except KeyError:
            raise CephfsNoData(f'{name} not set on {path}')

    def statx(self, path, mask, flags):
        return {'btime': 0, 'size': 0, 'uid': 1000, 'gid': 1000,
                'mode': 0o40700, 'atime': 0, 'mtime': 0, 'ctime': 0}


ROOT_LAYOUT = {
    ('/', 'ceph.dir.layout.pool'): 'cephfs.a.data',
    ('/', 'ceph.dir.layout.pool_namespace'): '',
}


def test_ancestor_xattr_bytes_path_stops_at_root():
    fs = FakeFS({})
    with pytest.raises(VolumeException) as e:
        fs_util.get_ancestor_xattr(fs, b'/volumes/_nogroup',
                                   'ceph.dir.layout.pool')
    assert e.value.errno == -errno.ENODATA


def make_subvolume(fs, path):
    meta = {'path': path, 'type': 'subvolume', 'state': 'complete'}

    def get_global_option(key):
        return meta[key]

    def get_option(section, key):
        raise MetadataMgrException(-errno.ENOENT, 'no source')

    subvol = SubvolumeV1.__new__(SubvolumeV1)
    subvol.fs = fs
    subvol.metadata_mgr = mock.MagicMock()
    subvol.metadata_mgr.get_global_option.side_effect = get_global_option
    subvol.metadata_mgr.get_option.side_effect = get_option
    return subvol


def test_subvolume_info_uses_own_layout():
    path = '/volumes/_nogroup/sv1/uuid'
    fs = FakeFS({
        **ROOT_LAYOUT,
        (path, 'ceph.dir.layout.pool'): 'cephfs.a.data2',
        (path, 'ceph.dir.layout.pool_namespace'): 'fsvolumens_sv1',
    })
    info = make_subvolume(fs, path).info()
    assert info['data_pool'] == 'cephfs.a.data2'
    assert info['pool_namespace'] == 'fsvolumens_sv1'


def test_subvolume_info_falls_back_to_inherited_layout():
    # a subvolume copied by cephfs-mirror carries no ceph.dir.layout.*
    path = '/volumes/_nogroup/sv1/uuid'
    fs = FakeFS({
        **ROOT_LAYOUT,
        ('/volumes', 'ceph.dir.layout.pool'): 'cephfs.b.data',
        ('/volumes', 'ceph.dir.layout.pool_namespace'): 'ns',
    })
    info = make_subvolume(fs, path).info()
    assert info['data_pool'] == 'cephfs.b.data'
    assert info['pool_namespace'] == 'ns'
    assert info['bytes_quota'] == 'infinite'


def make_group(fs, name):
    vol_spec = mock.MagicMock()
    vol_spec.base_dir = '/volumes'
    grp = group.Group.__new__(group.Group)
    grp.fs = fs
    grp.vol_spec = vol_spec
    grp.groupname = name
    return grp


def test_group_info_falls_back_to_inherited_layout():
    fs = FakeFS(dict(ROOT_LAYOUT))
    info = make_group(fs, 'g1').info()
    assert info['data_pool'] == 'cephfs.a.data'
    assert info['pool_namespace'] == ''


def test_group_info_uses_own_layout():
    fs = FakeFS({
        **ROOT_LAYOUT,
        ('/volumes/g1', 'ceph.dir.layout.pool'): 'cephfs.a.data2',
    })
    assert make_group(fs, 'g1').info()['data_pool'] == 'cephfs.a.data2'
