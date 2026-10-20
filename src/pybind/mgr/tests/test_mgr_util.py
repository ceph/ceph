import datetime
import errno
from unittest.mock import MagicMock, PropertyMock, patch
import mgr_util

import pytest


@pytest.mark.parametrize(
    "delta, out",
    [
        (datetime.timedelta(minutes=90), '90m'),
        (datetime.timedelta(minutes=190), '3h'),
        (datetime.timedelta(days=3), '3d'),
        (datetime.timedelta(hours=3), '3h'),
        (datetime.timedelta(days=365 * 3.1), '3y'),
        (datetime.timedelta(minutes=90), '90m'),
    ]
)
def test_pretty_timedelta(delta: datetime.timedelta, out: str):
    assert mgr_util.to_pretty_timedelta(delta) == out


class TestCephFsEarmarkResolver:

    @pytest.fixture
    def mock_mgr(self):
        return MagicMock()

    @pytest.fixture
    def mock_cephfs_client(self):
        return MagicMock()

    @pytest.fixture
    def resolver(self, mock_mgr, mock_cephfs_client):
        return mgr_util.CephFSEarmarkResolver(mgr=mock_mgr, client=mock_cephfs_client)

    @patch('mgr_util.open_filesystem')
    def test_get_earmark(self, mock_open_filesystem, resolver):
        path = "/volumes/group1/subvol1"

        mock_fs_handle = MagicMock()
        mock_open_filesystem.return_value.__enter__.return_value = mock_fs_handle
        mock_open_filesystem.return_value.__exit__.return_value = False

        mock_earmarking = MagicMock()
        mock_earmarking.get_earmark.return_value = "smb.test"
        with patch('mgr_util.CephFSVolumeEarmarking', return_value=mock_earmarking):
            result = resolver.get_earmark(path, "test_volume")

        assert result == "smb.test"

    @patch('mgr_util.open_filesystem')
    def test_set_earmark(self, mock_open_filesystem, resolver):
        path = "/volumes/group1/subvol1"

        mock_fs_handle = MagicMock()
        mock_open_filesystem.return_value.__enter__.return_value = mock_fs_handle
        mock_open_filesystem.return_value.__exit__.return_value = False

        mock_earmarking = MagicMock()
        mock_open_filesystem.return_value.__enter__.return_value = mock_fs_handle
        with patch('mgr_util.CephFSVolumeEarmarking', return_value=mock_earmarking):
            resolver.set_earmark(path, "test_volume", "smb.test2")

        mock_earmarking.set_earmark.assert_called_once_with("smb.test2")

    @patch('mgr_util.CephFSVolumeEarmarking.parse_earmark')
    def test_check_earmark(self, mock_parse_earmark, resolver):
        # Test that an earmark with the 'smb' top-level scope is correctly identified
        mock_parse_earmark.return_value = MagicMock(top=mgr_util.EarmarkTopScope.SMB)
        result = resolver.check_earmark("smb.cluster.cluster1", mgr_util.EarmarkTopScope.SMB)
        assert result is True

        # Test with a different top-level scope, should return False
        mock_parse_earmark.return_value = MagicMock(top=mgr_util.EarmarkTopScope.SMB)
        result = resolver.check_earmark("smb.cluster.cluster1", mgr_util.EarmarkTopScope.NFS)
        assert result is False

        # Test with an invalid earmark (parse_earmark returns None), should return False
        mock_parse_earmark.return_value = None
        result = resolver.check_earmark("invalid.test", mgr_util.EarmarkTopScope.SMB)
        assert result is False

        # Test with an exception raised by parse_earmark, should return False
        mock_parse_earmark.side_effect = mgr_util.EarmarkParseError
        result = resolver.check_earmark("error.test", mgr_util.EarmarkTopScope.SMB)
        assert result is False


_SHA256_OK = "a" * 64
_SHA256_BAD_HEX = "g" * 64
_SHA256_SHORT = "a" * 63
_SHA512_OK = "b" * 128
_SHA512_SHORT = "b" * 127
_BLAKE3_OK = "c" * 64


@pytest.mark.parametrize(
    "digest, expected",
    [
        (f"sha256:{_SHA256_OK}", True),
        (f"sha512:{_SHA512_OK}", True),
        (f"blake3:{_BLAKE3_OK}", True),
        (f"sha256:{_SHA256_BAD_HEX}", False),
        (f"sha256:{_SHA256_SHORT}", False),
        (f"sha512:{_SHA512_SHORT}", False),
        ("notadigest", False),
        ("", False),
        ("nocolon", False),
        # Unknown algorithm: generic descriptor grammar only (no length check).
        ("foo:bar", True),
        ("acme:encoded-value_1", True),
    ],
)
def test_is_valid_digest(digest: str, expected: bool):
    assert mgr_util.is_valid_digest(digest) is expected


@pytest.mark.parametrize(
    "ref, expected",
    [
        # Typical registry + path + tag
        ("quay.io/ceph/ceph", True),
        ("quay.io/ceph/ceph:v18.2.0", True),
        ("registry.example.com:5000/foo/bar:latest", True),
        ("docker.io/library/nginx:1.25", True),
        ("gcr.io/google-containers/pause:3.1", True),
        ("mcr.microsoft.com/devcontainers/base:debian", True),
        (f"quay.io/foo/bar@sha256:{_SHA256_OK}", True),
        (f"localhost:5000/myapp/service@sha512:{_SHA512_OK}", True),
        (f"127.0.0.1:5000/img/name@blake3:{_BLAKE3_OK}", True),
        # Shorthand names (no registry)
        ("ceph/ceph", True),
        ("library/nginx:1", True),
        ("alpine", True),
        ("postgres:16-alpine", True),
        # Tag charset (OCI distribution-spec tag)
        ("quay.io/x/img:v1.2.3-rc.1", True),
        ("registry.io/a/b/c/d/e:1", True),
        # Reject common CLI/flag confusions
        ("--force", False),
        ("-f", False),
        ("--image", False),
        ("", False),
        # Path traversal–looking strings can still match the permissive REGISTRY/NAME
        # heuristic (e.g. ".."/"escape"). Use characters NAME/TAG reject instead:
        ("quay.io/ceph/ceph:bad tag", False),
        ("!not/valid", False),
        # Malformed or wrong-length digest
        (f"quay.io/foo@sha256:{_SHA256_BAD_HEX}", False),
        (f"docker.io/lib/img@sha256:{_SHA256_SHORT}", False),
    ],
)
def test_is_valid_container_image_ref(ref: str, expected: bool):
    assert mgr_util.is_valid_container_image_ref(ref) is expected


class TestCephfsConnection:

    @pytest.fixture
    def conn(self):
        mgr = MagicMock()
        mgr.get.return_value = {'filesystems': [{'id': 1, 'mdsmap': {'fs_name': 'a'}}]}
        return mgr_util.CephfsConnectionPool.Connection(mgr, 'a')

    @patch('mgr_util.cephfs.LibCephFS')
    def test_connect_registers_before_mount(self, libcephfs, conn):
        fs = libcephfs.return_value
        fs.get_addrs.return_value = '10.0.0.1:0/1'
        order = []
        fs.mount.side_effect = lambda **kw: order.append('mount')
        conn.mgr._ceph_register_client.side_effect = lambda *a: order.append(('register',) + a)
        conn.connect()
        assert order == [('register', None, '10.0.0.1:0/1', False), 'mount']

    @patch('mgr_util.cephfs.LibCephFS')
    def test_connect_cleans_up_failed_registration(self, libcephfs, conn):
        fs = libcephfs.return_value
        fs.get_addrs.return_value = '10.0.0.1:0/1'
        conn.mgr._ceph_register_client.side_effect = RuntimeError('timed out')
        with pytest.raises(RuntimeError):
            conn.connect()
        fs.mount.assert_not_called()
        fs.shutdown.assert_called_once_with()
        conn.mgr._ceph_unregister_client.assert_called_once_with(None, '10.0.0.1:0/1')
        assert conn.fs is None

    @patch('mgr_util.cephfs.LibCephFS')
    def test_connect_cleans_up_failed_mount(self, libcephfs, conn):
        fs = libcephfs.return_value
        fs.get_addrs.return_value = '10.0.0.1:0/1'
        fs.mount.side_effect = mgr_util.cephfs.Error(-110, 'mount timed out')
        with pytest.raises(mgr_util.cephfs.Error):
            conn.connect()
        fs.shutdown.assert_called_once_with()
        conn.mgr._ceph_unregister_client.assert_called_once_with(None, '10.0.0.1:0/1')
        assert conn.fs is None

    @patch('mgr_util.cephfs.LibCephFS')
    def test_abort_unregisters(self, libcephfs, conn):
        fs = libcephfs.return_value
        fs.get_addrs.return_value = '10.0.0.1:0/1'
        conn.connect()
        conn.mgr.get.return_value = {'filesystems': []}
        conn.del_fs_handle(waiter=None)
        fs.abort_conn.assert_called_once_with()
        fs.shutdown.assert_called_once_with()
        conn.mgr._ceph_unregister_client.assert_called_once_with(None, '10.0.0.1:0/1')
        assert conn.fs is None

    @pytest.mark.parametrize('failing', ['rados', 'cephfs'])
    @patch('mgr_util.RTimer')
    @patch('mgr_util.cephfs.LibCephFS')
    def test_pool_converts_failed_registration(self, libcephfs, timer, conn, failing):
        err = RuntimeError('timed out')
        if failing == 'rados':
            type(conn.mgr).rados = PropertyMock(side_effect=err)
        else:
            conn.mgr._ceph_register_client.side_effect = err
        pool = mgr_util.CephfsConnectionPool(conn.mgr)
        with pytest.raises(mgr_util.CephfsConnectionException) as e:
            pool.get_fs_handle('a')
        assert e.value.errno == -errno.EAGAIN
        assert pool.connections == {'a': []}
