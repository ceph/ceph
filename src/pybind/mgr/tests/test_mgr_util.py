import datetime
import socket
from unittest.mock import MagicMock, patch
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


def _port_left_in_time_wait(addr: str) -> int:
    """Return a port whose only use is a connection in TIME_WAIT.

    The server closes the connection first, like a mgr that is killed
    while agents are connected, so the TIME_WAIT entry is on the server
    port. The listener is closed too.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((addr, 0))
        server.listen(1)
        port = server.getsockname()[1]
        with socket.create_connection((addr, port)) as client:
            conn, _ = server.accept()
            conn.close()
            # wait for the server's FIN, then close our side
            assert client.recv(1) == b''
    return port


def test_port_allocation_accepts_port_in_time_wait():
    addr = '127.0.0.1'
    port = _port_left_in_time_wait(addr)
    # cheroot binds with SO_REUSEADDR and can use this port, so the
    # probe must not report it as in use
    mgr_util.test_port_allocation(addr, port)


def test_port_allocation_rejects_port_with_listener():
    addr = '127.0.0.1'
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((addr, 0))
        listener.listen(1)
        port = listener.getsockname()[1]
        with pytest.raises(mgr_util.PortAlreadyInUse):
            mgr_util.test_port_allocation(addr, port)
