import errno
from unittest.mock import MagicMock

import pytest

from tests import mock  # noqa: F401 -- sets up ceph module mocks

from volumes.fs.exception import VolumeException
from volumes.fs.operations.pin_util import pin


@pytest.mark.parametrize("setting, value", [
    ("1", b"1"),
    ("true", b"1"),
    ("True", b"1"),
    ("yes", b"1"),
    ("0", b"0"),
    ("false", b"0"),
    ("off", b"0"),
])
def test_pin_fragtree(setting, value):
    fs = MagicMock()
    pin(fs, "/volumes/grp", "fragtree", setting)
    fs.setxattr.assert_called_once_with("/volumes/grp", "ceph.dir.pin.fragtree",
                                        value, 0)


@pytest.mark.parametrize("setting", ["foo", "2", "-1", ""])
def test_pin_fragtree_invalid(setting):
    fs = MagicMock()
    with pytest.raises(VolumeException) as e:
        pin(fs, "/volumes/grp", "fragtree", setting)
    assert e.value.errno == -errno.EINVAL
    fs.setxattr.assert_not_called()


@pytest.mark.parametrize("pin_type, setting, xattr, value", [
    ("export", "1", "ceph.dir.pin", b"1"),
    ("distributed", "true", "ceph.dir.pin.distributed", b"1"),
    ("random", ".01", "ceph.dir.pin.random", b"0.01"),
])
def test_pin_other_types(pin_type, setting, xattr, value):
    fs = MagicMock()
    pin(fs, "/volumes/grp", pin_type, setting)
    fs.setxattr.assert_called_once_with("/volumes/grp", xattr, value, 0)
