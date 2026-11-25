"""
Tests for the FreeBSD mount and swap readers.

These back the two checks that make `ceph-volume zfs zap` refuse a
disk outright: a mounted filesystem on it, or active swap. Both had no
coverage at all.

The fixtures are verbatim from running hosts, except where a comment
says otherwise.
"""
from unittest.mock import patch

from ceph_volume.util.zfs import mount


# `mount -p` on a host whose filesystems are all ZFS, cut down from
# some sixty lines. Not one first field starts with /dev/. The real
# output is tab separated; the reader splits on any whitespace.
MOUNT_P_ALL_ZFS = [
    'zroot/ROOT/default  /         zfs      rw,noatime,nfsv4acls         0 0',
    'devfs               /dev      devfs    rw                           0 0',
    'procfs              /proc     procfs   rw                           0 0',
    'fdescfs             /dev/fd   fdescfs  rw                           0 0',
    'zfsraid/home        /home     zfs      rw,noatime,nfsv4acls         0 0',
    'zroot/tmp           /tmp      zfs      rw,nosuid,noatime,nfsv4acls  0 0',
]

# `swapinfo -k` on a host whose swap is on a gmirror.
SWAPINFO_GMIRROR = [
    'Device          1K-blocks     Used    Avail Capacity',
    '/dev/mirror/swap   8388604        0  8388604     0%',
]

# `swapinfo -k` on a host with no swap configured at all.
SWAPINFO_NONE = [
    'Device          1K-blocks     Used    Avail Capacity',
]

# Constructed from pstat(8), which documents the totals line that
# appears once more than one swap area is configured. Replace with a
# real capture from such a host when there is one.
SWAPINFO_TWO_AREAS = [
    'Device          1K-blocks     Used    Avail Capacity',
    '/dev/da0p2       4194304        0  4194304     0%',
    '/dev/da1p2       4194304        0  4194304     0%',
    'Total            8388608        0  8388608     0%',
]


class TestGetMountEntries:

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: (MOUNT_P_ALL_ZFS, [], 0))
    def test_a_pure_zfs_host_has_no_device_mounts(self):
        # A dataset is named by its pool and path, and devfs, procfs
        # and fdescfs are no devices either, so nothing here is one.
        assert mount.get_mount_entries() == []

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: ([], ['mount: not permitted'], 1))
    def test_a_failing_call_gives_nothing(self):
        assert mount.get_mount_entries() == []


class TestGetSwapEntries:

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: (SWAPINFO_GMIRROR, [], 0))
    def test_a_swap_device_is_found(self):
        assert mount.get_swap_entries() == ['/dev/mirror/swap']

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: (SWAPINFO_NONE, [], 0))
    def test_no_swap_configured(self):
        assert mount.get_swap_entries() == []

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: (SWAPINFO_TWO_AREAS, [], 0))
    def test_the_totals_line_is_not_a_device(self):
        assert mount.get_swap_entries() == ['/dev/da0p2', '/dev/da1p2']

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: ([], [], 1))
    def test_a_failing_call_gives_nothing(self):
        assert mount.get_swap_entries() == []

    def test_the_unit_is_pinned_with_k(self):
        # Without -k the header's unit follows BLOCKSIZE, which made
        # one host answer 512-blocks under sudo and 1024-blocks in a
        # login shell. Nothing reads a size here, but the command
        # should not depend on the caller's environment.
        seen = []

        def record(command, **kw):
            seen.append(command)
            return SWAPINFO_NONE, [], 0

        with patch('ceph_volume.util.zfs.mount.process.call', record):
            mount.get_swap_entries()
        assert seen == [['/usr/sbin/swapinfo', '-k']]


class TestGetSwapInfo:

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: (SWAPINFO_GMIRROR, [], 0))
    def test_swap_on_a_gmirror_is_not_tied_to_a_disk(self):
        # Known gap: a gmirror provider is neither a glabel alias nor
        # a daNpM name, so it resolves to no disk and this check does
        # not refuse a member of that mirror. GEOM still holds the
        # disk open, so the zap fails later with a generic error
        # rather than here with a clear one.
        info = mount.get_swap_info('da0', partitions=[], aliases={})
        assert info['active'] is False
        assert info['devices'] == []

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: (SWAPINFO_TWO_AREAS, [], 0))
    def test_swap_on_a_partition_of_this_disk_is_found(self):
        info = mount.get_swap_info(
            'da0',
            partitions=[{'name': 'da0p1', 'type': 'freebsd-boot'},
                        {'name': 'da0p2', 'type': 'freebsd-swap'}],
            aliases={})
        assert info['active'] is True
        assert info['devices'] == ['/dev/da0p2']
        assert info['by_partition']['da0p2'] == {'active': True}
        assert info['by_partition']['da0p1'] == {'active': False}

    @patch('ceph_volume.util.zfs.mount.process.call',
           lambda command, **kw: (SWAPINFO_TWO_AREAS, [], 0))
    def test_another_disks_swap_is_not_counted(self):
        info = mount.get_swap_info(
            'da2',
            partitions=[{'name': 'da2p1', 'type': 'freebsd-zfs'}],
            aliases={})
        assert info['active'] is False
        assert info['devices'] == []
