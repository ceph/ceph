"""
Tests for the FreeBSD zvol helpers.

The point of these is CEPH_PROPERTIES.  The reads name the properties
they want instead of asking zfs for `all`, because `zfs get all` on a
host with many snapshots runs to two hundred thousand lines, so a
property this plugin sets without being named in that list would be
written and then never read back.  The first test here is what makes
that a test failure rather than a silent gap.
"""
import os
import socket
from unittest.mock import patch

import pytest

from ceph_volume.util.zfs import zvol
from ceph_volume.util.zfs.zvol import CEPH_PROPERTIES


ZVOL_LIST = [
    'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\t1834568089600',
    'ceph-osd-1/osd-block-378aeb3a-32e4-4c69-b89e-0d83f5ea2881\t1834568089600',
]
ZVOL_PROPS = [
    'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\tceph:osd_id\t0',
    'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\tceph:type\tblock',
    'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\tceph:db_device\t-',
]


def collect_sets(calls):
    """A stand-in for process.run that records the properties set."""
    def run(command, **kw):
        if command[:2] in (['/sbin/zfs', 'set'], ['/sbin/zpool', 'set']):
            calls.append(command[2].split('=', 1)[0])
    return run


class TestPropertyCoverage:

    def test_tag_zvol_sets_nothing_outside_the_list(self):
        calls = []
        with patch('ceph_volume.util.zfs.zvol.process.run',
                   collect_sets(calls)):
            zvol.tag_zvol(
                'ceph-osd-0/osd-block-abc',
                osd_id='0',
                osd_fsid='f82dade2-2f33-4696-baad-772345663a5c',
                cluster_name='ceph',
                cluster_fsid='b1b2c3d4-0000-1111-2222-333344445555',
                objectstore='bluestore',
                crush_device_class='hdd',
                device_type='block',
                metadata_devices={'db': 'ceph-osd-0-db/osd-db-abc',
                                  'wal': 'ceph-osd-0-wal/osd-wal-abc'},
                block_zvol_path='/dev/zvol/ceph-osd-0/osd-block-abc',
            )
        assert calls, 'tag_zvol set no properties at all'
        assert set(calls) <= set(CEPH_PROPERTIES), \
            'set but never read back: {}'.format(
                sorted(set(calls) - set(CEPH_PROPERTIES)))

    def test_tag_pool_sets_nothing_outside_the_list(self):
        from ceph_volume.util.zfs import zpool
        calls = []
        with patch('ceph_volume.util.zfs.zpool.process.run',
                   collect_sets(calls)), \
                patch('ceph_volume.util.zfs.zpool.forget_pools',
                      lambda: None):
            zpool.tag_pool(
                'ceph-osd-0',
                osd_id='0',
                osd_fsid='f82dade2-2f33-4696-baad-772345663a5c',
                cluster_name='ceph',
                device_type='block',
                zvol_name='osd-block-abc',
            )
        assert calls, 'tag_pool set no properties at all'
        assert set(calls) <= set(CEPH_PROPERTIES), \
            'set but never read back: {}'.format(
                sorted(set(calls) - set(CEPH_PROPERTIES)))


class TestAllZvols:

    def test_no_pools_means_no_command(self):
        def refuse(command, **kw):
            raise AssertionError('read the whole host: {}'.format(command))
        with patch('ceph_volume.util.zfs.zvol.process.call', refuse):
            assert zvol.all_zvols([]) == {}
            assert zvol.all_zvol_properties([]) == {}

    def test_zvols_are_grouped_by_their_pool(self):
        with patch('ceph_volume.util.zfs.zvol.process.call',
                   lambda c, **kw: (ZVOL_LIST, [], 0)):
            pools = zvol.all_zvols(['ceph-osd-0', 'ceph-osd-1'])
        assert sorted(pools) == ['ceph-osd-0', 'ceph-osd-1']
        zvol_0 = pools['ceph-osd-0'][0]
        assert zvol_0['name'] == 'osd-block-f82dade2-2f33-4696-baad-772345663a5c'
        assert zvol_0['size'] == '1834568089600'

    def test_the_pools_are_named_in_the_command(self):
        seen = []

        def record(command, **kw):
            seen.append(command)
            return ZVOL_LIST, [], 0

        with patch('ceph_volume.util.zfs.zvol.process.call', record):
            zvol.all_zvols(['ceph-osd-0'])
        assert seen[0][-1] == 'ceph-osd-0'
        assert '-t' in seen[0] and 'volume' in seen[0]

    def test_a_property_that_is_not_set_reads_as_a_dash_and_is_dropped(self):
        with patch('ceph_volume.util.zfs.zvol.process.call',
                   lambda c, **kw: (ZVOL_PROPS, [], 0)):
            props = zvol.all_zvol_properties(['ceph-osd-0'])
        dataset = 'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c'
        assert props[dataset] == {'osd_id': '0', 'type': 'block'}

    def test_a_line_without_tabs_is_not_a_record(self):
        # zfs -H separates fields with a tab, so anything else on stdout
        # is not a record.  Splitting such a line on whitespace instead
        # used to turn it into one: "cannot open ceph-osd-9: no such
        # pool" became a pool named "cannot" holding a zvol named "open".
        junk = ['cannot open ceph-osd-9: no such pool']
        with patch('ceph_volume.util.zfs.zvol.process.call',
                   lambda c, **kw: (junk, [], 0)):
            assert zvol.all_zvols(['ceph-osd-9']) == {}
            assert zvol.all_zvol_properties(['ceph-osd-9']) == {}

    def test_a_value_may_hold_spaces(self):
        # which is what the tab is for: splitting on whitespace would
        # cut this value after "Sat"
        line = ('ceph-osd-0/osd-block-abc\tceph:cluster_name'
                '\tnot a real cluster name')
        with patch('ceph_volume.util.zfs.zvol.process.call',
                   lambda c, **kw: ([line], [], 0)):
            props = zvol.all_zvol_properties(['ceph-osd-0'])
        assert props['ceph-osd-0/osd-block-abc'] == {
            'cluster_name': 'not a real cluster name'}


class TestCreateCmd:
    """
    volmode is set at create time on purpose: `geom`, which is the
    system default, makes the zvol a GEOM provider and GEOM then
    tastes a raw bluestore device looking for labels.
    """

    def test_the_volmode_is_explicit(self):
        cmd = zvol.create_cmd('1G', 'ceph-osd-0/osd-block-abc')
        assert '-o' in cmd
        assert cmd[cmd.index('-o') + 1] == 'volmode=dev'

    def test_the_property_comes_before_the_size(self):
        # `zfs create -V <size> <dataset>` takes the dataset last, so
        # every option has to precede -V
        cmd = zvol.create_cmd('1G', 'ceph-osd-0/osd-block-abc')
        assert cmd.index('-o') < cmd.index('-V')
        assert cmd[-1] == 'ceph-osd-0/osd-block-abc'

    def test_thin_is_still_sparse(self):
        cmd = zvol.create_cmd('1G', 'ceph-osd-0/osd-block-abc', thin=True)
        assert '-s' in cmd
        assert cmd[cmd.index('-o') + 1] == 'volmode=dev'

    def test_the_volmode_can_be_overridden(self):
        cmd = zvol.create_cmd('1G', 'p/v', volmode='geom')
        assert cmd[cmd.index('-o') + 1] == 'volmode=geom'


class TestDeviceIsOpenable:

    def test_a_file_that_exists(self, tmpdir):
        path = str(tmpdir.join('zvol'))
        open(path, 'wb').close()
        assert zvol.device_is_openable(path) is True

    def test_a_path_that_does_not_exist(self, tmpdir):
        assert zvol.device_is_openable(str(tmpdir.join('nope'))) is False

    def test_a_path_that_cannot_be_opened(self, tmpdir):
        path = str(tmpdir.join('noaccess'))
        open(path, 'wb').close()
        os.chmod(path, 0)
        if os.getuid() == 0:
            # root opens it regardless; nothing to assert
            return
        assert zvol.device_is_openable(path) is False


class TestWaitForDevice:
    """
    `zfs create -V` returns before the device node is there, and the
    node can appear twice: OpenZFS publishes it with the default
    volmode and then republishes it with the one that was asked for.
    So one successful look is not enough.
    """

    def answers(self, sequence):
        calls = []

        def openable(path):
            calls.append(path)
            return sequence[min(len(calls) - 1, len(sequence) - 1)]
        return openable, calls

    def test_a_device_that_is_there_already(self, monkeypatch):
        openable, calls = self.answers([True])
        monkeypatch.setattr(zvol, 'device_is_openable', openable)
        monkeypatch.setattr(zvol.time, 'sleep', lambda s: None)
        zvol.wait_for_device('/dev/zvol/p/v')
        assert len(calls) == zvol.ZVOL_DEVICE_CONFIRMATIONS

    def test_a_device_that_appears_late(self, monkeypatch):
        openable, calls = self.answers([False, False, True])
        monkeypatch.setattr(zvol, 'device_is_openable', openable)
        monkeypatch.setattr(zvol.time, 'sleep', lambda s: None)
        zvol.wait_for_device('/dev/zvol/p/v')
        assert len(calls) == 4

    def test_one_flash_is_not_enough(self, monkeypatch):
        # the first, short-lived node: present once, then gone again
        openable, calls = self.answers([True, False, True, True])
        monkeypatch.setattr(zvol, 'device_is_openable', openable)
        monkeypatch.setattr(zvol.time, 'sleep', lambda s: None)
        zvol.wait_for_device('/dev/zvol/p/v')
        assert len(calls) == 4

    def test_a_device_that_never_appears_raises(self, monkeypatch):
        openable, calls = self.answers([False])
        monkeypatch.setattr(zvol, 'device_is_openable', openable)
        monkeypatch.setattr(zvol.time, 'sleep', lambda s: None)
        with pytest.raises(RuntimeError) as error:
            zvol.wait_for_device('/dev/zvol/p/v', timeout=0.0)
        assert '/dev/zvol/p/v' in str(error.value)
        # it looked before it gave up, so a device that is already
        # there is never reported as missing
        assert calls == ['/dev/zvol/p/v']


class TestAsokIsLive:
    """
    Liveness per OSD, which the rc.d script cannot answer: its own
    "already running?" check is not per-instance. The admin socket is,
    because its name carries the cluster and the id.
    """

    def test_a_listening_socket(self, tmpdir):
        path = str(tmpdir.join('ceph-osd.0.asok'))
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            server.bind(path)
            server.listen(1)
            assert zvol.asok_is_live(path) is True
        finally:
            server.close()

    def test_a_stale_socket_is_not_live(self, tmpdir):
        # what an OSD that died without cleaning up leaves behind: the
        # file is there and nobody is listening
        path = str(tmpdir.join('ceph-osd.0.asok'))
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        server.bind(path)
        server.listen(1)
        server.close()
        assert os.path.exists(path)
        assert zvol.asok_is_live(path) is False

    def test_no_socket_at_all(self, tmpdir):
        assert zvol.asok_is_live(str(tmpdir.join('gone.asok'))) is False

    def test_something_that_is_not_a_socket_is_never_live(self, tmpdir):
        # The errno differs by platform -- FreeBSD answers ENOTSOCK
        # and Linux ECONNREFUSED, so this is False on one and None on
        # the other.  What matters is that it is not True: a regular
        # file at the socket's path means no daemon is listening.
        path = str(tmpdir.join('notasocket'))
        open(path, 'wb').close()
        assert zvol.asok_is_live(path) is not True
