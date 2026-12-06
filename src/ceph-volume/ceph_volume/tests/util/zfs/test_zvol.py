"""
Tests for the FreeBSD zvol helpers.

The point of these is CEPH_PROPERTIES.  The reads name the properties
they want instead of asking zfs for `all`, because `zfs get all` on a
host with many snapshots runs to two hundred thousand lines, so a
property this plugin sets without being named in that list would be
written and then never read back.  The first test here is what makes
that a test failure rather than a silent gap.
"""
from unittest.mock import patch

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
