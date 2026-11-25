"""
Tests for the FreeBSD zpool helpers.

Two fixtures, both verbatim from running hosts:

* ``ZPOOL_STATUS_P`` is ``zpool status -P`` on OpenZFS 2.2.9, where
  ``zpool status -j`` does not exist yet and the plaintext path is the
  only one there is. Two pools, two raidz2 groups in one of them, a log
  mirror, a cache of bare leaves, and a mix of raw /dev/daN and
  /dev/gpt/<label> device paths. It is kept as a list of lines because
  zpool pads some of them with trailing whitespace, which a triple
  quoted string would carry into the source and flake8 would reject.
* ``ZPOOL_STATUS_J_SINGLE`` is ``zpool status -j`` on OpenZFS 2.4.2 for
  a whole-disk pool, which is the layout "ceph-volume zfs prepare"
  creates: a root vdev with one disk under it and no group.
"""
from unittest.mock import patch

import pytest

from ceph_volume import sys_info
from ceph_volume.util.zfs import zpool
from ceph_volume.util.zfs.zvol import CEPH_PROPERTIES


@pytest.fixture(autouse=True)
def forget_pools_between_tests():
    """
    The pool structure is read once per run and kept in sys_info, so a
    test that leaves it filled would hand it to the next one.
    """
    sys_info.pools = {}
    yield
    sys_info.pools = {}


ZPOOL_STATUS_P_LINES = [
    '  pool: zfsraid',
    ' state: ONLINE',
    '  scan: scrub repaired 0B in 1 days 01:30:56 with 0 errors on Sun Nov 29 05:22:16 2026',
    'config:',
    '',
    '\tNAME                   STATE     READ WRITE CKSUM',
    '\tzfsraid                ONLINE       0     0     0',
    '\t  raidz2-0             ONLINE       0     0     0',
    '\t    /dev/da11          ONLINE       0     0     0',
    '\t    /dev/da8           ONLINE       0     0     0',
    '\t    /dev/da1           ONLINE       0     0     0',
    '\t    /dev/da0           ONLINE       0     0     0',
    '\t    /dev/da2           ONLINE       0     0     0',
    '\t    /dev/da10          ONLINE       0     0     0',
    '\t  raidz2-1             ONLINE       0     0     0',
    '\t    /dev/da7           ONLINE       0     0     0',
    '\t    /dev/da5           ONLINE       0     0     0',
    '\t    /dev/da6           ONLINE       0     0     0',
    '\t    /dev/da4           ONLINE       0     0     0',
    '\t    /dev/da3           ONLINE       0     0     0',
    '\t    /dev/da9           ONLINE       0     0     0',
    '\tlogs\t',
    '\t  mirror-2             ONLINE       0     0     0',
    '\t    /dev/gpt/datalog0  ONLINE       0     0     0',
    '\t    /dev/gpt/datalog1  ONLINE       0     0     0',
    '\tcache',
    '\t  /dev/gpt/datacache0  ONLINE       0     0     0',
    '\t  /dev/gpt/datacache1  ONLINE       0     0     0',
    '',
    'errors: No known data errors',
    '',
    '  pool: zroot',
    ' state: ONLINE',
    '  scan: scrub repaired 0B in 02:28:29 with 0 errors on Thu Dec  3 05:33:03 2026',
    'config:',
    '',
    '\tNAME                   STATE     READ WRITE CKSUM',
    '\tzroot                  ONLINE       0     0     0',
    '\t  mirror-0             ONLINE       0     0     0',
    '\t    /dev/gpt/zfs0      ONLINE       0     0     0',
    '\t    /dev/gpt/zfs1      ONLINE       0     0     0',
    '\tlogs\t',
    '\t  mirror-1             ONLINE       0     0     0',
    '\t    /dev/gpt/bootlog0  ONLINE       0     0     0',
    '\t    /dev/gpt/bootlog1  ONLINE       0     0     0',
    '\tcache',
    '\t  /dev/gpt/bootcache0  ONLINE       0     0     0',
    '\t  /dev/gpt/bootcache1  ONLINE       0     0     0',
    '',
    'errors: No known data errors',
]

ZPOOL_STATUS_J_SINGLE = (
    '{"output_version":{"command":"zpool status","vers_major":0,"vers_minor":1},"pools":{"ceph-osd-0":{"name":"ceph-osd-0","state":"ONLINE","pool_guid":"13462200158403529918","txg":"4","spa_version":"5000","zpl_version":"5","vdevs":{"ceph-osd-0":{"name":"ceph-osd-0","vdev_type":"root","guid":"13462200158403529918","class":"normal","state":"ONLINE","alloc_space":"269M","total_space":"1.81T","def_space":"1.81T","read_errors":"0","write_errors":"0","checksum_errors":"0","vdevs":{"da2":{"name":"da2","vdev_type":"disk","guid":"4394994497613143020","path":"/dev/da2","class":"normal","state":"ONLINE","alloc_space":"269M","total_space":"1.81T","def_space":"1.81T","rep_dev_size":"1.81T","phys_space":"1.82T","read_errors":"0","write_errors":"0","checksum_errors":"0","slow_ios":"0"}}}},"error_count":"0"}}}')

VERSION_22 = ['zfs-2.2.9-FreeBSD_g079ba86d7',
              'zfs-kmod-2.2.9-FreeBSD_g079ba86d7']
VERSION_24 = ['zfs-2.4.2-1-FreeBSD_g6330a45b0',
              'zfs-kmod-2.4.2-1-FreeBSD_g6330a45b0']


# `zpool get -H -o name,property,value all` names every imported pool,
# which is the list build_pools() keys off. Only the ceph:* lines are
# kept, so one ordinary property is enough to put a pool on the list.
POOL_PROPS_22 = (
    ['zfsraid\t{}\t-'.format(prop) for prop in CEPH_PROPERTIES]
    + ['zroot\t{}\t-'.format(prop) for prop in CEPH_PROPERTIES])
POOL_PROPS_24 = [
    'ceph-osd-0\tceph:managed_by\tceph-volume-zfs',
    'ceph-osd-0\tceph:osd_id\t0',
    'ceph-osd-0\tceph:osd_fsid\tf82dade2-2f33-4696-baad-772345663a5c',
    'ceph-osd-0\tceph:type\tblock',
] + ['zroot\t{}\t-'.format(prop) for prop in CEPH_PROPERTIES]
ZVOLS_24 = [
    'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\t1834568089600',
]
ZVOL_PROPS_24 = [
    'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\ttype\tvolume',
    'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\tceph:osd_id\t0',
    'ceph-osd-0/osd-block-f82dade2-2f33-4696-baad-772345663a5c\tceph:type\tblock',
]

# The properties are named rather than asked for as `all`, and the two
# zfs calls name the pools, so the commands carry both lists.
PROPS = ','.join(CEPH_PROPERTIES)
POOL_GET = ['/sbin/zpool', 'get', '-H', '-o', 'name,property,value', PROPS]
ZVOL_LIST = ['/sbin/zfs', 'list', '-H', '-p', '-t', 'volume',
             '-o', 'name,volsize', 'ceph-osd-0']
ZVOL_GET = ['/sbin/zfs', 'get', '-H', '-o', 'name,property,value',
            '-t', 'volume', '-r', PROPS, 'ceph-osd-0']


def call_22(command, **kw):
    """A host on 2.2.9: no -j, so only `zpool status -P` answers."""
    if command == ['/sbin/zpool', 'version']:
        return VERSION_22, [], 0
    if command == ['/sbin/zpool', 'status', '-P']:
        return list(ZPOOL_STATUS_P_LINES), [], 0
    if command == ['/sbin/zpool', 'status', '-j']:
        return [], ["invalid option 'j'"], 2
    if command == POOL_GET:
        return list(POOL_PROPS_22), [], 0
    return [], [], 1


def call_24(command, **kw):
    """A host on 2.4.2: -j answers with JSON."""
    if command == ['/sbin/zpool', 'version']:
        return VERSION_24, [], 0
    if command == ['/sbin/zpool', 'status', '-j']:
        return [ZPOOL_STATUS_J_SINGLE], [], 0
    if command == POOL_GET:
        return list(POOL_PROPS_24), [], 0
    if command == ZVOL_LIST:
        return list(ZVOLS_24), [], 0
    if command == ZVOL_GET:
        return list(ZVOL_PROPS_24), [], 0
    return [], [], 1


class TestVdevType:

    def test_raidz_keeps_its_level(self):
        assert zpool.vdev_type('raidz2-0') == 'raidz2'
        assert zpool.vdev_type('raidz-1') == 'raidz'
        assert zpool.vdev_type('raidz3-0') == 'raidz3'

    def test_mirror_drops_its_number(self):
        assert zpool.vdev_type('mirror-0') == 'mirror'
        assert zpool.vdev_type('mirror-2') == 'mirror'

    def test_anything_else_is_passed_through(self):
        assert zpool.vdev_type('cache') == 'cache'
        assert zpool.vdev_type('spares') == 'spares'


class TestSupportsJson:

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_229_does_not(self):
        assert zpool.zpool_supports_json() is False

    @patch('ceph_volume.util.zfs.zvol.process.call', call_24)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_24)
    def test_242_does(self):
        assert zpool.zpool_supports_json() is True

    @patch('ceph_volume.util.zfs.zpool.process.call',
           lambda command, **kw: ([], [], 1))
    def test_a_failing_version_call_means_no(self):
        assert zpool.zpool_supports_json() is False

    @patch('ceph_volume.util.zfs.zpool.process.call',
           lambda command, **kw: (['something else entirely'], [], 0))
    def test_an_unreadable_version_means_no(self):
        assert zpool.zpool_supports_json() is False


class TestPlaintextLeafVdevs:

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_every_leaf_is_found(self):
        assert len(zpool.zpool_leaf_vdevs_plaintext()) == 22

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_pools_are_kept_apart(self):
        leaves = zpool.zpool_leaf_vdevs_plaintext()
        per_pool = {}
        for leaf in leaves:
            per_pool.setdefault(leaf['pool_name'], []).append(leaf['path'])
        assert sorted(per_pool) == ['zfsraid', 'zroot']
        assert len(per_pool['zfsraid']) == 16
        assert len(per_pool['zroot']) == 6

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_two_raidz_groups_in_one_pool_stay_separate(self):
        groups = {}
        for leaf in zpool.zpool_leaf_vdevs_plaintext():
            if leaf['vdev_type'] == 'raidz2':
                groups.setdefault(leaf['vdev_name'], []).append(leaf['path'])
        assert sorted(groups) == ['raidz2-0', 'raidz2-1']
        assert groups['raidz2-0'] == ['/dev/da11', '/dev/da8', '/dev/da1',
                                      '/dev/da0', '/dev/da2', '/dev/da10']
        assert groups['raidz2-1'] == ['/dev/da7', '/dev/da5', '/dev/da6',
                                      '/dev/da4', '/dev/da3', '/dev/da9']

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_a_log_mirror_is_a_mirror_not_a_log(self):
        # The "logs" header is a section, the mirror under it is the
        # group the devices actually belong to.
        logs = [leaf for leaf in zpool.zpool_leaf_vdevs_plaintext()
                if leaf['path'].startswith('/dev/gpt/datalog')]
        assert [leaf['vdev_name'] for leaf in logs] == ['mirror-2', 'mirror-2']
        assert [leaf['vdev_type'] for leaf in logs] == ['mirror', 'mirror']

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_cache_devices_have_no_group_of_their_own(self):
        # Cache leaves sit directly under the "cache" header, at the
        # indentation a group name would have.
        cache = [leaf for leaf in zpool.zpool_leaf_vdevs_plaintext()
                 if 'cache' in leaf['path']]
        assert len(cache) == 4
        for leaf in cache:
            assert leaf['vdev_type'] == 'cache'

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_label_paths_are_left_as_they_are(self):
        paths = [leaf['path'] for leaf in zpool.zpool_leaf_vdevs_plaintext()]
        assert '/dev/gpt/zfs0' in paths
        assert '/dev/gpt/bootcache1' in paths
        # and the scrub/errors/state lines are not mistaken for devices
        assert not [p for p in paths if not p.startswith('/dev/')]


class TestGetZpoolLeafVdevs:

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_229_goes_through_the_plaintext_path(self):
        assert len(zpool.get_zpool_leaf_vdevs()) == 22

    @patch('ceph_volume.util.zfs.zvol.process.call', call_24)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_24)
    def test_242_goes_through_the_json_path(self):
        leaves = zpool.get_zpool_leaf_vdevs()
        assert len(leaves) == 1
        assert leaves[0]['path'] == '/dev/da2'
        assert leaves[0]['pool_name'] == 'ceph-osd-0'

    @patch('ceph_volume.util.zfs.zvol.process.call', call_24)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_24)
    def test_a_whole_disk_pool_has_no_group(self):
        # What "ceph-volume zfs prepare" creates: one disk, no mirror
        # or raidz above it.
        leaf = zpool.get_zpool_leaf_vdevs()[0]
        assert leaf['vdev_name'] is None
        assert leaf['vdev_type'] == 'stripe'


class TestGetPools:

    @patch('ceph_volume.util.zfs.zvol.process.call', call_24)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_24)
    def test_every_imported_pool_is_named(self):
        # zroot has no ceph:* properties and is still listed, with an
        # empty property dict, so a caller can tell it apart from a
        # pool that is not there at all.
        pools = zpool.get_pools()
        assert sorted(pools) == ['ceph-osd-0', 'zroot']
        assert pools['zroot']['properties'] == {}

    @patch('ceph_volume.util.zfs.zvol.process.call', call_24)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_24)
    def test_a_pool_carries_its_properties_vdevs_and_zvols(self):
        pool = zpool.get_pools()['ceph-osd-0']
        assert pool['properties']['osd_id'] == '0'
        assert pool['vdevs'] == [{'path': '/dev/da2', 'state': 'ONLINE',
                                  'vdev_type': 'disk'}]
        zvol = pool['zvols'][0]
        assert zvol['name'] == 'osd-block-f82dade2-2f33-4696-baad-772345663a5c'
        assert zvol['size'] == '1834568089600'
        assert zvol['device'] == ('/dev/zvol/ceph-osd-0/'
                                  'osd-block-f82dade2-2f33-4696-baad-772345663a5c')
        assert zvol['properties']['osd_id'] == '0'
        # the plain `type volume` line carries no ceph: prefix and is
        # dropped, so `type` here is ceph:type
        assert zvol['properties']['type'] == 'block'

    @patch('ceph_volume.util.zfs.zvol.process.call', call_24)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_24)
    def test_only_pools_this_plugin_made_are_listed(self):
        entries = zpool.list_ceph_zpools()
        assert [entry['pool'] for entry in entries] == ['ceph-osd-0']

    def test_the_structure_is_read_once_however_often_it_is_asked(self):
        # This is what the whole structure is for: before it, one
        # list_ceph_zpools() cost twenty-two subprocesses and
        # `activate --all` ran it once per OSD on top of its own call.
        commands = []

        def counting_call(command, **kw):
            commands.append(list(command))
            return call_24(command, **kw)

        with patch('ceph_volume.util.zfs.zpool.process.call', counting_call), \
                patch('ceph_volume.util.zfs.zvol.process.call', counting_call):
            zpool.list_ceph_zpools()
            zpool.list_ceph_zpools()
            zpool.find_osd(osd_id='0')
            zpool.get_zpool_leaf_vdevs()
            zpool.list_zpools()
            zpool.get_zpool_vdevs('ceph-osd-0')
            zpool.get_zpool_ceph_properties('ceph-osd-0')
        assert commands == [
            POOL_GET,
            ['/sbin/zpool', 'version'],
            ['/sbin/zpool', 'status', '-j'],
            ZVOL_LIST,
            ZVOL_GET,
        ]

    def test_a_property_that_was_set_is_read_again(self):
        commands = []

        def counting_call(command, **kw):
            commands.append(list(command))
            return call_24(command, **kw)

        with patch('ceph_volume.util.zfs.zpool.process.call', counting_call), \
                patch('ceph_volume.util.zfs.zvol.process.call', counting_call):
            zpool.list_ceph_zpools()
            first = len(commands)
            zpool.forget_pools()
            zpool.list_ceph_zpools()
        assert len(commands) == first * 2

    @patch('ceph_volume.util.zfs.zvol.process.call', call_22)
    @patch('ceph_volume.util.zfs.zpool.process.call', call_22)
    def test_before_openzfs_23_the_devices_come_from_plaintext(self):
        pools = zpool.get_pools()
        assert sorted(pools) == ['zfsraid', 'zroot']
        paths = [vdev['path'] for vdev in pools['zroot']['vdevs']]
        assert '/dev/gpt/zfs0' in paths
        assert all(vdev['state'] == 'ONLINE'
                   for vdev in pools['zroot']['vdevs'])

    def test_a_line_without_tabs_is_not_a_pool(self):
        # as in zvol: `zpool get -H` separates with a tab, so a line
        # that carries none is not a record and must not become a pool
        junk = ['no pools available']
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   lambda c, **kw: (junk, [], 0)):
            assert zpool.all_zpool_properties() == {}
