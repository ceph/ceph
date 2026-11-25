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


class TestPoolFractionSize:

    # `zfs get -Hp -o value available <pool>` prints the byte count on
    # its own; this is what a 130G pool answered.
    AVAILABLE = ['139687915520']
    MIB = 1024 * 1024

    def call(self, out, rc=0):
        def process_call(command, **kw):
            assert command[:3] == ['/sbin/zfs', 'get', '-Hp']
            return out, [], rc
        return process_call

    def test_the_default_is_95_percent_rounded_down(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(self.AVAILABLE)):
            size = int(zpool.pool_fraction_size('ceph-osd-0'))
        raw = int(self.AVAILABLE[0])
        assert size <= int(raw * 0.95)
        assert size > int(raw * 0.95) - self.MIB

    def test_the_size_lands_on_a_mib_boundary(self):
        # `zfs create -V` rounds an unaligned size UP to the next
        # volblocksize, which would hand out more than the fraction
        # asked for and eat into the headroom it exists to keep.
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(self.AVAILABLE)):
            size = int(zpool.pool_fraction_size('ceph-osd-0'))
        assert size % self.MIB == 0

    def test_an_explicit_fraction(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(self.AVAILABLE)):
            half = int(zpool.pool_fraction_size('ceph-osd-0', fraction=0.5))
        assert half % self.MIB == 0
        assert half <= int(int(self.AVAILABLE[0]) * 0.5)

    def test_a_pool_smaller_than_a_mib_gives_zero(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(['1000'])):
            assert zpool.pool_fraction_size('ceph-osd-0') == '0'

    def test_a_failed_command_raises(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call([], rc=1)):
            with pytest.raises(RuntimeError):
                zpool.pool_fraction_size('ceph-osd-0')


# `zdb -l` on /dev/md1 right after `zpool destroy labeltest` and a
# `zpool labelclear`: no labels left, exit 2.
ZDB_NO_LABELS = [
    'failed to unpack label 0',
    'failed to unpack label 1',
    'failed to unpack label 2',
    'failed to unpack label 3',
]

# `zdb -l` on a whole-disk member of an *exported* pool. The nested
# vdev_tree repeats `guid` and carries a `path`, both of which the
# reader must ignore: only the first occurrence of the pool's own
# fields counts, and `path` is whatever the device was called when
# the pool was created.
ZDB_EXPORTED = [
    '------------------------------------',
    'LABEL 0',
    '------------------------------------',
    '    version: 5000',
    "    name: 'labeltest'",
    '    state: 1',
    '    txg: 14',
    '    pool_guid: 7894500763902571298',
    '    errata: 0',
    '    hostid: 2820233771',
    "    hostname: 'zfs.digiware.nl'",
    '    top_guid: 10051154263176393441',
    '    guid: 10051154263176393441',
    '    vdev_children: 1',
    '    vdev_tree:',
    "        type: 'disk'",
    '        id: 0',
    '        guid: 10051154263176393441',
    "        path: '/dev/md1'",
    '        whole_disk: 1',
    '        metaslab_array: 68',
    '        metaslab_shift: 24',
    '        ashift: 12',
    '        asize: 1061158912',
    '        is_log: 0',
    '        create_txg: 4',
    '    features_for_read:',
    '        com.delphix:hole_birth',
    '        com.delphix:embedded_data',
    '    labels = 0 1 2 3',
]

# `zdb -l /dev/da0`, a raidz member of the imported pool "zfsraid".
# The `path` under children[0] says /dev/da11 while `phys_path` says
# /dev/da0: FreeBSD renumbered the da* devices after the pool was
# created, which is exactly why the reader must not use `path` to
# decide which disk a label belongs to.
ZDB_ACTIVE = [
    '------------------------------------',
    'LABEL 0',
    '------------------------------------',
    '    version: 5000',
    "    name: 'zfsraid'",
    '    state: 0',
    '    txg: 28415603',
    '    pool_guid: 13337910419035150487',
    '    errata: 0',
    '    hostid: 2820233771',
    "    hostname: ''",
    '    top_guid: 1983400863982266771',
    '    guid: 9558849302862521177',
    '    vdev_children: 4',
    '    vdev_tree:',
    "        type: 'raidz'",
    '        id: 0',
    '        guid: 1983400863982266771',
    '        nparity: 2',
    '        children[0]:',
    "            type: 'disk'",
    '            id: 0',
    '            guid: 9558849302862521177',
    "            path: '/dev/da11'",
    "            phys_path: '/dev/da0'",
    '            whole_disk: 1',
    '            create_txg: 4',
    '    labels = 0 1 2 3',
]


class TestReadZfsLabels:
    """
    The reader turns `zdb -l` into the three facts a refusal needs,
    and treats anything but a clean exit as "no labels".
    """

    def call(self, out, rc=0, expect='/dev/da2'):
        def process_call(command, **kw):
            assert command == ['/usr/sbin/zdb', '-l', expect]
            return out, [], rc
        return process_call

    def test_a_clean_disk_has_no_labels(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(ZDB_NO_LABELS, rc=2)):
            assert zpool.read_zfs_labels('da2') == {}

    def test_a_nonzero_exit_is_never_a_positive(self):
        # zdb needs to open the device; a caller without the rights
        # gets an error, and that must not read as "clean".
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call([], rc=1)):
            assert zpool.read_zfs_labels('da2') == {}

    def test_an_exported_pool_is_reported_with_its_state(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(ZDB_EXPORTED, expect='/dev/md1')):
            labels = zpool.read_zfs_labels('md1')
        assert labels['name'] == 'labeltest'
        assert labels['state'] == '1'
        assert labels['state_name'] == 'exported'
        assert labels['pool_guid'] == '7894500763902571298'
        assert labels['hostname'] == 'zfs.digiware.nl'

    def test_an_active_pool_is_state_zero(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(ZDB_ACTIVE, expect='/dev/da0')):
            labels = zpool.read_zfs_labels('da0')
        assert labels['name'] == 'zfsraid'
        assert labels['state_name'] == 'active'

    def test_the_stale_paths_in_the_vdev_tree_are_ignored(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(ZDB_ACTIVE, expect='/dev/da0')):
            labels = zpool.read_zfs_labels('da0')
        assert 'path' not in labels
        assert 'phys_path' not in labels
        # The pool's own guid, not the one repeated under children[0].
        assert labels.get('guid') is None

    def test_a_dev_prefix_is_accepted(self):
        with patch('ceph_volume.util.zfs.zpool.process.call',
                   self.call(ZDB_NO_LABELS, rc=2)):
            assert zpool.read_zfs_labels('/dev/da2') == {}

    def test_every_state_has_a_hint(self):
        for name in zpool.ZFS_POOL_STATES.values():
            assert zpool.ZFS_LABEL_HINTS[name]
        assert zpool.ZFS_LABEL_HINTS['unknown']


def osd_pools(db=True, wal=False, db_imported=True, same_pool=False,
              shared=False, untagged=False):
    """
    sys_info.pools as it looks for one OSD: a block pool, and the db/wal
    pools it points at.  Pre-filling it is what get_pools() does on a
    real host, so nothing here runs a command.

    With shared=True the db pool also carries a second OSD's zvol, and
    with untagged=True a zvol this code never tagged.  Both mean the
    pool must not be destroyed to get rid of this one OSD.
    """
    db_pool = 'ceph-osd-0' if same_pool else 'ceph-osd-0-db'
    block_properties = {'type': 'block', 'osd_id': '0',
                        'osd_fsid': 'f82dade2'}
    if db:
        block_properties['db_device'] = \
            '/dev/zvol/{}/osd-db-f82dade2'.format(db_pool)
    if wal:
        block_properties['wal_device'] = \
            '/dev/zvol/ceph-osd-0-wal/osd-wal-f82dade2'
    pools = {
        'ceph-osd-0': {
            'properties': {'managed_by': 'ceph-volume-zfs', 'osd_id': '0',
                           'osd_fsid': 'f82dade2', 'type': 'block'},
            'vdevs': [{'path': '/dev/da2', 'state': 'ONLINE',
                       'vdev_type': 'disk'}],
            'zvols': [{'name': 'osd-block-f82dade2',
                       'dataset': 'ceph-osd-0/osd-block-f82dade2',
                       'properties': block_properties}],
        },
    }
    if db and db_imported and not same_pool:
        # The pool holds this OSD's own db zvol, tagged with its fsid.
        zvols = [{'name': 'osd-db-f82dade2',
                  'dataset': 'ceph-osd-0-db/osd-db-f82dade2',
                  'properties': {'type': 'db', 'osd_id': '0',
                                 'osd_fsid': 'f82dade2'}}]
        if shared:
            zvols.append({'name': 'osd-db-aa11bb22',
                          'dataset': 'ceph-osd-0-db/osd-db-aa11bb22',
                          'properties': {'type': 'db', 'osd_id': '3',
                                         'osd_fsid': 'aa11bb22'}})
        if untagged:
            zvols.append({'name': 'scratch',
                          'dataset': 'ceph-osd-0-db/scratch',
                          'properties': {}})
        pools[db_pool] = {
            'properties': {'managed_by': 'ceph-volume-zfs', 'osd_id': '0',
                           'osd_fsid': 'f82dade2', 'type': 'db'},
            'vdevs': [{'path': '/dev/nda0', 'state': 'ONLINE',
                       'vdev_type': 'disk'}],
            'zvols': zvols,
        }
    if wal:
        pools['ceph-osd-0-wal'] = {
            'properties': {'managed_by': 'ceph-volume-zfs', 'osd_id': '0',
                           'osd_fsid': 'f82dade2', 'type': 'wal'},
            'vdevs': [{'path': '/dev/nda1', 'state': 'ONLINE',
                       'vdev_type': 'disk'}],
            'zvols': [{'name': 'osd-wal-f82dade2',
                       'dataset': 'ceph-osd-0-wal/osd-wal-f82dade2',
                       'properties': {'type': 'wal', 'osd_id': '0',
                                      'osd_fsid': 'f82dade2'}}],
        }
    return pools


class TestOsdMetadataPools:
    """
    What `zap --destroy` has to say out loud: destroying the block pool
    leaves a db or wal pool behind, and that pool still carries
    ceph:osd_id, so `ceph-volume zfs list` goes on reporting an OSD
    whose block device is gone.

    And what it may advise about it, which turns on whether that pool
    holds anything besides this OSD.
    """

    def test_a_db_pool_on_its_own_disk(self):
        sys_info.pools = osd_pools()
        assert zpool.osd_metadata_pools('ceph-osd-0') == [{
            'type': 'db',
            'pool': 'ceph-osd-0-db',
            'zvol': '/dev/zvol/ceph-osd-0-db/osd-db-f82dade2',
            'dataset': 'ceph-osd-0-db/osd-db-f82dade2',
            'devices': ['/dev/nda0'],
            'shared': [],
        }]

    def test_db_and_wal_in_that_order(self):
        sys_info.pools = osd_pools(wal=True)
        found = zpool.osd_metadata_pools('ceph-osd-0')
        assert [entry['type'] for entry in found] == ['db', 'wal']
        assert found[1]['devices'] == ['/dev/nda1']
        assert found[1]['shared'] == []

    def test_another_osd_in_the_same_pool_is_named(self):
        # The case that makes "zap the disk" wrong advice: destroying
        # that pool would take OSD 3's db with it.
        sys_info.pools = osd_pools(shared=True)
        found = zpool.osd_metadata_pools('ceph-osd-0')
        assert found[0]['shared'] == ['ceph-osd-0-db/osd-db-aa11bb22']
        assert found[0]['dataset'] == 'ceph-osd-0-db/osd-db-f82dade2'

    def test_an_untagged_zvol_counts_as_somebody_elses(self):
        # Not ours and not understood: destroying the pool on a guess
        # is the error that costs data.
        sys_info.pools = osd_pools(untagged=True)
        assert zpool.osd_metadata_pools('ceph-osd-0')[0]['shared'] == \
            ['ceph-osd-0-db/scratch']

    def test_both_kinds_of_stranger_are_listed_sorted(self):
        sys_info.pools = osd_pools(shared=True, untagged=True)
        assert zpool.osd_metadata_pools('ceph-osd-0')[0]['shared'] == \
            ['ceph-osd-0-db/osd-db-aa11bb22', 'ceph-osd-0-db/scratch']

    def test_an_osd_without_metadata_devices(self):
        sys_info.pools = osd_pools(db=False)
        assert zpool.osd_metadata_pools('ceph-osd-0') == []

    def test_a_same_pool_zvol_is_not_a_sibling(self):
        # --block.db same-pool carves the db zvol out of the block pool
        # itself, so it goes with the pool being destroyed
        sys_info.pools = osd_pools(same_pool=True)
        assert zpool.osd_metadata_pools('ceph-osd-0') == []

    def test_an_exported_sibling_is_still_named(self):
        # not imported, so get_pools() has neither its vdevs nor its
        # zvols: the pool name is the part the person needs, and
        # inventing a device would be worse than saying nothing
        sys_info.pools = osd_pools(db_imported=False)
        found = zpool.osd_metadata_pools('ceph-osd-0')
        assert len(found) == 1
        assert found[0]['pool'] == 'ceph-osd-0-db'
        assert found[0]['devices'] == []

    def test_an_unknown_pool(self):
        sys_info.pools = osd_pools()
        assert zpool.osd_metadata_pools('zroot') == []

    def test_a_property_that_is_not_a_zvol_path_is_skipped(self):
        pools = osd_pools()
        pools['ceph-osd-0']['zvols'][0]['properties']['db_device'] = '/dev/nda0'
        sys_info.pools = pools
        assert zpool.osd_metadata_pools('ceph-osd-0') == []


class TestPoolOsdUsers:
    """
    osd_metadata_pools() the other way round: who lives in a db or wal
    pool, and where their block pool is.

    This is what zap needs when it is pointed at a dedicated db disk
    instead of at the block disk.  That case used to pass every check:
    the pool holds no zvol of type 'block', so the sibling lookup
    found nothing and the pool was destroyed without a word.
    """

    def test_the_osd_whose_db_lives_there(self):
        sys_info.pools = osd_pools()
        assert zpool.pool_osd_users('ceph-osd-0-db') == [{
            'osd_id': '0',
            'osd_fsid': 'f82dade2',
            'type': 'db',
            'dataset': 'ceph-osd-0-db/osd-db-f82dade2',
            'block_pool': 'ceph-osd-0',
            'block_devices': ['/dev/da2'],
        }]

    def test_a_block_pool_has_no_users(self):
        # its own zvol is of type 'block', so the check in zap stays
        # off the path it already handles
        sys_info.pools = osd_pools()
        assert zpool.pool_osd_users('ceph-osd-0') == []

    def test_every_osd_in_a_shared_pool(self):
        sys_info.pools = osd_pools(shared=True)
        users = zpool.pool_osd_users('ceph-osd-0-db')
        assert [user['osd_id'] for user in users] == ['0', '3']
        # OSD 3's block pool is not in this fixture, so it is unknown
        # rather than claimed
        assert users[1]['block_pool'] == ''
        assert users[1]['block_devices'] == []

    def test_a_block_pool_that_is_not_imported(self):
        # exported, not gone: the caller must not read the empty value
        # as permission to destroy
        pools = osd_pools()
        del pools['ceph-osd-0']
        sys_info.pools = pools
        users = zpool.pool_osd_users('ceph-osd-0-db')
        assert len(users) == 1
        assert users[0]['osd_id'] == '0'
        assert users[0]['block_pool'] == ''

    def test_an_untagged_zvol_is_not_a_user(self):
        # it has no type, so there is no OSD to protect -- the shared
        # check in osd_metadata_pools() is what covers that zvol
        pools = osd_pools(untagged=True)
        sys_info.pools = pools
        assert [user['dataset'] for user in
                zpool.pool_osd_users('ceph-osd-0-db')] == \
            ['ceph-osd-0-db/osd-db-f82dade2']

    def test_a_wal_pool(self):
        sys_info.pools = osd_pools(wal=True)
        users = zpool.pool_osd_users('ceph-osd-0-wal')
        assert len(users) == 1
        assert users[0]['type'] == 'wal'
        assert users[0]['block_pool'] == 'ceph-osd-0'

    def test_an_unknown_pool(self):
        sys_info.pools = osd_pools()
        assert zpool.pool_osd_users('zroot') == []

    def test_a_name_with_a_space_stays_one_value(self):
        # Why these fields are lists and not a string joined on a
        # space: a caller prints them inside a command it suggests,
        # and the version that joined them here had to split the
        # string again to list them, which tore such a name in two.
        pools = osd_pools()
        pools['ceph-osd-0']['vdevs'][0]['path'] = '/dev/gpt/osd disk 2'
        pools['ceph-osd-0-db']['zvols'].append({
            'name': 'odd one', 'dataset': 'ceph-osd-0-db/odd one',
            'properties': {'type': 'db', 'osd_id': '4',
                           'osd_fsid': 'cc33dd44'}})
        sys_info.pools = pools
        users = zpool.pool_osd_users('ceph-osd-0-db')
        assert users[0]['block_devices'] == ['/dev/gpt/osd disk 2']
        assert users[1]['dataset'] == 'ceph-osd-0-db/odd one'
        assert zpool.osd_metadata_pools('ceph-osd-0')[0]['shared'] == \
            ['ceph-osd-0-db/odd one']
