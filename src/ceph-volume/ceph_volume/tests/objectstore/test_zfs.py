"""
Tests for the ZFS objectstore's rollback and its refusals.

_rollback_prepare() runs `zpool destroy -f` and `zpool labelclear -f`,
and both are destructive to things this plugin never made.  It is
reached from safe_prepare(), which catches every exception out of
prepare() -- including one raised by precondition_all_devices() before
anything at all has been created.  So what it may touch is exactly
what this run brought into being, and nothing else.

That matters most for labelclear: `-f` means "treat exported or
foreign devices as inactive", so on a disk holding the labels of an
exported pool it does what it says.
"""
import argparse

import pytest

from ceph_volume import conf, process
from ceph_volume.objectstore import zfs as zfs_objectstore
from ceph_volume.util import prepare as prepare_utils
from ceph_volume.util import system
from ceph_volume.objectstore.zfs import Zfs


def args(**overrides):
    values = dict(data='/dev/da2', block_db=None, block_wal=None,
                  osd_id='', osd_fsid='', dmcrypt=False,
                  objectstore='bluestore', crush_device_class=None,
                  dry_run=False, start=False, no_tmpfs=False)
    values.update(overrides)
    return argparse.Namespace(**values)


@pytest.fixture
def commands(monkeypatch):
    """
    Records every command the rollback issues.

    One function for all of them: ceph_volume.util.prepare imports the
    same process module, so patching through it would replace this and
    the calls would go unrecorded.
    """
    issued = []

    def call(command, **kw):
        issued.append(list(command))
        if command[:1] == ['ceph-authtool']:
            return ['AQBkZXk='], [], 0
        if command[:2] == ['/sbin/zpool', 'destroy']:
            return [], ["cannot open '{}': no such pool".format(command[-1])], 1
        return [], [], 0

    monkeypatch.setattr(process, 'call', call)
    monkeypatch.setattr(process, 'run', lambda c, **kw: issued.append(list(c)))
    monkeypatch.setattr(conf, 'cluster', 'ceph')
    return issued


def destructive(issued):
    return [' '.join(c) for c in issued
            if c[1:2] in (['destroy'], ['labelclear'])]


class TestRollbackTouchesOnlyWhatItCreated:

    def test_nothing_created_means_nothing_destroyed(self, commands):
        # precondition_all_devices() refused: the disk already carries
        # someone else's pool, so prepare never got as far as creating
        # anything.  Before this was tracked, the rollback labelcleared
        # both devices named on the command line.
        osd = Zfs(args=args(block_db='/dev/nda0'))
        commands.clear()
        osd._rollback_prepare()
        assert destructive(commands) == []

    def test_a_created_pool_is_destroyed_and_its_device_cleared(self, commands):
        osd = Zfs(args=args())
        osd._created_pools = ['ceph-osd-0']
        osd._touched_devices = {'/dev/da2'}
        commands.clear()
        osd._rollback_prepare()
        assert destructive(commands) == [
            '/sbin/zpool destroy -f ceph-osd-0',
            '/sbin/zpool labelclear -f /dev/da2',
        ]

    def test_a_metadata_pool_goes_before_the_block_pool(self, commands):
        osd = Zfs(args=args(block_db='/dev/nda0'))
        osd._created_pools = ['ceph-osd-0', 'ceph-osd-0-db']
        osd._touched_devices = {'/dev/da2', '/dev/nda0'}
        commands.clear()
        osd._rollback_prepare()
        assert destructive(commands) == [
            '/sbin/zpool destroy -f ceph-osd-0-db',
            '/sbin/zpool destroy -f ceph-osd-0',
            '/sbin/zpool labelclear -f /dev/da2',
            '/sbin/zpool labelclear -f /dev/nda0',
        ]

    def test_a_planned_pool_name_is_not_enough(self, commands):
        # self.pool_name is set while planning, before `zpool create`
        # runs, so a failure in between must not destroy a pool that
        # merely shares the name -- `zpool destroy -f` force-unmounts
        # active datasets and has no active-pool protection.
        osd = Zfs(args=args())
        osd.pool_name = 'ceph-osd-0'
        commands.clear()
        osd._rollback_prepare()
        assert destructive(commands) == []

    def test_the_device_path_is_not_built_twice(self, commands):
        # --data arrives as /dev/da2, so '/dev/' + it would name
        # nothing and the label would survive the rollback
        osd = Zfs(args=args())
        osd._created_pools = ['ceph-osd-0']
        osd._touched_devices = {'/dev/da2'}
        commands.clear()
        osd._rollback_prepare()
        assert '/sbin/zpool labelclear -f /dev//dev/da2' \
            not in destructive(commands)


@pytest.fixture
def pristine(monkeypatch, commands):
    """
    Every precondition check answers "this disk is free", so a test
    can fail exactly one of them and see what prepare does about it.

    It pulls in `commands` because constructing Zfs() runs
    `ceph-authtool --gen-print-key`, which is not on the PATH here.
    """
    monkeypatch.setattr(zfs_objectstore, 'get_gpart_info',
                        lambda d: {'empty': True, 'partitions': []})
    monkeypatch.setattr(zfs_objectstore, 'get_zpool_membership',
                        lambda d: {'in_pool': False, 'pool_name': None})
    monkeypatch.setattr(zfs_objectstore, 'get_mount_info',
                        lambda d, partitions=None: {'mounted': False,
                                                    'mountpoints': []})
    monkeypatch.setattr(zfs_objectstore, 'get_swap_info',
                        lambda d, partitions=None: {'active': False,
                                                    'devices': []})


EXPORTED = {'name': 'labeltest', 'state': '1', 'state_name': 'exported',
            'pool_guid': '7894500763902571298'}
ACTIVE = {'name': 'zfsraid', 'state': '0', 'state_name': 'active',
          'pool_guid': '13337910419035150487'}
DESTROYED = {'name': 'oldpool', 'state': '2', 'state_name': 'destroyed',
             'pool_guid': '42'}


class TestPreconditionDeviceReadsTheZfsLabels:
    """
    `zpool status` lists imported pools only, so a disk carrying the
    labels of an exported pool passes every other check here: no
    membership, and no partition table either, because a whole-disk
    member has none.  Without the label read, prepare went on to
    `ceph osd new` and only then hit `zpool create`'s refusal, leaving
    an OSD id taken for an OSD that never came up.
    """

    def labels(self, monkeypatch, result):
        seen = []

        def read(device):
            seen.append(device)
            return result

        monkeypatch.setattr(zfs_objectstore, 'read_zfs_labels', read)
        return seen

    def test_a_disk_without_labels_passes(self, pristine, monkeypatch):
        self.labels(monkeypatch, {})
        Zfs(args=args()).precondition_device()

    def test_an_exported_pool_is_refused(self, pristine, monkeypatch):
        self.labels(monkeypatch, EXPORTED)
        with pytest.raises(RuntimeError) as error:
            Zfs(args=args()).precondition_device()
        message = str(error.value)
        assert 'exported' in message
        assert 'labeltest' in message
        assert '7894500763902571298' in message
        # And it says what exported means, so the person knows the
        # pool is still importable rather than gone.
        assert 'imported' in message

    def test_an_active_pool_is_refused(self, pristine, monkeypatch):
        self.labels(monkeypatch, ACTIVE)
        with pytest.raises(RuntimeError) as error:
            Zfs(args=args()).precondition_device()
        assert 'active' in str(error.value)
        assert 'another host' in str(error.value)

    def test_leftovers_of_a_destroyed_pool_are_refused_too(
            self, pristine, monkeypatch):
        # Zapping these is harmless, but prepare still refuses: the
        # person asked to prepare a disk, not to clean one up.
        self.labels(monkeypatch, DESTROYED)
        with pytest.raises(RuntimeError) as error:
            Zfs(args=args()).precondition_device()
        assert 'destroyed' in str(error.value)
        assert 'Zap it first' in str(error.value)

    def test_the_named_device_is_the_one_read(self, pristine, monkeypatch):
        seen = self.labels(monkeypatch, {})
        Zfs(args=args(data='/dev/da2')).precondition_device()
        assert seen == ['da2']

    def test_zdb_is_not_run_when_a_cheaper_check_already_refused(
            self, pristine, monkeypatch):
        # The label read forks; the conditions above it do not.
        monkeypatch.setattr(zfs_objectstore, 'get_mount_info',
                            lambda d, partitions=None: {
                                'mounted': True, 'mountpoints': ['/mnt']})
        seen = self.labels(monkeypatch, EXPORTED)
        with pytest.raises(RuntimeError):
            Zfs(args=args()).precondition_device()
        assert seen == []


OSD = {
    'osd_id': '0',
    'osd_fsid': 'f82dade2-2f33-4696-baad-772345663a5c',
    'cluster_name': 'ceph',
    'block': '/dev/zvol/ceph-osd-0/osd-block-f82dade2',
    'db': None,
    'wal': None,
}


@pytest.fixture
def activatable(monkeypatch, commands, is_root):
    """
    An OSD that activate() can find, with every step after the checks
    stubbed out and recorded.  `present` is the set of device paths
    that exist, and `live` what the admin socket answers.
    """
    state = {'osd': dict(OSD), 'present': {OSD['block']}, 'live': False,
             'unlinked': 0, 'linked': []}

    monkeypatch.setattr(zfs_objectstore.zfs_zpool, 'find_osd',
                        lambda **kw: state['osd'])
    monkeypatch.setattr(zfs_objectstore.zfs_zvol, 'asok_is_live',
                        lambda path: state['live'])
    monkeypatch.setattr(zfs_objectstore.os.path, 'exists',
                        lambda path: path in state['present'])
    monkeypatch.setattr(system, 'path_is_mounted', lambda path, **kw: True)
    monkeypatch.setattr(system, 'chown', lambda path, **kw: None)
    monkeypatch.setattr(Zfs, 'unlink_bs_symlinks',
                        lambda self: state.__setitem__(
                            'unlinked', state['unlinked'] + 1))
    for name in ('link_block', 'link_db', 'link_wal'):
        monkeypatch.setattr(
            prepare_utils, name,
            lambda *a, _n=name, **kw: state['linked'].append(_n))
    return state


def primed(issued):
    return [' '.join(c) for c in issued if c[:1] == ['ceph-bluestore-tool']]


class TestActivateChecksBeforeItTouchesAnything:
    """
    Everything activate() does writes into the OSD directory: it
    mounts a tmpfs over it, removes the symlinks and re-primes it.
    Doing that to an OSD that is up pulls the directory out from
    under a running daemon.  start_osd() notices an already running
    OSD too, but it runs last -- by then the directory has been
    rebuilt.
    """

    def test_a_running_osd_is_left_alone(self, activatable, commands):
        activatable['live'] = True
        commands.clear()
        Zfs(args=args()).activate(osd_id='0')
        assert activatable['unlinked'] == 0
        assert activatable['linked'] == []
        assert primed(commands) == []

    def test_a_down_osd_is_activated(self, activatable, commands):
        commands.clear()
        Zfs(args=args()).activate(osd_id='0')
        assert activatable['unlinked'] == 1
        assert activatable['linked'] == ['link_block']
        assert len(primed(commands)) == 1

    def test_an_unknown_liveness_does_not_block_activation(
            self, activatable, commands):
        # None means "cannot tell".  Refusing on that would break
        # activate_all on any host where the probe does not work.
        activatable['live'] = None
        commands.clear()
        Zfs(args=args()).activate(osd_id='0')
        assert activatable['unlinked'] == 1

    def test_a_missing_db_device_is_refused(self, activatable, commands):
        # the db pool is its own pool and can be exported while the
        # block pool is imported
        activatable['osd']['db'] = '/dev/zvol/ceph-osd-0-db/osd-db-f82dade2'
        commands.clear()
        with pytest.raises(RuntimeError) as error:
            Zfs(args=args()).activate(osd_id='0')
        assert 'block.db' in str(error.value)
        assert '/dev/zvol/ceph-osd-0-db/osd-db-f82dade2' in str(error.value)
        assert 'zpool import' in str(error.value)
        # and it refused before rebuilding the directory
        assert activatable['unlinked'] == 0
        assert primed(commands) == []

    def test_a_missing_block_device_is_refused(self, activatable, commands):
        activatable['present'] = set()
        with pytest.raises(RuntimeError) as error:
            Zfs(args=args()).activate(osd_id='0')
        assert 'block' in str(error.value)
        assert activatable['unlinked'] == 0

    def test_the_admin_socket_is_named_per_osd(self, activatable):
        osd = Zfs(args=args())
        osd.osd_id = '7'
        conf.cluster = 'nonceph'
        assert osd._admin_socket_path() == '/var/run/ceph/nonceph-osd.7.asok'
