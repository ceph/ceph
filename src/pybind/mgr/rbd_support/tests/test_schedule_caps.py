import errno
import json
import threading

from datetime import datetime, timezone
from unittest import mock

import pytest

from rbd_support import module as rbd_support_module
from rbd_support.module import Module
from rbd_support.mirror_snapshot_schedule import ImageSpec, MirrorSnapshotScheduleHandler
from rbd_support.schedule import Interval, LevelSpec, Schedule, Schedules
from rbd_support.trash_purge_schedule import TrashPurgeScheduleHandler


POOLS = [
    {'pool': 1, 'pool_name': 'p1', 'application_metadata': {'rbd': {}}},
    {'pool': 2, 'pool_name': 'p2', 'application_metadata': {'rbd': {}}},
]
POOL_IDS = {'p1': 1, 'p2': 2}


class ConnectionShutdown(Exception):
    pass


class RBDError(Exception):
    pass


class RBDOSError(RBDError):
    pass


@pytest.fixture(autouse=True)
def exception_classes():
    # The harness replaces rados and rbd with mocks, whose attributes are not
    # exception classes; with_latest_osdmap catches these by name.
    rados = rbd_support_module.rados
    rbd = rbd_support_module.rbd
    with mock.patch.object(rados, 'ConnectionShutdown', ConnectionShutdown), \
            mock.patch.multiple(rbd, ConnectionShutdown=ConnectionShutdown,
                                Error=RBDError, OSError=RBDOSError):
        yield


def caps(*grants):
    # Each grant is (pool, namespace), None leaving that argument
    # unconstrained, as 'profile rbd pool=p1' leaves the namespace, and ''
    # standing for the default namespace only ('namespace regex "^$"'). As in
    # MgrCapGrant::validate_arguments, a grant does not match a request that
    # leaves out an argument the grant constrains.
    def is_authorized(arguments):
        def match(key, want):
            return want is None or arguments.get(key) == want
        return any(match('pool', pool) and match('namespace', namespace)
                   for pool, namespace in grants)
    return mock.Mock(side_effect=is_authorized)


def make_module(is_authorized, client_command=True):
    m = Module.__new__(Module)
    m.client_command = threading.local()
    m.client_command.active = client_command
    m.module_ready = True
    m._logger = mock.MagicMock()
    m._rados = mock.MagicMock()
    m._rados.pool_lookup.side_effect = POOL_IDS.get
    m.get = mock.Mock(side_effect={'osd_map': {'pools': POOLS},
                                   'osd_map_pools': POOLS}.get)
    m.is_authorized = is_authorized
    for name in ('mirror_snapshot_schedule', 'trash_purge_schedule'):
        handler = mock.MagicMock()
        for method in ('add_schedule', 'remove_schedule', 'list', 'status'):
            getattr(handler, method).return_value = (0, '', '')
        setattr(m, name, handler)
    return m


WRITES = [
    (Module.trash_purge_schedule_add, ('1d',), 'trash_purge_schedule', 'add_schedule'),
    (Module.trash_purge_schedule_remove, (), 'trash_purge_schedule', 'remove_schedule'),
    (Module.mirror_snapshot_schedule_add, ('1d',), 'mirror_snapshot_schedule',
     'add_schedule'),
    (Module.mirror_snapshot_schedule_remove, (), 'mirror_snapshot_schedule',
     'remove_schedule'),
]
READS = [
    (Module.trash_purge_schedule_list, 'trash_purge_schedule', 'list'),
    (Module.trash_purge_schedule_status, 'trash_purge_schedule', 'status'),
    (Module.mirror_snapshot_schedule_list, 'mirror_snapshot_schedule', 'list'),
    (Module.mirror_snapshot_schedule_status, 'mirror_snapshot_schedule', 'status'),
]


@pytest.mark.parametrize('name,parsed', [
    ('', (None, None, None)),
    ('rbd/', ('rbd', None, None)),
    ('rbd//', ('rbd', '', None)),
    ('rbd/ns/', ('rbd', 'ns', None)),
    ('rbd/image', ('rbd', None, 'image')),
    ('rbd//image', ('rbd', '', 'image')),
    ('rbd/ns/image', ('rbd', 'ns', 'image')),
])
def test_parse_name(name, parsed):
    assert LevelSpec.parse_name(name) == parsed


def test_parse_name_errors():
    with pytest.raises(ValueError):
        LevelSpec.parse_name('rbd')
    with pytest.raises(ValueError):
        LevelSpec.parse_name('rbd/ns/image', allow_image_level=False)


@pytest.mark.parametrize('func,args,handler,method', WRITES)
@pytest.mark.parametrize('level_spec,grant', [
    ('p2/', ('p1', None)),
    ('', ('p1', None)),
    ('p1/', ('p1', 'ns')),
    ('p1//', ('p1', 'ns')),
    ('p2/ns/', ('p1', 'ns')),
    ('', (None, 'ns')),
    ('p1/', ('p1', '')),
    ('p1/ns/', ('p1', '')),
    ('', ('p1', '')),
    ('', (None, '')),
    ('p1/', (None, '')),
])
def test_write_outside_caps_is_refused_before_lookup(func, args, handler, method,
                                                     level_spec, grant):
    m = make_module(caps(grant))
    r, _, err = func(m, level_spec, *args)
    assert r == -errno.EACCES
    assert err.startswith('not authorized on ') and err.endswith('; ')
    assert 'None' not in err
    m._rados.pool_lookup.assert_not_called()
    getattr(getattr(m, handler), method).assert_not_called()


@pytest.mark.parametrize('level_spec,message', [
    ('p2/', 'not authorized on pool=p2, all namespaces; '),
    ('p2//', 'not authorized on pool=p2, namespace=; '),
    ('p2/ns/', 'not authorized on pool=p2, namespace=ns; '),
    ('', 'not authorized on all pools; '),
])
def test_refusal_message(level_spec, message):
    m = make_module(caps(('p1', None)))
    assert Module.trash_purge_schedule_add(m, level_spec, '1d') == (-errno.EACCES, '', message)


@pytest.mark.parametrize('func,args,handler,method', WRITES)
@pytest.mark.parametrize('level_spec,grant', [
    ('p1/', ('p1', None)),
    ('p1//', ('p1', None)),
    ('', (None, None)),
    ('p1//', ('p1', '')),
    ('p1//', (None, '')),
])
def test_write_within_caps(func, args, handler, method, level_spec, grant):
    m = make_module(caps(grant))
    assert func(m, level_spec, *args) == (0, '', '')
    getattr(getattr(m, handler), method).assert_called_once()


@pytest.mark.parametrize('func', [Module.mirror_snapshot_schedule_add,
                                  Module.mirror_snapshot_schedule_remove])
@pytest.mark.parametrize('level_spec,grant', [
    ('p2/image', ('p1', None)),
    ('p2/ns/image', ('p1', None)),
    ('p1/image', ('p1', 'ns')),
    ('p1//image', ('p1', 'ns')),
    ('p1/other/image', ('p1', 'ns')),
    ('p1/ns/image', ('p1', '')),
])
def test_image_level_outside_caps_is_refused_before_lookup(func, level_spec, grant):
    m = make_module(caps(grant))
    r, _, _ = func(m, level_spec, '1d')
    assert r == -errno.EACCES
    m._rados.pool_lookup.assert_not_called()
    m.mirror_snapshot_schedule.add_schedule.assert_not_called()
    m.mirror_snapshot_schedule.remove_schedule.assert_not_called()


@pytest.mark.parametrize('level_spec,grant', [
    ('p1/image', ('p1', '')),
    ('p1//image', ('p1', '')),
    ('p1/image', ('p1', None)),
])
def test_image_level_within_caps_is_checked_by_namespace(level_spec, grant):
    m = make_module(caps(grant))
    with mock.patch.object(LevelSpec, 'from_name') as from_name:
        assert Module.mirror_snapshot_schedule_add(m, level_spec, '1d') == (0, '', '')
    from_name.assert_called_once()
    assert m.is_authorized.call_args[0][0] == {'pool': 'p1', 'namespace': ''}


@pytest.mark.parametrize('func,args,handler,method', WRITES)
@pytest.mark.parametrize('level_spec', ['/p2/', 'p1/../p2/', 'p2', 'p2/ns/image@snap'])
def test_malformed_level_is_refused_before_lookup(func, args, handler, method, level_spec):
    m = make_module(caps(('p1', None)))
    r, _, _ = func(m, level_spec, *args)
    assert r in (-errno.EINVAL, -errno.EACCES)
    m._rados.pool_lookup.assert_not_called()
    getattr(getattr(m, handler), method).assert_not_called()


@pytest.mark.parametrize('func,args,handler,method', WRITES)
def test_write_from_another_module_is_not_checked(func, args, handler, method):
    m = make_module(caps(), client_command=False)
    assert func(m, 'p2/', *args) == (0, '', '')
    m.is_authorized.assert_not_called()


@pytest.mark.parametrize('func,handler,method', READS)
def test_read_of_a_level_outside_caps_is_refused(func, handler, method):
    m = make_module(caps(('p1', None)))
    r, _, _ = func(m, 'p2/')
    assert r == -errno.EACCES
    m._rados.pool_lookup.assert_not_called()
    getattr(getattr(m, handler), method).assert_not_called()


@pytest.mark.parametrize('func,handler,method', READS)
def test_read_of_all_pools_is_filtered(func, handler, method):
    m = make_module(caps(('p1', None)))
    assert func(m, '') == (0, '', '')
    spec, authorized = getattr(getattr(m, handler), method).call_args[0]
    assert spec.is_global()
    assert authorized('1', None)
    assert authorized('1', 'ns')
    assert not authorized('2', None)
    assert not authorized(None, None)


@pytest.mark.parametrize('grant,expected', [
    # (pool level, default namespace, namespace ns, all pools)
    (('p1', None), (True, True, True, False)),
    (('p1', ''), (False, True, False, False)),
    ((None, ''), (False, True, False, False)),
    (('p1', 'ns'), (False, False, True, False)),
    ((None, None), (True, True, True, True)),
])
def test_read_filter_asks_pool_and_all_pools_levels_without_namespace(grant, expected):
    m = make_module(caps(grant))
    authorized = m.level_spec_filter('')
    assert (authorized('1', None), authorized('1', ''), authorized('1', 'ns'),
            authorized(None, None)) == expected


@pytest.mark.parametrize('func,handler,method', READS)
def test_read_from_another_module_is_not_filtered(func, handler, method):
    m = make_module(caps(), client_command=False)
    assert func(m, '') == (0, '', '')
    assert getattr(getattr(m, handler), method).call_args[0][1] is None


def test_handle_command_marks_the_client_command():
    m = make_module(caps(), client_command=False)
    seen = []

    def handle(inbuf, cmd):
        seen.append(m.client_command.active)
        return 0, '', ''

    with mock.patch('mgr_module.MgrModule._handle_command', side_effect=handle):
        m._handle_command('', {'prefix': 'rbd trash purge schedule list'})
    assert seen == [True]
    assert not m.client_command.active


def test_schedules_to_list_keeps_authorized_levels():
    schedules = Schedules.__new__(Schedules)
    schedules.level_specs = {}
    schedules.schedules = {}
    for spec in [LevelSpec.make_global(),
                 LevelSpec('p1/', '1', '1', None),
                 LevelSpec('p1//', '1/', '1', ''),
                 LevelSpec('p1/ns/', '1/ns', '1', 'ns'),
                 LevelSpec('p2/', '2', '2', None)]:
        schedule = Schedule(spec.name)
        schedule.add(Interval.from_string('1d'))
        schedules.level_specs[spec.id] = spec
        schedules.schedules[spec.id] = schedule

    assert sorted(schedules.to_list(LevelSpec.make_global())) == ['', '1', '1/', '1/ns', '2']
    for grant, expected in [(('p1', None), ['1', '1/', '1/ns']),
                            (('p1', 'ns'), ['1/ns']),
                            (('p1', ''), ['1/']),
                            ((None, ''), ['1/']),
                            ((None, None), ['', '1', '1/', '1/ns', '2'])]:
        m = make_module(caps(grant))
        assert sorted(schedules.to_list(LevelSpec.make_global(),
                                        m.level_spec_filter(''))) == expected, grant


def test_trash_purge_status_keeps_authorized_levels():
    handler = TrashPurgeScheduleHandler.__new__(TrashPurgeScheduleHandler)
    handler.lock = threading.Lock()
    handler.log = mock.MagicMock()
    handler.queue = {datetime(2030, 1, 1, tzinfo=timezone.utc):
                     [('1', ''), ('1', 'ns'), ('2', '')]}
    handler.pools = {'1': {'': 'p1', 'ns': 'p1'}, '2': {'': 'p2'}}
    m = make_module(caps(('p1', 'ns')))

    _, out, _ = handler.status(LevelSpec.make_global(), m.level_spec_filter(''))
    assert [(s['pool_name'], s['namespace'])
            for s in json.loads(out)['scheduled']] == [('p1', 'ns')]
    m = make_module(caps(('p1', '')))
    _, out, _ = handler.status(LevelSpec.make_global(), m.level_spec_filter(''))
    assert [(s['pool_name'], s['namespace'])
            for s in json.loads(out)['scheduled']] == [('p1', '')]
    _, out, _ = handler.status(LevelSpec.make_global())
    assert len(json.loads(out)['scheduled']) == 3


def test_mirror_snapshot_status_keeps_authorized_levels():
    handler = MirrorSnapshotScheduleHandler.__new__(MirrorSnapshotScheduleHandler)
    handler.lock = threading.Lock()
    handler.log = mock.MagicMock()
    handler.queue = {datetime(2030, 1, 1, tzinfo=timezone.utc):
                     [ImageSpec('1', '', 'a1'), ImageSpec('1', 'ns', 'b1'),
                      ImageSpec('2', '', 'c1')]}
    handler.images = {'1': {'': {'a1': 'p1/a'}, 'ns': {'b1': 'p1/ns/b'}},
                      '2': {'': {'c1': 'p2/c'}}}

    def images(grant):
        m = make_module(caps(grant))
        _, out, _ = handler.status(LevelSpec.make_global(), m.level_spec_filter(''))
        return [s['image'] for s in json.loads(out)['scheduled_images']]

    assert images(('p1', None)) == ['p1/a', 'p1/ns/b']
    assert images(('p1', 'ns')) == ['p1/ns/b']
    assert images(('p1', '')) == ['p1/a']
    assert images(('p2', None)) == ['p2/c']
    assert images((None, None)) == ['p1/a', 'p1/ns/b', 'p2/c']
    _, out, _ = handler.status(LevelSpec.make_global())
    assert len(json.loads(out)['scheduled_images']) == 3
