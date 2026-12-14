import json
from typing import Dict, List
from unittest import mock
from unittest.mock import MagicMock

from orchestrator import DaemonDescription

from cephadm.inventory import HostCache, Inventory


def _fake_mgr() -> MagicMock:
    # A plain stand-in instead of with_cephadm_module: these tests only touch
    # the cache objects.
    return MagicMock()


def _cache_with_daemons(hosts: List[str]) -> HostCache:
    cache = HostCache(_fake_mgr())
    for i, host in enumerate(hosts):
        dm: Dict[str, DaemonDescription] = {}
        for dd in [
            DaemonDescription('osd', str(2 * i), host),
            DaemonDescription('osd', str(2 * i + 1), host),
            DaemonDescription('crash', host, host),
            DaemonDescription('haproxy', f'ingress.{host}', host),
            DaemonDescription('keepalived', f'ingress.{host}', host),
        ]:
            dm[dd.name()] = dd
        cache.update_host_daemons(host, dm)
    return cache


class TestGetDaemonsByType:

    def test_results(self) -> None:
        cache = _cache_with_daemons(['host1', 'host2', 'host3'])
        assert sorted(d.name() for d in cache.get_daemons_by_type('osd')) == [
            'osd.0', 'osd.1', 'osd.2', 'osd.3', 'osd.4', 'osd.5']
        assert sorted(d.name() for d in cache.get_daemons_by_type('osd', host='host2')) == [
            'osd.2', 'osd.3']
        # a service type that maps to several daemon types
        assert sorted(str(d.daemon_type) for d in cache.get_daemons_by_type('ingress', host='host1')) == [
            'haproxy', 'keepalived']
        assert cache.get_daemons_by_type('mgr') == []

    def test_service_type_mapped_once_per_call(self) -> None:
        cache = _cache_with_daemons([f'host{i}' for i in range(20)])
        with mock.patch('cephadm.inventory.service_to_daemon_types',
                        wraps=lambda t: {'osd': ['osd']}.get(t, [])) as m:
            assert len(cache.get_daemons_by_type('osd')) == 40
        assert m.call_count == 1


def _inventory_mgr(hosts: Dict[str, dict]) -> MagicMock:
    mgr = _fake_mgr()
    mgr.get_store.side_effect = lambda k, *a: json.dumps(hosts) if k == 'inventory' else None
    mgr.offline_hosts = set()
    return mgr


HOSTS = {
    'host1': {'hostname': 'host1', 'addr': '10.0.0.1', 'labels': ['_admin'], 'status': ''},
    'host2': {'hostname': 'host2', 'addr': '10.0.0.2', 'labels': ['_no_schedule'], 'status': ''},
    'host3': {'hostname': 'host3', 'addr': '10.0.0.3', 'labels': [], 'status': 'maintenance'},
    'host4': {'hostname': 'host4', 'addr': '10.0.0.4', 'labels': [], 'status': ''},
    'host5': {'hostname': 'host5', 'addr': '10.0.0.5', 'labels': ['_no_schedule', 'x'],
              'status': 'Offline'},
}


class TestInventoryGetSpec:

    def test_matches_all_specs(self) -> None:
        mgr = _inventory_mgr(HOSTS)
        mgr.offline_hosts = {'host4'}
        inv = Inventory(mgr)
        for spec in inv.all_specs():
            one = inv.get_spec(spec.hostname)
            assert one is not None
            assert one.to_json() == spec.to_json()
            assert one.status == spec.status

    def test_unknown_or_alias_name(self) -> None:
        inv = Inventory(_inventory_mgr(HOSTS))
        inv.update_known_hostnames('host1', 'host1', 'host1.example.com')
        assert inv.get_spec('nope') is None
        # known aliases resolve through _get_stored_name() elsewhere, but
        # the list-based lookups this replaces never matched them either
        assert inv.get_spec('host1.example.com') is None


def _host_state_cache() -> HostCache:
    mgr = _inventory_mgr(HOSTS)
    mgr.offline_hosts = {'host4'}
    mgr.inventory = Inventory(mgr)
    cache = HostCache(mgr)
    # host1, host2 and host5 had a daemon refresh; host3/host4 did not
    for h in ['host1', 'host2', 'host5']:
        cache.update_host_daemons(h, {})
    return cache


class TestHostStateLookups:

    NAMES = list(HOSTS) + ['unknown', 'HOST1', 'host1.example.com', '']

    def test_matches_host_lists(self) -> None:
        cache = _host_state_cache()
        cache.mgr.inventory.update_known_hostnames('host1', 'host1', 'host1.example.com')
        unreachable = [h.hostname for h in cache.get_unreachable_hosts()]
        schedulable = [h.hostname for h in cache.get_schedulable_hosts()]
        draining = [h.hostname for h in cache.get_draining_hosts()]
        assert sorted(unreachable) == ['host3', 'host4', 'host5']
        assert sorted(schedulable) == ['host1']
        assert sorted(draining) == ['host2', 'host5']
        for name in self.NAMES:
            assert cache.is_host_unreachable(name) == (name in unreachable), name
            assert cache.is_host_schedulable(name) == (name in schedulable), name
            assert cache.is_host_draining(name) == (name in draining), name

    def test_does_not_scan_inventory(self) -> None:
        cache = _host_state_cache()
        with mock.patch.object(cache.mgr.inventory, 'all_specs',
                               side_effect=AssertionError('full inventory scan')):
            assert cache.is_host_unreachable('host3')
            assert not cache.is_host_unreachable('host1')
            assert cache.is_host_schedulable('host1')
            assert not cache.is_host_schedulable('host2')
            assert cache.is_host_draining('host2')
            assert not cache.is_host_draining('unknown')
