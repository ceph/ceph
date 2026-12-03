from typing import Dict, List
from unittest import mock
from unittest.mock import MagicMock

from orchestrator import DaemonDescription

from cephadm.inventory import HostCache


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
