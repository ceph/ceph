from typing import Dict, List
from unittest import mock
from unittest.mock import MagicMock

import pytest

from ceph.deployment.drive_group import DeviceSelection, DriveGroupSpec
from ceph.deployment.inventory import Device
from ceph.deployment.service_spec import PlacementSpec
from orchestrator import DaemonDescription, HostSpec, OrchestratorError

from cephadm.services.osd import OSDService


HOSTS = [f'host{i}' for i in range(10)]


def _fake_mgr(hosts: List[str], osds_per_host: Dict[str, int]) -> MagicMock:
    # A plain stand-in instead of with_cephadm_module: only the cache
    # lookups prepare_drivegroup() makes are needed.
    mgr = MagicMock()
    mgr.cache.get_schedulable_hosts.return_value = [HostSpec(h) for h in hosts]
    mgr.cache.devices = {h: [Device(path='/dev/sdb', available=True)] for h in hosts}
    daemons = []
    osd_id = 0
    for host, n in osds_per_host.items():
        for _ in range(n):
            daemons.append(DaemonDescription('osd', str(osd_id), host, service_name='osd.dg'))
            osd_id += 1
    mgr.cache.get_daemons_by_service.return_value = daemons
    return mgr


def _spec() -> DriveGroupSpec:
    return DriveGroupSpec(service_id='dg', placement=PlacementSpec(host_pattern='*'),
                          data_devices=DeviceSelection(all=True))


class TestPrepareDrivegroup:

    def test_existing_daemons_per_host(self) -> None:
        mgr = _fake_mgr(HOSTS, {'host1': 3, 'host4': 1, 'not-matching': 2})
        with mock.patch('cephadm.services.osd.DriveSelection') as ds:
            out = OSDService(mgr).prepare_drivegroup(_spec())

        assert [h for h, _ in out] == HOSTS
        counts = {h: c.kwargs['existing_daemons'] for h, c in zip(HOSTS, ds.call_args_list)}
        assert counts == {h: {'host1': 3, 'host4': 1}.get(h, 0) for h in HOSTS}
        # the daemon cache is scanned once, not once per matching host
        assert mgr.cache.get_daemons_by_service.call_count == 1
        mgr.cache.get_daemons_by_service.assert_called_with('osd.dg')

    def test_missing_device_inventory(self) -> None:
        mgr = _fake_mgr(HOSTS, {})
        del mgr.cache.devices['host3']
        with pytest.raises(OrchestratorError, match='No inventory found for host: host3'):
            OSDService(mgr).prepare_drivegroup(_spec())

    def test_empty_device_inventory_is_not_missing(self) -> None:
        mgr = _fake_mgr(['host1'], {})
        mgr.cache.devices['host1'] = []
        with mock.patch('cephadm.services.osd.DriveSelection') as ds:
            out = OSDService(mgr).prepare_drivegroup(_spec())
        assert [h for h, _ in out] == ['host1']
        assert ds.call_args.args[1] == []

    def test_only_host(self) -> None:
        mgr = _fake_mgr(HOSTS, {'host3': 2})
        with mock.patch('cephadm.services.osd.DriveSelection') as ds:
            out = OSDService(mgr).prepare_drivegroup(_spec(), only_host='host3')
        assert [h for h, _ in out] == ['host3']
        assert ds.call_count == 1
        assert ds.call_args.kwargs['existing_daemons'] == 2

    def test_only_host_not_matching(self) -> None:
        mgr = _fake_mgr(HOSTS, {})
        with mock.patch('cephadm.services.osd.DriveSelection') as ds:
            assert OSDService(mgr).prepare_drivegroup(_spec(), only_host='other') == []
        assert ds.call_count == 0
        assert mgr.cache.get_daemons_by_service.call_count == 0


class TestGeneratePreviews:

    def test_selection_built_only_for_the_preview_host(self) -> None:
        mgr = _fake_mgr(HOSTS, {})
        mgr.cache.devices = {h: [Device(path=f'/dev/{h}', available=True)] for h in HOSTS}
        # another matching host with no device inventory yet (e.g. just
        # added) must not break the preview of this host
        del mgr.cache.devices['host7']
        svc = OSDService(mgr)
        with mock.patch('cephadm.services.osd.DriveSelection') as ds, \
                mock.patch('cephadm.services.osd.OsdIdClaims'), \
                mock.patch.object(OSDService, 'driveselection_to_ceph_volume',
                                  return_value=[]) as to_cv:
            assert svc.generate_previews([_spec()], 'host3') == []
        assert ds.call_count == 1
        assert ds.call_args.args[1][0].path == '/dev/host3'
        assert to_cv.call_count == 1
