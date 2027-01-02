import asyncio
import json
import errno
import logging

from contextlib import contextmanager

import pytest

from ceph.deployment.drive_group import DriveGroupSpec, DeviceSelection
from cephadm.serve import CephadmServe
from cephadm.inventory import (
    HostCacheStatus,
    ClientKeyringSpec,
    SpecDescription,
    SpecStore,
)
from cephadm.services.osd import DeviceConstraintError, OSD, OSDRemovalQueue, OsdIdClaims
from cephadm.services.nvmeof import NvmeofService
from cephadm.services.service_registry import service_registry
from cephadm.utils import SpecialHostLabels, cephadmNoImage

try:
    from typing import List, Tuple
except ImportError:
    pass
from ceph.deployment.service_spec import (
    CustomConfig,
    CustomContainerSpec,
    HostPlacementSpec,
    IscsiServiceSpec,
    MDSSpec,
    NFSServiceSpec,
    PlacementSpec,
    RGWSpec,
    ServiceSpec,
    NvmeofServiceSpec,
)
from ceph.deployment.drive_selection.selector import DriveSelection
from ceph.deployment.inventory import Devices, Device
from ceph.utils import datetime_to_str, datetime_now, str_to_datetime
from orchestrator import DaemonDescription, InventoryHost, \
    HostSpec, OrchestratorError, DaemonDescriptionStatus, OrchestratorEvent
from mgr_module import MonCommandFailed
from tests import mock
from .fixtures import wait, _run_cephadm, match_glob, with_host, \
    with_cephadm_module, with_service, make_daemons_running, async_side_effect, \
    FCM_MODULE
from cephadm.module import CephadmOrchestrator

"""
TODOs:
    There is really room for improvement here. I just quickly assembled theses tests.
    I general, everything should be testes in Teuthology as well. Reasons for
    also testing this here is the development roundtrip time.
"""


def assert_rm_daemon(cephadm: CephadmOrchestrator, prefix, host):
    dds: List[DaemonDescription] = wait(cephadm, cephadm.list_daemons(host=host))
    d_names = [dd.name() for dd in dds if dd.name().startswith(prefix)]
    assert d_names
    # there should only be one daemon (if not match_glob will throw mismatch)
    assert len(d_names) == 1

    c = cephadm.remove_daemons(d_names)
    [out] = wait(cephadm, c)
    # picking the 1st element is needed, rather than passing the list when the daemon
    # name contains '-' char. If not, the '-' is treated as a range i.e. cephadm-exporter
    # is treated like a m-e range which is invalid. rbd-mirror (d-m) and node-exporter (e-e)
    # are valid, so pass without incident! Also, match_gob acts on strings anyway!
    match_glob(out, f"Removed {d_names[0]}* from host '{host}'")


@contextmanager
def with_daemon(cephadm_module: CephadmOrchestrator, spec: ServiceSpec, host: str):
    spec.placement = PlacementSpec(hosts=[host], count=1)

    c = cephadm_module.add_daemon(spec)
    [out] = wait(cephadm_module, c)
    match_glob(out, f"Deployed {spec.service_name()}.* on host '{host}'")

    dds = cephadm_module.cache.get_daemons_by_service(spec.service_name())
    for dd in dds:
        if dd.hostname == host:
            yield dd.daemon_id
            assert_rm_daemon(cephadm_module, spec.service_name(), host)
            return

    assert False, 'Daemon not found'


@contextmanager
def with_osd_daemon(cephadm_module: CephadmOrchestrator, _run_cephadm, host: str, osd_id: int, ceph_volume_lvm_list=None):
    # OSD is in the cluster map but still down (no cephadm daemon yet). If up==1,
    # get_osd_uuid_map(only_up=True) would list it in before_osd_uuid_map and
    # deploy_osd_daemons_for_existing_osds would skip deploying the daemon.
    cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
        'osds': [
            {
                'osd': 1,
                'up_from': 0,
                'up': 0,
                'uuid': 'uuid'
            }
        ]
    })

    _run_cephadm.reset_mock(return_value=True, side_effect=True)
    if ceph_volume_lvm_list:
        _run_cephadm.side_effect = ceph_volume_lvm_list
    else:
        async def _ceph_volume_list(s, host, entity, cmd, **kwargs):
            logging.info(f'ceph-volume cmd: {cmd}')
            if 'raw' in cmd:
                return json.dumps({
                    "21a4209b-f51b-4225-81dc-d2dca5b8b2f5": {
                        "ceph_fsid": cephadm_module._cluster_fsid,
                        "device": "/dev/loop0",
                        "osd_id": 21,
                        "osd_uuid": "21a4209b-f51b-4225-81dc-d2dca5b8b2f5",
                        "type": "bluestore"
                    },
                }), '', 0
            if 'lvm' in cmd:
                return json.dumps({
                    str(osd_id): [{
                        'tags': {
                            'ceph.cluster_fsid': cephadm_module._cluster_fsid,
                            'ceph.osd_fsid': 'uuid',
                            'ceph.osdspec_affinity': '',
                        },
                        'type': 'data'
                    }]
                }), '', 0
            return '{}', '', 0

        _run_cephadm.side_effect = _ceph_volume_list

    assert cephadm_module._osd_activate(
        [host]).stdout == f"Created osd(s) 1 on host '{host}'"
    assert _run_cephadm.mock_calls == [
        mock.call(host, 'osd', 'ceph-volume',
                  ['--', '--log-level', 'info', 'lvm', 'list', '--format', 'json'],
                  no_fsid=False, error_ok=False, image='', log_output=True, use_current_daemon_image=False, timeout=None),
        mock.call(host, f'osd.{osd_id}', ['_orch', 'deploy'], [], stdin=mock.ANY, error_ok=True, use_current_daemon_image=False),
        mock.call(host, 'osd', 'ceph-volume',
                  ['--', '--log-level', 'info', 'raw', 'list', '--format', 'json'],
                  no_fsid=False, error_ok=False, image='', log_output=True, use_current_daemon_image=False, timeout=None),
    ]
    dd = cephadm_module.cache.get_daemon(f'osd.{osd_id}', host=host)
    assert dd.name() == f'osd.{osd_id}'
    yield dd
    cephadm_module._remove_daemons([(f'osd.{osd_id}', host)])


def noout_call(action: str, who: list):
    """The mon command maintenance enter/exit sends for noout."""
    return mock.call({'prefix': f'osd {action}-group', 'flags': 'noout',
                      'who': who, 'format': 'json'})


def osd_daemons(hostname: str, *osd_ids: int) -> List[DaemonDescription]:
    return [DaemonDescription(daemon_type='osd', daemon_id=str(i), hostname=hostname)
            for i in osd_ids]


@contextmanager
def maintenance_host(cephadm_module: CephadmOrchestrator, hostname: str = 'host1',
                     daemons: Tuple[str, ...] = ('osd.0',)):
    """Yield the host record and the remote and monitor command mocks."""
    cephadm_module.cache.prime_empty_host('other_host')
    cephadm_module.cache.prime_empty_host(hostname)
    for name in daemons:
        daemon_type, daemon_id = name.split('.', 1)
        cephadm_module.cache.daemons[hostname][name] = DaemonDescription(
            daemon_type=daemon_type, daemon_id=daemon_id, hostname=hostname)
    with mock.patch("cephadm.serve.CephadmServe._refresh_host_daemons", return_value=None), \
            mock.patch("cephadm.CephadmOrchestrator._host_ok_to_stop",
                       return_value=(0, 'it is okay')), \
            mock.patch("cephadm.serve.CephadmServe._run_cephadm",
                       side_effect=async_side_effect(([], ['success'], 0))) as remote, \
            mock.patch("cephadm.CephadmOrchestrator.mon_command",
                       return_value=(0, '', '')) as mon:
        cephadm_module.inventory.add_host(HostSpec(hostname))
        yield cephadm_module.inventory._inventory[hostname], remote, mon


class TestCephadm(object):

    def test_get_osd_uuid_map_includes_down_osds_when_only_up_false(self, cephadm_module):
        cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
            'osds': [
                {'osd': 0, 'up': 1, 'uuid': 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'},
                {'osd': 1, 'up': 0, 'uuid': 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'},
            ]
        })
        m = cephadm_module.get_osd_uuid_map(only_up=False)
        assert m == {
            '0': 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
            '1': 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb',
        }

    def test_get_osd_uuid_map_only_up_includes_only_up_osds(self, cephadm_module):
        cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
            'osds': [
                {'osd': 0, 'up': 1, 'uuid': 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'},
                {'osd': 1, 'up': 0, 'uuid': 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'},
            ]
        })
        m = cephadm_module.get_osd_uuid_map(only_up=True)
        assert m == {'0': 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'}

    @mock.patch('cephadm.services.osd.to_thread', new_callable=mock.AsyncMock)
    def test_deploy_osd_daemons_wait_for_latest_osdmap_failure(self, mock_to_thread, cephadm_module):
        mock_to_thread.return_value = -5
        with pytest.raises(OrchestratorError, match='wait_for_latest_osdmap failed'):
            cephadm_module.wait_async(
                cephadm_module.osd_service.deploy_osd_daemons_for_existing_osds(
                    'test',
                    DriveGroupSpec(service_type='osd', service_id=''),
                    replace_osd_ids=[]))

    def test_get_unique_name(self, cephadm_module):
        # type: (CephadmOrchestrator) -> None
        existing = [
            DaemonDescription(daemon_type='mon', daemon_id='a')
        ]
        new_mon = cephadm_module.get_unique_name('mon', 'myhost', existing)
        match_glob(new_mon, 'myhost')
        new_mgr = cephadm_module.get_unique_name('mgr', 'myhost', existing)
        match_glob(new_mgr, 'myhost.*')
        # crash (and other host daemons) keep a stable id: the short hostname
        crash_id = cephadm_module.get_unique_name(
            'crash', 'node1.example.org', [])
        assert crash_id == 'node1'

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_valid_url(self, cephadm_module):
        # Test with valid IPv4 and IPv6 urls
        test_cases = [
            ("http://192.168.100.100:9090", "prometheus multi-cluster targets updated"),  # Valid IPv4
            ("https://192.168.100.100/prometheus", "prometheus multi-cluster targets updated"),       # Valid IPv4 without port
            ("http://[2001:0db8:85a3::8a2e:0370:7334]:9090", "prometheus multi-cluster targets updated"),  # Valid IPv6 with port
            ("https://[2001:0db8:85a3::8a2e:0370:7334]/prometheus", "prometheus multi-cluster targets updated"),  # Valid IPv6 without port
        ]
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='prometheus'), CephadmOrchestrator.apply_prometheus, 'test'):
                for url, expected_output in test_cases:
                    c = cephadm_module.set_prometheus_target(url)
                    assert wait(cephadm_module, c) == expected_output

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_invalid_url(self, cephadm_module):
        # Test with invalid IPv4 and IPv6 urls
        test_cases = [
            ("https://192.168.100.100:99999", "Invalid url. Port out of range 0-65535"),  # Port out of range
            ("http://[2001:0db8:85a3::8a2e:0370:7334]:99999", "Invalid url. Port out of range 0-65535"),  # IPv6 with invalid port
            ("https://192.168.100.999:9090", "Invalid url. '192.168.100.999' does not appear to be an IPv4 or IPv6 address"),  # Invalid IPv4
            ("http://[fe80:2030:31:24]:9090", "Invalid url. 'fe80:2030:31:24' does not appear to be an IPv4 or IPv6 address")  # Invalid IPv6
        ]
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='prometheus'), CephadmOrchestrator.apply_prometheus, 'test'):
                for url, expected_output in test_cases:
                    c = cephadm_module.set_prometheus_target(url)
                    assert wait(cephadm_module, c) == expected_output

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_host(self, cephadm_module):
        assert wait(cephadm_module, cephadm_module.get_hosts()) == []
        with with_host(cephadm_module, 'test'):
            assert wait(cephadm_module, cephadm_module.get_hosts()) == [HostSpec('test', '1::4')]

            # Be careful with backward compatibility when changing things here:
            assert json.loads(cephadm_module.get_store('inventory')) == \
                {"test": {"hostname": "test", "addr": "1::4", "labels": [], "status": ""}}

            with with_host(cephadm_module, 'second', '1.2.3.5'):
                assert wait(cephadm_module, cephadm_module.get_hosts()) == [
                    HostSpec('test', '1::4'),
                    HostSpec('second', '1.2.3.5')
                ]

            assert wait(cephadm_module, cephadm_module.get_hosts()) == [HostSpec('test', '1::4')]
        assert wait(cephadm_module, cephadm_module.get_hosts()) == []

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_re_add_host_receive_loopback(self, resolve_ip, cephadm_module):
        resolve_ip.side_effect = ['192.168.122.1', '127.0.0.1', '127.0.0.1']
        assert wait(cephadm_module, cephadm_module.get_hosts()) == []
        cephadm_module._add_host(HostSpec('test', '192.168.122.1'))
        assert wait(cephadm_module, cephadm_module.get_hosts()) == [
            HostSpec('test', '192.168.122.1')]
        cephadm_module._add_host(HostSpec('test'))
        assert wait(cephadm_module, cephadm_module.get_hosts()) == [
            HostSpec('test', '192.168.122.1')]
        with pytest.raises(OrchestratorError):
            cephadm_module._add_host(HostSpec('test2'))

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_re_add_host_resets_conn_on_addr_change(self, resolve_ip, cephadm_module):
        resolve_ip.return_value = '192.168.122.1'
        cephadm_module._add_host(HostSpec('test', '192.168.122.1'))
        assert cephadm_module.inventory.get_addr('test') == '192.168.122.1'

        with mock.patch.object(cephadm_module.ssh, 'reset_con') as mock_reset:
            resolve_ip.return_value = '192.168.122.2'
            cephadm_module._add_host(HostSpec('test', '192.168.122.2'))
            mock_reset.assert_called_once_with('test')
        assert cephadm_module.inventory.get_addr('test') == '192.168.122.2'

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_re_add_host_no_reset_on_same_addr(self, resolve_ip, cephadm_module):
        resolve_ip.return_value = '192.168.122.1'
        cephadm_module._add_host(HostSpec('test', '192.168.122.1'))

        with mock.patch.object(cephadm_module.ssh, 'reset_con') as mock_reset:
            cephadm_module._add_host(HostSpec('test', '192.168.122.1'))
            mock_reset.assert_not_called()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_update_host_addr_resets_conn_before_check(self, resolve_ip, cephadm_module):
        resolve_ip.return_value = '192.168.122.1'
        cephadm_module._add_host(HostSpec('test', '192.168.122.1'))

        with mock.patch.object(cephadm_module.ssh, 'reset_con') as mock_reset:
            resolve_ip.return_value = '192.168.122.2'
            cephadm_module.update_host_addr('test', '192.168.122.2')
            mock_reset.assert_called_with('test')
            assert mock_reset.call_count == 2

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_mtu_check_fail_still_adds_host(self, resolve_ip, cephadm_module):
        """MTU probe fails → _add_host() still succeeds → host is in inventory → result contains WARNING."""
        cephadm_module.check_mtu_on_host_add = True
        resolve_ip.return_value = '192.168.122.1'

        # Add the mgr host first so ref_host is in inventory
        mgr_host = 'mgr-host'
        cephadm_module._add_host(HostSpec(mgr_host, '192.168.122.99'))

        # Mock get_active_mgr to return mgr-host
        mgr_dd = mock.MagicMock()
        mgr_dd.hostname = mgr_host

        # _run_cephadm that returns failure for check-mtu but success for everything else
        async def _run_cephadm_mtu_fail(s, host, entity, cmd, e, **kwargs):
            if cmd == 'check-mtu':
                return [''], ['ERROR: MTU validation failed'], 1
            if cmd == 'gather-facts':
                return '{}', '', 0
            return ['[]'], '', 0

        with mock.patch.object(cephadm_module, 'get_active_mgr', return_value=mgr_dd), \
             mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm_mtu_fail):
            result = cephadm_module._add_host(HostSpec('newhost', '192.168.122.2'))

        # Host was added despite the MTU failure
        assert 'newhost' in cephadm_module.inventory
        assert 'WARNING' in result
        assert 'MTU' in result

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_mtu_check_ok_no_warning(self, resolve_ip, cephadm_module):
        """MTU check passes → no warning in result."""
        cephadm_module.check_mtu_on_host_add = True
        resolve_ip.return_value = '192.168.122.1'

        mgr_host = 'mgr-host'
        cephadm_module._add_host(HostSpec(mgr_host, '192.168.122.99'))

        mgr_dd = mock.MagicMock()
        mgr_dd.hostname = mgr_host

        # _run_cephadm that returns success for check-mtu
        async def _run_cephadm_mtu_ok(s, host, entity, cmd, e, **kwargs):
            if cmd == 'check-mtu':
                return ['MTU check OK'], [''], 0
            if cmd == 'gather-facts':
                return '{}', '', 0
            return ['[]'], '', 0

        with mock.patch.object(cephadm_module, 'get_active_mgr', return_value=mgr_dd), \
             mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm_mtu_ok):
            result = cephadm_module._add_host(HostSpec('newhost', '192.168.122.2'))

        assert 'newhost' in cephadm_module.inventory
        assert 'WARNING' not in result

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_mtu_check_ssh_error_still_adds(self, resolve_ip, cephadm_module):
        """SSH error during MTU check → host added, no warning (logged at debug)."""
        cephadm_module.check_mtu_on_host_add = True
        resolve_ip.return_value = '192.168.122.1'

        mgr_host = 'mgr-host'
        cephadm_module._add_host(HostSpec(mgr_host, '192.168.122.99'))

        mgr_dd = mock.MagicMock()
        mgr_dd.hostname = mgr_host

        # _run_cephadm that raises for check-mtu
        async def _run_cephadm_mtu_ssh_err(s, host, entity, cmd, e, **kwargs):
            if cmd == 'check-mtu':
                raise Exception('SSH connection failed')
            if cmd == 'gather-facts':
                return '{}', '', 0
            return ['[]'], '', 0

        with mock.patch.object(cephadm_module, 'get_active_mgr', return_value=mgr_dd), \
             mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm_mtu_ssh_err):
            result = cephadm_module._add_host(HostSpec('newhost', '192.168.122.2'))

        assert 'newhost' in cephadm_module.inventory
        assert 'WARNING' not in result

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_mtu_check_skipped_when_host_is_mgr(self, resolve_ip, cephadm_module):
        """New host is the active mgr host → check skipped."""
        cephadm_module.check_mtu_on_host_add = True
        resolve_ip.return_value = '192.168.122.1'

        mgr_dd = mock.MagicMock()
        mgr_dd.hostname = 'newhost'  # same as the host being added

        with mock.patch.object(cephadm_module, 'get_active_mgr', return_value=mgr_dd):
            result = cephadm_module._add_host(HostSpec('newhost', '192.168.122.1'))

        assert 'newhost' in cephadm_module.inventory
        assert 'WARNING' not in result

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.utils.resolve_ip")
    def test_mtu_check_disabled_by_default(self, resolve_ip, cephadm_module):
        """check_mtu_on_host_add is off by default → check-mtu is never run."""
        resolve_ip.return_value = '192.168.122.1'
        assert cephadm_module.check_mtu_on_host_add is False

        mgr_host = 'mgr-host'
        cephadm_module._add_host(HostSpec(mgr_host, '192.168.122.99'))

        mgr_dd = mock.MagicMock()
        mgr_dd.hostname = mgr_host

        cmds = []

        async def _run_cephadm_record(s, host, entity, cmd, e, **kwargs):
            cmds.append(cmd)
            if cmd == 'check-mtu':
                return [''], ['ERROR: MTU validation failed'], 1
            if cmd == 'gather-facts':
                return '{}', '', 0
            return ['[]'], '', 0

        with mock.patch.object(cephadm_module, 'get_active_mgr', return_value=mgr_dd), \
             mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm_record):
            result = cephadm_module._add_host(HostSpec('newhost', '192.168.122.2'))

        assert 'newhost' in cephadm_module.inventory
        assert 'check-mtu' not in cmds
        assert 'WARNING' not in result

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_service_ls(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            c = cephadm_module.list_daemons(refresh=True)
            assert wait(cephadm_module, c) == []
            with with_service(cephadm_module, MDSSpec('mds', 'name', unmanaged=True)) as _, \
                    with_daemon(cephadm_module, MDSSpec('mds', 'name'), 'test') as _:

                c = cephadm_module.list_daemons()

                def remove_id_events(dd):
                    out = dd.to_json()
                    del out['daemon_id']
                    del out['events']
                    del out['daemon_name']
                    return out

                assert [remove_id_events(dd) for dd in wait(cephadm_module, c)] == [
                    {
                        'service_name': 'mds.name',
                        'daemon_type': 'mds',
                        'hostname': 'test',
                        'status': 2,
                        'status_desc': 'starting',
                        'is_active': False,
                        'ports': [],
                        'pending_daemon_config': False,
                        'user_stopped': False
                    }
                ]

                with with_service(cephadm_module, ServiceSpec('rgw', 'r.z'),
                                  CephadmOrchestrator.apply_rgw, 'test', status_running=True):
                    make_daemons_running(cephadm_module, 'mds.name')

                    c = cephadm_module.describe_service()
                    out = [dict(o.to_json()) for o in wait(cephadm_module, c)]
                    expected = [
                        {
                            'placement': {'count': 2},
                            'service_id': 'name',
                            'service_name': 'mds.name',
                            'service_type': 'mds',
                            'status': {'created': mock.ANY, 'running': 1, 'size': 2},
                            'unmanaged': True
                        },
                        {
                            'placement': {
                                'count': 1,
                                'hosts': ["test"]
                            },
                            'service_id': 'r.z',
                            'service_name': 'rgw.r.z',
                            'service_type': 'rgw',
                            'spec': {'rgw_exit_timeout_secs': 120},
                            'status': {'created': mock.ANY, 'running': 1, 'size': 1,
                                       'ports': [80]},
                        }
                    ]
                    for o in out:
                        if 'events' in o:
                            del o['events']  # delete it, as it contains a timestamp
                    assert out == expected

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_service_ls_service_type_flag(self, cephadm_module):
        with with_host(cephadm_module, 'host1'):
            with with_host(cephadm_module, 'host2'):
                with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)),
                                  CephadmOrchestrator.apply_mgr, '', status_running=True):
                    with with_service(cephadm_module, MDSSpec('mds', 'test-id', placement=PlacementSpec(count=2)),
                                      CephadmOrchestrator.apply_mds, '', status_running=True):

                        # with no service-type. Should provide info fot both services
                        c = cephadm_module.describe_service()
                        out = [dict(o.to_json()) for o in wait(cephadm_module, c)]
                        expected = [
                            {
                                'placement': {'count': 2},
                                'service_name': 'mgr',
                                'service_type': 'mgr',
                                'status': {'created': mock.ANY,
                                           'running': 2,
                                           'size': 2}
                            },
                            {
                                'placement': {'count': 2},
                                'service_id': 'test-id',
                                'service_name': 'mds.test-id',
                                'service_type': 'mds',
                                'status': {'created': mock.ANY,
                                           'running': 2,
                                           'size': 2}
                            },
                        ]

                        for o in out:
                            if 'events' in o:
                                del o['events']  # delete it, as it contains a timestamp
                        assert out == expected

                        # with service-type. Should provide info fot only mds
                        c = cephadm_module.describe_service(service_type='mds')
                        out = [dict(o.to_json()) for o in wait(cephadm_module, c)]
                        expected = [
                            {
                                'placement': {'count': 2},
                                'service_id': 'test-id',
                                'service_name': 'mds.test-id',
                                'service_type': 'mds',
                                'status': {'created': mock.ANY,
                                           'running': 2,
                                           'size': 2}
                            },
                        ]

                        for o in out:
                            if 'events' in o:
                                del o['events']  # delete it, as it contains a timestamp
                        assert out == expected

                        # service-type should not match with service names
                        c = cephadm_module.describe_service(service_type='mds.test-id')
                        out = [dict(o.to_json()) for o in wait(cephadm_module, c)]
                        assert out == []

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_device_ls(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            c = cephadm_module.get_inventory()
            assert wait(cephadm_module, c) == [InventoryHost('test')]

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm(
        json.dumps([
            dict(
                name='rgw.myrgw.foobar',
                style='cephadm',
                fsid='fsid',
                container_id='container_id',
                version='version',
                state='running',
            ),
            dict(
                name='something.foo.bar',
                style='cephadm',
                fsid='fsid',
            ),
            dict(
                name='haproxy.test.bar',
                style='cephadm',
                fsid='fsid',
            ),

        ])
    ))
    def test_list_daemons(self, cephadm_module: CephadmOrchestrator):
        cephadm_module.service_cache_timeout = 10
        with with_host(cephadm_module, 'myhost'):
            CephadmServe(cephadm_module)._refresh_host_daemons('myhost')
            dds = wait(cephadm_module, cephadm_module.list_daemons())
            assert {d.name() for d in dds} == {'rgw.myrgw.foobar', 'haproxy.test.bar'}

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm(
        json.dumps([
            dict(
                name='rgw.myrgw.running',
                style='cephadm',
                fsid='fsid',
                container_id='container_id',
                state='running',
            ),
            dict(
                name='rgw.myrgw.unknown',
                style='cephadm',
                fsid='fsid',
                container_id='container_id',
                state='unknown',
            ),
            dict(
                name='rgw.myrgw.error',
                style='cephadm',
                fsid='fsid',
                container_id='container_id',
                state='error',
            ),
        ])
    ))
    def test_unknown_state_not_error(self, cephadm_module: CephadmOrchestrator):
        # Verify that daemons with state='unknown' from cephadm ls are not
        # treated as errors and do not trigger CEPHADM_FAILED_DAEMON.
        # See https://tracker.ceph.com/issues/65728
        cephadm_module.service_cache_timeout = 10
        with with_host(cephadm_module, 'myhost'):
            CephadmServe(cephadm_module)._refresh_host_daemons('myhost')
            dds = {d.name(): d for d in wait(cephadm_module, cephadm_module.list_daemons())}
            # unknown should map to DaemonDescriptionStatus.unknown, not error
            assert dds['rgw.myrgw.unknown'].status == DaemonDescriptionStatus.unknown
            assert dds['rgw.myrgw.error'].status == DaemonDescriptionStatus.error
            assert dds['rgw.myrgw.running'].status == DaemonDescriptionStatus.running
            # only the error daemon should appear in get_error_daemons
            error_names = {d.name() for d in cephadm_module.cache.get_error_daemons()}
            assert 'rgw.myrgw.error' in error_names
            assert 'rgw.myrgw.unknown' not in error_names

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_daemon_action(self, cephadm_module: CephadmOrchestrator):
        cephadm_module.service_cache_timeout = 10
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, RGWSpec(service_id='myrgw.foobar', unmanaged=True)) as _, \
                    with_daemon(cephadm_module, RGWSpec(service_id='myrgw.foobar'), 'test') as daemon_id:

                d_name = 'rgw.' + daemon_id

                c = cephadm_module.daemon_action('redeploy', d_name)
                assert wait(cephadm_module,
                            c) == f"Scheduled to redeploy rgw.{daemon_id} on host 'test'"

                c = cephadm_module.daemon_action('start', d_name)
                assert wait(cephadm_module,
                            c) == F"Scheduled to start {d_name} on host 'test'"

                for what in ('start', 'stop', 'restart'):
                    c = cephadm_module.daemon_action(what, d_name, force=True)
                    assert wait(cephadm_module,
                                c) == F"Scheduled to {what} {d_name} on host 'test'"

                for what in ('stop', 'restart'):
                    with pytest.raises(OrchestratorError, match=f"Unable to {what} daemon {d_name}"):
                        c = cephadm_module.daemon_action(what, d_name)
                        wait(cephadm_module, c)

                # Make sure, _check_daemons does a redeploy due to monmap change:
                cephadm_module._store['_ceph_get/mon_map'] = {
                    'modified': datetime_to_str(datetime_now()),
                    'fsid': 'foobar',
                }
                cephadm_module.notify('mon_map', None)

                CephadmServe(cephadm_module)._check_daemons()

                assert cephadm_module.events.get_for_daemon(d_name) == [
                    OrchestratorEvent(mock.ANY, 'daemon', d_name, 'INFO',
                                      f"Deployed {d_name} on host \'test\'"),
                    OrchestratorEvent(mock.ANY, 'daemon', d_name, 'INFO',
                                      f"stop {d_name} from host \'test\'"),
                ]

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_daemon_action_fail(self, cephadm_module: CephadmOrchestrator):
        cephadm_module.service_cache_timeout = 10
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, RGWSpec(service_id='myrgw.foobar', unmanaged=True)) as _, \
                    with_daemon(cephadm_module, RGWSpec(service_id='myrgw.foobar'), 'test') as daemon_id:
                with mock.patch('ceph_module.BaseMgrModule._ceph_send_command') as _ceph_send_command:

                    _ceph_send_command.side_effect = Exception("myerror")

                    # Make sure, _check_daemons does a redeploy due to monmap change:
                    cephadm_module.mock_store_set('_ceph_get', 'mon_map', {
                        'modified': datetime_to_str(datetime_now()),
                        'fsid': 'foobar',
                    })
                    cephadm_module.notify('mon_map', None)

                    CephadmServe(cephadm_module)._check_daemons()

                    evs = [e.message for e in cephadm_module.events.get_for_daemon(
                        f'rgw.{daemon_id}')]

                    assert 'myerror' in ''.join(evs)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_daemon_action_event_timestamp_update(self, cephadm_module: CephadmOrchestrator):
        # Test to make sure if a new daemon event is created with the same subject
        # and message that the timestamp of the event is updated to let users know
        # when it most recently occurred.
        cephadm_module.service_cache_timeout = 10
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, RGWSpec(service_id='myrgw.foobar', unmanaged=True)) as _, \
                    with_daemon(cephadm_module, RGWSpec(service_id='myrgw.foobar'), 'test') as daemon_id:

                d_name = 'rgw.' + daemon_id

                now = str_to_datetime('2023-10-18T22:45:29.119250Z')
                with mock.patch("cephadm.inventory.datetime_now", lambda: now):
                    c = cephadm_module.daemon_action('redeploy', d_name)
                    assert wait(cephadm_module,
                                c) == f"Scheduled to redeploy rgw.{daemon_id} on host 'test'"

                    CephadmServe(cephadm_module)._check_daemons()

                d_events = cephadm_module.events.get_for_daemon(d_name)
                assert len(d_events) == 1
                assert d_events[0].created == now

                later = str_to_datetime('2023-10-18T23:46:37.119250Z')
                with mock.patch("cephadm.inventory.datetime_now", lambda: later):
                    c = cephadm_module.daemon_action('redeploy', d_name)
                    assert wait(cephadm_module,
                                c) == f"Scheduled to redeploy rgw.{daemon_id} on host 'test'"

                    CephadmServe(cephadm_module)._check_daemons()

                d_events = cephadm_module.events.get_for_daemon(d_name)
                assert len(d_events) == 1
                assert d_events[0].created == later

    @pytest.mark.parametrize(
        "action",
        [
            'start',
            'stop',
            'restart',
            'reconfig',
            'redeploy'
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch("cephadm.module.HostCache.save_host")
    def test_daemon_check(self, _save_host, cephadm_module: CephadmOrchestrator, action):
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='grafana'), CephadmOrchestrator.apply_grafana, 'test') as d_names:
                [daemon_name] = d_names

                cephadm_module._schedule_daemon_action(daemon_name, action)

                assert cephadm_module.cache.get_scheduled_daemon_action(
                    'test', daemon_name) == action

                CephadmServe(cephadm_module)._check_daemons()

                _save_host.assert_called_with('test')
                assert cephadm_module.cache.get_scheduled_daemon_action('test', daemon_name) is None

    @mock.patch(
        "cephadm.serve.CephadmServe._run_cephadm",
        _run_cephadm('{}'),
    )
    def test_schedule_forced_redeploy_stores_force(
        self, cephadm_module: CephadmOrchestrator,
    ):
        with with_host(cephadm_module, 'test'):
            with with_service(
                cephadm_module,
                ServiceSpec(service_type='grafana'),
                CephadmOrchestrator.apply_grafana,
                'test',
            ) as d_names:
                [daemon_name] = d_names

                cephadm_module._schedule_daemon_action(
                    daemon_name,
                    'redeploy',
                    force=True,
                )

                assert (
                    cephadm_module.cache.get_scheduled_daemon_action(
                        'test',
                        daemon_name,
                    )
                    == 'redeploy'
                )

                assert (
                    cephadm_module.cache
                    .get_scheduled_daemon_action_force(
                        'test',
                        daemon_name,
                    )
                    is True
                )

    @mock.patch(
        "cephadm.serve.CephadmServe._run_cephadm",
        _run_cephadm('{}'),
    )
    def test_non_force_redeploy_preserves_existing_force(
        self, cephadm_module: CephadmOrchestrator,
    ):
        with with_host(cephadm_module, 'test'):
            with with_service(
                cephadm_module,
                ServiceSpec(service_type='grafana'),
                CephadmOrchestrator.apply_grafana,
                'test',
            ) as d_names:
                [daemon_name] = d_names

                cephadm_module._schedule_daemon_action(
                    daemon_name,
                    'redeploy',
                    force=True,
                )

                assert (
                    cephadm_module.cache
                    .get_scheduled_daemon_action_force(
                        'test',
                        daemon_name,
                    )
                    is True
                )

                # A later normal redeploy request must not downgrade
                # an already-forced redeploy.
                cephadm_module._schedule_daemon_action(
                    daemon_name,
                    'redeploy',
                )

                assert (
                    cephadm_module.cache.get_scheduled_daemon_action(
                        'test',
                        daemon_name,
                    )
                    == 'redeploy'
                )

                assert (
                    cephadm_module.cache
                    .get_scheduled_daemon_action_force(
                        'test',
                        daemon_name,
                    )
                    is True
                )

    @mock.patch(
        "cephadm.serve.CephadmServe._run_cephadm",
        _run_cephadm('{}'),
    )
    def test_remove_scheduled_redeploy_clears_force(
        self,
        cephadm_module: CephadmOrchestrator,
    ):
        with with_host(cephadm_module, 'test'):
            with with_service(
                cephadm_module,
                ServiceSpec(service_type='grafana'),
                CephadmOrchestrator.apply_grafana,
                'test',
            ) as d_names:
                [daemon_name] = d_names

                cephadm_module._schedule_daemon_action(
                    daemon_name,
                    'redeploy',
                    force=True,
                )

                assert (
                    cephadm_module.cache
                    .get_scheduled_daemon_action_force(
                        'test',
                        daemon_name,
                    )
                    is True
                )

                removed = (
                    cephadm_module.cache.rm_scheduled_daemon_action(
                        'test',
                        daemon_name,
                    )
                )

                assert removed is True

                assert (
                    cephadm_module.cache.get_scheduled_daemon_action(
                        'test',
                        daemon_name,
                    )
                    is None
                )

                assert not (
                    cephadm_module.cache
                    .get_scheduled_daemon_action_force(
                        'test',
                        daemon_name,
                    )
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_osd_check_daemons_skip_when_not_ok_to_stop(
        self, _run_cephadm, cephadm_module: CephadmOrchestrator
    ):
        """_check_daemons must NOT act on an OSD that needs an autonomous
        reconfig/redeploy when the cluster reports it is not ok-to-stop.
        The action must be deferred to the next serve-loop iteration."""
        from mgr_module import HandleCommandResult
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_osd_daemon(cephadm_module, _run_cephadm, 'test', 1) as dd:
                # No scheduled action — the action will be derived autonomously
                # (extra ceph config changed → reconfig).
                assert cephadm_module.cache.get_scheduled_daemon_action(
                    'test', dd.name()) is None

                cephadm_module._set_extra_ceph_conf('[osd]\ndebug_osd=5')

                # Simulate ok-to-stop returning failure.
                with mock.patch.object(
                    cephadm_module.osd_service,
                    'ok_to_stop',
                    return_value=HandleCommandResult(
                        retval=-1, stdout='', stderr='not safe to stop osd.1'
                    ),
                ) as mock_ok_to_stop:
                    with mock.patch.object(
                        cephadm_module, '_daemon_action'
                    ) as mock_daemon_action:
                        CephadmServe(cephadm_module)._check_daemons()

                # ok-to-stop must have been checked
                mock_ok_to_stop.assert_called_once_with(['1'])
                # the daemon action must NOT have been called
                mock_daemon_action.assert_not_called()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_osd_check_daemons_proceeds_when_ok_to_stop(
        self, _run_cephadm, cephadm_module: CephadmOrchestrator
    ):
        """_check_daemons MUST act on an OSD that needs an autonomous
        reconfig/redeploy when the cluster confirms it is ok-to-stop."""
        from mgr_module import HandleCommandResult
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_osd_daemon(cephadm_module, _run_cephadm, 'test', 1) as dd:
                assert cephadm_module.cache.get_scheduled_daemon_action(
                    'test', dd.name()) is None

                cephadm_module._set_extra_ceph_conf('[osd]\ndebug_osd=5')

                # Simulate ok-to-stop returning success.
                with mock.patch.object(
                    cephadm_module.osd_service,
                    'ok_to_stop',
                    return_value=HandleCommandResult(
                        retval=0, stdout='osd.1 is safe to restart', stderr=''
                    ),
                ) as mock_ok_to_stop:
                    with mock.patch.object(
                        cephadm_module, '_daemon_action'
                    ) as mock_daemon_action:
                        CephadmServe(cephadm_module)._check_daemons()

                # ok-to-stop must have been checked
                mock_ok_to_stop.assert_called_once_with(['1'])
                # the daemon action MUST have been called
                mock_daemon_action.assert_called_once()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_osd_check_daemons_scheduled_action_skips_ok_to_stop(
        self, _run_cephadm, cephadm_module: CephadmOrchestrator
    ):
        """When a user explicitly schedules a redeploy/reconfig for an OSD via
        'ceph orch daemon redeploy osd.X', the ok-to-stop guard must NOT block
        it — the user made an explicit decision."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_osd_daemon(cephadm_module, _run_cephadm, 'test', 1) as dd:
                # Explicitly schedule a redeploy (user-initiated).
                cephadm_module._schedule_daemon_action(dd.name(), 'redeploy')
                assert cephadm_module.cache.get_scheduled_daemon_action(
                    'test', dd.name()) == 'redeploy'

                with mock.patch.object(
                    cephadm_module.osd_service,
                    'ok_to_stop',
                ) as mock_ok_to_stop:
                    with mock.patch.object(
                        cephadm_module, '_daemon_action'
                    ) as mock_daemon_action:
                        CephadmServe(cephadm_module)._check_daemons()

                # ok-to-stop must NOT have been consulted for a user-scheduled action
                mock_ok_to_stop.assert_not_called()
                # the daemon action must still have run
                mock_daemon_action.assert_called_once()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_daemon_check_extra_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):

            # Also testing deploying mons without explicit network placement
            cephadm_module.check_mon_command({
                'prefix': 'config set',
                'who': 'mon',
                'name': 'public_network',
                'value': '127.0.0.0/8'
            })

            cephadm_module.cache.update_host_networks(
                'test',
                {
                    "127.0.0.0/8": [
                        "127.0.0.1"
                    ],
                }
            )

            with with_service(cephadm_module, ServiceSpec(service_type='mon'), CephadmOrchestrator.apply_mon, 'test') as d_names:
                [daemon_name] = d_names

                cephadm_module._set_extra_ceph_conf('[mon]\nk=v')

                CephadmServe(cephadm_module)._check_daemons()

                _run_cephadm.assert_called_with(
                    'test',
                    'mon.test',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": "mon.test",
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'reconfig': True,
                        },
                        "meta": {
                            'service_name': 'mon',
                            'ports': [],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "config": "[mon]\nk=v\n[mon.test]\npublic network = 127.0.0.0/8\n",
                            "keyring": "",
                            "files": {
                                "config": "[mon.test]\npublic network = 127.0.0.0/8\n"
                            },
                        },
                    }),
                    error_ok=True,
                    use_current_daemon_image=True,
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_mon_crush_location_deployment(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            cephadm_module.check_mon_command({
                'prefix': 'config set',
                'who': 'mon',
                'name': 'public_network',
                'value': '127.0.0.0/8'
            })

            cephadm_module.cache.update_host_networks(
                'test',
                {
                    "127.0.0.0/8": [
                        "127.0.0.1"
                    ],
                }
            )

            with with_service(cephadm_module, ServiceSpec(service_type='mon', crush_locations={'test': ['datacenter=a', 'rack=2']}), CephadmOrchestrator.apply_mon, 'test'):
                _run_cephadm.assert_called_with(
                    'test',
                    'mon.test',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": "mon.test",
                        "image": '',
                        "deploy_arguments": [],
                        "params": {},
                        "meta": {
                            'service_name': 'mon',
                            'ports': [],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "config": "[mon.test]\npublic network = 127.0.0.0/8\n",
                            "keyring": "",
                            "files": {
                                "config": "[mon.test]\npublic network = 127.0.0.0/8\n",
                            },
                            "crush_location": "datacenter=a",
                        },
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_extra_container_args(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='crash', extra_container_args=['--cpus=2', '--quiet']), CephadmOrchestrator.apply_crash):
                _run_cephadm.assert_called_with(
                    'test',
                    'crash.test',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": "crash.test",
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'auth_entity': 'client.crash.test',
                            'extra_container_args': [
                                "--cpus=2",
                                "--quiet",
                            ],
                        },
                        "meta": {
                            'service_name': 'crash',
                            'ports': [],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': [
                                "--cpus=2",
                                "--quiet",
                            ],
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "config": "",
                            "keyring": "[client.crash.test]\nkey = None\n",
                        },
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_crash_fqdn_host_keyring_uses_inventory_host(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # The daemon id is the short hostname. The cephx key stays
        # client.crash.<inventory host>, which is the FQDN here.
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        host = 'node1.example.org'
        with with_host(cephadm_module, host):
            with with_service(cephadm_module, ServiceSpec(service_type='crash'), CephadmOrchestrator.apply_crash):
                deploys = [
                    call for call in _run_cephadm.call_args_list
                    if len(call.args) >= 3
                    and call.args[1] == 'crash.node1'
                    and call.args[2] == ['_orch', 'deploy']
                ]
                assert len(deploys) == 1
                assert deploys[0].args[0] == host
                payload = json.loads(deploys[0].kwargs['stdin'])
                assert payload['name'] == 'crash.node1'
                # the mgr passes the auth entity explicitly so the binary
                # does not have to work it out from the keyring text
                assert payload['params']['auth_entity'] == \
                    'client.crash.node1.example.org'
                assert payload['config_blobs']['keyring'].startswith(
                    '[client.crash.node1.example.org]\n')

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_extra_entrypoint_args(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='node-exporter',
                              extra_entrypoint_args=['--collector.textfile.directory=/var/lib/node_exporter/textfile_collector', '--some-other-arg']),
                              CephadmOrchestrator.apply_node_exporter):
                _run_cephadm.assert_called_with(
                    'test',
                    'node-exporter.test',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": "node-exporter.test",
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9100],
                            'extra_entrypoint_args': [
                                "--collector.textfile.directory=/var/lib/node_exporter/textfile_collector",
                                "--some-other-arg",
                            ],
                        },
                        "meta": {
                            'service_name': 'node-exporter',
                            'ports': [9100],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': [
                                "--collector.textfile.directory=/var/lib/node_exporter/textfile_collector",
                                "--some-other-arg",
                            ],
                        },
                        "config_blobs": {},
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_extra_entrypoint_and_container_args(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='node-exporter',
                              extra_entrypoint_args=['--collector.textfile.directory=/var/lib/node_exporter/textfile_collector', '--some-other-arg'],
                              extra_container_args=['--cpus=2', '--quiet']),
                              CephadmOrchestrator.apply_node_exporter):
                _run_cephadm.assert_called_with(
                    'test',
                    'node-exporter.test',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": "node-exporter.test",
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9100],
                            'extra_container_args': [
                                "--cpus=2",
                                "--quiet",
                            ],
                            'extra_entrypoint_args': [
                                "--collector.textfile.directory=/var/lib/node_exporter/textfile_collector",
                                "--some-other-arg",
                            ],
                        },
                        "meta": {
                            'service_name': 'node-exporter',
                            'ports': [9100],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': [
                                "--cpus=2",
                                "--quiet",
                            ],
                            'extra_entrypoint_args': [
                                "--collector.textfile.directory=/var/lib/node_exporter/textfile_collector",
                                "--some-other-arg",
                            ],
                        },
                        "config_blobs": {},
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_extra_entrypoint_and_container_args_with_spaces(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='node-exporter',
                              extra_entrypoint_args=['--entrypoint-arg-with-value value', '--some-other-arg   3'],
                              extra_container_args=['--cpus    2', '--container-arg-with-value value']),
                              CephadmOrchestrator.apply_node_exporter):
                _run_cephadm.assert_called_with(
                    'test',
                    'node-exporter.test',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": "node-exporter.test",
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9100],
                            'extra_container_args': [
                                "--cpus",
                                "2",
                                "--container-arg-with-value",
                                "value",
                            ],
                            'extra_entrypoint_args': [
                                "--entrypoint-arg-with-value",
                                "value",
                                "--some-other-arg",
                                "3",
                            ],
                        },
                        "meta": {
                            'service_name': 'node-exporter',
                            'ports': [9100],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': [
                                "--cpus    2",
                                "--container-arg-with-value value",
                            ],
                            'extra_entrypoint_args': [
                                "--entrypoint-arg-with-value value",
                                "--some-other-arg   3",
                            ],
                        },
                        "config_blobs": {},
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_custom_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        test_cert = ['-----BEGIN PRIVATE KEY-----',
                     'YSBhbGlxdXlhbSBlcmF0LCBzZWQgZGlhbSB2b2x1cHR1YS4gQXQgdmVybyBlb3Mg',
                     'ZXQgYWNjdXNhbSBldCBqdXN0byBkdW8=',
                     '-----END PRIVATE KEY-----',
                     '-----BEGIN CERTIFICATE-----',
                     'YSBhbGlxdXlhbSBlcmF0LCBzZWQgZGlhbSB2b2x1cHR1YS4gQXQgdmVybyBlb3Mg',
                     'ZXQgYWNjdXNhbSBldCBqdXN0byBkdW8=',
                     '-----END CERTIFICATE-----']
        configs = [
            CustomConfig(content='something something something',
                         mount_path='/etc/test.conf'),
            CustomConfig(content='\n'.join(test_cert), mount_path='/usr/share/grafana/thing.crt')
        ]
        tc_joined = '\n'.join(test_cert)
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='crash', custom_configs=configs), CephadmOrchestrator.apply_crash):
                _run_cephadm(
                    'test',
                    'crash.test',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": "crash.test",
                        "image": "",
                        "deploy_arguments": [],
                        "params": {},
                        "meta": {
                            "service_name": "crash",
                            "ports": [],
                            "ip": None,
                            "deployed_by": [],
                            "rank": None,
                            "rank_generation": None,
                            "extra_container_args": None,
                            "extra_entrypoint_args": None,
                        },
                        "config_blobs": {
                            "config": "",
                            "keyring": "[client.crash.test]\nkey = None\n",
                            "custom_config_files": [
                                {
                                    "content": "something something something",
                                    "mount_path": "/etc/test.conf",
                                },
                                {
                                    "content": tc_joined,
                                    "mount_path": "/usr/share/grafana/thing.crt",
                                },
                            ]
                        }
                    }),
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_daemon_check_post(self, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='grafana'), CephadmOrchestrator.apply_grafana, 'test'):

                # Make sure, _check_daemons does a redeploy due to monmap change:
                cephadm_module.mock_store_set('_ceph_get', 'mon_map', {
                    'modified': datetime_to_str(datetime_now()),
                    'fsid': 'foobar',
                })
                cephadm_module.notify('mon_map', None)
                cephadm_module.mock_store_set('_ceph_get', 'mgr_map', {
                    'modules': ['dashboard']
                })

                with mock.patch("cephadm.module.CephadmOrchestrator.mon_command") as _mon_cmd:
                    CephadmServe(cephadm_module)._check_daemons()
                    _mon_cmd.assert_any_call(
                        {'prefix': 'dashboard set-grafana-api-url', 'value': 'https://host_fqdn:3000'},
                        None)
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='prometheus'), CephadmOrchestrator.apply_prometheus, 'test'):
                with mock.patch("cephadm.module.CephadmOrchestrator.mon_command") as _mon_cmd:
                    CephadmServe(cephadm_module)._check_daemons()
                    _mon_cmd.assert_any_call(
                        {'prefix': 'dashboard set-prometheus-api-host', 'value': 'http://host_fqdn:9095'},
                        None)
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='alertmanager'), CephadmOrchestrator.apply_alertmanager, 'test'):
                with mock.patch("cephadm.module.CephadmOrchestrator.mon_command") as _mon_cmd:
                    CephadmServe(cephadm_module)._check_daemons()
                    _mon_cmd.assert_any_call(
                        {'prefix': 'dashboard set-alertmanager-api-host', 'value': 'http://host_fqdn:9093'},
                        None)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '1.2.3.4')
    def test_iscsi_post_actions(self, cephadm_module: CephadmOrchestrator):
        # https://tracker.ceph.com/issues/52866
        with with_host(cephadm_module, 'test1'):
            with with_host(cephadm_module, 'test2'):
                with with_service(cephadm_module, IscsiServiceSpec(service_id='foobar', pool='pool', placement=PlacementSpec(host_pattern='*')), CephadmOrchestrator.apply_iscsi, 'test'):

                    CephadmServe(cephadm_module)._apply_all_services()
                    assert len(cephadm_module.cache.get_daemons_by_type('iscsi')) == 2
                    for host in ['test1', 'test2']:
                        d = cephadm_module.cache.daemons[host]
                        for name, dd in d.items():
                            assert dd.pending_daemon_config is True

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_mon_add(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec(service_type='mon', unmanaged=True)):
                ps = PlacementSpec(hosts=['test:0.0.0.0=a'], count=1)
                c = cephadm_module.add_daemon(ServiceSpec('mon', placement=ps))
                assert wait(cephadm_module, c) == ["Deployed mon.a on host 'test'"]

                with pytest.raises(OrchestratorError, match="Must set public_network config option or specify a CIDR network,"):
                    ps = PlacementSpec(hosts=['test'], count=1)
                    c = cephadm_module.add_daemon(ServiceSpec('mon', placement=ps))
                    wait(cephadm_module, c)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_mgr_update(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            ps = PlacementSpec(hosts=['test:0.0.0.0=a'], count=1)
            r = CephadmServe(cephadm_module)._apply_service(ServiceSpec('mgr', placement=ps))
            assert r

            assert_rm_daemon(cephadm_module, 'mgr.a', 'test')

    @mock.patch("cephadm.module.CephadmOrchestrator.mon_command")
    def test_find_destroyed_osds(self, _mon_cmd, cephadm_module):
        dict_out = {
            "nodes": [
                {
                    "id": -1,
                    "name": "default",
                    "type": "root",
                    "type_id": 11,
                    "children": [
                        -3
                    ]
                },
                {
                    "id": -3,
                    "name": "host1",
                    "type": "host",
                    "type_id": 1,
                    "pool_weights": {},
                    "children": [
                        0
                    ]
                },
                {
                    "id": 0,
                    "device_class": "hdd",
                    "name": "osd.0",
                    "type": "osd",
                    "type_id": 0,
                    "crush_weight": 0.0243988037109375,
                    "depth": 2,
                    "pool_weights": {},
                    "exists": 1,
                    "status": "destroyed",
                    "reweight": 1,
                    "primary_affinity": 1
                }
            ],
            "stray": []
        }
        json_out = json.dumps(dict_out)
        _mon_cmd.return_value = (0, json_out, '')
        osd_claims = OsdIdClaims(cephadm_module)
        assert osd_claims.get() == {'host1': ['0']}
        assert osd_claims.filtered_by_host('host1') == ['0']
        assert osd_claims.filtered_by_host('host1.domain.com') == ['0']

    @pytest.mark.parametrize(
        "ceph_services, cephadm_daemons, strays_expected, metadata",
        # [ ([(daemon_type, daemon_id), ... ], [...], [...]), ... ]
        [
            (
                [('mds', 'a'), ('osd', '0'), ('mgr', 'x')],
                [],
                [('mds', 'a'), ('osd', '0'), ('mgr', 'x')],
                {},
            ),
            (
                [('mds', 'a'), ('osd', '0'), ('mgr', 'x')],
                [('mds', 'a'), ('osd', '0'), ('mgr', 'x')],
                [],
                {},
            ),
            (
                [('mds', 'a'), ('osd', '0'), ('mgr', 'x')],
                [('mds', 'a'), ('osd', '0')],
                [('mgr', 'x')],
                {},
            ),
            # https://tracker.ceph.com/issues/49573
            (
                [('rgw-nfs', '14649')],
                [],
                [('nfs', 'foo-rgw.host1')],
                {'14649': {'id': 'nfs.foo-rgw.host1-rgw'}},
            ),
            (
                [('rgw-nfs', '14649'), ('rgw-nfs', '14650')],
                [('nfs', 'foo-rgw.host1'), ('nfs', 'foo2.host2')],
                [],
                {'14649': {'id': 'nfs.foo-rgw.host1-rgw'}, '14650': {'id': 'nfs.foo2.host2-rgw'}},
            ),
            (
                [('rgw-nfs', '14649'), ('rgw-nfs', '14650')],
                [('nfs', 'foo-rgw.host1')],
                [('nfs', 'foo2.host2')],
                {'14649': {'id': 'nfs.foo-rgw.host1-rgw'}, '14650': {'id': 'nfs.foo2.host2-rgw'}},
            ),
            # rgw-smb test cases
            # Test 1: rgw-smb daemon matches smb daemon in cache - no stray
            (
                [('rgw-smb', '12345')],
                [('smb', 'testcluster.a')],
                [],
                {'12345': {'id': 'smb.rgw.cluster.testcluster'}},
            ),
            # Test 2: multiple rgw-smb daemons match multiple smb daemons - no strays
            (
                [('rgw-smb', '12345'), ('rgw-smb', '12346')],
                [('smb', 'cluster1.a'), ('smb', 'cluster2.b')],
                [],
                {'12345': {'id': 'smb.rgw.cluster.cluster1'}, '12346': {'id': 'smb.rgw.cluster.cluster2'}},
            ),
            # Test 3: rgw-smb daemon metadata doesn't match any smb daemon in cache - should be stray
            (
                [('rgw-smb', '12347')],
                [('smb', 'cluster1.a'), ('smb', 'cluster2.b')],
                [('rgw-smb', '12347')],
                {'12347': {'id': 'smb.rgw.cluster.nonexistent'}},
            ),
            # nfs-ganesha registers in the service map as nfs.<cephadm daemon id>
            (
                [('nfs-ganesha', 'nfs.foo.0.0.host1.abcdef')],
                [('nfs', 'foo.0.0.host1.abcdef')],
                [],
                {},
            ),
            (
                [('nfs-ganesha', 'nfs.foo.0.0.host1.abcdef'),
                 ('nfs-ganesha', 'nfs.foo.1.0.host2.ghijkl')],
                [('nfs', 'foo.0.0.host1.abcdef')],
                [('nfs', 'foo.1.0.host2.ghijkl')],
                {},
            ),
            # Newer nvmeof registers with a name that drops the pool and group,
            # so the service map id ("host1.aylryw") no longer matches the name
            # cephadm knows ("nvmeof.pool1.group1.host1.aylryw"). Matching the
            # random suffix against a known daemon keeps it from being stray.
            (
                [('nvmeof', 'host1.aylryw')],
                [('nvmeof', 'pool1.group1.host1.aylryw')],
                [],
                {},
            ),
            # A short-named nvmeof daemon whose suffix matches no known daemon
            # is still stray.
            (
                [('nvmeof', 'host1.zzzzzz')],
                [('nvmeof', 'pool1.group1.host1.aylryw')],
                [('nvmeof', 'host1.zzzzzz')],
                {},
            ),
        ]
    )
    def test_check_for_stray_daemons(
            self,
            cephadm_module,
            ceph_services,
            cephadm_daemons,
            strays_expected,
            metadata
    ):
        # mock ceph service-map
        services = []
        for service in ceph_services:
            s = {'type': service[0], 'id': service[1]}
            services.append(s)
        ls = [{'hostname': 'host1', 'services': services}]

        with mock.patch.object(cephadm_module, 'list_servers', mock.MagicMock()) as list_servers:
            list_servers.return_value = ls
            list_servers.__iter__.side_effect = ls.__iter__

            # populate cephadm daemon cache
            dm = {}
            for daemon_type, daemon_id in cephadm_daemons:
                # For SMB daemons, get based on service_name
                if daemon_type == 'smb' and '.' in daemon_id:
                    cluster_name = daemon_id.split('.')[0]
                    dd = DaemonDescription(daemon_type=daemon_type, daemon_id=daemon_id,
                                           service_name=f'smb.{cluster_name}')
                else:
                    dd = DaemonDescription(daemon_type=daemon_type, daemon_id=daemon_id)
                dm[dd.name()] = dd
            cephadm_module.cache.update_host_daemons('host1', dm)

            def get_metadata_mock(svc_type, svc_id, default):
                return metadata[svc_id]

            with mock.patch.object(cephadm_module, 'get_metadata', new_callable=lambda: get_metadata_mock):

                # test
                CephadmServe(cephadm_module)._check_for_strays()

                # verify
                strays = cephadm_module.health_checks.get('CEPHADM_STRAY_DAEMON')
                if not strays:
                    assert len(strays_expected) == 0
                else:
                    for dt, di in strays_expected:
                        name = '%s.%s' % (dt, di)
                        for detail in strays['detail']:
                            if name in detail:
                                strays['detail'].remove(detail)
                                break
                        assert name in detail
                    assert len(strays['detail']) == 0
                    assert strays['count'] == len(strays_expected)

    @mock.patch("cephadm.module.CephadmOrchestrator.mon_command")
    def test_find_destroyed_osds_cmd_failure(self, _mon_cmd, cephadm_module):
        _mon_cmd.return_value = (1, "", "fail_msg")
        with pytest.raises(OrchestratorError):
            OsdIdClaims(cephadm_module)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    @pytest.mark.parametrize('method,encrypted,tpm2', [
        ('raw', False, False),
        ('raw', True, True),
        ('lvm', True, False),
        (None, True, False),
    ])
    def test_apply_osd_encryption(
        self, _run_cephadm, cephadm_module, method, encrypted, tpm2
    ):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        spec = DriveGroupSpec(
            service_id='encrypted',
            placement=PlacementSpec(host_pattern='*'),
            data_devices=DeviceSelection(all=True),
            method=method, encrypted=encrypted, tpm2=tpm2,
        )
        with with_host(cephadm_module, 'test'):
            _run_cephadm.reset_mock()
            assert wait(cephadm_module, cephadm_module.apply([spec])) == [
                'Scheduled osd.encrypted update...']
            assert cephadm_module.spec_store['osd.encrypted'].spec == spec
            _run_cephadm.assert_not_called()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    @pytest.mark.parametrize('operation', ['apply', 'create_osds', 'create_from_spec'])
    def test_reject_raw_encryption_without_tpm2(
        self, _run_cephadm, cephadm_module, operation
    ):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        spec = DriveGroupSpec(
            service_id='encrypted',
            placement=PlacementSpec(host_pattern='*'),
            data_devices=DeviceSelection(all=True),
            method='raw', encrypted=True,
        )
        expected_error = (
            'Raw encrypted OSD deployment through cephadm requires tpm2: true. '
            'Use method: lvm for encryption without TPM2.')
        with with_host(cephadm_module, 'test'):
            _run_cephadm.reset_mock()
            with mock.patch.object(cephadm_module, '_trigger_preview_refresh') as preview:
                with pytest.raises(OrchestratorError) as error:
                    if operation == 'apply':
                        wait(cephadm_module, cephadm_module.apply(
                            [spec], continue_on_error=False))
                    elif operation == 'create_osds':
                        wait(cephadm_module, cephadm_module.create_osds(spec))
                    else:
                        cephadm_module.osd_service.create_from_spec(spec)
                assert str(error.value) == expected_error
                preview.assert_not_called()
            assert 'osd.encrypted' not in cephadm_module.spec_store
            assert 'osd.default' not in cephadm_module.spec_store
            _run_cephadm.assert_not_called()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_osd_save(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):

            spec = DriveGroupSpec(
                service_id='foo',
                placement=PlacementSpec(
                    host_pattern='*',
                ),
                data_devices=DeviceSelection(
                    all=True
                )
            )

            c = cephadm_module.apply([spec])
            assert wait(cephadm_module, c) == ['Scheduled osd.foo update...']

            inventory = Devices([
                Device(
                    '/dev/sdb',
                    available=True
                ),
            ])

            cephadm_module.cache.update_host_devices('test', inventory.devices)

            _run_cephadm.side_effect = async_side_effect((['{}'], '', 0))

            assert CephadmServe(cephadm_module)._apply_all_services() is False

            _run_cephadm.assert_any_call(
                'test', 'osd', 'ceph-volume',
                ['--config-json', '-', '--', '--log-level', 'info', 'lvm',
                    'batch', '--no-auto', '/dev/sdb', '--objectstore',
                    'bluestore', '--yes', '--no-systemd'],
                env_vars=['CEPH_VOLUME_OSDSPEC_AFFINITY=foo'], error_ok=True,
                stdin='{"config": "", "keyring": ""}')
            _run_cephadm.assert_any_call(
                'test', 'osd', 'ceph-volume', ['--', '--log-level', 'info', 'lvm', 'list', '--format', 'json'],
                image='', no_fsid=False, error_ok=False, log_output=True, use_current_daemon_image=False, timeout=None
            )
            _run_cephadm.assert_any_call(
                'test', 'osd', 'ceph-volume', ['--', '--log-level', 'info', 'raw', 'list', '--format', 'json'],
                image='', no_fsid=False, error_ok=False, log_output=True, use_current_daemon_image=False, timeout=None
            )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_osd_save_non_collocated(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):

            spec = DriveGroupSpec(
                service_id='noncollocated',
                placement=PlacementSpec(
                    hosts=['test']
                ),
                data_devices=DeviceSelection(paths=['/dev/sdb']),
                db_devices=DeviceSelection(paths=['/dev/sdc']),
                wal_devices=DeviceSelection(paths=['/dev/sdd'])
            )

            c = cephadm_module.apply([spec])
            assert wait(cephadm_module, c) == ['Scheduled osd.noncollocated update...']

            inventory = Devices([
                Device('/dev/sdb', available=True),
                Device('/dev/sdc', available=True),
                Device('/dev/sdd', available=True)
            ])

            cephadm_module.cache.update_host_devices('test', inventory.devices)

            _run_cephadm.side_effect = async_side_effect((['{}'], '', 0))

            assert CephadmServe(cephadm_module)._apply_all_services() is False

            _run_cephadm.assert_any_call(
                'test', 'osd', 'ceph-volume',
                ['--config-json', '-', '--', '--log-level', 'info', 'lvm', 'batch',
                    '--no-auto', '/dev/sdb', '--db-devices', '/dev/sdc',
                    '--wal-devices', '/dev/sdd', '--objectstore', 'bluestore',
                    '--yes', '--no-systemd'],
                env_vars=['CEPH_VOLUME_OSDSPEC_AFFINITY=noncollocated'],
                error_ok=True, stdin='{"config": "", "keyring": ""}',
            )
            _run_cephadm.assert_any_call(
                'test', 'osd', 'ceph-volume', ['--', '--log-level', 'info', 'lvm', 'list', '--format', 'json'],
                image='', no_fsid=False, error_ok=False, log_output=True, use_current_daemon_image=False, timeout=None
            )
            _run_cephadm.assert_any_call(
                'test', 'osd', 'ceph-volume', ['--', '--log-level', 'info', 'raw', 'list', '--format', 'json'],
                image='', no_fsid=False, error_ok=False, log_output=True, use_current_daemon_image=False, timeout=None
            )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_osd_fcm_reservation(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            spec = DriveGroupSpec(
                service_id='foo',
                placement=PlacementSpec(host_pattern='*'),
                data_devices=DeviceSelection(all=True),
            )
            wait(cephadm_module, cephadm_module.apply([spec]))
            cephadm_module.cache.update_host_devices(
                'test', Devices([Device('/dev/sdb', available=True)]).devices)

            cephadm_module.remote.side_effect = lambda *a, **kw: {
                'data_size_bytes': 900, 'device_bytes': 1000, 'osd_metadata': {}}
            _run_cephadm.side_effect = async_side_effect((['{}'], '', 0))

            assert CephadmServe(cephadm_module)._apply_all_services() is False

            cephadm_module.remote.assert_any_call(
                FCM_MODULE, 'get_device_constraints', 'test', '/dev/sdb')
            _run_cephadm.assert_any_call(
                'test', 'osd', 'ceph-volume',
                ['--config-json', '-', '--', '--log-level', 'info', 'lvm', 'batch',
                    '--no-auto', '/dev/sdb', '--objectstore', 'bluestore',
                    '--data-allocate-fraction', '0.9', '--yes', '--no-systemd'],
                env_vars=['CEPH_VOLUME_OSDSPEC_AFFINITY=foo'], error_ok=True,
                stdin='{"config": "", "keyring": ""}')
            # the stored spec must not be modified
            stored = cephadm_module.spec_store['osd.foo'].spec
            assert stored.data_allocate_fraction is None

    def _fraction(self, cephadm_module, devices, constraints, **spec_kwargs):
        dg = DriveGroupSpec(
            service_id='foo',
            placement=PlacementSpec(host_pattern='*'),
            data_devices=DeviceSelection(all=True),
            **spec_kwargs,
        )
        ds = DriveSelection(dg, Devices([Device(d, available=True) for d in devices]).devices)

        def remote(module, method, host, path):
            c = constraints[path]
            if isinstance(c, Exception):
                raise c
            return c

        cephadm_module.remote.side_effect = remote
        return cephadm_module.wait_async(
            cephadm_module.osd_service.get_data_allocate_fraction('test', dg, ds))

    @staticmethod
    def _fcm_calls(cephadm_module):
        # remote() is shared with other modules, only look at fcm_dedup calls
        return [c for c in cephadm_module.remote.call_args_list if c.args[:1] == (FCM_MODULE,)]

    def test_fcm_fraction_module_absent(self, cephadm_module):
        assert self._fraction(
            cephadm_module, ['/dev/sdb', '/dev/sdc'],
            {'/dev/sdb': ImportError(), '/dev/sdc': ImportError()}) is None
        # first ImportError short-circuits the remaining devices
        assert len(self._fcm_calls(cephadm_module)) == 1

    def test_fcm_fraction_skips_devices_already_hosting_an_osd(self, cephadm_module):
        dg = DriveGroupSpec(
            service_id='foo',
            placement=PlacementSpec(host_pattern='*'),
            data_devices=DeviceSelection(all=True),
        )
        disks = [
            Device('/dev/sdb', available=False, ceph_device_lvm=True),
            Device('/dev/sdc', available=True),
        ]
        ds = DriveSelection(dg, disks)
        assert [d.path for d in ds.data_devices()] == ['/dev/sdb', '/dev/sdc']
        cephadm_module.remote.side_effect = lambda m, meth, host, path: {
            'data_size_bytes': 900, 'device_bytes': 1000}
        assert cephadm_module.wait_async(
            cephadm_module.osd_service.get_data_allocate_fraction('test', dg, ds)) == 0.9
        # only the new device is reported to the module
        assert self._fcm_calls(cephadm_module) == [
            mock.call(FCM_MODULE, 'get_device_constraints', 'test', '/dev/sdc')]

    def test_fcm_fraction_only_existing_osds_is_noop(self, cephadm_module):
        dg = DriveGroupSpec(
            service_id='foo',
            placement=PlacementSpec(host_pattern='*'),
            data_devices=DeviceSelection(all=True),
        )
        ds = DriveSelection(dg, [Device('/dev/sdb', available=False, ceph_device_lvm=True)])
        assert cephadm_module.wait_async(
            cephadm_module.osd_service.get_data_allocate_fraction('test', dg, ds)) is None
        assert self._fcm_calls(cephadm_module) == []

    def test_fcm_fraction_no_fcm_devices(self, cephadm_module):
        assert self._fraction(
            cephadm_module, ['/dev/sdb'], {'/dev/sdb': None}) is None

    def test_fcm_fraction_same_for_all_devices(self, cephadm_module):
        c = {'data_size_bytes': 750, 'device_bytes': 1000}
        assert self._fraction(
            cephadm_module, ['/dev/sdb', '/dev/sdc'],
            {'/dev/sdb': c, '/dev/sdc': dict(c)}) == 0.75

    @pytest.mark.parametrize('constraints, spec_kwargs, msg', [
        ({'/dev/sdb': {'data_size_bytes': 900, 'device_bytes': 1000},
          '/dev/sdc': None}, {}, 'separate OSD specs'),
        ({'/dev/sdb': {'data_size_bytes': 900, 'device_bytes': 1000},
          '/dev/sdc': {'data_size_bytes': 800, 'device_bytes': 1000}}, {},
         'different size reservations'),
        ({'/dev/sdb': RuntimeError('boom'), '/dev/sdc': None}, {}, 'boom'),
        ({'/dev/sdb': {'device_bytes': 1000}, '/dev/sdc': None}, {}, 'Invalid fcm_dedup constraints'),
        ({'/dev/sdb': {'data_size_bytes': 0, 'device_bytes': 1000}, '/dev/sdc': None}, {},
         'Invalid fcm_dedup constraints'),
        ({'/dev/sdb': {'data_size_bytes': 1001, 'device_bytes': 1000}, '/dev/sdc': None}, {},
         'Invalid fcm_dedup constraints'),
        ({'/dev/sdb': 'junk', '/dev/sdc': None}, {}, 'Invalid fcm_dedup constraints'),
    ])
    def test_fcm_fraction_errors(self, cephadm_module, constraints, spec_kwargs, msg):
        with pytest.raises(OrchestratorError, match=msg):
            self._fraction(cephadm_module, ['/dev/sdb', '/dev/sdc'], constraints, **spec_kwargs)

    def test_fcm_fraction_repeated_probe_failure_still_refuses(self, cephadm_module):
        # fcm_dedup raises NotImplementedError for a probe failure it has already
        # reported, so the mgr does not file another crash record. It must
        # stay a refusal: returning None would mean "no constraints" and let
        # ceph-volume build the OSD over the whole device.
        for devices in (['/dev/sdb'], ['/dev/sdb', '/dev/sdc']):
            constraints = {d: NotImplementedError('repeated probe failure') for d in devices}
            with pytest.raises(DeviceConstraintError, match='repeated probe failure'):
                self._fraction(cephadm_module, devices, constraints)

    @pytest.mark.parametrize('error', [ImportError(), NameError()])
    def test_fcm_fraction_module_absent_or_without_method_means_no_constraint(
            self, cephadm_module, error):
        assert self._fraction(cephadm_module, ['/dev/sdb'], {'/dev/sdb': error}) is None

    def test_fcm_fraction_module_stops_answering_partway_refuses(self, cephadm_module):
        # Returning None here would drop the reservation /dev/sdb asked for.
        c = {'data_size_bytes': 900, 'device_bytes': 1000}
        with pytest.raises(DeviceConstraintError, match='stopped answering partway'):
            self._fraction(cephadm_module, ['/dev/sdb', '/dev/sdc'],
                           {'/dev/sdb': c, '/dev/sdc': ImportError()})

    def test_fcm_fraction_takes_the_smallest_of_near_equal_fractions(self, cephadm_module):
        # Within isclose's tolerance but not equal; the larger value could
        # eat into the reserved region of the other device.
        small = {'data_size_bytes': 900_000, 'device_bytes': 1_000_000}
        large = {'data_size_bytes': 900_001, 'device_bytes': 1_000_000}
        for order in (['/dev/sdb', '/dev/sdc'], ['/dev/sdc', '/dev/sdb']):
            constraints = {'/dev/sdb': small, '/dev/sdc': large}
            assert self._fraction(cephadm_module, order, constraints) == 0.9

    def test_fcm_fraction_data_size_equal_to_device_size_is_accepted(self, cephadm_module):
        c = {'data_size_bytes': 1000, 'device_bytes': 1000}
        assert self._fraction(cephadm_module, ['/dev/sdb'], {'/dev/sdb': c}) == 1.0

    @pytest.mark.parametrize('spec_kwargs, msg', [
        ({'method': 'raw'}, 'method: raw'),
        ({'data_allocate_fraction': 0.5}, 'data_allocate_fraction'),
        ({'osds_per_device': 2}, 'osds_per_device'),
    ])
    def test_fcm_fraction_incompatible_spec(self, cephadm_module, spec_kwargs, msg):
        c = {'data_size_bytes': 900, 'device_bytes': 1000}
        with pytest.raises(OrchestratorError, match=msg):
            self._fraction(cephadm_module, ['/dev/sdb'], {'/dev/sdb': c}, **spec_kwargs)

    # 'ceph orch daemon add osd host:data_devices=...,osds_per_device=2' hands
    # the value over as a str; DriveGroupSpec does not coerce it.
    @pytest.mark.parametrize('osds_per_device', ['2', '10'])
    def test_fcm_fraction_refuses_osds_per_device_given_as_str(
            self, cephadm_module, osds_per_device):
        c = {'data_size_bytes': 900, 'device_bytes': 1000}
        with pytest.raises(OrchestratorError, match='osds_per_device'):
            self._fraction(cephadm_module, ['/dev/sdb'], {'/dev/sdb': c},
                           osds_per_device=osds_per_device)

    def test_fcm_fraction_accepts_osds_per_device_one_given_as_str(self, cephadm_module):
        c = {'data_size_bytes': 900, 'device_bytes': 1000}
        assert self._fraction(cephadm_module, ['/dev/sdb'], {'/dev/sdb': c},
                              osds_per_device='1') == 0.9

    def test_fcm_fraction_refuses_non_numeric_osds_per_device(self, cephadm_module):
        c = {'data_size_bytes': 900, 'device_bytes': 1000}
        with pytest.raises(OrchestratorError, match='osds_per_device'):
            self._fraction(cephadm_module, ['/dev/sdb'], {'/dev/sdb': c},
                           osds_per_device='two')

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_osd_fcm_constraint_error_is_surfaced(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            spec = DriveGroupSpec(
                service_id='foo',
                placement=PlacementSpec(host_pattern='*'),
                data_devices=DeviceSelection(all=True),
                data_allocate_fraction=0.5,
            )
            wait(cephadm_module, cephadm_module.apply([spec]))
            cephadm_module.cache.update_host_devices(
                'test', Devices([Device('/dev/sdb', available=True)]).devices)
            cephadm_module.remote.side_effect = lambda *a, **kw: {
                'data_size_bytes': 900, 'device_bytes': 1000}
            _run_cephadm.reset_mock()
            _run_cephadm.side_effect = async_side_effect((['{}'], '', 0))

            assert CephadmServe(cephadm_module)._apply_all_services() is False

            check = cephadm_module.health_checks.get('CEPHADM_APPLY_SPEC_FAIL')
            assert check is not None
            assert 'osd.foo' in check['summary']
            assert any('test:' in d and 'data_allocate_fraction' in d for d in check['detail'])
            # no ceph-volume command ran, and the host stays eligible for a retry
            assert not any('batch' in str(c) for c in _run_cephadm.mock_calls)
            assert 'osd.foo' not in cephadm_module.cache.osdspec_last_applied.get('test', {})
            assert cephadm_module.cache.osdspec_needs_apply('test', spec)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_get_nvme_device_info_returns_what_the_binary_reported(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        described = {
            'device': '/dev/nvme0n1', 'pci_vendor': '0x1014',
            'pci_device': '0x0634', 'nsid': 1,
            'identify_controller': 'ab' * 4096,
            'identify_namespace': 'cd' * 4096,
        }
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            _run_cephadm.side_effect = async_side_effect(
                ([json.dumps(described)], '', 0))
            assert wait(cephadm_module, cephadm_module.get_nvme_device_info(
                'test', '/dev/nvme0n1')) == described

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_get_nvme_device_info_invokes_nvme_info_without_an_fsid(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect((['{}'], '', 0))
        with with_host(cephadm_module, 'test'):
            _run_cephadm.reset_mock()
            _run_cephadm.side_effect = async_side_effect((['{}'], '', 0))
            wait(cephadm_module, cephadm_module.get_nvme_device_info(
                'test', '/dev/nvme1n2'))
        call = next(c for c in _run_cephadm.mock_calls if 'nvme-info' in str(c))
        assert call.args[2] == 'nvme-info'
        assert call.args[3] == ['--device', '/dev/nvme1n2']
        assert call.kwargs['no_fsid'] is True

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_get_nvme_device_info_surfaces_unparseable_output(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # A caller decides what a drive is from the Identify data, so a probe
        # that could not be read has to raise rather than return something the
        # caller might take as a definite answer about the hardware.
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            _run_cephadm.side_effect = async_side_effect((['not json'], '', 0))
            with pytest.raises(OrchestratorError):
                wait(cephadm_module, cephadm_module.get_nvme_device_info(
                    'test', '/dev/nvme0n1'))

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_get_nvme_device_info_surfaces_a_non_zero_exit(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            _run_cephadm.side_effect = async_side_effect(([''], 'not a namespace', 1))
            with pytest.raises(OrchestratorError):
                wait(cephadm_module, cephadm_module.get_nvme_device_info(
                    'test', '/dev/sda'))

    def test_create_osds_rejects_fcm_constraint_error_before_saving_spec(self, cephadm_module):
        with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}')):
            with mock.patch.object(CephadmOrchestrator, 'validate_device', return_value=''):
                with with_host(cephadm_module, 'test'):
                    cephadm_module.cache.update_host_devices(
                        'test', Devices([Device('/dev/sdb', available=True)]).devices)
                    cephadm_module.remote.side_effect = lambda *a, **kw: {
                        'data_size_bytes': 900, 'device_bytes': 1000}
                    dg = DriveGroupSpec(
                        placement=PlacementSpec(host_pattern='test'),
                        data_devices=DeviceSelection(paths=['/dev/sdb']),
                        osds_per_device=2,
                    )
                    with mock.patch.object(
                            cephadm_module.osd_service, 'create_from_spec') as create:
                        with pytest.raises(OrchestratorError, match='osds_per_device'):
                            wait(cephadm_module, cephadm_module.create_osds(dg))
                    create.assert_not_called()
                    assert 'osd.default' not in cephadm_module.spec_store.all_specs

    def test_create_osds_checks_constraints_only_for_the_host_it_creates_on(self, cephadm_module):
        with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}')):
            with mock.patch.object(CephadmOrchestrator, 'validate_device', return_value=''):
                with with_host(cephadm_module, 'test'), with_host(cephadm_module, 'test2'):
                    for host in ('test', 'test2'):
                        cephadm_module.cache.update_host_devices(
                            host, Devices([Device('/dev/sdb', available=True)]).devices)
                    cephadm_module.remote.side_effect = lambda *a, **kw: None
                    dg = DriveGroupSpec(
                        placement=PlacementSpec(host_pattern='*'),
                        data_devices=DeviceSelection(paths=['/dev/sdb']),
                    )
                    with mock.patch.object(
                            cephadm_module.osd_service, 'create_from_spec',
                            return_value='ok'):
                        with mock.patch.object(CephadmOrchestrator, 'create_osd_default_spec'):
                            wait(cephadm_module, cephadm_module.create_osds(dg))
                    hosts = {c.args[2] for c in self._fcm_calls(cephadm_module)}
                    assert len(hosts) == 1

    def test_create_osds_without_fcm_module_is_unchanged(self, cephadm_module):
        with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}')):
            with mock.patch.object(CephadmOrchestrator, 'validate_device', return_value=''):
                with with_host(cephadm_module, 'test'):
                    dg = DriveGroupSpec(
                        placement=PlacementSpec(host_pattern='test'),
                        data_devices=DeviceSelection(paths=['/dev/sdb']),
                        osds_per_device=2,
                    )
                    with mock.patch.object(
                            cephadm_module.osd_service, 'create_from_spec',
                            return_value='ok') as create:
                        with mock.patch.object(CephadmOrchestrator, 'create_osd_default_spec'):
                            assert wait(cephadm_module, cephadm_module.create_osds(dg)) == 'ok'
                    create.assert_called_once()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch('cephadm.services.osd.OSDService._run_ceph_volume_command')
    def test_generate_previews_ignores_fcm(self, _run_cv_cmd, cephadm_module):
        # previews must not consult the fcm module
        _run_cv_cmd.side_effect = async_side_effect((['{}'], '', 0))
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(placement=PlacementSpec(host_pattern='test'),
                                data_devices=DeviceSelection(paths=['/dev/sdb']),
                                service_id='foo')
            cephadm_module.cache.update_host_devices(
                'test', Devices([Device('/dev/sdb', available=True)]).devices)
            cephadm_module.osd_service.generate_previews([dg], 'test')
            assert not any(c.args[:1] == (FCM_MODULE,)
                           for c in cephadm_module.remote.call_args_list)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch("cephadm.module.SpecStore.save")
    def test_apply_osd_save_placement(self, _save_spec, cephadm_module):
        with with_host(cephadm_module, 'test'):
            json_spec = {'service_type': 'osd', 'placement': {'host_pattern': 'test'},
                         'service_id': 'foo', 'data_devices': {'all': True}}
            spec = ServiceSpec.from_json(json_spec)
            assert isinstance(spec, DriveGroupSpec)
            c = cephadm_module.apply([spec])
            assert wait(cephadm_module, c) == ['Scheduled osd.foo update...']
            _save_spec.assert_called_with(spec)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_validate_device_path_only_spec_allows_paths_missing_from_cache(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.update_host_devices('test', [
                Device('/dev/vdj', available=True),
            ])
            dg = DriveGroupSpec(
                placement=PlacementSpec(host_pattern='test'),
                data_devices=DeviceSelection(paths=['/dev/test/lv1']),
                db_devices=DeviceSelection(paths=['/dev/vdj']),
            )
            assert cephadm_module.validate_device('test', dg) == ""

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_validate_device_path_only_unknown_path_allowed(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.update_host_devices('test', [
                Device('/dev/sda', available=True),
            ])
            dg = DriveGroupSpec(
                placement=PlacementSpec(host_pattern='test'),
                data_devices=DeviceSelection(paths=['/dev/not-in-cache']),
            )
            assert cephadm_module.validate_device('test', dg) == ""

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_validate_device_rejects_path_in_cache_but_unavailable(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.update_host_devices('test', [
                Device('/dev/sdb', available=False, rejected_reasons=['Has a File System']),
            ])
            dg = DriveGroupSpec(
                placement=PlacementSpec(host_pattern='test'),
                data_devices=DeviceSelection(paths=['/dev/sdb']),
            )
            out = cephadm_module.validate_device('test', dg)
            assert 'unavailable' in out

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_validate_device_rejects_empty_path(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.update_host_devices('test', [
                Device('/dev/sda', available=True),
            ])
            dg = DriveGroupSpec(
                placement=PlacementSpec(host_pattern='test'),
                data_devices=DeviceSelection(paths=['']),
            )
            out = cephadm_module.validate_device('test', dg)
            assert 'empty' in out.lower()

    def test_create_osd_default_spec_includes_db_wal_journal(self, cephadm_module):
        with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}')):
            with mock.patch("cephadm.module.CephadmOrchestrator.apply") as mock_apply:
                with with_host(cephadm_module, 'test'):
                    dg = DriveGroupSpec(
                        placement=PlacementSpec(host_pattern='test'),
                        data_devices=DeviceSelection(paths=['/dev/lv1']),
                        db_devices=DeviceSelection(paths=['/dev/vdk']),
                        wal_devices=DeviceSelection(paths=['/dev/vdw']),
                        journal_devices=DeviceSelection(paths=['/dev/sdz']),
                        service_id='default',
                    )
                    cephadm_module.create_osd_default_spec(dg)
                    saved = cephadm_module.spec_store.all_specs['osd.default']
                    assert [d.path for d in saved.data_devices.paths] == ['/dev/lv1']
                    assert [d.path for d in saved.db_devices.paths] == ['/dev/vdk']
                    assert [d.path for d in saved.wal_devices.paths] == ['/dev/vdw']
                    assert [d.path for d in saved.journal_devices.paths] == ['/dev/sdz']
                    mock_apply.assert_called_once()

    def test_create_osd_default_spec_preserves_data_crush_device_class(self, cephadm_module):
        with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}')):
            with mock.patch("cephadm.module.CephadmOrchestrator.apply") as mock_apply:
                with with_host(cephadm_module, 'test'):
                    dg = DriveGroupSpec(
                        placement=PlacementSpec(host_pattern='test'),
                        data_devices=DeviceSelection(paths=[
                            {'path': '/dev/sdb', 'crush_device_class': 'ssd'},
                        ]),
                        service_id='default',
                    )
                    cephadm_module.create_osd_default_spec(dg)
                    saved = cephadm_module.spec_store.all_specs['osd.default']
                    assert saved.data_devices.paths[0].path == '/dev/sdb'
                    assert saved.data_devices.paths[0].crush_device_class == 'ssd'
                    mock_apply.assert_called_once()

    def test_create_osds_skips_default_spec_when_osd_default_exists(self, cephadm_module):
        with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}')):
            with mock.patch.object(CephadmOrchestrator, 'validate_device', return_value=''):
                with mock.patch.object(
                        CephadmOrchestrator, 'create_osd_default_spec') as mock_create_default:
                    with with_host(cephadm_module, 'test'):
                        cephadm_module.spec_store._specs['osd.default'] = DriveGroupSpec(
                            service_id='default',
                            placement=PlacementSpec(host_pattern='*'),
                            data_devices=DeviceSelection(all=True),
                        )
                        dg = DriveGroupSpec(
                            placement=PlacementSpec(host_pattern='test'),
                            data_devices=DeviceSelection(paths=['/dev/foo']),
                            db_devices=DeviceSelection(paths=['/dev/bar']),
                        )
                        with mock.patch.object(
                                cephadm_module.osd_service, 'create_from_spec',
                                return_value='ok'):
                            out = wait(cephadm_module, cephadm_module.create_osds(dg))
                        mock_create_default.assert_not_called()
                        assert out == 'ok'

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_create_osds(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(placement=PlacementSpec(host_pattern='test'),
                                data_devices=DeviceSelection(paths=['']))
            c = cephadm_module.create_osds(dg)
            out = wait(cephadm_module, c)
            assert "Error: Device path is empty." in out
            bad_dg = DriveGroupSpec(placement=PlacementSpec(host_pattern='invalid_host'),
                                    data_devices=DeviceSelection(paths=['']))
            c = cephadm_module.create_osds(bad_dg)
            out = wait(cephadm_module, c)
            assert "Invalid 'host:device' spec: host not found in cluster" in out

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_create_noncollocated_osd(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(placement=PlacementSpec(host_pattern='test'),
                                data_devices=DeviceSelection(paths=['']))
            c = cephadm_module.create_osds(dg)
            out = wait(cephadm_module, c)
            assert "Error: Device path is empty." in out

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch('cephadm.services.osd.OSDService._run_ceph_volume_command')
    @mock.patch('cephadm.services.osd.OSDService.driveselection_to_ceph_volume')
    @mock.patch('cephadm.services.osd.OsdIdClaims.refresh', lambda _: None)
    @mock.patch('cephadm.services.osd.OsdIdClaims.get', lambda _: {})
    @mock.patch('cephadm.inventory.HostCache.get_daemons_by_service')
    def test_limit_not_reached(self, _get_daemons_by_service, d_to_cv, _run_cv_cmd, cephadm_module):
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(placement=PlacementSpec(host_pattern='test'),
                                data_devices=DeviceSelection(limit=5, rotational=1),
                                service_id='not_enough')

            disks_found = [
                '[{"data": "/dev/vdb", "data_size": "50.00 GB", "encryption": "None"}, {"data": "/dev/vdc", "data_size": "50.00 GB", "encryption": "None"}]']
            d_to_cv.return_value = 'foo'
            _run_cv_cmd.side_effect = async_side_effect((disks_found, '', 0))
            _get_daemons_by_service.return_value = [DaemonDescription(daemon_type='osd', hostname='test', service_name='not_enough')]
            preview = cephadm_module.osd_service.generate_previews([dg], 'test')

            for osd in preview:
                assert 'notes' in osd
                assert osd['notes'] == [
                    ('NOTE: Did not find enough disks matching filter on host test to reach '
                     'data device limit\n(New Devices: 2 | Existing Matching Daemons: 1 | Limit: 5)')]

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_prepare_drivegroup(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(placement=PlacementSpec(host_pattern='test'),
                                data_devices=DeviceSelection(paths=['']))
            out = cephadm_module.osd_service.prepare_drivegroup(dg)
            assert len(out) == 1
            f1 = out[0]
            assert f1[0] == 'test'
            assert isinstance(f1[1], DriveSelection)

    @pytest.mark.parametrize(
        "devices, preview, exp_commands",
        [
            # no preview and only one disk, prepare is used due the hack that is in place.
            (['/dev/sda'], False, ["lvm batch --no-auto /dev/sda --objectstore bluestore --yes --no-systemd"]),
            # no preview and multiple disks, uses batch
            (['/dev/sda', '/dev/sdb'], False,
             ["CEPH_VOLUME_OSDSPEC_AFFINITY=test.spec lvm batch --no-auto /dev/sda /dev/sdb --objectstore bluestore --yes --no-systemd"]),
            # preview and only one disk needs to use batch again to generate the preview
            (['/dev/sda'], True, ["lvm batch --no-auto /dev/sda --objectstore bluestore --yes --no-systemd --report --format json"]),
            # preview and multiple disks work the same
            (['/dev/sda', '/dev/sdb'], True,
             ["CEPH_VOLUME_OSDSPEC_AFFINITY=test.spec lvm batch --no-auto /dev/sda /dev/sdb --objectstore bluestore --yes --no-systemd --report --format json"]),
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_driveselection_to_ceph_volume(self, cephadm_module, devices, preview, exp_commands):
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(service_id='test.spec', placement=PlacementSpec(
                host_pattern='test'), data_devices=DeviceSelection(paths=devices))
            ds = DriveSelection(dg, Devices([Device(path) for path in devices]))
            preview = preview
            out = cephadm_module.osd_service.driveselection_to_ceph_volume(ds, [], preview)
            assert all(any(cmd in exp_cmd for exp_cmd in exp_commands)
                       for cmd in out), f'Expected cmds from f{out} in {exp_commands}'

    @pytest.mark.parametrize(
        "devices, preview, exp_commands",
        [
            # no preview and only one disk, crimson osd type
            (['/dev/sda'], False, ["lvm batch --no-auto /dev/sda --objectstore bluestore --osd-type crimson --yes --no-systemd"]),
            # no preview and multiple disks, crimson osd type
            (['/dev/sda', '/dev/sdb'], False,
             ["CEPH_VOLUME_OSDSPEC_AFFINITY=test.spec lvm batch --no-auto /dev/sda /dev/sdb --objectstore bluestore --osd-type crimson --yes --no-systemd"]),
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_driveselection_to_ceph_volume_crimson(self, cephadm_module, devices, preview, exp_commands):
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(service_id='test.spec', placement=PlacementSpec(
                host_pattern='test'), data_devices=DeviceSelection(paths=devices),
                osd_type='crimson')
            ds = DriveSelection(dg, Devices([Device(path) for path in devices]))
            out = cephadm_module.osd_service.driveselection_to_ceph_volume(ds, [], preview)
            assert all(any(cmd in exp_cmd for exp_cmd in exp_commands)
                       for cmd in out), f'Expected cmds from f{out} in {exp_commands}'

    @pytest.mark.parametrize(
        "devices, preview, exp_commands",
        [
            # no preview and only one disk, seastore objectstore
            (['/dev/sda'], False, ["lvm batch --no-auto /dev/sda --objectstore seastore --osd-type crimson --yes --no-systemd"]),
            # no preview and multiple disks, seastore objectstore
            (['/dev/sda', '/dev/sdb'], False,
             ["CEPH_VOLUME_OSDSPEC_AFFINITY=test.spec lvm batch --no-auto /dev/sda /dev/sdb --objectstore seastore --osd-type crimson --yes --no-systemd"]),
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_driveselection_to_ceph_volume_seastore(self, cephadm_module, devices, preview, exp_commands):
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(service_id='test.spec', placement=PlacementSpec(
                host_pattern='test'), data_devices=DeviceSelection(paths=devices),
                objectstore='seastore', osd_type='crimson')
            ds = DriveSelection(dg, Devices([Device(path) for path in devices]))
            out = cephadm_module.osd_service.driveselection_to_ceph_volume(ds, [], preview)
            assert all(any(cmd in exp_cmd for exp_cmd in exp_commands)
                       for cmd in out), f'Expected cmds from f{out} in {exp_commands}'

    @pytest.mark.parametrize(
        "devices, preview, exp_commands",
        [
            # one data device, no preview
            (['/dev/sda'], False, ["raw prepare --bluestore --data /dev/sda"]),
            # multiple data devices, no preview
            (['/dev/sda', '/dev/sdb'], False,
             ["raw prepare --bluestore --data /dev/sda", "raw prepare --bluestore --data /dev/sdb"]),
            # one data device, preview
            (['/dev/sda'], True, ["raw prepare --bluestore --data /dev/sda --report --format json"]),
            # multiple data devices, preview
            (['/dev/sda', '/dev/sdb'], True,
             ["raw prepare --bluestore --data /dev/sda --report --format json", "raw prepare --bluestore --data /dev/sdb --report --format json"]),
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_raw_driveselection_to_ceph_volume(self, cephadm_module, devices, preview, exp_commands):
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(service_id='test.spec', method='raw', placement=PlacementSpec(
                host_pattern='test'), data_devices=DeviceSelection(paths=devices))
            ds = DriveSelection(dg, Devices([Device(path) for path in devices]))
            preview = preview
            out = cephadm_module.osd_service.driveselection_to_ceph_volume(ds, [], preview)
            assert all(any(cmd in exp_cmd for exp_cmd in exp_commands)
                       for cmd in out), f'Expected cmds from f{out} in {exp_commands}'

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm(
        json.dumps([
            dict(
                name='osd.0',
                style='cephadm',
                fsid='fsid',
                container_id='container_id',
                version='version',
                state='running',
            )
        ])
    ))
    @mock.patch("cephadm.services.osd.OSD.exists", True)
    @mock.patch("cephadm.services.osd.RemoveUtil.get_pg_count", lambda _, __: 0)
    @mock.patch("cephadm.services.osd.RemoveUtil.get_weight")
    @mock.patch("cephadm.services.osd.RemoveUtil.reweight_osd")
    def test_remove_osds(self, _reweight_osd, _get_weight, cephadm_module):
        osd_initial_weight = 2.1
        _get_weight.return_value = osd_initial_weight
        with with_host(cephadm_module, 'test'):
            CephadmServe(cephadm_module)._refresh_host_daemons('test')
            c = cephadm_module.list_daemons()
            wait(cephadm_module, c)

            c = cephadm_module.remove_daemons(['osd.0'])
            out = wait(cephadm_module, c)
            assert out == ["Removed osd.0 from host 'test'"]

            osd_0 = OSD(osd_id=0,
                        replace=False,
                        force=False,
                        hostname='test',
                        process_started_at=datetime_now(),
                        remove_util=cephadm_module.to_remove_osds.rm_util
                        )

            cephadm_module.to_remove_osds.enqueue(osd_0)
            _get_weight.assert_called()

            # test that OSD is properly reweighted on removal
            cephadm_module.stop_remove_osds([0])
            _reweight_osd.assert_called_with(mock.ANY, osd_initial_weight)

            # add OSD back to queue and test normal removal queue processing
            cephadm_module.to_remove_osds.enqueue(osd_0)
            cephadm_module.to_remove_osds.process_removal_queue()
            assert cephadm_module.to_remove_osds == OSDRemovalQueue(cephadm_module)

            c = cephadm_module.remove_osds_status()
            out = wait(cephadm_module, c)
            assert out == []

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_rgw_update(self, cephadm_module):
        with with_host(cephadm_module, 'host1'):
            with with_host(cephadm_module, 'host2'):
                with with_service(cephadm_module, RGWSpec(service_id="foo", unmanaged=True)):
                    ps = PlacementSpec(hosts=['host1'], count=1)
                    c = cephadm_module.add_daemon(
                        RGWSpec(service_id="foo", placement=ps))
                    [out] = wait(cephadm_module, c)
                    match_glob(out, "Deployed rgw.foo.* on host 'host1'")

                    ps = PlacementSpec(hosts=['host1', 'host2'], count=2)
                    r = CephadmServe(cephadm_module)._apply_service(
                        RGWSpec(service_id="foo", placement=ps))
                    assert r

                    assert_rm_daemon(cephadm_module, 'rgw.foo', 'host1')
                    assert_rm_daemon(cephadm_module, 'rgw.foo', 'host2')

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm(
        json.dumps([
            dict(
                name='rgw.myrgw.myhost.myid',
                style='cephadm',
                fsid='fsid',
                container_id='container_id',
                version='version',
                state='running',
            )
        ])
    ))
    def test_remove_daemon(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            CephadmServe(cephadm_module)._refresh_host_daemons('test')
            c = cephadm_module.list_daemons()
            wait(cephadm_module, c)
            c = cephadm_module.remove_daemons(['rgw.myrgw.myhost.myid'])
            out = wait(cephadm_module, c)
            assert out == ["Removed rgw.myrgw.myhost.myid from host 'test'"]

    @pytest.mark.parametrize(
        "daemon_name",
        ["osd.424242", "prometheus.force_delete_data_regression"]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_remove_daemon_force_delete_data_passes_cephadm_flag(self, _run_cephadm, cephadm_module, daemon_name):
        """Regression: force_delete_data must be passed as a keyword to _remove_daemon.

        Otherwise the third positional arg is bound to no_post_remove and cephadm
        never receives --force-delete-data (see _remove_daemon parameter order).
        """
        ls_json = json.dumps([
            dict(
                name=daemon_name,
                style='cephadm',
                fsid='fsid',
                container_id='container_id',
                version='version',
                state='running',
            )
        ])

        async def side_effect(host, entity, command, args, **kwargs):
            if command == 'ls':
                return [ls_json], '', 0
            return ['{}'], '', 0

        _run_cephadm.side_effect = side_effect

        with with_host(cephadm_module, 'test'):
            CephadmServe(cephadm_module)._refresh_host_daemons('test')
            c = cephadm_module.list_daemons()
            wait(cephadm_module, c)
            c = cephadm_module.remove_daemons([daemon_name], force_delete_data=True)
            wait(cephadm_module, c)

        rm_daemon_calls = [
            call for call in _run_cephadm.call_args_list
            if len(call[0]) >= 4 and call[0][2] == 'rm-daemon'
        ]
        assert len(rm_daemon_calls) == 1
        rm_args = rm_daemon_calls[0][0][3]
        assert '--force-delete-data' in rm_args

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_remove_duplicate_osds(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1'):
            with with_host(cephadm_module, 'host2'):
                with with_osd_daemon(cephadm_module, _run_cephadm, 'host1', 1) as dd1:  # type: DaemonDescription
                    with with_osd_daemon(cephadm_module, _run_cephadm, 'host2', 1) as dd2:  # type: DaemonDescription
                        CephadmServe(cephadm_module)._check_for_moved_osds()
                        # both are in status "starting"
                        assert len(cephadm_module.cache.get_daemons()) == 2

                        dd1.status = DaemonDescriptionStatus.running
                        dd2.status = DaemonDescriptionStatus.error
                        cephadm_module.cache.update_host_daemons(dd1.hostname, {dd1.name(): dd1})
                        cephadm_module.cache.update_host_daemons(dd2.hostname, {dd2.name(): dd2})
                        # _check_for_moved_osds removes the stray duplicate only if
                        # get_osd_by_id reports the osd as up
                        cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
                            'osds': [
                                {'osd': 1, 'up_from': 0, 'up': 1, 'uuid': 'uuid'}
                            ]
                        })
                        CephadmServe(cephadm_module)._check_for_moved_osds()
                        assert len(cephadm_module.cache.get_daemons()) == 1

                        assert cephadm_module.events.get_for_daemon('osd.1') == [
                            OrchestratorEvent(mock.ANY, 'daemon', 'osd.1', 'INFO',
                                              "Deployed osd.1 on host 'host1'"),
                            OrchestratorEvent(mock.ANY, 'daemon', 'osd.1', 'INFO',
                                              "Deployed osd.1 on host 'host2'"),
                            OrchestratorEvent(mock.ANY, 'daemon', 'osd.1', 'INFO',
                                              "Removed duplicated daemon on host 'host2'"),
                        ]

                        with pytest.raises(AssertionError):
                            cephadm_module.assert_issued_mon_command({
                                'prefix': 'auth rm',
                                'entity': 'osd.1',
                            })

                cephadm_module.assert_issued_mon_command({
                    'prefix': 'auth rm',
                    'entity': 'osd.1',
                })

    @pytest.mark.parametrize(
        "spec",
        [
            ServiceSpec('crash'),
            ServiceSpec('prometheus'),
            ServiceSpec('grafana'),
            ServiceSpec('node-exporter'),
            ServiceSpec('alertmanager'),
            ServiceSpec('rbd-mirror'),
            ServiceSpec('cephfs-mirror'),
            ServiceSpec('mds', service_id='fsname'),
            RGWSpec(rgw_realm='realm', rgw_zone='zone'),
            RGWSpec(service_id="foo"),
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_daemon_add(self, spec: ServiceSpec, cephadm_module):
        unmanaged_spec = ServiceSpec.from_json(spec.to_json())
        unmanaged_spec.unmanaged = True
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, unmanaged_spec):
                with with_daemon(cephadm_module, spec, 'test'):
                    pass

    @pytest.mark.parametrize(
        "entity,success,spec",
        [
            ('mgr.x', True, ServiceSpec(
                service_type='mgr',
                placement=PlacementSpec(hosts=[HostPlacementSpec('test', '', 'x')], count=1),
                unmanaged=True)
            ),  # noqa: E124
            ('client.rgw.x', True, ServiceSpec(
                service_type='rgw',
                service_id='id',
                placement=PlacementSpec(hosts=[HostPlacementSpec('test', '', 'x')], count=1),
                unmanaged=True)
            ),  # noqa: E124
            ('client.nfs.id', True, ServiceSpec(
                service_type='nfs',
                service_id='id',
                placement=PlacementSpec(hosts=[HostPlacementSpec('test', '', 'x')], count=1),
                unmanaged=True)
            ),  # noqa: E124
            ('mon.', False, ServiceSpec(
                service_type='mon',
                placement=PlacementSpec(
                    hosts=[HostPlacementSpec('test', '127.0.0.0/24', 'x')], count=1),
                unmanaged=True)
            ),  # noqa: E124
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    @mock.patch("cephadm.services.nfs.NFSService.run_grace_tool", mock.MagicMock())
    @mock.patch("cephadm.services.nfs.NFSService.purge", mock.MagicMock())
    @mock.patch("cephadm.services.nfs.NFSService.create_rados_config_obj", mock.MagicMock())
    def test_daemon_add_fail(self, _run_cephadm, entity, success, spec, cephadm_module):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, spec):
                _run_cephadm.side_effect = OrchestratorError('fail')
                with pytest.raises(OrchestratorError):
                    wait(cephadm_module, cephadm_module.add_daemon(spec))
                if success:
                    cephadm_module.assert_issued_mon_command({
                        'prefix': 'auth rm',
                        'entity': entity,
                    })
                else:
                    with pytest.raises(AssertionError):
                        cephadm_module.assert_issued_mon_command({
                            'prefix': 'auth rm',
                            'entity': entity,
                        })
                    assert cephadm_module.events.get_for_service(spec.service_name()) == [
                        OrchestratorEvent(mock.ANY, 'service', spec.service_name(), 'INFO',
                                          "service was created"),
                        OrchestratorEvent(mock.ANY, 'service', spec.service_name(), 'ERROR',
                                          "fail"),
                    ]

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_daemon_place_fail_health_warning(self, _run_cephadm, cephadm_module):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            _run_cephadm.side_effect = OrchestratorError('fail')
            ps = PlacementSpec(hosts=['test:0.0.0.0=a'], count=1)
            r = CephadmServe(cephadm_module)._apply_service(ServiceSpec('mgr', placement=ps))
            assert not r
            assert cephadm_module.health_checks.get('CEPHADM_DAEMON_PLACE_FAIL') is not None
            assert cephadm_module.health_checks['CEPHADM_DAEMON_PLACE_FAIL']['count'] == 1
            assert 'Failed to place 1 daemon(s)' in cephadm_module.health_checks[
                'CEPHADM_DAEMON_PLACE_FAIL']['summary']
            assert 'Failed while placing mgr.a on test: fail' in cephadm_module.health_checks[
                'CEPHADM_DAEMON_PLACE_FAIL']['detail']

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_spec_fail_health_warning(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            CephadmServe(cephadm_module)._apply_all_services()
            ps = PlacementSpec(hosts=['fail'], count=1)
            r = CephadmServe(cephadm_module)._apply_service(ServiceSpec('mgr', placement=ps))
            assert not r
            assert cephadm_module.apply_spec_fails
            assert cephadm_module.health_checks.get('CEPHADM_APPLY_SPEC_FAIL') is not None
            assert cephadm_module.health_checks['CEPHADM_APPLY_SPEC_FAIL']['count'] == 1
            assert 'Failed to apply 1 service(s)' in cephadm_module.health_checks[
                'CEPHADM_APPLY_SPEC_FAIL']['summary']

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    @mock.patch('cephadm.services.osd.OSDService.create_single_host')
    @mock.patch('cephadm.services.osd.OSDService.driveselection_to_ceph_volume')
    @mock.patch('cephadm.services.osd.OsdIdClaims.refresh', lambda _: None)
    @mock.patch('cephadm.services.osd.OsdIdClaims.get', lambda _: {})
    @mock.patch('cephadm.inventory.HostCache.osdspec_needs_apply', lambda *_: True)
    @pytest.mark.parametrize('failing_hosts', [['host2'], ['host1', 'host2']])
    def test_apply_osd_spec_fail_health_warning(self, d_to_cv, create_single_host,
                                                _run_cephadm, failing_hosts,
                                                cephadm_module: CephadmOrchestrator):
        # A failure on any host while applying an OSD spec must be surfaced
        # as CEPHADM_APPLY_SPEC_FAIL, while hosts that succeeded still record
        # their last-applied timestamp.
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        d_to_cv.return_value = ['lvm batch --no-auto /dev/sdb']
        failing_hosts = list(failing_hosts)

        async def _create_single_host(drive_group, host, *args, **kwargs):
            if host in failing_hosts:
                raise RuntimeError(f'cephadm exited with an error code: 1, stderr: boom on {host}')
            return f'Created osd(s) 0 on host \'{host}\''
        create_single_host.side_effect = _create_single_host

        all_hosts = ['host1', 'host2', 'host3']
        with with_host(cephadm_module, 'host1'), \
                with_host(cephadm_module, 'host2'), \
                with_host(cephadm_module, 'host3'):
            spec = DriveGroupSpec(service_id='foo',
                                  placement=PlacementSpec(host_pattern='*'),
                                  data_devices=DeviceSelection(all=True))
            cephadm_module.spec_store.save(spec)

            CephadmServe(cephadm_module)._apply_all_services()

            # every host was attempted, even after a failure
            assert sorted(c.args[1] for c in create_single_host.call_args_list) == all_hosts

            hc = cephadm_module.health_checks.get('CEPHADM_APPLY_SPEC_FAIL')
            assert hc is not None
            assert hc['count'] == 1
            assert 'Failed to apply 1 service(s): osd.foo' in hc['summary']
            detail = '\n'.join(hc['detail'])
            assert 'osd.foo:' in detail
            # the first failure is surfaced (with the original ceph-volume error)
            assert any(f'boom on {h}' in detail for h in failing_hosts)

            for h in all_hosts:
                applied = cephadm_module.cache.osdspec_last_applied.get(h, {})
                if h in failing_hosts:
                    assert 'osd.foo' not in applied
                else:
                    assert 'osd.foo' in applied

            # once the hosts recover, the warning is cleared on the next pass
            failing_hosts.clear()
            CephadmServe(cephadm_module)._apply_all_services()
            assert cephadm_module.health_checks.get('CEPHADM_APPLY_SPEC_FAIL') is None

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch('cephadm.services.osd.OSDService.create_single_host')
    @mock.patch('cephadm.services.osd.OSDService.driveselection_to_ceph_volume')
    @mock.patch('cephadm.services.osd.OsdIdClaims.refresh', lambda _: None)
    @mock.patch('cephadm.services.osd.OsdIdClaims.get', lambda _: {})
    def test_daemon_add_osd_reports_failure(self, d_to_cv, create_single_host, cephadm_module):
        # 'ceph orch daemon add osd' must not report success when ceph-volume
        # refused the device.
        d_to_cv.return_value = ['lvm batch --no-auto /dev/sdb']
        create_single_host.side_effect = RuntimeError(
            'cephadm exited with an error code: 1, stderr: device /dev/sdb is unavailable')
        with with_host(cephadm_module, 'test'):
            dg = DriveGroupSpec(placement=PlacementSpec(host_pattern='test'),
                                data_devices=DeviceSelection(paths=['/dev/sdb']))
            # handle_orch_error re-raises under UNITTEST; in production the
            # exception is returned in the OrchResult and the CLI exits non-zero.
            with pytest.raises(RuntimeError, match='device /dev/sdb is unavailable'):
                wait(cephadm_module, cephadm_module.create_osds(dg))

    @mock.patch("cephadm.module.CephadmOrchestrator.get_foreign_ceph_option")
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    @mock.patch("cephadm.module.HostCache.save_host_devices")
    def test_invalid_config_option_health_warning(self, _save_devs, _run_cephadm, get_foreign_ceph_option, cephadm_module: CephadmOrchestrator):
        _save_devs.return_value = None
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            ps = PlacementSpec(hosts=['test:0.0.0.0=a'], count=1)
            get_foreign_ceph_option.side_effect = KeyError
            CephadmServe(cephadm_module)._apply_service_config(
                ServiceSpec('mgr', placement=ps, config={'test': 'foo'}))
            assert cephadm_module.health_checks.get('CEPHADM_INVALID_CONFIG_OPTION') is not None
            assert cephadm_module.health_checks['CEPHADM_INVALID_CONFIG_OPTION']['count'] == 1
            assert 'Ignoring 1 invalid config option(s)' in cephadm_module.health_checks[
                'CEPHADM_INVALID_CONFIG_OPTION']['summary']
            assert 'Ignoring invalid mgr config option test' in cephadm_module.health_checks[
                'CEPHADM_INVALID_CONFIG_OPTION']['detail']

    @mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command")
    @mock.patch("cephadm.module.CephadmOrchestrator.get_foreign_ceph_option")
    def test_remove_service_config(self, get_foreign_ceph_option, check_mon_command, cephadm_module: CephadmOrchestrator):
        get_foreign_ceph_option.return_value = 'foo'
        ps = PlacementSpec(hosts=['test'], count=1)
        spec = ServiceSpec('nfs', service_id='a', placement=ps, config={'rados_replica_read_policy': 'localize'})
        CephadmServe(cephadm_module)._remove_service_config(spec)
        check_mon_command.assert_called_once_with({
            'prefix': 'config rm',
            'name': 'rados_replica_read_policy',
            'who': 'client.nfs.a',
        })

    @mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command")
    @mock.patch("cephadm.module.CephadmOrchestrator.get_foreign_ceph_option")
    def test_remove_service_config_skips_invalid(self, get_foreign_ceph_option, check_mon_command, cephadm_module: CephadmOrchestrator):
        get_foreign_ceph_option.side_effect = KeyError
        ps = PlacementSpec(hosts=['test'], count=1)
        spec = ServiceSpec('nfs', placement=ps, config={'invalid_key': 'val'})
        CephadmServe(cephadm_module)._remove_service_config(spec)
        check_mon_command.assert_not_called()

    @mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command")
    @mock.patch("cephadm.module.CephadmOrchestrator.get_foreign_ceph_option")
    @mock.patch("cephadm.module.CephadmOrchestrator._kick_serve_loop")
    def test_remove_service_cleans_spec_config(
        self, _kick_serve_loop, get_foreign_ceph_option, check_mon_command, cephadm_module: CephadmOrchestrator
    ):
        get_foreign_ceph_option.return_value = 'foo'
        ps = PlacementSpec(hosts=['test'], count=1)
        spec = ServiceSpec('rgw', service_id='foo', placement=ps, config={'rgw_frontends': 'beast port=8080'})
        cephadm_module.spec_store.save(spec)
        cephadm_module.remove_service('rgw.foo')
        check_mon_command.assert_called_once_with({
            'prefix': 'config rm',
            'name': 'rgw_frontends',
            'who': 'client.rgw.foo',
        })
        assert 'rgw.foo' in cephadm_module.spec_store.spec_deleted

    def test_spec_store_undelete(self, cephadm_module: CephadmOrchestrator):
        store = cephadm_module.spec_store
        spec = ServiceSpec('crash', placement=PlacementSpec(host_pattern='*'))
        store.save(spec)
        assert not store.undelete('crash')
        assert not store.undelete('not-there')

        store.rm('crash')
        assert 'crash' not in store.active_specs
        assert store.undelete('crash')
        assert 'crash' in store.active_specs
        assert 'crash' not in store.spec_deleted

        # the cancelled removal is persisted
        reloaded = SpecStore(cephadm_module)
        reloaded.load()
        assert 'crash' in reloaded.active_specs
        assert 'crash' not in reloaded.spec_deleted

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.module.CephadmOrchestrator._kick_serve_loop")
    def test_apply_cancels_pending_removal(self, _kick_serve_loop, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test'):
            store = cephadm_module.spec_store
            spec = ServiceSpec('crash', placement=PlacementSpec(host_pattern='*'))
            store.save(spec)
            store.rm('crash')
            assert 'crash' in store.spec_deleted

            msg = cephadm_module._apply_service_spec(
                ServiceSpec('crash', placement=PlacementSpec(host_pattern='*')))
            assert 'The removal has been cancelled' in msg
            assert 'crash' in store.active_specs
            assert 'crash' not in store.spec_deleted

            # a plain apply of an active spec doesn't mention a removal
            msg = cephadm_module._apply_service_spec(
                ServiceSpec('crash', placement=PlacementSpec(host_pattern='*')))
            assert 'removal' not in msg

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.module.CephadmOrchestrator._kick_serve_loop")
    def test_preview_apply_keeps_pending_removal(self, _kick_serve_loop, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test'):
            store = cephadm_module.spec_store
            store.save(ServiceSpec('crash', placement=PlacementSpec(host_pattern='*')))
            store.rm('crash')

            preview = ServiceSpec('crash', placement=PlacementSpec(host_pattern='*'),
                                  preview_only=True)
            cephadm_module._apply_service_spec(preview)
            assert 'crash' in store.spec_deleted

    @mock.patch("cephadm.module.CephadmOrchestrator.get_foreign_ceph_option")
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    @mock.patch("cephadm.module.CephadmOrchestrator.set_store")
    def test_save_devices(self, _set_store, _run_cephadm, _get_foreign_ceph_option, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        entry_size = 65536  # default 64k size
        _get_foreign_ceph_option.return_value = entry_size

        class FakeDev():
            def __init__(self, c: str = 'a'):
                # using 1015 here makes the serialized string exactly 1024 bytes if c is one char
                self.content = {c: c * 1015}
                self.path = 'dev/vdc'

            def to_json(self):
                return self.content

            def from_json(self, stuff):
                return json.loads(stuff)

        def byte_len(s):
            return len(s.encode('utf-8'))

        with with_host(cephadm_module, 'test'):
            fake_devices = [FakeDev()] * 100  # should be ~100k
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) > entry_size
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) < entry_size * 2
            cephadm_module.cache.update_host_devices('test', fake_devices)
            cephadm_module.cache.save_host_devices('test')
            expected_calls = [
                mock.call('host.test.devices.0', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 34], 'entries': 3})),
                mock.call('host.test.devices.1', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 34]})),
                mock.call('host.test.devices.2', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 32]})),
            ]
            _set_store.assert_has_calls(expected_calls)

            fake_devices = [FakeDev()] * 300  # should be ~300k
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) > entry_size * 4
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) < entry_size * 5
            cephadm_module.cache.update_host_devices('test', fake_devices)
            cephadm_module.cache.save_host_devices('test')
            expected_calls = [
                mock.call('host.test.devices.0', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 50], 'entries': 6})),
                mock.call('host.test.devices.1', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 50]})),
                mock.call('host.test.devices.2', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 50]})),
                mock.call('host.test.devices.3', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 50]})),
                mock.call('host.test.devices.4', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 50]})),
                mock.call('host.test.devices.5', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 50]})),
            ]
            _set_store.assert_has_calls(expected_calls)

            fake_devices = [FakeDev()] * 62  # should be ~62k, just under cache size
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) < entry_size
            cephadm_module.cache.update_host_devices('test', fake_devices)
            cephadm_module.cache.save_host_devices('test')
            expected_calls = [
                mock.call('host.test.devices.0', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 62], 'entries': 1})),
            ]
            _set_store.assert_has_calls(expected_calls)

            # should be ~64k but just over so it requires more entries
            fake_devices = [FakeDev()] * 64
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) > entry_size
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) < entry_size * 2
            cephadm_module.cache.update_host_devices('test', fake_devices)
            cephadm_module.cache.save_host_devices('test')
            expected_calls = [
                mock.call('host.test.devices.0', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 22], 'entries': 3})),
                mock.call('host.test.devices.1', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 22]})),
                mock.call('host.test.devices.2', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev()] * 20]})),
            ]
            _set_store.assert_has_calls(expected_calls)

            # test for actual content being correct using differing devices
            entry_size = 3072
            _get_foreign_ceph_option.return_value = entry_size
            fake_devices = [FakeDev('a'), FakeDev('b'), FakeDev('c'), FakeDev('d'), FakeDev('e')]
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) > entry_size
            assert byte_len(json.dumps([d.to_json() for d in fake_devices])) < entry_size * 2
            cephadm_module.cache.update_host_devices('test', fake_devices)
            cephadm_module.cache.save_host_devices('test')
            expected_calls = [
                mock.call('host.test.devices.0', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev('a'), FakeDev('b')]], 'entries': 3})),
                mock.call('host.test.devices.1', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev('c'), FakeDev('d')]]})),
                mock.call('host.test.devices.2', json.dumps(
                    {'devices': [d.to_json() for d in [FakeDev('e')]]})),
            ]
            _set_store.assert_has_calls(expected_calls)

    @mock.patch("cephadm.module.CephadmOrchestrator.get_store")
    def test_load_devices(self, _get_store, cephadm_module: CephadmOrchestrator):
        def _fake_store(key):
            if key == 'host.test.devices.0':
                return json.dumps({'devices': [d.to_json() for d in [Device('/path')] * 9], 'entries': 3})
            elif key == 'host.test.devices.1':
                return json.dumps({'devices': [d.to_json() for d in [Device('/path')] * 7]})
            elif key == 'host.test.devices.2':
                return json.dumps({'devices': [d.to_json() for d in [Device('/path')] * 4]})
            else:
                raise Exception(f'Get store with unexpected value {key}')

        _get_store.side_effect = _fake_store
        devs = cephadm_module.cache.load_host_devices('test')
        assert devs == [Device('/path')] * 20

    @mock.patch("cephadm.module.Inventory.__contains__")
    def test_check_stray_host_cache_entry(self, _contains, cephadm_module: CephadmOrchestrator):
        def _fake_inv(key):
            if key in ['host1', 'node02', 'host.something.com']:
                return True
            return False

        _contains.side_effect = _fake_inv
        assert cephadm_module.cache._get_host_cache_entry_status('host1') == HostCacheStatus.host
        assert cephadm_module.cache._get_host_cache_entry_status(
            'host.something.com') == HostCacheStatus.host
        assert cephadm_module.cache._get_host_cache_entry_status(
            'node02.devices.37') == HostCacheStatus.devices
        assert cephadm_module.cache._get_host_cache_entry_status(
            'host.something.com.devices.0') == HostCacheStatus.devices
        assert cephadm_module.cache._get_host_cache_entry_status('hostXXX') == HostCacheStatus.stray
        assert cephadm_module.cache._get_host_cache_entry_status(
            'host.nothing.com') == HostCacheStatus.stray

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch("cephadm.services.nfs.NFSService.run_grace_tool", mock.MagicMock())
    @mock.patch("cephadm.services.nfs.NFSService.purge", mock.MagicMock())
    @mock.patch("cephadm.services.nfs.NFSService.create_rados_config_obj", mock.MagicMock())
    def test_nfs(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            ps = PlacementSpec(hosts=['test'], count=1)
            spec = NFSServiceSpec(
                service_id='name',
                placement=ps)
            unmanaged_spec = NFSServiceSpec(
                service_id='name',
                placement=ps,
                enable_client_object_cache=True,
                unmanaged=True,
            )
            with with_service(cephadm_module, unmanaged_spec):
                nfs_service = service_registry.get_service('nfs')
                with mock.patch.object(
                    nfs_service,
                    'generate_config',
                    wraps=nfs_service.generate_config,
                ) as generate_config:
                    c = cephadm_module.add_daemon(spec)
                    [out] = wait(cephadm_module, c)
                    match_glob(out, "Deployed nfs.name.* on host 'test'")
                    deploy_ctx = generate_config.call_args.args[0]
                    stored_spec = cephadm_module.spec_store['nfs.name'].spec
                    assert deploy_ctx.service_spec is stored_spec
                    assert deploy_ctx.service_spec.enable_client_object_cache is True

                assert_rm_daemon(cephadm_module, 'nfs.name.test', 'test')

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch("subprocess.run", None)
    @mock.patch("cephadm.module.CephadmOrchestrator.rados", mock.MagicMock())
    @mock.patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '1::4')
    def test_iscsi(self, cephadm_module):
        with with_host(cephadm_module, 'test'):
            ps = PlacementSpec(hosts=['test'], count=1)
            spec = IscsiServiceSpec(
                service_id='name',
                pool='pool',
                api_user='user',
                api_password='password',
                placement=ps)
            unmanaged_spec = ServiceSpec.from_json(spec.to_json())
            unmanaged_spec.unmanaged = True
            with with_service(cephadm_module, unmanaged_spec):

                c = cephadm_module.add_daemon(spec)
                [out] = wait(cephadm_module, c)
                match_glob(out, "Deployed iscsi.name.* on host 'test'")

                assert_rm_daemon(cephadm_module, 'iscsi.name.test', 'test')

    @pytest.mark.parametrize(
        "on_bool",
        [
            True,
            False
        ]
    )
    @pytest.mark.parametrize(
        "fault_ident",
        [
            'fault',
            'ident'
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_blink_device_light(self, _run_cephadm, on_bool, fault_ident, cephadm_module):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            c = cephadm_module.blink_device_light(fault_ident, on_bool, [('test', '', 'dev')])
            on_off = 'on' if on_bool else 'off'
            assert wait(cephadm_module, c) == [f'Set {fault_ident} light for test: {on_off}']
            _run_cephadm.assert_called_with('test', 'osd', 'shell', [
                                            '--', 'lsmcli', f'local-disk-{fault_ident}-led-{on_off}', '--path', 'dev'], error_ok=True)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_blink_device_light_custom(self, _run_cephadm, cephadm_module):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            cephadm_module.set_store('blink_device_light_cmd', 'echo hello')
            c = cephadm_module.blink_device_light('ident', True, [('test', '', '/dev/sda')])
            assert wait(cephadm_module, c) == ['Set ident light for test: on']
            _run_cephadm.assert_called_with('test', 'osd', 'shell', [
                                            '--', 'echo', 'hello'], error_ok=True)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_blink_device_light_custom_per_host(self, _run_cephadm, cephadm_module):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'mgr0'):
            cephadm_module.set_store('mgr0/blink_device_light_cmd',
                                     'xyz --foo --{{ ident_fault }}={{\'on\' if on else \'off\'}} \'{{ path or dev }}\'')
            c = cephadm_module.blink_device_light(
                'fault', True, [('mgr0', 'SanDisk_X400_M.2_2280_512GB_162924424784', '')])
            assert wait(cephadm_module, c) == [
                'Set fault light for mgr0:SanDisk_X400_M.2_2280_512GB_162924424784 on']
            _run_cephadm.assert_called_with('mgr0', 'osd', 'shell', [
                '--', 'xyz', '--foo', '--fault=on', 'SanDisk_X400_M.2_2280_512GB_162924424784'
            ], error_ok=True)

    @pytest.mark.parametrize(
        "spec, meth",
        [
            (ServiceSpec('mgr'), CephadmOrchestrator.apply_mgr),
            (ServiceSpec('crash'), CephadmOrchestrator.apply_crash),
            (ServiceSpec('prometheus'), CephadmOrchestrator.apply_prometheus),
            (ServiceSpec('grafana'), CephadmOrchestrator.apply_grafana),
            (ServiceSpec('node-exporter'), CephadmOrchestrator.apply_node_exporter),
            (ServiceSpec('alertmanager'), CephadmOrchestrator.apply_alertmanager),
            (ServiceSpec('rbd-mirror'), CephadmOrchestrator.apply_rbd_mirror),
            (ServiceSpec('cephfs-mirror'), CephadmOrchestrator.apply_rbd_mirror),
            (ServiceSpec('mds', service_id='fsname'), CephadmOrchestrator.apply_mds),
            (ServiceSpec(
                'mds', service_id='fsname',
                placement=PlacementSpec(
                    hosts=[HostPlacementSpec(
                        hostname='test',
                        name='fsname',
                        network=''
                    )]
                )
            ), CephadmOrchestrator.apply_mds),
            (RGWSpec(service_id='foo'), CephadmOrchestrator.apply_rgw),
            (RGWSpec(
                service_id='bar',
                rgw_realm='realm', rgw_zone='zone',
                placement=PlacementSpec(
                    hosts=[HostPlacementSpec(
                        hostname='test',
                        name='bar',
                        network=''
                    )]
                )
            ), CephadmOrchestrator.apply_rgw),
            (NFSServiceSpec(
                service_id='name',
            ), CephadmOrchestrator.apply_nfs),
            (IscsiServiceSpec(
                service_id='name',
                pool='pool',
                api_user='user',
                api_password='password'
            ), CephadmOrchestrator.apply_iscsi),
            (CustomContainerSpec(
                service_id='hello-world',
                image='quay.io/hello-world/hello-world:latest',
                uid=65534,
                gid=65534,
                dirs=['foo/bar'],
                files={
                    'foo/bar/xyz.conf': 'aaa\nbbb'
                },
                bind_mounts=[[
                    'type=bind',
                    'source=lib/modules',
                    'destination=/lib/modules',
                    'ro=true'
                ]],
                volume_mounts={
                    'foo/bar': '/foo/bar:Z'
                },
                args=['--no-healthcheck'],
                envs=['SECRET=password'],
                ports=[8080, 8443]
            ), CephadmOrchestrator.apply_container),
        ]
    )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch("cephadm.services.nfs.NFSService.run_grace_tool", mock.MagicMock())
    @mock.patch("cephadm.services.nfs.NFSService.create_rados_config_obj", mock.MagicMock())
    @mock.patch("cephadm.services.nfs.NFSService.purge", mock.MagicMock())
    def test_apply_save(self, spec: ServiceSpec, meth, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, spec, meth, 'test'):
                pass

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_mds_config_purge(self, cephadm_module: CephadmOrchestrator):
        spec = MDSSpec('mds', service_id='fsname', config={'test': 'foo'})
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, spec, host='test'):
                ret, out, err = cephadm_module.check_mon_command({
                    'prefix': 'config get',
                    'who': spec.service_name(),
                    'key': 'mds_join_fs',
                })
                assert out == 'fsname'
            ret, out, err = cephadm_module.check_mon_command({
                'prefix': 'config get',
                'who': spec.service_name(),
                'key': 'mds_join_fs',
            })
            assert not out

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch("cephadm.services.cephadmservice.CephadmService.ok_to_stop")
    def test_daemon_ok_to_stop(self, ok_to_stop, cephadm_module: CephadmOrchestrator):
        spec = MDSSpec(
            'mds',
            service_id='fsname',
            placement=PlacementSpec(hosts=['host1', 'host2']),
            config={'test': 'foo'}
        )
        with with_host(cephadm_module, 'host1'), with_host(cephadm_module, 'host2'):
            c = cephadm_module.apply_mds(spec)
            out = wait(cephadm_module, c)
            match_glob(out, "Scheduled mds.fsname update...")
            CephadmServe(cephadm_module)._apply_all_services()

            [daemon] = cephadm_module.cache.daemons['host1'].keys()

            spec.placement.set_hosts(['host2'])

            ok_to_stop.side_effect = False

            c = cephadm_module.apply_mds(spec)
            out = wait(cephadm_module, c)
            match_glob(out, "Scheduled mds.fsname update...")
            CephadmServe(cephadm_module)._apply_all_services()

            ok_to_stop.assert_called_with([daemon[4:]], force=True)

            assert_rm_daemon(cephadm_module, spec.service_name(), 'host1')  # verifies ok-to-stop
            assert_rm_daemon(cephadm_module, spec.service_name(), 'host2')

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_dont_touch_offline_or_maintenance_host_daemons(self, cephadm_module):
        # test daemons on offline/maint hosts not removed when applying specs
        # test daemons not added to hosts in maint/offline state
        with with_host(cephadm_module, 'test1'):
            with with_host(cephadm_module, 'test2'):
                with with_host(cephadm_module, 'test3'):
                    with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(host_pattern='*'))):
                        # should get a mgr on all 3 hosts
                        # CephadmServe(cephadm_module)._apply_all_services()
                        assert len(cephadm_module.cache.get_daemons_by_type('mgr')) == 3

                        # put one host in offline state and one host in maintenance state
                        cephadm_module.offline_hosts = {'test2'}
                        cephadm_module.inventory._inventory['test3']['status'] = 'maintenance'
                        cephadm_module.inventory.save()

                        # being in offline/maint mode should disqualify hosts from being
                        # candidates for scheduling
                        assert cephadm_module.cache.is_host_schedulable('test2')
                        assert cephadm_module.cache.is_host_schedulable('test3')

                        assert cephadm_module.cache.is_host_unreachable('test2')
                        assert cephadm_module.cache.is_host_unreachable('test3')

                        with with_service(cephadm_module, ServiceSpec('crash', placement=PlacementSpec(host_pattern='*'))):
                            # re-apply services. No mgr should be removed from maint/offline hosts
                            # crash daemon should only be on host not in maint/offline mode
                            CephadmServe(cephadm_module)._apply_all_services()
                            assert len(cephadm_module.cache.get_daemons_by_type('mgr')) == 3
                            assert len(cephadm_module.cache.get_daemons_by_type('crash')) == 1

                        cephadm_module.offline_hosts = {}

    def test_maintenance_without_osds(self, cephadm_module):
        with maintenance_host(cephadm_module, daemons=('crash.host1',)) as (host, _, mon):
            entered = cephadm_module.enter_host_maintenance('host1')
            assert entered.result_str().startswith('Daemons for Ceph cluster')
            assert host['status'] == 'maintenance'
            exited = cephadm_module.exit_host_maintenance('host1')
            assert exited.result_str().startswith('Ceph cluster')
            assert not host['status']
            mon.assert_not_called()

    def test_maintenance_remote_failure_keeps_host_in_maintenance(self, cephadm_module):
        with maintenance_host(cephadm_module, daemons=('crash.host1',)) as (host, remote, _):
            remote.side_effect = async_side_effect(([], ['something\nfailed - systemd target'], 0))
            with pytest.raises(OrchestratorError, match='Failed to place host1 into maintenance'):
                cephadm_module.enter_host_maintenance('host1')
            assert host['status'] == 'maintenance'
            with pytest.raises(OrchestratorError, match='Failed to exit maintenance state for host host1'):
                cephadm_module.exit_host_maintenance('host1')
            assert host['status'] == 'maintenance'

    @pytest.mark.parametrize("force,override", [(False, False), (True, False), (True, True)],
                             ids=['default', 'force-only', 'explicit-override'])
    def test_maintenance_enter_requires_explicit_override(self, cephadm_module, force, override):
        with maintenance_host(cephadm_module, daemons=('mon.host1',)) as (host, remote, _):
            remote.side_effect = async_side_effect(([], ['failed - disable the target'], 0))
            with mock.patch.object(cephadm_module, '_host_ok_to_stop', return_value=(1, 'unsafe to stop')):
                if override:
                    retval = cephadm_module.enter_host_maintenance('host1', force=True, yes_i_really_mean_it=True)
                    assert retval.result_str().startswith('Daemons for Ceph cluster')
                    assert host['status'] == 'maintenance'
                else:
                    with pytest.raises(OrchestratorError, match='unsafe to stop'):
                        cephadm_module.enter_host_maintenance('host1', force=force)
                    remote.assert_not_called()
                    assert not host['status']

    def test_maintenance_noout_failure_keeps_daemons_running(self, cephadm_module):
        with maintenance_host(cephadm_module) as (host, remote, mon):
            mon.return_value = (-22, '', 'unable to parse')
            with pytest.raises(OrchestratorError, match='Unable to set the osds on host1 to noout'):
                cephadm_module.enter_host_maintenance('host1')
            remote.assert_not_called()
            assert not host['status']
            assert 'maintenance_noout' not in host

    @mock.patch("cephadm.CephadmOrchestrator._set_nvmeof_gateways_admin_state",
                return_value=(False, 'gateway unreachable'))
    def test_maintenance_gateway_failure_rolls_back_noout(self, _gateways, cephadm_module):
        with maintenance_host(cephadm_module, daemons=('osd.0', 'nvmeof.gw')) as (host, remote, mon):
            with pytest.raises(OrchestratorError, match='Unable to disable NVMe-oF gateways'):
                cephadm_module.enter_host_maintenance('host1')
            remote.assert_not_called()
            assert not host['status']
            assert 'maintenance_noout' not in host
            assert mon.call_args_list == [noout_call('set', ['osd.0']), noout_call('unset', ['osd.0'])]

    def test_maintenance_resumes_interrupted_entry(self, cephadm_module):
        with maintenance_host(cephadm_module, daemons=('osd.0', 'osd.1')) as (host, _, mon):
            host['maintenance_noout'] = [0]  # Previous attempt already flagged osd.0.
            cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
                'osds': [{'osd': i, 'state': ['up', 'noout']} for i in (0, 2)],
            })

            def check_persisted_before_set(cmd):
                stored = json.loads(cephadm_module.get_store('inventory'))
                assert stored['host1']['maintenance_noout'] == [0, 1]
                return 0, '', ''

            mon.side_effect = check_persisted_before_set
            assert not cephadm_module.enter_host_maintenance('host1').exception_str
            mon.side_effect = None
            assert not cephadm_module.exit_host_maintenance('host1').exception_str
            targets = ['osd.0', 'osd.1']
            assert mon.call_args_list == [noout_call('set', targets), noout_call('unset', targets)]

    def test_get_host_osd_ids(self, cephadm_module: CephadmOrchestrator):
        daemons = osd_daemons('host1', 3, 1) + [
            DaemonDescription(daemon_type='osd', daemon_id='x', hostname='host1'),
            DaemonDescription(daemon_type='osd', daemon_id=None, hostname='host1'),
        ]
        with mock.patch("cephadm.module.HostCache.get_daemons_by_type", return_value=daemons):
            assert cephadm_module._get_host_osd_ids('host1') == [1, 3]

    def test_maintenance_uses_refreshed_osds_on_enter_and_recorded_osds_on_exit(self, cephadm_module):
        hostname = 'host1.example.com'
        daemons = osd_daemons(hostname, 0)
        with maintenance_host(cephadm_module, hostname) as (host, _, mon):
            with mock.patch("cephadm.module.HostCache.get_daemons_by_type", return_value=daemons), \
                    mock.patch("cephadm.serve.CephadmServe._refresh_host_daemons",
                               side_effect=lambda h: daemons.extend(osd_daemons(h, 2))):
                assert not cephadm_module.enter_host_maintenance(hostname).exception_str
                assert host['maintenance_noout'] == [0, 2]
                daemons.extend(osd_daemons(hostname, 3))
                assert not cephadm_module.exit_host_maintenance(hostname).exception_str
            targets = ['osd.0', 'osd.2']
            assert mon.call_args_list == [noout_call('set', targets), noout_call('unset', targets)]
            assert not host['status']
            assert 'maintenance_noout' not in host

    def test_maintenance_refresh_failure_requires_override(self, cephadm_module):
        with maintenance_host(cephadm_module) as (host, remote, mon):
            with mock.patch("cephadm.serve.CephadmServe._refresh_host_daemons",
                            return_value='host unreachable'):
                with pytest.raises(OrchestratorError, match='Unable to refresh the daemons on host1'):
                    cephadm_module.enter_host_maintenance('host1')
                mon.assert_not_called()
                remote.assert_not_called()
                assert not host['status']
                assert not cephadm_module.enter_host_maintenance(
                    'host1', force=True, yes_i_really_mean_it=True).exception_str
                assert mon.call_args_list == [noout_call('set', ['osd.0'])]

    @pytest.mark.parametrize("owned", [[0], []])
    @pytest.mark.parametrize("stop", ['success', 'failed - disable the target', 'timeout'])
    def test_maintenance_clears_only_owned_flags_after_exit(self, cephadm_module, owned, stop):
        with maintenance_host(cephadm_module, daemons=tuple(f'osd.{i}' for i in (*owned, 1))) as (host, remote, mon):
            cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
                'osds': [{'osd': 1, 'state': ['up', 'noout']}],
            })
            if stop == 'success':
                assert not cephadm_module.enter_host_maintenance('host1').exception_str
            else:
                success = remote.side_effect
                remote.side_effect = (OrchestratorError('timed out') if stop == 'timeout'
                                      else async_side_effect(([], [stop], 0)))
                with pytest.raises(OrchestratorError, match="ceph orch host maintenance exit host1"):
                    cephadm_module.enter_host_maintenance('host1')
                remote.side_effect = success
            assert host['status'] == 'maintenance'
            assert host['maintenance_noout'] == owned
            targets = [f'osd.{i}' for i in owned]
            assert mon.call_args_list == ([noout_call('set', targets)] if targets else [])
            mon.reset_mock()
            assert not cephadm_module.exit_host_maintenance('host1').exception_str
            assert mon.call_args_list == ([noout_call('unset', targets)] if targets else [])

    def test_maintenance_exit_without_record(self, cephadm_module):
        hostname = 'host1.example.com'
        with maintenance_host(cephadm_module, hostname) as (host, _, mon):
            host['status'] = 'maintenance'  # Older versions flagged the short hostname.
            assert not cephadm_module.exit_host_maintenance(hostname).exception_str
            assert mon.call_args_list == [noout_call('unset', ['host1'])]

    @pytest.mark.parametrize("offline", [False, True])
    def test_forced_exit_reports_remaining_noout(self, cephadm_module, offline):
        with maintenance_host(cephadm_module) as (host, _, mon):
            host.update(status='maintenance', maintenance_noout=[0, 1])
            if offline:
                cephadm_module.offline_hosts.add('host1')
                reason = 'The host is offline'
            else:
                mon.return_value = (-5, '', 'mon unavailable')
                with pytest.raises(OrchestratorError, match='Unable to unset noout'):
                    cephadm_module.exit_host_maintenance('host1')
                assert host['status'] == 'maintenance'
                assert host['maintenance_noout'] == [0, 1]
                mon.reset_mock()
                reason = 'Unsetting noout failed (rc=-5: mon unavailable)'
            retval = cephadm_module.exit_host_maintenance('host1', force=True, offline=offline)
            assert not retval.exception_str
            assert mon.call_args_list == ([] if offline else [noout_call('unset', ['osd.0', 'osd.1'])])
            assert not host['status']
            assert 'maintenance_noout' not in host
            assert reason in retval.result
            assert 'ceph osd unset-group noout osd.0 osd.1' in retval.result

    def test_maintenance_disables_then_enables_nvmeof_gateway(self, cephadm_module):
        daemon_id = 'pool1.grp1.host1.abcd'
        cephadm_module.spec_store.all_specs['nvmeof.pool1.grp1'] = ServiceSpec(
            service_type='nvmeof', service_id='pool1.grp1', pool='pool1', group='grp1')
        with maintenance_host(cephadm_module, daemons=(f'nvmeof.{daemon_id}',)) as (_, remote, mon):
            assert not cephadm_module.enter_host_maintenance('host1').exception_str
            assert mon.call_count == 1
            assert not cephadm_module.exit_host_maintenance('host1').exception_str
            assert mon.call_args_list == [
                mock.call({'prefix': f'nvme-gw {action}', 'id': f'client.nvmeof.{daemon_id}',
                           'pool': 'pool1', 'group': 'grp1'}) for action in ('disable', 'enable')]
            assert remote.call_args_list == [
                mock.call('host1', cephadmNoImage, 'host-maintenance', ['enter'], error_ok=True),
                mock.call('host1', cephadmNoImage, 'check-host', [], error_ok=False),
                mock.call('host1', cephadmNoImage, 'host-maintenance', ['exit'], error_ok=True),
            ]

    @mock.patch("cephadm.ssh.SSHManager._remote_connection")
    @mock.patch("cephadm.ssh.SSHManager._execute_command")
    @mock.patch("cephadm.ssh.SSHManager._check_execute_command")
    @mock.patch("cephadm.serve.CephadmServe._deploy_file_via_cephadm", new_callable=mock.AsyncMock)
    def test_etc_ceph(self, _deploy_file_via_cephadm, check_execute_command, execute_command, remote_connection, cephadm_module):
        _deploy_file_via_cephadm.side_effect = async_side_effect(None)
        check_execute_command.side_effect = async_side_effect('')
        execute_command.side_effect = async_side_effect(('{}', '', 0))
        remote_connection.side_effect = async_side_effect(mock.Mock())

        assert cephadm_module.manage_etc_ceph_ceph_conf is False

        with with_host(cephadm_module, 'test'):
            assert '/etc/ceph/ceph.conf' not in cephadm_module.cache.get_host_client_files('test')

        with with_host(cephadm_module, 'test'):
            cephadm_module.set_module_option('manage_etc_ceph_ceph_conf', True)
            cephadm_module.config_notify()
            assert cephadm_module.manage_etc_ceph_ceph_conf is True

            CephadmServe(cephadm_module)._write_all_client_files()
            # Make sure both ceph conf locations (default and per fsid) are called
            _deploy_file_via_cephadm.assert_has_calls(
                [
                    mock.call(
                        'test',
                        '/etc/ceph/ceph.conf',
                        b'',
                        0o644,
                        0,
                        0,
                    ),
                    mock.call(
                        'test',
                        '/var/lib/ceph/fsid/config/ceph.conf',
                        b'',
                        0o644,
                        0,
                        0,
                    ),
                ],
            )
            ceph_conf_files = cephadm_module.cache.get_host_client_files('test')
            assert len(ceph_conf_files) == 2
            assert '/etc/ceph/ceph.conf' in ceph_conf_files
            assert '/var/lib/ceph/fsid/config/ceph.conf' in ceph_conf_files

            # set extra config and expect that we deploy another ceph.conf
            cephadm_module._set_extra_ceph_conf('[mon]\nk=v')
            CephadmServe(cephadm_module)._write_all_client_files()
            _deploy_file_via_cephadm.assert_has_calls(
                [
                    mock.call(
                        'test',
                        '/etc/ceph/ceph.conf',
                        b'[mon]\nk=v\n',
                        0o644,
                        0,
                        0,
                    ),
                    mock.call(
                        'test',
                        '/var/lib/ceph/fsid/config/ceph.conf',
                        b'[mon]\nk=v\n',
                        0o644,
                        0,
                        0,
                    ),
                ],
            )
            # reload
            cephadm_module.cache.last_client_files = {}
            cephadm_module.cache.load()

            ceph_conf_files = cephadm_module.cache.get_host_client_files('test')
            assert len(ceph_conf_files) == 2
            assert '/etc/ceph/ceph.conf' in ceph_conf_files
            assert '/var/lib/ceph/fsid/config/ceph.conf' in ceph_conf_files

            # Make sure, _check_daemons does a redeploy due to monmap change:
            f1_before_digest = cephadm_module.cache.get_host_client_files('test')[
                '/etc/ceph/ceph.conf'][0]
            f2_before_digest = cephadm_module.cache.get_host_client_files(
                'test')['/var/lib/ceph/fsid/config/ceph.conf'][0]
            cephadm_module._set_extra_ceph_conf('[mon]\nk2=v2')
            CephadmServe(cephadm_module)._write_all_client_files()
            f1_after_digest = cephadm_module.cache.get_host_client_files('test')[
                '/etc/ceph/ceph.conf'][0]
            f2_after_digest = cephadm_module.cache.get_host_client_files(
                'test')['/var/lib/ceph/fsid/config/ceph.conf'][0]
            assert f1_before_digest != f1_after_digest
            assert f2_before_digest != f2_after_digest

    @mock.patch('cephadm.ssh.SSHManager._deploy_cephadm_binary_via_invoker',
                new_callable=mock.AsyncMock)
    @mock.patch('cephadm.ssh.SSHManager._write_remote_file', new_callable=mock.AsyncMock)
    def test_deploy_cephadm_binary_uses_write_remote_file_without_sudo_hardening(
            self, _write_remote_file, _deploy_via_invoker, cephadm_module):
        """Without sudo hardening, the mgr stages the cephadm binary via _write_remote_file."""
        cephadm_module.sudo_hardening = False
        cephadm_module.invoker_path = ''
        cephadm_module.cephadm_binary_path = (
            f'/var/lib/ceph/{cephadm_module._cluster_fsid}/cephadm.deadbeef')
        fake_bin = b'#!/usr/bin/fake-cephadm\n'
        cephadm_module._cephadm = fake_bin

        _write_remote_file.side_effect = async_side_effect(None)
        cephadm_module.wait_async(
            CephadmServe(cephadm_module)._deploy_cephadm_binary('testhost'))

        _write_remote_file.assert_called_once()
        _write_remote_file.assert_called_with(
            'testhost',
            cephadm_module.cephadm_binary_path,
            fake_bin,
            addr=None,
            mode=0o744,
        )
        _deploy_via_invoker.assert_not_called()

    @mock.patch("cephadm.inventory.HostCache.get_host_client_files")
    def test_dont_write_client_files_to_unreachable_hosts(self, _get_client_files, cephadm_module):
        cephadm_module.inventory.add_host(HostSpec('host1', '1.2.3.1'))  # online
        cephadm_module.inventory.add_host(HostSpec('host2', '1.2.3.2'))  # maintenance
        cephadm_module.inventory.add_host(HostSpec('host3', '1.2.3.3'))  # offline

        # mark host2 as maintenance and host3 as offline
        cephadm_module.inventory._inventory['host2']['status'] = 'maintenance'
        cephadm_module.offline_hosts.add('host3')

        # verify host2 and host3 are correctly marked as unreachable but host1 is not
        assert not cephadm_module.cache.is_host_unreachable('host1')
        assert cephadm_module.cache.is_host_unreachable('host2')
        assert cephadm_module.cache.is_host_unreachable('host3')

        _get_client_files.side_effect = Exception('Called _get_client_files')

        # with the online host, should call _get_client_files which
        # we have setup to raise an Exception
        with pytest.raises(Exception, match='Called _get_client_files'):
            CephadmServe(cephadm_module)._write_client_files({}, 'host1')

        # for the maintenance and offline host, _get_client_files should
        # not be called and it should just return immediately with nothing
        # having been raised
        CephadmServe(cephadm_module)._write_client_files({}, 'host2')
        CephadmServe(cephadm_module)._write_client_files({}, 'host3')

    @mock.patch('cephadm.serve.CephadmServe._run_cephadm', new_callable=mock.AsyncMock)
    def test_write_client_files_remove_calls_cephadm_remove_file(self, _run_cephadm, cephadm_module):
        _run_cephadm.return_value = ([''], [''], 0)
        cephadm_module.inventory.add_host(HostSpec('host1', '10.0.0.1'))
        cephadm_module.cache.prime_empty_host('host1')
        stale = '/var/lib/ceph/fsid/config/foo.keyring'
        cephadm_module.cache.update_client_file('host1', stale, 'digest', 0o600, 0, 0)
        CephadmServe(cephadm_module)._write_client_files({'host1': {}}, 'host1')
        _run_cephadm.assert_called_once()
        pos_args = _run_cephadm.call_args[0]
        # Bound method mock: call_args do not include self.
        assert pos_args[0:4] == ('host1', cephadmNoImage, 'remove-file', ['--path', stale])
        assert stale not in cephadm_module.cache.get_host_client_files('host1')

    @mock.patch('cephadm.CephadmOrchestrator.mon_command')
    @mock.patch("cephadm.inventory.HostCache.get_host_client_files")
    def test_dont_write_etc_ceph_client_files_when_turned_off(self, _get_client_files, _mon_command, cephadm_module):
        cephadm_module.keys.update(ClientKeyringSpec('keyring1', PlacementSpec(label='keyring1'), include_ceph_conf=False))
        cephadm_module.inventory.add_host(HostSpec('host1', '1.2.3.1', labels=['keyring1']))
        cephadm_module.cache.update_host_daemons('host1', {})

        _mon_command.return_value = (0, 'my-keyring', '')

        client_files = CephadmServe(cephadm_module)._calc_client_files()

        assert 'host1' in client_files
        assert '/etc/ceph/ceph.keyring1.keyring' in client_files['host1']
        assert '/etc/ceph/ceph.conf' not in client_files['host1']

    def test_etc_ceph_init(self):
        with with_cephadm_module({'manage_etc_ceph_ceph_conf': True}) as m:
            assert m.manage_etc_ceph_ceph_conf is True

    @mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
    @mock.patch("cephadm.CephadmOrchestrator.extra_ceph_conf")
    def test_extra_ceph_conf(self, _extra_ceph_conf, _check_mon_cmd, cephadm_module: CephadmOrchestrator):
        # settings put into the [global] section in the extra conf
        # need to be appended to existing [global] section in given
        # minimal ceph conf, but anything in another section (e.g. [mon])
        # needs to continue to be its own section

        # this is the conf "ceph generate-minimal-conf" will return in this test
        _check_mon_cmd.return_value = (0, """[global]
global_k1 = global_v1
global_k2 = global_v2
[mon]
mon_k1 = mon_v1
[osd]
osd_k1 = osd_v1
osd_k2 = osd_v2
""", '')

        # test with extra ceph conf that has some of the sections from minimal conf
        _extra_ceph_conf.return_value = CephadmOrchestrator.ExtraCephConf(conf="""[mon]
mon_k2 = mon_v2
[global]
global_k3 = global_v3
""", last_modified=datetime_now())

        expected_combined_conf = """[global]
global_k1 = global_v1
global_k2 = global_v2
global_k3 = global_v3

[mon]
mon_k1 = mon_v1
mon_k2 = mon_v2

[osd]
osd_k1 = osd_v1
osd_k2 = osd_v2
"""

        assert cephadm_module.get_minimal_ceph_conf() == expected_combined_conf

    def test_client_keyrings_special_host_labels(self, cephadm_module):
        cephadm_module.inventory.add_host(HostSpec('host1', labels=['keyring1']))
        cephadm_module.inventory.add_host(HostSpec('host2', labels=['keyring1', SpecialHostLabels.DRAIN_DAEMONS]))
        cephadm_module.inventory.add_host(HostSpec('host3', labels=['keyring1', SpecialHostLabels.DRAIN_DAEMONS, SpecialHostLabels.DRAIN_CONF_KEYRING]))
        # hosts need to be marked as having had refresh to be available for placement
        # so "refresh" with empty daemon list
        cephadm_module.cache.update_host_daemons('host1', {})
        cephadm_module.cache.update_host_daemons('host2', {})
        cephadm_module.cache.update_host_daemons('host3', {})

        assert 'host1' in [h.hostname for h in cephadm_module.cache.get_conf_keyring_available_hosts()]
        assert 'host2' in [h.hostname for h in cephadm_module.cache.get_conf_keyring_available_hosts()]
        assert 'host3' not in [h.hostname for h in cephadm_module.cache.get_conf_keyring_available_hosts()]

        assert 'host1' not in [h.hostname for h in cephadm_module.cache.get_conf_keyring_draining_hosts()]
        assert 'host2' not in [h.hostname for h in cephadm_module.cache.get_conf_keyring_draining_hosts()]
        assert 'host3' in [h.hostname for h in cephadm_module.cache.get_conf_keyring_draining_hosts()]

        cephadm_module.keys.update(ClientKeyringSpec('keyring1', PlacementSpec(label='keyring1')))

        with mock.patch("cephadm.module.CephadmOrchestrator.mon_command") as _mon_cmd:
            _mon_cmd.return_value = (0, 'real-keyring', '')
            client_files = CephadmServe(cephadm_module)._calc_client_files()
            assert 'host1' in client_files.keys()
            assert '/etc/ceph/ceph.keyring1.keyring' in client_files['host1'].keys()
            assert 'host2' in client_files.keys()
            assert '/etc/ceph/ceph.keyring1.keyring' in client_files['host2'].keys()
            assert 'host3' not in client_files.keys()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_registry_login(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        def check_registry_credentials(url, username, password):
            assert json.loads(cephadm_module.get_store('registry_credentials')) == {'registry_credentials': [{'url': url, 'username': username, 'password': password}]}

        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            # test successful login with valid args
            code, out, err = cephadm_module.registry_login('test-url', 'test-user', 'test-password')
            assert out == 'registry login scheduled'
            assert err == ''
            check_registry_credentials('test-url', 'test-user', 'test-password')

            # test bad login attempt with invalid args
            code, out, err = cephadm_module.registry_login('bad-args')
            assert err == ("Invalid arguments. Please provide arguments <url> <username> <password> "
                           "or -i <login credentials json file>")
            check_registry_credentials('test-url', 'test-user', 'test-password')

            # test bad login using invalid json file
            code, out, err = cephadm_module.registry_login(
                None, None, None, '{"bad-json": "bad-json"}')
            assert err == ("json provided for custom registry login did not include all necessary fields. "
                           "Please setup json file as\n"
                           "{\n"
                           " \"url\": \"REGISTRY_URL\",\n"
                           " \"username\": \"REGISTRY_USERNAME\",\n"
                           " \"password\": \"REGISTRY_PASSWORD\"\n"
                           "}\n")
            check_registry_credentials('test-url', 'test-user', 'test-password')

            # test  good login using valid json file
            good_json = ("{\"url\": \"" + "json-url" + "\", \"username\": \"" + "json-user" + "\", "
                         " \"password\": \"" + "json-pass" + "\"}")
            code, out, err = cephadm_module.registry_login(None, None, None, good_json)
            assert out == 'registry login scheduled'
            assert err == ''
            check_registry_credentials('json-url', 'json-user', 'json-pass')

            # test bad login where args are valid but login command fails
            _run_cephadm.side_effect = async_side_effect(('{}', 'error', 1))
            code, out, err = cephadm_module.registry_login('fail-url', 'fail-user', 'fail-password')
            assert err == 'Host test failed to login to all registries'
            check_registry_credentials('json-url', 'json-user', 'json-pass')

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm(json.dumps({
        'image_id': 'image_id',
                    'repo_digests': ['image@repo_digest'],
    })))
    @pytest.mark.parametrize("use_repo_digest",
                             [
                                 False,
                                 True
                             ])
    def test_upgrade_run(self, use_repo_digest, cephadm_module: CephadmOrchestrator):
        cephadm_module.use_repo_digest = use_repo_digest

        with with_host(cephadm_module, 'test', refresh_hosts=False):
            cephadm_module.set_container_image('global', 'image')

            if use_repo_digest:

                CephadmServe(cephadm_module).convert_tags_to_repo_digest()

            _, image, _ = cephadm_module.check_mon_command({
                'prefix': 'config get',
                'who': 'global',
                'key': 'container_image',
            })
            if use_repo_digest:
                assert image == 'image@repo_digest'
            else:
                assert image == 'image'

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_ceph_volume_no_filter_for_batch(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        error_message = """cephadm exited with an error code: 1, stderr:/usr/bin/podman:stderr usage: ceph-volume inventory [-h] [--format {plain,json,json-pretty}] [path]/usr/bin/podman:stderr ceph-volume inventory: error: unrecognized arguments: --filter-for-batch
Traceback (most recent call last):
  File "<stdin>", line 6112, in <module>
  File "<stdin>", line 1299, in _infer_fsid
  File "<stdin>", line 1382, in _infer_image
  File "<stdin>", line 3612, in command_ceph_volume
  File "<stdin>", line 1061, in call_throws"""

        with with_host(cephadm_module, 'test'):
            _run_cephadm.reset_mock()
            _run_cephadm.side_effect = OrchestratorError(error_message)

            s = CephadmServe(cephadm_module)._refresh_host_devices('test')
            assert s == 'host test `cephadm ceph-volume` failed: ' + error_message

            assert _run_cephadm.mock_calls == [
                mock.call('test', 'osd', 'ceph-volume',
                          ['--', '--log-level', 'info', 'inventory', '--format=json-pretty', '--filter-for-batch'], image='',
                          no_fsid=False, error_ok=False, log_output=False, use_current_daemon_image=False, timeout=None),
                mock.call('test', 'osd', 'ceph-volume',
                          ['--', '--log-level', 'info', 'inventory', '--format=json-pretty'], image='',
                          no_fsid=False, error_ok=False, log_output=False, use_current_daemon_image=False, timeout=None),
            ]

    @mock.patch("cephadm.ssh.SSHManager._remote_connection")
    @mock.patch("cephadm.ssh.SSHManager._execute_command")
    @mock.patch("cephadm.ssh.SSHManager._check_execute_command")
    def test_run_cephadm_error_includes_host(
        self, check_execute_command, execute_command, remote_connection,
        cephadm_module: CephadmOrchestrator,
    ):
        """OrchestratorError from _run_cephadm must name the host while
        keeping the existing 'cephadm exited with an error code:' prefix
        that callers match on.
        """
        remote_connection.side_effect = async_side_effect(mock.Mock())
        check_execute_command.side_effect = async_side_effect('/usr/bin/python3')
        # Succeed check-host during add_host; fail the explicit error_ok=False call.
        responses = [
            ('', '', 0),
            ('', 'boom', 1),
        ]

        async def _execute_seq(host, cmd, *args, **kwargs):
            if responses:
                return responses.pop(0)
            return ('', '', 0)

        execute_command.side_effect = _execute_seq

        with with_host(cephadm_module, 'test', refresh_hosts=False):
            with pytest.raises(OrchestratorError) as err:
                cephadm_module.wait_async(
                    CephadmServe(cephadm_module)._run_cephadm(
                        'test', cephadmNoImage, 'ls', [],
                        error_ok=False, no_fsid=True))
            msg = str(err.value)
            assert msg.startswith('cephadm exited with an error code: 1')
            assert 'on host test' in msg
            assert 'stderr: boom' in msg

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_osd_activate_datadevice(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test', refresh_hosts=False):
            with with_osd_daemon(cephadm_module, _run_cephadm, 'test', 1):
                pass

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_osd_activate_datadevice_fail(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test', refresh_hosts=False):
            cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
                'osds': [
                    {
                        'osd': 1,
                        'up_from': 0,
                        'uuid': 'uuid'
                    }
                ]
            })

            ceph_volume_lvm_list = {
                '1': [{
                    'tags': {
                        'ceph.cluster_fsid': cephadm_module._cluster_fsid,
                        'ceph.osd_fsid': 'uuid',
                        'ceph.osdspec_affinity': '',
                    },
                    'type': 'data'
                }]
            }
            _run_cephadm.reset_mock(return_value=True, side_effect=True)

            async def _r_c(*args, **kwargs):
                if 'ceph-volume' in args:
                    return (json.dumps(ceph_volume_lvm_list), '', 0)
                else:
                    assert ['_orch', 'deploy'] in args
                    raise OrchestratorError("let's fail somehow")
            _run_cephadm.side_effect = _r_c
            assert cephadm_module._osd_activate(
                ['test']).stderr == "let's fail somehow"
            with pytest.raises(AssertionError):
                cephadm_module.assert_issued_mon_command({
                    'prefix': 'auth rm',
                    'entity': 'osd.1',
                })

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_osd_activate_datadevice_dbdevice(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test', refresh_hosts=False):

            async def _ceph_volume_list(s, host, entity, cmd, **kwargs):
                logging.info(f'ceph-volume cmd: {cmd}')
                if 'raw' in cmd:
                    return json.dumps({
                        "21a4209b-f51b-4225-81dc-d2dca5b8b2f5": {
                            "ceph_fsid": "64c84f19-fe1d-452a-a731-ab19dc144aa8",
                            "device": "/dev/loop0",
                            "osd_id": 21,
                            "osd_uuid": "21a4209b-f51b-4225-81dc-d2dca5b8b2f5",
                            "type": "bluestore"
                        },
                    }), '', 0
                if 'lvm' in cmd:
                    return json.dumps({
                        '1': [{
                            'tags': {
                                'ceph.cluster_fsid': cephadm_module._cluster_fsid,
                                'ceph.osd_fsid': 'uuid',
                                'ceph.osdspec_affinity': '',
                            },
                            'type': 'data'
                        }, {
                            'tags': {
                                'ceph.cluster_fsid': cephadm_module._cluster_fsid,
                                'ceph.osd_fsid': 'uuid',
                                'ceph.osdspec_affinity': '',
                            },
                            'type': 'db'
                        }]
                    }), '', 0
                return '{}', '', 0

            with with_osd_daemon(cephadm_module, _run_cephadm, 'test', 1, ceph_volume_lvm_list=_ceph_volume_list):
                pass

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_osd_count(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        dg = DriveGroupSpec(service_id='', data_devices=DeviceSelection(all=True))
        with with_host(cephadm_module, 'test', refresh_hosts=False):
            with with_service(cephadm_module, dg, host='test'):
                with with_osd_daemon(cephadm_module, _run_cephadm, 'test', 1):
                    assert wait(cephadm_module, cephadm_module.describe_service())[0].size == 1

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_host_rm_last_admin(self, cephadm_module: CephadmOrchestrator):
        with pytest.raises(OrchestratorError):
            with with_host(cephadm_module, 'test', refresh_hosts=False, rm_with_force=False):
                cephadm_module.inventory.add_label('test', SpecialHostLabels.ADMIN)
                pass
            assert False
        with with_host(cephadm_module, 'test1', refresh_hosts=False, rm_with_force=True):
            with with_host(cephadm_module, 'test2', refresh_hosts=False, rm_with_force=False):
                cephadm_module.inventory.add_label('test2', SpecialHostLabels.ADMIN)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_remove_host_crush_leftover_osds(self, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test', refresh_hosts=False, rm_with_force=True):
            with mock.patch.object(
                    cephadm_module, 'check_mon_command',
                    side_effect=MonCommandFailed(
                        'osd crush remove failed: (39) Directory not empty retval: -39')):
                out = wait(cephadm_module, cephadm_module.remove_host(
                    'test', force=True, rm_crush_entry=True))
            assert 'OSDs may still be present' in out
            assert 'ceph orch host drain test' in out

    @pytest.mark.parametrize("facts, settings, expected_value",
                             [
                                 # All options are available on all hosts
                                 (
                                     {
                                         "host1":
                                         {
                                             "sysctl_options":
                                             {
                                                 'opt1': 'val1',
                                                 'opt2': 'val2',
                                             }
                                         },
                                         "host2":
                                         {
                                             "sysctl_options":
                                             {
                                                 'opt1': '',
                                                 'opt2': '',
                                             }
                                         },
                                     },
                                     {'opt1', 'opt2'},  # settings
                                     {'host1': [], 'host2': []}  # expected_value
                                 ),
                                 # opt1 is missing on host 1, opt2 is missing on host2
                                 ({
                                     "host1":
                                     {
                                         "sysctl_options":
                                         {
                                             'opt2': '',
                                             'optX': '',
                                         }
                                     },
                                     "host2":
                                     {
                                         "sysctl_options":
                                         {
                                             'opt1': '',
                                             'opt3': '',
                                             'opt4': '',
                                         }
                                     },
                                 },
                                     {'opt1', 'opt2'},  # settings
                                     {'host1': ['opt1'], 'host2': ['opt2']}  # expected_value
                                 ),
                                 # All options are missing on all hosts
                                 ({
                                     "host1":
                                     {
                                         "sysctl_options":
                                         {
                                         }
                                     },
                                     "host2":
                                     {
                                         "sysctl_options":
                                         {
                                         }
                                     },
                                 },
                                     {'opt1', 'opt2'},  # settings
                                     {'host1': ['opt1', 'opt2'], 'host2': [
                                         'opt1', 'opt2']}  # expected_value
                                 ),
                             ]
                             )
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_tuned_profiles_settings_validation(self, facts, settings, expected_value, cephadm_module):
        with with_host(cephadm_module, 'test'):
            spec = mock.Mock()
            spec.settings = sorted(settings)
            spec.placement.filter_matching_hostspecs = mock.Mock()
            spec.placement.filter_matching_hostspecs.return_value = ['host1', 'host2']
            cephadm_module.cache.facts = facts
            assert cephadm_module._validate_tunedprofile_settings(spec) == expected_value

    @mock.patch("cephadm.CephadmOrchestrator.update_maintenance_healthcheck", lambda _: None)
    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_tuned_profiles_validation(self, cephadm_module):
        with with_host(cephadm_module, 'test'):

            with pytest.raises(OrchestratorError, match="^Invalid placement specification.+"):
                spec = mock.Mock()
                spec.settings = {'a': 'b'}
                spec.placement = PlacementSpec(hosts=[])
                cephadm_module._validate_tuned_profile_spec(spec)

            with pytest.raises(OrchestratorError, match="Invalid spec: settings section cannot be empty."):
                spec = mock.Mock()
                spec.settings = {}
                spec.placement = PlacementSpec(hosts=['host1', 'host2'])
                cephadm_module._validate_tuned_profile_spec(spec)

            with pytest.raises(OrchestratorError, match="^Placement 'count' field is no supported .+"):
                spec = mock.Mock()
                spec.settings = {'a': 'b'}
                spec.placement = PlacementSpec(count=1)
                cephadm_module._validate_tuned_profile_spec(spec)

            with pytest.raises(OrchestratorError, match="^Placement 'count_per_host' field is no supported .+"):
                spec = mock.Mock()
                spec.settings = {'a': 'b'}
                spec.placement = PlacementSpec(count_per_host=1, label='foo')
                cephadm_module._validate_tuned_profile_spec(spec)

            with pytest.raises(OrchestratorError, match="^Found invalid host"):
                spec = mock.Mock()
                spec.settings = {'a': 'b'}
                spec.placement = PlacementSpec(hosts=['host1', 'host2'])
                cephadm_module.inventory = mock.Mock()
                cephadm_module.inventory.all_specs = mock.Mock(
                    return_value=[mock.Mock().hostname, mock.Mock().hostname])
                cephadm_module._validate_tuned_profile_spec(spec)

    def test_set_unmanaged(self, cephadm_module):
        cephadm_module.spec_store._specs['crash'] = ServiceSpec('crash', unmanaged=False)
        assert not cephadm_module.spec_store._specs['crash'].unmanaged
        cephadm_module.spec_store.set_unmanaged('crash', True)
        assert cephadm_module.spec_store._specs['crash'].unmanaged
        cephadm_module.spec_store.set_unmanaged('crash', False)
        assert not cephadm_module.spec_store._specs['crash'].unmanaged

    def test_unmanaged_noop_note(self, cephadm_module):
        # No matching spec (e.g. bare "osd" / adopted OSDs): no note — actions still run.
        assert cephadm_module._unmanaged_noop_note('osd') is None

        cephadm_module.spec_store._specs['rgw.foo'] = ServiceSpec(
            'rgw', service_id='foo', unmanaged=False)
        assert cephadm_module._unmanaged_noop_note('rgw.foo') is None

        cephadm_module.spec_store.set_unmanaged('rgw.foo', True)
        note = cephadm_module._unmanaged_noop_note('rgw.foo')
        assert note is not None
        assert 'rgw.foo is unmanaged' in note
        assert 'set-managed rgw.foo' in note

        # Unmanaged OSD drive-group: note is expected (apply/reconcile no-ops).
        cephadm_module.spec_store._specs['osd.hdd'] = DriveGroupSpec(
            service_id='hdd', unmanaged=True)
        note = cephadm_module._unmanaged_noop_note('osd.hdd')
        assert note is not None
        assert 'osd.hdd is unmanaged' in note

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_unmanaged_daemon_action_note(self, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test'):
            # Deploy managed first, then mark unmanaged (add_daemon would overwrite the flag).
            with with_service(cephadm_module,
                              RGWSpec(service_id='myrgw.foobar'),
                              host='test') as d_names:
                assert d_names
                cephadm_module.spec_store.set_unmanaged('rgw.myrgw.foobar', True)
                d_name = d_names[0]
                msg = wait(cephadm_module, cephadm_module.daemon_action('redeploy', d_name))
                assert msg.startswith(f"Scheduled to redeploy {d_name} on host 'test'")
                assert 'rgw.myrgw.foobar is unmanaged' in msg
                assert 'set-managed rgw.myrgw.foobar' in msg

                # Bare "osd" (no matching unmanaged drive-group) must not warn.
                assert cephadm_module._unmanaged_noop_note('osd') is None

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_daemon_action_host_in_maintenance(self, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, RGWSpec(service_id='myrgw.foobar'),
                              host='test') as d_names:
                d_name = d_names[0]
                cephadm_module.inventory._inventory['test']['status'] = 'maintenance'
                try:
                    note = ('NOTE: host test is in maintenance mode. The operation will take'
                            ' effect only after `ceph orch host maintenance exit test`.')
                    for action in ('start', 'stop', 'restart', 'redeploy', 'reconfig'):
                        # force=True so ok_to_stop doesn't reject our single rgw daemon
                        msg = wait(cephadm_module,
                                   cephadm_module.daemon_action(action, d_name, force=True))
                        assert (msg == f"Scheduled to {action} {d_name} on host 'test'"
                                f'\n{note}')
                    msg = wait(cephadm_module,
                               cephadm_module.daemon_action('redeploy', d_name,
                                                            image='quay.io/ceph/ceph:v20'))
                    assert msg.startswith(f"Scheduled to redeploy {d_name} on host 'test'")
                    assert note in msg
                    # actions are queued: none of them are dropped, they wait
                    # for the host to exit maintenance
                    assert cephadm_module.cache.get_scheduled_daemon_action(
                        'test', d_name) is not None
                finally:
                    cephadm_module.inventory._inventory['test']['status'] = ''
                cephadm_module.cache.rm_scheduled_daemon_action('test', d_name)

                # once out of maintenance the note is gone
                msg = wait(cephadm_module, cephadm_module.daemon_action('redeploy', d_name))
                assert msg == f"Scheduled to redeploy {d_name} on host 'test'"

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    def test_check_daemons_skips_maintenance_host(self, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, RGWSpec(service_id='myrgw.foobar'),
                              host='test') as d_names:
                d_name = d_names[0]
                # e.g. scheduled before the host entered maintenance
                cephadm_module.cache.schedule_daemon_action('test', d_name, 'redeploy')
                cephadm_module.inventory._inventory['test']['status'] = 'maintenance'
                try:
                    with mock.patch.object(cephadm_module, '_daemon_action') as _daemon_action:
                        CephadmServe(cephadm_module)._check_daemons()
                        _daemon_action.assert_not_called()
                    # kept so it is carried out once maintenance is exited
                    assert cephadm_module.cache.get_scheduled_daemon_action(
                        'test', d_name) == 'redeploy'
                finally:
                    cephadm_module.inventory._inventory['test']['status'] = ''
                cephadm_module.cache.rm_scheduled_daemon_action('test', d_name)

    def test_inventory_known_hostnames(self, cephadm_module):
        cephadm_module.inventory.add_host(HostSpec('host1', '1.2.3.1'))
        cephadm_module.inventory.add_host(HostSpec('host2', '1.2.3.2'))
        cephadm_module.inventory.add_host(HostSpec('host3.domain', '1.2.3.3'))
        cephadm_module.inventory.add_host(HostSpec('host4.domain', '1.2.3.4'))
        cephadm_module.inventory.add_host(HostSpec('host5', '1.2.3.5'))

        # update_known_hostname expects args to be <hostname, shortname, fqdn>
        # as are gathered from cephadm gather-facts. Although, passing the
        # names in the wrong order should actually have no effect on functionality
        cephadm_module.inventory.update_known_hostnames('host1', 'host1', 'host1.domain')
        cephadm_module.inventory.update_known_hostnames('host2.domain', 'host2', 'host2.domain')
        cephadm_module.inventory.update_known_hostnames('host3', 'host3', 'host3.domain')
        cephadm_module.inventory.update_known_hostnames('host4.domain', 'host4', 'host4.domain')
        cephadm_module.inventory.update_known_hostnames('host5', 'host5', 'host5')

        assert 'host1' in cephadm_module.inventory
        assert 'host1.domain' in cephadm_module.inventory
        assert cephadm_module.inventory.get_addr('host1') == '1.2.3.1'
        assert cephadm_module.inventory.get_addr('host1.domain') == '1.2.3.1'

        assert 'host2' in cephadm_module.inventory
        assert 'host2.domain' in cephadm_module.inventory
        assert cephadm_module.inventory.get_addr('host2') == '1.2.3.2'
        assert cephadm_module.inventory.get_addr('host2.domain') == '1.2.3.2'

        assert 'host3' in cephadm_module.inventory
        assert 'host3.domain' in cephadm_module.inventory
        assert cephadm_module.inventory.get_addr('host3') == '1.2.3.3'
        assert cephadm_module.inventory.get_addr('host3.domain') == '1.2.3.3'

        assert 'host4' in cephadm_module.inventory
        assert 'host4.domain' in cephadm_module.inventory
        assert cephadm_module.inventory.get_addr('host4') == '1.2.3.4'
        assert cephadm_module.inventory.get_addr('host4.domain') == '1.2.3.4'

        assert 'host4.otherdomain' not in cephadm_module.inventory
        with pytest.raises(OrchestratorError):
            cephadm_module.inventory.get_addr('host4.otherdomain')

        assert 'host5' in cephadm_module.inventory
        assert cephadm_module.inventory.get_addr('host5') == '1.2.3.5'
        with pytest.raises(OrchestratorError):
            cephadm_module.inventory.get_addr('host5.domain')

    def test_async_timeout_handler(self, cephadm_module):
        cephadm_module.default_cephadm_command_timeout = 900

        async def _timeout():
            raise asyncio.TimeoutError

        with pytest.raises(OrchestratorError, match=r'Command timed out \(default 900 second timeout\)'):
            with cephadm_module.async_timeout_handler():
                cephadm_module.wait_async(_timeout())

        with pytest.raises(OrchestratorError, match=r'Command timed out on host hostA \(default 900 second timeout\)'):
            with cephadm_module.async_timeout_handler('hostA'):
                cephadm_module.wait_async(_timeout())

        with pytest.raises(OrchestratorError, match=r'Command "testing" timed out \(default 900 second timeout\)'):
            with cephadm_module.async_timeout_handler(cmd='testing'):
                cephadm_module.wait_async(_timeout())

        with pytest.raises(OrchestratorError, match=r'Command "testing" timed out on host hostB \(default 900 second timeout\)'):
            with cephadm_module.async_timeout_handler('hostB', 'testing'):
                cephadm_module.wait_async(_timeout())

        with pytest.raises(OrchestratorError, match=r'Command timed out \(non-default 111 second timeout\)'):
            with cephadm_module.async_timeout_handler(timeout=111):
                cephadm_module.wait_async(_timeout())

        with pytest.raises(OrchestratorError, match=r'Command "very slow" timed out on host hostC \(non-default 999 second timeout\)'):
            with cephadm_module.async_timeout_handler('hostC', 'very slow', 999):
                cephadm_module.wait_async(_timeout())

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.CephadmOrchestrator.remove_osds")
    @mock.patch("cephadm.CephadmOrchestrator.add_host_label", lambda *a, **kw: None)
    @mock.patch("cephadm.inventory.HostCache.get_daemons_by_host", lambda *a, **kw: [])
    def test_host_drain_zap(self, _rm_osds, cephadm_module):
        # pass force=true in these tests to bypass _admin label check
        with with_host(cephadm_module, 'test', refresh_hosts=False, rm_with_force=True):
            cephadm_module.drain_host('test', force=True, zap_osd_devices=False)
            _rm_osds.assert_called_with([], zap=False)

        with with_host(cephadm_module, 'test', refresh_hosts=False, rm_with_force=True):
            cephadm_module.drain_host('test', force=True, zap_osd_devices=True)
            _rm_osds.assert_called_with([], zap=True)

        with pytest.raises(OrchestratorError, match=r"Cannot find host 'host1' in the inventory."):
            cephadm_module.drain_host('host1', force=True, zap_osd_devices=True)
            _rm_osds.assert_called_with([], zap=True)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.CephadmOrchestrator.remove_osds")
    @mock.patch("cephadm.CephadmOrchestrator.add_host_label", lambda *a, **kw: None)
    def test_host_drain_error_osds(self, _rm_osds, cephadm_module):
        error_dd = DaemonDescription(
            daemon_type='osd', daemon_id='0', hostname='test',
            status=DaemonDescriptionStatus.error)
        running_dd = DaemonDescription(
            daemon_type='osd', daemon_id='1', hostname='test',
            status=DaemonDescriptionStatus.running)
        with with_host(cephadm_module, 'test', refresh_hosts=False, rm_with_force=True):
            with mock.patch.object(cephadm_module.cache, 'get_daemons_by_host',
                                   return_value=[error_dd, running_dd]):
                cephadm_module.drain_host('test', force=True, zap_osd_devices=True)
            _rm_osds.assert_any_call(['0'], zap=True, force=True)
            _rm_osds.assert_any_call(['1'], zap=True)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
    @mock.patch("cephadm.CephadmOrchestrator.stop_remove_osds")
    @mock.patch("cephadm.inventory.HostCache.get_daemons_by_host", lambda *a, **kw: [])
    def test_stop_host_drain(self, _stop_rm_osds, cephadm_module):
        # pass force=true in these tests to bypass _admin label check
        with with_host(cephadm_module, 'host1', refresh_hosts=False, rm_with_force=True):
            cephadm_module.drain_host('host1')
            cephadm_module.stop_drain_host('host1')
            _stop_rm_osds.assert_called_with([])

    def test_process_ls_output(self, cephadm_module):
        sample_ls_output = """[
    {
        "style": "cephadm:v1",
        "name": "mon.vm-00",
        "fsid": "588f83ba-5995-11ee-9e94-52540057a206",
        "systemd_unit": "ceph-588f83ba-5995-11ee-9e94-52540057a206@mon.vm-00",
        "enabled": true,
        "state": "running",
        "service_name": "mon",
        "ports": [],
        "ip": null,
        "deployed_by": [
            "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3"
        ],
        "rank": null,
        "rank_generation": null,
        "extra_container_args": null,
        "extra_entrypoint_args": null,
        "memory_request": null,
        "memory_limit": null,
        "container_id": "b170b964a6e2918955362eb36195627c6086d3f859d4ebce2ee13f3ee4738733",
        "container_image_name": "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3",
        "container_image_id": "674eb38037f1555bb7884ede5db47f1749486e7f12ecb416e34ada87c9934e55",
        "container_image_digests": [
            "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3"
        ],
        "memory_usage": 56214159,
        "cpu_percentage": "2.32%",
        "version": "18.0.0-5185-g7b3a4f2b",
        "started": "2023-09-22T22:31:11.752300Z",
        "created": "2023-09-22T22:15:24.121387Z",
        "deployed": "2023-09-22T22:31:10.383431Z",
        "configured": "2023-09-22T22:31:11.859440Z"
    },
    {
        "style": "cephadm:v1",
        "name": "mgr.vm-00.mpexeg",
        "fsid": "588f83ba-5995-11ee-9e94-52540057a206",
        "systemd_unit": "ceph-588f83ba-5995-11ee-9e94-52540057a206@mgr.vm-00.mpexeg",
        "enabled": true,
        "state": "running",
        "service_name": "mgr",
        "ports": [
            8443,
            9283,
            8765
        ],
        "ip": null,
        "deployed_by": [
            "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3"
        ],
        "rank": null,
        "rank_generation": null,
        "extra_container_args": null,
        "extra_entrypoint_args": null,
        "memory_request": null,
        "memory_limit": null,
        "container_id": "6e7756cef553a25a2a84227e8755d3d25046b9cd8758b23c698d34b3af895242",
        "container_image_name": "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3",
        "container_image_id": "674eb38037f1555bb7884ede5db47f1749486e7f12ecb416e34ada87c9934e55",
        "container_image_digests": [
            "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3"
        ],
        "memory_usage": 529740595,
        "cpu_percentage": "8.35%",
        "version": "18.0.0-5185-g7b3a4f2b",
        "started": "2023-09-22T22:30:18.587021Z",
        "created": "2023-09-22T22:15:29.101409Z",
        "deployed": "2023-09-22T22:30:17.339114Z",
        "configured": "2023-09-22T22:30:18.758122Z"
    },
    {
        "style": "cephadm:v1",
        "name": "agent.vm-00",
        "fsid": "588f83ba-5995-11ee-9e94-52540057a206",
        "systemd_unit": "ceph-588f83ba-5995-11ee-9e94-52540057a206@agent.vm-00",
        "enabled": true,
        "state": "running",
        "service_name": "agent",
        "ports": [],
        "ip": null,
        "deployed_by": [
            "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3"
        ],
        "rank": null,
        "rank_generation": null,
        "extra_container_args": null,
        "extra_entrypoint_args": null,
        "container_id": null,
        "container_image_name": null,
        "container_image_id": null,
        "container_image_digests": null,
        "version": null,
        "started": null,
        "created": "2023-09-22T22:33:34.708289Z",
        "deployed": null,
        "configured": "2023-09-22T22:33:34.722289Z"
    },
    {
        "style": "cephadm:v1",
        "name": "osd.0",
        "fsid": "588f83ba-5995-11ee-9e94-52540057a206",
        "systemd_unit": "ceph-588f83ba-5995-11ee-9e94-52540057a206@osd.0",
        "enabled": true,
        "state": "running",
        "service_name": "osd.foo",
        "ports": [],
        "ip": null,
        "deployed_by": [
            "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3"
        ],
        "rank": null,
        "rank_generation": null,
        "extra_container_args": null,
        "extra_entrypoint_args": null,
        "memory_request": null,
        "memory_limit": null,
        "container_id": "93f71c60820b86901a45b3b1fe3dba3e3e677b37fd22310b7e7da3f67bb8ccd6",
        "container_image_name": "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3",
        "container_image_id": "674eb38037f1555bb7884ede5db47f1749486e7f12ecb416e34ada87c9934e55",
        "container_image_digests": [
            "quay.io/adk3798/ceph@sha256:ff374767a4568f6d11a941ab763e7732cd7e071362328f7b6a7891bc4852a3a3"
        ],
        "memory_usage": 73410805,
        "cpu_percentage": "6.54%",
        "version": "18.0.0-5185-g7b3a4f2b",
        "started": "2023-09-22T22:41:29.019587Z",
        "created": "2023-09-22T22:41:03.615080Z",
        "deployed": "2023-09-22T22:41:24.965222Z",
        "configured": "2023-09-22T22:41:29.119250Z"
    }
]"""

        now = str_to_datetime('2023-09-22T22:45:29.119250Z')
        cephadm_module._cluster_fsid = '588f83ba-5995-11ee-9e94-52540057a206'
        with mock.patch("cephadm.module.datetime_now", lambda: now):
            cephadm_module._process_ls_output('vm-00', json.loads(sample_ls_output))
            assert 'vm-00' in cephadm_module.cache.daemons
            assert 'mon.vm-00' in cephadm_module.cache.daemons['vm-00']
            assert 'mgr.vm-00.mpexeg' in cephadm_module.cache.daemons['vm-00']
            assert 'agent.vm-00' in cephadm_module.cache.daemons['vm-00']
            assert 'osd.0' in cephadm_module.cache.daemons['vm-00']

            daemons = cephadm_module.cache.get_daemons_by_host('vm-00')
            c_img_ids = [dd.container_image_id for dd in daemons if dd.daemon_type != 'agent']
            assert all(c_img_id == '674eb38037f1555bb7884ede5db47f1749486e7f12ecb416e34ada87c9934e55' for c_img_id in c_img_ids)
            last_refreshes = [dd.last_refresh for dd in daemons]
            assert all(lrf == now for lrf in last_refreshes)
            versions = [dd.version for dd in daemons if dd.daemon_type != 'agent']
            assert all(version == '18.0.0-5185-g7b3a4f2b' for version in versions)

            osd = cephadm_module.cache.get_daemons_by_type('osd', 'vm-00')[0]
            assert osd.cpu_percentage == '6.54%'
            assert osd.memory_usage == 73410805
            assert osd.created == str_to_datetime('2023-09-22T22:41:03.615080Z')

    @mock.patch("cephadm.inventory.HostCache.get_daemons_by_service")
    @mock.patch("cephadm.inventory.SpecStore.get_specs_by_type")
    @mock.patch("cephadm.inventory.SpecStore.__getitem__")
    def test_nvmeof_build_blocking_daemon_hosts(
        self,
        _spec_store_get_item,
        _get_specs_by_type,
        _get_daemons_by_service,
        cephadm_module: CephadmOrchestrator
    ):
        # for nvmeof, the blocking daemon host list should be all hosts with an nvmeof
        # daemon that belongs to a service with a different "group" parameter
        nvmeof_services = [
            ServiceSpec(service_type='nvmeof', pool='foo', group='foo', service_id='foo.foo'),
            ServiceSpec(service_type='nvmeof', pool='bar', group='bar', service_id='bar.bar')
        ]
        nvmeof_foo_daemons = [
            DaemonDescription(daemon_type='nvmeof', daemon_id='foo.foo.host1', hostname='host1'),
            DaemonDescription(daemon_type='nvmeof', daemon_id='foo.foo.host2', hostname='host2')
        ]
        nvmeof_bar_daemons = [
            DaemonDescription(daemon_type='nvmeof', daemon_id='bar.bar.host3', hostname='host3')
        ]

        def _get_nvmeof_specs(sname) -> SpecDescription:
            if sname == 'nvmeof.foo.foo':
                return SpecDescription(
                    nvmeof_services[0], {}, None, None
                )
            elif sname == 'nvmeof.bar.bar':
                return SpecDescription(
                    nvmeof_services[1], {}, None, None
                )

        def _get_nvmeof_daemons(sname) -> List[DaemonDescription]:
            if sname == 'nvmeof.foo.foo':
                return nvmeof_foo_daemons
            elif sname == 'nvmeof.bar.bar':
                return nvmeof_bar_daemons

        _get_specs_by_type.return_value = {
            'nvmeof.foo.foo': nvmeof_services[0],
            'nvmeof.bar.bar': nvmeof_services[1],
        }
        _spec_store_get_item.side_effect = _get_nvmeof_specs
        _get_daemons_by_service.side_effect = _get_nvmeof_daemons

        # first test for nvmeof.foo.foo, which should get blocking host based
        # on nvmeof.bar.bar's daemons
        nvmeof_foo_blocking_hosts = NvmeofService(cephadm_module).get_blocking_daemon_hosts('nvmeof.foo.foo')
        assert set([h.hostname for h in nvmeof_foo_blocking_hosts]) == set(['host3'])

        # now test for nvmeof.bar.bar, which should get blocking host based
        # on nvmeof.foo.foo's daemons
        nvmeof_bar_blocking_hosts = NvmeofService(cephadm_module).get_blocking_daemon_hosts('nvmeof.bar.bar')
        assert set([h.hostname for h in nvmeof_bar_blocking_hosts]) == set(['host1', 'host2'])

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @mock.patch("cephadm.inventory.HostCache.get_daemons_by_type")
    def test_set_osd_spec_non_osd_service(self, _get_daemons_by_type, cephadm_module):
        with with_host(cephadm_module, 'test'):
            osd_daemon = DaemonDescription(daemon_type='osd', daemon_id='1', hostname='test')
            _get_daemons_by_type.return_value = [osd_daemon]

            mgr_service = ServiceSpec('mgr', placement=PlacementSpec(hosts=['test']))

            with with_service(cephadm_module, mgr_service):
                with pytest.raises(OrchestratorError) as e:
                    cephadm_module.set_osd_spec('mgr', ['1'])

                assert "Service 'mgr' is not an OSD service (type: mgr). OSDs can only be assigned to OSD service specs." in str(e.value)

                # Move osd.1 to osd.foo service
                spec = DriveGroupSpec(
                    service_id='foo',
                    placement=PlacementSpec(
                        host_pattern='*',
                    ),
                    data_devices=DeviceSelection(
                        all=True
                    )
                )
                c = cephadm_module.apply([spec])
                assert wait(cephadm_module, c) == ['Scheduled osd.foo update...']

                cephadm_module.set_osd_spec('osd.foo', ['1'])

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_nvmeof_check_daemons_redeploy_disables_and_reenables(
        self,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
    ):
        from mgr_module import HandleCommandResult

        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        spec = NvmeofServiceSpec(
            service_id='testpool.testgroup',
            pool='testpool',
            group='testgroup',
        )

        cephadm_module.mock_store_set(
            '_ceph_get',
            'osd_map',
            {
                'pools': [
                    {
                        'pool': 1,
                        'pool_name': 'testpool',
                        'type': 1,
                    },
                ],
            },
        )

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, spec):
                [dd] = cephadm_module.cache.get_daemons_by_type(
                    'nvmeof'
                )

                cephadm_module._schedule_daemon_action(
                    dd.name(),
                    'redeploy',
                )

                nvmeof_service = service_registry.get_service(
                    'nvmeof'
                )

                with mock.patch.object(
                    nvmeof_service,
                    'ok_to_redeploy',
                    return_value=(
                        HandleCommandResult(0, '', ''),
                        ('testpool', 'testgroup'),
                        True,
                        False,
                    ),
                ) as mock_ok_to_redeploy, mock.patch.object(
                    nvmeof_service,
                    'enable_gateway',
                    return_value=HandleCommandResult(
                        0,
                        '',
                        '',
                    ),
                ) as mock_enable_gateway, mock.patch.object(
                    cephadm_module,
                    '_daemon_action',
                ) as mock_daemon_action:
                    serve = CephadmServe(cephadm_module)
                    serve._check_daemons()

                mock_ok_to_redeploy.assert_called_once()
                assert serve._daemon_retry_requested is False

                assert (
                    mock_ok_to_redeploy.call_args.kwargs[
                        'force'
                    ]
                    is False
                )

                mock_daemon_action.assert_called_once()
                mock_enable_gateway.assert_called_once_with(dd)

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_nvmeof_check_daemons_redeploy_deferred_when_not_safe(
        self,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
    ):
        from mgr_module import HandleCommandResult

        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        spec = NvmeofServiceSpec(
            service_id='testpool.testgroup',
            pool='testpool',
            group='testgroup',
        )

        cephadm_module.mock_store_set(
            '_ceph_get',
            'osd_map',
            {
                'pools': [
                    {
                        'pool': 1,
                        'pool_name': 'testpool',
                        'type': 1,
                    },
                ],
            },
        )

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, spec):
                [dd] = cephadm_module.cache.get_daemons_by_type(
                    'nvmeof'
                )

                cephadm_module._schedule_daemon_action(
                    dd.name(),
                    'redeploy',
                )

                nvmeof_service = service_registry.get_service(
                    'nvmeof'
                )

                with mock.patch.object(
                    nvmeof_service,
                    'ok_to_redeploy',
                    return_value=(
                        HandleCommandResult(
                            -errno.EBUSY,
                            '',
                            'not safe to stop nvmeof gateway',
                        ),
                        ('testpool', 'testgroup'),
                        False,
                        True,
                    ),
                ) as mock_ok_to_redeploy, mock.patch.object(
                    nvmeof_service,
                    'enable_gateway',
                ) as mock_enable_gateway, mock.patch.object(
                    cephadm_module,
                    '_daemon_action',
                ) as mock_daemon_action:
                    serve = CephadmServe(cephadm_module)
                    serve._check_daemons()

                mock_ok_to_redeploy.assert_called_once()
                mock_daemon_action.assert_not_called()
                mock_enable_gateway.assert_not_called()
                assert serve._daemon_retry_requested is True

                # The action was deferred, so it should remain
                # scheduled for a later serve iteration.
                assert (
                    cephadm_module.cache.get_scheduled_daemon_action(
                        'test',
                        dd.name(),
                    )
                    == 'redeploy'
                )

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_nvmeof_check_daemons_force_redeploy_passes_force(
        self,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
    ):
        from mgr_module import HandleCommandResult

        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        spec = NvmeofServiceSpec(
            service_id='testpool.testgroup',
            pool='testpool',
            group='testgroup',
        )

        cephadm_module.mock_store_set(
            '_ceph_get',
            'osd_map',
            {
                'pools': [
                    {
                        'pool': 1,
                        'pool_name': 'testpool',
                        'type': 1,
                    },
                ],
            },
        )

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, spec):
                [dd] = cephadm_module.cache.get_daemons_by_type(
                    'nvmeof'
                )

                cephadm_module._schedule_daemon_action(
                    dd.name(),
                    'redeploy',
                    force=True,
                )

                nvmeof_service = service_registry.get_service(
                    'nvmeof'
                )

                with mock.patch.object(
                    nvmeof_service,
                    'ok_to_redeploy',
                    return_value=(
                        HandleCommandResult(0, '', ''),
                        ('testpool', 'testgroup'),
                        False,
                        False,
                    ),
                ) as mock_ok_to_redeploy, mock.patch.object(
                    nvmeof_service,
                    'enable_gateway',
                ) as mock_enable_gateway, mock.patch.object(
                    cephadm_module,
                    '_daemon_action',
                ) as mock_daemon_action:
                    CephadmServe(
                        cephadm_module
                    )._check_daemons()

                mock_ok_to_redeploy.assert_called_once()

                assert (
                    mock_ok_to_redeploy.call_args.kwargs[
                        'force'
                    ]
                    is True
                )

                mock_daemon_action.assert_called_once()

                # Force bypassed the atomic disable path, so
                # there is nothing for cephadm to re-enable.
                mock_enable_gateway.assert_not_called()

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_nvmeof_check_daemons_same_group_only_one_redeploy(
        self,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
    ):
        from mgr_module import HandleCommandResult

        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        spec = NvmeofServiceSpec(
            service_id='testpool.testgroup',
            pool='testpool',
            group='testgroup',
            placement=PlacementSpec(
                hosts=['host1', 'host2'],
            ),
        )

        cephadm_module.mock_store_set(
            '_ceph_get',
            'osd_map',
            {
                'pools': [
                    {
                        'pool': 1,
                        'pool_name': 'testpool',
                        'type': 1,
                    },
                ],
            },
        )

        with with_host(cephadm_module, 'host1'):
            with with_host(cephadm_module, 'host2'):
                with with_service(
                    cephadm_module,
                    spec,
                ):
                    daemons = (
                        cephadm_module.cache
                        .get_daemons_by_type('nvmeof')
                    )

                    assert len(daemons) == 2

                    for dd in daemons:
                        cephadm_module._schedule_daemon_action(
                            dd.name(),
                            'redeploy',
                        )

                    nvmeof_service = (
                        service_registry.get_service('nvmeof')
                    )

                    group = ('testpool', 'testgroup')

                    def ok_to_redeploy(
                        daemon,
                        already_redeployed_groups,
                        force=False,
                    ):
                        if group in already_redeployed_groups:
                            return (
                                HandleCommandResult(
                                    -errno.EBUSY,
                                    '',
                                    'another gateway from this '
                                    'group was already redeployed',
                                ),
                                group,
                                False,
                                True,   # retry soon
                            )

                        return (
                            HandleCommandResult(0, '', ''),
                            group,
                            True,
                            False,
                        )

                    with mock.patch.object(
                        nvmeof_service,
                        'ok_to_redeploy',
                        side_effect=ok_to_redeploy,
                    ) as mock_ok_to_redeploy, mock.patch.object(
                        nvmeof_service,
                        'enable_gateway',
                        return_value=HandleCommandResult(
                            0,
                            '',
                            '',
                        ),
                    ) as mock_enable_gateway, mock.patch.object(
                        cephadm_module,
                        '_daemon_action',
                    ) as mock_daemon_action:
                        serve = CephadmServe(cephadm_module)
                        serve._check_daemons()

                    assert mock_ok_to_redeploy.call_count == 2
                    assert serve._daemon_retry_requested is True

                    # Both gateways were considered, but after the
                    # first gateway from this group is redeployed,
                    # the second one must be deferred.
                    assert mock_daemon_action.call_count == 1
                    assert mock_enable_gateway.call_count == 1


class TestCephadmBinaryLoggingLevel:
    """Test that host-status / cephadm binary logs are suppressed based on
    mgr/cephadm/cephadm_binary_logging_level.
    """
    @pytest.mark.parametrize("logging_level", ['info', 'debug', 'error', 'warning'])
    @mock.patch("cephadm.ssh.SSHManager._remote_connection")
    @mock.patch("cephadm.ssh.SSHManager._execute_command")
    @mock.patch("cephadm.ssh.SSHManager._check_execute_command")
    def test_check_host_invokes_cephadm_with_logging_level(
        self, check_execute_command, execute_command, remote_connection, cephadm_module, logging_level
    ):
        """Cephadm binary must be invoked with --logging-level matching
        mgr/cephadm/cephadm_binary_logging_level (info, debug, error, warning).
        Check that mgr builds the cephadm command with appropriate --logging-level flag
        Use check-host as a sample command although all cephadm commands receive the flag.
        """
        remote_connection.side_effect = async_side_effect(mock.Mock())
        check_execute_command.side_effect = async_side_effect('/usr/bin/python3')
        captured_commands = []

        async def capture_execute(host, cmd, *args, **kwargs):
            if hasattr(cmd, 'args'):
                if 'check-host' in cmd.args:
                    captured_commands.append(cmd)
                # Return valid JSON for commands that use _run_cephadm_json
                if 'ls' in cmd.args:
                    return ('[]', '', 0)
                if 'gather-facts' in cmd.args:
                    return ('{}', '', 0)
                if 'list-networks' in cmd.args:
                    return ('[]', '', 0)
            return ('', '', 0)

        execute_command.side_effect = capture_execute

        cephadm_module.cephadm_binary_logging_level = logging_level
        with with_host(cephadm_module, 'test'):
            pass

        check_host_cmds = [c for c in captured_commands if 'check-host' in c.args]
        assert len(check_host_cmds) >= 1, (
            f'expected at least one check-host invocation for level {logging_level!r}'
        )
        cmd = check_host_cmds[0]
        assert '--logging-level' in cmd.args, (
            f'cephadm should be called with --logging-level when level is {logging_level!r}'
        )
        idx = cmd.args.index('--logging-level')
        assert cmd.args[idx + 1] == logging_level, (
            f'cephadm should be called with --logging-level {logging_level!r}'
        )


class TestCephadmLogDestination:
    """Test that cephadm is invoked with --log-dest matching
    mgr/cephadm/cephadm_log_destination.
    """
    @pytest.mark.parametrize(
        "log_destination,expected_log_dests",
        [
            ('file', ['file']),
            ('syslog', ['syslog']),
            ('file,syslog', ['file', 'syslog']),
        ],
    )
    @mock.patch("cephadm.ssh.SSHManager._remote_connection")
    @mock.patch("cephadm.ssh.SSHManager._execute_command")
    @mock.patch("cephadm.ssh.SSHManager._check_execute_command")
    def test_check_host_invokes_cephadm_with_log_dest(
        self, check_execute_command, execute_command, remote_connection,
        cephadm_module, log_destination, expected_log_dests,
    ):
        """check-host must be invoked with --log-dest matching
        mgr/cephadm/cephadm_log_destination (file, syslog, or both).
        """
        remote_connection.side_effect = async_side_effect(mock.Mock())
        check_execute_command.side_effect = async_side_effect('/usr/bin/python3')
        captured_commands = []

        async def capture_execute(host, cmd, *args, **kwargs):
            if hasattr(cmd, 'args'):
                if 'check-host' in cmd.args:
                    captured_commands.append(cmd)
                if 'ls' in cmd.args:
                    return ('[]', '', 0)
                if 'gather-facts' in cmd.args:
                    return ('{}', '', 0)
                if 'list-networks' in cmd.args:
                    return ('[]', '', 0)
            return ('', '', 0)

        execute_command.side_effect = capture_execute

        cephadm_module.cephadm_log_destination = log_destination
        with with_host(cephadm_module, 'test'):
            pass

        check_host_cmds = [c for c in captured_commands if 'check-host' in c.args]
        assert len(check_host_cmds) >= 1, (
            f'expected at least one check-host invocation for dest {log_destination!r}'
        )
        cmd = check_host_cmds[0]
        for dest in expected_log_dests:
            assert f'--log-dest={dest}' in cmd.args, (
                f'cephadm should be called with --log-dest={dest!r} '
                f'when cephadm_log_destination is {log_destination!r}'
            )
