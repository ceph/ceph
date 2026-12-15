import json
from typing import Any, Dict, List
from unittest.mock import patch

import pytest

from ceph.deployment.service_spec import PlacementSpec, ServiceSpec, TSOSpec
from orchestrator import DaemonDescription, OrchestratorError
from orchestrator._interface import daemon_type_to_service, service_to_daemon_types

from cephadm import utils
from cephadm.module import CephadmOrchestrator
from cephadm.services.service_registry import service_registry
from cephadm.services.tso import TSOService
from cephadm.tests.fixtures import (
    _run_cephadm,
    async_side_effect,
    wait,
    with_host,
    with_service,
)


def _deploys(run: Any) -> Dict[str, Dict[str, Any]]:
    """name -> parsed `_orch deploy` payload, from the _run_cephadm mock"""
    out = {}
    for c in run.call_args_list:
        if len(c.args) > 2 and c.args[2] == ['_orch', 'deploy']:
            payload = json.loads(c.kwargs['stdin'])
            out[payload['name']] = payload
    return out


def _conf(payload: Dict[str, Any]) -> Dict[str, str]:
    conf = {}
    for line in payload['config_blobs']['config'].splitlines():
        if ' = ' in line:
            k, v = line.split(' = ', 1)
            conf[k.strip()] = v.strip()
    return conf


def _tso_status(domains: Dict[str, Dict[str, Any]]) -> Any:
    def mock(cmd: Dict[str, Any]) -> str:
        return json.dumps({'map_epoch': 1, 'domains': domains, 'removed': []})
    return mock


def _member(member_id: str, eligible: bool = True) -> Dict[str, Any]:
    return {'member_id': member_id, 'instance_id': 1, 'addr': '1.2.3.4:9280',
            'eligible': eligible, 'last_seen_ms': 0}


class TestTSOService:

    def test_type_maps(self) -> None:
        assert daemon_type_to_service('tso') == 'tso'
        assert service_to_daemon_types('tso') == ['tso']
        assert utils.name_to_config_section('tso.dom.host1.abc') == 'client.tso.dom.host1.abc'
        # right after the mons and before any daemon that may be a client
        order = utils.CEPH_UPGRADE_ORDER
        assert order.index('mon') < order.index('tso') < order.index('osd')
        assert 'tso' in utils.SERIAL_UPGRADE_DAEMON_TYPES
        assert 'tso' in utils.CEPH_IMAGE_TYPES

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_deploy_ipv4(self, run, cephadm_module: CephadmOrchestrator) -> None:
        run.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='10.0.0.11'):
            spec = TSOSpec(service_id='default', placement=PlacementSpec(hosts=['host1']))
            with with_service(cephadm_module, spec) as names:
                assert len(names) == 1 and names[0].startswith('tso.default.host1.')
                daemon_id = names[0][len('tso.'):]
                payload = _deploys(run)[names[0]]
                assert payload['params']['tcp_ports'] == [9280]
                assert 'port_ips' not in payload['params']
                assert payload['config_blobs']['keyring'].startswith(
                    f'[client.tso.{daemon_id}]\n')
                assert f'[client.tso.{daemon_id}]' in payload['config_blobs']['config']
                assert _conf(payload) == {
                    'tso_domain': 'default',
                    'tso_member_id': daemon_id,
                    'tso_bind_addr': '0.0.0.0:9280',
                    'tso_advertise_addr': '10.0.0.11:9280',
                    'tso_eligible': 'true',
                }
                cephadm_module.assert_issued_mon_command({
                    'prefix': 'auth get-or-create',
                    'entity': f'client.tso.{daemon_id}',
                    'caps': ['mon', 'profile tso'],
                    'key_type': utils.ROTATION_CIPHER,
                })
        # removing the daemon removes its key
        cephadm_module.assert_issued_mon_command({
            'prefix': 'auth rm', 'entity': f'client.tso.{daemon_id}'})

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_deploy_ipv6_port_domain_eligible(self, run, cephadm_module: CephadmOrchestrator) -> None:
        run.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='fd00::11'):
            spec = TSOSpec(service_id='east', domain='zone-east', port=9300, eligible=False,
                           placement=PlacementSpec(hosts=['host1']))
            with with_service(cephadm_module, spec) as names:
                payload = _deploys(run)[names[0]]
                assert payload['params']['tcp_ports'] == [9300]
                conf = _conf(payload)
                assert conf['tso_domain'] == 'zone-east'
                assert conf['tso_bind_addr'] == '[::]:9300'
                assert conf['tso_advertise_addr'] == '[fd00::11]:9300'
                assert conf['tso_eligible'] == 'false'

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_deploy_with_network(self, run, cephadm_module: CephadmOrchestrator) -> None:
        run.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='10.0.0.11'):
            cephadm_module.cache.update_host_networks('host1', {
                '192.168.5.0/24': {'eth1': ['192.168.5.7']},
            })
            spec = TSOSpec(service_id='default', networks=['192.168.5.0/24'],
                           placement=PlacementSpec(hosts=['host1']))
            with with_service(cephadm_module, spec) as names:
                payload = _deploys(run)[names[0]]
                assert payload['params']['port_ips'] == {'9280': '192.168.5.7'}
                conf = _conf(payload)
                assert conf['tso_bind_addr'] == '192.168.5.7:9280'
                assert conf['tso_advertise_addr'] == '192.168.5.7:9280'

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_active_standby_pair_on_two_hosts(self, run, cephadm_module: CephadmOrchestrator) -> None:
        run.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='10.0.0.11'), \
                with_host(cephadm_module, 'host2', addr='10.0.0.12'), \
                with_host(cephadm_module, 'host3', addr='10.0.0.13'):
            # the default placement for tso is two daemons
            spec = TSOSpec(service_id='default')
            with with_service(cephadm_module, spec) as names:
                dds = cephadm_module.cache.get_daemons_by_service('tso.default')
                assert len(names) == 2 and len(dds) == 2
                assert len({dd.hostname for dd in dds}) == 2  # never colocated
                confs = [_conf(_deploys(run)[n]) for n in names]
                assert {c['tso_domain'] for c in confs} == {'default'}
                assert len({c['tso_member_id'] for c in confs}) == 2
                assert all(c['tso_eligible'] == 'true' for c in confs)

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_several_domains(self, run, cephadm_module: CephadmOrchestrator) -> None:
        run.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='10.0.0.11'), \
                with_host(cephadm_module, 'host2', addr='10.0.0.12'):
            pl = PlacementSpec(hosts=['host1', 'host2'])
            with with_service(cephadm_module, TSOSpec(service_id='a', placement=pl)) as a, \
                    with_service(cephadm_module, TSOSpec(service_id='b', port=9281,
                                                         placement=pl)) as b:
                assert len(a) == 2 and len(b) == 2
                deploys = _deploys(run)
                assert {_conf(deploys[n])['tso_domain'] for n in a} == {'a'}
                assert {_conf(deploys[n])['tso_domain'] for n in b} == {'b'}
                assert {deploys[n]['params']['tcp_ports'][0] for n in b} == {9281}
                # a second service for an existing domain is refused
                with pytest.raises(OrchestratorError, match='already served by tso.a'):
                    wait(cephadm_module, cephadm_module.apply(
                        [TSOSpec(service_id='other', domain='a', placement=pl)],
                        continue_on_error=False))

    def test_choose_next_action_redeploys_on_domain_change(
            self, cephadm_module: CephadmOrchestrator) -> None:
        svc = service_registry.get_service('tso')
        old = TSOService.get_dependencies(cephadm_module, TSOSpec(service_id='x'), 'tso')
        new = TSOService.get_dependencies(cephadm_module, TSOSpec(service_id='x', domain='y'), 'tso')
        assert old != new
        step = svc.choose_next_action(utils.Action.NO_ACTION, 'tso', None, new, old)
        assert step.action == utils.Action.REDEPLOY
        step = svc.choose_next_action(utils.Action.NO_ACTION, 'tso', None, old, old)
        assert step.action == utils.Action.NO_ACTION


class TestTSOOkToStop:

    def _setup(self, cephadm_module: CephadmOrchestrator, domains: Dict[str, List[str]]) -> None:
        """Store one TSO spec per domain and daemons named <domain>.<n>."""
        for domain, ids in domains.items():
            spec = TSOSpec(service_id=domain, placement=PlacementSpec(count=len(ids)))
            cephadm_module.spec_store.save(spec)
            for i, d in enumerate(ids):
                if f'host{i}' not in cephadm_module.cache.daemons:
                    cephadm_module.cache.prime_empty_host(f'host{i}')
                cephadm_module.cache.add_daemon(f'host{i}', DaemonDescription(
                    daemon_type='tso', daemon_id=d, hostname=f'host{i}',
                    service_name=spec.service_name()))

    def test_standby_can_stop(self, cephadm_module: CephadmOrchestrator) -> None:
        self._setup(cephadm_module, {'dom': ['dom.a', 'dom.b']})
        cephadm_module._mon_command_mock_tso_status = _tso_status({'dom': {
            'active_id': 'dom.a', 'members': [_member('dom.a'), _member('dom.b')]}})
        r = service_registry.get_service('tso').ok_to_stop(['dom.b'])
        assert r.retval == 0
        assert 'hands over' not in r.stdout

    def test_active_hands_over(self, cephadm_module: CephadmOrchestrator) -> None:
        self._setup(cephadm_module, {'dom': ['dom.a', 'dom.b']})
        cephadm_module._mon_command_mock_tso_status = _tso_status({'dom': {
            'active_id': 'dom.a', 'members': [_member('dom.a'), _member('dom.b')]}})
        r = service_registry.get_service('tso').ok_to_stop(['dom.a'])
        assert r.retval == 0
        assert 'active daemon dom.a hands over to a standby (dom.b)' in r.stdout

    def test_both_members_refused(self, cephadm_module: CephadmOrchestrator) -> None:
        self._setup(cephadm_module, {'dom': ['dom.a', 'dom.b']})
        cephadm_module._mon_command_mock_tso_status = _tso_status({'dom': {
            'active_id': 'dom.a', 'members': [_member('dom.a'), _member('dom.b')]}})
        r = service_registry.get_service('tso').ok_to_stop(['dom.a', 'dom.b'])
        assert r.retval != 0
        assert 'ALERT' in r.stderr and 'without any daemon' in r.stderr
        # forced (e.g. host maintenance --force): allowed, but said
        r = service_registry.get_service('tso').ok_to_stop(['dom.a', 'dom.b'], force=True)
        assert r.retval == 0 and 'ALERT' in r.stdout

    def test_last_member_refused_unless_forced(self, cephadm_module: CephadmOrchestrator) -> None:
        self._setup(cephadm_module, {'solo': ['solo.a']})
        cephadm_module._mon_command_mock_tso_status = _tso_status({'solo': {
            'active_id': 'solo.a', 'members': [_member('solo.a')]}})
        r = service_registry.get_service('tso').ok_to_stop(['solo.a'])
        assert r.retval != 0 and 'TSO domain solo' in r.stderr
        r = service_registry.get_service('tso').ok_to_stop(['solo.a'], force=True)
        assert r.retval == 0 and 'ALERT' in r.stdout

    def test_ineligible_standby_does_not_count(self, cephadm_module: CephadmOrchestrator) -> None:
        self._setup(cephadm_module, {'dom': ['dom.a', 'dom.b']})
        cephadm_module._mon_command_mock_tso_status = _tso_status({'dom': {
            'active_id': 'dom.a',
            'members': [_member('dom.a'), _member('dom.b', eligible=False)]}})
        r = service_registry.get_service('tso').ok_to_stop(['dom.a'])
        assert r.retval != 0

    def test_standby_not_registered_yet(self, cephadm_module: CephadmOrchestrator) -> None:
        # dom.b was just restarted and is not back in the domain: wait, even forced
        self._setup(cephadm_module, {'dom': ['dom.a', 'dom.b']})
        cephadm_module._mon_command_mock_tso_status = _tso_status({'dom': {
            'active_id': 'dom.a', 'members': [_member('dom.a')]}})
        for force in (False, True):
            r = service_registry.get_service('tso').ok_to_stop(['dom.a'], force=force)
            assert r.retval != 0
            assert 'not registered' in r.stderr and 'tso.dom.b' in r.stderr

    def test_domains_are_independent(self, cephadm_module: CephadmOrchestrator) -> None:
        self._setup(cephadm_module, {'x': ['x.a', 'x.b'], 'y': ['y.a', 'y.b']})
        cephadm_module._mon_command_mock_tso_status = _tso_status({
            'x': {'active_id': 'x.a', 'members': [_member('x.a'), _member('x.b')]},
            'y': {'active_id': 'y.a', 'members': [_member('y.a'), _member('y.b')]}})
        # one daemon of each domain, e.g. one host: fine
        assert service_registry.get_service('tso').ok_to_stop(['x.a', 'y.b']).retval == 0
        # both of x: not fine, whatever y does
        assert service_registry.get_service('tso').ok_to_stop(['x.a', 'x.b']).retval != 0

    def test_status_unavailable(self, cephadm_module: CephadmOrchestrator) -> None:
        self._setup(cephadm_module, {'dom': ['dom.a', 'dom.b']})
        cephadm_module._mon_command_mock_tso_status = lambda cmd: 'not json'
        assert service_registry.get_service('tso').ok_to_stop(['dom.a']).retval != 0
        r = service_registry.get_service('tso').ok_to_stop(['dom.a'], force=True)
        assert r.retval == 0 and 'WARNING' in r.stdout


@pytest.mark.parametrize('spec', [
    ServiceSpec('tso', service_id='default'),
    TSOSpec(service_id='east', domain='zone-east', port=9300),
])
@patch('cephadm.serve.CephadmServe._run_cephadm', _run_cephadm('{}'))
def test_apply_tso_save_reload(spec: ServiceSpec, cephadm_module: CephadmOrchestrator) -> None:
    with with_host(cephadm_module, 'test'):
        c = cephadm_module.apply_tso(spec)
        assert wait(cephadm_module, c) == f'Scheduled {spec.service_name()} update...'
        stored = [d.spec for d in wait(cephadm_module, cephadm_module.describe_service())]
        assert spec in stored
        assert cephadm_module.spec_store[spec.service_name()].spec.placement.count == 2
