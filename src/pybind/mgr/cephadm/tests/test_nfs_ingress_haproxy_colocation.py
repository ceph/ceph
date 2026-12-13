from unittest.mock import patch

import pytest

from ceph.deployment.hostspec import HostSpec
from ceph.deployment.service_spec import IngressSpec, NFSServiceSpec, PlacementSpec
from cephadm.module import CephadmOrchestrator
from cephadm.schedule import placements_share_scheduling_host
from cephadm.tests.fixtures import async_side_effect, wait, with_host
from orchestrator import OrchestratorError


def _hosts(*names: str) -> list:
    return [HostSpec(name) for name in names]


def _nfs(hosts=None, count=None, label=None, host_pattern=None) -> NFSServiceSpec:
    return NFSServiceSpec(
        service_id='foo',
        port=12049,
        enable_haproxy_protocol=True,
        placement=PlacementSpec(
            hosts=hosts,
            count=count,
            label=label,
            host_pattern=host_pattern,
        ),
    )


def _ingress(
    hosts=None,
    count=None,
    label=None,
    host_pattern=None,
    backend='nfs.foo',
    haproxy=True,
) -> IngressSpec:
    return IngressSpec(
        service_id='nfs.foo',
        backend_service=backend,
        frontend_port=2049,
        monitor_port=9049,
        virtual_ip='192.168.122.100',
        enable_haproxy_protocol=haproxy,
        placement=PlacementSpec(
            hosts=hosts,
            count=count,
            label=label,
            host_pattern=host_pattern,
        ),
    )


def test_explicit_host_overlap():
    hosts = _hosts('host1', 'host2')
    shares, names = placements_share_scheduling_host(
        PlacementSpec(hosts=['host1', 'host2']),
        PlacementSpec(hosts=['host2']),
        hosts,
    )
    assert shares
    assert names == ['host2']


def test_explicit_hosts_are_disjoint():
    hosts = _hosts('host1', 'host2')
    shares, names = placements_share_scheduling_host(
        PlacementSpec(hosts=['host1']),
        PlacementSpec(hosts=['host2']),
        hosts,
    )
    assert not shares
    assert names == []


def test_unconstrained_placement_overlaps_explicit_hosts():
    hosts = _hosts('host1', 'host2')
    shares, names = placements_share_scheduling_host(
        PlacementSpec(count=1),
        PlacementSpec(hosts=['host2']),
        hosts,
    )
    assert shares
    assert names == ['host2']


def test_two_unconstrained_placements_share_known_hosts():
    hosts = _hosts('host1', 'host2')
    shares, names = placements_share_scheduling_host(
        PlacementSpec(count=1),
        PlacementSpec(count=2),
        hosts,
    )
    assert shares
    assert names == ['host1', 'host2']


def test_labels_on_different_hosts_do_not_overlap():
    hosts = [
        HostSpec('a', labels=['nfs']),
        HostSpec('b', labels=['ingress']),
    ]
    shares, names = placements_share_scheduling_host(
        PlacementSpec(label='nfs'),
        PlacementSpec(label='ingress'),
        hosts,
    )
    assert not shares
    assert names == []


def test_host_pattern_overlap():
    hosts = _hosts('data1', 'data2', 'mon1')
    shares, names = placements_share_scheduling_host(
        PlacementSpec(host_pattern='data*'),
        PlacementSpec(hosts=['data1', 'mon1']),
        hosts,
    )
    assert shares
    assert names == ['data1']


def test_missing_explicit_host_does_not_overlap_unconstrained_placement():
    shares, names = placements_share_scheduling_host(
        PlacementSpec(count=1),
        PlacementSpec(hosts=['missing']),
        _hosts('host1'),
    )
    assert not shares
    assert names == []


def test_same_explicit_host_overlaps_when_inventory_is_empty():
    shares, names = placements_share_scheduling_host(
        PlacementSpec(hosts=['missing']),
        PlacementSpec(hosts=['missing']),
        [],
    )
    assert shares
    assert names == ['missing']


class TestApplyNfsIngressHaproxyColocation:
    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_apply_refuses_overlapping_placement(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='1::4'), \
                with_host(cephadm_module, 'host2', addr='1::5'):
            with pytest.raises(OrchestratorError, match='enable_haproxy_protocol'):
                wait(cephadm_module, cephadm_module.apply(
                    [_nfs(hosts=['host1']), _ingress(hosts=['host1', 'host2'])],
                    continue_on_error=False,
                ))
            assert 'nfs.foo' not in cephadm_module.spec_store
            assert 'ingress.nfs.foo' not in cephadm_module.spec_store

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_apply_allows_disjoint_placement(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='1::4'), \
                with_host(cephadm_module, 'host2', addr='1::5'):
            out = wait(cephadm_module, cephadm_module.apply(
                [_nfs(hosts=['host1']), _ingress(hosts=['host2'])],
                continue_on_error=False,
            ))
            text = '\n'.join(out)
            assert 'WARNING' not in text
            assert 'nfs.foo' in cephadm_module.spec_store
            assert 'ingress.nfs.foo' in cephadm_module.spec_store

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_force_applies_overlap_with_warning(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='1::4'):
            out = wait(cephadm_module, cephadm_module.apply(
                [_nfs(hosts=['host1']), _ingress(hosts=['host1'])],
                continue_on_error=False,
                force=True,
            ))
            text = '\n'.join(out)
            assert 'WARNING:' in text
            assert 'per-IP export access rules' in text
            assert 'nfs.foo' in cephadm_module.spec_store
            assert 'ingress.nfs.foo' in cephadm_module.spec_store

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_overlap_without_haproxy_protocol_is_allowed(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='1::4'):
            out = wait(cephadm_module, cephadm_module.apply(
                [_nfs(hosts=['host1']), _ingress(hosts=['host1'], haproxy=False)],
                continue_on_error=False,
            ))
            assert 'WARNING' not in '\n'.join(out)
            assert 'ingress.nfs.foo' in cephadm_module.spec_store

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_rgw_backend_is_not_checked(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='1::4'):
            wait(cephadm_module, cephadm_module.apply(
                [_ingress(hosts=['host1'], backend='rgw.foo')],
                continue_on_error=False,
            ))
            assert 'ingress.nfs.foo' in cephadm_module.spec_store

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_count_only_placements_are_refused(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='1::4'), \
                with_host(cephadm_module, 'host2', addr='1::5'):
            with pytest.raises(OrchestratorError, match='--force'):
                wait(cephadm_module, cephadm_module.apply(
                    [_nfs(count=1), _ingress(count=2)],
                    continue_on_error=False,
                ))
            assert 'nfs.foo' not in cephadm_module.spec_store

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_applying_ingress_onto_existing_nfs_is_refused(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='1::4'):
            wait(cephadm_module, cephadm_module.apply_nfs(_nfs(hosts=['host1'])))
            with pytest.raises(OrchestratorError, match='nfs.foo'):
                wait(cephadm_module, cephadm_module.apply(
                    [_ingress(hosts=['host1'])],
                    continue_on_error=False,
                ))
            assert 'ingress.nfs.foo' not in cephadm_module.spec_store
            assert 'nfs.foo' in cephadm_module.spec_store

    @patch('cephadm.serve.CephadmServe._run_cephadm')
    def test_applying_nfs_onto_existing_ingress_is_refused(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'host1', addr='1::4'), \
                with_host(cephadm_module, 'host2', addr='1::5'):
            wait(cephadm_module, cephadm_module.apply(
                [_ingress(hosts=['host1'])],
                continue_on_error=False,
            ))
            with pytest.raises(OrchestratorError, match='enable_haproxy_protocol'):
                wait(cephadm_module, cephadm_module.apply(
                    [_nfs(hosts=['host1', 'host2'])],
                    continue_on_error=False,
                ))
            assert 'nfs.foo' not in cephadm_module.spec_store
            assert 'ingress.nfs.foo' in cephadm_module.spec_store
