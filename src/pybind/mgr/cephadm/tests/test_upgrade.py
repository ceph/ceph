import asyncio
import json
import logging
import errno
import threading
import time
from unittest import mock

import pytest

from ceph.deployment.service_spec import PlacementSpec, ServiceSpec, NvmeofServiceSpec
from cephadm import CephadmOrchestrator
from cephadm.upgrade import (
    MID_UPGRADE_MUTED_WARNINGS,
    CephadmUpgrade,
    OkToUpgradeMonReport,
    UpgradeState,
    health_mute_flags_from_report,
    _short_ceph_version,
    parse_ok_to_upgrade_mon_json,
    request_osd_ok_to_upgrade_report,
)
from cephadm.image_prepull import (
    PrePullBatchResult,
    UpgradeImagePrePull,
)
from cephadm.ssh import HostConnectionError
from cephadm.utils import (
    ContainerInspectInfo,
    allowed_ciphers_are_aes256k_only,
    auth_allowed_cipher_names_from_mon_map,
    auth_service_cipher_name_from_mon_map,
)

from mgr_module import MonCommandFailed
from orchestrator import OrchestratorError, DaemonDescription, DaemonDescriptionStatus, HostSpec, daemon_type_to_service
from .fixtures import _run_cephadm, wait, with_host, with_service, \
    receive_agent_metadata, async_side_effect

from typing import List, Tuple, Optional


def _upgrade_test_daemon(hostname: str = 'host1') -> DaemonDescription:
    return DaemonDescription(
        hostname=hostname,
        daemon_type='mgr',
        daemon_id='0',
    )


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                assert wait(cephadm_module, cephadm_module.upgrade_start(
                    'image_id', None)) == 'Initiating upgrade to image_id'

                assert wait(cephadm_module, cephadm_module.upgrade_status()
                            ).target_image == 'image_id'

                assert wait(cephadm_module, cephadm_module.upgrade_pause()
                            ) == 'Paused upgrade to image_id'

                assert wait(cephadm_module, cephadm_module.upgrade_resume()
                            ) == 'Resumed upgrade to image_id'

                assert wait(cephadm_module, cephadm_module.upgrade_stop()
                            ) == 'Stopped upgrade to image_id'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_hosts_mutually_exclusive_with_bucket(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                with pytest.raises(OrchestratorError) as err:
                    cephadm_module.upgrade_start(
                        'image_id', None,
                        daemon_types=['osd'],
                        host_placement='test',
                        bucket_type='rack',
                        bucket_name='rack-a',
                    )
                assert str(err.value) == '--hosts cannot be combined with --crush_bucket_type or --crush_bucket_name'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_services_mutually_exclusive_with_bucket(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                with pytest.raises(OrchestratorError) as err:
                    cephadm_module.upgrade_start(
                        'image_id', None,
                        services=['mgr'],
                        bucket_type='rack',
                        bucket_name='rack-a',
                    )
                assert str(err.value) == (
                    '--services cannot be combined with --crush_bucket_type or '
                    '--crush_bucket_name')


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_crush_bucket_type_only_auto_iterate(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                with mock.patch.object(
                    cephadm_module.upgrade,
                    '_list_crush_bucket_names_of_type',
                    return_value=['rack1', 'rack2'],
                ), mock.patch.object(
                    cephadm_module.upgrade,
                    '_validate_upgrade_filters',
                    return_value=('image_id', '19.2.0', ['img@sha256:abc'], 'test'),
                ):
                    assert wait(cephadm_module, cephadm_module.upgrade_start(
                        'image_id', None,
                        daemon_types=['osd'],
                        bucket_type='rack',
                    )) == 'Initiating upgrade to image_id'
                st = cephadm_module.upgrade.upgrade_state
                assert st is not None
                assert st.crush_bucket_type == 'rack'
                assert st.crush_bucket_name == 'rack1'
                assert st.crush_iterative_bucket_names == ['rack1', 'rack2']
                wait(cephadm_module, cephadm_module.upgrade_stop())


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_crush_bucket_type_only_no_buckets(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                with mock.patch.object(
                    cephadm_module.upgrade,
                    '_list_crush_bucket_names_of_type',
                    return_value=[],
                ), mock.patch.object(
                    cephadm_module.upgrade,
                    '_validate_upgrade_filters',
                ):
                    with pytest.raises(OrchestratorError) as err:
                        cephadm_module.upgrade_start(
                            'image_id', None,
                            daemon_types=['osd'],
                            bucket_type='rack',
                        )
                assert 'No CRUSH buckets of type \'rack\' found' in str(err.value)


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_offline_hosts(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            cephadm_module.offline_hosts = set(['test2'])
            with pytest.raises(OrchestratorError, match=r"Upgrade aborted - Some host\(s\) are currently offline: {'test2'}"):
                cephadm_module.upgrade_start('image_id', None)
            cephadm_module.offline_hosts = set([])  # so remove_host doesn't fail when leaving the with_host block


def _fail_check_valid_addr_and_mark_offline(cephadm_module: CephadmOrchestrator):
    """Simulate SSH failure in _check_valid_addr that poisons offline_hosts."""
    def fail_check(host: str, addr: str) -> str:
        cephadm_module.offline_hosts.add(host)
        raise OrchestratorError(f"Can't communicate with remote host `{addr}`")
    return fail_check


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_not_blocked_by_phantom_offline_host_from_failed_add(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                with mock.patch.object(cephadm_module, '_check_valid_addr',
                                       side_effect=_fail_check_valid_addr_and_mark_offline(cephadm_module)):
                    with pytest.raises(OrchestratorError, match=r"Can't communicate with remote host"):
                        cephadm_module._add_host(HostSpec('phantom-node', '192.168.110.113'))
                assert 'phantom-node' not in cephadm_module.inventory
                assert 'phantom-node' not in cephadm_module.offline_hosts
                assert wait(cephadm_module, cephadm_module.upgrade_start(
                    'image_id', None)) == 'Initiating upgrade to image_id'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_still_blocked_when_existing_host_add_fails(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with mock.patch.object(cephadm_module, '_check_valid_addr',
                                   side_effect=_fail_check_valid_addr_and_mark_offline(cephadm_module)):
                # Re-add with a different addr than with_host's default ('1::4')
                # so addr_changed is True, exercising the ssh.reset_con() branch
                # in the _add_host except block alongside the offline_hosts logic.
                with pytest.raises(OrchestratorError, match=r"Can't communicate with remote host"):
                    cephadm_module._add_host(HostSpec('test2', '2::5'))
            assert 'test2' in cephadm_module.inventory
            assert 'test2' in cephadm_module.offline_hosts
            with pytest.raises(OrchestratorError, match=r"Upgrade aborted - Some host\(s\) are currently offline:"):
                cephadm_module.upgrade_start('image_id', None)
            cephadm_module.offline_hosts = set([])  # so remove_host doesn't fail when leaving the with_host block


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_nvmeof_daemon_type(cephadm_module: CephadmOrchestrator):
    """Regression: --daemon-types nvmeof must not raise 'Got unexpected daemon type'."""
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                with mock.patch.object(
                    cephadm_module.upgrade, '_validate_upgrade_filters',
                    return_value=(None, None, None, None),
                ):
                    result = wait(
                        cephadm_module,
                        cephadm_module.upgrade_start(
                            'image_id', None,
                            daemon_types=['nvmeof'],
                        ),
                    )
                    assert result == 'Initiating upgrade to image_id'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_invalid_daemon_type(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                with pytest.raises(OrchestratorError, match=r'Got unexpected daemon type "foo"'):
                    cephadm_module.upgrade_start(
                        'image_id', None,
                        daemon_types=['foo'],
                    )


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_daemons_offline_hosts(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 0)
            with mock.patch("cephadm.serve.CephadmServe._run_cephadm", side_effect=HostConnectionError('connection failure reason', 'test2', '192.168.122.1')):
                _to_upgrade = [(DaemonDescription(daemon_type='crash', daemon_id='test2', hostname='test2'), True)]
                with pytest.raises(HostConnectionError, match=r"connection failure reason"):
                    cephadm_module.upgrade._upgrade_daemons(_to_upgrade, 'target_image', ['digest1'])


@mock.patch.object(CephadmUpgrade, '_rotate_mgr_mon_auth_keys')
@mock.patch("cephadm.module.CephadmOrchestrator.get")
def test_upgrade_daemons_stops_redeploying_at_limit(
    get_: mock.MagicMock,
    _rotate_keys: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
) -> None:
    """
    Regression test: the redeploy loop inside _upgrade_daemons (the one that
    actually calls _daemon_action) must stop once remaining_count hits 0,
    same as the check-only loop above it. _upgrade_daemons has no
    bucket-specific branching, so this single batch covers both the
    ok-to-stop and ok-to-upgrade (CRUSH bucket-scoped) cases -- it mirrors
    the real repro of 4 OSDs in one host bucket upgraded with --limit=2.
    """
    get_.return_value = {'json': json.dumps({'checks': {}})}
    target_digest = 'target_image@repo_digest'
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        '0',
        target_id='image_id',
        target_digests=[target_digest],
        target_version='19.3.0-0',
        daemon_types=['osd'],
        total_count=2,
        remaining_count=2,
    )
    to_upgrade = [
        (DaemonDescription(daemon_type='osd', daemon_id=str(i), hostname='host1'), False)
        for i in (1, 2, 4, 6)
    ]

    with mock.patch(
        "cephadm.serve.CephadmServe._run_cephadm",
        _run_cephadm(json.dumps({'repo_digests': [target_digest]})),
    ), mock.patch.object(cephadm_module, '_daemon_action') as daemon_action:
        cephadm_module.upgrade._upgrade_daemons(to_upgrade, target_digest, [target_digest])

    # only the first 2 (the --limit) were actually redeployed
    assert daemon_action.call_count == 2
    redeployed = {c.args[0].daemon_id for c in daemon_action.call_args_list}
    assert redeployed == {'1', '2'}
    assert cephadm_module.upgrade.upgrade_state.remaining_count == 0


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_do_upgrade_offline_hosts(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 0)
            cephadm_module.offline_hosts = set(['test2'])
            with pytest.raises(HostConnectionError, match=r"Host\(s\) were marked offline: {'test2'}"):
                cephadm_module.upgrade._do_upgrade()
            cephadm_module.offline_hosts = set([])  # so remove_host doesn't fail when leaving the with_host block


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.module.CephadmOrchestrator.remove_health_warning")
def test_upgrade_resume_clear_health_warnings(_rm_health_warning, cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 0, paused=True)
            _rm_health_warning.return_value = None
            assert wait(cephadm_module, cephadm_module.upgrade_resume()
                        ) == 'Resumed upgrade to target_image'
            calls_list = [mock.call(alert_id) for alert_id in cephadm_module.upgrade.UPGRADE_ERRORS]
            _rm_health_warning.assert_has_calls(calls_list, any_order=True)


@mock.patch('cephadm.upgrade.CephadmUpgrade._get_current_version', lambda _: (17, 2, 6))
@mock.patch("cephadm.serve.CephadmServe._get_container_image_info")
def test_upgrade_check_with_ceph_version(_get_img_info, cephadm_module: CephadmOrchestrator):
    # This test was added to avoid screwing up the image base so that
    # when the version was added to it it made an incorrect image
    # The issue caused the image to come out as
    # quay.io/ceph/ceph:v18:v18.2.0
    # see https://tracker.ceph.com/issues/63150
    _img = ''

    def _fake_get_img_info(img_name):
        nonlocal _img
        _img = img_name
        return ContainerInspectInfo(
            'image_id',
            '18.2.0',
            'digest'
        )

    _get_img_info.side_effect = _fake_get_img_info
    cephadm_module.upgrade_check('', '18.2.0')
    assert _img == 'quay.io/ceph/ceph:v18.2.0'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@pytest.mark.parametrize("use_repo_digest",
                         [
                             False,
                             True
                         ])
def test_upgrade_run(use_repo_digest, cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        with with_host(cephadm_module, 'host2'):
            cephadm_module.set_container_image('global', 'from_image')
            cephadm_module.use_repo_digest = use_repo_digest
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(host_pattern='*', count=2)),
                              CephadmOrchestrator.apply_mgr, '', status_running=True), \
                mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name",
                           return_value='foo'), \
                mock.patch("cephadm.module.CephadmOrchestrator.version",
                           new_callable=mock.PropertyMock) as version_mock, \
                mock.patch("cephadm.module.CephadmOrchestrator.get",
                           return_value={
                               # capture fields in both mon and osd maps
                               "require_osd_release": "pacific",
                               "min_mon_release": 16,
                           }):
                version_mock.return_value = 'ceph version 18.2.1 (somehash)'
                assert wait(cephadm_module, cephadm_module.upgrade_start(
                    'to_image', None)) == 'Initiating upgrade to to_image'

                assert wait(cephadm_module, cephadm_module.upgrade_status()
                            ).target_image == 'to_image'

                def _versions_mock(cmd):
                    return json.dumps({
                        'mgr': {
                            'ceph version 1.2.3 (asdf) blah': 1
                        }
                    })

                cephadm_module._mon_command_mock_versions = _versions_mock

                with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm(json.dumps({
                    'image_id': 'image_id',
                    'repo_digests': ['to_image@repo_digest'],
                    'ceph_version': 'ceph version 18.2.3 (hash)',
                }))):

                    cephadm_module.upgrade._do_upgrade()

                assert cephadm_module.upgrade_status is not None

                with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm(
                    json.dumps([
                        dict(
                            name=list(cephadm_module.cache.daemons['host1'].keys())[0],
                            style='cephadm',
                            fsid='fsid',
                            container_id='container_id',
                            container_image_name='to_image',
                            container_image_id='image_id',
                            container_image_digests=['to_image@repo_digest'],
                            deployed_by=['to_image@repo_digest'],
                            version='version',
                            state='running',
                        )
                    ])
                )):
                    receive_agent_metadata(cephadm_module, 'host1', ['ls'])
                    receive_agent_metadata(cephadm_module, 'host2', ['ls'])

                with mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm(json.dumps({
                    'image_id': 'image_id',
                    'repo_digests': ['to_image@repo_digest'],
                    'ceph_version': 'ceph version 18.2.3 (hash)',
                }))):
                    cephadm_module.upgrade._do_upgrade()

                _, image, _ = cephadm_module.check_mon_command({
                    'prefix': 'config get',
                    'who': 'global',
                    'key': 'container_image',
                })
                if use_repo_digest:
                    assert image == 'to_image@repo_digest'
                else:
                    assert image == 'to_image'


def test_upgrade_state_null(cephadm_module: CephadmOrchestrator):
    # This test validates https://tracker.ceph.com/issues/47580
    cephadm_module.set_store('upgrade_state', 'null')
    CephadmUpgrade(cephadm_module)
    assert CephadmUpgrade(cephadm_module).upgrade_state is None


def test_upgrade_state_crush_roundtrip():
    u = UpgradeState(
        'target', 'pid', crush_bucket_type='rack', crush_bucket_name='rack1')
    restored = UpgradeState.from_json(u.to_json())
    assert restored
    assert restored.crush_bucket_type == 'rack'
    assert restored.crush_bucket_name == 'rack1'
    assert restored.crush_iterative_bucket_names is None


def test_upgrade_state_crush_auto_iterate_roundtrip():
    u = UpgradeState(
        'target',
        'pid',
        crush_bucket_type='rack',
        crush_bucket_name='rack2',
        crush_iterative_bucket_names=['rack1', 'rack2', 'rack3'],
    )
    restored = UpgradeState.from_json(u.to_json())
    assert restored
    assert restored.crush_bucket_type == 'rack'
    assert restored.crush_bucket_name == 'rack2'
    assert restored.crush_iterative_bucket_names == ['rack1', 'rack2', 'rack3']
    assert 'crush_iterative_bucket_names' in u.to_json()


def test_upgrade_state_from_json_without_iterative_bucket_names():
    """Older persisted state without an iterative queue must still load."""
    restored = UpgradeState.from_json({
        'target_name': 'target',
        'progress_id': 'pid',
        'crush_bucket_type': 'rack',
        'crush_bucket_name': 'rack1',
    })
    assert restored
    assert restored.crush_iterative_bucket_names is None
    assert restored.crush_bucket_name == 'rack1'


def _test_osd_dd(osd_id: int, digests: List[str]) -> DaemonDescription:
    return DaemonDescription(
        daemon_type='osd',
        daemon_id=str(osd_id),
        hostname=f'host{osd_id}',
        container_image_digests=digests,
    )


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_cache_empty_bucket_from_ok_to_upgrade_report(
        cephadm_module: CephadmOrchestrator):
    # Empty osds_in_crush_bucket is cached as set(), not None.
    cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket = None
    report = OkToUpgradeMonReport(
        ok_to_upgrade=True,
        all_osds_upgraded=False,
        osds_ok_to_upgrade=[],
        osds_in_crush_bucket=[],
        osds_upgraded=[],
        bad_no_version=[],
    )
    cephadm_module.upgrade._cache_osds_in_crush_bucket_from_ok_to_upgrade_report(
        report)
    assert cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket == set()


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_get_upgrade_info_bucket_scope_progress(cephadm_module: CephadmOrchestrator):
    # Upgrade progress denominator uses bucket OSD count, not cluster-wide total.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target', 'pid',
        target_digests=['digest1'],
        target_version='19.2.3',
        daemon_types=['osd'],
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket = {
        'osd.0', 'osd.1', 'osd.2',
    }
    all_osds = [
        _test_osd_dd(0, ['digest1']),
        _test_osd_dd(1, ['digest1']),
        _test_osd_dd(2, ['old-digest']),
        _test_osd_dd(3, ['digest1']),
        _test_osd_dd(4, ['digest1']),
    ]
    with mock.patch.object(
            cephadm_module.cache, 'get_daemons', return_value=all_osds):
        progress, _ = cephadm_module.upgrade._get_upgrade_info()
    assert progress == '2/3 daemons upgraded'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_get_upgrade_info_refreshes_bucket_osds_for_upgrade_status(
        cephadm_module: CephadmOrchestrator):
    # Status path refreshes cold bucket cache via max_osds=0 before computing progress.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target', 'pid',
        target_digests=['digest1'],
        target_version='19.2.3',
        daemon_types=['osd'],
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    bucket_rep = OkToUpgradeMonReport(
        ok_to_upgrade=True,
        all_osds_upgraded=False,
        osds_ok_to_upgrade=[],
        osds_in_crush_bucket=[0, 1, 2],
        osds_upgraded=[0, 1],
        bad_no_version=[],
    )
    all_osds = [
        _test_osd_dd(0, ['digest1']),
        _test_osd_dd(1, ['digest1']),
        _test_osd_dd(2, ['old-digest']),
        _test_osd_dd(3, ['digest1']),
        _test_osd_dd(4, ['digest1']),
    ]
    with mock.patch(
            'cephadm.upgrade.request_osd_ok_to_upgrade_report',
            return_value=bucket_rep,
    ) as mock_request:
        with mock.patch.object(
                cephadm_module.cache, 'get_daemons', return_value=all_osds):
            progress, _ = cephadm_module.upgrade._get_upgrade_info()
    mock_request.assert_called_once()
    assert mock_request.call_args.kwargs['max_osds'] == 0
    assert progress == '2/3 daemons upgraded'


def test_health_mute_flags_from_report():
    report = {
        'status': 'HEALTH_WARN',
        'checks': {},
        'mutes': [
            {'code': 'AUTH_INSECURE_KEYS_ALLOWED', 'sticky': True, 'summary': '', 'count': 0},
            {'code': 'OSD_DOWN', 'sticky': False, 'summary': '1 osds down', 'count': 1},
        ],
    }
    assert health_mute_flags_from_report(report) == {
        'AUTH_INSECURE_KEYS_ALLOWED': True,
        'OSD_DOWN': False,
    }
    wrapped = {'health': report}
    assert health_mute_flags_from_report(wrapped) == health_mute_flags_from_report(report)
    assert health_mute_flags_from_report({'status': 'HEALTH_OK', 'mutes': []}) == {}
    assert health_mute_flags_from_report({}) is None
    assert health_mute_flags_from_report({'mutes': 'nope'}) is None


def _health_report(mutes):
    return json.dumps({
        'status': 'HEALTH_WARN',
        'checks': {},
        'mutes': mutes,
    })


def test_upgrade_keeps_existing_health_mutes(cephadm_module: CephadmOrchestrator):
    preexisting = [
        {'code': 'AUTH_INSECURE_KEYS_ALLOWED', 'sticky': True, 'summary': '', 'count': 0},
        {'code': 'AUTH_INSECURE_CLIENT_KEY_TYPE', 'sticky': False, 'summary': '', 'count': 1},
    ]

    def _check(cmd):
        if cmd['prefix'] == 'health':
            return 0, _health_report(preexisting), ''
        return 0, '', ''

    cephadm_module.check_mon_command = mock.MagicMock(side_effect=_check)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.upgrade._ensure_upgrade_health_mutes()

    state = cephadm_module.upgrade.upgrade_state
    assert state is not None
    assert state.health_warnings_muted is True
    assert state.health_warnings_muted_by_upgrade is not None
    added = set(state.health_warnings_muted_by_upgrade)
    assert 'AUTH_INSECURE_KEYS_ALLOWED' not in added
    assert 'AUTH_INSECURE_CLIENT_KEY_TYPE' not in added
    assert added == set(MID_UPGRADE_MUTED_WARNINGS) - {
        'AUTH_INSECURE_KEYS_ALLOWED',
        'AUTH_INSECURE_CLIENT_KEY_TYPE',
    }
    muted_codes = [
        call.args[0]['code']
        for call in cephadm_module.check_mon_command.call_args_list
        if call.args[0]['prefix'] == 'health mute'
    ]
    assert set(muted_codes) == added
    assert all(call.args[0]['sticky'] is True
               for call in cephadm_module.check_mon_command.call_args_list
               if call.args[0]['prefix'] == 'health mute')
    reloaded = UpgradeState.from_json(
        json.loads(cephadm_module.get_store('upgrade_state')))
    assert reloaded is not None
    assert reloaded.health_warnings_muted_by_upgrade == state.health_warnings_muted_by_upgrade

    cephadm_module.check_mon_command.reset_mock()
    cephadm_module.check_mon_command.side_effect = lambda cmd: (0, '', '')
    assert cephadm_module.upgrade.upgrade_stop() == 'Stopped upgrade to target_image'
    unmuted = [
        call.args[0]['code']
        for call in cephadm_module.check_mon_command.call_args_list
        if call.args[0]['prefix'] == 'health unmute'
    ]
    assert set(unmuted) == added
    assert 'AUTH_INSECURE_KEYS_ALLOWED' not in unmuted
    assert 'AUTH_INSECURE_CLIENT_KEY_TYPE' not in unmuted


def test_upgrade_mutes_nothing_when_all_warnings_are_already_muted(cephadm_module: CephadmOrchestrator):
    preexisting = [
        {'code': code, 'sticky': True, 'summary': '', 'count': 0}
        for code in MID_UPGRADE_MUTED_WARNINGS
    ]

    def _check(cmd):
        if cmd['prefix'] == 'health':
            return 0, _health_report(preexisting), ''
        return 0, '', ''

    cephadm_module.check_mon_command = mock.MagicMock(side_effect=_check)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.upgrade._ensure_upgrade_health_mutes()
    state = cephadm_module.upgrade.upgrade_state
    assert state is not None
    assert state.health_warnings_muted_by_upgrade == []
    assert not any(
        call.args[0]['prefix'] == 'health mute'
        for call in cephadm_module.check_mon_command.call_args_list
    )

    cephadm_module.check_mon_command.reset_mock()
    cephadm_module.check_mon_command.side_effect = lambda cmd: (0, '', '')
    cephadm_module.upgrade._unmute_upgrade_related_health_warnings()
    assert not any(
        call.args[0]['prefix'] == 'health unmute'
        for call in cephadm_module.check_mon_command.call_args_list
    )


def test_upgrade_does_not_mute_when_health_mutes_are_unknown(cephadm_module: CephadmOrchestrator):
    cephadm_module.check_mon_command = mock.MagicMock(return_value=(0, 'not-json', ''))
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.upgrade._ensure_upgrade_health_mutes()
    state = cephadm_module.upgrade.upgrade_state
    assert state is not None
    assert state.health_warnings_muted is False
    assert state.health_warnings_muted_by_upgrade is None
    assert not any(
        call.args[0]['prefix'] == 'health mute'
        for call in cephadm_module.check_mon_command.call_args_list
    )


def test_failed_upgrade_mute_is_not_unmuted(cephadm_module: CephadmOrchestrator):
    def _check(cmd):
        if cmd['prefix'] == 'health':
            return 0, _health_report([]), ''
        if cmd['prefix'] == 'health mute' and cmd['code'] == 'AUTH_INSECURE_KEYS_ALLOWED':
            raise RuntimeError('mute failed')
        return 0, '', ''

    cephadm_module.check_mon_command = mock.MagicMock(side_effect=_check)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.upgrade._ensure_upgrade_health_mutes()
    state = cephadm_module.upgrade.upgrade_state
    assert state is not None
    assert state.health_warnings_muted_by_upgrade is not None
    assert 'AUTH_INSECURE_KEYS_ALLOWED' not in state.health_warnings_muted_by_upgrade
    assert len(state.health_warnings_muted_by_upgrade) == len(MID_UPGRADE_MUTED_WARNINGS) - 1


def test_legacy_upgrade_state_unmutes_every_mid_upgrade_warning(cephadm_module: CephadmOrchestrator):
    raw = UpgradeState('target_image', 'pid', health_warnings_muted=True).to_json()
    del raw['health_warnings_muted_by_upgrade']
    restored = UpgradeState.from_json(raw)
    assert restored is not None
    assert restored.health_warnings_muted_by_upgrade is None
    cephadm_module.upgrade.upgrade_state = restored
    cephadm_module.check_mon_command = mock.MagicMock(return_value=(0, '', ''))
    cephadm_module.upgrade._unmute_upgrade_related_health_warnings()
    unmuted = [
        call.args[0]['code']
        for call in cephadm_module.check_mon_command.call_args_list
        if call.args[0]['prefix'] == 'health unmute'
    ]
    assert unmuted == list(MID_UPGRADE_MUTED_WARNINGS)


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_status_which_crush_osd_only(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target', 'pid',
        target_digests=['digest1'],
        daemon_types=['osd'],
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    with mock.patch.object(cephadm_module.upgrade, '_get_upgrade_info', return_value=('0/0', [])):
        status = wait(cephadm_module, cephadm_module.upgrade_status())
    assert status.which == 'Upgrading daemons of type(s) osd (OSDs in bucket scope)'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_status_which_crush_osd_only_uppercase(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target', 'pid',
        target_digests=['digest1'],
        daemon_types=['OSD'],
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    with mock.patch.object(cephadm_module.upgrade, '_get_upgrade_info', return_value=('0/0', [])):
        status = wait(cephadm_module, cephadm_module.upgrade_status())
    assert status.which == 'Upgrading daemons of type(s) OSD (OSDs in bucket scope)'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_status_which_crush_mixed_daemon_types(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target', 'pid',
        target_digests=['digest1'],
        daemon_types=['mon', 'osd'],
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    with mock.patch.object(cephadm_module.upgrade, '_get_upgrade_info', return_value=('0/0', [])):
        status = wait(cephadm_module, cephadm_module.upgrade_status())
    assert status.which == (
        'Upgrading daemons of type(s) mon,osd (OSDs in bucket scope)')


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_status_which_full_cluster_with_crush_bucket(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target', 'pid',
        target_digests=['digest1'],
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    with mock.patch.object(cephadm_module.upgrade, '_get_upgrade_info', return_value=('0/0', [])):
        status = wait(cephadm_module, cephadm_module.upgrade_status())
    assert status.which == 'Upgrading all daemon types on all hosts'


def test_parse_ok_to_upgrade_mon_json_nested_and_flat():
    nested = '{"ok_to_upgrade": {"ok_to_upgrade": true, "all_osds_upgraded": false}}'
    inner = parse_ok_to_upgrade_mon_json(nested)
    assert inner['ok_to_upgrade'] is True
    flat = '{"ok_to_upgrade": true}'
    d = parse_ok_to_upgrade_mon_json(flat)
    assert d['ok_to_upgrade'] is True


def test_ok_to_upgrade_mon_report_from_parsed_body():
    rep = OkToUpgradeMonReport.from_parsed_body({
        'ok_to_upgrade': True,
        'all_osds_upgraded': False,
        'osds_ok_to_upgrade': [0, 1],
        'osds_in_crush_bucket': [2, 3],
        'osds_upgraded': [4],
        'bad_no_version': [5],
    })
    assert rep.ok_to_upgrade is True
    assert rep.all_osds_upgraded is False
    assert rep.osds_ok_to_upgrade == [0, 1]
    assert rep.osds_in_crush_bucket == [2, 3]
    assert rep.osds_upgraded == [4]
    assert rep.bad_no_version == [5]
    assert rep.mon_resp_as_dict()['bad_no_version'] == [5]


def test_ok_to_upgrade_mon_report_non_list_osd_array_becomes_empty(caplog):
    caplog.set_level(logging.WARNING, logger='cephadm.upgrade')
    rep = OkToUpgradeMonReport.from_parsed_body({
        'ok_to_upgrade': True,
        'all_osds_upgraded': False,
        'osds_ok_to_upgrade': 'not-a-list',
    })
    assert rep.osds_ok_to_upgrade == []
    assert any(
        'expected list of osd ids' in r.getMessage()
        for r in caplog.records
    )


def test_ok_to_upgrade_mon_report_matches_mgr_json_formatter_shape():
    """
    Shape produced by upgrade_osd_report::dump + JSONFormatter (DaemonServer):
    array sections are bare int lists, not objects per element.
    """
    mon_stdout = (
        '{"ok_to_upgrade":{'
        '"ok_to_upgrade":true,'
        '"all_osds_upgraded":false,'
        '"osds_in_crush_bucket":[10,11],'
        '"osds_ok_to_upgrade":[10],'
        '"osds_upgraded":[],'
        '"bad_no_version":[]'
        '}}'
    )
    body = parse_ok_to_upgrade_mon_json(mon_stdout)
    rep = OkToUpgradeMonReport.from_parsed_body(body)
    assert rep.ok_to_upgrade is True
    assert rep.all_osds_upgraded is False
    assert rep.osds_in_crush_bucket == [10, 11]
    assert rep.osds_ok_to_upgrade == [10]
    assert rep.osds_upgraded == []
    assert rep.bad_no_version == []


def test_ok_to_upgrade_mon_report_from_parsed_body_rejects_non_mapping():
    with pytest.raises(ValueError, match='expected JSON object'):
        OkToUpgradeMonReport.from_parsed_body([])


def test_ok_to_upgrade_mon_report_warns_on_non_boolean_flags(caplog):
    caplog.set_level(logging.WARNING)
    rep = OkToUpgradeMonReport.from_parsed_body({
        'ok_to_upgrade': 'unexpected-string',
        'all_osds_upgraded': False,
    })
    assert rep.ok_to_upgrade is None
    assert rep.all_osds_upgraded is False
    assert any('expected boolean' in r.message for r in caplog.records)


def test_request_osd_ok_to_upgrade_report(cephadm_module: CephadmOrchestrator):
    cephadm_module.check_mon_command = mock.MagicMock(
        return_value=(0, '{"ok_to_upgrade": {"ok_to_upgrade": true}}', ''))
    rep = request_osd_ok_to_upgrade_report(
        cephadm_module, 'mybucket', '20.1.0-144.el9cp', max_osds=3)
    assert rep.ok_to_upgrade is True
    cephadm_module.check_mon_command.assert_called_once()
    cmd = cephadm_module.check_mon_command.call_args[0][0]
    assert cmd['prefix'] == 'osd ok-to-upgrade'
    assert cmd['crush_bucket'] == 'mybucket'
    assert cmd['ceph_version'] == '20.1.0-144.el9cp'
    assert cmd['max'] == 3


def test_parse_ok_to_upgrade_mon_json_invalid_raises():
    with pytest.raises(json.JSONDecodeError):
        parse_ok_to_upgrade_mon_json('not-json{')


def test_request_osd_ok_to_upgrade_report_invalid_json(cephadm_module: CephadmOrchestrator):
    cephadm_module.check_mon_command = mock.MagicMock(
        return_value=(0, 'not-json{', ''))
    with pytest.raises(json.JSONDecodeError):
        request_osd_ok_to_upgrade_report(
            cephadm_module, 'mybucket', '20.1.0', max_osds=3)


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_json_decode_pauses(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='20.1.0',
        crush_bucket_type='host',
        crush_bucket_name='host1',
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        side_effect=json.JSONDecodeError('msg', 'doc', 0),
    ):
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch([])
    assert ok is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_EXCEPTION' in cephadm_module.health_checks
    assert 'invalid JSON' in cephadm_module.health_checks['UPGRADE_EXCEPTION']['summary']


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_value_error_pauses(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='20.1.0',
        crush_bucket_type='host',
        crush_bucket_name='host1',
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        side_effect=ValueError(
            "osd ok-to-upgrade: expected JSON object after unwrap, got <class 'list'>"),
    ):
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch([])
    assert ok is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_EXCEPTION' in cephadm_module.health_checks
    assert (
        'unexpected JSON shape'
        in cephadm_module.health_checks['UPGRADE_EXCEPTION']['summary']
    )


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_bad_no_version_pauses(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='20.1.0',
        crush_bucket_type='host',
        crush_bucket_name='host1',
    )
    bad_rep = OkToUpgradeMonReport(
        ok_to_upgrade=True,
        all_osds_upgraded=False,
        osds_ok_to_upgrade=[],
        osds_in_crush_bucket=[0, 1],
        osds_upgraded=[],
        bad_no_version=[99],
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        return_value=bad_rep,
    ):
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch([])
    assert ok is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_OSD_NO_VERSION' in cephadm_module.health_checks
    detail = cephadm_module.health_checks['UPGRADE_OSD_NO_VERSION']['detail'][0]
    assert 'osd.99' in detail


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_unknown_bucket_pauses(
        cephadm_module: CephadmOrchestrator):
    # "<name> does not exist" -- the crush_bucket name itself is invalid.
    # This is a real misconfiguration; pause the upgrade like before.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='20.1.0',
        crush_bucket_type='host',
        crush_bucket_name='notabucket',
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        side_effect=MonCommandFailed(
            'osd ok-to-upgrade failed: "notabucket" does not exist retval: -2'),
    ):
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch([])
    assert ok is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_INVALID_CRUSH_BUCKET' in cephadm_module.health_checks


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_empty_bucket_treated_as_done(
        cephadm_module: CephadmOrchestrator):
    # "no osds found in crush bucket" -- the bucket exists but is empty
    # (e.g. an empty host, or a rack whose hosts are all empty, or OSDs
    # removed after the auto-iterate queue was built). Mon is the single
    # source of truth on this; treat it as nothing-to-do rather than
    # pausing the whole upgrade.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='20.1.0',
        crush_bucket_type='host',
        crush_bucket_name='emptyhost',
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        side_effect=MonCommandFailed(
            'osd ok-to-upgrade failed: no osds found in crush bucket: '
            '"emptyhost" retval: -2'),
    ):
        known_ok_to_upgrade: List[str] = []
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch(known_ok_to_upgrade)
    assert ok is True
    assert known_ok_to_upgrade == []
    assert cephadm_module.upgrade._ok_to_upgrade_all_osds_upgraded is True
    assert cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket == set()
    assert cephadm_module.upgrade.upgrade_state.paused is not True
    assert 'UPGRADE_INVALID_CRUSH_BUCKET' not in cephadm_module.health_checks


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_bucket_no_children_treated_as_done(
        cephadm_module: CephadmOrchestrator):
    # "has no children!" -- the other mon-side "empty bucket" message,
    # returned by _populate_crush_bucket_osds() for a rack/chassis bucket
    # with zero children at all (distinct from "no osds found in crush
    # bucket", which covers children that exist but contribute no OSDs).
    # Must also be treated as nothing-to-do, not a pause.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='20.1.0',
        crush_bucket_type='rack',
        crush_bucket_name='emptyrack',
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        side_effect=MonCommandFailed(
            'osd ok-to-upgrade failed: crush bucket "emptyrack" of type: '
            'rack has no children! retval: -2'),
    ):
        known_ok_to_upgrade: List[str] = []
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch(known_ok_to_upgrade)
    assert ok is True
    assert known_ok_to_upgrade == []
    assert cephadm_module.upgrade._ok_to_upgrade_all_osds_upgraded is True
    assert cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket == set()
    assert cephadm_module.upgrade.upgrade_state.paused is not True
    assert 'UPGRADE_INVALID_CRUSH_BUCKET' not in cephadm_module.health_checks


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_other_enoent_still_pauses(
        cephadm_module: CephadmOrchestrator):
    # An ENOENT we don't specifically recognize as "empty bucket" (e.g. a
    # bucket-name parse failure from get_osds_by_bucket_name()) must still
    # pause the upgrade with a clear health warning -- not silently retry
    # forever, which would just stall with no indication anything is wrong.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='20.1.0',
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        side_effect=MonCommandFailed(
            'osd ok-to-upgrade failed: cannot parse crush bucket:"host1" '
            'of type: host. got error code: -2 retval: -2'),
    ):
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch([])
    assert ok is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_INVALID_CRUSH_BUCKET' in cephadm_module.health_checks


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_incompatible_bucket_type(
        cephadm_module: CephadmOrchestrator):
    # Incompatible bucket type (e.g., "root") returns ENOTSUP
    # after mon-side fix in PR #74085
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='22.0.0',
        crush_bucket_type='root',
        crush_bucket_name='default',
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        side_effect=MonCommandFailed(
            f'osd ok-to-upgrade failed: crush bucket "default" of type "root" is '
            f'incompatible for upgradability check; valid types are: \'rack\', '
            f'\'chassis\', \'host\' and \'osd\' retval: {-errno.ENOTSUP}'),
    ):
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch([])
    assert ok is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_INCOMPATIBLE_BUCKET_TYPE' in cephadm_module.health_checks


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_wait_for_ok_to_upgrade_osd_batch_invalid_version_format(
        cephadm_module: CephadmOrchestrator):
    # Invalid version format returns EINVAL
    # Covers malformed ceph_version or negative max parameter
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'img',
        'pid',
        target_version='22.0.0',
        crush_bucket_type='host',
        crush_bucket_name='host1',
    )
    with mock.patch(
        'cephadm.upgrade.request_osd_ok_to_upgrade_report',
        side_effect=MonCommandFailed(
            f'osd ok-to-upgrade failed: Invalid Ceph version (short) format. '
            f'The format to use is the same as \'ceph_version_short\' found in OSD metadata. '
            f'Examples: "20.3.0-3803-g63ca1ffb5a2", "20.1.0-144.el9cp". retval: {-errno.EINVAL}'),
    ):
        ok = cephadm_module.upgrade._wait_for_ok_to_upgrade_osd_batch([])
    assert ok is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_BAD_ARGUMENTS' in cephadm_module.health_checks


def test_validate_bucket_upgrade_options_ok(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade._validate_bucket_upgrade_options(
        'rack', 'rack-a', ['osd'])


def test_validate_bucket_upgrade_options_chassis_ok(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade._validate_bucket_upgrade_options(
        'chassis', 'c1', ['osd'])


def test_validate_bucket_upgrade_options_host_ok(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade._validate_bucket_upgrade_options(
        'host', 'host1', ['osd'])


def test_validate_bucket_upgrade_options_invalid_type(cephadm_module: CephadmOrchestrator):
    with pytest.raises(OrchestratorError) as err:
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            'root', 'default', ['osd'])
    assert str(err.value) == (
        "Supported bucket types for OSD upgrade are: chassis, host, rack (specified: 'root')")


def test_validate_bucket_upgrade_options_pairing(cephadm_module: CephadmOrchestrator):
    # Type-only is allowed (auto-iterate all buckets of that type).
    cephadm_module.upgrade._validate_bucket_upgrade_options(
        'rack', None, ['osd'])
    # Name without type is not allowed.
    with pytest.raises(OrchestratorError) as err:
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            None, 'rack-a', ['osd'])
    assert str(err.value) == (
        '--crush_bucket_name requires --crush_bucket_type')


def test_validate_bucket_upgrade_options_type_only_ok(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade._validate_bucket_upgrade_options(
        'rack', None, ['osd'])
    cephadm_module.upgrade._validate_bucket_upgrade_options(
        'host', '', ['osd'])


def test_validate_bucket_upgrade_options_neither_is_noop(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade._validate_bucket_upgrade_options(None, None, None)
    cephadm_module.upgrade._validate_bucket_upgrade_options(None, None, ['osd'])


def test_validate_bucket_upgrade_options_empty_type(
        cephadm_module: CephadmOrchestrator):
    # Empty (not omitted) --crush_bucket_type is not a valid bucket type, so it
    # falls through to the same "supported bucket types" error as any other
    # invalid type string.
    with pytest.raises(OrchestratorError) as err:
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            '', None, ['osd'])
    assert str(err.value) == (
        "Supported bucket types for OSD upgrade are: chassis, host, rack (specified: '')")


def test_list_crush_bucket_names_of_type(cephadm_module: CephadmOrchestrator):
    cephadm_module.get = mock.MagicMock(return_value={
        'nodes': [
            {'id': -1, 'name': 'default', 'type': 'root'},
            {'id': -2, 'name': 'rack1', 'type': 'rack'},
            {'id': -3, 'name': 'rack2', 'type': 'rack'},
            {'id': -4, 'name': 'host1', 'type': 'host'},
            {'id': 0, 'name': 'osd.0', 'type': 'osd'},
        ]
    })
    names = cephadm_module.upgrade._list_crush_bucket_names_of_type('rack')
    assert names == ['rack1', 'rack2']
    assert cephadm_module.upgrade._list_crush_bucket_names_of_type('chassis') == []


def test_list_crush_bucket_names_of_type_dedupes(cephadm_module: CephadmOrchestrator):
    # A bucket can be linked under more than one parent (e.g. 'host1' listed
    # once per root it's reachable from), so osd_map_tree can contain the
    # same bucket name more than once. If that duplicate reached
    # crush_iterative_bucket_names, _advance_to_next_crush_bucket()'s
    # queue.index(name) would always resolve to the earlier occurrence and
    # the auto-iterate run would cycle between the duplicates forever,
    # never reaching the rest of the queue.
    cephadm_module.get = mock.MagicMock(return_value={
        'nodes': [
            {'id': -1, 'name': 'host1', 'type': 'host'},
            {'id': -2, 'name': 'host2', 'type': 'host'},
            {'id': -3, 'name': 'host1', 'type': 'host'},
            {'id': -4, 'name': 'host3', 'type': 'host'},
        ]
    })
    names = cephadm_module.upgrade._list_crush_bucket_names_of_type('host')
    assert names == ['host1', 'host2', 'host3']


def test_advance_to_next_crush_bucket(cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target',
        'pid',
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
        crush_iterative_bucket_names=['rack1', 'rack2', 'rack3'],
    )
    cephadm_module.upgrade._ok_to_upgrade_all_osds_upgraded = True
    cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket = {'osd.0'}

    advanced = cephadm_module.upgrade._advance_to_next_crush_bucket()
    assert advanced is True
    assert cephadm_module.upgrade.upgrade_state is not None
    assert cephadm_module.upgrade.upgrade_state.crush_bucket_name == 'rack2'
    assert cephadm_module.upgrade._ok_to_upgrade_all_osds_upgraded is False
    assert cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket is None

    # Persisted for mgr failover resume on the new current bucket.
    stored = json.loads(cephadm_module.get_store('upgrade_state'))
    assert stored['crush_bucket_name'] == 'rack2'
    assert stored['crush_iterative_bucket_names'] == ['rack1', 'rack2', 'rack3']


def test_advance_to_next_crush_bucket_last_returns_false(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target',
        'pid',
        crush_bucket_type='rack',
        crush_bucket_name='rack3',
        crush_iterative_bucket_names=['rack1', 'rack2', 'rack3'],
    )
    assert cephadm_module.upgrade._advance_to_next_crush_bucket() is False
    assert cephadm_module.upgrade.upgrade_state.crush_bucket_name == 'rack3'


def test_advance_single_bucket_mode_no_queue(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target',
        'pid',
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    assert cephadm_module.upgrade._advance_to_next_crush_bucket() is False


def test_advance_after_failover_resume(
        cephadm_module: CephadmOrchestrator):
    """Interrupted auto-iterate must continue the queue after mgr failover."""
    restored = UpgradeState.from_json({
        'target_name': 'target',
        'progress_id': 'pid',
        'crush_bucket_type': 'rack',
        'crush_bucket_name': 'rack2',
        'crush_iterative_bucket_names': ['rack1', 'rack2', 'rack3'],
    })
    cephadm_module.upgrade.upgrade_state = restored
    assert cephadm_module.upgrade._advance_to_next_crush_bucket() is True
    assert cephadm_module.upgrade.upgrade_state is not None
    assert cephadm_module.upgrade.upgrade_state.crush_bucket_name == 'rack3'
    assert cephadm_module.upgrade.upgrade_state.crush_iterative_bucket_names == [
        'rack1', 'rack2', 'rack3']


def test_is_current_crush_bucket_upgrade_done_uses_cache(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target',
        'pid',
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
        target_digests=['digest-new'],
    )
    cephadm_module.upgrade._ok_to_upgrade_all_osds_upgraded = True
    cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket = {'osd.0'}
    cephadm_module.use_repo_digest = True

    done_osd = DaemonDescription(
        daemon_type='osd', daemon_id='0', hostname='host1',
        container_image_digests=['digest-new'])
    pending_osd = DaemonDescription(
        daemon_type='osd', daemon_id='1', hostname='host2',
        container_image_digests=['digest-old'])

    with mock.patch.object(
            cephadm_module.cache,
            'get_daemons_by_type',
            return_value=[done_osd, pending_osd]):
        # osd.1 is outside the bucket set, so bucket is still considered done.
        assert cephadm_module.upgrade._is_current_crush_bucket_upgrade_done(
            ['digest-new'], 'target') is True

    cephadm_module.upgrade._ok_to_upgrade_osds_in_crush_bucket = {'osd.0', 'osd.1'}
    with mock.patch.object(
            cephadm_module.cache,
            'get_daemons_by_type',
            return_value=[done_osd, pending_osd]):
        assert cephadm_module.upgrade._is_current_crush_bucket_upgrade_done(
            ['digest-new'], 'target') is False


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_status_includes_current_crush_bucket(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target',
        'pid',
        target_digests=['digest1'],
        daemon_types=['osd'],
        crush_bucket_type='rack',
        crush_bucket_name='rack2',
        crush_iterative_bucket_names=['rack1', 'rack2', 'rack3'],
    )
    cephadm_module.upgrade.upgrade_info_str = (
        cephadm_module.upgrade._crush_bucket_upgrade_info_str('rack2'))
    with mock.patch.object(cephadm_module.upgrade, '_get_upgrade_info', return_value=('1/3', [])):
        status = wait(cephadm_module, cephadm_module.upgrade_status())
    assert status.message == (
        'Currently upgrading osd daemons in rack2 (1 bucket complete, 2 in progress)')
    assert 'bucket scope' in status.which


def test_crush_bucket_upgrade_info_str_auto_iterate(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target',
        'pid',
        crush_bucket_type='host',
        crush_bucket_name='ceph-node-2',
        crush_iterative_bucket_names=['ceph-node-0', 'ceph-node-1', 'ceph-node-2'],
    )
    assert cephadm_module.upgrade._crush_bucket_upgrade_info_str('ceph-node-2') == (
        'Currently upgrading osd daemons in ceph-node-2 '
        '(2 buckets complete, 1 in progress)')
    assert cephadm_module.upgrade._crush_bucket_upgrade_info_str('ceph-node-0') == (
        'Currently upgrading osd daemons in ceph-node-0 '
        '(0 buckets complete, 3 in progress)')


def test_crush_bucket_upgrade_info_str_single_bucket(
        cephadm_module: CephadmOrchestrator):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target',
        'pid',
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
    )
    assert cephadm_module.upgrade._crush_bucket_upgrade_info_str('rack1') == (
        'Currently upgrading osd daemons in rack1')


def test_validate_bucket_upgrade_options_comma_in_name(cephadm_module: CephadmOrchestrator):
    with pytest.raises(OrchestratorError) as err:
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            'rack', 'a,b', ['osd'])
    assert str(err.value) == (
        'Invalid --crush_bucket_name: use a single name token without commas')


def test_validate_bucket_upgrade_options_multi_token_name(cephadm_module: CephadmOrchestrator):
    with pytest.raises(OrchestratorError) as err:
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            'rack', 'rack-a rack-b', ['osd'])
    assert str(err.value) == (
        'Invalid --crush_bucket_name: use a single name token without commas')


def test_validate_bucket_upgrade_options_daemon_types(cephadm_module: CephadmOrchestrator):
    osd_msg = 'Bucket parameters for OSD upgrade require --daemon-types to be "osd"'
    with pytest.raises(OrchestratorError):
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            'rack', 'rack-a', None)
    with pytest.raises(OrchestratorError):
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            'rack', 'rack-a', ['osd', 'mds'])
    with pytest.raises(OrchestratorError):
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            'rack', 'rack-a', ['mgr', 'mon', 'osd'])
    with pytest.raises(OrchestratorError) as err:
        cephadm_module.upgrade._validate_bucket_upgrade_options(
            'rack', 'rack-a', ['mgr', 'mon'])
    assert str(err.value) == osd_msg


def test_validate_bucket_upgrade_options_name_not_consulting_crush_map(
        cephadm_module: CephadmOrchestrator):
    """Name existence in the CRUSH map is not validated here."""
    cephadm_module.upgrade._validate_bucket_upgrade_options(
        'rack', 'not-in-map', ['osd'])


@mock.patch('cephadm.serve.CephadmServe._run_cephadm', _run_cephadm('{}'))
@pytest.mark.parametrize(
    "prior_autoscale,pg_autoscale_during_upgrade,autoscale_during_upgrade",
    [
        # Decision table: prior_autoscale, pg_autoscale_during_upgrade -> autoscale_during_upgrade
        (False, False, False),  # prior off, no opt-in -> autoscale off during upgrade
        (False, True, True),   # prior off, opt-in -> autoscale on during upgrade
        (True, False, False),  # prior on, no opt-in -> autoscale off during upgrade
        (True, True, True),    # prior on, opt-in -> autoscale on during upgrade
    ],
)
def test_pg_autoscale_decision_table(
    prior_autoscale,
    pg_autoscale_during_upgrade,
    autoscale_during_upgrade,
    cephadm_module: CephadmOrchestrator,
):
    """Test PG autoscaling decision table at upgrade start.
    Verifies that prior_autoscale and pg_autoscale_during_upgrade produce the
    expected autoscale_during_upgrade decision, and that _set_noautoscale is
    called only when autoscale_during_upgrade is False.
    """
    expect_set_noautoscale = not autoscale_during_upgrade
    with with_host(cephadm_module, 'host1'):
        with with_host(cephadm_module, 'host2'):
            with with_service(
                cephadm_module,
                ServiceSpec('mgr', placement=PlacementSpec(host_pattern='*', count=2)),
                status_running=True,
            ):
                cephadm_module.pg_autoscale_during_upgrade = pg_autoscale_during_upgrade

                with mock.patch.object(
                    cephadm_module.upgrade,
                    '_is_upgrade_autoscaling_allowed',
                    return_value=prior_autoscale,
                ), mock.patch.object(
                    cephadm_module.upgrade,
                    '_set_noautoscale',
                    return_value=True,
                ) as mock_set_noautoscale:
                    result = wait(
                        cephadm_module,
                        cephadm_module.upgrade_start('image_id', None),
                    )
                    assert result == 'Initiating upgrade to image_id'

                    # Decision: autoscale_during_upgrade=False -> set noautoscale
                    if expect_set_noautoscale:
                        mock_set_noautoscale.assert_called_once()
                        assert cephadm_module.upgrade.upgrade_state.noautoscale_set is True
                    else:
                        mock_set_noautoscale.assert_not_called()
                        assert getattr(
                            cephadm_module.upgrade.upgrade_state,
                            'noautoscale_set',
                            False,
                        ) is False


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.serve.CephadmServe._get_container_image_info")
@pytest.mark.parametrize(
    "daemon_types,expect_set_noautoscale",
    [
        (['mon', 'mgr'], False),        # excludes OSDs -> noautoscale not set
        (['mon', 'mgr', 'osd'], True),  # includes OSDs, prior_autoscale=False -> noautoscale set
    ],
)
def test_pg_autoscale_skipped_when_upgrade_excludes_osds(
    _get_container_image_info, cephadm_module: CephadmOrchestrator,
    daemon_types, expect_set_noautoscale
):
    """When upgrade excludes OSDs, _set_noautoscale should not be called.
    When it includes OSDs and prior_autoscale=False, _set_noautoscale should be called.
    """
    _get_container_image_info.side_effect = async_side_effect(
        ('img_id', 'ceph version 18.2.0 (hash)', ['digest'])
    )
    with with_host(cephadm_module, 'host1'):
        with with_host(cephadm_module, 'host2'):
            with with_service(
                cephadm_module,
                ServiceSpec('mgr', placement=PlacementSpec(host_pattern='*', count=2)),
                status_running=True,
            ):
                cephadm_module.pg_autoscale_during_upgrade = False

                with mock.patch.object(
                    cephadm_module.upgrade,
                    '_is_upgrade_autoscaling_allowed',
                    return_value=False,
                ), mock.patch.object(
                    cephadm_module.upgrade,
                    '_set_noautoscale',
                    return_value=True,
                ) as mock_set_noautoscale:
                    result = wait(
                        cephadm_module,
                        cephadm_module.upgrade_start(
                            'image_id', None,
                            daemon_types=daemon_types,
                        ),
                    )
                    assert result == 'Initiating upgrade to image_id'
                    if expect_set_noautoscale:
                        mock_set_noautoscale.assert_called_once()
                    else:
                        mock_set_noautoscale.assert_not_called()


@pytest.mark.parametrize(
    "prior_autoscale,opt_in,autoscale_after",
    [
        # Decision table: prior_autoscale, opt-in -> autoscale_after
        (False, False, False),  # Case 1: prior off, no opt-in -> autoscale off after
        (False, True, False),   # Case 2: prior off, opt-in -> autoscale off after (revert)
        (True, False, True),   # Case 3: prior on, no opt-in -> autoscale on after (revert)
        (True, True, True),    # Case 4: prior on, opt-in -> autoscale on after
    ],
)
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.serve.CephadmServe._get_container_image_info")
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
def test_pg_autoscale_revert_after_upgrade(
    check_mon_command,
    _get_container_image_info,
    prior_autoscale,
    opt_in,
    autoscale_after,
    cephadm_module: CephadmOrchestrator,
):
    """Test autoscale_after per decision table: prior_autoscale, opt-in -> autoscale_after.
    Cases 1,3: we set noautoscale during upgrade, so we restore to prior on stop.
    Cases 2,4: we never set noautoscale, so no restore; cluster stays as prior.
    """
    _get_container_image_info.side_effect = async_side_effect(
        ('img_id', 'ceph version 18.2.0 (hash)', ['digest'])
    )
    check_mon_command.return_value = (0, '', '')

    with with_host(cephadm_module, 'host1'):
        with with_host(cephadm_module, 'host2'):
            with with_service(
                cephadm_module,
                ServiceSpec('mgr', placement=PlacementSpec(host_pattern='*', count=2)),
                status_running=True,
            ):
                cephadm_module.pg_autoscale_during_upgrade = opt_in

                with mock.patch.object(
                    cephadm_module.upgrade,
                    '_is_upgrade_autoscaling_allowed',
                    return_value=prior_autoscale,
                ):
                    wait(
                        cephadm_module,
                        cephadm_module.upgrade_start(
                            'image_id', None,
                            daemon_types=['mon', 'mgr', 'osd'],
                        ),
                    )

                # upgrade_stop triggers _unset_noautoscale when noautoscale_set
                check_mon_command.reset_mock()
                wait(cephadm_module, cephadm_module.upgrade_stop())

                # Verify autoscale_after: restore path (cases 1,3) vs no restore (cases 2,4)
                config_calls = [
                    c for c in check_mon_command.call_args_list
                    if isinstance(c[0][0], dict)
                    and c[0][0].get('name') == 'osd_pool_default_pg_autoscale_mode'
                ]
                if not opt_in:
                    # Cases 1,3: we set noautoscale, so we restore
                    assert len(config_calls) >= 1
                    expected_value = 'on' if autoscale_after else 'off'
                    assert any(
                        c[0][0].get('value') == expected_value
                        for c in config_calls
                    )
                else:
                    # Cases 2,4: we never set noautoscale, so no restore calls
                    assert len(config_calls) == 0


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_not_enough_mgrs(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'host1'):
        with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=1)), CephadmOrchestrator.apply_mgr, ''):
            with pytest.raises(OrchestratorError):
                wait(cephadm_module, cephadm_module.upgrade_start('image_id', None))


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
def test_enough_mons_for_ok_to_stop(check_mon_command, cephadm_module: CephadmOrchestrator):
    # only 2 monitors, not enough for ok-to-stop to ever pass
    check_mon_command.return_value = (
        0, '{"monmap": {"mons": [{"name": "mon.1"}, {"name": "mon.2"}]}}', '')
    assert not cephadm_module.upgrade._enough_mons_for_ok_to_stop()

    # 3 monitors, ok-to-stop should work fine
    check_mon_command.return_value = (
        0, '{"monmap": {"mons": [{"name": "mon.1"}, {"name": "mon.2"}, {"name": "mon.3"}]}}', '')
    assert cephadm_module.upgrade._enough_mons_for_ok_to_stop()


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.module.HostCache.get_daemons_by_service")
@mock.patch("cephadm.CephadmOrchestrator.get")
def test_enough_mds_for_ok_to_stop(get, get_daemons_by_service, cephadm_module: CephadmOrchestrator):
    get.side_effect = [{'filesystems': [{'mdsmap': {'fs_name': 'test', 'max_mds': 1}}]}]
    get_daemons_by_service.side_effect = [[DaemonDescription()]]
    assert not cephadm_module.upgrade._enough_mds_for_ok_to_stop(
        DaemonDescription(daemon_type='mds', daemon_id='test.host1.gfknd', service_name='mds.test'))

    get.side_effect = [{'filesystems': [{'mdsmap': {'fs_name': 'myfs.test', 'max_mds': 2}}]}]
    get_daemons_by_service.side_effect = [[DaemonDescription(), DaemonDescription()]]
    assert not cephadm_module.upgrade._enough_mds_for_ok_to_stop(
        DaemonDescription(daemon_type='mds', daemon_id='myfs.test.host1.gfknd', service_name='mds.myfs.test'))

    get.side_effect = [{'filesystems': [{'mdsmap': {'fs_name': 'myfs.test', 'max_mds': 1}}]}]
    get_daemons_by_service.side_effect = [[DaemonDescription(), DaemonDescription()]]
    assert cephadm_module.upgrade._enough_mds_for_ok_to_stop(
        DaemonDescription(daemon_type='mds', daemon_id='myfs.test.host1.gfknd', service_name='mds.myfs.test'))


def test_upgrade_health_error_alert_id_registered():
    # https://tracker.ceph.com/issues/ (cephadm-upgrade-fs-max-mds-rejected-by-mon)
    # The alert must be registered in UPGRADE_ERRORS *before* _fail_upgrade()
    # can raise it -- _fail_upgrade() asserts membership.
    assert 'UPGRADE_HEALTH_ERROR' in CephadmUpgrade.UPGRADE_ERRORS


def _fs_health_warning_error(retval: int = -errno.EPERM) -> MonCommandFailed:
    return MonCommandFailed(
        'fs set failed: One or more file system health warnings are present. '
        'Modifying the file system setting variable "max_mds" may not help '
        'troubleshoot or recover from these warnings and may further '
        'destabilize the system. If you really wish to proceed, run again '
        f'with --yes-i-really-mean-it retval: {retval}'
    )


def _mgr_health_get_result(
        *check_ids: str, severity: str = 'HEALTH_WARN', message: Optional[str] = None) -> dict:
    """Mimics the shape of self.mgr.get('health') for the given active check ids,
    all reported at the same severity and message (real health reports carry one of
    each per check)."""
    check = {
        'severity': severity,
        'summary': {'message': message or 'no summary available'},
    }
    return {'json': json.dumps({'checks': {c: dict(check) for c in check_ids}})}


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@mock.patch("cephadm.CephadmOrchestrator.get")
def test_prepare_for_mds_upgrade_health_warning_pauses_with_alert(
        get, check_mon_command, cephadm_module: CephadmOrchestrator):
    # Scale-down side (upgrade.py:_prepare_for_mds_upgrade). The mon rejects
    # `fs set <fs> max_mds 1` while MDS_CLIENT_RECALL is active; this must
    # surface as the new, actionable UPGRADE_HEALTH_ERROR alert instead of
    # falling through to the opaque, generic UPGRADE_EXCEPTION.
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    get.side_effect = [
        {'filesystems': [{'id': 1, 'mdsmap': {
            'fs_name': 'cephfs1', 'max_mds': 2, 'flags': 0}}]},
        _mgr_health_get_result('MDS_CLIENT_RECALL', message='1 clients failing to respond to cache pressure'),
    ]
    check_mon_command.side_effect = _fs_health_warning_error()

    result = cephadm_module.upgrade._prepare_for_mds_upgrade('20.2.1', [])

    assert result is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_HEALTH_ERROR' in cephadm_module.health_checks
    alert = cephadm_module.health_checks['UPGRADE_HEALTH_ERROR']
    assert "cephfs1" in alert['summary']
    detail_text = ' '.join(alert['detail'])
    assert 'ceph fs set cephfs1 max_mds 1 --yes-i-really-mean-it' in detail_text
    # The warning's own severity and summary message are surfaced verbatim,
    # not a hand-written guess at how serious or transient it is.
    assert 'MDS_CLIENT_RECALL (HEALTH_WARN)' in detail_text
    assert '1 clients failing to respond to cache pressure' in detail_text


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@mock.patch("cephadm.CephadmOrchestrator.get")
def test_prepare_for_mds_upgrade_health_warning_error_severity_cautions_against_override(
        get, check_mon_command, cephadm_module: CephadmOrchestrator):
    # Not every health warning that can trip this mon gate is transient --
    # MDS_DAMAGE (real metadata damage) is reported at HEALTH_ERR, not WARN.
    # The alert must surface that real severity rather than assuming every
    # cause behaves like the common, usually-transient case.
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    get.side_effect = [
        {'filesystems': [{'id': 1, 'mdsmap': {
            'fs_name': 'cephfs1', 'max_mds': 2, 'flags': 0}}]},
        _mgr_health_get_result('MDS_DAMAGE', severity='HEALTH_ERR', message='1 mds daemon damaged'),
    ]
    check_mon_command.side_effect = _fs_health_warning_error()

    result = cephadm_module.upgrade._prepare_for_mds_upgrade('20.2.1', [])

    assert result is False
    assert cephadm_module.upgrade.upgrade_state.paused is True
    detail_text = ' '.join(cephadm_module.health_checks['UPGRADE_HEALTH_ERROR']['detail'])
    assert 'MDS_DAMAGE (HEALTH_ERR)' in detail_text
    assert '1 mds daemon damaged' in detail_text


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@mock.patch("cephadm.CephadmOrchestrator.get")
def test_complete_mds_upgrade_health_warning_pauses_with_alert(
        get, check_mon_command, cephadm_module: CephadmOrchestrator):
    # Restore side (upgrade.py:_complete_mds_upgrade) has the identical,
    # previously-unguarded exposure as the scale-down side. fs_original_max_mds
    # must be left intact (not cleared) so a resumed upgrade retries the
    # restore rather than silently abandoning it at max_mds=1.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image', 'pid', fs_original_max_mds={1: 3})
    get.side_effect = [
        {'filesystems': [{'id': 1, 'mdsmap': {'fs_name': 'cephfs1'}}]},
        _mgr_health_get_result('MDS_CLIENT_RECALL'),
    ]
    check_mon_command.side_effect = _fs_health_warning_error()

    cephadm_module.upgrade._complete_mds_upgrade()

    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert 'UPGRADE_HEALTH_ERROR' in cephadm_module.health_checks
    alert = cephadm_module.health_checks['UPGRADE_HEALTH_ERROR']
    assert "cephfs1" in alert['summary']
    assert 'ceph fs set cephfs1 max_mds 3 --yes-i-really-mean-it' in ' '.join(alert['detail'])
    # not cleared: a resumed upgrade must retry the restore, not skip it
    assert cephadm_module.upgrade.upgrade_state.fs_original_max_mds == {1: 3}


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@mock.patch("cephadm.CephadmOrchestrator.get")
def test_complete_mds_upgrade_skips_filesystem_already_restored_by_manual_override(
        get, check_mon_command, cephadm_module: CephadmOrchestrator):
    # If an operator ran the alert's `--yes-i-really-mean-it` override by hand
    # while paused, max_mds is already back at its original value by the time
    # the upgrade resumes. Resending `fs set max_mds` here would needlessly
    # re-trip the mon's health-warning gate (it rejects on the warning alone,
    # regardless of whether the value actually changes) -- see FSCommands.cc's
    # `var == "max_mds" && !confirm && has_any_health_warning()` check, which
    # doesn't compare against the current value at all.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image', 'pid', fs_original_max_mds={1: 3})
    get.side_effect = [
        {'filesystems': [{'id': 1, 'mdsmap': {'fs_name': 'cephfs1', 'max_mds': 3}}]},
    ]

    cephadm_module.upgrade._complete_mds_upgrade()

    check_mon_command.assert_not_called()
    assert cephadm_module.upgrade.upgrade_state.paused is not True
    assert cephadm_module.upgrade.upgrade_state.fs_original_max_mds == {}


@mock.patch.object(CephadmUpgrade, '_mark_upgrade_complete')
@mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={})
@mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle')
@mock.patch("cephadm.module.CephadmOrchestrator.get_active_mgr_digests", return_value=[])
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@mock.patch("cephadm.CephadmOrchestrator.get")
@mock.patch(
    "cephadm.module.CephadmOrchestrator.version",
    new_callable=mock.PropertyMock,
    return_value='ceph version 19.3.0-0 (hash)',
)
@mock.patch('cephadm.upgrade.CEPH_UPGRADE_ORDER', ['mds'])
def test_do_upgrade_stops_tick_when_mds_restore_pauses_on_health_warning(
        _version, get, check_mon_command, _get_active_mgr_digests,
        _lookup_release_name, _get_distinct_container_image_settings,
        _mark_upgrade_complete, cephadm_module: CephadmOrchestrator):
    # _complete_mds_upgrade() pausing (UPGRADE_HEALTH_ERROR) must stop this
    # _do_upgrade() tick immediately -- otherwise it falls through to
    # _mark_upgrade_complete() in the same tick, dropping fs_original_max_mds
    # and leaving the restore permanently unfinished.
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image', 'pid',
        target_id='image_id',
        target_digests=['new_image@repo_digest'],
        target_version='19.3.0-0',
        health_warnings_mute_skipped=True,
        fs_original_max_mds={1: 3},
    )
    get.side_effect = [
        {'filesystems': [{'id': 1, 'mdsmap': {'fs_name': 'cephfs1'}}]},
        _mgr_health_get_result('MDS_CLIENT_RECALL'),
    ]
    check_mon_command.side_effect = _fs_health_warning_error()

    cephadm_module.upgrade._do_upgrade()

    assert cephadm_module.upgrade.upgrade_state is not None
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert cephadm_module.upgrade.upgrade_state.fs_original_max_mds == {1: 3}
    _mark_upgrade_complete.assert_not_called()


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@mock.patch("cephadm.CephadmOrchestrator.get")
def test_prepare_for_mds_upgrade_succeeds_without_health_warning(
        get, check_mon_command, cephadm_module: CephadmOrchestrator):
    # Sanity check: an ordinary successful `fs set max_mds` must proceed
    # exactly as before this change -- no alert, no pause.
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    get.side_effect = [
        {'filesystems': [{'id': 1, 'mdsmap': {
            'fs_name': 'cephfs1', 'max_mds': 2, 'flags': 0}}]},
    ]
    check_mon_command.return_value = (0, '', '')

    result = cephadm_module.upgrade._prepare_for_mds_upgrade('20.2.1', [])

    assert result is False  # scaling in progress, same as pre-existing behavior
    assert cephadm_module.upgrade.upgrade_state.paused is not True
    assert 'UPGRADE_HEALTH_ERROR' not in cephadm_module.health_checks


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@mock.patch("cephadm.CephadmOrchestrator.get")
def test_prepare_for_mds_upgrade_reraises_unrelated_mon_command_failed(
        get, check_mon_command, cephadm_module: CephadmOrchestrator):
    # A MonCommandFailed for a *different* reason must not be misclassified
    # as the health-warning case -- it should still propagate so the
    # existing generic UPGRADE_EXCEPTION handler in continue_upgrade() can
    # catch it, preserving today's fallback behavior for unrelated failures.
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    get.side_effect = [
        {'filesystems': [{'id': 1, 'mdsmap': {
            'fs_name': 'cephfs1', 'max_mds': 2, 'flags': 0}}]},
    ]
    check_mon_command.side_effect = MonCommandFailed(
        f'fs set failed: Invalid file system name retval: {-errno.EINVAL}')

    with pytest.raises(MonCommandFailed):
        cephadm_module.upgrade._prepare_for_mds_upgrade('20.2.1', [])

    assert 'UPGRADE_HEALTH_ERROR' not in cephadm_module.health_checks


def _mds_need_upgrade_entries() -> List[Tuple[DaemonDescription, bool]]:
    return [
        (DaemonDescription(
            daemon_type='mds',
            daemon_id=f'cephfs.host{i}.abcdef',
            hostname=f'host{i}',
            container_image_id='old_digest',
            service_name='mds.cephfs',
        ), False)
        for i in range(1, 4)
    ]


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch.object(CephadmUpgrade, '_enough_mds_for_ok_to_stop', return_value=True)
@mock.patch.object(CephadmUpgrade, '_wait_for_ok_to_stop', return_value=True)
def test_to_upgrade_batches_mds_when_fail_fs(
        _wait_for_ok_to_stop: mock.MagicMock,
        _enough_mds_for_ok_to_stop: mock.MagicMock,
        cephadm_module: CephadmOrchestrator):
    # https://tracker.ceph.com/issues/78304
    need_upgrade = _mds_need_upgrade_entries()

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image', 'pid', fail_fs=True)
    cont, to_upgrade = cephadm_module.upgrade._to_upgrade(need_upgrade, 'target_image')
    assert cont
    assert len(to_upgrade) == 3
    assert [d[0].name() for d in to_upgrade] == [d[0].name() for d in need_upgrade]
    _wait_for_ok_to_stop.assert_not_called()

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image', 'pid', fail_fs=False)
    cont, to_upgrade = cephadm_module.upgrade._to_upgrade(need_upgrade, 'target_image')
    assert cont
    assert len(to_upgrade) == 1
    assert to_upgrade[0][0].name() == need_upgrade[0][0].name()


def _gateway_daemons(
        daemon_type: str,
        services: int,
        daemons_per_service: int,
        digest: str = 'old_digest') -> List[DaemonDescription]:
    service = daemon_type_to_service(daemon_type)
    return [
        DaemonDescription(
            daemon_type=daemon_type,
            daemon_id=f'svc{s}.host{d}.abcdef',
            hostname=f'host{d}',
            container_image_id=digest,
            container_image_digests=[digest],
            deployed_by=[digest],
            service_name=f'{service}.svc{s}',
        )
        for s in range(1, services + 1)
        for d in range(1, daemons_per_service + 1)
    ]


def _gateway_need_upgrade_entries(
        daemon_type: str,
        services: int,
        daemons_per_service: int) -> List[Tuple[DaemonDescription, bool]]:
    return [
        (d, False)
        for d in _gateway_daemons(daemon_type, services, daemons_per_service)
    ]


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_to_upgrade_limits_nfs_batch_by_service(cephadm_module: CephadmOrchestrator):
    # nfs is the one type batched by whole services: restarting one daemon
    # sends the rest of its service into a grace period, so a service that is
    # split across passes pays for one grace period per pass
    # 10 services of 3 daemons each
    need_upgrade = _gateway_need_upgrade_entries('nfs', 10, 3)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.max_gateway_upgrades_per_pass = 8

    cont, to_upgrade = cephadm_module.upgrade._to_upgrade(need_upgrade, 'target_image')
    assert cont
    # 2 full services (6 daemons) fit, a third would exceed the limit of 8
    assert len(to_upgrade) == 6
    assert [d[0].name() for d in to_upgrade] == [d[0].name() for d in need_upgrade[:6]]
    assert {d[0].service_name() for d in to_upgrade} == {f'nfs.svc{s}' for s in (1, 2)}


@pytest.mark.parametrize("daemon_type", ['smb', 'iscsi', 'nvmeof', 'rgw'])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_to_upgrade_limits_gateway_batch_per_daemon(
        daemon_type: str, cephadm_module: CephadmOrchestrator):
    # every gateway type other than nfs is capped per daemon, so that a pass
    # never restarts all daemons of a service at once
    # 10 services of 3 daemons each
    need_upgrade = _gateway_need_upgrade_entries(daemon_type, 10, 3)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.max_gateway_upgrades_per_pass = 8

    cont, to_upgrade = cephadm_module.upgrade._to_upgrade(need_upgrade, 'target_image')
    assert cont
    assert len(to_upgrade) == 8
    assert [d[0].name() for d in to_upgrade] == [d[0].name() for d in need_upgrade[:8]]
    # the 8th daemon is the 2nd of the 3rd service, so the cap splits a service
    service = daemon_type_to_service(daemon_type)
    assert [d[0].service_name() for d in to_upgrade].count(f'{service}.svc3') == 2


@pytest.mark.parametrize("daemon_type", ['smb', 'iscsi', 'nvmeof', 'rgw'])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_to_upgrade_gateway_batch_splits_one_large_service(
        daemon_type: str, cephadm_module: CephadmOrchestrator):
    # a single service larger than the limit is split, which is the case the
    # cap exists for: a 77 daemon service is not restarted in one pass
    need_upgrade = _gateway_need_upgrade_entries(daemon_type, 1, 77)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.max_gateway_upgrades_per_pass = 16

    cont, to_upgrade = cephadm_module.upgrade._to_upgrade(need_upgrade, 'target_image')
    assert cont
    assert len(to_upgrade) == 16
    assert [d[0].name() for d in to_upgrade] == [d[0].name() for d in need_upgrade[:16]]


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_to_upgrade_nfs_batch_never_splits_a_service(
        cephadm_module: CephadmOrchestrator, caplog):
    # a single nfs service with more daemons than the limit is still upgraded
    # in one pass, otherwise the upgrade would never progress
    caplog.set_level(logging.WARNING, logger='cephadm.upgrade')
    need_upgrade = _gateway_need_upgrade_entries('nfs', 1, 5)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.max_gateway_upgrades_per_pass = 2

    cont, to_upgrade = cephadm_module.upgrade._to_upgrade(need_upgrade, 'target_image')
    assert cont
    assert len(to_upgrade) == 5
    # the oversized service is called out, it is the one case where a pass
    # upgrades more daemons than max_gateway_upgrades_per_pass
    assert any(
        'Service nfs.svc1 has 5 daemons, more than '
        'max_gateway_upgrades_per_pass (2)' in r.message
        for r in caplog.records
    )


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_to_upgrade_gateway_batch_limit_disabled(cephadm_module: CephadmOrchestrator):
    need_upgrade = _gateway_need_upgrade_entries('nfs', 10, 3)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    cephadm_module.max_gateway_upgrades_per_pass = 0

    cont, to_upgrade = cephadm_module.upgrade._to_upgrade(need_upgrade, 'target_image')
    assert cont
    assert len(to_upgrade) == 30


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch.object(CephadmUpgrade, '_enough_mds_for_ok_to_stop', return_value=False)
def test_to_upgrade_gateway_batch_limit_not_applied_to_other_types(
        _enough_mds_for_ok_to_stop: mock.MagicMock,
        cephadm_module: CephadmOrchestrator):
    # non gateway/rgw types keep their ok-to-stop driven batching
    need_upgrade = _mds_need_upgrade_entries()
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image', 'pid', fail_fs=True)
    cephadm_module.max_gateway_upgrades_per_pass = 1

    cont, to_upgrade = cephadm_module.upgrade._to_upgrade(need_upgrade, 'target_image')
    assert cont
    assert len(to_upgrade) == 3


@pytest.mark.parametrize(
    "daemon_types,services,hosts,expected",
    [
        # no filter beyond the daemon type: whole services from the start of
        # the list until the limit of 3 is reached
        (['nfs'], None, None, ['nfs.svc1.host1.abcdef', 'nfs.svc1.host2.abcdef']),
        # --services: only the filtered services are candidates, and they are
        # still added to the batch as whole services
        (None, ['nfs.svc2', 'nfs.svc3'], None,
         ['nfs.svc2.host1.abcdef', 'nfs.svc2.host2.abcdef']),
        # --hosts: the batch is limited after the host filter, so it holds 3
        # daemons from 3 different services rather than 3 whole services
        (['nfs'], None, ['host1'],
         ['nfs.svc1.host1.abcdef', 'nfs.svc2.host1.abcdef', 'nfs.svc3.host1.abcdef']),
    ]
)
@mock.patch.object(CephadmUpgrade, '_upgrade_daemons')
@mock.patch.object(CephadmUpgrade, '_handle_need_upgrade_self')
@mock.patch.object(CephadmUpgrade, '_set_container_images')
@mock.patch.object(CephadmUpgrade, '_complete_osd_upgrade')
@mock.patch.object(CephadmUpgrade, '_complete_mds_upgrade')
@mock.patch.object(CephadmUpgrade, '_update_upgrade_progress')
@mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={})
@mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle')
@mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command", return_value=(0, '{}', ''))
@mock.patch("cephadm.module.CephadmOrchestrator.set_container_image")
@mock.patch("cephadm.module.CephadmOrchestrator.get_active_mgr_digests")
@mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
    'min_mon_release': 19,
    'require_osd_release': 'tentacle',
    'have_local_config_map': True,
})
@mock.patch(
    "cephadm.module.CephadmOrchestrator.version",
    new_callable=mock.PropertyMock,
    return_value='ceph version 19.3.0-0 (hash)',
)
@mock.patch("cephadm.module.HostCache.get_daemons_by_service")
@mock.patch("cephadm.module.HostCache.get_daemons")
def test_do_upgrade_gateway_batch_with_upgrade_filters(
    get_daemons: mock.MagicMock,
    get_daemons_by_service: mock.MagicMock,
    _version: mock.MagicMock,
    _get: mock.MagicMock,
    get_active_mgr_digests: mock.MagicMock,
    _set_container_image: mock.MagicMock,
    _check_mon_command: mock.MagicMock,
    _lookup_release_name: mock.MagicMock,
    _get_distinct_container_image_settings: mock.MagicMock,
    _update_upgrade_progress: mock.MagicMock,
    _complete_mds_upgrade: mock.MagicMock,
    _complete_osd_upgrade: mock.MagicMock,
    _set_container_images: mock.MagicMock,
    _handle_need_upgrade_self: mock.MagicMock,
    _upgrade_daemons: mock.MagicMock,
    daemon_types: Optional[List[str]],
    services: Optional[List[str]],
    hosts: Optional[List[str]],
    expected: List[str],
    cephadm_module: CephadmOrchestrator,
) -> None:
    # the batch limit is applied on top of the --daemon-types/--services/--hosts
    # filters of a staggered upgrade, never outside of them
    target_digest = 'new_image@repo_digest'
    get_active_mgr_digests.return_value = [target_digest]
    # 4 nfs services with one daemon on host1 and one on host2 each
    daemons = _gateway_daemons('nfs', 4, 2)
    get_daemons.return_value = daemons
    get_daemons_by_service.side_effect = \
        lambda service: [d for d in daemons if d.service_name() == service]

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        '0',
        target_id='image_id',
        target_digests=[target_digest],
        target_version='19.3.0-0',
        daemon_types=daemon_types,
        services=services,
        hosts=hosts,
    )
    cephadm_module.max_gateway_upgrades_per_pass = 3

    cephadm_module.upgrade._do_upgrade()

    batches = [c.args[0] for c in _upgrade_daemons.call_args_list if c.args[0]]
    assert len(batches) == 1
    assert [d[0].name() for d in batches[0]] == expected


@pytest.mark.parametrize(
    "daemon_types,services,hosts,expected",
    [
        # --daemon-types without nvmeof: the nvmeof gateways belong to a later
        # staggered pass and must be left alone
        (['ceph-exporter'], None, None, []),
        # --services on the exporter service only: same thing
        (None, ['ceph-exporter.svc1'], None, []),
        # --daemon-types nvmeof: this is the pass that owns them
        (['nvmeof'], None, None,
         ['nvmeof.svc1.host1.abcdef', 'nvmeof.svc1.host2.abcdef']),
        # --daemon-types nvmeof --hosts host1: only the gateway on host1
        (['nvmeof'], None, ['host1'], ['nvmeof.svc1.host1.abcdef']),
    ]
)
@mock.patch.object(CephadmUpgrade, '_upgrade_daemons')
@mock.patch.object(CephadmUpgrade, '_handle_need_upgrade_self')
@mock.patch.object(CephadmUpgrade, '_set_container_images')
@mock.patch.object(CephadmUpgrade, '_complete_osd_upgrade')
@mock.patch.object(CephadmUpgrade, '_complete_mds_upgrade')
@mock.patch.object(CephadmUpgrade, '_update_upgrade_progress')
@mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={})
@mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle')
@mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command", return_value=(0, '{}', ''))
@mock.patch("cephadm.module.CephadmOrchestrator.set_container_image")
@mock.patch("cephadm.module.CephadmOrchestrator.get_active_mgr_digests")
@mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
    'min_mon_release': 19,
    'require_osd_release': 'tentacle',
    'have_local_config_map': True,
})
@mock.patch(
    "cephadm.module.CephadmOrchestrator.version",
    new_callable=mock.PropertyMock,
    return_value='ceph version 19.3.0-0 (hash)',
)
@mock.patch("cephadm.module.HostCache.get_daemons_by_service")
@mock.patch("cephadm.module.HostCache._get_daemons")
@mock.patch("cephadm.module.HostCache.get_daemons")
def test_do_upgrade_nvmeof_respects_upgrade_filters(
    get_daemons: mock.MagicMock,
    _get_daemons: mock.MagicMock,
    get_daemons_by_service: mock.MagicMock,
    _version: mock.MagicMock,
    _get: mock.MagicMock,
    get_active_mgr_digests: mock.MagicMock,
    _set_container_image: mock.MagicMock,
    _check_mon_command: mock.MagicMock,
    _lookup_release_name: mock.MagicMock,
    _get_distinct_container_image_settings: mock.MagicMock,
    _update_upgrade_progress: mock.MagicMock,
    _complete_mds_upgrade: mock.MagicMock,
    _complete_osd_upgrade: mock.MagicMock,
    _set_container_images: mock.MagicMock,
    _handle_need_upgrade_self: mock.MagicMock,
    _upgrade_daemons: mock.MagicMock,
    daemon_types: Optional[List[str]],
    services: Optional[List[str]],
    hosts: Optional[List[str]],
    expected: List[str],
    cephadm_module: CephadmOrchestrator,
) -> None:
    # nvmeof is redeployed once every ceph image daemon is upgraded, but that
    # must still happen inside the --daemon-types/--services/--hosts filters of
    # the running staggered pass, not on every nvmeof daemon in the cluster
    target_digest = 'new_image@repo_digest'
    get_active_mgr_digests.return_value = [target_digest]
    # ceph-exporter is the last ceph image type of the upgrade order and is
    # already fully upgraded, so the nvmeof redeploy gate is open
    daemons = _gateway_daemons('ceph-exporter', 1, 2, digest=target_digest)
    # nvmeof runs its own image, so it only ever needs a redeploy: it is on the
    # "correct" image but was deployed by the pre-upgrade mgr
    daemons += _gateway_daemons('nvmeof', 1, 2)
    get_daemons.return_value = daemons
    _get_daemons.return_value = daemons
    get_daemons_by_service.side_effect = \
        lambda service: [d for d in daemons if d.service_name() == service]

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        '0',
        target_id='image_id',
        target_digests=[target_digest],
        target_version='19.3.0-0',
        daemon_types=daemon_types,
        services=services,
        hosts=hosts,
    )

    cephadm_module.upgrade._do_upgrade()

    upgraded = [d[0].name() for c in _upgrade_daemons.call_args_list for d in c.args[0]]
    assert upgraded == expected


@pytest.mark.parametrize("current_version, use_tags, show_all_versions, tags, result",
                         [
                             # several candidate versions (from different major versions)
                             (
                                 (16, 1, '16.1.0'),
                                 False,  # use_tags
                                 False,  # show_all_versions
                                 [
                                     'v17.1.0',
                                     'v16.2.7',
                                     'v16.2.6',
                                     'v16.2.5',
                                     'v16.1.4',
                                     'v16.1.3',
                                     'v15.2.0',
                                 ],
                                 ['17.1.0', '16.2.7', '16.2.6', '16.2.5', '16.1.4', '16.1.3']
                             ),
                             # candidate minor versions are available
                             (
                                 (16, 1, '16.1.0'),
                                 False,  # use_tags
                                 False,  # show_all_versions
                                 [
                                     'v16.2.2',
                                     'v16.2.1',
                                     'v16.1.6',
                                 ],
                                 ['16.2.2', '16.2.1', '16.1.6']
                             ),
                             # all versions are less than the current version
                             (
                                 (17, 2, '17.2.0'),
                                 False,  # use_tags
                                 False,  # show_all_versions
                                 [
                                     'v17.1.0',
                                     'v16.2.7',
                                     'v16.2.6',
                                 ],
                                 []
                             ),
                             # show all versions (regardless of the current version)
                             (
                                 (16, 1, '16.1.0'),
                                 False,  # use_tags
                                 True,   # show_all_versions
                                 [
                                     'v17.1.0',
                                     'v16.2.7',
                                     'v16.2.6',
                                     'v15.1.0',
                                     'v14.2.0',
                                 ],
                                 ['17.1.0', '16.2.7', '16.2.6', '15.1.0', '14.2.0']
                             ),
                             # show all tags (regardless of the current version and show_all_versions flag)
                             (
                                 (16, 1, '16.1.0'),
                                 True,   # use_tags
                                 False,  # show_all_versions
                                 [
                                     'v17.1.0',
                                     'v16.2.7',
                                     'v16.2.6',
                                     'v16.2.5',
                                     'v16.1.4',
                                     'v16.1.3',
                                     'v15.2.0',
                                 ],
                                 ['v15.2.0', 'v16.1.3', 'v16.1.4', 'v16.2.5',
                                     'v16.2.6', 'v16.2.7', 'v17.1.0']
                             ),
                         ])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_ls(current_version, use_tags, show_all_versions, tags, result, cephadm_module: CephadmOrchestrator):
    with mock.patch('cephadm.upgrade.Registry.get_tags', return_value=tags):
        with mock.patch('cephadm.upgrade.CephadmUpgrade._get_current_version', return_value=current_version):
            out = cephadm_module.upgrade.upgrade_ls(None, use_tags, show_all_versions)
            if use_tags:
                assert out['tags'] == result
            else:
                assert out['versions'] == result


@pytest.mark.parametrize(
    "upgraded, not_upgraded, daemon_types, hosts, services, should_block",
    # [ ([(type, host, id), ... ], [...], [daemon types], [hosts], [services], True/False), ... ]
    [
        (  # valid, upgrade mgr daemons
            [],
            [('mgr', 'a', 'a.x'), ('mon', 'a', 'a')],
            ['mgr'],
            None,
            None,
            False
        ),
        (  # invalid, can't upgrade mons until mgr is upgraded
            [],
            [('mgr', 'a', 'a.x'), ('mon', 'a', 'a')],
            ['mon'],
            None,
            None,
            True
        ),
        (  # invalid, can't upgrade mon service until all mgr daemons are upgraded
            [],
            [('mgr', 'a', 'a.x'), ('mon', 'a', 'a')],
            None,
            None,
            ['mon'],
            True
        ),
        (  # valid, upgrade mgr service
            [],
            [('mgr', 'a', 'a.x'), ('mon', 'a', 'a')],
            None,
            None,
            ['mgr'],
            False
        ),
        (  # valid, mgr is already upgraded so can upgrade mons
            [('mgr', 'a', 'a.x')],
            [('mon', 'a', 'a')],
            ['mon'],
            None,
            None,
            False
        ),
        (  # invalid, can't upgrade all daemons on b b/c un-upgraded mgr on a
            [],
            [('mgr', 'b', 'b.y'), ('mon', 'a', 'a')],
            None,
            ['a'],
            None,
            True
        ),
        (  # valid, only daemon on b is a mgr
            [],
            [('mgr', 'a', 'a.x'), ('mgr', 'b', 'b.y'), ('mon', 'a', 'a')],
            None,
            ['b'],
            None,
            False
        ),
        (  # invalid, can't upgrade mon on a while mgr on b is un-upgraded
            [],
            [('mgr', 'a', 'a.x'), ('mgr', 'b', 'b.y'), ('mon', 'a', 'a')],
            None,
            ['a'],
            None,
            True
        ),
        (  # valid, only upgrading the mgr on a
            [],
            [('mgr', 'a', 'a.x'), ('mgr', 'b', 'b.y'), ('mon', 'a', 'a')],
            ['mgr'],
            ['a'],
            None,
            False
        ),
        (  # valid, mgr daemon not on b are upgraded
            [('mgr', 'a', 'a.x')],
            [('mgr', 'b', 'b.y'), ('mon', 'a', 'a')],
            None,
            ['b'],
            None,
            False
        ),
        (  # valid, all the necessary hosts are covered, mgr on c is already upgraded
            [('mgr', 'c', 'c.z')],
            [('mgr', 'a', 'a.x'), ('mgr', 'b', 'b.y'), ('mon', 'a', 'a'), ('osd', 'c', '0')],
            None,
            ['a', 'b'],
            None,
            False
        ),
        (  # invalid, can't upgrade mon on a while mgr on b is un-upgraded
            [],
            [('mgr', 'a', 'a.x'), ('mgr', 'b', 'b.y'), ('mon', 'a', 'a')],
            ['mgr', 'mon'],
            ['a'],
            None,
            True
        ),
        (  # valid, only mon not on "b" is upgraded already. Case hit while making teuthology test
            [('mon', 'a', 'a')],
            [('mon', 'b', 'x'), ('mon', 'b', 'y'), ('osd', 'a', '1'), ('osd', 'b', '2')],
            ['mon', 'osd'],
            ['b'],
            None,
            False
        ),
        (  # invalid, can't upgrade crash on a while mon on a is not upgraded
            [('mgr', 'a', 'a.x')],
            [('mon', 'a', 'a'), ('crash', 'a', 'a')],
            ['crash'],
            ['a'],
            None,
            True
        ),
        (  # invalid, can't upgrade crash on a while mgr on a is not upgraded
            [('mon', 'a', 'a')],
            [('mgr', 'a', 'a.x'), ('crash', 'a', 'a')],
            ['crash'],
            ['a'],
            None,
            True
        ),
        (  # invalid, can't upgrade crash service on a while mon on a is not upgraded
            [('mgr', 'a', 'a.x')],
            [('mon', 'a', 'a'), ('crash', 'a', 'a')],
            None,
            ['a'],
            ['crash'],
            True
        ),
        (  # valid, all ceph types upgraded so can upgrade nvmeof
            [('mgr', 'a', 'a.x'), ('mon', 'a', 'a'), ('osd', 'a', '0')],
            [('nvmeof', 'a', 'pool.group.a.abc')],
            ['nvmeof'],
            None,
            None,
            False
        ),
        (  # invalid, can't upgrade nvmeof while mgr on a is not upgraded
            [],
            [('mgr', 'a', 'a.x'), ('mon', 'a', 'a'), ('nvmeof', 'a', 'pool.group.a.abc')],
            ['nvmeof'],
            None,
            None,
            True
        ),
        (  # invalid, can't upgrade nvmeof while mon on a is not upgraded
            [('mgr', 'a', 'a.x')],
            [('mon', 'a', 'a'), ('nvmeof', 'a', 'pool.group.a.abc')],
            ['nvmeof'],
            None,
            None,
            True
        ),
    ]
)
@mock.patch("cephadm.module.HostCache.get_daemons")
@mock.patch("cephadm.serve.CephadmServe._get_container_image_info")
@mock.patch('cephadm.module.SpecStore.__getitem__')
def test_staggered_upgrade_validation(
        get_spec,
        get_image_info,
        get_daemons,
        upgraded: List[Tuple[str, str, str]],
        not_upgraded: List[Tuple[str, str, str]],
        daemon_types: Optional[str],
        hosts: Optional[str],
        services: Optional[str],
        should_block: bool,
        cephadm_module: CephadmOrchestrator,
):
    def to_dds(ts: List[Tuple[str, str, str]], upgraded: bool) -> List[DaemonDescription]:
        dds = []
        digest = 'new_image@repo_digest' if upgraded else 'old_image@repo_digest'
        for t in ts:
            dds.append(DaemonDescription(daemon_type=t[0],
                                         hostname=t[1],
                                         daemon_id=t[2],
                                         container_image_digests=[digest],
                                         deployed_by=[digest],))
        return dds
    get_daemons.return_value = to_dds(upgraded, True) + to_dds(not_upgraded, False)
    get_image_info.side_effect = async_side_effect(
        ('new_id', 'ceph version 99.99.99 (hash)', ['new_image@repo_digest']))

    class FakeSpecDesc():
        def __init__(self, spec):
            self.spec = spec

    def _get_spec(s):
        return FakeSpecDesc(ServiceSpec(s))

    get_spec.side_effect = _get_spec
    if should_block:
        with pytest.raises(OrchestratorError):
            cephadm_module.upgrade._validate_upgrade_filters(
                'new_image_name', daemon_types, hosts, services)
    else:
        cephadm_module.upgrade._validate_upgrade_filters(
            'new_image_name', daemon_types, hosts, services)


@mock.patch("cephadm.module.HostCache.get_daemons")
def test_filtered_scope_up_to_date(
    get_daemons: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
) -> None:
    target_digest = 'new_image@repo_digest'
    old_digest = 'old_image@repo_digest'

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        '0',
        target_digests=[target_digest],
        daemon_types=['mon'],
        hosts=['trial031'],
    )

    get_daemons.return_value = [
        DaemonDescription(
            daemon_type='mon',
            daemon_id='a',
            hostname='trial031',
            container_image_digests=[target_digest],
        ),
        DaemonDescription(
            daemon_type='mon',
            daemon_id='c',
            hostname='trial031',
            container_image_digests=[old_digest],
        ),
    ]

    assert not cephadm_module.upgrade._filtered_scope_up_to_date(
        [target_digest], 'target_image',
    )

    get_daemons.return_value[1].container_image_digests = [target_digest]
    assert cephadm_module.upgrade._filtered_scope_up_to_date(
        [target_digest], 'target_image',
    )


@mock.patch.object(CephadmUpgrade, '_mark_upgrade_complete')
@mock.patch.object(CephadmUpgrade, '_filtered_scope_up_to_date', return_value=False)
@mock.patch.object(CephadmUpgrade, '_handle_need_upgrade_self')
@mock.patch.object(CephadmUpgrade, '_to_upgrade', return_value=(True, []))
@mock.patch.object(
    CephadmUpgrade, '_detect_need_upgrade', return_value=(False, [], [], 0),
)
@mock.patch.object(CephadmUpgrade, '_set_container_images')
@mock.patch.object(CephadmUpgrade, '_complete_osd_upgrade')
@mock.patch.object(CephadmUpgrade, '_complete_mds_upgrade')
@mock.patch.object(CephadmUpgrade, '_update_upgrade_progress')
@mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={})
@mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle')
@mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command", return_value=(0, '{}', ''))
@mock.patch("cephadm.module.CephadmOrchestrator.set_container_image")
@mock.patch("cephadm.module.CephadmOrchestrator.get_active_mgr_digests")
@mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
    'min_mon_release': 19,
    'require_osd_release': 'tentacle',
    'have_local_config_map': True,
})
@mock.patch(
    "cephadm.module.CephadmOrchestrator.version",
    new_callable=mock.PropertyMock,
    return_value='ceph version 19.3.0-0 (hash)',
)
@mock.patch("cephadm.module.HostCache.get_daemons")
def test_do_upgrade_limit_exhausted_marks_complete_without_scope_check(
    get_daemons: mock.MagicMock,
    _version: mock.MagicMock,
    _get: mock.MagicMock,
    get_active_mgr_digests: mock.MagicMock,
    _set_container_image: mock.MagicMock,
    _check_mon_command: mock.MagicMock,
    _lookup_release_name: mock.MagicMock,
    _get_distinct_container_image_settings: mock.MagicMock,
    _update_upgrade_progress: mock.MagicMock,
    _complete_mds_upgrade: mock.MagicMock,
    _complete_osd_upgrade: mock.MagicMock,
    _set_container_images: mock.MagicMock,
    _detect_need_upgrade: mock.MagicMock,
    _to_upgrade: mock.MagicMock,
    _handle_need_upgrade_self: mock.MagicMock,
    filtered_scope: mock.MagicMock,
    mark_complete: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
) -> None:
    target_digest = 'new_image@repo_digest'
    old_digest = 'old_image@repo_digest'
    get_active_mgr_digests.return_value = [target_digest]
    get_daemons.return_value = [
        DaemonDescription(
            daemon_type='osd',
            daemon_id=str(i),
            hostname='host1',
            container_image_digests=[target_digest] if i < 2 else [old_digest],
        )
        for i in range(8)
    ]

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        '0',
        target_id='image_id',
        target_digests=[target_digest],
        target_version='19.3.0-0',
        daemon_types=['osd'],
        total_count=2,
        remaining_count=0,
    )

    cephadm_module.upgrade._do_upgrade()

    mark_complete.assert_called_once()
    filtered_scope.assert_not_called()


@mock.patch.object(CephadmUpgrade, '_advance_to_next_crush_bucket')
@mock.patch.object(CephadmUpgrade, '_is_current_crush_bucket_upgrade_done')
@mock.patch.object(CephadmUpgrade, '_mark_upgrade_complete')
@mock.patch.object(CephadmUpgrade, '_filtered_scope_up_to_date', return_value=False)
@mock.patch.object(CephadmUpgrade, '_handle_need_upgrade_self')
@mock.patch.object(CephadmUpgrade, '_to_upgrade', return_value=(True, []))
@mock.patch.object(
    CephadmUpgrade, '_detect_need_upgrade', return_value=(False, [], [], 0),
)
@mock.patch.object(CephadmUpgrade, '_set_container_images')
@mock.patch.object(CephadmUpgrade, '_complete_osd_upgrade')
@mock.patch.object(CephadmUpgrade, '_complete_mds_upgrade')
@mock.patch.object(CephadmUpgrade, '_update_upgrade_progress')
@mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={})
@mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle')
@mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command", return_value=(0, '{}', ''))
@mock.patch("cephadm.module.CephadmOrchestrator.set_container_image")
@mock.patch("cephadm.module.CephadmOrchestrator.get_active_mgr_digests")
@mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
    'min_mon_release': 19,
    'require_osd_release': 'tentacle',
    'have_local_config_map': True,
})
@mock.patch(
    "cephadm.module.CephadmOrchestrator.version",
    new_callable=mock.PropertyMock,
    return_value='ceph version 19.3.0-0 (hash)',
)
@mock.patch("cephadm.module.HostCache.get_daemons")
def test_do_upgrade_bucket_scoped_limit_exit_skips_bucket_checks(
    get_daemons: mock.MagicMock,
    _version: mock.MagicMock,
    _get: mock.MagicMock,
    get_active_mgr_digests: mock.MagicMock,
    _set_container_image: mock.MagicMock,
    _check_mon_command: mock.MagicMock,
    _lookup_release_name: mock.MagicMock,
    _get_distinct_container_image_settings: mock.MagicMock,
    _update_upgrade_progress: mock.MagicMock,
    _complete_mds_upgrade: mock.MagicMock,
    _complete_osd_upgrade: mock.MagicMock,
    _set_container_images: mock.MagicMock,
    _detect_need_upgrade: mock.MagicMock,
    _to_upgrade: mock.MagicMock,
    _handle_need_upgrade_self: mock.MagicMock,
    filtered_scope: mock.MagicMock,
    mark_complete: mock.MagicMock,
    is_bucket_done: mock.MagicMock,
    advance_bucket: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
) -> None:
    """
    Once --limit is exhausted on a CRUSH bucket-scoped upgrade, _do_upgrade
    must stop at the bucket-scoped limit-exit block instead of polling osd
    ok-to-upgrade for a bucket that can't finish this round, so the bucket
    completion/advance checks below it must never run.
    """
    target_digest = 'new_image@repo_digest'
    old_digest = 'old_image@repo_digest'
    get_active_mgr_digests.return_value = [target_digest]
    get_daemons.return_value = [
        DaemonDescription(
            daemon_type='osd',
            daemon_id=str(i),
            hostname='host1',
            container_image_digests=[target_digest] if i < 2 else [old_digest],
        )
        for i in range(8)
    ]

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        '0',
        target_id='image_id',
        target_digests=[target_digest],
        target_version='19.3.0-0',
        daemon_types=['osd'],
        total_count=2,
        remaining_count=0,
        crush_bucket_type='host',
        crush_bucket_name='ceph-node-0',
    )

    cephadm_module.upgrade._do_upgrade()

    mark_complete.assert_called_once_with([target_digest], target_digest)
    is_bucket_done.assert_not_called()
    advance_bucket.assert_not_called()
    filtered_scope.assert_not_called()


@mock.patch.object(CephadmUpgrade, '_advance_to_next_crush_bucket')
@mock.patch.object(CephadmUpgrade, '_is_current_crush_bucket_upgrade_done')
@mock.patch.object(CephadmUpgrade, '_mark_upgrade_complete')
@mock.patch.object(CephadmUpgrade, '_filtered_scope_up_to_date', return_value=False)
@mock.patch.object(CephadmUpgrade, '_handle_need_upgrade_self')
@mock.patch.object(CephadmUpgrade, '_to_upgrade', return_value=(True, []))
@mock.patch.object(
    CephadmUpgrade, '_detect_need_upgrade', return_value=(False, [], [], 0),
)
@mock.patch.object(CephadmUpgrade, '_set_container_images')
@mock.patch.object(CephadmUpgrade, '_complete_osd_upgrade')
@mock.patch.object(CephadmUpgrade, '_complete_mds_upgrade')
@mock.patch.object(CephadmUpgrade, '_update_upgrade_progress')
@mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={})
@mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle')
@mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command", return_value=(0, '{}', ''))
@mock.patch("cephadm.module.CephadmOrchestrator.set_container_image")
@mock.patch("cephadm.module.CephadmOrchestrator.get_active_mgr_digests")
@mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
    'min_mon_release': 19,
    'require_osd_release': 'tentacle',
    'have_local_config_map': True,
})
@mock.patch(
    "cephadm.module.CephadmOrchestrator.version",
    new_callable=mock.PropertyMock,
    return_value='ceph version 19.3.0-0 (hash)',
)
@mock.patch("cephadm.module.HostCache.get_daemons")
def test_do_upgrade_limit_hit_mid_auto_iterate_does_not_advance_bucket(
    get_daemons: mock.MagicMock,
    _version: mock.MagicMock,
    _get: mock.MagicMock,
    get_active_mgr_digests: mock.MagicMock,
    _set_container_image: mock.MagicMock,
    _check_mon_command: mock.MagicMock,
    _lookup_release_name: mock.MagicMock,
    _get_distinct_container_image_settings: mock.MagicMock,
    _update_upgrade_progress: mock.MagicMock,
    _complete_mds_upgrade: mock.MagicMock,
    _complete_osd_upgrade: mock.MagicMock,
    _set_container_images: mock.MagicMock,
    _detect_need_upgrade: mock.MagicMock,
    _to_upgrade: mock.MagicMock,
    _handle_need_upgrade_self: mock.MagicMock,
    filtered_scope: mock.MagicMock,
    mark_complete: mock.MagicMock,
    is_bucket_done: mock.MagicMock,
    advance_bucket: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
) -> None:
    """
    --limit 3 with an auto-iterate queue of ['rack1', 'rack2']: once the
    limit is hit partway through rack1, the upgrade must end (via
    _mark_upgrade_complete) with crush_bucket_name still 'rack1'. It must
    not advance to rack2 or keep polling ok-to-upgrade for rack1.
    """
    target_digest = 'new_image@repo_digest'
    old_digest = 'old_image@repo_digest'
    get_active_mgr_digests.return_value = [target_digest]
    get_daemons.return_value = [
        DaemonDescription(
            daemon_type='osd',
            daemon_id=str(i),
            hostname='host1',
            container_image_digests=[target_digest] if i < 3 else [old_digest],
        )
        for i in range(8)
    ]

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        '0',
        target_id='image_id',
        target_digests=[target_digest],
        target_version='19.3.0-0',
        daemon_types=['osd'],
        total_count=3,
        remaining_count=0,
        crush_bucket_type='rack',
        crush_bucket_name='rack1',
        crush_iterative_bucket_names=['rack1', 'rack2'],
    )

    cephadm_module.upgrade._do_upgrade()

    mark_complete.assert_called_once_with([target_digest], target_digest)
    is_bucket_done.assert_not_called()
    advance_bucket.assert_not_called()
    filtered_scope.assert_not_called()
    assert cephadm_module.upgrade.upgrade_state.crush_bucket_name == 'rack1'


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_check_host_cpu_isa_level(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            cephadm_module.cache.update_host_facts('test', {
                'arch': 'x86_64',
                'cpu_model': 'Intel(R) Xeon(R) CPU E5-2650 v2 @ 2.60GHz',
                'cpu_isa_level': 'x86-64-v2',
            })
            cephadm_module.cache.update_host_facts('test2', {
                'arch': 'x86_64',
                'cpu_model': 'Intel(R) Xeon(R) Gold 6130 CPU @ 2.10GHz',
                'cpu_isa_level': 'x86-64-v3',
            })

            # tentacle (20.x) has no ISA requirement
            assert cephadm_module.upgrade.check_host_cpu_isa_level('20.2.0') == []

            # umbrella (21.x) requires x86-64-v3; only 'test' is flagged
            errs = cephadm_module.upgrade.check_host_cpu_isa_level('21.2.0')
            assert len(errs) == 1
            assert 'test' in errs[0]
            assert 'x86-64-v2' in errs[0]
            assert 'x86-64-v3' in errs[0]

            # staggered upgrade restricted to a compatible host passes
            assert cephadm_module.upgrade.check_host_cpu_isa_level(
                '21.2.0', hosts=['test2']) == []

            # hosts with unknown ISA level (no facts / non-x86 / older
            # cephadm) are skipped
            cephadm_module.cache.update_host_facts('test', {'arch': 'aarch64'})
            assert cephadm_module.upgrade.check_host_cpu_isa_level('21.2.0') == []

            # disabling the check via config skips it entirely
            cephadm_module.cache.update_host_facts('test', {
                'arch': 'x86_64',
                'cpu_isa_level': 'x86-64-v1',
            })
            assert cephadm_module.upgrade.check_host_cpu_isa_level('21.2.0') != []
            cephadm_module.upgrade_cpu_isa_check = False
            try:
                assert cephadm_module.upgrade.check_host_cpu_isa_level('21.2.0') == []
            finally:
                cephadm_module.upgrade_cpu_isa_check = True


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_start_blocks_on_insufficient_cpu_isa_level(cephadm_module: CephadmOrchestrator):
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(cephadm_module, ServiceSpec('mgr', placement=PlacementSpec(count=2)), status_running=True):
                cephadm_module.cache.update_host_facts('test', {
                    'arch': 'x86_64',
                    'cpu_model': 'Intel(R) Xeon(R) CPU E5-2650 v2 @ 2.60GHz',
                    'cpu_isa_level': 'x86-64-v2',
                })
                with mock.patch.object(CephadmUpgrade, '_check_target_version', return_value=None):
                    with pytest.raises(OrchestratorError) as err:
                        cephadm_module.upgrade_start('', '21.2.0')
                    assert 'x86-64-v3' in str(err.value)
                    assert 'host test' in str(err.value)

                    # excluding the incompatible host allows the upgrade
                    with mock.patch("cephadm.serve.CephadmServe._get_container_image_info",
                                    side_effect=async_side_effect(
                                        ContainerInspectInfo('image_id', '21.2.0', 'digest'))):
                        assert wait(cephadm_module, cephadm_module.upgrade_start(
                            '', '21.2.0', host_placement='test2')
                        ).startswith('Initiating upgrade')


def _test_rgw_dd(
    daemon_id: str,
    hostname: str,
    ports: List[int],
    ip: Optional[str] = None,
) -> DaemonDescription:
    return DaemonDescription(
        daemon_type='rgw',
        daemon_id=daemon_id,
        hostname=hostname,
        ip=ip,
        ports=ports,
        container_image_id='old-image-id',
        container_image_name='old-image',
    )


@pytest.mark.parametrize(
    'daemons, expected',
    [
        # Same host + same wildcard listener: serialize.
        (
            [
                _test_rgw_dd('a', 'host1', [8500]),
                _test_rgw_dd('b', 'host1', [8500]),
            ],
            ['rgw.a'],
        ),

        # Same port on different hosts: independent.
        (
            [
                _test_rgw_dd('a', 'host1', [8500]),
                _test_rgw_dd('b', 'host2', [8500]),
            ],
            ['rgw.a', 'rgw.b'],
        ),

        # Same host, different ports: independent.
        (
            [
                _test_rgw_dd('a', 'host1', [8500]),
                _test_rgw_dd('b', 'host1', [8600]),
            ],
            ['rgw.a', 'rgw.b'],
        ),

        # Same host/port, different explicit IPs: independent.
        (
            [
                _test_rgw_dd('a', 'host1', [8500], '10.0.0.1'),
                _test_rgw_dd('b', 'host1', [8500], '10.0.0.2'),
            ],
            ['rgw.a', 'rgw.b'],
        ),

        # Wildcard overlaps an explicit bind.
        (
            [
                _test_rgw_dd('a', 'host1', [8500]),
                _test_rgw_dd('b', 'host1', [8500], '10.0.0.2'),
            ],
            ['rgw.a'],
        ),

        # Same explicit IP + same port: serialize.
        (
            [
                _test_rgw_dd('a', 'host1', [8500], '10.0.0.1'),
                _test_rgw_dd('b', 'host1', [8500], '10.0.0.1'),
            ],
            ['rgw.a'],
        ),

        # Partial overlap is enough to conflict.
        (
            [
                _test_rgw_dd('a', 'host1', [8500, 8501]),
                _test_rgw_dd('b', 'host1', [8501, 8600]),
            ],
            ['rgw.a'],
        ),
    ],
)
def test_to_upgrade_rgw_listener_batching(
    cephadm_module: CephadmOrchestrator,
    daemons: List[DaemonDescription],
    expected: List[str],
):
    need_upgrade = [(d, False) for d in daemons]

    proceed, to_upgrade = cephadm_module.upgrade._to_upgrade(
        need_upgrade,
        'target-image',
    )

    assert proceed is True
    assert [d.name() for d, _ in to_upgrade] == expected


@pytest.mark.parametrize(
    "mon_map,expected_names,expected_aes256k_only",
    [
        # the shape mgr actually gets back from MonMap::dump()
        pytest.param({'auth_allowed_ciphers': [{'name': 'aes256k', 'value': 2}]},
                     ['aes256k'], True, id='dump-aes256k-only'),
        pytest.param({'auth_allowed_ciphers': [{'name': 'aes', 'value': 1},
                                               {'name': 'aes256k', 'value': 2}]},
                     ['aes', 'aes256k'], False, id='dump-aes-and-aes256k'),
        # cephx disabled
        pytest.param({'auth_allowed_ciphers': [{'name': 'none', 'value': 0}]},
                     ['none'], False, id='cephx-none'),
        # unreadable input must not raise, or the upgrade dies here. MonMap::dump()
        # always emits the field, so these only mean 'could not read the setting'
        # and must never come out as aes256k-only
        pytest.param(None, [], False, id='mon-map-not-a-dict'),
        pytest.param({'fsid': 'foobar'}, [], False, id='field-absent'),
        pytest.param({'auth_allowed_ciphers': []}, [], False, id='field-empty'),
        pytest.param({'auth_allowed_ciphers': 'aes256k'}, [], False,
                     id='ciphers-not-a-list'),
        pytest.param({'auth_allowed_ciphers': [{'value': 2}, {'name': ''},
                                               {'name': 'aes256k', 'value': 2}]},
                     ['aes256k'], True, id='skips-nameless-entries'),
    ],
)
def test_auth_allowed_cipher_names_from_mon_map(mon_map, expected_names, expected_aes256k_only):
    names = auth_allowed_cipher_names_from_mon_map(mon_map)
    assert names == expected_names
    assert allowed_ciphers_are_aes256k_only(names) is expected_aes256k_only


@pytest.mark.parametrize(
    "mon_map,expected",
    [
        # the shape mgr actually gets back from MonMap::dump()
        pytest.param({'auth_service_cipher': {'name': 'aes256k', 'value': 2}},
                     'aes256k', id='dump-aes256k'),
        pytest.param({'auth_service_cipher': {'name': 'aes', 'value': 1}},
                     'aes', id='dump-aes'),
        # unreadable input reads as 'cannot tell', never as the service cipher
        pytest.param(None, None, id='mon-map-not-a-dict'),
        pytest.param({'fsid': 'foobar'}, None, id='field-absent'),
        pytest.param({'auth_service_cipher': 'aes256k'}, None, id='cipher-not-an-object'),
        pytest.param({'auth_service_cipher': {'value': 2}}, None, id='nameless-entry'),
    ],
)
def test_auth_service_cipher_name_from_mon_map(mon_map, expected):
    assert auth_service_cipher_name_from_mon_map(mon_map) == expected


def _set_mon_map_allowed_ciphers(
    cephadm_module: CephadmOrchestrator, cipher_names: Optional[List[str]]
) -> None:
    """Put an auth_allowed_ciphers entry shaped like MonMap::dump() into mon_map."""
    mon_map = dict(cephadm_module.get('mon_map'))
    if cipher_names is not None:
        mon_map['auth_allowed_ciphers'] = [{'name': c, 'value': 0} for c in cipher_names]
    cephadm_module.mock_store_set('_ceph_get', 'mon_map', mon_map)


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
def test_maybe_set_cephx_allowed_ciphers_skips_aes256k_only(
    check_mon_command, cephadm_module: CephadmOrchestrator
):
    # a cluster already narrowed down to aes256k (by an operator following the
    # AUTH_INSECURE_KEYS_ALLOWED docs, or freshly bootstrapped) must not have
    # the weaker aes cipher re-enabled by the upgrade
    _set_mon_map_allowed_ciphers(cephadm_module, ['aes256k'])
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 0)

    cephadm_module.upgrade._maybe_set_cephx_allowed_ciphers()

    check_mon_command.assert_not_called()
    # the step is still marked done and persisted, so later upgrade passes
    # don't keep re-evaluating it
    assert cephadm_module.upgrade.upgrade_state.has_set_cephx_allowed_ciphers
    saved = json.loads(cephadm_module.get_store('upgrade_state'))
    assert saved['has_set_cephx_allowed_ciphers'] is True


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@pytest.mark.parametrize(
    "current_ciphers",
    [
        pytest.param(['aes'], id='aes-only'),
        # what a monmap predating the cipher settings decodes to
        pytest.param(['aes', 'aes256k'], id='aes-and-aes256k'),
        pytest.param(['none'], id='cephx-none'),
        # setting unreadable: fall back to the pre-existing behaviour
        pytest.param(None, id='field-absent'),
    ],
)
def test_maybe_set_cephx_allowed_ciphers_sets_when_not_aes256k_only(
    check_mon_command, current_ciphers, cephadm_module: CephadmOrchestrator
):
    # every other starting state keeps the pre-existing behaviour, so clusters
    # coming from a release with aes keys can still rotate them
    check_mon_command.return_value = (0, '', '')
    _set_mon_map_allowed_ciphers(cephadm_module, current_ciphers)
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 0)

    cephadm_module.upgrade._maybe_set_cephx_allowed_ciphers()

    check_mon_command.assert_called_once_with({
        'prefix': 'mon set',
        'name': 'auth_allowed_ciphers',
        'value': 'aes,aes256k',
    })
    assert cephadm_module.upgrade.upgrade_state.has_set_cephx_allowed_ciphers


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.upgrade.CephadmUpgrade._maybe_set_cephx_allowed_ciphers")
@mock.patch("cephadm.upgrade.CephadmUpgrade._detect_need_upgrade")
@mock.patch("cephadm.module.CephadmOrchestrator._daemon_action")
@mock.patch("cephadm.module.CephadmOrchestrator._daemon_action_set_image")
@mock.patch("cephadm.module.CephadmOrchestrator.key_rotate")
@mock.patch("cephadm.module.HostCache.get_daemons_by_service")
def test_rotate_mgr_mon_auth_keys_goes_through_cipher_check(
    get_daemons_by_service,
    key_rotate,
    _daemon_action_set_image,
    _daemon_action,
    _detect_need_upgrade,
    _maybe_set_cephx_allowed_ciphers,
    cephadm_module: CephadmOrchestrator,
):
    # the key rotation path must reach the guarded helper rather than issuing
    # the 'mon set auth_allowed_ciphers' command itself
    mon = DaemonDescription(daemon_type='mon', daemon_id='a', hostname='test')
    get_daemons_by_service.side_effect = \
        lambda service_name: [mon] if service_name == 'mon' else []
    _detect_need_upgrade.return_value = ([], [], 0, 0)  # no mons still need upgrading
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 0)

    cephadm_module.upgrade._rotate_mgr_mon_auth_keys('target_image', ['digest1'])

    _maybe_set_cephx_allowed_ciphers.assert_called_once_with()


def _set_cephx_health_state(
    cephadm_module: CephadmOrchestrator,
    allowed_ciphers: Optional[List[str]] = None,
    service_cipher: Optional[str] = None,
    raised_checks: Optional[List[str]] = None,
) -> None:
    """Set up mon_map ciphers and raised health checks the way the mons report them."""
    _set_mon_map_allowed_ciphers(cephadm_module, allowed_ciphers)
    if service_cipher is not None:
        mon_map = dict(cephadm_module.get('mon_map'))
        mon_map['auth_service_cipher'] = {'name': service_cipher, 'value': 0}
        cephadm_module.mock_store_set('_ceph_get', 'mon_map', mon_map)
    cephadm_module.mock_store_set('_ceph_get', 'health', {
        'json': json.dumps({'checks': {c: {'detail': []} for c in (raised_checks or [])}})
    })


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
def test_mute_upgrade_health_warnings_skipped_when_cephx_secure(
    check_mon_command, cephadm_module: CephadmOrchestrator
):
    # the reported cluster: all keys already aes256k, ciphers already narrowed.
    # Muting here only produces a misleading '(muted: AUTH_INSECURE_*)' line.
    _set_cephx_health_state(cephadm_module, allowed_ciphers=['aes256k'],
                            service_cipher='aes256k', raised_checks=[])

    assert cephadm_module.upgrade._mute_upgrade_related_health_warnings() is False
    check_mon_command.assert_not_called()


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch("cephadm.CephadmOrchestrator.check_mon_command")
@pytest.mark.parametrize(
    "allowed_ciphers,service_cipher,raised_checks",
    [
        # insecure cipher still allowed
        pytest.param(['aes', 'aes256k'], 'aes256k', [], id='insecure-cipher-allowed'),
        # mons still issue insecure service tickets
        pytest.param(['aes256k'], 'aes', [], id='insecure-service-cipher'),
        # ciphers fine, but an entity still holds a key the upgrade will rotate
        pytest.param(['aes256k'], 'aes256k', ['AUTH_INSECURE_SERVICE_KEY_TYPE'],
                     id='insecure-key-still-present'),
        # mons not upgraded yet: their monmap predates the cipher settings and
        # so decodes to these defaults. Must still mute, since the checks only
        # start existing once the mons are upgraded
        pytest.param(['aes', 'aes256k'], 'aes', [], id='mons-not-yet-upgraded'),
        # setting unreadable: must mute rather than assume a secure cluster
        pytest.param(None, None, [], id='ciphers-unreadable'),
    ],
)
def test_mute_upgrade_health_warnings_applied_when_cephx_insecure(
    check_mon_command, allowed_ciphers, service_cipher, raised_checks,
    cephadm_module: CephadmOrchestrator
):
    check_mon_command.return_value = (0, json.dumps({'mutes': []}), '')
    _set_cephx_health_state(cephadm_module, allowed_ciphers=allowed_ciphers,
                            service_cipher=service_cipher, raised_checks=raised_checks)

    assert cephadm_module.upgrade._mute_upgrade_related_health_warnings() is True
    # one read of the currently set mutes, plus one mute per warning
    assert check_mon_command.call_count == len(MID_UPGRADE_MUTED_WARNINGS) + 1
    check_mon_command.assert_has_calls(
        [mock.call({'prefix': 'health mute', 'code': w, 'sticky': True})
         for w in MID_UPGRADE_MUTED_WARNINGS],
        any_order=True,
    )


@mock.patch.object(CephadmUpgrade, '_mark_upgrade_complete')
@mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={})
@mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle')
@mock.patch("cephadm.module.CephadmOrchestrator.get_active_mgr_digests", return_value=[])
@mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
    'min_mon_release': 19,
    'require_osd_release': 'tentacle',
    'have_local_config_map': True,
})
@mock.patch(
    "cephadm.module.CephadmOrchestrator.version",
    new_callable=mock.PropertyMock,
    return_value='ceph version 19.3.0-0 (hash)',
)
@mock.patch.object(CephadmUpgrade, '_mute_upgrade_related_health_warnings', return_value=False)
def test_do_upgrade_persists_skipped_health_warning_mutes(
    _mute_upgrade_related_health_warnings: mock.MagicMock,
    _version: mock.MagicMock,
    _get: mock.MagicMock,
    _get_active_mgr_digests: mock.MagicMock,
    _lookup_release_name: mock.MagicMock,
    _get_distinct_container_image_settings: mock.MagicMock,
    _mark_upgrade_complete: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
) -> None:
    # the skip re-reads the mon_map and the health report, so it must be
    # decided (and logged) once, not on every pass through _do_upgrade
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        '0',
        target_id='image_id',
        target_digests=['new_image@repo_digest'],
        target_version='19.3.0-0',
        remaining_count=0,
    )

    cephadm_module.upgrade._do_upgrade()

    assert cephadm_module.upgrade.upgrade_state.health_warnings_mute_skipped is True
    assert not cephadm_module.upgrade.upgrade_state.health_warnings_muted
    saved = json.loads(cephadm_module.get_store('upgrade_state'))
    assert saved['health_warnings_mute_skipped'] is True
    assert saved['health_warnings_muted'] is False

    cephadm_module.upgrade._do_upgrade()

    _mute_upgrade_related_health_warnings.assert_called_once_with()


@mock.patch(
    "cephadm.serve.CephadmServe._run_cephadm",
    _run_cephadm('{}'),
)
def test_upgrade_nvmeof_disables_redeploys_and_reenables(
    cephadm_module: CephadmOrchestrator,
):
    from mgr_module import HandleCommandResult

    daemon = DaemonDescription(
        daemon_type='nvmeof',
        daemon_id='testpool.testgroup.host1.abc',
        hostname='host1',
        status=DaemonDescriptionStatus.running,
    )

    spec = NvmeofServiceSpec(
        service_id='testpool.testgroup',
        pool='testpool',
        group='testgroup',
    )

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        0,
    )

    nvmeof_service = mock.MagicMock()
    nvmeof_service.check_and_disable_gateway.return_value = (
        HandleCommandResult(0, '', ''),
        True,
    )
    nvmeof_service.enable_gateway.return_value = (
        HandleCommandResult(0, '', '')
    )

    with with_host(cephadm_module, 'host1'):
        with mock.patch.dict(
            cephadm_module.spec_store.all_specs,
            {
                spec.service_name(): spec,
            },
        ), mock.patch(
            'cephadm.upgrade.service_registry.get_service',
            return_value=nvmeof_service,
        ), mock.patch.object(
            cephadm_module.upgrade,
            '_rotate_mgr_mon_auth_keys',
        ), mock.patch.object(
            cephadm_module,
            '_daemon_action',
        ) as mock_daemon_action, mock.patch(
            "cephadm.serve.CephadmServe._run_cephadm",
            _run_cephadm(json.dumps({
                'repo_digests': [
                    'target_image@sha256:test',
                ],
            })),
        ):
            cephadm_module.upgrade._upgrade_daemons(
                [(daemon, False)],
                'target_image',
                ['target_image@sha256:test'],
            )

    nvmeof_service.check_and_disable_gateway.assert_called_once_with(
        daemon
    )

    mock_daemon_action.assert_called_once()

    daemon_spec = mock_daemon_action.call_args.args[0]

    assert daemon_spec.name() == daemon.name()
    assert mock_daemon_action.call_args.args[1] == 'redeploy'
    assert (
        mock_daemon_action.call_args.kwargs['image']
        == 'target_image'
    )

    nvmeof_service.enable_gateway.assert_called_once_with(
        daemon
    )

    assert (
        daemon.name()
        not in cephadm_module.upgrade._nvmeof_disabled_daemons
    )


@mock.patch(
    "cephadm.serve.CephadmServe._run_cephadm",
    _run_cephadm('{}'),
)
def test_upgrade_nvmeof_not_safe_does_not_redeploy(
    cephadm_module: CephadmOrchestrator,
):
    from mgr_module import HandleCommandResult

    daemon = DaemonDescription(
        daemon_type='nvmeof',
        daemon_id='testpool.testgroup.host1.abc',
        hostname='host1',
        status=DaemonDescriptionStatus.running,
    )

    spec = NvmeofServiceSpec(
        service_id='testpool.testgroup',
        pool='testpool',
        group='testgroup',
    )

    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        0,
    )

    nvmeof_service = mock.MagicMock()
    nvmeof_service.check_and_disable_gateway.return_value = (
        HandleCommandResult(
            -errno.EBUSY,
            '',
            'not safe to stop nvmeof gateway',
        ),
        False,
    )

    with with_host(cephadm_module, 'host1'):
        with mock.patch.dict(
            cephadm_module.spec_store.all_specs,
            {
                spec.service_name(): spec,
            },
        ), mock.patch(
            'cephadm.upgrade.service_registry.get_service',
            return_value=nvmeof_service,
        ), mock.patch.object(
            cephadm_module.upgrade,
            '_rotate_mgr_mon_auth_keys',
        ), mock.patch.object(
            cephadm_module,
            '_daemon_action',
        ) as mock_daemon_action, mock.patch(
            "cephadm.serve.CephadmServe._run_cephadm",
            _run_cephadm(json.dumps({
                'repo_digests': [
                    'target_image@sha256:test',
                ],
            })),
        ):
            cephadm_module.upgrade._upgrade_daemons(
                [(daemon, False)],
                'target_image',
                ['target_image@sha256:test'],
            )

    nvmeof_service.check_and_disable_gateway.assert_called_once_with(
        daemon
    )
    mock_daemon_action.assert_not_called()
    nvmeof_service.enable_gateway.assert_not_called()

    assert (
        daemon.name()
        not in cephadm_module.upgrade._nvmeof_disabled_daemons
    )


def test_upgrade_state_pre_pull_hosts_roundtrip():
    u = UpgradeState('target', 'pid', target_image_pre_pull_hosts=['h1', 'h2'])
    restored = UpgradeState.from_json(u.to_json())
    assert restored
    assert restored.target_image_pre_pull_hosts == ['h1', 'h2']


def test_inspect_info_matches_target_image_id():
    upgrade = CephadmUpgrade.__new__(CephadmUpgrade)
    upgrade.upgrade_state = UpgradeState(
        '192.168.100.254:5000/ceph/ceph:main2.0',
        'pid',
        target_id='acf49863d4a5ce75d68464d3924f3d3f8a7af21544e7bd9430805f04d70eed8c',
        target_digests=['192.168.100.254:5000/ceph/ceph@sha256:abc'],
    )
    prepull = UpgradeImagePrePull.__new__(UpgradeImagePrePull)
    prepull.upgrade = upgrade
    assert prepull._inspect_info_matches_target_image(
        {'image_id': 'acf49863d4a5ce75d68464d3924f3d3f8a7af21544e7bd9430805f04d70eed8c',
         'repo_digests': []},
        ['192.168.100.254:5000/ceph/ceph@sha256:abc'],
    )


def _prepull_state(cephadm_module: CephadmOrchestrator, hosts_done: Optional[List[str]] = None,
                   progress_id: str = 'pid'):
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'quay.io/ceph/ceph:vtest',
        progress_id,
        target_id='sha256:targetdigest',
        target_digests=['quay.io/ceph/ceph@sha256:targetdigest'],
        target_version='19.2.0',
        target_image_pre_pull_hosts=hosts_done or [],
    )
    cephadm_module.use_repo_digest = True
    cephadm_module.upgrade_prepull_max_parallel = 8
    cephadm_module.upgrade_prepull_timeout = 7200
    cephadm_module.default_cephadm_command_timeout = 900


_PULL_OK = json.dumps({
    'image_id': 'sha256:targetdigest',
    'repo_digests': ['quay.io/ceph/ceph@sha256:targetdigest'],
    'ceph_version': 'ceph version 19.2.0 (abc) squid (stable)',
})


def _fake_pull(out=_PULL_OK, code=0, err='', record=None):
    async def fake_run(self, host, entity, command, args, image=None,
                       no_fsid=None, error_ok=None, timeout=None, **kwargs):
        if record is not None:
            record.append({
                'host': host,
                'command': command,
                'image': image,
                'timeout': timeout,
            })
        return ([out], [err], code)
    return fake_run


@mock.patch.object(CephadmUpgrade, '_update_upgrade_progress')
@mock.patch.object(UpgradeImagePrePull, 'get_upgrade_scope_hosts', return_value=['host1'])
@mock.patch.object(UpgradeImagePrePull, 'pre_pull_next_batch',
                   return_value=PrePullBatchResult.COMPLETE)
def test_do_upgrade_calls_pre_pull_before_daemons(
    batch_mock: mock.MagicMock,
    _get_upgrade_scope_hosts: mock.MagicMock,
    _update_upgrade_progress: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_image = True
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        'pid',
        target_id='image_id',
        target_digests=['target_image@digest'],
        target_version='19.3.0-0',
        target_image_pre_pull_hosts=[],
    )
    upgrade_daemon = _upgrade_test_daemon()
    with mock.patch.object(CephadmUpgrade, '_detect_need_upgrade', return_value=(False, [], [], 0)), \
            mock.patch.object(CephadmUpgrade, '_to_upgrade', return_value=(True, [])), \
            mock.patch.object(CephadmUpgrade, '_get_filtered_daemons', return_value=[upgrade_daemon]), \
            mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={}), \
            mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle'), \
            mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command", return_value=(0, '{}', '')), \
            mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
                'min_mon_release': 19,
                'require_osd_release': 'tentacle',
                'have_local_config_map': True,
            }), \
            mock.patch(
                "cephadm.module.CephadmOrchestrator.version",
                new_callable=mock.PropertyMock,
                return_value='ceph version 19.3.0-0 (hash)'), \
            mock.patch("cephadm.module.HostCache.get_daemons", return_value=[upgrade_daemon]):
        cephadm_module.upgrade._do_upgrade()
    batch_mock.assert_called_once()
    assert batch_mock.call_args[0][0] == 'target_image@digest'


@mock.patch.object(CephadmUpgrade, '_update_upgrade_progress')
@mock.patch.object(UpgradeImagePrePull, 'pre_pull_next_batch')
def test_do_upgrade_skips_pre_pull_when_hosts_done(
    batch_mock: mock.MagicMock,
    _update_upgrade_progress: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_image = True
    upgrade_daemon = _upgrade_test_daemon()
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        'pid',
        target_id='image_id',
        target_digests=['target_image@digest'],
        target_version='19.3.0-0',
        target_image_pre_pull_hosts=[upgrade_daemon.hostname],
    )
    with mock.patch.object(CephadmUpgrade, '_detect_need_upgrade', return_value=(False, [], [], 0)), \
            mock.patch.object(CephadmUpgrade, '_to_upgrade', return_value=(True, [])), \
            mock.patch.object(CephadmUpgrade, '_get_filtered_daemons', return_value=[upgrade_daemon]), \
            mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={}), \
            mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle'), \
            mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command", return_value=(0, '{}', '')), \
            mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
                'min_mon_release': 19,
                'require_osd_release': 'tentacle',
                'have_local_config_map': True,
            }), \
            mock.patch(
                "cephadm.module.CephadmOrchestrator.version",
                new_callable=mock.PropertyMock,
                return_value='ceph version 19.3.0-0 (hash)'), \
            mock.patch("cephadm.module.HostCache.get_daemons", return_value=[upgrade_daemon]):
        cephadm_module.upgrade._do_upgrade()
    batch_mock.assert_not_called()


@mock.patch.object(CephadmUpgrade, '_update_upgrade_progress')
@mock.patch.object(UpgradeImagePrePull, 'pre_pull_next_batch')
def test_do_upgrade_skips_pre_pull_when_disabled(
    batch_mock: mock.MagicMock,
    _update_upgrade_progress: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_image = False
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        'pid',
        target_id='image_id',
        target_digests=['target_image@digest'],
        target_version='19.3.0-0',
    )
    upgrade_daemon = _upgrade_test_daemon()
    with mock.patch.object(CephadmUpgrade, '_detect_need_upgrade', return_value=(False, [], [], 0)), \
            mock.patch.object(CephadmUpgrade, '_to_upgrade', return_value=(True, [])), \
            mock.patch.object(CephadmUpgrade, 'get_distinct_container_image_settings', return_value={}), \
            mock.patch("cephadm.module.CephadmOrchestrator.lookup_release_name", return_value='tentacle'), \
            mock.patch("cephadm.module.CephadmOrchestrator.check_mon_command", return_value=(0, '{}', '')), \
            mock.patch("cephadm.module.CephadmOrchestrator.get", return_value={
                'min_mon_release': 19,
                'require_osd_release': 'tentacle',
                'have_local_config_map': True,
            }), \
            mock.patch(
                "cephadm.module.CephadmOrchestrator.version",
                new_callable=mock.PropertyMock,
                return_value='ceph version 19.3.0-0 (hash)'), \
            mock.patch("cephadm.module.HostCache.get_daemons", return_value=[upgrade_daemon]):
        cephadm_module.upgrade._do_upgrade()
    assert batch_mock.call_count == 0


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_pre_pull_passes_timeout_to_run_cephadm(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)
    recorded: List[dict] = []
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=_fake_pull(record=recorded)):
        result = _poll_pre_pull(
            cephadm_module.upgrade.image_prepull,
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1', 'h2'],
        )
    assert result is PrePullBatchResult.COMPLETE
    assert recorded
    assert all(c['command'] == 'pull' for c in recorded)
    assert all(c['timeout'] == 7200 for c in recorded)
    assert all(c['image'] == 'quay.io/ceph/ceph@sha256:targetdigest' for c in recorded)
    assert sorted(cephadm_module.upgrade.upgrade_state.target_image_pre_pull_hosts) == ['h1', 'h2']


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_get_upgrade_scope_hosts_skips_offline_and_maintenance(
    cephadm_module: CephadmOrchestrator,
):
    daemons = [
        DaemonDescription(daemon_type='osd', daemon_id='0', hostname='host1'),
        DaemonDescription(daemon_type='osd', daemon_id='1', hostname='host2'),
        DaemonDescription(daemon_type='osd', daemon_id='2', hostname='host3'),
        DaemonDescription(daemon_type='mon', daemon_id='a', hostname='host4'),
    ]
    with with_host(cephadm_module, 'host1'):
        with with_host(cephadm_module, 'host2'):
            with with_host(cephadm_module, 'host3'):
                with with_host(cephadm_module, 'host4'):
                    cephadm_module.inventory._inventory['host2']['status'] = 'maintenance'
                    cephadm_module.offline_hosts = {'host3'}
                    assert cephadm_module.upgrade.image_prepull.get_upgrade_scope_hosts(
                        daemons) == ['host1', 'host4']
                    # with nothing offline or in maintenance every host
                    # with daemons is in scope
                    cephadm_module.inventory._inventory['host2']['status'] = ''
                    cephadm_module.offline_hosts = set()
                    assert cephadm_module.upgrade.image_prepull.get_upgrade_scope_hosts(
                        daemons) == ['host1', 'host2', 'host3', 'host4']


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
@mock.patch('cephadm.serve.CephadmServe._registry_login', new_callable=mock.AsyncMock)
def test_registry_login_if_needed_uses_stored_credentials(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    creds = json.dumps({'url': 'registry.example.com', 'username': 'u', 'password': 'p'})
    with with_host(cephadm_module, 'test'):
        prepull = cephadm_module.upgrade.image_prepull
        # host known to need a registry login + stored credentials: the
        # login must run with the stored credentials, without requiring
        # the legacy mgr/cephadm/registry_url option
        cephadm_module.cache.registry_login_queue.add('test')
        cephadm_module.set_store('registry_credentials', creds)
        cephadm_module.wait_async(prepull._registry_login_if_needed('test'))
        assert _registry_login.await_count == 1
        assert _registry_login.await_args[0][1] == json.loads(creds)

        # without stored credentials there is nothing to log in with
        cephadm_module.set_store('registry_credentials', None)
        cephadm_module.cache.registry_login_queue.add('test')
        cephadm_module.wait_async(prepull._registry_login_if_needed('test'))
        assert _registry_login.await_count == 1

        # host does not need a login: never called
        cephadm_module.set_store('registry_credentials', creds)
        cephadm_module.wait_async(prepull._registry_login_if_needed('test'))
        assert _registry_login.await_count == 1


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_pre_pull_batch_does_not_block_serve(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)
    # block the pull until the test lets it finish, so the "batch is in
    # flight" assertions below are deterministic
    pull_started = threading.Event()
    release_pull = threading.Event()

    async def blocked_run(self, host, entity, command, args, image=None,
                          no_fsid=None, error_ok=None, timeout=None, **kwargs):
        pull_started.set()
        while not release_pull.is_set():
            await asyncio.sleep(0.01)
        return ([_PULL_OK], [], 0)

    prepull = cephadm_module.upgrade.image_prepull
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=blocked_run):
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
        assert result is PrePullBatchResult.IN_PROGRESS
        assert pull_started.wait(timeout=5)
        # the serve iteration returned while the pull is still running
        # on the event loop
        assert prepull._batch_future is not None
        assert not prepull._batch_future.done()

        # let the pull finish and poll like the serve loop does
        release_pull.set()
        result = _poll_pre_pull(
            prepull,
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
    assert result is PrePullBatchResult.COMPLETE
    assert cephadm_module.upgrade.upgrade_state.target_image_pre_pull_hosts == ['h1']


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
@mock.patch.object(UpgradeImagePrePull, 'wait_timeout_sec', return_value=0.2)
def test_pre_pull_timeout_is_failed_pull(
    _wait_timeout: mock.MagicMock,
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)

    async def slow_run(self, host, entity, command, args, image=None,
                       no_fsid=None, error_ok=None, timeout=None, **kwargs):
        await asyncio.sleep(30)
        return ([_PULL_OK], [], 0)

    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=slow_run):
        result = _poll_pre_pull(
            cephadm_module.upgrade.image_prepull,
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
    assert result is PrePullBatchResult.FAILED
    assert 'UPGRADE_FAILED_PULL' in cephadm_module.health_checks
    assert 'UPGRADE_EXCEPTION' not in cephadm_module.health_checks
    detail = ' '.join(cephadm_module.health_checks['UPGRADE_FAILED_PULL']['detail'])
    assert 'h1' in detail
    assert 'timed out' in detail


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_pre_pull_detects_digest_mismatch(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)
    bad = json.dumps({
        'image_id': 'sha256:other',
        'repo_digests': ['quay.io/ceph/ceph@sha256:other'],
    })
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=_fake_pull(out=bad)):
        result = _poll_pre_pull(
            cephadm_module.upgrade.image_prepull,
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
    assert result is PrePullBatchResult.FAILED
    assert 'UPGRADE_FAILED_PULL' in cephadm_module.health_checks
    detail = ' '.join(cephadm_module.health_checks['UPGRADE_FAILED_PULL']['detail'])
    assert 'h1' in detail
    assert 'mismatched digests' in detail


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_pre_pull_pause_is_not_a_failure(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)

    async def fake_run(self, host, entity, command, args, image=None,
                       no_fsid=None, error_ok=None, timeout=None, **kwargs):
        # simulate `ceph orch upgrade pause` while the batch is in flight
        cephadm_module.upgrade.upgrade_state.paused = True
        return ([_PULL_OK], [], 0)

    prepull = cephadm_module.upgrade.image_prepull
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=fake_run):
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1', 'h2'],
        )
        assert result is PrePullBatchResult.IN_PROGRESS
        prepull._batch_future.result(timeout=5)
        # results of a batch that completed while paused are discarded
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1', 'h2'],
        )
    assert result is PrePullBatchResult.IN_PROGRESS
    assert 'UPGRADE_FAILED_PULL' not in cephadm_module.health_checks
    assert cephadm_module.upgrade.upgrade_state.paused is True
    assert cephadm_module.upgrade.upgrade_state.error in (None, '')
    assert cephadm_module.upgrade.upgrade_state.target_image_pre_pull_hosts == []


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_pre_pull_one_batch_per_serve_iteration(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)
    cephadm_module.upgrade_prepull_max_parallel = 2
    recorded: List[dict] = []
    prepull = cephadm_module.upgrade.image_prepull
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=_fake_pull(record=recorded)):
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1', 'h2', 'h3'],
        )
        assert result is PrePullBatchResult.IN_PROGRESS
        prepull._batch_future.result(timeout=5)
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1', 'h2', 'h3'],
        )
        assert result is PrePullBatchResult.IN_PROGRESS
        assert sorted(c['host'] for c in recorded) == ['h1', 'h2']
        assert sorted(cephadm_module.upgrade.upgrade_state.target_image_pre_pull_hosts) == ['h1', 'h2']

        recorded.clear()
        result = _poll_pre_pull(
            prepull,
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1', 'h2', 'h3'],
        )
        assert result is PrePullBatchResult.COMPLETE
        assert [c['host'] for c in recorded] == ['h3']


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_pre_pull_stop_during_batch_is_not_a_failure(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)

    async def fake_run(self, host, entity, command, args, image=None,
                       no_fsid=None, error_ok=None, timeout=None, **kwargs):
        # simulate `ceph orch upgrade stop` while the batch is in flight
        cephadm_module.upgrade.upgrade_state = None
        return ([_PULL_OK], [], 0)

    prepull = cephadm_module.upgrade.image_prepull
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=fake_run):
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
        assert result is PrePullBatchResult.IN_PROGRESS
        prepull._batch_future.result(timeout=5)
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
    assert result is PrePullBatchResult.IN_PROGRESS
    assert 'UPGRADE_FAILED_PULL' not in cephadm_module.health_checks


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_pre_pull_stale_batch_does_not_touch_new_upgrade(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)
    new_state = UpgradeState(
        'quay.io/ceph/ceph:vnext',
        'new-pid',
        target_id='sha256:otherdigest',
        target_digests=['quay.io/ceph/ceph@sha256:otherdigest'],
        target_version='19.2.1',
        target_image_pre_pull_hosts=[],
    )

    async def fake_run(self, host, entity, command, args, image=None,
                       no_fsid=None, error_ok=None, timeout=None, **kwargs):
        # simulate the upgrade being replaced while the batch is in flight
        cephadm_module.upgrade.upgrade_state = new_state
        return ([_PULL_OK], [], 0)

    prepull = cephadm_module.upgrade.image_prepull
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=fake_run):
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
        assert result is PrePullBatchResult.IN_PROGRESS
        prepull._batch_future.result(timeout=5)
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
    assert result is PrePullBatchResult.IN_PROGRESS
    assert 'UPGRADE_FAILED_PULL' not in cephadm_module.health_checks
    assert cephadm_module.upgrade.upgrade_state is new_state
    assert cephadm_module.upgrade.upgrade_state.target_image_pre_pull_hosts == []


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_pre_pull_failure_ignored_after_upgrade_replaced(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)
    new_state = UpgradeState(
        'quay.io/ceph/ceph:vnext',
        'new-pid',
        target_id='sha256:otherdigest',
        target_digests=['quay.io/ceph/ceph@sha256:otherdigest'],
        target_version='19.2.1',
    )

    async def fake_run(self, host, entity, command, args, image=None,
                       no_fsid=None, error_ok=None, timeout=None, **kwargs):
        # simulate the upgrade being replaced while a failing batch runs
        cephadm_module.upgrade.upgrade_state = new_state
        return ([], ['boom'], 1)

    prepull = cephadm_module.upgrade.image_prepull
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=fake_run):
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
        assert result is PrePullBatchResult.IN_PROGRESS
        prepull._batch_future.result(timeout=5)
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
    assert result is PrePullBatchResult.IN_PROGRESS
    assert 'UPGRADE_FAILED_PULL' not in cephadm_module.health_checks
    assert cephadm_module.upgrade.upgrade_state is new_state
    assert cephadm_module.upgrade.upgrade_state.error in (None, '')


@mock.patch('cephadm.module.CephadmOrchestrator.lookup_release_name', return_value='tentacle')
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_continue_upgrade_sleeps_while_pre_pull_in_flight(
    _lookup_release_name: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_image = True
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    # block the background pull until the test lets it finish, so the
    # "pull is in flight" assertions below are deterministic
    pull_started = threading.Event()
    release_pull = threading.Event()

    async def controlled_info(_self, image_name, host=None, timeout=None):
        pull_started.set()
        while not release_pull.is_set():
            await asyncio.sleep(0.01)
        return ('image_id', 'ceph version 19.2.0 (hash)', ['img@sha256:abc'])

    prepull = cephadm_module.upgrade.image_prepull
    with with_host(cephadm_module, 'test'), mock.patch(
            'cephadm.serve.CephadmServe._get_container_image_info',
            new=controlled_info), \
            mock.patch.object(CephadmUpgrade, '_check_target_version', return_value='stop'):
        # serve iteration 1: the first pull is started in the background and
        # continue_upgrade() reports "nothing was done" so the serve loop
        # sleeps instead of looping without a pause
        assert cephadm_module.upgrade.continue_upgrade() is False
        assert pull_started.wait(timeout=5)
        assert prepull._first_pull_future is not None
        assert not prepull._first_pull_future.done()

        # pull still in flight: again "nothing was done" (this used to
        # return True, which made the serve loop busy-spin for the whole
        # pull)
        assert cephadm_module.upgrade.continue_upgrade() is False

        # once the pull finishes, its done-callback wakes the serve loop
        # (the callback may fire a moment after the future completes)
        cephadm_module.event.clear()
        release_pull.set()
        prepull._first_pull_future.result(timeout=5)
        deadline = time.monotonic() + 5
        while not cephadm_module.event.is_set() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert cephadm_module.event.is_set()

        # the next serve iteration harvests the pull result and does work
        # again (here: _check_target_version fails the upgrade)
        assert cephadm_module.upgrade.continue_upgrade() is True
        assert 'UPGRADE_EXCEPTION' not in cephadm_module.health_checks
        assert cephadm_module.upgrade.upgrade_state.paused


@mock.patch.object(UpgradeImagePrePull, '_registry_login_if_needed', new_callable=mock.AsyncMock)
def test_upgrade_stop_cancels_in_flight_pre_pull(
    _registry_login: mock.AsyncMock,
    cephadm_module: CephadmOrchestrator,
):
    _prepull_state(cephadm_module)
    # block the pull until the test lets it finish, so the "batch is in
    # flight" assertions below are deterministic
    pull_started = threading.Event()
    release_pull = threading.Event()

    async def blocked_run(self, host, entity, command, args, image=None,
                          no_fsid=None, error_ok=None, timeout=None, **kwargs):
        pull_started.set()
        while not release_pull.is_set():
            await asyncio.sleep(0.01)
        return ([_PULL_OK], [], 0)

    upgrade = cephadm_module.upgrade
    prepull = upgrade.image_prepull
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=blocked_run):
        result = prepull.pre_pull_next_batch(
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
        assert result is PrePullBatchResult.IN_PROGRESS
        assert pull_started.wait(timeout=5)
        stale_future = prepull._batch_future
        assert stale_future is not None
        assert not stale_future.done()

        # `ceph orch upgrade stop` cancels the in-flight pull instead of
        # letting it run to completion on hosts nobody asked for anymore
        upgrade.upgrade_stop()

    assert stale_future.cancelled()
    assert prepull._batch_future is None
    assert prepull._batch_origin is None
    assert not prepull.pending()

    # a following upgrade (new progress_id, even for the same image)
    # starts its own pull right away instead of waiting for the
    # abandoned one to finish or time out
    _prepull_state(cephadm_module, progress_id='pid2')
    with mock.patch("cephadm.serve.CephadmServe._run_cephadm", new=_fake_pull()):
        result = _poll_pre_pull(
            prepull,
            'quay.io/ceph/ceph@sha256:targetdigest',
            ['quay.io/ceph/ceph@sha256:targetdigest'],
            ['h1'],
        )
    assert result is PrePullBatchResult.COMPLETE
    assert upgrade.upgrade_state.target_image_pre_pull_hosts == ['h1']


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_upgrade_stop_cancels_in_flight_first_pull(
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_image = True
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    pull_started = threading.Event()

    async def blocked_info(_self, image_name, host=None, timeout=None):
        pull_started.set()
        while True:
            await asyncio.sleep(0.01)

    prepull = cephadm_module.upgrade.image_prepull
    with with_host(cephadm_module, 'test'):
        with mock.patch('cephadm.serve.CephadmServe._get_container_image_info',
                        new=blocked_info):
            cephadm_module.upgrade._do_upgrade()  # starts the background first pull
            assert pull_started.wait(timeout=5)
            stale_future = prepull._first_pull_future
            assert stale_future is not None
            assert not stale_future.done()

            cephadm_module.upgrade.upgrade_stop()

        assert stale_future.cancelled()
        assert prepull._first_pull_future is None
        assert prepull._first_pull_origin is None
        assert not prepull.pending()

        # the next upgrade (same image, new progress_id) starts its own
        # first pull immediately instead of waiting for the abandoned one
        cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid2')
        started_again = threading.Event()

        async def counting_info(_self, image_name, host=None, timeout=None):
            started_again.set()
            return ('image_id', 'ceph version 19.2.0 (hash)', ['img@sha256:abc'])

        with mock.patch('cephadm.serve.CephadmServe._get_container_image_info',
                        new=counting_info):
            cephadm_module.upgrade._do_upgrade()
            # the pull runs on the background event loop: give it a moment
            deadline = time.monotonic() + 5
            while not started_again.is_set() and time.monotonic() < deadline:
                time.sleep(0.01)
            assert started_again.is_set()
        assert prepull._first_pull_future is not None
        assert prepull._first_pull_future is not stale_future


def _image_info_recording(timeouts: List[Optional[int]]):
    async def image_info(_self, image_name, host=None, timeout=None):
        timeouts.append(timeout)
        return ('image_id', 'ceph version 19.2.0 (hash)', ['img@sha256:abc'])
    return image_info


def _wait_async_recording(module: CephadmOrchestrator, timeouts: List[Optional[int]]):
    def wait_async(coro, timeout=None):
        timeouts.append(timeout)
        return CephadmOrchestrator.wait_async(module, coro, timeout)
    return wait_async


def _poll_pre_pull(prepull: UpgradeImagePrePull,
                   target_image: str,
                   target_digests: List[str],
                   hosts: List[str],
                   deadline: float = 10.0) -> PrePullBatchResult:
    """Drive pre_pull_next_batch like the serve loop does: poll until the
    background batch finishes and its results are applied."""
    result = prepull.pre_pull_next_batch(target_image, target_digests, hosts)
    end = time.monotonic() + deadline
    while result is PrePullBatchResult.IN_PROGRESS and time.monotonic() < end:
        if prepull._batch_future is not None:
            try:
                prepull._batch_future.result(
                    timeout=max(0.0, end - time.monotonic()))
            except Exception:
                pass
        result = prepull.pre_pull_next_batch(target_image, target_digests, hosts)
    return result


def test_short_ceph_version():
    # full ``ceph version ...`` output as reported by inspect-image
    assert _short_ceph_version(
        'ceph version 19.2.0 (hash) squid (stable)') == '19.2.0'
    # already-short version strings pass through unchanged; the old
    # ``target_version.split(' ')[2]`` mangled or rejected these
    assert _short_ceph_version('19.2.0') == '19.2.0'
    assert _short_ceph_version('19.2.0-5-gabc') == '19.2.0-5-gabc'
    # unusable input
    assert _short_ceph_version(None) is None
    assert _short_ceph_version('') is None
    assert _short_ceph_version('ceph version') is None


@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_filter_validation_keeps_default_timeout(
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_timeout = 7200
    with with_host(cephadm_module, 'host1'):
        for enabled in (False, True):
            cephadm_module.upgrade_prepull_image = enabled
            wait_timeouts: List[Optional[int]] = []
            image_timeouts: List[Optional[int]] = []
            with mock.patch(
                    'cephadm.serve.CephadmServe._get_container_image_info',
                    new=_image_info_recording(image_timeouts)), \
                    mock.patch.object(
                        cephadm_module, 'wait_async',
                        side_effect=_wait_async_recording(cephadm_module, wait_timeouts)):
                cephadm_module.upgrade._validate_upgrade_filters(
                    'img', ['mgr'], None, None)
            # validation runs in the CLI command thread and must keep the
            # normal command timeout even when pre-pull is enabled, so
            # `ceph orch upgrade start` cannot hang behind the long pull
            # timeout
            assert wait_timeouts == [None]
            assert image_timeouts == [None]


@mock.patch('cephadm.module.CephadmOrchestrator.lookup_release_name', return_value='tentacle')
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
def test_first_pull_background_when_prepull_enabled(
    _lookup_release_name: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_timeout = 7200
    cephadm_module.upgrade_prepull_image = True
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    wait_timeouts: List[Optional[int]] = []
    image_timeouts: List[Optional[int]] = []
    image_hosts: List[Optional[str]] = []
    # block the background pull until the test lets it finish, so the
    # "pull is in flight" assertions below are deterministic
    pull_started = threading.Event()
    release_pull = threading.Event()

    async def controlled_info(_self, image_name, host=None, timeout=None):
        image_timeouts.append(timeout)
        image_hosts.append(host)
        pull_started.set()
        while not release_pull.is_set():
            await asyncio.sleep(0.01)
        return ('image_id', 'ceph version 19.2.0 (hash)', ['img@sha256:abc'])

    prepull = cephadm_module.upgrade.image_prepull
    with with_host(cephadm_module, 'test'), mock.patch(
            'cephadm.serve.CephadmServe._get_container_image_info',
            new=controlled_info), \
            mock.patch.object(
                cephadm_module, 'wait_async',
                side_effect=_wait_async_recording(cephadm_module, wait_timeouts)), \
            mock.patch.object(CephadmUpgrade, '_check_target_version', return_value='stop'):
        # first serve iteration: the long pull is started in the background
        # and serve returns without blocking on wait_async
        cephadm_module.upgrade._do_upgrade()
        assert wait_timeouts == []
        assert prepull._first_pull_future is not None
        assert pull_started.wait(timeout=5)
        # serve returned while the pull is still running
        assert not prepull._first_pull_future.done()
        assert image_timeouts == [7200]
        # the host picked for the first pull is the one the pull runs on
        assert image_hosts == ['test']
        assert prepull.first_pull_host == 'test'
        # let the pull finish and harvest it on a later serve iteration
        release_pull.set()
        prepull._first_pull_future.result(timeout=5)
        cephadm_module.upgrade._do_upgrade()
    assert image_timeouts == [7200]
    assert wait_timeouts == []
    assert cephadm_module.upgrade.upgrade_state.paused
    assert cephadm_module.upgrade.upgrade_state.target_version == '19.2.0'


@mock.patch('cephadm.module.CephadmOrchestrator.lookup_release_name', return_value='tentacle')
def test_first_pull_blocking_default_timeout_when_prepull_disabled(
    _lookup_release_name: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_timeout = 7200
    cephadm_module.upgrade_prepull_image = False
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')
    wait_timeouts: List[Optional[int]] = []
    image_timeouts: List[Optional[int]] = []
    with mock.patch(
            'cephadm.serve.CephadmServe._get_container_image_info',
            new=_image_info_recording(image_timeouts)), \
            mock.patch.object(
                cephadm_module, 'wait_async',
                side_effect=_wait_async_recording(cephadm_module, wait_timeouts)), \
            mock.patch.object(CephadmUpgrade, '_check_target_version', return_value='stop'):
        cephadm_module.upgrade._do_upgrade()
    # unchanged pre-existing behavior: blocking wait with the default
    # command timeout
    assert wait_timeouts == [None]
    assert image_timeouts == [None]
    assert cephadm_module.upgrade.upgrade_state.paused


@mock.patch('cephadm.module.CephadmOrchestrator.lookup_release_name', return_value='tentacle')
def test_first_pull_background_failure_pauses_upgrade(
    _lookup_release_name: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_image = True
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')

    async def failing_info(_self, image_name, host=None, timeout=None):
        raise OrchestratorError('Failed to pull target_image: boom')

    prepull = cephadm_module.upgrade.image_prepull
    with mock.patch(
            'cephadm.serve.CephadmServe._get_container_image_info',
            new=failing_info):
        cephadm_module.upgrade._do_upgrade()
        assert prepull._first_pull_future is not None
        try:
            prepull._first_pull_future.result(timeout=5)
        except OrchestratorError:
            pass
        cephadm_module.upgrade._do_upgrade()
    assert 'UPGRADE_FAILED_PULL' in cephadm_module.health_checks
    detail = ' '.join(cephadm_module.health_checks['UPGRADE_FAILED_PULL']['detail'])
    assert 'boom' in detail
    assert cephadm_module.upgrade.upgrade_state.paused


@mock.patch('cephadm.module.CephadmOrchestrator.lookup_release_name', return_value='tentacle')
@mock.patch.object(UpgradeImagePrePull, 'wait_timeout_sec', return_value=0.2)
def test_first_pull_background_timeout_pauses_upgrade(
    _wait_timeout: mock.MagicMock,
    _lookup_release_name: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_image = True
    cephadm_module.upgrade.upgrade_state = UpgradeState('target_image', 'pid')

    async def slow_info(_self, image_name, host=None, timeout=None):
        await asyncio.sleep(30)
        return ('image_id', 'ceph version 19.2.0 (hash)', ['img@sha256:abc'])

    prepull = cephadm_module.upgrade.image_prepull
    with mock.patch(
            'cephadm.serve.CephadmServe._get_container_image_info',
            new=slow_info):
        cephadm_module.upgrade._do_upgrade()
        assert prepull._first_pull_future is not None
        try:
            prepull._first_pull_future.result(timeout=5)
        except OrchestratorError:
            pass
        cephadm_module.upgrade._do_upgrade()
    assert 'UPGRADE_FAILED_PULL' in cephadm_module.health_checks
    detail = ' '.join(cephadm_module.health_checks['UPGRADE_FAILED_PULL']['detail'])
    assert 'timed out' in detail
    assert cephadm_module.upgrade.upgrade_state.paused


@mock.patch('cephadm.module.CephadmOrchestrator.lookup_release_name', return_value='tentacle')
def test_stored_metadata_skips_first_pull(
    _lookup_release_name: mock.MagicMock,
    cephadm_module: CephadmOrchestrator,
):
    cephadm_module.upgrade_prepull_image = True
    cephadm_module.upgrade.upgrade_state = UpgradeState(
        'target_image',
        'pid',
        target_id='image_id',
        target_digests=['img@sha256:abc'],
        target_version='19.2.0',
    )
    with mock.patch('cephadm.serve.CephadmServe._get_container_image_info') as image_info, \
            mock.patch.object(CephadmUpgrade, '_check_target_version', return_value='stop'):
        cephadm_module.upgrade._do_upgrade()
    image_info.assert_not_called()


@mock.patch('cephadm.serve.CephadmServe._run_cephadm', _run_cephadm('{}'))
def test_staggered_start_keeps_metadata_only_when_prepull_enabled(
    cephadm_module: CephadmOrchestrator,
    caplog,
):
    validated = ('image_id', '19.2.0', ['img@sha256:abc'], 'test')
    with with_host(cephadm_module, 'test'):
        with with_host(cephadm_module, 'test2'):
            with with_service(
                    cephadm_module,
                    ServiceSpec('mgr', placement=PlacementSpec(count=2)),
                    status_running=True):
                with mock.patch.object(
                        CephadmUpgrade, '_validate_upgrade_filters', return_value=validated), \
                        mock.patch.object(
                            UpgradeImagePrePull, 'get_upgrade_scope_hosts',
                            return_value=['test']), \
                        mock.patch(
                            'cephadm.module.CephadmOrchestrator.lookup_release_name',
                            return_value='tentacle'):
                    cephadm_module.upgrade_prepull_image = False
                    with caplog.at_level(logging.INFO, logger='cephadm.upgrade'):
                        assert cephadm_module.upgrade.upgrade_start(
                            'img', None, daemon_types=['mgr']
                        ).startswith('Initiating upgrade to ')
                    state = cephadm_module.upgrade.upgrade_state
                    assert state is not None
                    assert state.target_id is None
                    assert state.target_digests is None
                    assert state.target_version is None
                    assert state.target_image_pre_pull_hosts == []
                    assert 'Upgrade: Target is version' not in caplog.text

                    cephadm_module.upgrade.upgrade_stop()
                    caplog.clear()

                    cephadm_module.upgrade_prepull_image = True
                    with caplog.at_level(logging.INFO, logger='cephadm.upgrade'):
                        assert cephadm_module.upgrade.upgrade_start(
                            'img', None, daemon_types=['mgr']
                        ).startswith('Initiating upgrade to ')
                    state = cephadm_module.upgrade.upgrade_state
                    assert state is not None
                    assert state.target_id == 'image_id'
                    assert state.target_digests == ['img@sha256:abc']
                    assert state.target_version == '19.2.0'
                    assert state.target_image_pre_pull_hosts == ['test']
                    assert 'Upgrade: Target is version 19.2.0 (tentacle)' in caplog.text
                    assert 'Upgrade: Target container is' in caplog.text
