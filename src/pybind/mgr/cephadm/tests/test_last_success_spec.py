from ceph.deployment.drive_group import DriveGroupSpec, DeviceSelection
from ceph.utils import datetime_now
from ceph.deployment.service_spec import PlacementSpec, ServiceSpec

from cephadm.module import CephadmOrchestrator
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec
from orchestrator import DaemonDescription, DaemonDescriptionStatus
from cephadm.serve import CephadmServe
from orchestrator import OrchestratorError
from tests import mock

from .fixtures import async_side_effect, with_host, wait


def serve_pass(cephadm_module: CephadmOrchestrator) -> bool:
    """The part of one serve() loop pass that records last-success specs."""
    serve = CephadmServe(cephadm_module)
    if serve._apply_all_services():
        return True
    serve._check_daemons()
    serve._record_last_working_specs()
    return False


def converge(cephadm_module: CephadmOrchestrator) -> None:
    for _ in range(5):
        if not serve_pass(cephadm_module):
            return
    raise AssertionError('serve loop did not converge')


def last(cephadm_module: CephadmOrchestrator, name: str):
    return cephadm_module.spec_store.get_last_working_spec(name)


def osd_spec(path: str) -> DriveGroupSpec:
    return DriveGroupSpec(service_id='foo',
                          placement=PlacementSpec(host_pattern='*'),
                          data_devices=DeviceSelection(paths=[path]))


@mock.patch("cephadm.serve.CephadmServe._run_cephadm")
class TestLastSuccessSpec:

    def test_failed_osd_apply_keeps_previous_spec(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # the tracker case: a new OSD spec fails to apply
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            good, bad = osd_spec('/dev/sdb'), osd_spec('/dev/does-not-exist')
            wait(cephadm_module, cephadm_module.apply([good]))
            with mock.patch.object(cephadm_module.osd_service, 'create_from_spec',
                                   return_value=''):
                converge(cephadm_module)
            assert last(cephadm_module, 'osd.foo') == good

            wait(cephadm_module, cephadm_module.apply([bad]))
            with mock.patch.object(cephadm_module.osd_service, 'create_from_spec',
                                   side_effect=RuntimeError('ceph-volume failed')):
                converge(cephadm_module)
            assert cephadm_module.spec_store['osd.foo'].spec == bad
            assert last(cephadm_module, 'osd.foo') == good

    def test_failed_daemon_deploy_not_recorded(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            _run_cephadm.side_effect = OrchestratorError('deploy failed')
            wait(cephadm_module, cephadm_module.apply(
                [ServiceSpec('crash', placement=PlacementSpec(hosts=['test']))]))
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') is None

    def test_recorded_while_target_host_offline(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # an offline host does not make the apply fail
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test1'), with_host(cephadm_module, 'test2'):
            spec = osd_spec('/dev/sdb')
            wait(cephadm_module, cephadm_module.apply([spec]))
            cephadm_module.offline_hosts.add('test2')
            with mock.patch.object(cephadm_module.osd_service, 'create_from_spec',
                                   return_value=''):
                converge(cephadm_module)
            cephadm_module.offline_hosts.discard('test2')
            assert last(cephadm_module, 'osd.foo') == spec

    def test_daemon_start_failure_not_recorded(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # cephadm rc 17: the daemon was deployed but "systemctl start" failed
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            good = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']))
            wait(cephadm_module, cephadm_module.apply([good]))
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') == good

            bad = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']),
                              extra_container_args=['--bad-flag'])
            wait(cephadm_module, cephadm_module.apply([bad]))
            _run_cephadm.side_effect = async_side_effect(('{}', 'start failed', 17))
            converge(cephadm_module)
            _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
            converge(cephadm_module)  # later passes have nothing left to deploy
            assert last(cephadm_module, 'crash') == good

            # still blocked after a mgr failover reloads the spec store
            cephadm_module.spec_store.load()
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') == good

            # the host is fixed and the daemon restarted: once a host refresh
            # shows it running, the same spec is recorded
            cephadm_module.cache.get_daemon('crash.test').status = DaemonDescriptionStatus.running
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') == good  # no refresh since the failure
            cephadm_module.cache.last_daemon_update['test'] = datetime_now()
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') == bad

            fixed = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']),
                                extra_container_args=['--cpus=1'])
            wait(cephadm_module, cephadm_module.apply([fixed]))
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') == fixed

    def test_osd_start_failure_not_recorded(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # OSDs are deployed by osd.py on a new CephadmServe instance
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            good, bad = osd_spec('/dev/sdb'), osd_spec('/dev/sdc')
            wait(cephadm_module, cephadm_module.apply([good]))
            with mock.patch.object(cephadm_module.osd_service, 'create_from_spec',
                                   return_value=''):
                converge(cephadm_module)
            assert last(cephadm_module, 'osd.foo') == good

            def deploy_fails_to_start(spec, *args, **kwargs):
                _run_cephadm.side_effect = async_side_effect(('{}', 'start failed', 17))
                cephadm_module.wait_async(CephadmServe(cephadm_module)._create_daemon(
                    CephadmDaemonDeploySpec(host='test', daemon_id='1',
                                            service_name=spec.service_name(),
                                            daemon_type='osd'),
                    osd_uuid_map={'1': 'uuid'}))
                _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
                return ''

            wait(cephadm_module, cephadm_module.apply([bad]))
            with mock.patch.object(cephadm_module.osd_service, 'create_from_spec',
                                   side_effect=deploy_fails_to_start):
                converge(cephadm_module)
            assert cephadm_module.spec_store['osd.foo'].spec == bad
            assert last(cephadm_module, 'osd.foo') == good

            # the daemon that failed to start is removed: the spec is recorded
            cephadm_module.cache.add_daemon('test', DaemonDescription(
                'osd', '1', 'test', service_name='osd.foo',
                status=DaemonDescriptionStatus.error))
            with mock.patch.object(cephadm_module.osd_service, 'pre_remove'), \
                    mock.patch.object(cephadm_module.osd_service, 'post_remove'):
                CephadmServe(cephadm_module)._remove_daemon('osd.1', 'test')
            with mock.patch.object(cephadm_module.osd_service, 'create_from_spec',
                                   return_value=''):
                converge(cephadm_module)
            assert last(cephadm_module, 'osd.foo') == bad

    def test_redeploy_start_failure_stale_cache_not_recorded(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # a spec change redeploys a running daemon from _check_daemons(), in the
        # same pass that records; its cached status is still the old "running"
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            good = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']))
            wait(cephadm_module, cephadm_module.apply([good]))
            converge(cephadm_module)
            cephadm_module.cache.get_daemon('crash.test').status = DaemonDescriptionStatus.running
            cephadm_module.cache.last_daemon_update['test'] = datetime_now()
            assert last(cephadm_module, 'crash') == good

            bad = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']),
                              extra_container_args=['--bad-flag'])
            wait(cephadm_module, cephadm_module.apply([bad]))
            _run_cephadm.side_effect = async_side_effect(('{}', 'start failed', 17))
            converge(cephadm_module)
            assert _run_cephadm.call_count and last(cephadm_module, 'crash') == good
