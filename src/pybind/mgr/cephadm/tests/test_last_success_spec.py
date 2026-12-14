from ceph.deployment.drive_group import DriveGroupSpec, DeviceSelection
from ceph.deployment.inventory import Devices, Device
from ceph.utils import datetime_now
from ceph.deployment.service_spec import PlacementSpec, RGWSpec, ServiceSpec

from cephadm.inventory import SpecStore, spec_snapshot
from cephadm.module import CephadmOrchestrator
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec
from orchestrator import DaemonDescription, DaemonDescriptionStatus
from cephadm.serve import CephadmServe
from orchestrator import OrchestratorError
import json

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
        # the tracker case: ceph-volume fails for a new OSD spec
        async def run_cephadm(host, entity, command, args, **kwargs):
            if 'batch' in args and '/dev/sdc' in args:
                return [], ['ceph-volume failed'], 1
            return ['{}'], '', 0
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.update_host_devices('test', Devices([
                Device('/dev/sdb', available=True), Device('/dev/sdc', available=True)]).devices)
            _run_cephadm.side_effect = run_cephadm
            good, bad = osd_spec('/dev/sdb'), osd_spec('/dev/sdc')
            wait(cephadm_module, cephadm_module.apply([good]))
            converge(cephadm_module)
            assert last(cephadm_module, 'osd.foo') == good

            wait(cephadm_module, cephadm_module.apply([bad]))
            converge(cephadm_module)
            assert cephadm_module.apply_spec_fails  # the apply raised
            assert wait(cephadm_module, cephadm_module.get_last_success_specs()) == {'osd.foo': good}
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
        # the scheduler skips an offline host: the apply does not fail
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test1'), with_host(cephadm_module, 'test2'):
            spec = ServiceSpec('crash', placement=PlacementSpec(host_pattern='*'))
            wait(cephadm_module, cephadm_module.apply([spec]))
            cephadm_module.offline_hosts.add('test2')
            converge(cephadm_module)
            cephadm_module.offline_hosts.discard('test2')
            assert [d.hostname for d in cephadm_module.cache.get_daemons_by_service('crash')] == ['test1']
            assert last(cephadm_module, 'crash') == spec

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

            # still blocked after a mgr failover loads a new spec store
            cephadm_module.spec_store = SpecStore(cephadm_module)
            cephadm_module.spec_store.load()
            assert cephadm_module.spec_store.start_failed_daemons('crash')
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

    def test_newer_spec_applied_during_deploy_not_marked(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # a new spec is applied while the previous one is being deployed and
        # fails to start: only the revision being deployed is marked
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            first = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']))
            newer = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']),
                                extra_container_args=['--cpus=1'])

            async def deploy(host, entity, command, *args, **kwargs):
                if command == ['_orch', 'deploy'] and cephadm_module.spec_store['crash'].spec == first:
                    cephadm_module.spec_store.save(newer)
                    return '{}', 'start failed', 17
                return '{}', '', 0
            wait(cephadm_module, cephadm_module.apply([first]))
            _run_cephadm.side_effect = deploy
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') is None  # first failed, newer not applied yet
            # a host refresh shows the daemon that failed to start
            cephadm_module.cache.add_daemon('test', DaemonDescription(
                'crash', 'test', 'test', service_name='crash',
                status=DaemonDescriptionStatus.error))
            cephadm_module.cache.last_daemon_update['test'] = datetime_now()
            converge(cephadm_module)  # the next serve loop pass applies newer
            assert last(cephadm_module, 'crash') == newer

    def test_missing_daemon_unblocks_after_refresh(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # a daemon that failed to start disappears without _remove_daemon()
        # (host rm --offline --force, cephadm rm-daemon)
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            spec = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']))
            wait(cephadm_module, cephadm_module.apply([spec]))
            cephadm_module.spec_store.mark_start_failed('crash', 'crash.gone')
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') is None  # no refresh since the failure
            cephadm_module.cache.last_daemon_update['test'] = datetime_now()
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') == spec

    def test_spec_changed_during_apply_not_recorded(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            first = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']))
            second = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']),
                                 extra_container_args=['--cpus=1'])
            wait(cephadm_module, cephadm_module.apply([first]))
            with mock.patch.object(CephadmServe, '_apply_service',
                                   side_effect=lambda spec: cephadm_module.spec_store.save(second) and False):
                assert not serve_pass(cephadm_module)
            assert last(cephadm_module, 'crash') is None  # neither revision was fully applied
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') == second

    def test_rejected_config_not_recorded(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            spec = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']),
                               config={'no_such_option': '1'})
            wait(cephadm_module, cephadm_module.apply([spec]))
            with mock.patch.object(cephadm_module, 'get_foreign_ceph_option', side_effect=KeyError):
                converge(cephadm_module)
            assert last(cephadm_module, 'crash') is None

    def test_rgw_endpoint_update_failure_not_recorded(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            spec = RGWSpec(service_id='foo', rgw_realm='r', rgw_zonegroup='zg', rgw_zone='z',
                           rgw_realm_token='token', update_endpoints=True,
                           placement=PlacementSpec(hosts=['test']))
            cephadm_module.spec_store.save(spec)
            cephadm_module.cache.add_daemon('test', DaemonDescription(
                'rgw', 'foo.test.abc', 'test', service_name='rgw.foo', ports=[80]))
            # the endpoint update fails, then succeeds; a successful update
            # resets update_endpoints, so the spec is recorded on the next pass
            for rc, recorded in [(1, None), (0, None), (0, spec)]:
                serve = CephadmServe(cephadm_module)
                serve._applied_spec_snapshots = {'rgw.foo': spec_snapshot(spec)}
                with mock.patch.object(cephadm_module, 'mon_command', return_value=(rc, '', 'err')):
                    serve._update_rgw_endpoints(spec)
                serve._record_last_working_specs()
                assert last(cephadm_module, 'rgw.foo') == recorded
            assert not spec.update_endpoints

    def test_rm_clears_both_copies(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            spec = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']))
            wait(cephadm_module, cephadm_module.apply([spec]))
            converge(cephadm_module)
            cephadm_module.spec_store.mark_start_failed('crash', 'crash.test')
            assert last(cephadm_module, 'crash') == spec
            cephadm_module.spec_store.finally_rm('crash')
            store = SpecStore(cephadm_module)
            store.load()
            for s in [cephadm_module.spec_store, store]:
                assert s.get_last_working_spec('crash') is None
                assert not s.start_failed_daemons('crash')

    def test_malformed_start_failed_spec_dropped_on_load(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            spec = ServiceSpec('crash', placement=PlacementSpec(hosts=['test']))
            wait(cephadm_module, cephadm_module.apply([spec]))
            cephadm_module.spec_store.mark_start_failed('crash', 'crash.test')
            key = 'spec.crash'
            j = json.loads(cephadm_module.get_store(key))
            j['start_failed_spec']['daemons']['crash.test'] = 'not a time'
            cephadm_module.set_store(key, json.dumps(j))
            cephadm_module.spec_store = SpecStore(cephadm_module)
            cephadm_module.spec_store.load()
            assert not cephadm_module.spec_store.start_failed_daemons('crash')
            converge(cephadm_module)
            assert last(cephadm_module, 'crash') == spec
