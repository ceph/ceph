from unittest.mock import MagicMock

import pytest

from ceph.deployment.service_spec import RGWGapListSpec, ServiceSpec, SpecValidationError


def _spec(**kwargs):
    # pool names follow the zone, so a valid spec has to name them.
    kwargs.setdefault('pool', 'data')
    kwargs.setdefault('sync_pool', 'index')
    return RGWGapListSpec(**kwargs)


class TestRGWGapListSpec:
    def test_defaults(self):
        spec = RGWGapListSpec()
        assert spec.service_type == 'rgw-gap-list'
        assert spec.scan_interval is None
        assert spec.scan_timeout is None
        assert spec.max_age is None
        assert spec.pool is None
        assert spec.sync_pool is None
        assert spec.inflight is None

    def test_pool_and_sync_pool_required(self):
        with pytest.raises(SpecValidationError, match='pool is required'):
            RGWGapListSpec().validate()
        with pytest.raises(SpecValidationError, match='sync_pool is required'):
            RGWGapListSpec(pool='data').validate()
        with pytest.raises(SpecValidationError, match='pool is required'):
            RGWGapListSpec(pool='  ', sync_pool='index').validate()

    def test_custom_values(self):
        spec = RGWGapListSpec(
            scan_interval=86400,
            scan_timeout=3600,
            max_age=1800,
            pool='mypool.data',
            sync_pool='mypool.index',
            namespace='my-namespace',
            bucket_list='bucket1 bucket2',
            exclude_list='skipme',
            inflight=5000,
            extra_opts='-vv',
        )
        spec.validate()
        assert spec.scan_interval == 86400
        assert spec.scan_timeout == 3600
        assert spec.max_age == 1800
        assert spec.pool == 'mypool.data'
        assert spec.sync_pool == 'mypool.index'
        assert spec.namespace == 'my-namespace'
        assert spec.bucket_list == 'bucket1 bucket2'
        assert spec.inflight == 5000
        assert spec.extra_opts == '-vv'

    def test_scan_interval_too_small(self):
        spec = _spec(scan_interval=100)
        with pytest.raises(SpecValidationError, match='scan_interval must be at least 300'):
            spec.validate()

    def test_scan_timeout_too_small(self):
        spec = _spec(scan_timeout=10)
        with pytest.raises(SpecValidationError, match='scan_timeout must be at least 60'):
            spec.validate()

    def test_max_age_negative(self):
        spec = _spec(max_age=-1)
        with pytest.raises(SpecValidationError, match='max_age must be non-negative'):
            spec.validate()

    def test_inflight_zero(self):
        spec = _spec(inflight=0)
        with pytest.raises(SpecValidationError, match='inflight must be at least 1'):
            spec.validate()

    def test_timeout_exceeds_interval(self):
        spec = _spec(scan_interval=3600, scan_timeout=7200)
        with pytest.raises(
                SpecValidationError,
                match='scan_timeout must be less than scan_interval'):
            spec.validate()

    def test_timeout_equals_interval(self):
        spec = _spec(scan_interval=3600, scan_timeout=3600)
        with pytest.raises(
                SpecValidationError,
                match='scan_timeout must be less than scan_interval'):
            spec.validate()

    def test_timeout_less_than_interval(self):
        spec = _spec(scan_interval=3600, scan_timeout=1800)
        spec.validate()  # should not raise

    def test_small_interval_with_default_timeout_rejected(self):
        # Only scan_interval is set; the effective (default) scan_timeout
        # is larger, so validation must catch the invariant violation.
        spec = _spec(scan_interval=600)
        with pytest.raises(
                SpecValidationError,
                match='scan_timeout must be less than scan_interval'):
            spec.validate()

    def test_defaults_constants(self):
        assert RGWGapListSpec.DEFAULT_SCAN_INTERVAL == 1296000
        assert RGWGapListSpec.DEFAULT_SCAN_TIMEOUT == 86400
        assert RGWGapListSpec.DEFAULT_MAX_AGE == 604800
        assert RGWGapListSpec.DEFAULT_INFLIGHT == 15000

    def test_from_json(self):
        spec_dict = {
            'service_type': 'rgw-gap-list',
            'placement': {'count': 2},
            'spec': {
                'scan_interval': 86400,
                'scan_timeout': 3600,
                'max_age': 3600,
                'pool': 'test.pool',
                'sync_pool': 'test.index',
            }
        }
        spec = ServiceSpec.from_json(spec_dict)
        assert isinstance(spec, RGWGapListSpec)
        spec.validate()
        assert spec.scan_interval == 86400
        assert spec.pool == 'test.pool'

    def test_max_age_zero_roundtrip(self):
        spec = _spec(scan_interval=86400, scan_timeout=3600, max_age=0)
        spec.validate()
        restored = ServiceSpec.from_json(spec.to_json())
        assert isinstance(restored, RGWGapListSpec)
        assert restored.max_age == 0

    def test_to_json_roundtrip(self):
        spec = RGWGapListSpec(
            scan_interval=86400,
            scan_timeout=3600,
            pool='mypool',
            sync_pool='myindex',
        )
        j = spec.to_json()
        restored = ServiceSpec.from_json(j)
        assert isinstance(restored, RGWGapListSpec)
        assert restored.scan_interval == 86400
        assert restored.pool == 'mypool'
        assert restored.sync_pool == 'myindex'

    def test_extra_opts_shell_injection(self):
        spec = _spec(extra_opts='-vv --debug')
        spec.validate()  # valid

        spec = _spec(extra_opts='; rm -rf /')
        with pytest.raises(SpecValidationError, match='disallowed characters'):
            spec.validate()

        spec = _spec(extra_opts='$(cmd)')
        with pytest.raises(SpecValidationError, match='disallowed characters'):
            spec.validate()

    def test_extra_opts_unterminated_quote(self):
        # An unmatched quote would otherwise produce a syntactically broken
        # run script and silently fail every scan.
        spec = _spec(extra_opts="-vv 'foo")
        with pytest.raises(SpecValidationError, match='invalid quoting'):
            spec.validate()

    def test_non_string_fields_rejected(self):
        # e.g. YAML `pool: [pool1, pool2]` -> a list; must be rejected at
        # apply time rather than failing later at data_pool.split().
        for field in ('pool', 'sync_pool', 'namespace', 'bucket_list',
                      'exclude_list', 'extra_opts'):
            kwargs = {'pool': 'data', 'sync_pool': 'index', field: ['a', 'b']}
            spec = RGWGapListSpec(**kwargs)
            with pytest.raises(SpecValidationError, match=f'{field} must be a string'):
                spec.validate()

    def test_namespace_charset(self):
        _spec(namespace='rgw-gap-list').validate()
        _spec(namespace='a.b/c_d-e').validate()
        spec = _spec(namespace='scan:v1')
        with pytest.raises(SpecValidationError, match='namespace may contain only'):
            spec.validate()

    def test_extra_entrypoint_args_rejected(self):
        spec = _spec(extra_entrypoint_args=['--foo'])
        with pytest.raises(
                SpecValidationError, match='extra_entrypoint_args'):
            spec.validate()
        # These go to podman, not to sleep.
        _spec(extra_container_args=['--pids-limit=100']).validate()

    def test_extra_opts_hash_is_valid(self):
        # '#' is not a shell-injection risk and is quoted at deploy time,
        # so it must pass validation rather than be rejected.
        spec = _spec(extra_opts='-vv #')
        spec.validate()  # should not raise

    def test_cls_mapping(self):
        cls = ServiceSpec._cls('rgw-gap-list')
        assert cls == RGWGapListSpec


def test_get_auth_entity():
    from cephadm.services.cephadmservice import get_auth_entity
    assert get_auth_entity('rgw-gap-list', 'host.abc') == 'client.rgw-gap-list.host.abc'


def test_name_to_config_section():
    from cephadm.utils import name_to_config_section
    assert str(name_to_config_section('rgw-gap-list.host.abc')) == 'client.rgw-gap-list.host.abc'


def test_allow_colo():
    from cephadm.services.rgw_gap_list import RgwGapListService
    assert RgwGapListService.allow_colo(None) is True


def _service():
    from cephadm.services.rgw_gap_list import RgwGapListService
    mgr = MagicMock()
    mgr._get_security_config.return_value = (False, False, None)
    mgr.cache.get_daemons_by_type.return_value = []
    return RgwGapListService(mgr), mgr


def test_pushgateway_url_from_daemon():
    svc, mgr = _service()
    daemon = MagicMock()
    daemon.hostname = 'host1'
    daemon.ip = '192.168.100.101'
    daemon.ports = [9091]
    daemon.name.return_value = 'pushgateway.host1'
    mgr.cache.get_daemons_by_type.return_value = [daemon]
    assert svc._get_pushgateway_url() == 'http://192.168.100.101:9091'

    mgr._get_security_config.return_value = (True, False, None)
    assert svc._get_pushgateway_url() == 'https://192.168.100.101:9091'


def test_prepare_create_records_pushgateway():
    from cephadm.services.cephadmservice import (
        CephadmDaemonDeploySpec, DaemonDeployContext)
    svc, _ = _service()
    svc.get_keyring_with_caps = MagicMock(return_value='keyring')
    svc.generate_config = MagicMock(return_value=({}, []))
    svc._get_pushgateway_url = MagicMock(return_value='http://host1:9091')
    spec = _spec(pool='data', sync_pool='index')
    daemon_spec = CephadmDaemonDeploySpec(
        host='host1',
        daemon_id='host1.abc',
        service_name='rgw-gap-list',
        daemon_type='rgw-gap-list',
    )
    out = svc.prepare_create(DaemonDeployContext(daemon_spec, spec))
    gap_list = out.final_config['gap_list']
    assert gap_list['pushgateway_url'] == 'http://host1:9091'
    assert gap_list['pool'] == 'data'
    assert 'root_cert' not in gap_list


def test_prepare_create_omits_pushgateway_when_absent():
    from cephadm.services.cephadmservice import (
        CephadmDaemonDeploySpec, DaemonDeployContext)
    svc, _ = _service()
    svc.get_keyring_with_caps = MagicMock(return_value='keyring')
    svc.generate_config = MagicMock(return_value=({}, []))
    svc._get_pushgateway_url = MagicMock(return_value='')
    spec = _spec()
    daemon_spec = CephadmDaemonDeploySpec(
        host='host1',
        daemon_id='host1.abc',
        service_name='rgw-gap-list',
        daemon_type='rgw-gap-list',
    )
    out = svc.prepare_create(DaemonDeployContext(daemon_spec, spec))
    assert 'pushgateway_url' not in out.final_config['gap_list']


def test_prepare_create_includes_tls_material():
    from cephadm.services.cephadmservice import (
        CephadmDaemonDeploySpec, DaemonDeployContext)
    svc, mgr = _service()
    mgr._get_security_config.return_value = (True, False, None)
    mgr.cert_mgr.get_root_ca.return_value = 'CA'
    tls = MagicMock()
    tls.cert = 'CERT'
    tls.key = 'KEY'
    svc.get_keyring_with_caps = MagicMock(return_value='keyring')
    svc.generate_config = MagicMock(return_value=({}, []))
    svc.get_self_signed_certificates_with_label = MagicMock(return_value=tls)
    svc._get_pushgateway_url = MagicMock(return_value='https://host1:9091')
    spec = _spec()
    daemon_spec = CephadmDaemonDeploySpec(
        host='host1',
        daemon_id='host1.abc',
        service_name='rgw-gap-list',
        daemon_type='rgw-gap-list',
    )
    out = svc.prepare_create(DaemonDeployContext(daemon_spec, spec))
    gap_list = out.final_config['gap_list']
    assert gap_list['root_cert'] == 'CA'
    assert gap_list['client_cert'] == 'CERT'
    assert gap_list['client_key'] == 'KEY'
    mgr.cert_mgr.register_self_signed_cert_key_pair.assert_called_once_with(
        'rgw-gap-list', 'gap_list_push')


def test_dependencies_track_pushgateway():
    from cephadm.services.rgw_gap_list import RgwGapListService
    svc, mgr = _service()
    daemon = MagicMock()
    daemon.hostname = 'host1'
    daemon.ip = '10.0.0.8'
    daemon.ports = [9091]
    daemon.name.return_value = 'pushgateway.host1'
    mgr.cache.get_daemons_by_type.return_value = [daemon]
    deps = RgwGapListService._get_service_dependencies(mgr, _spec())
    assert 'security_enabled:False' in deps
    assert 'pushgateway:pushgateway.host1:10.0.0.8:9091' in deps
