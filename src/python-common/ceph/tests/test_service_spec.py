# flake8: noqa
import json
import re

import yaml

import pytest

from ceph.deployment.service_spec import (
    AgentSpec,
    AlertManagerSpec,
    ArgumentSpec,
    CustomContainerSpec,
    GrafanaSpec,
    HostPlacementSpec,
    IngressSpec,
    IscsiServiceSpec,
    NFSServiceSpec,
    NodeProxySpec,
    OAuth2ProxySpec,
    PlacementSpec,
    PrometheusSpec,
    CertificateSource,
    RGWSpec,
    ServiceSpec,
    YamlLiteralString,
    TunedProfileSpec,
    MgmtGatewaySpec,
    TracingSpec,
)
from ceph.deployment.drive_group import DriveGroupSpec
from ceph.deployment.hostspec import SpecValidationError


@pytest.mark.parametrize("test_input,expected, require_network",
                         [("myhost", ('myhost', '', ''), False),
                          ("myhost=sname", ('myhost', '', 'sname'), False),
                          ("myhost:10.1.1.10", ('myhost', '10.1.1.10', ''), True),
                          ("myhost:10.1.1.10=sname", ('myhost', '10.1.1.10', 'sname'), True),
                          ("myhost:10.1.1.0/32", ('myhost', '10.1.1.0/32', ''), True),
                          ("myhost:10.1.1.0/32=sname", ('myhost', '10.1.1.0/32', 'sname'), True),
                          ("myhost:[v1:10.1.1.10:6789]", ('myhost', '[v1:10.1.1.10:6789]', ''), True),
                          ("myhost:[v1:10.1.1.10:6789]=sname", ('myhost', '[v1:10.1.1.10:6789]', 'sname'), True),
                          ("myhost:[v1:10.1.1.10:6789,v2:10.1.1.11:3000]", ('myhost', '[v1:10.1.1.10:6789,v2:10.1.1.11:3000]', ''), True),
                          ("myhost:[v1:10.1.1.10:6789,v2:10.1.1.11:3000]=sname", ('myhost', '[v1:10.1.1.10:6789,v2:10.1.1.11:3000]', 'sname'), True),
                          ])
def test_parse_host_placement_specs(test_input, expected, require_network):
    ret = HostPlacementSpec.parse(test_input, require_network=require_network)
    assert ret == expected
    assert str(ret) == test_input

    ps = PlacementSpec.from_string(test_input)
    assert ps.pretty_str() == test_input
    assert ps == PlacementSpec.from_string(ps.pretty_str())

    # Testing the old verbose way of generating json. Don't remove:
    assert ret == HostPlacementSpec.from_json({
            'hostname': ret.hostname,
            'network': ret.network,
            'name': ret.name
        })

    assert ret == HostPlacementSpec.from_json(ret.to_json())


@pytest.mark.parametrize(
    "spec, raise_exception, msg",
    [
        (GrafanaSpec(protocol=''), True, '^Invalid protocol'),
        (GrafanaSpec(protocol='invalid'), True, '^Invalid protocol'),
        (GrafanaSpec(protocol='-http'), True, '^Invalid protocol'),
        (GrafanaSpec(protocol='-https'), True, '^Invalid protocol'),
        (GrafanaSpec(protocol='http'), False, ''),
        (GrafanaSpec(protocol='https'), False, ''),
        (GrafanaSpec(anonymous_access=False), True, '^Either initial'),  # we require inital_admin_password if anonymous_access is False
        (GrafanaSpec(anonymous_access=False, initial_admin_password='test'), False, ''),
    ])
def test_apply_grafana(spec: GrafanaSpec, raise_exception: bool, msg: str):
    if  raise_exception:
        with pytest.raises(SpecValidationError, match=msg):
            spec.validate()
    else:
        spec.validate()


@pytest.mark.parametrize(
    "spec_kwargs, expected_missing",
    [
        ({}, 'provider_display_name, oidc_issuer_url, client_id, client_secret'),
        (
            {
                'provider_display_name': 'My OIDC Provider',
                'oidc_issuer_url': 'https://idp.example.com',
            },
            'client_id, client_secret',
        ),
        (
            {
                'provider_display_name': 'My OIDC Provider',
                'oidc_issuer_url': 'https://idp.example.com',
                'client_secret': 'secret',
            },
            'client_id',
        ),
    ])
def test_oauth2_proxy_missing_required_fields(spec_kwargs, expected_missing):
    spec = OAuth2ProxySpec(**spec_kwargs)
    expected = f'Missing required fields for oauth2-proxy: {expected_missing}.'
    with pytest.raises(SpecValidationError, match=re.escape(expected)):
        spec.validate()

@pytest.mark.parametrize(
    "spec, raise_exception, msg",
    [
        # Valid retention_time values (valid units: 'y', 'w', 'd', 'h', 'm', 's')
        (PrometheusSpec(retention_time='1y'), False, ''),
        (PrometheusSpec(retention_time=' 10w '), False, ''),
        (PrometheusSpec(retention_time=' 1348d'), False, ''),
        (PrometheusSpec(retention_time='2000h '), False, ''),
        (PrometheusSpec(retention_time='173847m'), False, ''),
        (PrometheusSpec(retention_time='200s'), False, ''),
        (PrometheusSpec(retention_time='  '), False, ''),  # default value will be used
        # Invalid retention_time values
        (PrometheusSpec(retention_time='100k'), True, '^Invalid retention time'),     # invalid unit
        (PrometheusSpec(retention_time='10'), True, '^Invalid retention time'),       # no unit
        (PrometheusSpec(retention_time='100.00y'), True, '^Invalid retention time'),  # invalid value and valid unit
        (PrometheusSpec(retention_time='100.00k'), True, '^Invalid retention time'),  # invalid value and invalid unit
        (PrometheusSpec(retention_time='---'), True, '^Invalid retention time'),      # invalid value

        # Valid retention_size values (valid units: 'B', 'KB', 'MB', 'GB', 'TB', 'PB', 'EB')
        (PrometheusSpec(retention_size='123456789B'), False, ''),
        (PrometheusSpec(retention_size=' 200KB'), False, ''),
        (PrometheusSpec(retention_size='99999MB '), False, ''),
        (PrometheusSpec(retention_size=' 10GB '), False, ''),
        (PrometheusSpec(retention_size='100TB'), False, ''),
        (PrometheusSpec(retention_size='500PB'), False, ''),
        (PrometheusSpec(retention_size='200EB'), False, ''),
        (PrometheusSpec(retention_size='  '), False, ''),  # default value will be used

        # Invalid retention_size values
        (PrometheusSpec(retention_size='100b'), True, '^Invalid retention size'),      # invalid unit (case sensitive)
        (PrometheusSpec(retention_size='333kb'), True, '^Invalid retention size'),     # invalid unit (case sensitive)
        (PrometheusSpec(retention_size='2000'), True, '^Invalid retention size'),      # no unit
        (PrometheusSpec(retention_size='200.00PB'), True, '^Invalid retention size'),  # invalid value and valid unit
        (PrometheusSpec(retention_size='400.B'), True, '^Invalid retention size'),     # invalid value and invalid unit
        (PrometheusSpec(retention_size='10.000s'), True, '^Invalid retention size'),   # invalid value and invalid unit
        (PrometheusSpec(retention_size='...'), True, '^Invalid retention size'),       # invalid value

        # valid retention_size and valid retention_time
        (PrometheusSpec(retention_time='1y', retention_size='100GB'), False, ''),
        # invalid retention_time and valid retention_size
        (PrometheusSpec(retention_time='1j', retention_size='100GB'), True, '^Invalid retention time'),
        # valid retention_time and invalid retention_size
        (PrometheusSpec(retention_time='1y', retention_size='100gb'), True, '^Invalid retention size'),
        # valid retention_time and invalid retention_size
        (PrometheusSpec(retention_time='1y', retention_size='100gb'), True, '^Invalid retention size'),
        # invalid retention_time and invalid retention_size
        (PrometheusSpec(retention_time='1i', retention_size='100gb'), True, '^Invalid retention time'),
    ])
def test_apply_prometheus(spec: PrometheusSpec, raise_exception: bool, msg: str):
    if raise_exception:
        with pytest.raises(SpecValidationError, match=msg):
                spec.validate()
    else:
        spec.validate()

@pytest.mark.parametrize(
    "test_input,expected",
    [
        ('', "PlacementSpec()"),
        ("count:2", "PlacementSpec(count=2)"),
        ("3", "PlacementSpec(count=3)"),
        ("host1 host2", "PlacementSpec(hosts=[HostPlacementSpec(hostname='host1', network='', name=''), HostPlacementSpec(hostname='host2', network='', name='')])"),
        ("host1;host2", "PlacementSpec(hosts=[HostPlacementSpec(hostname='host1', network='', name=''), HostPlacementSpec(hostname='host2', network='', name='')])"),
        ("host1,host2", "PlacementSpec(hosts=[HostPlacementSpec(hostname='host1', network='', name=''), HostPlacementSpec(hostname='host2', network='', name='')])"),
        ("host1 host2=b", "PlacementSpec(hosts=[HostPlacementSpec(hostname='host1', network='', name=''), HostPlacementSpec(hostname='host2', network='', name='b')])"),
        ("host1=a host2=b", "PlacementSpec(hosts=[HostPlacementSpec(hostname='host1', network='', name='a'), HostPlacementSpec(hostname='host2', network='', name='b')])"),
        ("host1:1.2.3.4=a host2:1.2.3.5=b", "PlacementSpec(hosts=[HostPlacementSpec(hostname='host1', network='1.2.3.4', name='a'), HostPlacementSpec(hostname='host2', network='1.2.3.5', name='b')])"),
        ("myhost:[v1:10.1.1.10:6789]", "PlacementSpec(hosts=[HostPlacementSpec(hostname='myhost', network='[v1:10.1.1.10:6789]', name='')])"),
        ('2 host1 host2', "PlacementSpec(count=2, hosts=[HostPlacementSpec(hostname='host1', network='', name=''), HostPlacementSpec(hostname='host2', network='', name='')])"),
        ('label:foo', "PlacementSpec(label='foo')"),
        ('3 label:foo', "PlacementSpec(count=3, label='foo')"),
        ('*', "PlacementSpec(host_pattern=HostPattern(pattern='*', pattern_type=PatternType.fnmatch))"),
        ('3 data[1-3]', "PlacementSpec(count=3, host_pattern=HostPattern(pattern='data[1-3]', pattern_type=PatternType.fnmatch))"),
        ('3 data?', "PlacementSpec(count=3, host_pattern=HostPattern(pattern='data?', pattern_type=PatternType.fnmatch))"),
        ('3 data*', "PlacementSpec(count=3, host_pattern=HostPattern(pattern='data*', pattern_type=PatternType.fnmatch))"),
        ("count-per-host:4 label:foo", "PlacementSpec(count_per_host=4, label='foo')"),
        ('regex:Foo[0-9]|Bar[0-9]', "PlacementSpec(host_pattern=HostPattern(pattern='Foo[0-9]|Bar[0-9]', pattern_type=PatternType.regex))"),
        ('3 regex:Foo[0-9]|Bar[0-9]', "PlacementSpec(count=3, host_pattern=HostPattern(pattern='Foo[0-9]|Bar[0-9]', pattern_type=PatternType.regex))"),
    ])
def test_parse_placement_specs(test_input, expected):
    ret = PlacementSpec.from_string(test_input)
    assert str(ret) == expected
    assert PlacementSpec.from_string(ret.pretty_str()) == ret, f'"{ret.pretty_str()}" != "{test_input}"'

@pytest.mark.parametrize(
    "test_input",
    [
        ("host=a host*"),
        ("host=a label:wrong"),
        ("host? host*"),
        ("host? regex:host*"),
        ("regex:host? host*"),
        ("regex:host? regex:host*"),
        ('host=a count-per-host:0'),
        ('host=a count-per-host:-10'),
        ('count:2 count-per-host:1'),
        ('host1=a host2=b count-per-host:2'),
        ('host1:10/8 count-per-host:2'),
        ('count-per-host:2'),
    ]
)
def test_parse_placement_specs_raises(test_input):
    with pytest.raises(SpecValidationError):
        PlacementSpec.from_string(test_input)

@pytest.mark.parametrize("test_input",
                         # wrong subnet
                         [("myhost:1.1.1.1/24"),
                          # wrong ip format
                          ("myhost:1"),
                          ])
def test_parse_host_placement_specs_raises_wrong_format(test_input):
    with pytest.raises(ValueError):
        HostPlacementSpec.parse(test_input)


@pytest.mark.parametrize(
    "p,hosts,size",
    [
        (
            PlacementSpec(count=3),
            ['host1', 'host2', 'host3', 'host4', 'host5'],
            3
        ),
        (
            PlacementSpec(host_pattern='*'),
            ['host1', 'host2', 'host3', 'host4', 'host5'],
            5
        ),
        (
            PlacementSpec(count_per_host=2, host_pattern='*'),
            ['host1', 'host2', 'host3', 'host4', 'host5'],
            10
        ),
        (
            PlacementSpec(host_pattern='foo*'),
            ['foo1', 'foo2', 'bar1', 'bar2'],
            2
        ),
        (
            PlacementSpec(count_per_host=2, host_pattern='foo*'),
            ['foo1', 'foo2', 'bar1', 'bar2'],
            4
        ),
    ])
def test_placement_target_size(p, hosts, size):
    assert p.get_target_count(
        [HostPlacementSpec(n, '', '') for n in hosts]
    ) == size


def _get_dict_spec(s_type, s_id):
    dict_spec = {
        "service_id": s_id,
        "service_type": s_type,
        "placement":
            dict(hosts=["host1:1.1.1.1"])
    }
    if s_type == 'nfs':
        pass
    elif s_type == 'iscsi':
        dict_spec['pool'] = 'pool'
        dict_spec['api_user'] = 'api_user'
        dict_spec['api_password'] = 'api_password'
    elif s_type == 'osd':
        dict_spec['spec'] = {
            'data_devices': {
                'all': True
            }
        }
    elif s_type == 'rgw':
        dict_spec['rgw_realm'] = 'realm'
        dict_spec['rgw_zone'] = 'zone'

    return dict_spec


@pytest.mark.parametrize(
    "s_type,o_spec,s_id",
    [
        ("mgr", ServiceSpec, 'test'),
        ("mon", ServiceSpec, 'test'),
        ("mds", ServiceSpec, 'test'),
        ("rgw", RGWSpec, 'realm.zone'),
        ("nfs", NFSServiceSpec, 'test'),
        ("iscsi", IscsiServiceSpec, 'test'),
        ("osd", DriveGroupSpec, 'test'),
    ])
def test_servicespec_map_test(s_type, o_spec, s_id):
    spec = ServiceSpec.from_json(_get_dict_spec(s_type, s_id))
    assert isinstance(spec, o_spec)
    assert isinstance(spec.placement, PlacementSpec)
    assert isinstance(spec.placement.hosts[0], HostPlacementSpec)
    assert spec.placement.hosts[0].hostname == 'host1'
    assert spec.placement.hosts[0].network == '1.1.1.1'
    assert spec.placement.hosts[0].name == ''
    assert spec.validate() is None
    ServiceSpec.from_json(spec.to_json())


@pytest.mark.parametrize(
    "realm, zone, frontend_type, raise_exception, msg",
    [
        ('realm', 'zone1', 'beast', False, ''),
        ('realm', 'zone2', 'civetweb', False, ''),
        ('realm', None, 'beast', True, 'Cannot add RGW: Realm specified but no zone specified'),
        (None, 'zone1', 'beast', True, 'Cannot add RGW: Zone specified but no realm specified'),
        ('realm', 'zone', 'invalid-beast', True, '^Invalid rgw_frontend_type value'),
        ('realm', 'zone', 'invalid-civetweb', True, '^Invalid rgw_frontend_type value'),
    ])
def test_rgw_servicespec_parse(realm, zone, frontend_type, raise_exception, msg):
    spec = RGWSpec(service_id='foo',
                   rgw_realm=realm,
                   rgw_zone=zone,
                   rgw_frontend_type=frontend_type)
    if raise_exception:
        with pytest.raises(SpecValidationError, match=msg):
            spec.validate()
    else:
        spec.validate()


RGW_FRONTEND_TEST_CERT = """-----BEGIN CERTIFICATE-----\nMIICxjCCAa4CEQDIZSujNBlKaLJzmvntjukjMA0GCSqGSIb3DQEBDQUAMCExDTAL\nBgNVBAoMBENlcGgxEDAOBgNVBAMMB2NlcGhhZG0wHhcNMjIwNzEzMTE0NzA3WhcN\nMzIwNzEwMTE0NzA3WjAhMQ0wCwYDVQQKDARDZXBoMRAwDgYDVQQDDAdjZXBoYWRt\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAyyMe4DMA+MeYK7BHZMHB\nq7zjliEOcNgxomjU8qbf5USF7Mqrf6+/87XWqj4pCyAW8x0WXEr6A56a+cmBVmt+\nqtWDzl020aoId6lL5EgLLn6/kMDCCJLq++Lg9cEofMSvcZh+lY2f+1p+C+00xent\nrLXvXGOilAZWaQfojT2BpRnNWWIFbpFwlcKrlg2G0cFjV5c1m6a0wpsQ9JHOieq0\nSvwCixajwq3CwAYuuiU1wjI4oJO4Io1+g8yB3nH2Mo/25SApCxMXuXh4kHLQr/T4\n4hqisvG4uJYgKMcSIrWj5o25mclByGi1UI/kZkCUES94i7Z/3ihx4Bad0AMs/9tw\nFwIDAQABMA0GCSqGSIb3DQEBDQUAA4IBAQAf+pwz7Gd7mDwU2LY0TQXsK6/8KGzh\nHuX+ErOb8h5cOAbvCnHjyJFWf6gCITG98k9nxU9NToG0WYuNm/max1y/54f0dtxZ\npUo6KSNl3w6iYCfGOeUIj8isi06xMmeTgMNzv8DYhDt+P2igN6LenqWTVztogkiV\nxQ5ZJFFLEw4sN0CXnrZX3t5ruakxLXLTLKeE0I91YJvjClSBGkVJq26wOKQNHMhx\npWxeydQ5EgPZY+Aviz5Dnxe8aB7oSSovpXByzxURSabOuCK21awW5WJCGNpmqhWK\nZzACBDEstccj57c4OGV0eayHJRsluVr2e9NHRINZA3qdB37e6gsI1xHo\n-----END CERTIFICATE-----\n"""

RGW_FRONTEND_TEST_KEY = """-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDLIx7gMwD4x5gr\nsEdkwcGrvOOWIQ5w2DGiaNTypt/lRIXsyqt/r7/ztdaqPikLIBbzHRZcSvoDnpr5\nyYFWa36q1YPOXTbRqgh3qUvkSAsufr+QwMIIkur74uD1wSh8xK9xmH6VjZ/7Wn4L\n7TTF6e2ste9cY6KUBlZpB+iNPYGlGc1ZYgVukXCVwquWDYbRwWNXlzWbprTCmxD0\nkc6J6rRK/AKLFqPCrcLABi66JTXCMjigk7gijX6DzIHecfYyj/blICkLExe5eHiQ\nctCv9PjiGqKy8bi4liAoxxIitaPmjbmZyUHIaLVQj+RmQJQRL3iLtn/eKHHgFp3Q\nAyz/23AXAgMBAAECggEAVoTB3Mm8azlPlaQB9GcV3tiXslSn+uYJ1duCf0sV52dV\nBzKW8s5fGiTjpiTNhGCJhchowqxoaew+o47wmGc2TvqbpeRLuecKrjScD0GkCYyQ\neM2wlshEbz4FhIZdgS6gbuh9WaM1dW/oaZoBNR5aTYo7xYTmNNeyLA/jO2zr7+4W\n5yES1lMSBXpKk7bDGKYY4bsX2b5RLr2Grh2u2bp7hoLABCEvuu8tSQdWXLEXWpXo\njwmV3hc6tabypIa0mj2Dmn2Dmt1ppSO0AZWG/WAizN3f4Z0r/u9HnbVrVmh0IEDw\n3uf2LP5o3msG9qKCbzv3lMgt9mMr70HOKnJ8ohMSKQKBgQDLkNb+0nr152HU9AeJ\nvdz8BeMxcwxCG77iwZphZ1HprmYKvvXgedqWtS6FRU+nV6UuQoPUbQxJBQzrN1Qv\nwKSlOAPCrTJgNgF/RbfxZTrIgCPuK2KM8I89VZv92TSGi362oQA4MazXC8RAWjoJ\nSu1/PHzK3aXOfVNSLrOWvIYeZQKBgQD/dgT6RUXKg0UhmXj7ExevV+c7oOJTDlMl\nvLngrmbjRgPO9VxLnZQGdyaBJeRngU/UXfNgajT/MU8B5fSKInnTMawv/tW7634B\nw3v6n5kNIMIjJmENRsXBVMllDTkT9S7ApV+VoGnXRccbTiDapBThSGd0wri/CuwK\nNWK1YFOeywKBgEDyI/XG114PBUJ43NLQVWm+wx5qszWAPqV/2S5MVXD1qC6zgCSv\nG9NLWN1CIMimCNg6dm7Wn73IM7fzvhNCJgVkWqbItTLG6DFf3/DPODLx1wTMqLOI\nqFqMLqmNm9l1Nec0dKp5BsjRQzq4zp1aX21hsfrTPmwjxeqJZdioqy2VAoGAXR5X\nCCdSHlSlUW8RE2xNOOQw7KJjfWT+WAYoN0c7R+MQplL31rRU7dpm1bLLRBN11vJ8\nMYvlT5RYuVdqQSP6BkrX+hLJNBvOLbRlL+EXOBrVyVxHCkDe+u7+DnC4epbn+N8P\nLYpwqkDMKB7diPVAizIKTBxinXjMu5fkKDs5n+sCgYBbZheYKk5M0sIxiDfZuXGB\nkf4mJdEkTI1KUGRdCwO/O7hXbroGoUVJTwqBLi1tKqLLarwCITje2T200BYOzj82\nqwRkCXGtXPKnxYEEUOiFx9OeDrzsZV00cxsEnX0Zdj+PucQ/J3Cvd0dWUspJfLHJ\n39gnaegswnz9KMQAvzKFdg==\n-----END PRIVATE KEY-----\n"""

RGW_FRONTEND_ENCRYPTED_KEY = """-----BEGIN ENCRYPTED PRIVATE KEY-----\nMIIB\n-----END ENCRYPTED PRIVATE KEY-----\n"""


def _rgw_frontend_ssl_certificate_spec(pem):
    return {
        'service_type': 'rgw',
        'service_id': 'foo',
        'spec': {
            'ssl': True,
            'rgw_frontend_ssl_certificate': pem,
        },
    }


def test_rgw_frontend_ssl_certificate_combined_pem_is_split_by_validate():
    spec = ServiceSpec.from_json(_rgw_frontend_ssl_certificate_spec(
        RGW_FRONTEND_TEST_KEY + RGW_FRONTEND_TEST_CERT
    ))

    assert spec.certificate_source == CertificateSource.INLINE.value
    assert spec.rgw_frontend_ssl_certificate is None
    assert spec.ssl_cert == RGW_FRONTEND_TEST_CERT
    assert spec.ssl_key == RGW_FRONTEND_TEST_KEY


def test_rgw_frontend_ssl_certificate_chain_without_key_is_left_unchanged():
    pem = RGW_FRONTEND_TEST_CERT + RGW_FRONTEND_TEST_CERT

    spec = ServiceSpec.from_json(_rgw_frontend_ssl_certificate_spec(pem))

    assert spec.rgw_frontend_ssl_certificate == pem
    assert spec.ssl_cert is None
    assert spec.ssl_key is None


def test_rgw_frontend_ssl_certificate_parser_error_is_left_unchanged():
    pem = RGW_FRONTEND_ENCRYPTED_KEY + RGW_FRONTEND_TEST_CERT

    spec = ServiceSpec.from_json(_rgw_frontend_ssl_certificate_spec(pem))

    assert spec.rgw_frontend_ssl_certificate == pem
    assert spec.ssl_cert is None
    assert spec.ssl_key is None


@pytest.mark.parametrize(
    "enabled, interval, timeout, raise_exception, msg",
    [
        (False, 3600, 300, False, ''),
        (True, 3600, 300, False, ''),
        (True, 60, 30, False, ''),
        (True, 30, 300, True, 'metrics_push_interval must be at least 60 seconds'),
        (True, 3600, 10, True, 'metrics_push_timeout must be at least 30 seconds'),
    ])
def test_rgw_metrics_push_validation(enabled, interval, timeout, raise_exception, msg):
    spec = RGWSpec(service_id='foo',
                   rgw_realm='realm',
                   rgw_zone='zone',
                   metrics_push_enabled=enabled,
                   metrics_push_interval=interval,
                   metrics_push_timeout=timeout)
    if raise_exception:
        with pytest.raises(SpecValidationError, match=msg):
            spec.validate()
    else:
        spec.validate()


def test_rgw_metrics_push_json_roundtrip():
    spec = RGWSpec(service_id='foo',
                   rgw_realm='realm',
                   rgw_zone='zone',
                   metrics_push_enabled=True,
                   metrics_push_interval=1800,
                   metrics_push_timeout=120)
    spec_json = spec.to_json()
    restored = ServiceSpec.from_json(spec_json)
    assert isinstance(restored, RGWSpec)
    assert restored.metrics_push_enabled is True
    assert restored.metrics_push_interval == 1800
    assert restored.metrics_push_timeout == 120


def test_osd_unmanaged():
    osd_spec = {"placement": {"host_pattern": "*"},
                "service_id": "all-available-devices",
                "service_name": "osd.all-available-devices",
                "service_type": "osd",
                "spec": {"data_devices": {"all": True}, "filter_logic": "AND", "objectstore": "bluestore"},
                "unmanaged": True}

    dg_spec = ServiceSpec.from_json(osd_spec)
    assert dg_spec.unmanaged == True


def test_node_proxy_unmanaged():
    node_proxy_spec = {"placement": {"host_pattern": "*"},
                       "service_name": "node-proxy",
                       "service_type": "node-proxy",
                       "unmanaged": True}

    spec = ServiceSpec.from_json(node_proxy_spec)
    assert isinstance(spec, NodeProxySpec)
    assert spec.unmanaged is True
    ServiceSpec.from_json(spec.to_json())


@pytest.mark.parametrize("y",
"""service_type: crash
service_name: crash
placement:
  host_pattern: '*'
---
service_type: crash
service_name: crash
placement:
  host_pattern: '*'
unmanaged: true
---
service_type: crash
service_name: crash
placement:
  host_pattern:
    pattern: Foo[0-9]|Bar[0-9]
    pattern_type: regex
---
service_type: rgw
service_id: default-rgw-realm.eu-central-1.1
service_name: rgw.default-rgw-realm.eu-central-1.1
placement:
  hosts:
  - ceph-001
networks:
- 10.0.0.0/8
- 192.168.0.0/16
spec:
  certificate_source: cephadm-signed
  rgw_exit_timeout_secs: 60
  rgw_frontend_type: civetweb
  rgw_realm: default-rgw-realm
  rgw_zone: eu-central-1
---
service_type: osd
service_id: osd_spec_default
service_name: osd.osd_spec_default
placement:
  host_pattern: '*'
spec:
  data_devices:
    model: MC-55-44-XZ
  db_devices:
    model: SSD-123-foo
  filter_logic: AND
  objectstore: bluestore
  wal_devices:
    model: NVME-QQQQ-987
  termination_grace_period_seconds: 30
  osd_type: classic
---
service_type: osd
service_id: osd_spec_seastore
service_name: osd.osd_spec_seastore
placement:
  host_pattern: '*'
spec:
  data_devices:
    model: MC-55-44-XZ
  filter_logic: AND
  objectstore: seastore
  termination_grace_period_seconds: 30
  osd_type: crimson
---
service_type: alertmanager
service_name: alertmanager
spec:
  certificate_source: cephadm-signed
  port: 1234
  ssl: true
  user_data:
    default_webhook_urls:
    - foo
---
service_type: grafana
service_name: grafana
spec:
  anonymous_access: true
  certificate_source: cephadm-signed
  port: 1234
  protocol: https
  ssl: true
---
service_type: grafana
service_name: grafana
spec:
  anonymous_access: true
  certificate_source: cephadm-signed
  initial_admin_password: secure
  port: 1234
  protocol: https
  ssl: true
---
service_type: ingress
service_id: rgw.foo
service_name: ingress.rgw.foo
placement:
  hosts:
  - host1
  - host2
  - host3
spec:
  backend_service: rgw.foo
  certificate_source: cephadm-signed
  first_virtual_router_id: 50
  frontend_port: 8080
  haproxy_log_level: info
  haproxy_log_target: journald
  monitor_cert_source: reuse_service_cert
  monitor_port: 8081
  virtual_ip: 192.168.20.1/24
---
service_type: nfs
service_id: mynfs
service_name: nfs.mynfs
spec:
  idmap_conf:
    general:
      local-realms: domain.org
    mapping:
      nobody-group: nfsnobody
      nobody-user: nfsnobody
  objecter_dispatch_to_session_strand: true
  port: 1234
---
service_type: iscsi
service_id: iscsi
service_name: iscsi.iscsi
networks:
- ::0/8
spec:
  api_password: admin
  api_port: 5000
  api_user: admin
  certificate_source: cephadm-signed
  pool: pool
  trusted_ip_list:
  - ::1
  - ::2
---
service_type: container
service_id: hello-world
service_name: container.hello-world
spec:
  args:
  - --foo
  bind_mounts:
  - - type=bind
    - source=lib/modules
    - destination=/lib/modules
    - ro=true
  dirs:
  - foo
  - bar
  entrypoint: /usr/bin/bash
  envs:
  - FOO=0815
  files:
    bar.conf:
    - foo
    - bar
    foo.conf: 'foo

      bar'
  gid: 2000
  image: docker.io/library/hello-world:latest
  ports:
  - 8080
  - 8443
  uid: 1000
  volume_mounts:
    foo: /foo
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_community: public
  snmp_destination: 192.168.1.42:162
  snmp_version: V2c
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  auth_protocol: MD5
  credentials:
    snmp_v3_auth_password: mypassword
    snmp_v3_auth_username: myuser
  engine_id: 8000C53F00000000
  port: 9464
  snmp_destination: 192.168.1.42:162
  snmp_version: V3
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_password: mypassword
    snmp_v3_auth_username: myuser
    snmp_v3_priv_password: mysecret
  engine_id: 8000C53F00000000
  privacy_protocol: AES
  snmp_destination: 192.168.1.42:162
  snmp_version: V3
---
service_type: grafana
service_name: grafana
placement:
  count: 1
spec:
  anonymous_access: false
  certificate_source: cephadm-signed
  initial_admin_password: password
  protocol: https
  ssl: true
""".split('---\n'))
def test_yaml(y):
    data = yaml.safe_load(y)
    obj = ServiceSpec.from_json(data)

    obj_dict = obj.to_json()
    for key in ['data_devices', 'db_devices', 'wal_devices']:
        if key in obj_dict.get('spec', {}):
            obj_dict['spec'][key] = data['spec'][key]

    assert obj_dict == data

def test_alertmanager_spec_1():
    spec = AlertManagerSpec()
    assert spec.service_type == 'alertmanager'
    assert isinstance(spec.user_data, dict)
    assert len(spec.user_data.keys()) == 0
    assert spec.get_port_start() == [9093, 9094]


@pytest.mark.parametrize("spec_args,expected", [
    ({}, [443]),                              # ssl defaults to True
    ({'ssl': True}, [443]),
    ({'ssl': False}, [80]),
    ({'ssl': True, 'port': 9876}, [9876]),
    ({'ssl': False, 'port': 8080}, [8080]),
])
def test_mgmt_gateway_default_port(spec_args, expected):
    # the port cephadm records, checks and opens must be the one nginx
    # listens on: 80 without TLS, 443 with it, unless a port is given
    spec = MgmtGatewaySpec(**spec_args)
    assert spec.get_port_start() == expected


def test_alertmanager_spec_2():
    spec = AlertManagerSpec(user_data={'default_webhook_urls': ['foo']})
    assert isinstance(spec.user_data, dict)
    assert 'default_webhook_urls' in spec.user_data.keys()


def test_nfs_spec_rdma_default():
    """NFS spec without RDMA: enable_rdma is False, get_port_start returns 2 ports."""
    spec = NFSServiceSpec(service_id='mynfs', placement=PlacementSpec(count=1))
    assert spec.enable_rdma is False
    assert spec.rdma_port is None
    assert spec.get_port_start() == [2049, 9587, 31311]
    assert spec.get_colocation_port_fields() == ['data_port', 'monitoring_port', 'cluster_qos_port']


def test_nfs_spec_kmip_host_list_normalization():
    """kmip_host_list accepts strings and dicts, normalizing strings to {'addr': ...}."""
    spec = NFSServiceSpec(
        service_id='mynfs',
        kmip_host_list=['kmip.example.com', {'addr': 'kmip2.example.com', 'port': 5696}],
    )
    assert spec.kmip_host_list == [
        {'addr': 'kmip.example.com'},
        {'addr': 'kmip2.example.com', 'port': 5696},
    ]


@pytest.mark.parametrize('kmip_host_list', [
    {'addr': 'kmip.example.com'},  # mapping, not a list
    'kmip.example.com',            # bare string
    5696,                          # not iterable at all
])
def test_nfs_spec_kmip_host_list_must_be_a_list(kmip_host_list):
    """Non-list kmip_host_list values are rejected instead of being mangled."""
    with pytest.raises(SpecValidationError, match='kmip_host_list must be a list'):
        NFSServiceSpec(service_id='mynfs', kmip_host_list=kmip_host_list)


def test_nfs_spec_kmip_host_list_invalid_element():
    """List elements that are neither a string nor a dict are rejected."""
    with pytest.raises(SpecValidationError, match='kmip_host_list contains an invalid element'):
        NFSServiceSpec(service_id='mynfs', kmip_host_list=[5696])


def _kmip_spec(kmip_host):
    return NFSServiceSpec(
        service_id='mynfs',
        kmip_cert='cert',
        kmip_key='key',
        kmip_ca_cert='ca',
        kmip_host_list=[kmip_host],
    )


@pytest.mark.parametrize('port', [1, 5696, 65535])
def test_nfs_spec_kmip_host_port_valid(port):
    """Ports within the 1..65535 range are accepted."""
    _kmip_spec({'addr': 'kmip.example.com', 'port': port}).validate()


@pytest.mark.parametrize('port,error_match', [
    (0, 'Must be between 1 and 65535'),
    (-1, 'Must be between 1 and 65535'),
    (65536, 'Must be between 1 and 65535'),
    (True, 'Provided port is not valid'),
    ('5696', 'Provided port is not valid'),
    (5696.0, 'Provided port is not valid'),
])
def test_nfs_spec_kmip_host_port_invalid(port, error_match):
    """Out of range ports, booleans and non-int ports are rejected."""
    with pytest.raises(SpecValidationError, match=error_match):
        _kmip_spec({'addr': 'kmip.example.com', 'port': port}).validate()


def test_nfs_spec_rdma_enabled():
    """NFS spec with enable_rdma: get_port_start returns 3 ports, default rdma_port 20049."""
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=1),
        enable_rdma=True,
    )
    assert spec.enable_rdma is True
    assert spec.rdma_port is None
    assert spec.get_port_start() == [2049, 9587, 31311, 20049]
    assert spec.get_colocation_port_fields() == ['data_port', 'monitoring_port', 'cluster_qos_port', 'rdma_port']


def test_nfs_spec_rdma_custom_port():
    """NFS spec with enable_rdma and custom rdma_port."""
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=1),
        port=3049,
        monitoring_port=9588,
        enable_rdma=True,
        rdma_port=20050,
    )
    assert spec.enable_rdma is True
    assert spec.rdma_port == 20050
    assert spec.get_port_start() == [3049, 9588, 31311, 20050]


def test_nfs_spec_from_json_rdma():
    """NFS spec enable_rdma and rdma_port roundtrip via from_json/to_json."""
    data = {
        'service_id': 'mynfs',
        'service_type': 'nfs',
        'placement': {'count': 1},
        'spec': {
            'enable_rdma': True,
            'rdma_port': 1234,
        },
    }
    spec = NFSServiceSpec.from_json(data)
    assert spec.enable_rdma is True
    assert spec.rdma_port == 1234
    out = spec.to_json()
    assert out.get('spec', {}).get('enable_rdma') is True
    assert out.get('spec', {}).get('rdma_port') == 1234


def test_nfs_spec_client_object_cache_from_json_roundtrip():
    """Object-cache fields roundtrip via from_json/to_json, preserving size strings."""
    data = {
        'service_id': 'mynfs',
        'service_type': 'nfs',
        'placement': {'count': 1},
        'spec': {
            'enable_client_object_cache': True,
            'client_object_cache_size': '1MiB',
            'client_object_cache_max_dirty': '512KiB',
        },
    }
    spec = NFSServiceSpec.from_json(data)
    assert spec.enable_client_object_cache is True
    assert spec.client_object_cache_size == '1MiB'
    assert spec.client_object_cache_max_dirty == '512KiB'
    out = spec.to_json()
    assert out.get('spec', {}).get('enable_client_object_cache') is True
    assert out.get('spec', {}).get('client_object_cache_size') == '1MiB'
    assert out.get('spec', {}).get('client_object_cache_max_dirty') == '512KiB'


def test_nfs_spec_client_object_cache_size_units():
    """Size fields accept KiB/MB/GiB strings and remain unchanged after validate."""
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=1),
        enable_client_object_cache=True,
        client_object_cache_size='1MiB',
        client_object_cache_max_dirty='512KiB',
    )
    spec.validate()
    assert spec.client_object_cache_size == '1MiB'
    assert spec.client_object_cache_max_dirty == '512KiB'

    data = {
        'service_id': 'mynfs',
        'service_type': 'nfs',
        'placement': {'count': 1},
        'spec': {
            'enable_client_object_cache': True,
            'client_object_cache_size': '100MB',
            'client_object_cache_max_dirty': '0',
        },
    }
    spec = NFSServiceSpec.from_json(data)
    assert spec.client_object_cache_size == '100MB'
    assert spec.client_object_cache_max_dirty == '0'


def test_nfs_spec_client_object_cache_validation():
    """client_object_cache_size/max_dirty must be valid and size > max_dirty."""
    with pytest.raises(SpecValidationError, match="client_object_cache_size"):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            enable_client_object_cache=True,
            client_object_cache_size=-1,
        ).validate()

    with pytest.raises(SpecValidationError, match="client_object_cache_max_dirty"):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            enable_client_object_cache=True,
            client_object_cache_max_dirty=-5,
        ).validate()

    with pytest.raises(SpecValidationError, match="client_object_cache_size"):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            enable_client_object_cache=True,
            client_object_cache_size='not-a-size',
        ).validate()

    with pytest.raises(SpecValidationError, match="must be greater than"):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            enable_client_object_cache=True,
            client_object_cache_size='1MiB',
            client_object_cache_max_dirty='2MiB',
        ).validate()

    with pytest.raises(SpecValidationError, match="must be greater than"):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            enable_client_object_cache=True,
            client_object_cache_size='1MiB',
            client_object_cache_max_dirty='1MiB',
        ).validate()

    # Valid: size greater than max_dirty
    NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=1),
        enable_client_object_cache=True,
        client_object_cache_size='1MiB',
        client_object_cache_max_dirty='512KiB',
    ).validate()


def test_nfs_spec_cephfs_client_log_dir_path():
    """cephfs_client_log_dir must be an absolute path and not '/' when set."""
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=1),
        enable_cephfs_client_log=True,
        cephfs_client_log_dir='/var/log/ceph/custom',
    )
    spec.validate()

    with pytest.raises(SpecValidationError, match='absolute path'):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            enable_cephfs_client_log=True,
            cephfs_client_log_dir='relative/log/dir',
        ).validate()

    with pytest.raises(SpecValidationError, match='filesystem root'):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            enable_cephfs_client_log=True,
            cephfs_client_log_dir='/',
        ).validate()


@pytest.mark.parametrize('log_dir', ['//', '/..', '/tmp/..', '/etc', '/var'])
def test_nfs_spec_cephfs_client_log_dir_rejects_root_aliases(log_dir):
    """Paths that are, escape to, or name a protected system dir are refused."""
    with pytest.raises(SpecValidationError):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            enable_cephfs_client_log=True,
            cephfs_client_log_dir=log_dir,
        ).validate()


@pytest.mark.parametrize('clients_per_pool', [2, 3, 64])
def test_nfs_spec_clients_per_pool_accepted(clients_per_pool):
    """Pool sizes within the range NFS-Ganesha supports are accepted."""
    NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=1),
        clients_per_pool=clients_per_pool,
    ).validate()


@pytest.mark.parametrize('clients_per_pool', [-1, 0, 1, 65, 1000])
def test_nfs_spec_clients_per_pool_out_of_range(clients_per_pool):
    """Ganesha rejects pools outside 2..64, so the spec must not accept them."""
    with pytest.raises(SpecValidationError, match='clients_per_pool'):
        NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=1),
            clients_per_pool=clients_per_pool,
        ).validate()

def test_nfs_spec_tsm_default():
    """NFS spec without TSM: enable_tsm is False."""
    spec = NFSServiceSpec(service_id='mynfs', placement=PlacementSpec(count=1))
    assert spec.enable_tsm is False
    assert spec.tsm_port is None
    assert spec.get_port_start() == [2049, 9587, 31311]
    assert spec.get_colocation_port_fields() == ['data_port', 'monitoring_port', 'cluster_qos_port']


def test_nfs_spec_tsm_enabled():
    """NFS spec with enable_tsm: get_port_start returns 4 ports, default tsm_port 36369."""
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=1),
        enable_tsm=True,
    )
    assert spec.enable_tsm is True
    assert spec.tsm_port is None
    assert spec.get_port_start() == [2049, 9587, 31311, 36369]
    assert spec.get_colocation_port_fields() == ['data_port', 'monitoring_port', 'cluster_qos_port', 'tsm_port']


def test_nfs_spec_tsm_custom_port():
    """NFS spec with enable_tsm and custom tsm_port."""
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=1),
        enable_tsm=True,
        tsm_port=40000,
    )
    assert spec.enable_tsm is True
    assert spec.tsm_port == 40000
    assert spec.get_port_start() == [2049, 9587, 31311, 40000]
    assert spec.get_colocation_port_fields() == ['data_port', 'monitoring_port', 'cluster_qos_port', 'tsm_port']
    

def test_nfs_spec_colocation_with_tsm_and_rdma():
    """NFS spec with both TSM and RDMA colocation."""
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=3),
        enable_tsm=True,
        enable_rdma=True,
        colocation_ports=[
            {'data_port': 3049, 'monitoring_port': 9597, 'cluster_qos_port': 31312, 'tsm_port': 36370, 'rdma_port': 20050},
            {'data_port': 4049, 'monitoring_port': 9607, 'cluster_qos_port': 31313, 'tsm_port': 36371, 'rdma_port': 20051},
        ]
    )
    assert spec.enable_tsm is True
    assert spec.enable_rdma is True
    assert spec.get_colocation_port_fields() == ['data_port', 'monitoring_port', 'cluster_qos_port', 'rdma_port', 'tsm_port']

def test_nfs_spec_from_json_tsm():
    """NFS spec enable_tsm and tsm_port roundtrip via from_json/to_json."""
    data = {
        'service_id': 'mynfs',
        'service_type': 'nfs',
        'placement': {'count': 1},
        'spec': {
            'enable_tsm': True,
            'tsm_port': 40000,
        },
    }
    spec = NFSServiceSpec.from_json(data)
    assert spec.enable_tsm is True
    assert spec.tsm_port == 40000
    out = spec.to_json()
    assert out.get('spec', {}).get('enable_tsm') is True
    assert out.get('spec', {}).get('tsm_port') == 40000


def test_nfs_spec_tsm_multi_active_count_rejected():
    with pytest.raises(SpecValidationError, match='Multi-active is not supported along with tsm'):
        NFSServiceSpec(
            service_id='cephfs-nfs',
            placement=PlacementSpec(count=2, hosts=['grim063', 'grim062']),
            port=3333,
            enable_haproxy_protocol=True,
            enable_tsm=True,
            tsm_port=36377,
        ).validate()


def test_repr():
    val = """ServiceSpec.from_json(yaml.safe_load('''service_type: crash
service_name: crash
placement:
  count: 42
'''))"""
    obj = eval(val)
    assert obj.service_type == 'crash'
    assert val == repr(obj)

@pytest.mark.parametrize("spec1, spec2, eq",
                         [
                             (
                                     ServiceSpec(
                                         service_type='mon'
                                     ),
                                     ServiceSpec(
                                         service_type='mon'
                                     ),
                                     True
                             ),
                             (
                                     ServiceSpec(
                                         service_type='mon'
                                     ),
                                     ServiceSpec(
                                         service_type='mon',
                                         service_id='foo'
                                     ),
                                     True
                             ),
                             # Add service_type='mgr'
                             (
                                     ServiceSpec(
                                         service_type='osd'
                                     ),
                                     ServiceSpec(
                                         service_type='osd',
                                     ),
                                     True
                             ),
                             (
                                     ServiceSpec(
                                         service_type='osd'
                                     ),
                                     DriveGroupSpec(),
                                     True
                             ),
                             (
                                     ServiceSpec(
                                         service_type='osd'
                                     ),
                                     ServiceSpec(
                                         service_type='osd',
                                         service_id='foo',
                                     ),
                                     False
                             ),
                             (
                                     ServiceSpec(
                                         service_type='rgw',
                                         service_id='foo',
                                     ),
                                     RGWSpec(service_id='foo'),
                                     True
                             ),
                         ])
def test_spec_hash_eq(spec1: ServiceSpec,
                      spec2: ServiceSpec,
                      eq: bool):

    assert (spec1 == spec2) is eq

@pytest.mark.parametrize(
    "s_type,s_id,s_name",
    [
        ('mgr', 's_id', 'mgr'),
        ('mon', 's_id', 'mon'),
        ('mds', 's_id', 'mds.s_id'),
        ('rgw', 's_id', 'rgw.s_id'),
        ('nfs', 's_id', 'nfs.s_id'),
        ('iscsi', 's_id', 'iscsi.s_id'),
        ('osd', 's_id', 'osd.s_id'),
    ])
def test_service_name(s_type, s_id, s_name):
    spec = ServiceSpec.from_json(_get_dict_spec(s_type, s_id))
    spec.validate()
    assert spec.service_name() == s_name

@pytest.mark.parametrize(
    's_type,s_id',
    [
        ('mds', 's:id'), # MDS service_id cannot contain an invalid char ':'
        ('mds', '1abc'), # MDS service_id cannot start with a numeric digit
        ('mds', ''),     # MDS service_id cannot be empty
        ('rgw', '*s_id'),
        ('nfs', 's/id'),
        ('iscsi', 's@id'),
        ('osd', 's;id'),
    ])

def test_service_id_raises_invalid_char(s_type, s_id):
    with pytest.raises(SpecValidationError):
        spec = ServiceSpec.from_json(_get_dict_spec(s_type, s_id))
        spec.validate()

def test_custom_container_spec():
    spec = CustomContainerSpec(service_id='hello-world',
                               image='docker.io/library/hello-world:latest',
                               entrypoint='/usr/bin/bash',
                               uid=1000,
                               gid=2000,
                               volume_mounts={'foo': '/foo'},
                               args=['--foo'],
                               envs=['FOO=0815'],
                               bind_mounts=[
                                   [
                                       'type=bind',
                                       'source=lib/modules',
                                       'destination=/lib/modules',
                                       'ro=true'
                                   ]
                               ],
                               ports=[8080, 8443],
                               dirs=['foo', 'bar'],
                               files={
                                   'foo.conf': 'foo\nbar',
                                   'bar.conf': ['foo', 'bar']
                               })
    assert spec.service_type == 'container'
    assert spec.entrypoint == '/usr/bin/bash'
    assert spec.uid == 1000
    assert spec.gid == 2000
    assert spec.volume_mounts == {'foo': '/foo'}
    assert spec.args == ['--foo']
    assert spec.envs == ['FOO=0815']
    assert spec.bind_mounts == [
        [
            'type=bind',
            'source=lib/modules',
            'destination=/lib/modules',
            'ro=true'
        ]
    ]
    assert spec.ports == [8080, 8443]
    assert spec.dirs == ['foo', 'bar']
    assert spec.files == {
        'foo.conf': 'foo\nbar',
        'bar.conf': ['foo', 'bar']
    }


def test_custom_container_spec_config_json():
    spec = CustomContainerSpec(service_id='foo', image='foo', dirs=None)
    config_json = spec.config_json()
    for key in ['entrypoint', 'uid', 'gid', 'bind_mounts', 'dirs']:
        assert key not in config_json


def test_ingress_spec():
    yaml_str = """service_type: ingress
service_id: rgw.foo
placement:
  hosts:
    - host1
    - host2
    - host3
spec:
  virtual_ip: 192.168.20.1/24
  backend_service: rgw.foo
  frontend_port: 8080
  monitor_port: 8081
"""
    yaml_file = yaml.safe_load(yaml_str)
    spec = ServiceSpec.from_json(yaml_file)
    assert spec.service_type == "ingress"
    assert spec.service_id == "rgw.foo"
    assert spec.virtual_ip == "192.168.20.1/24"
    assert spec.frontend_port == 8080
    assert spec.monitor_port == 8081


def test_ingress_spec_haproxy_peer_communication_port():
    """NFS ingress reserves peer port 1024 by default; custom value overrides."""
    nfs_ingress = IngressSpec(
        service_type='ingress',
        service_id='nfs.foo',
        backend_service='nfs.foo',
        frontend_port=2049,
        monitor_port=9049,
        virtual_ip='192.168.1.1/24',
    )
    assert nfs_ingress.get_port_start() == [2049, 9049, 1024]

    nfs_custom = IngressSpec(
        service_type='ingress',
        service_id='nfs.foo',
        backend_service='nfs.foo',
        frontend_port=2049,
        monitor_port=9049,
        virtual_ip='192.168.1.1/24',
        haproxy_peer_communication_port=5000,
    )
    assert nfs_custom.get_port_start() == [2049, 9049, 5000]

    rgw_ingress = IngressSpec(
        service_type='ingress',
        service_id='rgw.foo',
        backend_service='rgw.foo',
        frontend_port=8080,
        monitor_port=8081,
        virtual_ip='192.168.1.1/24',
    )
    assert rgw_ingress.get_port_start() == [8080, 8081]

    yaml_str = """service_type: ingress
service_id: nfs.foo
placement:
  hosts:
    - host1
spec:
  virtual_ip: 192.168.20.1/24
  backend_service: nfs.foo
  frontend_port: 2049
  monitor_port: 9049
  haproxy_peer_communication_port: 5000
"""
    loaded = ServiceSpec.from_json(yaml.safe_load(yaml_str))
    assert isinstance(loaded, IngressSpec)
    assert loaded.haproxy_peer_communication_port == 5000
    assert loaded.get_port_start() == [2049, 9049, 5000]


def _make_ingress_spec(**kwargs):
    base = dict(
        service_type='ingress',
        service_id='rgw.foo',
        backend_service='rgw.foo',
        frontend_port=8080,
        monitor_port=8081,
        virtual_ip='192.168.1.1/24',
    )
    base.update(kwargs)
    return IngressSpec(**base)


def test_ingress_haproxy_logging_defaults():
    """Logging is on by default: journald target, info level."""
    spec = _make_ingress_spec()
    spec.validate()
    assert spec.haproxy_log_target == 'journald'
    assert spec.haproxy_log_level == 'info'


def test_ingress_haproxy_logging_normalizes_case():
    """Values are lowercased so they are valid HAProxy tokens."""
    spec = _make_ingress_spec(haproxy_log_target='JournalD', haproxy_log_level='DEBUG')
    spec.validate()
    assert spec.haproxy_log_target == 'journald'
    assert spec.haproxy_log_level == 'debug'


@pytest.mark.parametrize("level", ['debug', 'info', 'notice', 'warning', 'err'])
def test_ingress_haproxy_log_level_accepts_valid(level):
    spec = _make_ingress_spec(haproxy_log_level=level)
    spec.validate()
    assert spec.haproxy_log_level == level


@pytest.mark.parametrize("target", ['journald', 'none'])
def test_ingress_haproxy_log_target_accepts_valid(target):
    spec = _make_ingress_spec(haproxy_log_target=target)
    spec.validate()
    assert spec.haproxy_log_target == target


def test_ingress_haproxy_log_level_rejects_invalid():
    spec = _make_ingress_spec(haproxy_log_level='verbose')
    with pytest.raises(SpecValidationError, match='haproxy_log_level'):
        spec.validate()


def test_ingress_haproxy_log_target_rejects_invalid():
    spec = _make_ingress_spec(haproxy_log_target='syslog')
    with pytest.raises(SpecValidationError, match='haproxy_log_target'):
        spec.validate()


@pytest.mark.parametrize("value", [None, '', '   '])
def test_ingress_haproxy_logging_unset_uses_default(value):
    """None and empty/whitespace strings fall back to the defaults."""
    spec = _make_ingress_spec(haproxy_log_target=value, haproxy_log_level=value)
    spec.validate()
    assert spec.haproxy_log_target == 'journald'
    assert spec.haproxy_log_level == 'info'


@pytest.mark.parametrize("bad", [False, 0, [], True, 5, ['journald']])
def test_ingress_haproxy_log_target_rejects_non_string(bad):
    """Non-string values are rejected with a clear error, not silently
    coerced to the default (false/0/[]) nor crashed on .lower() (true/5/list)."""
    with pytest.raises(SpecValidationError, match='haproxy_log_target must be a string'):
        _make_ingress_spec(haproxy_log_target=bad)


@pytest.mark.parametrize("bad", [False, 0, [], True, 5, ['info']])
def test_ingress_haproxy_log_level_rejects_non_string(bad):
    with pytest.raises(SpecValidationError, match='haproxy_log_level must be a string'):
        _make_ingress_spec(haproxy_log_level=bad)


@pytest.mark.parametrize("y, error_match", [
    ("""
service_type: rgw
service_id: foo
placement:
  count_per_host: "twelve"
""", "count-per-host must be a numeric value",),
    ("""
service_type: rgw
service_id: foo
placement:
  count_per_host: "2"
""", "count-per-host must be an integer value",),
    ("""
service_type: rgw
service_id: foo
placement:
  count_per_host: 7.36
""", "count-per-host must be an integer value",),
    ("""
service_type: rgw
service_id: foo
placement:
  count: "fifteen"
""", "num/count must be a numeric value",),
    ("""
service_type: rgw
service_id: foo
placement:
  count: "4"
""", "num/count must be an integer value",),
    ("""
service_type: rgw
service_id: foo
placement:
  count: 7.36
""", "num/count must be an integer value",),
    ("""
service_type: rgw
service_id: foo
placement:
  count: 0
""", "num/count must be >= 1",),
    ("""
service_type: rgw
service_id: foo
placement:
  count_per_host: 0
""", "count-per-host must be >= 1",),
    ("""
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_password: mypassword
    snmp_v3_auth_username: myuser
    snmp_v3_priv_password: mysecret
  port: 9464
  engine_id: 8000c53f0000000000
  privacy_protocol: WEIRD
  snmp_destination: 192.168.122.1:162
  auth_protocol: BIZARRE
  snmp_version: V3
""", "auth_protocol unsupported. Must be one of MD5, SHA"),
    ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_community: public
  snmp_destination: 192.168.1.42:162
  snmp_version: V4
""", 'snmp_version unsupported. Must be one of V2c, V3'),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_community: public
  port: 9464
  snmp_destination: 192.168.1.42:162
""", re.escape('Missing SNMP version (snmp_version)')),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
  port: 9464
  auth_protocol: wah
  snmp_destination: 192.168.1.42:162
  snmp_version: V3
""", 'auth_protocol unsupported. Must be one of MD5, SHA'),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: weewah
  snmp_destination: 192.168.1.42:162
  snmp_version: V3
""", 'privacy_protocol unsupported. Must be one of DES, AES'),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: AES
  snmp_destination: 192.168.1.42:162
  snmp_version: V3
""", 'Must provide an engine_id for SNMP V3 notifications'),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_community: public
  port: 9464
  snmp_destination: 192.168.1.42
  snmp_version: V2c
""", re.escape('SNMP destination (snmp_destination) type (IPv4) is invalid. Must be either: IPv4:Port, Name:Port')),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: AES
  engine_id: bogus
  snmp_destination: 192.168.1.42:162
  snmp_version: V3
""", 'engine_id must be a string containing 10-64 hex characters. Its length must be divisible by 2'),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
  port: 9464
  auth_protocol: SHA
  engine_id: 8000C53F0000000000
  snmp_version: V3
""", re.escape('SNMP destination (snmp_destination) must be provided')),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: AES
  engine_id: 8000C53F0000000000
  snmp_destination: my.imaginary.snmp-host
  snmp_version: V3
""", re.escape('SNMP destination (snmp_destination) is invalid: DNS lookup failed')),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: AES
  engine_id: 8000C53F0000000000
  snmp_destination: 10.79.32.10:fred
  snmp_version: V3
""", re.escape('SNMP destination (snmp_destination) is invalid: Port must be numeric')),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: AES
  engine_id: 8000C53
  snmp_destination: 10.79.32.10:162
  snmp_version: V3
""", 'engine_id must be a string containing 10-64 hex characters. Its length must be divisible by 2'),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: AES
  engine_id: 8000C53DOH!
  snmp_destination: 10.79.32.10:162
  snmp_version: V3
""", 'engine_id must be a string containing 10-64 hex characters. Its length must be divisible by 2'),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: AES
  engine_id: 8000C53FCA7344403DC611EC9B985254002537A6C53FCA7344403DC6112537A60
  snmp_destination: 10.79.32.10:162
  snmp_version: V3
""", 'engine_id must be a string containing 10-64 hex characters. Its length must be divisible by 2'),
        ("""
---
service_type: snmp-gateway
service_name: snmp-gateway
placement:
  count: 1
spec:
  credentials:
    snmp_v3_auth_username: myuser
    snmp_v3_auth_password: mypassword
    snmp_v3_priv_password: mysecret
  port: 9464
  auth_protocol: SHA
  privacy_protocol: AES
  engine_id: 8000C53F00000
  snmp_destination: 10.79.32.10:162
  snmp_version: V3
""", 'engine_id must be a string containing 10-64 hex characters. Its length must be divisible by 2'),
    ])
def test_service_spec_validation_error(y, error_match):
    data = yaml.safe_load(y)
    with pytest.raises(SpecValidationError) as err:
        specObj = ServiceSpec.from_json(data)
    assert err.match(error_match)


@pytest.mark.parametrize("y, ec_args, ee_args, ec_final_args, ee_final_args", [
    pytest.param("""
service_type: container
service_id: hello-world
service_name: container.hello-world
spec:
  args:
  - --foo
  bind_mounts:
  - - type=bind
    - source=lib/modules
    - destination=/lib/modules
    - ro=true
  dirs:
  - foo
  - bar
  entrypoint: /usr/bin/bash
  envs:
  - FOO=0815
  files:
    bar.conf:
    - foo
    - bar
    foo.conf: 'foo

      bar'
  gid: 2000
  image: docker.io/library/hello-world:latest
  ports:
  - 8080
  - 8443
  uid: 1000
  volume_mounts:
    foo: /foo
""",
    None,
    None,
    None,
    None,
    id="no_extra_args"),
    pytest.param("""
service_type: container
service_id: hello-world
service_name: container.hello-world
spec:
  args:
  - --foo
  extra_entrypoint_args:
  - "--lasers=blue"
  - "--enable-confetti"
  bind_mounts:
  - - type=bind
    - source=lib/modules
    - destination=/lib/modules
    - ro=true
  dirs:
  - foo
  - bar
  entrypoint: /usr/bin/bash
  envs:
  - FOO=0815
  files:
    bar.conf:
    - foo
    - bar
    foo.conf: 'foo

      bar'
  gid: 2000
  image: docker.io/library/hello-world:latest
  ports:
  - 8080
  - 8443
  uid: 1000
  volume_mounts:
    foo: /foo
""",
    None,
    ["--lasers=blue", "--enable-confetti"],
    None,
    ["--lasers=blue", "--enable-confetti"],
    id="only_extra_entrypoint_args_spec"),
    pytest.param("""
service_type: container
service_id: hello-world
service_name: container.hello-world
spec:
  args:
  - --foo
  bind_mounts:
  - - type=bind
    - source=lib/modules
    - destination=/lib/modules
    - ro=true
  dirs:
  - foo
  - bar
  entrypoint: /usr/bin/bash
  envs:
  - FOO=0815
  files:
    bar.conf:
    - foo
    - bar
    foo.conf: 'foo

      bar'
  gid: 2000
  image: docker.io/library/hello-world:latest
  ports:
  - 8080
  - 8443
  uid: 1000
  volume_mounts:
    foo: /foo
extra_entrypoint_args:
- "--lasers blue"
- "--enable-confetti"
""",
    None,
    ["--lasers blue", "--enable-confetti"],
    None,
    ["--lasers", "blue", "--enable-confetti"],
    id="only_extra_entrypoint_args_toplevel"),
    pytest.param("""
service_type: nfs
service_id: mynfs
service_name: nfs.mynfs
spec:
  port: 1234
  extra_entrypoint_args:
  - "--lasers=blue"
  - "--title=Custom NFS Options"
  extra_container_args:
  - "--cap-add=CAP_NET_BIND_SERVICE"
  - "--oom-score-adj=12"
""",
    ["--cap-add=CAP_NET_BIND_SERVICE", "--oom-score-adj=12"],
    ["--lasers=blue", "--title=Custom NFS Options"],
    ["--cap-add=CAP_NET_BIND_SERVICE", "--oom-score-adj=12"],
    ["--lasers=blue", "--title=Custom", "NFS", "Options"],
    id="both_kinds_nfs"),
    pytest.param("""
service_type: container
service_id: hello-world
service_name: container.hello-world
spec:
  args:
  - --foo
  bind_mounts:
  - - type=bind
    - source=lib/modules
    - destination=/lib/modules
    - ro=true
  dirs:
  - foo
  - bar
  entrypoint: /usr/bin/bash
  envs:
  - FOO=0815
  files:
    bar.conf:
    - foo
    - bar
    foo.conf: 'foo

      bar'
  gid: 2000
  image: docker.io/library/hello-world:latest
  ports:
  - 8080
  - 8443
  uid: 1000
  volume_mounts:
    foo: /foo
extra_entrypoint_args:
- argument: "--lasers=blue"
  split: true
- argument: "--enable-confetti"
""",
    None,
    [
        {"argument": "--lasers=blue", "split": True},
        {"argument": "--enable-confetti", "split": False},
    ],
    None,
    [
        "--lasers=blue",
        "--enable-confetti",
    ],
    id="only_extra_entrypoint_args_obj_toplevel"),
    pytest.param("""
service_type: container
service_id: hello-world
service_name: container.hello-world
spec:
  args:
  - --foo
  bind_mounts:
  - - type=bind
    - source=lib/modules
    - destination=/lib/modules
    - ro=true
  dirs:
  - foo
  - bar
  entrypoint: /usr/bin/bash
  envs:
  - FOO=0815
  files:
    bar.conf:
    - foo
    - bar
    foo.conf: 'foo

      bar'
  gid: 2000
  image: docker.io/library/hello-world:latest
  ports:
  - 8080
  - 8443
  uid: 1000
  volume_mounts:
    foo: /foo
  extra_entrypoint_args:
  - argument: "--lasers=blue"
    split: true
  - argument: "--enable-confetti"
""",
    None,
    [
        {"argument": "--lasers=blue", "split": True},
        {"argument": "--enable-confetti", "split": False},
    ],
    None,
    [
        "--lasers=blue",
        "--enable-confetti",
    ],
    id="only_extra_entrypoint_args_obj_indented"),
    pytest.param("""
service_type: nfs
service_id: mynfs
service_name: nfs.mynfs
spec:
  port: 1234
extra_entrypoint_args:
- argument: "--lasers=blue"
- argument: "--title=Custom NFS Options"
extra_container_args:
- argument: "--cap-add=CAP_NET_BIND_SERVICE"
- argument: "--oom-score-adj=12"
""",
    [
        {"argument": "--cap-add=CAP_NET_BIND_SERVICE", "split": False},
        {"argument": "--oom-score-adj=12", "split": False},
    ],
    [
        {"argument": "--lasers=blue", "split": False},
        {"argument": "--title=Custom NFS Options", "split": False},
    ],
    [
        "--cap-add=CAP_NET_BIND_SERVICE",
        "--oom-score-adj=12",
    ],
    [
        "--lasers=blue",
        "--title=Custom NFS Options",
    ],
    id="both_kinds_obj_nfs"),
])
def test_extra_args_handling(y, ec_args, ee_args, ec_final_args, ee_final_args):
    data = yaml.safe_load(y)
    spec_obj = ServiceSpec.from_json(data)

    assert ArgumentSpec.map_json(spec_obj.extra_container_args) == ec_args
    assert ArgumentSpec.map_json(spec_obj.extra_entrypoint_args) == ee_args
    if ec_final_args is None:
        assert spec_obj.extra_container_args is None
    else:
        ec_res = []
        for args in spec_obj.extra_container_args:
            ec_res.extend(args.to_args())
        assert ec_res == ec_final_args
    if ee_final_args is None:
        assert spec_obj.extra_entrypoint_args is None
    else:
        ee_res = []
        for args in spec_obj.extra_entrypoint_args:
            ee_res.extend(args.to_args())
        assert ee_res == ee_final_args

def test_osd_has_default_termination_grace_when_missing():

    spec_data = """
service_type: osd
service_id: osd_spec_default
placement:
  host_pattern: '*'
spec:
  data_devices:
    model: MC-55-44-XZ
  db_devices:
    model: SSD-123-foo
  filter_logic: AND
  objectstore: bluestore
  wal_devices:
    model: NVME-QQQQ-987
"""
    data = yaml.safe_load(spec_data)
    spec_obj = ServiceSpec.from_json(data)

    j = spec_obj.to_json()
    assert 'spec' in j
    assert 'termination_grace_period_seconds' in j['spec']
    assert j['spec']['termination_grace_period_seconds'] == 30

def test_termination_grace_roundtrip_preserves_value():
    spec_data = """
service_type: osd
service_id: osd_with_custom_timeout
placement:
  host_pattern: '*'
spec:
  termination_grace_period_seconds: 7
  data_devices:
    model: MC-55-44-XZ
"""
    data = yaml.safe_load(spec_data)
    spec_obj = ServiceSpec.from_json(data)

    j = spec_obj.to_json()
    assert j['spec']['termination_grace_period_seconds'] == 7

    spec2 = ServiceSpec.from_json(j)
    j2 = spec2.to_json()
    assert j2['spec']['termination_grace_period_seconds'] == 7

def test_negative_termination_grace_raises_validation_error():
    spec_data = """
service_type: osd
service_id: osd_bad_timeout
placement:
  host_pattern: '*'
spec:
  termination_grace_period_seconds: -1
"""
    data = yaml.safe_load(spec_data)
    with pytest.raises(SpecValidationError):
        ServiceSpec.from_json(data)

@pytest.mark.parametrize("spec_data", [
    """
service_type: mgr
placement:
  count: 1
""",
    """
service_type: mon
placement:
  count: 1
""",

    """
service_type: rgw
service_id: default-rgw
placement:
  hosts:
    - ceph-001
""",

    """
service_type: nfs
service_id: mynfs
placement:
  count: 1
""",
])
def test_non_osd_services_do_not_get_default_termination_if_not_provided(spec_data):

    data = yaml.safe_load(spec_data)
    spec_obj = ServiceSpec.from_json(data)

    j = spec_obj.to_json()

    spec_section = j.get('spec', {})
    assert 'termination_grace_period_seconds' not in spec_section

def test_yaml_literal_string_class_represents_multiline_strings_as_literal():
    multiline_string = "test1\ntest2\n"
    dumped = yaml.dump(YamlLiteralString(multiline_string))

    assert dumped.startswith('|')

def test_yaml_representer_can_handle_multiline_strings_for_export():
    spec_data = """
service_type: iscsi
service_id: iscsi
placement:
  label: iscsi
spec:
  pool: testpool
  ssl_cert: |
    -----BEGIN CERTIFICATE-----
    FILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLER
    FILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLER
    -----END CERTIFICATE-----
  ssl_key: |
    -----BEGIN PRIVATE KEY-----
    FILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLER
    FILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLERFILLER
    -----END PRIVATE KEY-----
"""

    data = yaml.safe_load(spec_data)
    spec_obj = ServiceSpec.from_json(data)

    dumped = yaml.dump(spec_obj, default_flow_style=False)

    assert 'ssl_cert: |' in dumped
    assert 'ssl_key: |' in dumped

# Tuned profile spec (e.g. ceph orch tuned-profile apply -i os-tune.spec)
VALID_TUNED_PROFILE_SPEC = """
profile_name: os-tune
placement:
  hosts:
    - ceph-node-0
    - ceph-node-1
    - ceph-node-2
"""

EMPTY_PROFILE_NAME_SPEC = """
profile_name: ''
placement:
  hosts:
    - ceph-node-0
    - ceph-node-1
    - ceph-node-2
"""

MISSING_PROFILE_NAME_SPEC = """
placement:
  hosts:
    - ceph-node-0
    - ceph-node-1
    - ceph-node-2
"""


@pytest.mark.parametrize("spec_yaml, expect_error, error_match", [
    (EMPTY_PROFILE_NAME_SPEC, True, r'Invalid profile_name: Must be a non-empty string\.'),
    (MISSING_PROFILE_NAME_SPEC, True, r'Tuned profile spec must include "profile_name" field'),
    (VALID_TUNED_PROFILE_SPEC, False, None),
])
def test_tuned_profile_spec_profile_name_validation(spec_yaml, expect_error, error_match):
    """Test TunedProfileSpec.from_json validation for profile_name (ceph orch tuned-profile apply -i <spec>)."""
    data = yaml.safe_load(spec_yaml)
    if expect_error:
        with pytest.raises(SpecValidationError, match=error_match):
            TunedProfileSpec.from_json(data)
    else:
        spec = TunedProfileSpec.from_json(data)
        assert spec.profile_name == 'os-tune'
        assert spec.placement is not None
        # round-trip
        assert TunedProfileSpec.from_json(spec.to_json()).profile_name == spec.profile_name

@pytest.mark.parametrize(
    "virtual_ip, valid",
    [
        ("10.128.8.255", True),
        ("2001:db8::1", True),
        ("[2001:db8::1]", True),
        ("ceph.example.com", False),
        ("10.128.8.255/22", False),
        ("invalid", False),
    ],
)
def test_mgmt_gateway_virtual_ip_validation(virtual_ip, valid):
    spec = MgmtGatewaySpec(virtual_ip=virtual_ip)

    if valid:
        spec.validate()
    else:
        with pytest.raises(
            SpecValidationError,
            match=r"Invalid virtual_ip: .*\. Must be a valid IP address\.",
        ):
            spec.validate()


@pytest.mark.parametrize("extra_args, ssl", [
    (['port=8080+8443s'], True),
    (['port=10.0.0.1:8080'], False),
    (['port=8080', 'ssl_port=8443'], True),
])
def test_rgw_spec_does_not_parse_extra_args(extra_args, ssl):
    # loading a spec must never fail on / rewrite rgw_frontend_extra_args
    spec = RGWSpec(service_id='foo', ssl=ssl, rgw_frontend_extra_args=list(extra_args))
    assert spec.rgw_frontend_extra_args == extra_args
    assert spec.rgw_frontend_port is None
    assert 'rgw_frontend_port' not in spec.to_json().get('spec', {})
    assert 'rgw_frontend_http_port' not in spec.to_json().get('spec', {})
    spec.validate()


def test_rgw_http_port_only_with_ssl():
    assert RGWSpec(service_id='foo', ssl=True, rgw_frontend_http_port=8080
                   ).get_port() == [443, 8080]
    assert RGWSpec(service_id='foo', ssl=True, rgw_frontend_port=8443,
                   rgw_frontend_http_port=8080).get_port() == [8443, 8080]
    assert RGWSpec(service_id='foo', rgw_frontend_port=8080).get_port() == [8080]


@pytest.mark.parametrize("kwargs, extra_args, expected", [
    # the default HTTPS port stays the primary one, ssl_port is added to it
    (dict(ssl=True), ['tcp_nodelay=1', 'max_header_size=65536', 'ssl_port=8443'], [443, 8443]),
    (dict(ssl=True), ['ssl_port=192.168.104.100:8443'], [443, 8443]),
    (dict(ssl=True, rgw_frontend_http_port=8080), ['ssl_port=8443'], [443, 8080, 8443]),
    (dict(ssl=True, rgw_frontend_port=8443), ['ssl_port=9443'], [8443, 9443]),
    (dict(ssl=True), ['ssl_port=443'], [443]),                  # no duplicates
    (dict(ssl=True), ['ssl_port=garbage'], [443]),
    (dict(ssl=False), ['ssl_port=8443'], [80]),                 # ignored without SSL
])
def test_rgw_extra_ssl_port_keeps_default_primary_port(kwargs, extra_args, expected):
    spec = RGWSpec(service_id='foo', rgw_frontend_extra_args=extra_args, **kwargs)
    assert spec.get_port() == expected
    assert spec.get_port_start() == expected


def test_rgw_extra_ssl_port_is_not_the_http_port():
    spec = RGWSpec(service_id='foo', ssl=True, rgw_frontend_extra_args=['ssl_port=8443'])
    assert spec.get_http_port() is None
    spec.validate()


@pytest.mark.parametrize("kwargs, msg", [
    (dict(ssl=False, rgw_frontend_http_port=8080), 'Only can be enabled with SSL'),
    (dict(ssl=True, rgw_frontend_http_port=443),
     'rgw_frontend_http_port: 443 is the same port as rgw_frontend_port, '
     'which defaults to 443'),
    (dict(ssl=True, rgw_frontend_port=8443, rgw_frontend_http_port=8443),
     'same port as rgw_frontend_port'),
    (dict(ssl=True, rgw_frontend_http_port=70000), 'range'),
    (dict(ssl=True, rgw_frontend_port=8080, rgw_frontend_http_port=8081,
          placement=PlacementSpec(label='rgw', count_per_host=2)), 'overlap'),
])
def test_rgw_http_port_invalid(kwargs, msg):
    spec = RGWSpec(service_id='foo', **kwargs)
    with pytest.raises(SpecValidationError, match=msg):
        spec.validate()


@pytest.mark.parametrize("extra_args", [
    ['port=8081'],
    ['ssl_port=444'],
    ['tcp_nodelay=1', 'port=8081', 'ssl_port=444'],
    ['endpoint=10.0.0.1:8081'],
    ['ssl_endpoint=10.0.0.1:444'],
    ['port=192.168.104.100:8081', 'ssl_port=192.168.104.100:444'],  # IP values
])
def test_rgw_http_port_fixed_extra_args_with_count_per_host(extra_args):
    spec = RGWSpec(service_id='foo', ssl=True, rgw_frontend_port=443,
                   rgw_frontend_http_port=8080,
                   rgw_frontend_extra_args=extra_args,
                   placement=PlacementSpec(label='rgw', count_per_host=2))
    with pytest.raises(SpecValidationError, match='rgw_frontend_extra_args'):
        spec.validate()


@pytest.mark.parametrize("count_per_host, extra_args", [
    (1, ['tcp_nodelay=1', 'port=8081', 'ssl_port=444']),  # one daemon per host: fine
    (2, ['tcp_nodelay=1', 'max_header_size=65536']),      # no fixed ports: fine
    (2, None),                                            # no extra args at all
])
def test_rgw_http_port_extra_args_allowed(count_per_host, extra_args):
    RGWSpec(service_id='foo', ssl=True, rgw_frontend_port=443,
            rgw_frontend_http_port=8080,
            rgw_frontend_extra_args=extra_args,
            placement=PlacementSpec(label='rgw', count_per_host=count_per_host)).validate()


def test_rgw_fixed_extra_args_with_count_per_host_unchanged_without_http_port():
    # specs that do not use rgw_frontend_http_port keep validating as before
    RGWSpec(service_id='foo', rgw_frontend_extra_args=['port=8081', 'so_reuseport=1'],
            placement=PlacementSpec(label='rgw', count_per_host=2)).validate()


@pytest.mark.parametrize("arg, expected", [
    ('ssl_port=444', [443, 8080, 444]),
    ('ssl_port=192.168.104.100:444', [443, 8080, 444]),
    ('ssl_port=[fd00::1]:444', [443, 8080, 444]),
    ('ssl_port=garbage', [443, 8080]),
])
def test_rgw_get_port_never_raises_on_extra_ssl_port(arg, expected):
    spec = RGWSpec(service_id='foo', ssl=True, rgw_frontend_port=443,
                   rgw_frontend_http_port=8080, rgw_frontend_extra_args=[arg])
    assert spec.get_port() == expected
    assert spec.get_port_start() == expected


@pytest.mark.parametrize("extra_args, offender", [
    (['port=8080'], 'port=8080'),                              # == secondary
    (['endpoint=10.0.0.1:8080'], 'endpoint=10.0.0.1:8080'),    # == secondary
    (['ssl_port=443'], 'ssl_port=443'),                        # == primary
    (['ssl_endpoint=[fd00::1]:443'], 'ssl_endpoint=[fd00::1]:443'),
    (['port=8080+8443s'], 'port=8080+8443s'),                  # civetweb style
    (['port=8081', 'port=8081'], 'port=8081'),                 # repeated extra
    (['port=444', 'ssl_port=444'], 'ssl_port=444'),            # http + https
    (['tcp_nodelay=1', 'max_header_size=65536', 'port=8080', 'ssl_port=444', 'port=8081'],
     'port=8080'),
])
def test_rgw_extra_args_port_already_used(extra_args, offender):
    spec = RGWSpec(service_id='foo', ssl=True, rgw_frontend_port=443,
                   rgw_frontend_http_port=8080,
                   rgw_frontend_extra_args=extra_args,
                   placement=PlacementSpec(label='rgw', count_per_host=1))
    with pytest.raises(SpecValidationError, match=r'already used by') as e:
        spec.validate()
    assert offender in str(e.value)


@pytest.mark.parametrize("arg, expected", [
    ('port=8080', [8080]),
    ('ssl_port=192.168.104.100:444', [444]),
    ('endpoint=[fd00::1]:8081', [8081]),
    ('port=8080+8443s', [8080, 8443]),
    ('port=192.168.0.1', []),
    ('tcp_nodelay=1', []),
    ('ssl_port=garbage', []),
])
def test_rgw_ports_in_extra_arg(arg, expected):
    assert RGWSpec._ports_in_extra_arg(arg) == expected


def test_rgw_extra_args_same_port_unchanged_without_http_port():
    # specs that do not use rgw_frontend_http_port keep validating as before
    RGWSpec(service_id='foo', ssl=True, rgw_frontend_port=443,
            rgw_frontend_extra_args=['ssl_port=443']).validate()


@pytest.mark.parametrize("extra_args", [
    ['ssl_port=8443'],
    ['tcp_nodelay=1', 'ssl_port=10.0.0.1:8443'],
    ['ssl_endpoint=10.0.0.1:8443'],
    ['port=8443s'],                                            # civetweb style
    ['port=8080+8443s'],
    ['port=8081', 'tcp_nodelay=1'],
])
def test_rgw_ssl_related_extra_args_without_ssl_still_validate(extra_args):
    # Specs that carry SSL options in rgw_frontend_extra_args while ssl is
    # false are valid today. Rejecting them would make SpecStore.load() drop
    # existing services on upgrade, so they must keep loading.
    spec = RGWSpec(service_id='foo', ssl=False, rgw_frontend_extra_args=extra_args)
    spec.validate()
    loaded = ServiceSpec.from_json(spec.to_json())
    assert loaded.rgw_frontend_extra_args == extra_args

@pytest.mark.parametrize("spec_json", [
    # hand-written spec (QE agent.yaml) and specs stored by tentacle
    {'service_type': 'agent', 'placement': {'host_pattern': '*'}},
    {'service_type': 'agent', 'placement': {'host_pattern': '*'}, 'spec': {}},
    # spec stored by cephadm's own _apply_agent()
    {'service_type': 'agent', 'placement': {'host_pattern': '*'},
     'spec': {'ssl': True, 'certificate_source': 'cephadm-signed'}},
    {'service_type': 'agent', 'spec': {'ssl': None}},
])
def test_agent_spec_always_uses_cephadm_signed_tls(spec_json):
    spec = ServiceSpec.from_json(spec_json)
    assert isinstance(spec, AgentSpec)
    assert spec.ssl is True
    assert spec.certificate_source == CertificateSource.CEPHADM_SIGNED.value
    assert spec.is_using_certificates_source(CertificateSource.CEPHADM_SIGNED)
    spec.validate()
    # persisted and exported form carries the TLS settings explicitly
    out = spec.to_json()
    assert out['spec']['ssl'] is True
    assert out['spec']['certificate_source'] == 'cephadm-signed'
    assert ServiceSpec.from_json(out) == spec
    assert 'ssl: true' in yaml.dump(spec)


def test_agent_spec_constructors():
    # what cephadm's _apply_agent() and the unit tests build
    for spec in [ServiceSpec('agent'),
                 ServiceSpec(service_type='agent',
                             placement=PlacementSpec(host_pattern='*')),
                 ServiceSpec(service_type='agent',
                             placement=PlacementSpec(host_pattern='*'),
                             ssl=True,
                             certificate_source='cephadm-signed'),
                 AgentSpec()]:
        assert isinstance(spec, AgentSpec)
        assert spec.ssl is True
        assert spec.certificate_source == 'cephadm-signed'
        spec.validate()


@pytest.mark.parametrize("spec_json, error_match", [
    ({'service_type': 'agent', 'spec': {'ssl': False}},
     'agent service always uses TLS'),
    ({'service_type': 'agent', 'spec': {'certificate_source': 'inline',
                                        'ssl_cert': 'c', 'ssl_key': 'k'}},
     'only supports cephadm-signed'),
    ({'service_type': 'agent', 'spec': {'certificate_source': 'reference'}},
     'only supports cephadm-signed'),
    ({'service_type': 'agent', 'spec': {'ssl_cert': 'c', 'ssl_key': 'k'}},
     'ssl_cert or ssl_key must not be provided'),
])
def test_agent_spec_rejects_other_tls_settings(spec_json, error_match):
    with pytest.raises(SpecValidationError, match=error_match):
        ServiceSpec.from_json(spec_json)
        
@pytest.mark.parametrize(
    "yaml_str, expected_types, es_nodes",
    [
        (
            """
service_type: jaeger-tracing
service_id: tracing
placement:
  count: 1
""",
            ['elasticsearch', 'jaeger'],
            None,
        ),
        (
            """
service_type: jaeger-tracing
service_id: tracing
placement:
  count: 1
spec:
  es_nodes: 10.0.0.1:9200
""",
            ['jaeger'],
            '10.0.0.1:9200',
        ),
    ],
)

def test_jaeger_tracing_yaml_expands_to_tracing_specs(yaml_str, expected_types, es_nodes):
    spec = ServiceSpec.from_json(yaml.safe_load(yaml_str))

    assert isinstance(spec, TracingSpec)
    assert spec.service_type == 'jaeger-tracing'
    assert spec.es_nodes == es_nodes

    specs = spec.get_tracing_specs()
    assert [s.service_type for s in specs] == expected_types
    assert all(isinstance(s, TracingSpec) for s in specs)
    # placement from the parent must be propagated to every sub-service so
    # that it survives serialisation between the orchestrator and cephadm
    # modules (in-place mutations done inside cephadm are not visible to the
    # orchestrator caller).
    assert all(s.placement == spec.placement for s in specs)
