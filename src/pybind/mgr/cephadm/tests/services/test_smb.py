import json
import logging
from unittest.mock import patch

import pytest

from ceph.smb.constants import REMOTE_CONTROL
from cephadm.services.smb import SMBSpec, SMBExternalCephCluster
from cephadm import utils
from cephadm.module import CephadmOrchestrator
from cephadm.serve import CephadmServe
from cephadm.tests.fixtures import with_host, with_service, async_side_effect, wait

from cephadm.services.service_registry import service_registry
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, DaemonDeployContext
from ceph.deployment.service_spec import PlacementSpec

_SAMBA_METRICS_IMAGE = 'quay.io/samba.org/samba-metrics:devbuilds-centos-any'

_RGW_URI_BASE = 'rados:mon-config-key:smb/config/foxtrot'
# The test mgr reports every config-key as existing so the legacy stub is
# always found. The chunked credential stubs are found by prefix and are
# listed in numeric (not name) order.
_RGW_LEGACY_URI = f'{_RGW_URI_BASE}/config.smb.rgw'
_RGW_CHUNK_URIS = [
    f'{_RGW_URI_BASE}/rgw.0.json',
    f'{_RGW_URI_BASE}/rgw.1.json',
    f'{_RGW_URI_BASE}/rgw.2.json',
    f'{_RGW_URI_BASE}/rgw.10.json',
]
_RGW_STUB_URIS = [_RGW_LEGACY_URI] + _RGW_CHUNK_URIS
_FAKE_CONFIG_KEYS = {
    'smb/config/foxtrot/rgw.0.json': '{}',
    'smb/config/foxtrot/rgw.1.json': '{}',
    'smb/config/foxtrot/rgw.2.json': '{}',
    'smb/config/foxtrot/rgw.10.json': '{}',
    # entries that must not be mistaken for credential stubs
    'smb/config/foxtrot/config.smb': '{}',
    'smb/config/foxtrot/join.j1.json': '{}',
    'smb/config/foxtrot/rgw.cred-a.0.json': '{}',
    'smb/config/foxtrot2/rgw.0.json': '{}',
}


def _set_fake_config_keys(cephadm_module, keys):
    """Make the test mgr answer `config-key dump <prefix>` like the mon:
    only keys starting with the requested prefix are returned.
    """

    def _dump(cmd):
        return json.dumps(
            {k: v for k, v in keys.items() if k.startswith(cmd['key'])}
        )

    # the test mgr looks up '_mon_command_mock_<prefix with spaces as _>' and
    # the prefix keeps its '-', so the name is not a valid identifier
    setattr(cephadm_module, '_mon_command_mock_config-key_dump', _dump)


@pytest.fixture(autouse=True)
def _fake_rgw_config_keys(cephadm_module):
    _set_fake_config_keys(cephadm_module, _FAKE_CONFIG_KEYS)


cephadm_root_ca = """-----BEGIN CERTIFICATE-----\nMIIE7DCCAtSgAwIBAgIUE8b2zZ64geu2ns3Zfn3/4L+Cf6MwDQYJKoZIhvcNAQEL\nBQAwFzEVMBMGA1UEAwwMY2VwaGFkbS1yb290MB4XDTI0MDYyNjE0NDA1M1oXDTM0\nMDYyNzE0NDA1M1owFzEVMBMGA1UEAwwMY2VwaGFkbS1yb290MIICIjANBgkqhkiG\n9w0BAQEFAAOCAg8AMIICCgKCAgEAsZRJsdtTr9GLG1lWFql5SGc46ldFanNJd1Gl\nqXq5vgZVKRDTmNgAb/XFuNEEmbDAXYIRZolZeYKMHfn0pouPRSel0OsC6/02ZUOW\nIuN89Wgo3IYleCFpkVIumD8URP3hwdu85plRxYZTtlruBaTRH38lssyCqxaOdEt7\nAUhvYhcMPJThB17eOSQ73mb8JEC83vB47fosI7IhZuvXvRSuZwUW30rJanWNhyZq\neS2B8qw2RSO0+77H6gA4ftBnitfsE1Y8/F9Z/f92JOZuSMQXUB07msznPbRJia3f\nueO8gOc32vxd1A1/Qzp14uX34yEGY9ko2lW226cZO29IVUtXOX+LueQttwtdlpz8\ne6Npm09pXhXAHxV/OW3M28MdXmobIqT/m9MfkeAErt5guUeC5y8doz6/3VQRjFEn\nRpN0WkblgnNAQ3DONPc+Qd9Fi/wZV2X7bXoYpNdoWDsEOiE/eLmhG1A2GqU/mneP\nzQ6u79nbdwTYpwqHpa+PvusXeLfKauzI8lLUJotdXy9EK8iHUofibB61OljYye6B\nG3b8C4QfGsw8cDb4APZd/6AZYyMx/V3cGZ+GcOV7WvsC8k7yx5Uqasm/kiGQ3EZo\nuNenNEYoGYrjb8D/8QzqNUTwlEh27/ps80tO7l2GGTvWVZL0PRZbmLDvO77amtOf\nOiRXMoUCAwEAAaMwMC4wGwYDVR0RBBQwEocQAAAAAAAAAAAAAAAAAAAAATAPBgNV\nHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4ICAQAxwzX5AhYEWhTV4VUwUj5+\nqPdl4Q2tIxRokqyE+cDxoSd+6JfGUefUbNyBxDt0HaBq8obDqqrbcytxnn7mpnDu\nhtiauY+I4Amt7hqFOiFA4cCLi2mfok6g2vL53tvhd9IrsfflAU2wy7hL76Ejm5El\nA+nXlkJwps01Whl9pBkUvIbOn3pXX50LT4hb5zN0PSu957rjd2xb4HdfuySm6nW4\n4GxtVWfmGA6zbC4XMEwvkuhZ7kD2qjkAguGDF01uMglkrkCJT3OROlNBuSTSBGqt\ntntp5VytHvb7KTF7GttM3ha8/EU2KYaHM6WImQQTrOfiImAktOk4B3lzUZX3HYIx\n+sByO4P4dCvAoGz1nlWYB2AvCOGbKf0Tgrh4t4jkiF8FHTXGdfvWmjgi1pddCNAy\nn65WOCmVmLZPERAHOk1oBwqyReSvgoCFo8FxbZcNxJdlhM0Z6hzKggm3O3Dl88Xl\n5euqJjh2STkBW8Xuowkg1TOs5XyWvKoDFAUzyzeLOL8YSG+gXV22gPTUaPSVAqdb\nwd0Fx2kjConuC5bgTzQHs8XWA930U3XWZraj21Vaa8UxlBLH4fUro8H5lMSYlZNE\nJHRNW8BkznAClaFSDG3dybLsrzrBFAu/Qb5zVkT1xyq0YkepGB7leXwq6vjWA5Pw\nmZbKSphWfh0qipoqxqhfkw==\n-----END CERTIFICATE-----\n"""

ceph_generated_cert = """-----BEGIN CERTIFICATE-----\nMIICxjCCAa4CEQDIZSujNBlKaLJzmvntjukjMA0GCSqGSIb3DQEBDQUAMCExDTAL\nBgNVBAoMBENlcGgxEDAOBgNVBAMMB2NlcGhhZG0wHhcNMjIwNzEzMTE0NzA3WhcN\nMzIwNzEwMTE0NzA3WjAhMQ0wCwYDVQQKDARDZXBoMRAwDgYDVQQDDAdjZXBoYWRt\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAyyMe4DMA+MeYK7BHZMHB\nq7zjliEOcNgxomjU8qbf5USF7Mqrf6+/87XWqj4pCyAW8x0WXEr6A56a+cmBVmt+\nqtWDzl020aoId6lL5EgLLn6/kMDCCJLq++Lg9cEofMSvcZh+lY2f+1p+C+00xent\nrLXvXGOilAZWaQfojT2BpRnNWWIFbpFwlcKrlg2G0cFjV5c1m6a0wpsQ9JHOieq0\nSvwCixajwq3CwAYuuiU1wjI4oJO4Io1+g8yB3nH2Mo/25SApCxMXuXh4kHLQr/T4\n4hqisvG4uJYgKMcSIrWj5o25mclByGi1UI/kZkCUES94i7Z/3ihx4Bad0AMs/9tw\nFwIDAQABMA0GCSqGSIb3DQEBDQUAA4IBAQAf+pwz7Gd7mDwU2LY0TQXsK6/8KGzh\nHuX+ErOb8h5cOAbvCnHjyJFWf6gCITG98k9nxU9NToG0WYuNm/max1y/54f0dtxZ\npUo6KSNl3w6iYCfGOeUIj8isi06xMmeTgMNzv8DYhDt+P2igN6LenqWTVztogkiV\nxQ5ZJFFLEw4sN0CXnrZX3t5ruakxLXLTLKeE0I91YJvjClSBGkVJq26wOKQNHMhx\npWxeydQ5EgPZY+Aviz5Dnxe8aB7oSSovpXByzxURSabOuCK21awW5WJCGNpmqhWK\nZzACBDEstccj57c4OGV0eayHJRsluVr2e9NHRINZA3qdB37e6gsI1xHo\n-----END CERTIFICATE-----\n"""

ceph_generated_key = """-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDLIx7gMwD4x5gr\nsEdkwcGrvOOWIQ5w2DGiaNTypt/lRIXsyqt/r7/ztdaqPikLIBbzHRZcSvoDnpr5\nyYFWa36q1YPOXTbRqgh3qUvkSAsufr+QwMIIkur74uD1wSh8xK9xmH6VjZ/7Wn4L\n7TTF6e2ste9cY6KUBlZpB+iNPYGlGc1ZYgVukXCVwquWDYbRwWNXlzWbprTCmxD0\nkc6J6rRK/AKLFqPCrcLABi66JTXCMjigk7gijX6DzIHecfYyj/blICkLExe5eHiQ\nctCv9PjiGqKy8bi4liAoxxIitaPmjbmZyUHIaLVQj+RmQJQRL3iLtn/eKHHgFp3Q\nAyz/23AXAgMBAAECggEAVoTB3Mm8azlPlaQB9GcV3tiXslSn+uYJ1duCf0sV52dV\nBzKW8s5fGiTjpiTNhGCJhchowqxoaew+o47wmGc2TvqbpeRLuecKrjScD0GkCYyQ\neM2wlshEbz4FhIZdgS6gbuh9WaM1dW/oaZoBNR5aTYo7xYTmNNeyLA/jO2zr7+4W\n5yES1lMSBXpKk7bDGKYY4bsX2b5RLr2Grh2u2bp7hoLABCEvuu8tSQdWXLEXWpXo\njwmV3hc6tabypIa0mj2Dmn2Dmt1ppSO0AZWG/WAizN3f4Z0r/u9HnbVrVmh0IEDw\n3uf2LP5o3msG9qKCbzv3lMgt9mMr70HOKnJ8ohMSKQKBgQDLkNb+0nr152HU9AeJ\nvdz8BeMxcwxCG77iwZphZ1HprmYKvvXgedqWtS6FRU+nV6UuQoPUbQxJBQzrN1Qv\nwKSlOAPCrTJgNgF/RbfxZTrIgCPuK2KM8I89VZv92TSGi362oQA4MazXC8RAWjoJ\nSu1/PHzK3aXOfVNSLrOWvIYeZQKBgQD/dgT6RUXKg0UhmXj7ExevV+c7oOJTDlMl\nvLngrmbjRgPO9VxLnZQGdyaBJeRngU/UXfNgajT/MU8B5fSKInnTMawv/tW7634B\nw3v6n5kNIMIjJmENRsXBVMllDTkT9S7ApV+VoGnXRccbTiDapBThSGd0wri/CuwK\nNWK1YFOeywKBgEDyI/XG114PBUJ43NLQVWm+wx5qszWAPqV/2S5MVXD1qC6zgCSv\nG9NLWN1CIMimCNg6dm7Wn73IM7fzvhNCJgVkWqbItTLG6DFf3/DPODLx1wTMqLOI\nqFqMLqmNm9l1Nec0dKp5BsjRQzq4zp1aX21hsfrTPmwjxeqJZdioqy2VAoGAXR5X\nCCdSHlSlUW8RE2xNOOQw7KJjfWT+WAYoN0c7R+MQplL31rRU7dpm1bLLRBN11vJ8\nMYvlT5RYuVdqQSP6BkrX+hLJNBvOLbRlL+EXOBrVyVxHCkDe+u7+DnC4epbn+N8P\nLYpwqkDMKB7diPVAizIKTBxinXjMu5fkKDs5n+sCgYBbZheYKk5M0sIxiDfZuXGB\nkf4mJdEkTI1KUGRdCwO/O7hXbroGoUVJTwqBLi1tKqLLarwCITje2T200BYOzj82\nqwRkCXGtXPKnxYEEUOiFx9OeDrzsZV00cxsEnX0Zdj+PucQ/J3Cvd0dWUspJfLHJ\n39gnaegswnz9KMQAvzKFdg==\n-----END PRIVATE KEY-----\n"""


class TestSMB:
    @patch("cephadm.module.CephadmOrchestrator.get_unique_name")
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_deploy_smb(
        self, _run_cephadm, _get_uname, cephadm_module: CephadmOrchestrator
    ):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        _get_uname.return_value = 'tango.briskly'

        spec = SMBSpec(
            cluster_id='foxtrot',
            config_uri='rados://.smb/foxtrot/config.json',
        )

        expected = {
            'fsid': 'fsid',
            'name': 'smb.tango.briskly',
            'image': '',
            'deploy_arguments': [],
            'params': {
                "tcp_ports": [445, 9922]
            },
            'meta': {
                'service_name': 'smb',
                'ports': [445, 9922],
                'ip': None,
                'deployed_by': [],
                'rank': None,
                'rank_generation': None,
                'extra_container_args': None,
                'extra_entrypoint_args': None,
            },
            'config_blobs': {
                'cluster_id': 'foxtrot',
                'features': [],
                'config_uri': 'rados://.smb/foxtrot/config.json',
                'extra_config_uris': _RGW_STUB_URIS,
                'config': '',
                'keyring': '[client.smb.config.tango.briskly]\nkey = None\n',
                'config_auth_entity': 'client.smb.config.tango.briskly',
                'metrics_image': _SAMBA_METRICS_IMAGE,
                'service_ports': {
                    'smb': 445,
                    'smbmetrics': 9922,
                    'ctdb': 4379,
                    'remote-control': 54445,
                },
            },
        }
        with with_host(cephadm_module, 'hostx'):
            with with_service(cephadm_module, spec):
                _run_cephadm.assert_called_with(
                    'hostx',
                    'smb.tango.briskly',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps(expected),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.module.CephadmOrchestrator.get_unique_name")
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_deploy_smb_join_dns(
        self, _run_cephadm, _get_uname, cephadm_module: CephadmOrchestrator
    ):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        _get_uname.return_value = 'tango.briskly'

        spec = SMBSpec(
            cluster_id='foxtrot',
            features=['domain'],
            config_uri='rados://.smb/foxtrot/config2.json',
            join_sources=[
                'rados://.smb/foxtrot/join1.json',
                'rados:mon-config-key:smb/config/foxtrot/join2.json',
            ],
            custom_dns=['10.8.88.103'],
            include_ceph_users=[
                'client.smb.fs.cephfs.share1',
                'client.smb.fs.cephfs.share2',
                'client.smb.fs.fs2.share3',
            ],
        )

        expected = {
            'fsid': 'fsid',
            'name': 'smb.tango.briskly',
            'image': '',
            'deploy_arguments': [],
            'params': {
                'tcp_ports': [445, 9922]
            },
            'meta': {
                'service_name': 'smb',
                'ports': [445, 9922],
                'ip': None,
                'deployed_by': [],
                'rank': None,
                'rank_generation': None,
                'extra_container_args': None,
                'extra_entrypoint_args': None,
            },
            'config_blobs': {
                'cluster_id': 'foxtrot',
                'features': ['domain'],
                'config_uri': 'rados://.smb/foxtrot/config2.json',
                'extra_config_uris': _RGW_STUB_URIS,
                'join_sources': [
                    'rados://.smb/foxtrot/join1.json',
                    'rados:mon-config-key:smb/config/foxtrot/join2.json',
                ],
                'custom_dns': ['10.8.88.103'],
                'config': '',
                'keyring': (
                    '[client.smb.config.tango.briskly]\nkey = None\n\n'
                    '[client.smb.fs.cephfs.share1]\nkey = None\n\n'
                    '[client.smb.fs.cephfs.share2]\nkey = None\n\n'
                    '[client.smb.fs.fs2.share3]\nkey = None\n'
                ),
                'config_auth_entity': 'client.smb.config.tango.briskly',
                'metrics_image': _SAMBA_METRICS_IMAGE,
                'service_ports': {
                    'smb': 445,
                    'smbmetrics': 9922,
                    'ctdb': 4379,
                    'remote-control': 54445,
                },
            },
        }
        with with_host(cephadm_module, 'hostx'):
            with with_service(cephadm_module, spec):
                _run_cephadm.assert_called_with(
                    'hostx',
                    'smb.tango.briskly',
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps(expected),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_smb_tls_feature_cert_in_config_blobs(
        self, _run_cephadm, cephadm_module: CephadmOrchestrator
    ):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks(
                'test',
                {'1.2.3.0/24': {'if0': ['1.2.3.7']}}
            )

            smb_spec = SMBSpec(
                cluster_id='foxtrot',
                service_id='foo',
                config_uri='rados://.smb/foxtrot/config2.json',
                placement=PlacementSpec(hosts=['test']),
                features=[REMOTE_CONTROL],
                ssl_certificates={
                    'remote_control': {
                        'enabled': True,
                        'ssl_cert': ceph_generated_cert,
                        'ssl_key': ceph_generated_key,
                        'ssl_ca_cert': cephadm_root_ca,
                        'certificate_source': 'inline',
                    },
                },
            )
            service_name = smb_spec.service_name()

            with with_service(cephadm_module, smb_spec):
                smb_conf, _ = service_registry.get_service('smb').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test',
                        daemon_id='foo.test.0',
                        service_name=service_name,
                    ))
                )
                files = smb_conf.get('files', {})
                assert files.get('remote_control.ssl.crt') == ceph_generated_cert
                assert files.get('remote_control.ssl.key') == ceph_generated_key
                assert files.get('remote_control.ca.crt') == cephadm_root_ca

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_smb_generate_config_without_rgw_creds_stubs(
        self, _run_cephadm, cephadm_module: CephadmOrchestrator
    ):
        from cephadm.services.smb import SMBService

        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        spec = SMBSpec(
            cluster_id='foxtrot',
            service_id='foo',
            config_uri='rados://.smb/foxtrot/config2.json',
            placement=PlacementSpec(hosts=['test']),
        )

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            with with_service(cephadm_module, spec):
                # a cluster that never had rgw shares has no stub: the
                # daemons are not given any extra config uris
                with patch.object(
                    SMBService, '_lookup_rgw_creds_uris', return_value=[]
                ):
                    smb_conf, _ = service_registry.get_service(
                        'smb'
                    ).generate_config(
                        DaemonDeployContext(CephadmDaemonDeploySpec(
                            host='test',
                            daemon_id='foo.test.0',
                            service_name=spec.service_name(),
                        ))
                    )
                assert 'extra_config_uris' not in smb_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_smb_generate_config_fails_when_rgw_creds_lookup_fails(
        self, _run_cephadm, cephadm_module: CephadmOrchestrator
    ):
        from orchestrator import OrchestratorError

        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        spec = SMBSpec(
            cluster_id='foxtrot',
            service_id='foo',
            config_uri='rados://.smb/foxtrot/config2.json',
            placement=PlacementSpec(hosts=['test']),
        )

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            with with_service(cephadm_module, spec):
                # a daemon must not be deployed without its credentials
                # because the lookup failed
                with patch(
                    'smb.mon_store.MonKeyConfigStore.chunk_keys',
                    side_effect=KeyError('mon'),
                ):
                    with pytest.raises(OrchestratorError, match='foxtrot'):
                        service_registry.get_service('smb').generate_config(
                            DaemonDeployContext(CephadmDaemonDeploySpec(
                                host='test',
                                daemon_id='foo.test.0',
                                service_name=spec.service_name(),
                            ))
                        )

    @patch("cephadm.services.smb.SMBService.allow_colo", return_value=True)
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_smb_tls_feature_cert_remove_after_last_daemon_remove(
        self, _run_cephadm, _allow_colo, cephadm_module: CephadmOrchestrator
    ):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        def _cert_mgr_entries_for(service_name):
            found = []
            listing = cephadm_module.cert_mgr.cert_ls(include_cephadm_signed=True)
            for cert_name, entry in listing.items():
                if isinstance(entry, dict) and service_name in entry.get('certificates', {}):
                    found.append(cert_name)
            return found

        with with_host(cephadm_module, 'host1', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks(
                'host1',
                {'1.2.3.0/24': {'if0': ['1.2.3.7']}}
            )

            smb_spec = SMBSpec(
                cluster_id='foxtrot',
                service_id='foo',
                config_uri='rados://.smb/foxtrot/config2.json',
                placement=PlacementSpec(hosts=['host1'], count_per_host=2),
                features=[REMOTE_CONTROL],
                ssl_certificates={
                    'remote_control': {
                        'enabled': True,
                        'ssl_cert': ceph_generated_cert,
                        'ssl_key': ceph_generated_key,
                        'ssl_ca_cert': cephadm_root_ca,
                        'certificate_source': 'inline',
                    },
                },
            )
            service_name = smb_spec.service_name()

            c = cephadm_module.apply([smb_spec])
            assert wait(cephadm_module, c) == [
                f'Scheduled {service_name} update...'
            ]

            serve = CephadmServe(cephadm_module)
            serve._apply_all_services()

            daemons = cephadm_module.cache.get_daemons_by_service(service_name)
            assert len(daemons) == 2
            assert cephadm_module.cert_mgr.cert_store.get_tlsobject_if_exists('smb_remote_control_ssl_cert', service_name=service_name) is not None
            assert cephadm_module.cert_mgr.key_store.get_tlsobject_if_exists('smb_remote_control_ssl_key', service_name=service_name) is not None
            assert cephadm_module.cert_mgr.cert_store.get_tlsobject_if_exists('smb_remote_control_ca_cert', service_name=service_name) is not None

            daemon1, daemon2 = daemons[0], daemons[1]

            serve._remove_daemon(daemon1.name(), daemon1.hostname)

            remaining = cephadm_module.cache.get_daemons_by_service(service_name)
            assert len(remaining) == 1
            assert remaining[0].name() == daemon2.name()

            assert cephadm_module.cert_mgr.cert_store.get_tlsobject_if_exists('smb_remote_control_ssl_cert', service_name=service_name) is not None
            assert cephadm_module.cert_mgr.key_store.get_tlsobject_if_exists('smb_remote_control_ssl_key', service_name=service_name) is not None
            assert cephadm_module.cert_mgr.cert_store.get_tlsobject_if_exists('smb_remote_control_ca_cert', service_name=service_name) is not None
            entries_after_first_remove = _cert_mgr_entries_for(service_name)
            assert 'smb_remote_control_ssl_cert' in entries_after_first_remove
            assert 'smb_remote_control_ca_cert' in entries_after_first_remove

            serve._remove_daemon(daemon2.name(), daemon2.hostname)

            assert not cephadm_module.cache.get_daemons_by_service(service_name)
            assert cephadm_module.cert_mgr.cert_store.get_tlsobject_if_exists('smb_remote_control_ssl_cert', service_name=service_name) is None
            assert cephadm_module.cert_mgr.key_store.get_tlsobject_if_exists('smb_remote_control_ssl_key', service_name=service_name) is None
            assert cephadm_module.cert_mgr.cert_store.get_tlsobject_if_exists('smb_remote_control_ca_cert', service_name=service_name) is None
            assert _cert_mgr_entries_for(service_name) == []

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_smb_generate_config_log_redacts_secrets(
        self, _run_cephadm, cephadm_module: CephadmOrchestrator, caplog
    ):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        ext_key = 'AQBAAK9ptYayIRAAQ1Bcpti9yMvX2Gl0KMmc4Q=='

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks(
                'test',
                {'1.2.3.0/24': {'if0': ['1.2.3.7']}}
            )

            smb_spec = SMBSpec(
                cluster_id='foxtrot',
                service_id='foo',
                config_uri='rados://.smb/foxtrot/config2.json',
                placement=PlacementSpec(hosts=['test']),
                features=[REMOTE_CONTROL],
                ssl_certificates={
                    'remote_control': {
                        'enabled': True,
                        'ssl_cert': ceph_generated_cert,
                        'ssl_key': ceph_generated_key,
                        'ssl_ca_cert': cephadm_root_ca,
                        'certificate_source': 'inline',
                    },
                },
                ceph_cluster_configs=[
                    SMBExternalCephCluster(
                        alias='exo',
                        fsid='cf05db31-3d4e-4ffd-85ad-753434d5add1',
                        mon_host='[v2:192.168.76.200:3300/0]',
                        user='client.smb.remote1',
                        key=ext_key,
                    )
                ],
            )
            service_name = smb_spec.service_name()

            with with_service(cephadm_module, smb_spec):
                caplog.clear()
                with caplog.at_level(logging.DEBUG, logger='cephadm.services.smb'):
                    smb_conf, _ = service_registry.get_service('smb').generate_config(
                        DaemonDeployContext(CephadmDaemonDeploySpec(
                            host='test',
                            daemon_id='foo.test.0',
                            service_name=service_name,
                        ))
                    )

        files = smb_conf['files']
        assert files['remote_control.ssl.key'] == ceph_generated_key
        assert ext_key in files['exo.ceph.keyring']
        assert smb_conf['keyring']

        # but the debug log shoudn't have secrets
        logged = caplog.text
        assert 'smb generate_config' in logged
        assert 'rados://.smb/foxtrot/config2.json' in logged
        assert 'remote_control.ssl.key' in logged
        assert 'exo.ceph.keyring' in logged
        assert 'PRIVATE KEY' not in logged
        assert ext_key not in logged
        assert smb_conf['keyring'] not in logged


def test_smb_get_dependencies(cephadm_module):
    from cephadm.services.smb import SMBService

    spec = SMBSpec(
        cluster_id='foxtrot',
        features=['domain'],
        config_uri='rados://.smb/foxtrot/config2.json',
        join_sources=[
            'rados:mon-config-key:smb/config/foxtrot/join2.json',
        ],
        include_ceph_users=[
            'client.smb.fs.cephfs.share1',
            'client.smb.fs.cephfs.share2',
            'client.smb.fs.fs2.share3',
        ],
        ceph_cluster_configs=[
            SMBExternalCephCluster(
                alias="exo",
                fsid='cf05db31-3d4e-4ffd-85ad-753434d5add1',
                mon_host='[v2:192.168.76.200:3300/0,v1:192.168.76.200:6789/0]',
                user='client.smb.remote1',
                key='AQBAAK9ptYayIRAAQ1Bcpti9yMvX2Gl0KMmc4Q=='
            )
        ]
    )

    deps = SMBService.get_dependencies(cephadm_module, spec, spec.service_type)
    assert deps == [
        'smb+field:features=domain',
        f'smb+field:rgw_creds_uri={",".join(_RGW_STUB_URIS)}',
        'smb+meta:ceph_cluster_config.exo=sha256:859b001f76df4d184b858b9c3e323ca8ff85a311414d0405f4484d17aa481ef3',
    ]


def test_smb_tls_feature_dependencies(cephadm_module):
    from cephadm.services.smb import SMBService

    spec = SMBSpec(
        cluster_id='foxtrot',
        config_uri='rados://.smb/foxtrot/config2.json',
        ssl_certificates={
            'remote_control': {
                'enabled': True,
                'certificate_source': 'inline',
                'ssl_cert': 'REMOTE-CERT',
                'ssl_key': 'REMOTE-KEY',
                'ssl_ca_cert': 'REMOTE-CA',
            },
            'keybridge': {
                'enabled': True,
                'certificate_source': 'inline',
                'ssl_cert': 'KEYBRIDGE-CERT',
                'ssl_key': 'KEYBRIDGE-KEY',
                'ssl_ca_cert': 'KEYBRIDGE-CA',
            },
        },
    )

    deps = SMBService.get_dependencies(cephadm_module, spec, spec.service_type)

    assert (
        'smb+field:ssl_certificates.remote_control.certificate_source=inline'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.remote_control.ssl_cert='
        f'{utils.config_hash("REMOTE-CERT")}'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.remote_control.ssl_key='
        f'{utils.config_hash("REMOTE-KEY")}'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.remote_control.ssl_ca_cert='
        f'{utils.config_hash("REMOTE-CA")}'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.keybridge.certificate_source=inline'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.keybridge.ssl_cert='
        f'{utils.config_hash("KEYBRIDGE-CERT")}'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.keybridge.ssl_key='
        f'{utils.config_hash("KEYBRIDGE-KEY")}'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.keybridge.ssl_ca_cert='
        f'{utils.config_hash("KEYBRIDGE-CA")}'
        in deps
    )


def test_smb_tls_feature_rotation_changes_dependencies(cephadm_module):
    from cephadm.services.smb import SMBService

    spec = SMBSpec(
        cluster_id='foxtrot',
        config_uri='rados://.smb/foxtrot/config2.json',
        ssl_certificates={
            'remote_control': {
                'enabled': True,
                'certificate_source': 'inline',
                'ssl_cert': 'CERT-1',
                'ssl_key': 'KEY-1',
                'ssl_ca_cert': 'CA-1',
            },
        },
    )
    deps_before = SMBService.get_dependencies(
        cephadm_module, spec, spec.service_type
    )

    spec.ssl_certificates['remote_control'].ssl_cert = 'CERT-2'
    deps_after = SMBService.get_dependencies(
        cephadm_module, spec, spec.service_type
    )

    assert deps_before != deps_after
    assert (
        'smb+field:ssl_certificates.remote_control.ssl_cert='
        f'{utils.config_hash("CERT-1")}'
        in deps_before
    )
    assert (
        'smb+field:ssl_certificates.remote_control.ssl_cert='
        f'{utils.config_hash("CERT-2")}'
        in deps_after
    )


def test_smb_tls_feature_flat_field_fallback_dependencies(cephadm_module):
    from cephadm.services.smb import SMBService

    spec = SMBSpec(
        cluster_id='foxtrot',
        config_uri='rados://.smb/foxtrot/config2.json',
        ssl_certificates={
            'remote_control': {
                'enabled': True,
                'certificate_source': 'reference',
            },
        },
        remote_control_ssl_cert='LEGACY-CERT',
        remote_control_ssl_key='LEGACY-KEY',
        remote_control_ca_cert='LEGACY-CA',
    )

    deps = SMBService.get_dependencies(cephadm_module, spec, spec.service_type)

    assert (
        'smb+field:ssl_certificates.remote_control.certificate_source=reference'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.remote_control.ssl_cert='
        f'{utils.config_hash("LEGACY-CERT")}'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.remote_control.ssl_key='
        f'{utils.config_hash("LEGACY-KEY")}'
        in deps
    )
    assert (
        'smb+field:ssl_certificates.remote_control.ssl_ca_cert='
        f'{utils.config_hash("LEGACY-CA")}'
        in deps
    )


def test_smb_disabled_tls_feature_not_in_dependencies(cephadm_module):
    from cephadm.services.smb import SMBService

    spec = SMBSpec(
        cluster_id='foxtrot',
        config_uri='rados://.smb/foxtrot/config2.json',
        ssl_certificates={
            'remote_control': {
                'enabled': False,
                'certificate_source': 'inline',
                'ssl_cert': 'IGNORED-CERT',
                'ssl_key': 'IGNORED-KEY',
            },
        },
    )

    deps = SMBService.get_dependencies(cephadm_module, spec, spec.service_type)

    assert not any('ssl_certificates.remote_control' in dep for dep in deps)


def test_pool_caps_from_uri(cephadm_module):
    from cephadm.services.smb import SMBService

    smb_service = SMBService(cephadm_module)

    # objects living in the shared .smb pool must be scoped to the
    # cluster's own namespace.
    assert smb_service._pool_caps_from_uri(
        'rados://.smb/foxtrot/config.json'
    ) == [
        'allow r pool=.smb namespace=foxtrot',
        'allow rwx pool=.smb namespace=foxtrot object_prefix cluster.meta.',
    ]

    # the empty-namespace uri shape that RADOSConfigEntry.uri can produce
    # (rados://<pool>//<key>) must still scope the read cap consistently
    # with the existing rwx cap.
    assert smb_service._pool_caps_from_uri(
        'rados://.smb//config.smb'
    ) == [
        'allow r pool=.smb namespace=',
        'allow rwx pool=.smb namespace= object_prefix cluster.meta.',
    ]


def test_smb_rgw_creds_uris_lists_all_chunks_of_the_cluster(cephadm_module):
    from cephadm.services.smb import SMBService

    uris = SMBService._lookup_rgw_creds_uris(cephadm_module, 'foxtrot')

    # legacy stub first, then every chunk in numeric order. other clusters
    # and non-chunk entries are not picked up.
    assert uris == _RGW_STUB_URIS


def test_smb_rgw_creds_uris_legacy_only(cephadm_module):
    from cephadm.services.smb import SMBService

    _set_fake_config_keys(
        cephadm_module, {'smb/config/foxtrot/config.smb': '{}'}
    )

    uris = SMBService._lookup_rgw_creds_uris(cephadm_module, 'foxtrot')

    assert uris == [_RGW_LEGACY_URI]


def test_smb_rgw_creds_uris_unparsable_reply_is_an_orchestrator_error(
    cephadm_module,
):
    from cephadm.services.smb import SMBService
    from orchestrator import OrchestratorError

    # An unusable reply from the mon must not escape as a bare ValueError:
    # the serve loop only survives OrchestratorError. An empty reply (not
    # json) goes through the real store.
    setattr(
        cephadm_module, '_mon_command_mock_config-key_dump', lambda cmd: ''
    )

    with pytest.raises(OrchestratorError, match='foxtrot'):
        SMBService._lookup_rgw_creds_uris(cephadm_module, 'foxtrot')


def test_smb_dependencies_fail_rather_than_drop_rgw_creds_on_lookup_error(
    cephadm_module,
):
    from cephadm.services.smb import SMBService
    from orchestrator import OrchestratorError

    spec = SMBSpec(
        cluster_id='foxtrot',
        config_uri='rados://.smb/foxtrot/config2.json',
    )
    setattr(
        cephadm_module, '_mon_command_mock_config-key_dump', lambda cmd: ''
    )

    # A failed lookup must not be reported as "no rgw credentials": that
    # would change the dependencies and redeploy the daemons without them.
    with pytest.raises(OrchestratorError):
        SMBService.get_dependencies(cephadm_module, spec, spec.service_type)


def test_smb_rgw_creds_uri_dependency_tracks_chunk_set(cephadm_module):
    from cephadm.services.smb import SMBService

    spec = SMBSpec(
        cluster_id='foxtrot',
        config_uri='rados://.smb/foxtrot/config2.json',
    )
    rgw_dep = 'smb+field:rgw_creds_uri='

    def _rgw_deps():
        deps = SMBService.get_dependencies(
            cephadm_module, spec, spec.service_type
        )
        return [d for d in deps if d.startswith(rgw_dep)]

    deps_before = _rgw_deps()
    assert deps_before == [rgw_dep + ','.join(_RGW_STUB_URIS)]

    # a new chunk (e.g. the shares needing another entry) changes the uris
    # the daemons must be deployed with
    keys = dict(_FAKE_CONFIG_KEYS)
    keys['smb/config/foxtrot/rgw.11.json'] = '{}'
    _set_fake_config_keys(cephadm_module, keys)
    deps_added = _rgw_deps()
    assert deps_added != deps_before
    assert deps_added == [
        rgw_dep + ','.join(_RGW_STUB_URIS + [f'{_RGW_URI_BASE}/rgw.11.json'])
    ]

    # removing the chunks leaves only the legacy stub: the test mgr reports
    # every key as existing, so the legacy stub is always listed
    _set_fake_config_keys(cephadm_module, {})
    deps_removed = _rgw_deps()
    assert deps_removed == [rgw_dep + _RGW_LEGACY_URI]


def test_smb_rgw_creds_uris_mon_command_failure_is_an_orchestrator_error(
    cephadm_module,
):
    from cephadm.services.smb import SMBService
    from orchestrator import OrchestratorError

    # The test mgr always reports success, so a mon command returning an
    # error (which the store raises as KeyError) is injected by patching the
    # Store method. The unparsable reply (ValueError) case is covered above
    # through the real store.
    with patch(
        'smb.mon_store.MonKeyConfigStore.chunk_keys',
        side_effect=KeyError('mon'),
    ):
        with pytest.raises(OrchestratorError, match='foxtrot'):
            SMBService._lookup_rgw_creds_uris(cephadm_module, 'foxtrot')


def test_smb_dependencies_without_rgw_creds_stubs(cephadm_module):
    from cephadm.services.smb import SMBService

    spec = SMBSpec(
        cluster_id='foxtrot',
        config_uri='rados://.smb/foxtrot/config2.json',
    )

    # a cluster that never had rgw shares has no stub at all
    with patch.object(SMBService, '_lookup_rgw_creds_uris', return_value=[]):
        deps = SMBService.get_dependencies(
            cephadm_module, spec, spec.service_type
        )

    assert 'smb+field:rgw_creds_uri=' in deps


# the spec is not in the spec store here, and saving the rank map is not
# what this test is about.
@patch('cephadm.inventory.SpecStore.save_rank_map')
def test_fence_old_ranks_logs_only_when_dropping_stale_entries(
    _save_rank_map, cephadm_module, caplog
):
    from cephadm.services.smb import SMBService

    smb_service = SMBService(cephadm_module)
    spec = SMBSpec(
        cluster_id='foxtrot',
        config_uri='rados://.smb/foxtrot/config.json',
        features=['clustered'],
    )

    # a rank map with nothing stale must not put anything in the
    # cluster log.
    rank_map = {0: {0: 'foxtrot.0.0.host1.abcdef'}}
    with caplog.at_level(logging.INFO, logger='cephadm.services.smb'):
        smb_service.fence_old_ranks(spec, rank_map, 1)
    assert rank_map == {0: {0: 'foxtrot.0.0.host1.abcdef'}}
    assert not [r for r in caplog.records if r.levelno >= logging.INFO]

    # an old generation and a rank past num_ranks are dropped, and each
    # one is reported.
    caplog.clear()
    rank_map = {
        0: {0: 'foxtrot.0.0.host1.abcdef', 1: 'foxtrot.0.1.host2.ghijkl'},
        1: {0: 'foxtrot.1.0.host3.mnopqr'},
    }
    with caplog.at_level(logging.INFO, logger='cephadm.services.smb'):
        smb_service.fence_old_ranks(spec, rank_map, 1)
    assert rank_map == {0: {1: 'foxtrot.0.1.host2.ghijkl'}}
    info = [r.getMessage() for r in caplog.records if r.levelno >= logging.INFO]
    assert len(info) == 2
    assert 'Dropping stale rank 0 generation 0 from smb.foxtrot' in info
    assert 'Dropping stale rank 1 from smb.foxtrot' in info
