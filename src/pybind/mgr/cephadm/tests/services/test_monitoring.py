from typing import Dict, List, Pattern
from textwrap import dedent
import json
import re
import urllib.parse
import yaml
import pytest
from unittest.mock import Mock, patch, ANY, MagicMock

from cephadm.serve import CephadmServe
from cephadm.services.service_registry import service_registry
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, DaemonDeployContext, _get_dashboard_server_addr
from cephadm.services.monitoring import AlertmanagerService, PrometheusService
from cephadm.services.service_discovery import SD_USERNAME_KEY, SD_PASSWORD_KEY
from cephadm.services.smb import SMBSpec
from cephadm.module import CephadmOrchestrator
from ceph.deployment.service_spec import (
    AlertManagerSpec,
    CephExporterSpec,
    GrafanaSpec,
    IngressSpec,
    MonitoringSpec,
    NvmeofServiceSpec,
    PlacementSpec,
    PrometheusSpec,
    RGWSpec,
    ServiceSpec,
    MgmtGatewaySpec,
    OAuth2ProxySpec
)
from cephadm.tests.fixtures import with_host, with_service, _run_cephadm, async_side_effect
from cephadm.tlsobject_types import TLSCredentials


cephadm_root_ca = """-----BEGIN CERTIFICATE-----\nMIIE7DCCAtSgAwIBAgIUE8b2zZ64geu2ns3Zfn3/4L+Cf6MwDQYJKoZIhvcNAQEL\nBQAwFzEVMBMGA1UEAwwMY2VwaGFkbS1yb290MB4XDTI0MDYyNjE0NDA1M1oXDTM0\nMDYyNzE0NDA1M1owFzEVMBMGA1UEAwwMY2VwaGFkbS1yb290MIICIjANBgkqhkiG\n9w0BAQEFAAOCAg8AMIICCgKCAgEAsZRJsdtTr9GLG1lWFql5SGc46ldFanNJd1Gl\nqXq5vgZVKRDTmNgAb/XFuNEEmbDAXYIRZolZeYKMHfn0pouPRSel0OsC6/02ZUOW\nIuN89Wgo3IYleCFpkVIumD8URP3hwdu85plRxYZTtlruBaTRH38lssyCqxaOdEt7\nAUhvYhcMPJThB17eOSQ73mb8JEC83vB47fosI7IhZuvXvRSuZwUW30rJanWNhyZq\neS2B8qw2RSO0+77H6gA4ftBnitfsE1Y8/F9Z/f92JOZuSMQXUB07msznPbRJia3f\nueO8gOc32vxd1A1/Qzp14uX34yEGY9ko2lW226cZO29IVUtXOX+LueQttwtdlpz8\ne6Npm09pXhXAHxV/OW3M28MdXmobIqT/m9MfkeAErt5guUeC5y8doz6/3VQRjFEn\nRpN0WkblgnNAQ3DONPc+Qd9Fi/wZV2X7bXoYpNdoWDsEOiE/eLmhG1A2GqU/mneP\nzQ6u79nbdwTYpwqHpa+PvusXeLfKauzI8lLUJotdXy9EK8iHUofibB61OljYye6B\nG3b8C4QfGsw8cDb4APZd/6AZYyMx/V3cGZ+GcOV7WvsC8k7yx5Uqasm/kiGQ3EZo\nuNenNEYoGYrjb8D/8QzqNUTwlEh27/ps80tO7l2GGTvWVZL0PRZbmLDvO77amtOf\nOiRXMoUCAwEAAaMwMC4wGwYDVR0RBBQwEocQAAAAAAAAAAAAAAAAAAAAATAPBgNV\nHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4ICAQAxwzX5AhYEWhTV4VUwUj5+\nqPdl4Q2tIxRokqyE+cDxoSd+6JfGUefUbNyBxDt0HaBq8obDqqrbcytxnn7mpnDu\nhtiauY+I4Amt7hqFOiFA4cCLi2mfok6g2vL53tvhd9IrsfflAU2wy7hL76Ejm5El\nA+nXlkJwps01Whl9pBkUvIbOn3pXX50LT4hb5zN0PSu957rjd2xb4HdfuySm6nW4\n4GxtVWfmGA6zbC4XMEwvkuhZ7kD2qjkAguGDF01uMglkrkCJT3OROlNBuSTSBGqt\ntntp5VytHvb7KTF7GttM3ha8/EU2KYaHM6WImQQTrOfiImAktOk4B3lzUZX3HYIx\n+sByO4P4dCvAoGz1nlWYB2AvCOGbKf0Tgrh4t4jkiF8FHTXGdfvWmjgi1pddCNAy\nn65WOCmVmLZPERAHOk1oBwqyReSvgoCFo8FxbZcNxJdlhM0Z6hzKggm3O3Dl88Xl\n5euqJjh2STkBW8Xuowkg1TOs5XyWvKoDFAUzyzeLOL8YSG+gXV22gPTUaPSVAqdb\nwd0Fx2kjConuC5bgTzQHs8XWA930U3XWZraj21Vaa8UxlBLH4fUro8H5lMSYlZNE\nJHRNW8BkznAClaFSDG3dybLsrzrBFAu/Qb5zVkT1xyq0YkepGB7leXwq6vjWA5Pw\nmZbKSphWfh0qipoqxqhfkw==\n-----END CERTIFICATE-----\n"""

ceph_generated_cert = """-----BEGIN CERTIFICATE-----\nMIICxjCCAa4CEQDIZSujNBlKaLJzmvntjukjMA0GCSqGSIb3DQEBDQUAMCExDTAL\nBgNVBAoMBENlcGgxEDAOBgNVBAMMB2NlcGhhZG0wHhcNMjIwNzEzMTE0NzA3WhcN\nMzIwNzEwMTE0NzA3WjAhMQ0wCwYDVQQKDARDZXBoMRAwDgYDVQQDDAdjZXBoYWRt\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAyyMe4DMA+MeYK7BHZMHB\nq7zjliEOcNgxomjU8qbf5USF7Mqrf6+/87XWqj4pCyAW8x0WXEr6A56a+cmBVmt+\nqtWDzl020aoId6lL5EgLLn6/kMDCCJLq++Lg9cEofMSvcZh+lY2f+1p+C+00xent\nrLXvXGOilAZWaQfojT2BpRnNWWIFbpFwlcKrlg2G0cFjV5c1m6a0wpsQ9JHOieq0\nSvwCixajwq3CwAYuuiU1wjI4oJO4Io1+g8yB3nH2Mo/25SApCxMXuXh4kHLQr/T4\n4hqisvG4uJYgKMcSIrWj5o25mclByGi1UI/kZkCUES94i7Z/3ihx4Bad0AMs/9tw\nFwIDAQABMA0GCSqGSIb3DQEBDQUAA4IBAQAf+pwz7Gd7mDwU2LY0TQXsK6/8KGzh\nHuX+ErOb8h5cOAbvCnHjyJFWf6gCITG98k9nxU9NToG0WYuNm/max1y/54f0dtxZ\npUo6KSNl3w6iYCfGOeUIj8isi06xMmeTgMNzv8DYhDt+P2igN6LenqWTVztogkiV\nxQ5ZJFFLEw4sN0CXnrZX3t5ruakxLXLTLKeE0I91YJvjClSBGkVJq26wOKQNHMhx\npWxeydQ5EgPZY+Aviz5Dnxe8aB7oSSovpXByzxURSabOuCK21awW5WJCGNpmqhWK\nZzACBDEstccj57c4OGV0eayHJRsluVr2e9NHRINZA3qdB37e6gsI1xHo\n-----END CERTIFICATE-----\n"""

ceph_generated_key = """-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDLIx7gMwD4x5gr\nsEdkwcGrvOOWIQ5w2DGiaNTypt/lRIXsyqt/r7/ztdaqPikLIBbzHRZcSvoDnpr5\nyYFWa36q1YPOXTbRqgh3qUvkSAsufr+QwMIIkur74uD1wSh8xK9xmH6VjZ/7Wn4L\n7TTF6e2ste9cY6KUBlZpB+iNPYGlGc1ZYgVukXCVwquWDYbRwWNXlzWbprTCmxD0\nkc6J6rRK/AKLFqPCrcLABi66JTXCMjigk7gijX6DzIHecfYyj/blICkLExe5eHiQ\nctCv9PjiGqKy8bi4liAoxxIitaPmjbmZyUHIaLVQj+RmQJQRL3iLtn/eKHHgFp3Q\nAyz/23AXAgMBAAECggEAVoTB3Mm8azlPlaQB9GcV3tiXslSn+uYJ1duCf0sV52dV\nBzKW8s5fGiTjpiTNhGCJhchowqxoaew+o47wmGc2TvqbpeRLuecKrjScD0GkCYyQ\neM2wlshEbz4FhIZdgS6gbuh9WaM1dW/oaZoBNR5aTYo7xYTmNNeyLA/jO2zr7+4W\n5yES1lMSBXpKk7bDGKYY4bsX2b5RLr2Grh2u2bp7hoLABCEvuu8tSQdWXLEXWpXo\njwmV3hc6tabypIa0mj2Dmn2Dmt1ppSO0AZWG/WAizN3f4Z0r/u9HnbVrVmh0IEDw\n3uf2LP5o3msG9qKCbzv3lMgt9mMr70HOKnJ8ohMSKQKBgQDLkNb+0nr152HU9AeJ\nvdz8BeMxcwxCG77iwZphZ1HprmYKvvXgedqWtS6FRU+nV6UuQoPUbQxJBQzrN1Qv\nwKSlOAPCrTJgNgF/RbfxZTrIgCPuK2KM8I89VZv92TSGi362oQA4MazXC8RAWjoJ\nSu1/PHzK3aXOfVNSLrOWvIYeZQKBgQD/dgT6RUXKg0UhmXj7ExevV+c7oOJTDlMl\nvLngrmbjRgPO9VxLnZQGdyaBJeRngU/UXfNgajT/MU8B5fSKInnTMawv/tW7634B\nw3v6n5kNIMIjJmENRsXBVMllDTkT9S7ApV+VoGnXRccbTiDapBThSGd0wri/CuwK\nNWK1YFOeywKBgEDyI/XG114PBUJ43NLQVWm+wx5qszWAPqV/2S5MVXD1qC6zgCSv\nG9NLWN1CIMimCNg6dm7Wn73IM7fzvhNCJgVkWqbItTLG6DFf3/DPODLx1wTMqLOI\nqFqMLqmNm9l1Nec0dKp5BsjRQzq4zp1aX21hsfrTPmwjxeqJZdioqy2VAoGAXR5X\nCCdSHlSlUW8RE2xNOOQw7KJjfWT+WAYoN0c7R+MQplL31rRU7dpm1bLLRBN11vJ8\nMYvlT5RYuVdqQSP6BkrX+hLJNBvOLbRlL+EXOBrVyVxHCkDe+u7+DnC4epbn+N8P\nLYpwqkDMKB7diPVAizIKTBxinXjMu5fkKDs5n+sCgYBbZheYKk5M0sIxiDfZuXGB\nkf4mJdEkTI1KUGRdCwO/O7hXbroGoUVJTwqBLi1tKqLLarwCITje2T200BYOzj82\nqwRkCXGtXPKnxYEEUOiFx9OeDrzsZV00cxsEnX0Zdj+PucQ/J3Cvd0dWUspJfLHJ\n39gnaegswnz9KMQAvzKFdg==\n-----END PRIVATE KEY-----\n"""


class TestMonitoring:
    def _get_config(self, url: str) -> str:

        return f"""
        # This file is generated by cephadm.
        # See https://prometheus.io/docs/alerting/configuration/ for documentation.

        global:
          resolve_timeout: 5m
          http_config:
            tls_config:
              insecure_skip_verify: true

        route:
          receiver: 'default'
          routes:
            - group_by: ['alertname']
              group_wait: 10s
              group_interval: 10s
              repeat_interval: 1h
              receiver: 'ceph-dashboard'

        receivers:
        - name: 'default'
          webhook_configs:
        - name: 'custom-receiver'
          webhook_configs:
        - name: 'ceph-dashboard'
          webhook_configs:
          - url: '{url}/api/prometheus_receiver'
        """

    @pytest.mark.parametrize(
        "dashboard_url,expected_yaml_url",
        [
            # loopback address
            ("http://[::1]:8080", "http://localhost:8080"),
            # IPv6
            (
                "http://[2001:db8:4321:0000:0000:0000:0000:0000]:8080",
                "http://[2001:db8:4321:0000:0000:0000:0000:0000]:8080",
            ),
            # IPv6 to FQDN
            (
                "http://[2001:db8:4321:0000:0000:0000:0000:0000]:8080",
                "http://mgr.fqdn.test:8080",
            ),
            # IPv4
            (
                "http://192.168.0.123:8080",
                "http://192.168.0.123:8080",
            ),
            # IPv4 to FQDN
            (
                "http://192.168.0.123:8080",
                "http://mgr.fqdn.test:8080",
            ),
        ],
    )
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("mgr_module.MgrModule.get")
    @patch("socket.getfqdn")
    def test_alertmanager_config(
        self,
        mock_getfqdn,
        mock_get,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
        dashboard_url,
        expected_yaml_url,
    ):
        _run_cephadm.side_effect = async_side_effect(("{}", "", 0))
        mock_get.return_value = {"services": {"dashboard": dashboard_url}}
        purl = urllib.parse.urlparse(expected_yaml_url)
        mock_getfqdn.return_value = purl.hostname

        with with_host(cephadm_module, "test"):
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.1']
                },
            })
            with with_service(cephadm_module, AlertManagerSpec('alertmanager',
                                                               networks=['1.2.3.0/24'],
                                                               only_bind_port_on_networks=True)):
                y = dedent(self._get_config(expected_yaml_url)).lstrip()
                _run_cephadm.assert_called_with(
                    'test',
                    "alertmanager.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'alertmanager.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9093, 9094],
                            'port_ips': {"9094": "1.2.3.1"},
                        },
                        "meta": {
                            'service_name': 'alertmanager',
                            'ports': [9093, 9094],
                            'ip': '1.2.3.1',
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": {
                                "alertmanager.yml": y,
                            },
                            "peers": [],
                            "use_url_prefix": False,
                            "ip_to_bind_to": "1.2.3.1",
                        }
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("socket.getfqdn")
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '::1')
    @patch("cephadm.services.monitoring.alertmanager.password_hash", lambda password: 'alertmanager_password_hash')
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: 'cephadm_root_cert')
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials('mycert', 'mykey'))
    def test_alertmanager_config_when_mgmt_gw_enabled(self, _get_fqdn, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        fqdn = 'host1.test'
        _get_fqdn.return_value = fqdn

        with with_host(cephadm_module, 'test'):
            cephadm_module.secure_monitoring_stack = True
            cephadm_module.set_store(AlertmanagerService.USER_CFG_KEY, 'alertmanager_user')
            cephadm_module.set_store(AlertmanagerService.PASS_CFG_KEY, 'alertmanager_plain_password')

            cephadm_module.cache.update_host_networks('test', {
                'fd12:3456:789a::/64': {
                    'if0': ['fd12:3456:789a::10']
                },
            })
            with with_service(cephadm_module, MgmtGatewaySpec("mgmt-gateway")) as _, \
                 with_service(cephadm_module, AlertManagerSpec('alertmanager',
                                                               networks=['fd12:3456:789a::/64'],
                                                               only_bind_port_on_networks=True)):

                y = dedent("""
                # This file is generated by cephadm.
                # See https://prometheus.io/docs/alerting/configuration/ for documentation.

                global:
                  resolve_timeout: 5m
                  http_config:
                    tls_config:
                      insecure_skip_verify: true

                route:
                  receiver: 'default'
                  routes:
                    - group_by: ['alertname']
                      group_wait: 10s
                      group_interval: 10s
                      repeat_interval: 1h
                      receiver: 'ceph-dashboard'

                receivers:
                - name: 'default'
                  webhook_configs:
                - name: 'custom-receiver'
                  webhook_configs:
                - name: 'ceph-dashboard'
                  webhook_configs:
                  - url: 'https://host_fqdn:29443/internal/dashboard/api/prometheus_receiver'
                    http_config:
                      tls_config:
                        insecure_skip_verify: false
                        ca_file: root_cert.pem
                        cert_file: alertmanager.crt
                        key_file: alertmanager.key
                """).lstrip()

                web_config = dedent("""
                tls_server_config:
                  cert_file: alertmanager.crt
                  key_file: alertmanager.key
                  client_auth_type: RequireAndVerifyClientCert
                  client_ca_file: root_cert.pem
                basic_auth_users:
                    alertmanager_user: alertmanager_password_hash
                """).lstrip()

                _run_cephadm.assert_called_with(
                    'test',
                    "alertmanager.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'alertmanager.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9093, 9094],
                            'port_ips': {"9094": "fd12:3456:789a::10"}
                        },
                        "meta": {
                            'service_name': 'alertmanager',
                            'ports': [9093, 9094],
                            'ip': 'fd12:3456:789a::10',
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": {
                                "alertmanager.yml": y,
                                'alertmanager.crt': 'mycert',
                                'alertmanager.key': 'mykey',
                                'web.yml': web_config,
                                'root_cert.pem': 'cephadm_root_cert'
                            },
                            'peers': [],
                            'web_config': '/etc/alertmanager/web.yml',
                            "use_url_prefix": True,
                            "ip_to_bind_to": "fd12:3456:789a::10",
                        }
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("socket.getfqdn")
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '::1')
    @patch("cephadm.services.monitoring.alertmanager.password_hash", lambda password: 'alertmanager_password_hash')
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: 'cephadm_root_cert')
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials('mycert', 'mykey'))
    def test_alertmanager_config_security_enabled(self, _get_fqdn, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        fqdn = 'host1.test'
        _get_fqdn.return_value = fqdn

        with with_host(cephadm_module, 'test'):
            cephadm_module.secure_monitoring_stack = True
            cephadm_module.set_store(AlertmanagerService.USER_CFG_KEY, 'alertmanager_user')
            cephadm_module.set_store(AlertmanagerService.PASS_CFG_KEY, 'alertmanager_plain_password')
            with with_service(cephadm_module, AlertManagerSpec()):

                y = dedent(f"""
                # This file is generated by cephadm.
                # See https://prometheus.io/docs/alerting/configuration/ for documentation.

                global:
                  resolve_timeout: 5m
                  http_config:
                    tls_config:
                      insecure_skip_verify: true

                route:
                  receiver: 'default'
                  routes:
                    - group_by: ['alertname']
                      group_wait: 10s
                      group_interval: 10s
                      repeat_interval: 1h
                      receiver: 'ceph-dashboard'

                receivers:
                - name: 'default'
                  webhook_configs:
                - name: 'custom-receiver'
                  webhook_configs:
                - name: 'ceph-dashboard'
                  webhook_configs:
                  - url: 'http://{fqdn}:8080/api/prometheus_receiver'
                """).lstrip()

                web_config = dedent("""
                tls_server_config:
                  cert_file: alertmanager.crt
                  key_file: alertmanager.key
                basic_auth_users:
                    alertmanager_user: alertmanager_password_hash
                """).lstrip()

                _run_cephadm.assert_called_with(
                    'test',
                    "alertmanager.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'alertmanager.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9093, 9094],
                        },
                        "meta": {
                            'service_name': 'alertmanager',
                            'ports': [9093, 9094],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": {
                                "alertmanager.yml": y,
                                'alertmanager.crt': 'mycert',
                                'alertmanager.key': 'mykey',
                                'web.yml': web_config,
                                'root_cert.pem': 'cephadm_root_cert'
                            },
                            'peers': [],
                            'web_config': '/etc/alertmanager/web.yml',
                            "use_url_prefix": False,
                            "ip_to_bind_to": "",
                        }
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @pytest.mark.parametrize(
        "user_data",
        [
            ({'webhook_urls': ['http://foo.com:9999', 'http://bar.com:1111']}),
            ({'default_webhook_urls': ['http://bar.com:9999', 'http://foo.com:1111']}),
            ({'default_webhook_urls': ['http://bar.com:9999', 'http://foo.com:1111'],
              'webhook_urls': ['http://foo.com:9999', 'http://bar.com:1111']}),
        ],
    )
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("socket.getfqdn")
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '::1')
    @patch("cephadm.services.monitoring.alertmanager.password_hash", lambda password: 'alertmanager_password_hash')
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: 'cephadm_root_cert')
    @patch('cephadm.cert_mgr.CertMgr.generate_cert', lambda instance, fqdn, ip: ('mycert', 'mykey'))
    def test_alertmanager_config_custom_webhook_urls(
        self,
        _get_fqdn,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
        user_data: Dict[str, List[str]]
    ):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        cephadm_module.set_store(AlertmanagerService.USER_CFG_KEY, 'alertmanager_user')
        cephadm_module.set_store(AlertmanagerService.PASS_CFG_KEY, 'alertmanager_plain_password')
        fqdn = 'host1.test'
        _get_fqdn.return_value = fqdn

        print(user_data)

        urls = []
        if 'default_webhook_urls' in user_data:
            urls += user_data['default_webhook_urls']
        if 'webhook_urls' in user_data:
            urls += user_data['webhook_urls']
        tab_over = ' ' * 18  # since we'll be inserting this into an indented string
        webhook_configs_str = '\n'.join(f'{tab_over}- url: \'{u}\'' for u in urls)

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, AlertManagerSpec(user_data=user_data)):

                y = dedent(f"""
                # This file is generated by cephadm.
                # See https://prometheus.io/docs/alerting/configuration/ for documentation.

                global:
                  resolve_timeout: 5m
                  http_config:
                    tls_config:
                      insecure_skip_verify: true

                route:
                  receiver: 'default'
                  routes:
                    - group_by: ['alertname']
                      group_wait: 10s
                      group_interval: 10s
                      repeat_interval: 1h
                      receiver: 'ceph-dashboard'
                      continue: true
                    - group_by: ['alertname']
                      group_wait: 10s
                      group_interval: 10s
                      repeat_interval: 1h
                      receiver: 'custom-receiver'

                receivers:
                - name: 'default'
                  webhook_configs:
                - name: 'custom-receiver'
                  webhook_configs:
{webhook_configs_str}
                - name: 'ceph-dashboard'
                  webhook_configs:
                  - url: 'http://{fqdn}:8080/api/prometheus_receiver'
                """).lstrip()

                _run_cephadm.assert_called_with(
                    'test',
                    "alertmanager.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'alertmanager.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9093, 9094],
                        },
                        "meta": {
                            'service_name': 'alertmanager',
                            'ports': [9093, 9094],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": {
                                "alertmanager.yml": y,
                            },
                            'peers': [],
                            "use_url_prefix": False,
                            "ip_to_bind_to": "",
                        }
                    }),
                    use_current_daemon_image=False,
                    error_ok=True,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("socket.getfqdn")
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '::1')
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: 'cephadm_root_cert')
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials('mycert', 'mykey'))
    @patch('cephadm.services.ceph_exporter.CephExporterService.get_keyring_with_caps', Mock(return_value='[client.ceph-exporter.test]\nkey = fake-secret\n'))
    def test_ceph_exporter_config_security_enabled(self, _get_fqdn, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        fqdn = 'host1.test'
        _get_fqdn.return_value = fqdn

        with with_host(cephadm_module, 'test'):
            cephadm_module.secure_monitoring_stack = True
            with with_service(cephadm_module, CephExporterSpec()):
                _run_cephadm.assert_called_with('test', 'ceph-exporter.test',
                                                ['_orch', 'deploy'], [],
                                                stdin=json.dumps({
                                                    "fsid": "fsid",
                                                    "name": "ceph-exporter.test",
                                                    "image": "",
                                                    "deploy_arguments": [],
                                                    "params": {"tcp_ports": [9926]},
                                                    "meta": {
                                                        "service_name": "ceph-exporter",
                                                        "ports": [9926],
                                                        "ip": None,
                                                        "deployed_by": [],
                                                        "rank": None,
                                                        "rank_generation": None,
                                                        "extra_container_args": None,
                                                        "extra_entrypoint_args": None
                                                    },
                                                    "config_blobs": {
                                                        "config": "",
                                                        "keyring": "[client.ceph-exporter.test]\nkey = fake-secret\n",
                                                        "prio-limit": "5",
                                                        "stats-period": "5",
                                                        "https_enabled": True,
                                                        "files": {
                                                            "ceph-exporter.crt": "mycert",
                                                            "ceph-exporter.key": "mykey"}}}),
                                                error_ok=True,
                                                use_current_daemon_image=False)

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("mgr_module.MgrModule.get")
    @patch("socket.getfqdn")
    def test_node_exporter_config_without_mgmt_gw(
        self,
        mock_getfqdn,
        mock_get,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
    ):
        _run_cephadm.side_effect = async_side_effect(("{}", "", 0))
        fqdn = 'host1.test'
        mock_getfqdn.return_value = fqdn

        with with_host(cephadm_module, "test"):
            with with_service(cephadm_module, MonitoringSpec('node-exporter')):
                _run_cephadm.assert_called_with(
                    'test',
                    "node-exporter.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'node-exporter.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9100],
                        },
                        "meta": {
                            'service_name': 'node-exporter',
                            'ports': [9100],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {}
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials(ceph_generated_cert, ceph_generated_key))
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: cephadm_root_ca)
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("socket.getfqdn")
    def test_node_exporter_config_with_mgmt_gw(
        self,
        mock_getfqdn,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
    ):
        _run_cephadm.side_effect = async_side_effect(("{}", "", 0))
        mock_getfqdn.return_value = 'host1.test'

        y = dedent("""
        tls_server_config:
          cert_file: node_exporter.crt
          key_file: node_exporter.key
          client_auth_type: RequireAndVerifyClientCert
          client_ca_file: root_cert.pem
        """).lstrip()

        with with_host(cephadm_module, "test"):
            with with_service(cephadm_module, MgmtGatewaySpec("mgmt-gateway")) as _, \
                 with_service(cephadm_module, MonitoringSpec('node-exporter')):
                _run_cephadm.assert_called_with(
                    'test',
                    "node-exporter.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'node-exporter.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9100],
                        },
                        "meta": {
                            'service_name': 'node-exporter',
                            'ports': [9100],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": {
                                "web.yml": y,
                                'root_cert.pem': f"{cephadm_root_ca}",
                                'node_exporter.crt': f"{ceph_generated_cert}",
                                'node_exporter.key': f"{ceph_generated_key}",
                            },
                            'web_config': '/etc/node-exporter/web.yml',
                        }
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.module.CephadmOrchestrator._get_mgr_ips", lambda _: ['192.168.100.100', '::1'])
    def test_prometheus_config_security_disabled(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        pool = 'testpool'
        group = 'mygroup'
        s = RGWSpec(service_id="foo", placement=PlacementSpec(count=1), rgw_frontend_type='beast')
        with with_host(cephadm_module, 'test'):
            # host "test" needs to have networks for keepalive to be placed
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.1']
                },
            })
            cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
                'pools': [{'pool': 1, 'pool_name': pool, 'type': 1}]
            })
            with with_service(cephadm_module, MonitoringSpec('node-exporter')) as _, \
                    with_service(cephadm_module, CephExporterSpec('ceph-exporter')) as _, \
                    with_service(cephadm_module, s) as _, \
                    with_service(cephadm_module, AlertManagerSpec('alertmanager')) as _, \
                    with_service(cephadm_module, IngressSpec(service_id='ingress',
                                                             frontend_port=8089,
                                                             monitor_port=8999,
                                                             monitor_user='admin',
                                                             monitor_password='12345',
                                                             keepalived_password='12345',
                                                             virtual_ip="1.2.3.4/32",
                                                             backend_service='rgw.foo',
                                                             enable_stats=True)) as _, \
                    with_service(cephadm_module, NvmeofServiceSpec(service_id=f'{pool}.{group}',
                                                                   group=group,
                                                                   pool=pool)) as _, \
                    with_service(cephadm_module, PrometheusSpec('prometheus',
                                                                networks=['1.2.3.0/24'],
                                                                only_bind_port_on_networks=True)) as _:

                y = dedent("""
                # This file is generated by cephadm.
                global:
                  scrape_interval: 10s
                  evaluation_interval: 10s
                  external_labels:
                    cluster: fsid

                rule_files:
                  - /etc/prometheus/alerting/*

                alerting:
                  alertmanagers:
                    - scheme: http
                      http_sd_configs:
                        - url: http://192.168.100.100:8765/sd/prometheus/sd-config?service=alertmanager
                        - url: http://[::1]:8765/sd/prometheus/sd-config?service=alertmanager

                scrape_configs:
                  - job_name: 'ceph'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    - source_labels: [instance]
                      target_label: instance
                      replacement: 'ceph_cluster'
                    honor_labels: true
                    http_sd_configs:
                    - url: http://192.168.100.100:8765/sd/prometheus/sd-config?service=ceph
                    - url: http://[::1]:8765/sd/prometheus/sd-config?service=ceph

                  - job_name: 'ceph-exporter'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    honor_labels: true
                    http_sd_configs:
                    - url: http://192.168.100.100:8765/sd/prometheus/sd-config?service=ceph-exporter
                    - url: http://[::1]:8765/sd/prometheus/sd-config?service=ceph-exporter

                  - job_name: 'ingress'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    honor_labels: true
                    http_sd_configs:
                    - url: http://192.168.100.100:8765/sd/prometheus/sd-config?service=ingress
                    - url: http://[::1]:8765/sd/prometheus/sd-config?service=ingress

                  - job_name: 'node-exporter'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    honor_labels: true
                    http_sd_configs:
                    - url: http://192.168.100.100:8765/sd/prometheus/sd-config?service=node-exporter
                    - url: http://[::1]:8765/sd/prometheus/sd-config?service=node-exporter

                  - job_name: 'nvmeof'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    honor_labels: true
                    http_sd_configs:
                    - url: http://192.168.100.100:8765/sd/prometheus/sd-config?service=nvmeof
                    - url: http://[::1]:8765/sd/prometheus/sd-config?service=nvmeof



                """).lstrip()

                _run_cephadm.assert_called_with(
                    'test',
                    "prometheus.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'prometheus.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9095],
                            'port_ips': {'8765': '1.2.3.1'}
                        },
                        "meta": {
                            'service_name': 'prometheus',
                            'ports': [9095],
                            'ip': '1.2.3.1',
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": {
                                "prometheus.yml": y,
                                "/etc/prometheus/alerting/custom_alerts.yml": "",
                            },
                            'retention_time': '15d',
                            'retention_size': '0',
                            'ip_to_bind_to': '1.2.3.1',
                            "use_url_prefix": False
                        },
                    }),
                    use_current_daemon_image=False,
                    error_ok=True,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.module.CephadmOrchestrator._get_mgr_ips", lambda _: ['::1'])
    @patch("cephadm.services.monitoring.prometheus.password_hash", lambda password: 'prometheus_password_hash')
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: 'cephadm_root_cert')
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None, ca_cert_required=False: TLSCredentials('mycert', 'mykey'))
    def test_prometheus_sd_credentials_on_security_enabled(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Security enabled at runtime: prometheus gets the stored service
        discovery credentials, which the service discovery server accepts,
        without depending on the server having restarted with auth."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            cephadm_module.secure_monitoring_stack = True
            sd = cephadm_module.http_server.service_discovery
            with with_service(cephadm_module, MonitoringSpec('node-exporter')) as _, \
                    with_service(cephadm_module, PrometheusSpec('prometheus')) as _:
                prom_yml = None
                for call in _run_cephadm.call_args_list:
                    stdin = call.kwargs.get('stdin')
                    if stdin:
                        files = json.loads(stdin).get('config_blobs', {}).get('files', {})
                        prom_yml = files.get('prometheus.yml', prom_yml)
                assert prom_yml is not None, 'prometheus was not deployed'
                sd_configs = [sd_cfg for job in yaml.safe_load(prom_yml)['scrape_configs']
                              for sd_cfg in job.get('http_sd_configs', [])]
                assert sd_configs
                username = cephadm_module.get_store(SD_USERNAME_KEY)
                password = cephadm_module.get_store(SD_PASSWORD_KEY)
                assert username and password
                for sd_cfg in sd_configs:
                    assert sd_cfg['basic_auth'] == {'username': username, 'password': password}
                assert sd.validate_password('localhost', username, password)

    @patch("cephadm.module.CephadmOrchestrator.get_unique_name")
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.module.CephadmOrchestrator._get_mgr_ips", lambda _: ['::1'])
    @patch("cephadm.services.monitoring.prometheus.password_hash", lambda password: 'prometheus_password_hash')
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: 'cephadm_root_cert')
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None, ca_cert_required=False: TLSCredentials('mycert', 'mykey'))
    def test_prometheus_config_security_enabled(self, _run_cephadm, _get_uname, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        _get_uname.return_value = 'test'
        pool = 'testpool'
        group = 'mygroup'
        s = RGWSpec(service_id="foo", placement=PlacementSpec(count=1), rgw_frontend_type='beast')
        smb_spec = SMBSpec(cluster_id='foxtrot', config_uri='rados://.smb/foxtrot/config.json',)

        # the smb service looks up its rgw credential stubs with a prefixed
        # `config-key dump`, which the mon answers with a json object
        setattr(cephadm_module, '_mon_command_mock_config-key_dump', lambda cmd: '{}')

        with with_host(cephadm_module, 'test'):
            cephadm_module.secure_monitoring_stack = True
            cephadm_module.set_store(PrometheusService.USER_CFG_KEY, 'prometheus_user')
            cephadm_module.set_store(PrometheusService.PASS_CFG_KEY, 'prometheus_plain_password')
            cephadm_module.set_store(AlertmanagerService.USER_CFG_KEY, 'alertmanager_user')
            cephadm_module.set_store(AlertmanagerService.PASS_CFG_KEY, 'alertmanager_plain_password')
            cephadm_module.set_store(SD_USERNAME_KEY, 'sd_user')
            cephadm_module.set_store(SD_PASSWORD_KEY, 'sd_password')
            # host "test" needs to have networks for keepalive to be placed
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.1']
                },
            })
            cephadm_module.mock_store_set('_ceph_get', 'osd_map', {
                'pools': [{'pool': 1, 'pool_name': pool, 'type': 1}]
            })
            with with_service(cephadm_module, MonitoringSpec('node-exporter')) as _, \
                    with_service(cephadm_module, smb_spec) as _, \
                    with_service(cephadm_module, CephExporterSpec('ceph-exporter')) as _, \
                    with_service(cephadm_module, s) as _, \
                    with_service(cephadm_module, AlertManagerSpec('alertmanager')) as _, \
                    with_service(cephadm_module, IngressSpec(service_id='ingress',
                                                             frontend_port=8089,
                                                             monitor_port=8999,
                                                             monitor_user='admin',
                                                             monitor_password='12345',
                                                             keepalived_password='12345',
                                                             virtual_ip="1.2.3.4/32",
                                                             backend_service='rgw.foo',
                                                             enable_stats=True)) as _, \
                    with_service(cephadm_module, NvmeofServiceSpec(service_id=f'{pool}.{group}',
                                                                   group=group,
                                                                   pool=pool)) as _, \
                    with_service(cephadm_module, PrometheusSpec('prometheus')) as _:

                web_config = dedent("""
                tls_server_config:
                  cert_file: prometheus.crt
                  key_file: prometheus.key
                basic_auth_users:
                    prometheus_user: prometheus_password_hash
                """).lstrip()

                y = dedent("""
                # This file is generated by cephadm.
                global:
                  scrape_interval: 10s
                  evaluation_interval: 10s
                  external_labels:
                    cluster: fsid

                rule_files:
                  - /etc/prometheus/alerting/*

                alerting:
                  alertmanagers:
                    - scheme: https
                      basic_auth:
                        username: alertmanager_user
                        password: alertmanager_plain_password
                      tls_config:
                        ca_file: root_cert.pem
                        cert_file: prometheus.crt
                        key_file: prometheus.key
                      path_prefix: '/'
                      http_sd_configs:
                        - url: https://[::1]:8765/sd/prometheus/sd-config?service=alertmanager
                          basic_auth:
                            username: sd_user
                            password: sd_password
                          tls_config:
                            ca_file: root_cert.pem
                            cert_file: prometheus.crt
                            key_file: prometheus.key

                scrape_configs:
                  - job_name: 'ceph'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    - source_labels: [instance]
                      target_label: instance
                      replacement: 'ceph_cluster'
                    scheme: https
                    tls_config:
                      ca_file: root_cert.pem
                      cert_file: prometheus.crt
                      key_file: prometheus.key
                    honor_labels: true
                    http_sd_configs:
                    - url: https://[::1]:8765/sd/prometheus/sd-config?service=ceph
                      basic_auth:
                        username: sd_user
                        password: sd_password
                      tls_config:
                        ca_file: root_cert.pem
                        cert_file: prometheus.crt
                        key_file: prometheus.key

                  - job_name: 'ceph-exporter'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    scheme: https
                    tls_config:
                      ca_file: root_cert.pem
                      cert_file: prometheus.crt
                      key_file: prometheus.key
                    honor_labels: true
                    http_sd_configs:
                    - url: https://[::1]:8765/sd/prometheus/sd-config?service=ceph-exporter
                      basic_auth:
                        username: sd_user
                        password: sd_password
                      tls_config:
                        ca_file: root_cert.pem
                        cert_file: prometheus.crt
                        key_file: prometheus.key

                  - job_name: 'ingress'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    scheme: https
                    tls_config:
                      ca_file: root_cert.pem
                      cert_file: prometheus.crt
                      key_file: prometheus.key
                    honor_labels: true
                    http_sd_configs:
                    - url: https://[::1]:8765/sd/prometheus/sd-config?service=ingress
                      basic_auth:
                        username: sd_user
                        password: sd_password
                      tls_config:
                        ca_file: root_cert.pem
                        cert_file: prometheus.crt
                        key_file: prometheus.key

                  - job_name: 'node-exporter'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    scheme: https
                    tls_config:
                      ca_file: root_cert.pem
                      cert_file: prometheus.crt
                      key_file: prometheus.key
                    honor_labels: true
                    http_sd_configs:
                    - url: https://[::1]:8765/sd/prometheus/sd-config?service=node-exporter
                      basic_auth:
                        username: sd_user
                        password: sd_password
                      tls_config:
                        ca_file: root_cert.pem
                        cert_file: prometheus.crt
                        key_file: prometheus.key

                  - job_name: 'nvmeof'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    scheme: https
                    tls_config:
                      ca_file: root_cert.pem
                      cert_file: prometheus.crt
                      key_file: prometheus.key
                    honor_labels: true
                    http_sd_configs:
                    - url: https://[::1]:8765/sd/prometheus/sd-config?service=nvmeof
                      basic_auth:
                        username: sd_user
                        password: sd_password
                      tls_config:
                        ca_file: root_cert.pem
                        cert_file: prometheus.crt
                        key_file: prometheus.key

                  - job_name: 'smb'
                    relabel_configs:
                    - source_labels: [__address__]
                      target_label: cluster
                      replacement: fsid
                    scheme: https
                    tls_config:
                      ca_file: root_cert.pem
                      cert_file: prometheus.crt
                      key_file: prometheus.key
                    honor_labels: true
                    http_sd_configs:
                    - url: https://[::1]:8765/sd/prometheus/sd-config?service=smb
                      basic_auth:
                        username: sd_user
                        password: sd_password
                      tls_config:
                        ca_file: root_cert.pem
                        cert_file: prometheus.crt
                        key_file: prometheus.key



                """).lstrip()

                _run_cephadm.assert_called_with(
                    'test',
                    "prometheus.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'prometheus.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9095],
                        },
                        "meta": {
                            'service_name': 'prometheus',
                            'ports': [9095],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            'files': {
                                'prometheus.yml': y,
                                'root_cert.pem': 'cephadm_root_cert',
                                'web.yml': web_config,
                                'prometheus.crt': 'mycert',
                                'prometheus.key': 'mykey',
                                "/etc/prometheus/alerting/custom_alerts.yml": "",
                            },
                            'retention_time': '15d',
                            'retention_size': '0',
                            'ip_to_bind_to': '',
                            "use_url_prefix": False,
                            'web_config': '/etc/prometheus/web.yml'
                        },
                    }),
                    use_current_daemon_image=False,
                    error_ok=True,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_loki_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('loki')) as _:

                y = dedent("""
                # This file is generated by cephadm.
                auth_enabled: false

                server:
                  http_listen_port: 3100
                  grpc_listen_port: 8080

                common:
                  path_prefix: /loki
                  storage:
                    filesystem:
                      chunks_directory: /loki/chunks
                      rules_directory: /loki/rules
                  replication_factor: 1
                  ring:
                    instance_addr: 127.0.0.1
                    kvstore:
                      store: inmemory

                schema_config:
                  configs:
                    - from: 2020-10-24
                      store: boltdb-shipper
                      object_store: filesystem
                      schema: v11
                      index:
                        prefix: index_
                        period: 24h
                    - from: 2024-05-03
                      store: tsdb
                      object_store: filesystem
                      schema: v13
                      index:
                        prefix: index_
                        period: 24h""").lstrip()

                _run_cephadm.assert_called_with(
                    'test',
                    "loki.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'loki.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [3100],
                        },
                        "meta": {
                            'service_name': 'loki',
                            'ports': [3100],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": {
                                "loki.yml": y
                            },
                        },
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_promtail_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec('mgr')) as _, \
                    with_service(cephadm_module, MonitoringSpec('promtail')) as _:

                y = dedent("""
                # This file is generated by cephadm.
                server:
                  http_listen_port: 9080
                  grpc_listen_port: 0

                positions:
                  filename: /tmp/positions.yaml

                clients:
                  - url: http://:3100/loki/api/v1/push

                scrape_configs:
                - job_name: system
                  static_configs:
                  - labels:
                      job: Cluster Logs
                      __path__: /var/log/ceph/**/*.log""").lstrip()

                _run_cephadm.assert_called_with(
                    'test',
                    "promtail.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'promtail.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [9080],
                        },
                        "meta": {
                            'service_name': 'promtail',
                            'ports': [9080],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": {
                                "promtail.yml": y
                            },
                        },
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_ceph_component_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                daemon_spec = CephadmDaemonDeploySpec('test', 'daemon', 'alloy')
                config, _ = service_registry.get_service('alloy').generate_config(
                    DaemonDeployContext(daemon_spec, MonitoringSpec('alloy')))
                alloy_cfg = config['files']['config.alloy']

                assert 'loki.relabel "ceph_component"' in alloy_cfg
                assert 'forward_to = [loki.process.remove_timestamp.receiver]' in alloy_cfg
                # Generic file rules: ceph-<type> then ceph-client.<type> override
                assert r'.*/ceph-([^.]+)\\.[^/]+\\.log' in alloy_cfg
                assert r'.*/ceph-client\\.([^.]+)\\.[^/]+\\.log' in alloy_cfg
                # ceph.log (cluster log)
                assert r'.*/ceph\\.log$' in alloy_cfg
                assert 'replacement   = "cluster"' in alloy_cfg

    @staticmethod
    def _alloy_config(cephadm_module: CephadmOrchestrator) -> str:
        daemon_spec = CephadmDaemonDeploySpec('test', 'daemon', 'alloy')
        config, _ = service_registry.get_service('alloy').generate_config(
            DaemonDeployContext(daemon_spec, MonitoringSpec('alloy')))
        return config['files']['config.alloy']

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_journal_ceph_daemons_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Journald collects Cephadm units; core daemons are file-only."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                alloy_cfg = self._alloy_config(cephadm_module)

                assert 'loki.source.journal "ceph_daemons"' in alloy_cfg
                assert 'loki.relabel "ceph_journal"' in alloy_cfg
                assert 'relabel_rules = loki.relabel.ceph_journal.rules' in alloy_cfg
                assert 'path          = "/var/log/journal"' in alloy_cfg
                # Generic keep/component: ceph-<fsid>@<type>.<id>
                generic = r'ceph-[^@]+@([^.]+)\\..*'
                assert generic in alloy_cfg
                assert 'action        = "keep"' in alloy_cfg
                assert 'target_label  = "component"' in alloy_cfg
                assert 'replacement   = "$1"' in alloy_cfg
                # Core daemons come from files — drop from journal
                assert r'ceph-[^@]+@(osd|mon|mgr|mds)\\..*' in alloy_cfg
                assert 'action        = "drop"' in alloy_cfg
                # Journal severity → level (used by monitoring filter)
                assert 'source_labels = ["__journal_priority_keyword"]' in alloy_cfg
                assert 'target_label  = "level"' in alloy_cfg
                # Monitoring labeled stack=monitoring (not dropped at relabel)
                assert 'replacement   = "monitoring"' in alloy_cfg
                assert 'target_label  = "stack"' in alloy_cfg
                assert (
                    r'(alloy|loki|promtail|prometheus|grafana|alertmanager|'
                    r'node-exporter|pushgateway|snmp-gateway|mgmt-gateway|'
                    r'oauth2-proxy)'
                    in alloy_cfg
                )
                # Do not promote high-cardinality journal-only labels
                assert 'target_label  = "unit"' not in alloy_cfg
                assert 'target_label  = "comm"' not in alloy_cfg
                assert 'target_label  = "syslog_id"' not in alloy_cfg
                assert 'replacement   = "journald"' not in alloy_cfg
                # Journal → monitoring filter → timestamp strip → write
                assert (
                    'forward_to    = [loki.process.filter_monitoring_noise.receiver]'
                    in alloy_cfg
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_filter_monitoring_noise_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Monitoring journal lines are warn/error-only; self-ingest noise is dropped."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                alloy_cfg = self._alloy_config(cephadm_module)

                assert 'loki.process "filter_monitoring_noise"' in alloy_cfg
                assert (
                    'forward_to = [loki.process.remove_timestamp.receiver]'
                    in alloy_cfg
                )
                # Drop debug/info/notice for monitoring stack
                assert 'stack=\\"monitoring\\"' in alloy_cfg or 'stack="monitoring"' in alloy_cfg
                assert 'level=~\\"debug|info|notice\\"' in alloy_cfg or \
                    'level=~"debug|info|notice"' in alloy_cfg
                assert 'drop_counter_reason = "monitoring_non_warning"' in alloy_cfg
                # Drop scrape / Loki push self-ingest chatter
                assert 'drop_counter_reason = "monitoring_noise"' in alloy_cfg
                assert 'GET /metrics' in alloy_cfg
                assert 'GET /api/health' in alloy_cfg
                assert 'GET /ready' in alloy_cfg
                assert 'POST /loki/api/v1/push' in alloy_cfg
                assert 'finished call' in alloy_cfg
                # File path still bypasses this filter (mgr HTTP errors stay via files)
                assert 'loki.relabel "ceph_component"' in alloy_cfg
                assert 'forward_to = [loki.process.remove_timestamp.receiver]' in alloy_cfg

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_file_component_label_regex(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """File path component rules must map Ceph log filenames to component labels."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                alloy_cfg = self._alloy_config(cephadm_module)

                daemon_pat = re.compile(
                    next(
                        e.encode('utf-8').decode('unicode_escape')
                        for e in re.findall(r'regex\s*=\s*"([^"]+)"', alloy_cfg)
                        if 'ceph-([^.]+)' in e and 'ceph-client' not in e
                    )
                )
                client_pat = re.compile(
                    next(
                        e.encode('utf-8').decode('unicode_escape')
                        for e in re.findall(r'regex\s*=\s*"([^"]+)"', alloy_cfg)
                        if 'ceph-client' in e
                    )
                )
                cluster_pat = re.compile(
                    next(
                        e.encode('utf-8').decode('unicode_escape')
                        for e in re.findall(r'regex\s*=\s*"([^"]+)"', alloy_cfg)
                        if r'ceph\\.log$' in e
                    )
                )

                assert daemon_pat.search('/var/log/ceph/fsid/ceph-osd.0.log').group(1) == 'osd'
                assert daemon_pat.search('/var/log/ceph/fsid/ceph-mon.a.log').group(1) == 'mon'
                assert daemon_pat.search('/var/log/ceph/fsid/ceph-mgr.host1.log').group(1) == 'mgr'
                assert daemon_pat.search('/var/log/ceph/fsid/ceph-mds.fs-a.log').group(1) == 'mds'
                assert client_pat.search(
                    '/var/log/ceph/fsid/ceph-client.rgw.realm.zone.host.log'
                ).group(1) == 'rgw'
                assert client_pat.search(
                    '/var/log/ceph/fsid/ceph-client.nfs.foo.log'
                ).group(1) == 'nfs'
                assert cluster_pat.search('/var/log/ceph/fsid/ceph.log')

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_journal_unit_component_and_core_drop(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Journal unit regex extracts component; core units match the drop rule."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                alloy_cfg = self._alloy_config(cephadm_module)

                unit_re = re.compile(
                    next(
                        e.encode('utf-8').decode('unicode_escape')
                        for e in re.findall(r'regex\s*=\s*"([^"]+)"', alloy_cfg)
                        if e.startswith('ceph-[^@]+@([^.]+)')
                    )
                )
                core_drop_re = re.compile(
                    next(
                        e.encode('utf-8').decode('unicode_escape')
                        for e in re.findall(r'regex\s*=\s*"([^"]+)"', alloy_cfg)
                        if 'osd|mon|mgr|mds' in e
                    )
                )
                monitoring_re = re.compile(
                    next(
                        e.encode('utf-8').decode('unicode_escape')
                        for e in re.findall(r'regex\s*=\s*"([^"]+)"', alloy_cfg)
                        if e.startswith('(alloy|loki|promtail')
                    )
                )

                assert unit_re.match('ceph-abc123@rgw.realm.zone.service').group(1) == 'rgw'
                assert unit_re.match('ceph-abc123@nfs.foo.service').group(1) == 'nfs'
                assert unit_re.match('ceph-abc123@prometheus.a.service').group(1) == 'prometheus'

                for core in ('osd', 'mon', 'mgr', 'mds'):
                    assert core_drop_re.match(f'ceph-abc123@{core}.0.service')

                assert not core_drop_re.match('ceph-abc123@rgw.zone.service')
                assert not core_drop_re.match('ceph-abc123@prometheus.a.service')

                for mon_comp in ('alloy', 'loki', 'prometheus', 'grafana', 'alertmanager'):
                    assert monitoring_re.match(mon_comp)

                assert not monitoring_re.match('rgw')
                assert not monitoring_re.match('osd')

    @staticmethod
    def _alloy_quoted_string(alloy_cfg: str, key: str, containing: str) -> str:
        """Extract a River double-quoted attribute value (handles \\ escapes)."""
        for match in re.finditer(
                rf'{re.escape(key)}\s*=\s*"((?:\\.|[^"\\])*)"', alloy_cfg):
            raw = match.group(1)
            if containing in raw:
                return raw.encode('utf-8').decode('unicode_escape')
        raise AssertionError(f'quoted {key} containing {containing!r} not found')

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_monitoring_noise_drop_expression(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Self-ingest / scrape lines must match the monitoring noise drop regex."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                alloy_cfg = self._alloy_config(cephadm_module)
                noise = self._alloy_quoted_string(
                    alloy_cfg, 'expression', 'POST /loki/api/v1/push')
                noise_re = re.compile(noise)

                should_drop = [
                    'GET /metrics 200 OK',
                    'GET /api/health success',
                    'GET /ready',
                    'ts=1 msg="POST /loki/api/v1/push" status=204',
                    'msg="finished call" method=push',
                    'level=debug scraping target',
                    'LEVEL=DEBUG something',
                ]
                should_keep = [
                    'level=error failed to scrape target',
                    'level=warn datasource timeout',
                    'HTTP 500 from dashboard API',
                    'mgr: error handling REST request',
                ]
                for line in should_drop:
                    assert noise_re.search(line), f'expected drop for: {line!r}'
                for line in should_keep:
                    assert noise_re.search(line) is None, f'unexpected drop for: {line!r}'

    @staticmethod
    def _alloy_timestamp_regex(alloy_cfg: str) -> Pattern:
        """Extract and compile the stage.regex timestamp/body expression.

        Alloy config stores River string escapes (e.g. ``\\d``); unescape once so
        Python ``re`` sees the same pattern Alloy's regex engine would.
        """
        expressions = re.findall(r'expression\s*=\s*"([^"]+)"', alloy_cfg)
        capture = next((e for e in expressions if '(?P<ts>' in e and '(?P<body>' in e), None)
        assert capture is not None, 'stage.regex timestamp/body capture expression not found'
        capture_pat = capture.encode('utf-8').decode('unicode_escape')
        return re.compile(capture_pat)

    @staticmethod
    def _alloy_strip_timestamp(capture_re: Pattern, line: str) -> str:
        """Mimic stage.match + stage.output source=body when regex matches."""
        match = capture_re.match(line)
        if match is None:
            return line
        return match.group('body')

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_remove_timestamp_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                daemon_spec = CephadmDaemonDeploySpec('test', 'daemon', 'alloy')
                config, _ = service_registry.get_service('alloy').generate_config(
                    DaemonDeployContext(daemon_spec, MonitoringSpec('alloy')))
                alloy_cfg = config['files']['config.alloy']

                assert 'loki.process "remove_timestamp"' in alloy_cfg
                assert 'forward_to = [loki.write.default.receiver]' in alloy_cfg
                assert 'stage.regex' in alloy_cfg
                assert 'stage.timestamp' in alloy_cfg
                assert 'source            = "ts"' in alloy_cfg
                assert 'format            = "2006-01-02T15:04:05.999999-0700"' in alloy_cfg
                assert 'action_on_failure = "skip"' in alloy_cfg
                assert 'stage.match' in alloy_cfg
                assert 'stage.output' in alloy_cfg
                assert 'source = "body"' in alloy_cfg
                # Ceph append_time() format → ts + body (River-escaped in config)
                assert (
                    r'^(?P<ts>\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{3,6}[+-]\\d{4})'
                    r'\\s+(?P<body>.*)$'
                    in alloy_cfg
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_timestamp_capture_regex(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """stage.regex must extract the leading Ceph timestamp into the 'ts' group."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                daemon_spec = CephadmDaemonDeploySpec('test', 'daemon', 'alloy')
                config, _ = service_registry.get_service('alloy').generate_config(
                    DaemonDeployContext(daemon_spec, MonitoringSpec('alloy')))
                capture_re = self._alloy_timestamp_regex(config['files']['config.alloy'])

                positive_cases = [
                    (
                        '2024-03-15T12:34:56.789012+0530 7f8a osd.0 some message',
                        '2024-03-15T12:34:56.789012+0530',
                    ),
                    (
                        '2024-10-25T14:34:49.947+0000 7f74aba5a640 10 osd.3 pg_epoch: 36',
                        '2024-10-25T14:34:49.947+0000',
                    ),
                    (
                        '2024-03-15T12:34:56.789+0530 mon.a hello',
                        '2024-03-15T12:34:56.789+0530',
                    ),
                    (
                        '2024-03-15T12:34:56.789012-0700 osd.0 west coast',
                        '2024-03-15T12:34:56.789012-0700',
                    ),
                    (
                        '2024-03-15T00:00:00.000000+0000 midnight utc',
                        '2024-03-15T00:00:00.000000+0000',
                    ),
                ]
                for line, expected_ts in positive_cases:
                    match = capture_re.match(line)
                    assert match is not None, f'expected capture for: {line!r}'
                    assert match.group('ts') == expected_ts

                negative_cases = [
                    '',
                    'osd.0 no timestamp here',
                    'debug not a timestamp line',
                    'prefix 2024-03-15T12:34:56.789012+0530 mid-line',
                    '2024-03-15 only-date',
                    '2024-03-15T12:34 missing-seconds msg',
                    '2024-03-15T12:34:56Z no-numeric-offset',
                    '2024-03-15 12:34:56.789012+0530 space-separator',
                    '2024-03-15T12:34:56+0530 no-fractional',
                    '2024-03-15T12:34:56.789012+05:30 colon-offset',
                    '15/03/2024 12:34:56 slash-date msg',
                    '[2024-03-15T12:34:56.789012+0530] bracketed',
                    '1710502496 epoch seconds msg',
                    '2024-3-15T12:34:56.789012+0530 unpadded-month',
                    '24-03-15T12:34:56.789012+0530 two-digit-year',
                ]
                for line in negative_cases:
                    assert capture_re.match(line) is None, f'unexpected capture for: {line!r}'

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_alloy_timestamp_body_output(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """stage.output must emit only the body; non-matching lines stay intact."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, MonitoringSpec('alloy')):
                daemon_spec = CephadmDaemonDeploySpec('test', 'daemon', 'alloy')
                config, _ = service_registry.get_service('alloy').generate_config(
                    DaemonDeployContext(daemon_spec, MonitoringSpec('alloy')))
                capture_re = self._alloy_timestamp_regex(config['files']['config.alloy'])

                cases = [
                    (
                        '2024-03-15T12:34:56.789012+0530 7f8a osd.0 some message',
                        '7f8a osd.0 some message',
                    ),
                    (
                        '2024-10-25T14:34:49.947+0000 7f74aba5a640 10 osd.3 pg_epoch: 36',
                        '7f74aba5a640 10 osd.3 pg_epoch: 36',
                    ),
                    (
                        '2024-03-15T12:34:56.789+0530 mon.a hello',
                        'mon.a hello',
                    ),
                    (
                        '2024-03-15T12:34:56.789012-0700 osd.0 west coast',
                        'osd.0 west coast',
                    ),
                    (
                        '2024-03-15T00:00:00.000000+0000 midnight utc',
                        'midnight utc',
                    ),
                    (
                        '2024-03-15T12:34:56.789012+0530\ttab-separated msg',
                        'tab-separated msg',
                    ),
                    (
                        '2024-03-15T12:34:56.789012+0530   multi space msg',
                        'multi space msg',
                    ),
                    # Non-matching → unchanged (incl. journal-style lines)
                    ('', ''),
                    ('osd.0 no timestamp here', 'osd.0 no timestamp here'),
                    ('nfs ganesha: export ready', 'nfs ganesha: export ready'),
                    (
                        'prefix 2024-03-15T12:34:56.789012+0530 mid-line',
                        'prefix 2024-03-15T12:34:56.789012+0530 mid-line',
                    ),
                    (
                        '2024-03-15T12:34:56.789012+0530no-space',
                        '2024-03-15T12:34:56.789012+0530no-space',
                    ),
                    (
                        '2024-03-15 12:34:56.789012+0530 space-separator',
                        '2024-03-15 12:34:56.789012+0530 space-separator',
                    ),
                    (
                        '2024-03-15T12:34:56.789012+05:30 colon-offset',
                        '2024-03-15T12:34:56.789012+05:30 colon-offset',
                    ),
                ]
                for line, expected in cases:
                    got = self._alloy_strip_timestamp(capture_re, line)
                    assert got == expected, f'line={line!r} expected={expected!r} got={got!r}'
                    if expected:
                        assert got != '', f'body incorrectly emptied for: {line!r}'

    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    def test_post_remove_no_op_when_other_daemons_remain_on_same_host_host_scope(
            self, cephadm_module: CephadmOrchestrator):
        """
        HOST-scope service: when a sibling daemon is still running on the same
        """
        cephadm_module._init_cert_mgr()
        cm = cephadm_module.cert_mgr
        host = 'host1'

        with with_host(cephadm_module, host):
            grafana_svc = service_registry.get_service('grafana')
            svc_name = 'grafana'

            # Seed a HOST-scoped inline cert for this host
            cm.save_cert(grafana_svc.cert_name, ceph_generated_cert,
                         host=host, user_made=True, editable=False)
            cm.save_key(grafana_svc.key_name, ceph_generated_key,
                        host=host, user_made=True, editable=False)

            assert cm.get_cert(grafana_svc.cert_name, host=host) is not None
            assert cm.get_key(grafana_svc.key_name, host=host) is not None

            mock_entry = MagicMock()
            mock_entry.spec = MagicMock()
            mock_entry.spec.ssl = True
            mock_entry.spec.certificate_source = 'inline'
            mock_spec_store = MagicMock()
            mock_spec_store.__contains__ = MagicMock(return_value=True)
            mock_spec_store.__getitem__ = MagicMock(return_value=mock_entry)

            daemon = MagicMock()
            daemon.daemon_type = 'grafana'
            daemon.daemon_id = 'host1.0'
            daemon.hostname = host
            daemon.name.return_value = f'grafana.{daemon.daemon_id}'
            daemon.service_name.return_value = svc_name

            # Sibling still on the same host
            sibling = MagicMock()
            sibling.hostname = host
            sibling.name.return_value = 'grafana.host1.1'

            with patch.object(cephadm_module, 'spec_store', mock_spec_store), \
                 patch.object(cephadm_module.cache, 'get_daemons_by_service',
                              return_value=[daemon, sibling]):
                grafana_svc.post_remove(daemon, is_failed_deploy=False)

            # Cert must still be present — sibling is still on host1
            assert cm.get_cert(grafana_svc.cert_name, host=host) is not None
            assert cm.get_key(grafana_svc.key_name, host=host) is not None

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '1::4')
    @patch("cephadm.module.CephadmOrchestrator.get_fqdn", lambda a, b: 'host_fqdn')
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: cephadm_root_ca)
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials(ceph_generated_cert, ceph_generated_key))
    def test_grafana_config_with_mgmt_gw_and_ouath2_proxy(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(("{}", "", 0))

        def inline_certificate(multi_line_cert):
            """
            Converts a multi-line certificate into a one-line string with escaped newlines.
            """
            return '\\n'.join([line.strip() for line in multi_line_cert.splitlines()])

        oneline_cephadm_root_ca = inline_certificate(cephadm_root_ca)
        oneline_ceph_generated_cert = inline_certificate(ceph_generated_cert)
        oneline_ceph_generated_key = inline_certificate(ceph_generated_key)

        y = dedent(f"""
             # This file is generated by cephadm.
             apiVersion: 1

             deleteDatasources:
               - name: 'Dashboard1'
                 orgId: 1

             datasources:
               - name: 'Dashboard1'
                 type: 'prometheus'
                 access: 'proxy'
                 orgId: 1
                 url: 'https://host_fqdn:29443/internal/prometheus'
                 basicAuth: true
                 isDefault: true
                 editable: false
                 basicAuthUser: admin
                 jsonData:
                    graphiteVersion: "1.1"
                    tlsAuth: true
                    tlsAuthWithCACert: true
                    tlsSkipVerify: false
                 secureJsonData:
                   basicAuthPassword: admin
                   tlsCACert: "{oneline_cephadm_root_ca}"
                   tlsClientCert: "{oneline_ceph_generated_cert}"
                   tlsClientKey: "{oneline_ceph_generated_key}"

               - name: 'Loki'
                 type: 'loki'
                 access: 'proxy'
                 url: ''
                 basicAuth: false
                 isDefault: false
                 editable: false""").lstrip()

        oauth2_spec = OAuth2ProxySpec(provider_display_name='my_idp_provider',
                                      client_id='my_client_id',
                                      client_secret='my_client_secret',
                                      oidc_issuer_url='http://192.168.10.10:8888/dex',
                                      cookie_secret='kbAEM9opAmuHskQvt0AW8oeJRaOM2BYy5Loba0kZ0SQ=',
                                      ssl_cert=ceph_generated_cert,
                                      ssl_key=ceph_generated_key)

        with with_host(cephadm_module, "test"):
            cephadm_module.cert_mgr.save_cert('grafana_ssl_cert', ceph_generated_cert, host='test')
            cephadm_module.cert_mgr.save_key('grafana_ssl_key', ceph_generated_key, host='test')
            with with_service(cephadm_module, PrometheusSpec("prometheus")) as _, \
                 with_service(cephadm_module, MgmtGatewaySpec("mgmt-gateway")) as _, \
                 with_service(cephadm_module, oauth2_spec) as _, \
                 with_service(cephadm_module, ServiceSpec("mgr")) as _, with_service(
                     cephadm_module, GrafanaSpec("grafana")
            ) as _:
                files = {
                    'grafana.ini': dedent("""
                        # This file is generated by cephadm.
                        [users]
                          default_theme = light
                        [auth.anonymous]
                          enabled = true
                          org_name = 'Main Org.'
                          org_role = 'Viewer'
                        [server]
                          domain = 'host_fqdn'
                          protocol = https
                          cert_file = /etc/grafana/certs/cert_file
                          cert_key = /etc/grafana/certs/cert_key
                          http_port = 3000
                          http_addr = ::
                          root_url = %(protocol)s://%(domain)s:%(http_port)s/grafana/
                          serve_from_sub_path = true
                        [snapshots]
                          external_enabled = false
                        [security]
                          disable_initial_admin_creation = true
                          cookie_secure = true
                          cookie_samesite = none
                          allow_embedding = true
                        [auth]
                          disable_login_form = true
                        [auth.proxy]
                          enabled = true
                          header_name = X-WEBAUTH-USER
                          header_property = username
                          auto_sign_up = true
                          sync_ttl = 15
                          whitelist = 1::4
                          headers_encoded = false
                          enable_login_token = false
                          headers = Role:X-WEBAUTH-ROLE
                        [analytics]
                          check_for_updates = false
                          reporting_enabled = false
                        [plugins]
                          check_for_plugin_updates = false
                          public_key_retrieval_disabled = true""").lstrip(),  # noqa: W291
                    "provisioning/datasources/ceph-dashboard.yml": y,
                    'certs/cert_file': dedent(f"""
                        # generated by cephadm\n{ceph_generated_cert}""").lstrip(),
                    'certs/cert_key': dedent(f"""
                        # generated by cephadm\n{ceph_generated_key}""").lstrip(),
                    'provisioning/dashboards/default.yml': dedent("""
                        # This file is generated by cephadm.
                        apiVersion: 1

                        providers:
                          - name: 'Ceph Dashboard'
                            orgId: 1
                            folder: ''
                            type: file
                            disableDeletion: false
                            updateIntervalSeconds: 3
                            editable: false
                            options:
                              path: '/etc/grafana/provisioning/dashboards'""").lstrip(),
                }

                _run_cephadm.assert_called_with(
                    'test',
                    "grafana.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'grafana.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [3000],
                        },
                        "meta": {
                            'service_name': 'grafana',
                            'ports': [3000],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": files,
                        },
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '1::4')
    @patch("cephadm.module.CephadmOrchestrator.get_fqdn", lambda a, b: 'host_fqdn')
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: cephadm_root_ca)
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials(ceph_generated_cert, ceph_generated_key))
    def test_grafana_config_with_mgmt_gw(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(("{}", "", 0))

        def inline_certificate(multi_line_cert):
            """
            Converts a multi-line certificate into a one-line string with escaped newlines.
            """
            return '\\n'.join([line.strip() for line in multi_line_cert.splitlines()])

        oneline_cephadm_root_ca = inline_certificate(cephadm_root_ca)
        oneline_ceph_generated_cert = inline_certificate(ceph_generated_cert)
        oneline_ceph_generated_key = inline_certificate(ceph_generated_key)

        y = dedent(f"""
             # This file is generated by cephadm.
             apiVersion: 1

             deleteDatasources:
               - name: 'Dashboard1'
                 orgId: 1

             datasources:
               - name: 'Dashboard1'
                 type: 'prometheus'
                 access: 'proxy'
                 orgId: 1
                 url: 'https://host_fqdn:29443/internal/prometheus'
                 basicAuth: true
                 isDefault: true
                 editable: false
                 basicAuthUser: admin
                 jsonData:
                    graphiteVersion: "1.1"
                    tlsAuth: true
                    tlsAuthWithCACert: true
                    tlsSkipVerify: false
                 secureJsonData:
                   basicAuthPassword: admin
                   tlsCACert: "{oneline_cephadm_root_ca}"
                   tlsClientCert: "{oneline_ceph_generated_cert}"
                   tlsClientKey: "{oneline_ceph_generated_key}"

               - name: 'Loki'
                 type: 'loki'
                 access: 'proxy'
                 url: ''
                 basicAuth: false
                 isDefault: false
                 editable: false""").lstrip()

        with with_host(cephadm_module, "test"):
            with with_service(
                cephadm_module, PrometheusSpec("prometheus")
            ) as _, with_service(cephadm_module, MgmtGatewaySpec("mgmt-gateway")) as _, \
                with_service(cephadm_module, ServiceSpec("mgr")) as _, with_service(
                cephadm_module, GrafanaSpec("grafana")
            ) as _:
                cephadm_module.cert_mgr.save_self_signed_cert_key_pair('grafana',
                                                                       TLSCredentials(ceph_generated_cert, ceph_generated_key),
                                                                       host='test')
                files = {
                    'grafana.ini': dedent("""
                        # This file is generated by cephadm.
                        [users]
                          default_theme = light
                        [auth.anonymous]
                          enabled = true
                          org_name = 'Main Org.'
                          org_role = 'Viewer'
                        [server]
                          domain = 'host_fqdn'
                          protocol = https
                          cert_file = /etc/grafana/certs/cert_file
                          cert_key = /etc/grafana/certs/cert_key
                          http_port = 3000
                          http_addr = ::
                          root_url = %(protocol)s://%(domain)s:%(http_port)s/grafana/
                          serve_from_sub_path = true
                        [snapshots]
                          external_enabled = false
                        [security]
                          disable_initial_admin_creation = true
                          cookie_secure = true
                          cookie_samesite = none
                          allow_embedding = true
                        [analytics]
                          check_for_updates = false
                          reporting_enabled = false
                        [plugins]
                          check_for_plugin_updates = false
                          public_key_retrieval_disabled = true""").lstrip(),  # noqa: W291
                    "provisioning/datasources/ceph-dashboard.yml": y,
                    'certs/cert_file': dedent(f"""
                        # generated by cephadm\n{ceph_generated_cert}""").lstrip(),
                    'certs/cert_key': dedent(f"""
                        # generated by cephadm\n{ceph_generated_key}""").lstrip(),
                    'provisioning/dashboards/default.yml': dedent("""
                        # This file is generated by cephadm.
                        apiVersion: 1

                        providers:
                          - name: 'Ceph Dashboard'
                            orgId: 1
                            folder: ''
                            type: file
                            disableDeletion: false
                            updateIntervalSeconds: 3
                            editable: false
                            options:
                              path: '/etc/grafana/provisioning/dashboards'""").lstrip(),
                }

                _run_cephadm.assert_called_with(
                    'test',
                    "grafana.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'grafana.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [3000],
                        },
                        "meta": {
                            'service_name': 'grafana',
                            'ports': [3000],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": files,
                        },
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '1::4')
    @patch("cephadm.module.CephadmOrchestrator.get_fqdn", lambda a, b: 'host_fqdn')
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials(ceph_generated_cert, ceph_generated_key))
    def test_grafana_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(("{}", "", 0))

        with with_host(cephadm_module, "test"):
            with with_service(
                cephadm_module, PrometheusSpec("prometheus")
            ) as _, with_service(cephadm_module, ServiceSpec("mgr")) as _, with_service(
                cephadm_module, GrafanaSpec("grafana")
            ) as _:
                cephadm_module.cert_mgr.save_self_signed_cert_key_pair('grafana',
                                                                       TLSCredentials(ceph_generated_cert, ceph_generated_key),
                                                                       host='test')
                files = {
                    'grafana.ini': dedent("""
                        # This file is generated by cephadm.
                        [users]
                          default_theme = light
                        [auth.anonymous]
                          enabled = true
                          org_name = 'Main Org.'
                          org_role = 'Viewer'
                        [server]
                          domain = 'host_fqdn'
                          protocol = https
                          cert_file = /etc/grafana/certs/cert_file
                          cert_key = /etc/grafana/certs/cert_key
                          http_port = 3000
                          http_addr = ::
                        [snapshots]
                          external_enabled = false
                        [security]
                          disable_initial_admin_creation = true
                          cookie_secure = true
                          cookie_samesite = none
                          allow_embedding = true
                        [analytics]
                          check_for_updates = false
                          reporting_enabled = false
                        [plugins]
                          check_for_plugin_updates = false
                          public_key_retrieval_disabled = true""").lstrip(),  # noqa: W291
                    'provisioning/datasources/ceph-dashboard.yml': dedent("""
                        # This file is generated by cephadm.
                        apiVersion: 1

                        deleteDatasources:
                          - name: 'Dashboard1'
                            orgId: 1

                        datasources:
                          - name: 'Dashboard1'
                            type: 'prometheus'
                            access: 'proxy'
                            orgId: 1
                            url: 'http://host_fqdn:9095'
                            basicAuth: false
                            isDefault: true
                            editable: false

                          - name: 'Loki'
                            type: 'loki'
                            access: 'proxy'
                            url: ''
                            basicAuth: false
                            isDefault: false
                            editable: false""").lstrip(),
                    'certs/cert_file': dedent(f"""
                        # generated by cephadm\n{ceph_generated_cert}""").lstrip(),
                    'certs/cert_key': dedent(f"""
                        # generated by cephadm\n{ceph_generated_key}""").lstrip(),
                    'provisioning/dashboards/default.yml': dedent("""
                        # This file is generated by cephadm.
                        apiVersion: 1

                        providers:
                          - name: 'Ceph Dashboard'
                            orgId: 1
                            folder: ''
                            type: file
                            disableDeletion: false
                            updateIntervalSeconds: 3
                            editable: false
                            options:
                              path: '/etc/grafana/provisioning/dashboards'""").lstrip(),
                }

                _run_cephadm.assert_called_with(
                    'test',
                    "grafana.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'grafana.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [3000],
                        },
                        "meta": {
                            'service_name': 'grafana',
                            'ports': [3000],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": {
                            "files": files,
                        },
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )

    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '192.0.2.1')
    def test_grafana_initial_admin_pw(self, cephadm_module: CephadmOrchestrator):
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec('mgr')) as _, \
                    with_service(cephadm_module, GrafanaSpec(initial_admin_password='secure')):
                out = service_registry.get_service('grafana').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec('test', 'daemon', 'grafana')))
                assert out == (
                    {
                        'files':
                            {
                                'grafana.ini':
                                    '# This file is generated by cephadm.\n'
                                    '[users]\n'
                                    '  default_theme = light\n'
                                    '[auth.anonymous]\n'
                                    '  enabled = true\n'
                                    "  org_name = 'Main Org.'\n"
                                    "  org_role = 'Viewer'\n"
                                    '[server]\n'
                                    "  domain = 'host_fqdn'\n"
                                    '  protocol = https\n'
                                    '  cert_file = /etc/grafana/certs/cert_file\n'
                                    '  cert_key = /etc/grafana/certs/cert_key\n'
                                    '  http_port = 3000\n'
                                    '  http_addr = 0.0.0.0\n'
                                    '[snapshots]\n'
                                    '  external_enabled = false\n'
                                    '[security]\n'
                                    '  admin_user = admin\n'
                                    '  admin_password = secure\n'
                                    '  cookie_secure = true\n'
                                    '  cookie_samesite = none\n'
                                    '  allow_embedding = true\n'
                                    '[analytics]\n'
                                    '  check_for_updates = false\n'
                                    '  reporting_enabled = false\n'
                                    '[plugins]\n'
                                    '  check_for_plugin_updates = false\n'
                                    '  public_key_retrieval_disabled = true',
                                'provisioning/datasources/ceph-dashboard.yml':
                                    "# This file is generated by cephadm.\n"
                                    "apiVersion: 1\n\n"
                                    'deleteDatasources:\n\n'
                                    'datasources:\n\n'
                                    "  - name: 'Loki'\n"
                                    "    type: 'loki'\n"
                                    "    access: 'proxy'\n"
                                    "    url: ''\n"
                                    '    basicAuth: false\n'
                                    '    isDefault: false\n'
                                    '    editable: false',
                                'certs/cert_file': ANY,
                                'certs/cert_key': ANY,
                                'provisioning/dashboards/default.yml':
                                    '# This file is generated by cephadm.\n'
                                    'apiVersion: 1\n\n'
                                    'providers:\n'
                                    "  - name: 'Ceph Dashboard'\n"
                                    '    orgId: 1\n'
                                    "    folder: ''\n"
                                    '    type: file\n'
                                    '    disableDeletion: false\n'
                                    '    updateIntervalSeconds: 3\n'
                                    '    editable: false\n'
                                    '    options:\n'
                                    "      path: '/etc/grafana/provisioning/dashboards'"
                            }}, ['certificate_source: cephadm-signed', 'secure_monitoring_stack:False'])

    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '192.0.2.1')
    def test_grafana_http_addr_binds_all_by_default_ipv4(self, cephadm_module: CephadmOrchestrator):
        grafana_svc = service_registry.get_service('grafana')
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, GrafanaSpec()):
                ini = grafana_svc.generate_grafana_ini(
                    CephadmDaemonDeploySpec('test', 'daemon', 'grafana'),
                    mgmt_gw_enabled=False,
                    oauth2_enabled=False,
                )
                assert 'http_addr = 0.0.0.0' in ini

    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '1::4')
    def test_grafana_http_addr_binds_all_by_default_ipv6(self, cephadm_module: CephadmOrchestrator):
        grafana_svc = service_registry.get_service('grafana')
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, GrafanaSpec()):
                ini = grafana_svc.generate_grafana_ini(
                    CephadmDaemonDeploySpec('test', 'daemon', 'grafana'),
                    mgmt_gw_enabled=False,
                    oauth2_enabled=False,
                )
                assert 'http_addr = ::' in ini

    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '192.0.2.1')
    def test_grafana_no_anon_access(self, cephadm_module: CephadmOrchestrator):
        # with anonymous_access set to False, expecting the [auth.anonymous] section
        # to not be present in the grafana config. Note that we require an initial_admin_password
        # to be provided when anonymous_access is False
        cephadm_module._init_cert_mgr()
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec('mgr')) as _, \
                    with_service(cephadm_module, GrafanaSpec(anonymous_access=False, initial_admin_password='secure')):
                out = service_registry.get_service('grafana').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec('test', 'daemon', 'grafana')))
                assert out == (
                    {
                        'files':
                            {
                                'grafana.ini':
                                    '# This file is generated by cephadm.\n'
                                    '[users]\n'
                                    '  default_theme = light\n'
                                    '[server]\n'
                                    "  domain = 'host_fqdn'\n"
                                    '  protocol = https\n'
                                    '  cert_file = /etc/grafana/certs/cert_file\n'
                                    '  cert_key = /etc/grafana/certs/cert_key\n'
                                    '  http_port = 3000\n'
                                    '  http_addr = 0.0.0.0\n'
                                    '[snapshots]\n'
                                    '  external_enabled = false\n'
                                    '[security]\n'
                                    '  admin_user = admin\n'
                                    '  admin_password = secure\n'
                                    '  cookie_secure = true\n'
                                    '  cookie_samesite = none\n'
                                    '  allow_embedding = true\n'
                                    '[analytics]\n'
                                    '  check_for_updates = false\n'
                                    '  reporting_enabled = false\n'
                                    '[plugins]\n'
                                    '  check_for_plugin_updates = false\n'
                                    '  public_key_retrieval_disabled = true',
                                'provisioning/datasources/ceph-dashboard.yml':
                                    "# This file is generated by cephadm.\n"
                                    "apiVersion: 1\n\n"
                                    'deleteDatasources:\n\n'
                                    'datasources:\n\n'
                                    "  - name: 'Loki'\n"
                                    "    type: 'loki'\n"
                                    "    access: 'proxy'\n"
                                    "    url: ''\n"
                                    '    basicAuth: false\n'
                                    '    isDefault: false\n'
                                    '    editable: false',
                                'certs/cert_file': ANY,
                                'certs/cert_key': ANY,
                                'provisioning/dashboards/default.yml':
                                    '# This file is generated by cephadm.\n'
                                    'apiVersion: 1\n\n'
                                    'providers:\n'
                                    "  - name: 'Ceph Dashboard'\n"
                                    '    orgId: 1\n'
                                    "    folder: ''\n"
                                    '    type: file\n'
                                    '    disableDeletion: false\n'
                                    '    updateIntervalSeconds: 3\n'
                                    '    editable: false\n'
                                    '    options:\n'
                                    "      path: '/etc/grafana/provisioning/dashboards'"
                            }}, ['certificate_source: cephadm-signed', 'secure_monitoring_stack:False'])

    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '192.0.2.1')
    def test_grafana_not_deployed_without_tls_credentials(self, cephadm_module: CephadmOrchestrator):
        """With ssl enabled and no cert/key available, Grafana is not placed and
        CEPHADM_DAEMON_PLACE_FAIL reports why."""
        from orchestrator import OrchestratorError
        from cephadm.tests.fixtures import wait

        cephadm_module._init_cert_mgr()
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec('mgr')) as _:
                # applied directly: the reference provisioning warning is part of the apply output
                wait(cephadm_module, cephadm_module.apply([GrafanaSpec(certificate_source='reference')]))
                CephadmServe(cephadm_module)._apply_all_services()

                assert cephadm_module.cache.get_daemons_by_service('grafana') == []
                place_fail = cephadm_module.health_checks.get('CEPHADM_DAEMON_PLACE_FAIL')
                assert place_fail is not None
                assert any('Cannot get the TLS certificate/key needed to deploy Grafana on test' in d
                           for d in place_fail['detail'])

                with pytest.raises(OrchestratorError, match='certificate_source: reference'):
                    service_registry.get_service('grafana').generate_config(
                        DaemonDeployContext(CephadmDaemonDeploySpec('test', 'daemon', 'grafana')))

    @pytest.mark.parametrize('cert_host', ['test', 'host_fqdn'])
    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '192.0.2.1')
    def test_grafana_reference_cert_lookup_by_host_name_or_fqdn(self, cert_host, cephadm_module: CephadmOrchestrator):
        """A reference certificate is found whether it was provisioned under the
        orchestrator host name or under the host FQDN."""
        from cephadm.tests.fixtures import wait

        cephadm_module._init_cert_mgr()
        with with_host(cephadm_module, 'test'):
            assert cephadm_module.get_fqdn('test') == 'host_fqdn'
            cephadm_module.cert_mgr.save_cert('grafana_ssl_cert', ceph_generated_cert, host=cert_host,
                                              user_made=True, editable=True)
            cephadm_module.cert_mgr.save_key('grafana_ssl_key', ceph_generated_key, host=cert_host,
                                             user_made=True, editable=True)
            with with_service(cephadm_module, ServiceSpec('mgr')) as _:
                wait(cephadm_module, cephadm_module.apply([GrafanaSpec(certificate_source='reference')]))
                config, _ = service_registry.get_service('grafana').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec('test', 'daemon', 'grafana')))
                assert config['files']['certs/cert_file'] == f'# generated by cephadm\n{ceph_generated_cert}'
                assert config['files']['certs/cert_key'] == f'# generated by cephadm\n{ceph_generated_key}'

    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '192.0.2.1')
    def test_grafana_reconfig_without_tls_credentials_keeps_running_daemon(self, cephadm_module: CephadmOrchestrator):
        """Reconfiguring a running Grafana whose reference cert/key is no longer
        available fails before anything is sent to the host, so the daemon keeps
        its current configuration; the scheduled reconfig stays queued."""
        from orchestrator import OrchestratorError
        from cephadm.tests.fixtures import wait

        cephadm_module._init_cert_mgr()
        with with_host(cephadm_module, 'test'):
            cephadm_module.cert_mgr.save_cert('grafana_ssl_cert', ceph_generated_cert, host='test',
                                              user_made=True, editable=True)
            cephadm_module.cert_mgr.save_key('grafana_ssl_key', ceph_generated_key, host='test',
                                             user_made=True, editable=True)
            with with_service(cephadm_module, ServiceSpec('mgr')) as _:
                wait(cephadm_module, cephadm_module.apply([GrafanaSpec(certificate_source='reference')]))
                CephadmServe(cephadm_module)._apply_all_services()
                [dd] = cephadm_module.cache.get_daemons_by_service('grafana')

                cephadm_module.cert_mgr.rm_key('grafana_ssl_key', host='test')

                with patch('cephadm.serve.CephadmServe._create_daemon') as create_daemon:
                    # direct reconfig
                    with pytest.raises(OrchestratorError, match='Cannot get the TLS certificate/key'):
                        cephadm_module._daemon_action(
                            CephadmDaemonDeploySpec.from_daemon_description(dd), 'reconfig')
                    # reconfig scheduled by 'orch reconfig' and run by the serve loop
                    cephadm_module._schedule_daemon_action(dd.name(), 'reconfig')
                    CephadmServe(cephadm_module)._check_daemons()
                    create_daemon.assert_not_called()

                assert cephadm_module.cache.get_scheduled_daemon_action('test', dd.name()) == 'reconfig'
                assert cephadm_module.cache.get_daemons_by_service('grafana') == [dd]
                # reported on the daemon, as 'orch ps' shows it
                assert any(e.level == 'ERROR' and 'Cannot get the TLS certificate/key' in e.message
                           for e in cephadm_module.events.get_for_daemon(dd.name()))

    @patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('{}'))
    @patch("cephadm.module.CephadmOrchestrator.get_mgr_ip", lambda _: '192.0.2.1')
    def test_grafana_deployed_without_tls_credentials_when_ssl_disabled(self, cephadm_module: CephadmOrchestrator):
        """With ssl disabled, Grafana is configured without TLS credentials."""
        cephadm_module._init_cert_mgr()
        with with_host(cephadm_module, 'test'):
            with with_service(cephadm_module, ServiceSpec('mgr')) as _, \
                    with_service(cephadm_module, GrafanaSpec(ssl=False, protocol='http')):
                config, _ = service_registry.get_service('grafana').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec('test', 'daemon', 'grafana')))
                assert 'protocol = http' in config['files']['grafana.ini']
                assert config['files']['certs/cert_file'] == '# generated by cephadm\n'

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_monitoring_ports(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):

            yaml_str = """service_type: alertmanager
service_name: alertmanager
placement:
    count: 1
spec:
    port: 4200
"""
            yaml_file = yaml.safe_load(yaml_str)
            spec = ServiceSpec.from_json(yaml_file)

            with patch("cephadm.services.monitoring.AlertmanagerService.generate_config", return_value=({}, [])):
                with with_service(cephadm_module, spec):

                    CephadmServe(cephadm_module)._check_daemons()

                    _run_cephadm.assert_called_with(
                        'test',
                        "alertmanager.test",
                        ['_orch', 'deploy'],
                        [],
                        stdin=json.dumps({
                            "fsid": "fsid",
                            "name": 'alertmanager.test',
                            "image": '',
                            "deploy_arguments": [],
                            "params": {
                                'tcp_ports': [4200, 9094],
                            },
                            "meta": {
                                'service_name': 'alertmanager',
                                'ports': [4200, 9094],
                                'ip': None,
                                'deployed_by': [],
                                'rank': None,
                                'rank_generation': None,
                                'extra_container_args': None,
                                'extra_entrypoint_args': None,
                            },
                            "config_blobs": {},
                        }),
                        error_ok=True,
                        use_current_daemon_image=False,
                    )

    @patch("cephadm.services.monitoring.PrometheusService.get_dependencies", lambda *a, **k: [])
    def test_prometheus_config_sets_default_when_missing(self, cephadm_module):

        svc = PrometheusService(cephadm_module)

        daemon_spec = Mock()
        daemon_spec.daemon_type = 'prometheus'
        daemon_spec.service_name = 'prometheus'
        daemon_spec.host = 'test'

        cephadm_module.mon_command = Mock(return_value=(-2, '', ''))
        cephadm_module.check_mon_command = Mock()

        loader = Mock()
        loader.get_source.return_value = ("raw_template_content", None, None)
        cephadm_module.template.engine.env.loader = loader

        cephadm_module.template.render = Mock(return_value="rendered_config")

        cephadm_module._get_security_config = Mock(return_value=(False, False, False))
        cephadm_module._get_alertmanager_credentials = Mock(return_value=(None, None))
        cephadm_module._get_mgr_ips = Mock(return_value=['127.0.0.1'])

        cephadm_module.spec_store = {
            'prometheus': Mock()
        }
        cephadm_module.spec_store['prometheus'].spec = PrometheusSpec('prometheus')

        svc.generate_config(DaemonDeployContext(daemon_spec))

        cephadm_module.check_mon_command.assert_called_once_with({
            'prefix': 'config-key set',
            'key': 'mgr/cephadm/services/prometheus/prometheus.yml',
            'val': "raw_template_content"
        })

    @patch("cephadm.services.monitoring.PrometheusService.get_dependencies", lambda *a, **k: [])
    def test_prometheus_config_does_not_override_existing(self, cephadm_module):

        svc = PrometheusService(cephadm_module)

        daemon_spec = Mock()
        daemon_spec.daemon_type = 'prometheus'
        daemon_spec.service_name = 'prometheus'
        daemon_spec.host = 'test'

        cephadm_module.mon_command = Mock(return_value=(0, 'existing', ''))
        cephadm_module.check_mon_command = Mock()

        cephadm_module.template.render = Mock(return_value="rendered_config")

        cephadm_module._get_security_config = Mock(return_value=(False, False, False))
        cephadm_module._get_alertmanager_credentials = Mock(return_value=(None, None))
        cephadm_module._get_mgr_ips = Mock(return_value=['127.0.0.1'])

        cephadm_module.spec_store = {
            'prometheus': Mock()
        }
        cephadm_module.spec_store['prometheus'].spec = PrometheusSpec('prometheus')

        svc.generate_config(DaemonDeployContext(daemon_spec))

        cephadm_module.check_mon_command.assert_not_called()

    @pytest.mark.parametrize(
        "server_addr,expected",
        [
            ('192.168.200.100', '192.168.200.100'),
            ('::', 'host1.example.com'),
            ('0.0.0.0', 'host1.example.com'),
            (None, 'host1.example.com'),
            ('', 'host1.example.com'),
        ],
    )
    def test_get_dashboard_server_addr(self, server_addr, expected):
        svc = Mock()
        svc.mgr._ceph_get_module_option.return_value = server_addr
        svc.mgr.get_fqdn.return_value = 'host1.example.com'
        assert _get_dashboard_server_addr(svc, 'mgr.host1.abcdef', 'host1') == expected

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("mgr_module.MgrModule.get")
    @patch("socket.getfqdn")
    def test_pushgateway_config_without_mgmt_gw(
        self,
        mock_getfqdn,
        mock_get,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
    ):
        _run_cephadm.side_effect = async_side_effect(("{}", "", 0))
        mock_getfqdn.return_value = 'host1.test'

        with with_host(cephadm_module, "test"):
            with with_service(cephadm_module, MonitoringSpec('pushgateway')):
                _run_cephadm.assert_called_with(
                    'test',
                    ANY,
                    ['_orch', 'deploy'],
                    [],
                    stdin=ANY,
                    error_ok=True,
                    use_current_daemon_image=False,
                )
                last_call = _run_cephadm.call_args
                deploy_data = json.loads(last_call.kwargs.get('stdin', last_call[1][4] if len(last_call[1]) > 4 else '{}'))
                assert deploy_data['name'].startswith('pushgateway.test')
                assert deploy_data['params']['tcp_ports'] == [9091]
                assert deploy_data['meta']['service_name'] == 'pushgateway'
                assert deploy_data['meta']['ports'] == [9091]
                assert deploy_data['config_blobs'] == {}

    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials(ceph_generated_cert, ceph_generated_key))
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: cephadm_root_ca)
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("socket.getfqdn")
    def test_pushgateway_config_with_mgmt_gw(
        self,
        mock_getfqdn,
        _run_cephadm,
        cephadm_module: CephadmOrchestrator,
    ):
        _run_cephadm.side_effect = async_side_effect(("{}", "", 0))
        mock_getfqdn.return_value = 'host1.test'

        y = dedent("""
        tls_server_config:
          cert_file: pushgateway.crt
          key_file: pushgateway.key
          client_auth_type: RequireAndVerifyClientCert
          client_ca_file: root_cert.pem
        """).lstrip()

        with with_host(cephadm_module, "test"):
            with with_service(cephadm_module, MgmtGatewaySpec("mgmt-gateway")) as _, \
                 with_service(cephadm_module, MonitoringSpec('pushgateway')):
                _run_cephadm.assert_called_with(
                    'test',
                    ANY,
                    ['_orch', 'deploy'],
                    [],
                    stdin=ANY,
                    error_ok=True,
                    use_current_daemon_image=False,
                )
                last_call = _run_cephadm.call_args
                deploy_data = json.loads(last_call.kwargs.get('stdin', last_call[1][4] if len(last_call[1]) > 4 else '{}'))
                assert deploy_data['name'].startswith('pushgateway.test')
                assert deploy_data['params']['tcp_ports'] == [9091]
                assert deploy_data['meta']['service_name'] == 'pushgateway'
                assert deploy_data['meta']['ports'] == [9091]
                config_blobs = deploy_data['config_blobs']
                assert config_blobs['files']['web.yml'] == y
                assert config_blobs['files']['root_cert.pem'] == cephadm_root_ca
                assert config_blobs['files']['pushgateway.crt'] == ceph_generated_cert
                assert config_blobs['files']['pushgateway.key'] == ceph_generated_key
                assert config_blobs['web_config'] == '/etc/pushgateway/web.yml'


def _dependency_test_mgr():
    mgr = MagicMock()
    mgr.cache = MagicMock()
    mgr.service_discovery_port = 8765
    mgr.secure_monitoring_stack = False
    mgr._get_security_config.return_value = (False, False, False)
    mgr._get_prometheus_credentials.return_value = (None, None)
    mgr._get_alertmanager_credentials.return_value = (None, None)
    return mgr


def _dependency_test_daemon(name):
    daemon = MagicMock()
    daemon.name.return_value = name
    return daemon


def test_ceph_exporter_get_dependencies():
    from cephadm.services.ceph_exporter import CephExporterService

    mgr = _dependency_test_mgr()
    mgr.secure_monitoring_stack = True
    mgr.cache.get_daemons_by_types.return_value = ['mgmt-gateway.gw1']

    assert CephExporterService.get_dependencies(mgr) == [
        'mgmt-gateway.gw1',
        'secure_monitoring_stack:True',
    ]


def test_grafana_get_dependencies():
    from cephadm import utils
    from cephadm.services.monitoring import GrafanaService

    mgr = _dependency_test_mgr()
    mgr.secure_monitoring_stack = True
    mgr._get_security_config.return_value = (True, True, True)
    mgr._get_prometheus_credentials.return_value = ('prom-user', 'prom-pass')

    def by_service(service_name):
        return {
            'prometheus': [_dependency_test_daemon('prometheus.a')],
            'loki': [_dependency_test_daemon('loki.a')],
            'mgmt-gateway': [_dependency_test_daemon('mgmt-gateway.a')],
            'oauth2-proxy': [_dependency_test_daemon('oauth2-proxy.a')],
        }.get(service_name, [])

    mgr.cache.get_daemons_by_service.side_effect = by_service

    assert GrafanaService.get_dependencies(mgr) == sorted([
        'secure_monitoring_stack:True',
        f'cred:{utils.config_hash("prom-userprom-pass")}',
        'prometheus.a',
        'loki.a',
        'mgmt-gateway.a',
        'oauth2-proxy.a',
    ])


def test_alertmanager_get_dependencies():
    from cephadm import utils

    mgr = _dependency_test_mgr()
    mgr.secure_monitoring_stack = True
    mgr._get_security_config.return_value = (True, False, False)
    mgr._get_alertmanager_credentials.return_value = ('alert-user', 'alert-pass')

    def by_types(types):
        if types == ['alertmanager', 'snmp-gateway', 'mgmt-gateway', 'oauth2-proxy']:
            return ['alertmanager.a', 'snmp-gateway.a', 'oauth2-proxy.a']
        if types == ['mgr']:
            return ['mgr.a']
        return []

    mgr.cache.get_daemons_by_types.side_effect = by_types

    assert AlertmanagerService.get_dependencies(mgr) == sorted([
        'secure_monitoring_stack:True',
        f'cred:{utils.config_hash("alert-useralert-pass")}',
        'alertmanager.a',
        'snmp-gateway.a',
        'oauth2-proxy.a',
        'mgr.a',
    ])


def test_prometheus_get_dependencies():
    from cephadm import utils

    mgr = _dependency_test_mgr()
    mgr.secure_monitoring_stack = True
    mgr._get_security_config.return_value = (True, False, False)
    mgr._get_prometheus_credentials.return_value = ('prom-user', 'prom-pass')
    mgr._get_alertmanager_credentials.return_value = ('alert-user', 'alert-pass')
    mgr.cache.get_daemons_by_service.side_effect = (
        lambda service_name: ['alertmanager.a'] if service_name == 'alertmanager' else []
    )
    mgr.cache.get_daemons_by_type.side_effect = (
        lambda service_name: ['oauth2-proxy.a'] if service_name == 'oauth2-proxy' else []
    )
    mgr.cache.get_daemons_by_types.side_effect = (
        lambda types: ['mgr.a'] if types == ['mgr'] else []
    )
    spec = PrometheusSpec(
        'prometheus',
        remote_write_url='https://remote.example/api/v1/write',
        remote_write_allowed_metrics=['ceph_health_status'],
    )

    with patch.object(
        service_registry,
        'get_services_requiring_monitoring',
        return_value=['alertmanager', 'node-exporter'],
    ):
        deps = PrometheusService.get_dependencies(mgr, spec, 'prometheus')

    assert deps == sorted([
        '8765',
        'secure_monitoring_stack:True',
        f'prom-cred:{utils.config_hash("prom-userprom-pass")}',
        f'alert-cred:{utils.config_hash("alert-useralert-pass")}',
        'alertmanager_configured:True',
        'node-exporter_configured:False',
        'mgmt-gateway_configured:False',
        'oauth2-proxy_configured:True',
        'mgr.a',
        'remote_write_url:https://remote.example/api/v1/write',
        "remote_write_metrics:['ceph_health_status']",
    ])


def test_node_exporter_get_dependencies():
    from cephadm.services.monitoring import NodeExporterService

    mgr = _dependency_test_mgr()
    mgr.secure_monitoring_stack = True
    mgr.cache.get_daemons_by_types.return_value = ['mgmt-gateway.a']

    assert NodeExporterService.get_dependencies(mgr) == [
        'mgmt-gateway.a',
        'secure_monitoring_stack:True',
    ]


def test_alloy_get_dependencies():
    from cephadm.services.monitoring import AlloyService

    mgr = _dependency_test_mgr()
    mgr.cache.get_daemons_by_types.return_value = ['loki.b', 'loki.a']

    assert AlloyService.get_dependencies(mgr) == ['loki.a', 'loki.b']


def test_promtail_get_dependencies():
    from cephadm.services.monitoring import PromtailService

    mgr = _dependency_test_mgr()
    mgr.cache.get_daemons_by_types.return_value = ['loki.b', 'loki.a']

    assert PromtailService.get_dependencies(mgr) == ['loki.a', 'loki.b']
