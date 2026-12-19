import contextlib
import logging
import re
from typing import cast
from unittest.mock import MagicMock, patch, ANY

import pytest

from ceph.utils import datetime_now
from orchestrator import DaemonDescriptionStatus, OrchestratorError

from cephadm import utils
from cephadm.serve import CephadmServe
from cephadm.services.nfs import NFSService
from cephadm.services.service_registry import service_registry
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, DaemonDeployContext
from cephadm.module import CephadmOrchestrator
from ceph.deployment.service_spec import (
    NFSServiceSpec,
    PlacementSpec,
    RGWSpec,
    IngressSpec,
    SpecValidationError,
    CertificateSource,
)
from cephadm.tests.fixtures import with_host, with_service, wait, async_side_effect
from cephadm.tlsobject_types import TLSCredentials


@pytest.fixture(scope='module', autouse=True)
def _init_service_registry():
    """Seed the registry so standalone tests can call get_service() directly."""
    service_registry.init_services(MagicMock())


cephadm_root_ca = """-----BEGIN CERTIFICATE-----\nMIIE7DCCAtSgAwIBAgIUE8b2zZ64geu2ns3Zfn3/4L+Cf6MwDQYJKoZIhvcNAQEL\nBQAwFzEVMBMGA1UEAwwMY2VwaGFkbS1yb290MB4XDTI0MDYyNjE0NDA1M1oXDTM0\nMDYyNzE0NDA1M1owFzEVMBMGA1UEAwwMY2VwaGFkbS1yb290MIICIjANBgkqhkiG\n9w0BAQEFAAOCAg8AMIICCgKCAgEAsZRJsdtTr9GLG1lWFql5SGc46ldFanNJd1Gl\nqXq5vgZVKRDTmNgAb/XFuNEEmbDAXYIRZolZeYKMHfn0pouPRSel0OsC6/02ZUOW\nIuN89Wgo3IYleCFpkVIumD8URP3hwdu85plRxYZTtlruBaTRH38lssyCqxaOdEt7\nAUhvYhcMPJThB17eOSQ73mb8JEC83vB47fosI7IhZuvXvRSuZwUW30rJanWNhyZq\neS2B8qw2RSO0+77H6gA4ftBnitfsE1Y8/F9Z/f92JOZuSMQXUB07msznPbRJia3f\nueO8gOc32vxd1A1/Qzp14uX34yEGY9ko2lW226cZO29IVUtXOX+LueQttwtdlpz8\ne6Npm09pXhXAHxV/OW3M28MdXmobIqT/m9MfkeAErt5guUeC5y8doz6/3VQRjFEn\nRpN0WkblgnNAQ3DONPc+Qd9Fi/wZV2X7bXoYpNdoWDsEOiE/eLmhG1A2GqU/mneP\nzQ6u79nbdwTYpwqHpa+PvusXeLfKauzI8lLUJotdXy9EK8iHUofibB61OljYye6B\nG3b8C4QfGsw8cDb4APZd/6AZYyMx/V3cGZ+GcOV7WvsC8k7yx5Uqasm/kiGQ3EZo\nuNenNEYoGYrjb8D/8QzqNUTwlEh27/ps80tO7l2GGTvWVZL0PRZbmLDvO77amtOf\nOiRXMoUCAwEAAaMwMC4wGwYDVR0RBBQwEocQAAAAAAAAAAAAAAAAAAAAATAPBgNV\nHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4ICAQAxwzX5AhYEWhTV4VUwUj5+\nqPdl4Q2tIxRokqyE+cDxoSd+6JfGUefUbNyBxDt0HaBq8obDqqrbcytxnn7mpnDu\nhtiauY+I4Amt7hqFOiFA4cCLi2mfok6g2vL53tvhd9IrsfflAU2wy7hL76Ejm5El\nA+nXlkJwps01Whl9pBkUvIbOn3pXX50LT4hb5zN0PSu957rjd2xb4HdfuySm6nW4\n4GxtVWfmGA6zbC4XMEwvkuhZ7kD2qjkAguGDF01uMglkrkCJT3OROlNBuSTSBGqt\ntntp5VytHvb7KTF7GttM3ha8/EU2KYaHM6WImQQTrOfiImAktOk4B3lzUZX3HYIx\n+sByO4P4dCvAoGz1nlWYB2AvCOGbKf0Tgrh4t4jkiF8FHTXGdfvWmjgi1pddCNAy\nn65WOCmVmLZPERAHOk1oBwqyReSvgoCFo8FxbZcNxJdlhM0Z6hzKggm3O3Dl88Xl\n5euqJjh2STkBW8Xuowkg1TOs5XyWvKoDFAUzyzeLOL8YSG+gXV22gPTUaPSVAqdb\nwd0Fx2kjConuC5bgTzQHs8XWA930U3XWZraj21Vaa8UxlBLH4fUro8H5lMSYlZNE\nJHRNW8BkznAClaFSDG3dybLsrzrBFAu/Qb5zVkT1xyq0YkepGB7leXwq6vjWA5Pw\nmZbKSphWfh0qipoqxqhfkw==\n-----END CERTIFICATE-----\n"""

ceph_generated_cert = """-----BEGIN CERTIFICATE-----\nMIICxjCCAa4CEQDIZSujNBlKaLJzmvntjukjMA0GCSqGSIb3DQEBDQUAMCExDTAL\nBgNVBAoMBENlcGgxEDAOBgNVBAMMB2NlcGhhZG0wHhcNMjIwNzEzMTE0NzA3WhcN\nMzIwNzEwMTE0NzA3WjAhMQ0wCwYDVQQKDARDZXBoMRAwDgYDVQQDDAdjZXBoYWRt\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAyyMe4DMA+MeYK7BHZMHB\nq7zjliEOcNgxomjU8qbf5USF7Mqrf6+/87XWqj4pCyAW8x0WXEr6A56a+cmBVmt+\nqtWDzl020aoId6lL5EgLLn6/kMDCCJLq++Lg9cEofMSvcZh+lY2f+1p+C+00xent\nrLXvXGOilAZWaQfojT2BpRnNWWIFbpFwlcKrlg2G0cFjV5c1m6a0wpsQ9JHOieq0\nSvwCixajwq3CwAYuuiU1wjI4oJO4Io1+g8yB3nH2Mo/25SApCxMXuXh4kHLQr/T4\n4hqisvG4uJYgKMcSIrWj5o25mclByGi1UI/kZkCUES94i7Z/3ihx4Bad0AMs/9tw\nFwIDAQABMA0GCSqGSIb3DQEBDQUAA4IBAQAf+pwz7Gd7mDwU2LY0TQXsK6/8KGzh\nHuX+ErOb8h5cOAbvCnHjyJFWf6gCITG98k9nxU9NToG0WYuNm/max1y/54f0dtxZ\npUo6KSNl3w6iYCfGOeUIj8isi06xMmeTgMNzv8DYhDt+P2igN6LenqWTVztogkiV\nxQ5ZJFFLEw4sN0CXnrZX3t5ruakxLXLTLKeE0I91YJvjClSBGkVJq26wOKQNHMhx\npWxeydQ5EgPZY+Aviz5Dnxe8aB7oSSovpXByzxURSabOuCK21awW5WJCGNpmqhWK\nZzACBDEstccj57c4OGV0eayHJRsluVr2e9NHRINZA3qdB37e6gsI1xHo\n-----END CERTIFICATE-----\n"""

ceph_generated_key = """-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDLIx7gMwD4x5gr\nsEdkwcGrvOOWIQ5w2DGiaNTypt/lRIXsyqt/r7/ztdaqPikLIBbzHRZcSvoDnpr5\nyYFWa36q1YPOXTbRqgh3qUvkSAsufr+QwMIIkur74uD1wSh8xK9xmH6VjZ/7Wn4L\n7TTF6e2ste9cY6KUBlZpB+iNPYGlGc1ZYgVukXCVwquWDYbRwWNXlzWbprTCmxD0\nkc6J6rRK/AKLFqPCrcLABi66JTXCMjigk7gijX6DzIHecfYyj/blICkLExe5eHiQ\nctCv9PjiGqKy8bi4liAoxxIitaPmjbmZyUHIaLVQj+RmQJQRL3iLtn/eKHHgFp3Q\nAyz/23AXAgMBAAECggEAVoTB3Mm8azlPlaQB9GcV3tiXslSn+uYJ1duCf0sV52dV\nBzKW8s5fGiTjpiTNhGCJhchowqxoaew+o47wmGc2TvqbpeRLuecKrjScD0GkCYyQ\neM2wlshEbz4FhIZdgS6gbuh9WaM1dW/oaZoBNR5aTYo7xYTmNNeyLA/jO2zr7+4W\n5yES1lMSBXpKk7bDGKYY4bsX2b5RLr2Grh2u2bp7hoLABCEvuu8tSQdWXLEXWpXo\njwmV3hc6tabypIa0mj2Dmn2Dmt1ppSO0AZWG/WAizN3f4Z0r/u9HnbVrVmh0IEDw\n3uf2LP5o3msG9qKCbzv3lMgt9mMr70HOKnJ8ohMSKQKBgQDLkNb+0nr152HU9AeJ\nvdz8BeMxcwxCG77iwZphZ1HprmYKvvXgedqWtS6FRU+nV6UuQoPUbQxJBQzrN1Qv\nwKSlOAPCrTJgNgF/RbfxZTrIgCPuK2KM8I89VZv92TSGi362oQA4MazXC8RAWjoJ\nSu1/PHzK3aXOfVNSLrOWvIYeZQKBgQD/dgT6RUXKg0UhmXj7ExevV+c7oOJTDlMl\nvLngrmbjRgPO9VxLnZQGdyaBJeRngU/UXfNgajT/MU8B5fSKInnTMawv/tW7634B\nw3v6n5kNIMIjJmENRsXBVMllDTkT9S7ApV+VoGnXRccbTiDapBThSGd0wri/CuwK\nNWK1YFOeywKBgEDyI/XG114PBUJ43NLQVWm+wx5qszWAPqV/2S5MVXD1qC6zgCSv\nG9NLWN1CIMimCNg6dm7Wn73IM7fzvhNCJgVkWqbItTLG6DFf3/DPODLx1wTMqLOI\nqFqMLqmNm9l1Nec0dKp5BsjRQzq4zp1aX21hsfrTPmwjxeqJZdioqy2VAoGAXR5X\nCCdSHlSlUW8RE2xNOOQw7KJjfWT+WAYoN0c7R+MQplL31rRU7dpm1bLLRBN11vJ8\nMYvlT5RYuVdqQSP6BkrX+hLJNBvOLbRlL+EXOBrVyVxHCkDe+u7+DnC4epbn+N8P\nLYpwqkDMKB7diPVAizIKTBxinXjMu5fkKDs5n+sCgYBbZheYKk5M0sIxiDfZuXGB\nkf4mJdEkTI1KUGRdCwO/O7hXbroGoUVJTwqBLi1tKqLLarwCITje2T200BYOzj82\nqwRkCXGtXPKnxYEEUOiFx9OeDrzsZV00cxsEnX0Zdj+PucQ/J3Cvd0dWUspJfLHJ\n39gnaegswnz9KMQAvzKFdg==\n-----END PRIVATE KEY-----\n"""


class TestNFS:
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_config_monitoring_ip(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.1']
                }
            })

            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']),
                                      monitoring_ip_addrs={'test': '1.2.3.1'},
                                      enable_nfs_metrics=True)
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test', daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name())))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Monitoring_Addr = 1.2.3.1" in ganesha_conf
                assert 'register_service = true' in ganesha_conf
                assert 'nodeid = "foo.test.0.0"' in ganesha_conf

            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']),
                                      monitoring_networks=['1.2.3.0/24'],
                                      enable_nfs_metrics=True)
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test', daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name())))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Monitoring_Addr = 1.2.3.1" in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_config_bind_addr(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'host1', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('host1', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.7']
                }
            })

            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['host1']),
                                      ip_addrs={'host1': '1.2.3.7'})
            with with_service(cephadm_module, nfs_spec, status_running=True) as _:
                dds = wait(cephadm_module, cephadm_module.list_daemons())
                daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(dds[0])
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(daemon_spec))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Bind_addr = 1.2.3.7" in ganesha_conf

        with with_host(cephadm_module, 'host1', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('host1', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.7']
                }
            })
            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['host1']),
                                      networks=['1.2.3.0/24'])
            with with_service(cephadm_module, nfs_spec, status_running=True) as _:
                dds = wait(cephadm_module, cephadm_module.list_daemons())
                daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(dds[0])
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(daemon_spec))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Bind_addr = 1.2.3.7" in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_bind_addr_virtual_ip(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'host1', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('host1', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.7']
                }
            })

            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['host1']),
                virtual_ip='1.2.3.100',
                enable_haproxy_protocol=False
            )

            with with_service(cephadm_module, nfs_spec, status_running=True) as _:
                dds = wait(cephadm_module, cephadm_module.list_daemons())
                daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(dds[0])

                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(daemon_spec))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']

                assert "Bind_addr = 1.2.3.100" in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_cephfs_client_log(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['test']),
                enable_cephfs_client_log=True,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, deps = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test',
                        daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name(),
                    ))
                )
                ceph_conf = nfs_generated_conf['config']
                assert '[client]' in ceph_conf
                assert 'debug client = 10' in ceph_conf
                assert 'log file = /var/log/ceph/$name.$pid.log' in ceph_conf
                assert nfs_generated_conf['enable_cephfs_client_log'] is True
                assert nfs_generated_conf['cephfs_client_log_dir'] == (
                    f'/var/log/ceph/{cephadm_module._cluster_fsid}'
                )

            nfs_spec = NFSServiceSpec(
                service_id="bar",
                placement=PlacementSpec(hosts=['test']),
                enable_cephfs_client_log=True,
                cephfs_client_log_level=20,
                cephfs_client_log_dir='/var/log/ceph/custom',
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test',
                        daemon_id='bar.test.0.0',
                        service_name=nfs_spec.service_name(),
                    ))
                )
                ceph_conf = nfs_generated_conf['config']
                assert 'debug client = 20' in ceph_conf
                assert 'log file = /var/log/ceph/$name.$pid.log' in ceph_conf
                assert nfs_generated_conf['cephfs_client_log_dir'] == '/var/log/ceph/custom'

            nfs_spec = NFSServiceSpec(
                service_id="baz",
                placement=PlacementSpec(hosts=['test']),
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test',
                        daemon_id='baz.test.0.0',
                        service_name=nfs_spec.service_name(),
                    ))
                )
                assert 'debug client' not in nfs_generated_conf['config']
                assert 'objecter_dispatch_to_session_strand = true' in nfs_generated_conf['config']
                assert 'enable_cephfs_client_log' not in nfs_generated_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_strand_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['test']),
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test',
                        daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name(),
                    ))
                )
                ceph_conf = nfs_generated_conf['config']
                assert '[client]' in ceph_conf
                assert 'objecter_dispatch_to_session_strand = true' in ceph_conf

            nfs_spec = NFSServiceSpec(
                service_id="bar",
                placement=PlacementSpec(hosts=['test']),
            )
            nfs_spec.objecter_dispatch_to_session_strand = False
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test',
                        daemon_id='bar.test.0.0',
                        service_name=nfs_spec.service_name(),
                    ))
                )
                ceph_conf = nfs_generated_conf['config']
                assert '[client]' in ceph_conf
                assert 'objecter_dispatch_to_session_strand = false' in ceph_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_ingress_without_haproxy_stats(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': [
                        '1.2.3.4',  # simulate already assigned VIP
                        '1.2.3.1',  # simulate interface IP
                    ]
                }
            })

            # the ingress backend
            s = RGWSpec(service_id="foo", placement=PlacementSpec(count=1),
                        rgw_frontend_type='beast')

            ispec = IngressSpec(service_type='ingress',
                                service_id='test',
                                backend_service='rgw.foo',
                                frontend_port=8089,
                                monitor_port=8999,
                                monitor_user='admin',
                                monitor_password='12345',
                                keepalived_password='12345',
                                virtual_interface_networks=['1.2.3.0/24'],
                                virtual_ip="1.2.3.4/32")
            with with_service(cephadm_module, s) as backend_daemons, with_service(cephadm_module, ispec) as _:
                # generate the haproxy conf based on the specified spec
                haproxy_generated_conf = service_registry.get_service('ingress').haproxy_generate_config(
                    CephadmDaemonDeploySpec(host='test', daemon_id='ingress', service_name=ispec.service_name()))

                haproxy_expected_conf = {
                    'files':
                        {
                            'haproxy.cfg':
                                '# This file is generated by cephadm.'
                                '\nglobal\n    log         '
                                'stdout format raw local0 info\n    '
                                'chroot      /var/lib/haproxy\n    '
                                'pidfile     /var/lib/haproxy/haproxy.pid\n    '
                                'maxconn     8000\n    '
                                'daemon\n    '
                                'stats socket /var/lib/haproxy/stats\n'
                                '\ndefaults\n    '
                                'mode                    http\n    '
                                'log                     global\n    '
                                'option                  httplog\n    '
                                'option                  dontlognull\n    '
                                'option http-server-close\n    '
                                'option forwardfor       except 127.0.0.0/8\n    '
                                'option                  redispatch\n    '
                                'retries                 3\n    '
                                'timeout queue           20s\n    '
                                'timeout connect         5s\n    '
                                'timeout http-request    1s\n    '
                                'timeout http-keep-alive 5s\n    '
                                'timeout client          30s\n    '
                                'timeout server          30s\n    '
                                'timeout check           5s\n    '
                                'maxconn                 8000\n'
                                '\nfrontend stats\n'
                                '    mode http\n'
                                '    bind 1.2.3.4:8999\n'
                                '    bind 1.2.3.7:8999\n'
                                '    monitor-uri /health\n'
                                '\nfrontend frontend\n    '
                                'bind 1.2.3.4:8089\n    '
                                'default_backend backend\n\n'
                                'backend backend\n    '
                                'option forwardfor\n    '
                                'balance static-rr\n    '
                                'option httpchk HEAD / HTTP/1.0\n    '
                                'server '
                                + backend_daemons[0] + ' 1.2.3.7:80 check weight 100 inter 2s\n'
                        }
                }
                gen_config_lines = [line.rstrip() for line in haproxy_generated_conf[0]['files']['haproxy.cfg'].splitlines()]
                exp_config_lines = [line.rstrip() for line in haproxy_expected_conf['files']['haproxy.cfg'].splitlines()]
                assert gen_config_lines == exp_config_lines

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_ingress_haproxy_ssl(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': [
                        '1.2.3.4',  # simulate already assigned VIP
                        '1.2.3.1',  # simulate interface IP
                    ]
                }
            })

            # the ingress backend
            s = RGWSpec(service_id="foo", placement=PlacementSpec(count=1),
                        rgw_frontend_type='beast')

            ispec = IngressSpec(service_type='ingress',
                                service_id='test',
                                backend_service='rgw.foo',
                                frontend_port=8089,
                                monitor_port=8999,
                                monitor_user='admin',
                                monitor_password='12345',
                                keepalived_password='12345',
                                virtual_interface_networks=['1.2.3.0/24'],
                                virtual_ip="1.2.3.4/32",
                                ssl=True,
                                enable_stats=True,
                                monitor_ssl=True)
            with with_service(cephadm_module, s) as backend_daemons, with_service(cephadm_module, ispec) as _:
                # generate the haproxy conf based on the specified spec
                haproxy_generated_conf = service_registry.get_service('ingress').haproxy_generate_config(
                    CephadmDaemonDeploySpec(host='test', daemon_id='ingress', service_name=ispec.service_name()))

                haproxy_expected_conf = {
                    'files':
                        {
                            'haproxy.cfg':
                                '# This file is generated by cephadm.'
                                '\nglobal\n    log         '
                                'stdout format raw local0 info\n    '
                                'chroot      /var/lib/haproxy\n    '
                                'pidfile     /var/lib/haproxy/haproxy.pid\n    '
                                'maxconn     8000\n    '
                                'daemon\n    '
                                'stats socket /var/lib/haproxy/stats\n'
                                '\ndefaults\n    '
                                'mode                    http\n    '
                                'log                     global\n    '
                                'option                  httplog\n    '
                                'option                  dontlognull\n    '
                                'option http-server-close\n    '
                                'option forwardfor       except 127.0.0.0/8\n    '
                                'option                  redispatch\n    '
                                'retries                 3\n    '
                                'timeout queue           20s\n    '
                                'timeout connect         5s\n    '
                                'timeout http-request    1s\n    '
                                'timeout http-keep-alive 5s\n    '
                                'timeout client          30s\n    '
                                'timeout server          30s\n    '
                                'timeout check           5s\n    '
                                'maxconn                 8000\n'
                                '\nfrontend stats\n    '
                                'mode http\n    '
                                'bind 1.2.3.4:8999 ssl crt /var/lib/haproxy/haproxy.pem\n    '
                                'bind 1.2.3.7:8999 ssl crt /var/lib/haproxy/haproxy.pem\n    '
                                'stats enable\n    '
                                'stats uri /stats\n    '
                                'stats refresh 10s\n    '
                                'stats auth admin:12345\n    '
                                'http-request use-service prometheus-exporter if { path /metrics }\n    '
                                'monitor-uri /health\n'
                                '\nfrontend frontend\n    '
                                'bind 1.2.3.4:8089 ssl crt /var/lib/haproxy/haproxy.pem\n    '
                                'default_backend backend\n\n'
                                'backend backend\n    '
                                'option forwardfor\n    '
                                'balance static-rr\n    '
                                'option httpchk HEAD / HTTP/1.0\n    '
                                'server '
                                + backend_daemons[0] + ' 1.2.3.7:80 check weight 100 inter 2s\n'
                        }
                }
                gen_config_lines = [line.rstrip() for line in haproxy_generated_conf[0]['files']['haproxy.cfg'].splitlines()]
                exp_config_lines = [line.rstrip() for line in haproxy_expected_conf['files']['haproxy.cfg'].splitlines()]
                assert gen_config_lines == exp_config_lines

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_ingress_haproxy_with_different_stats_cert(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': [
                        '1.2.3.4',  # simulate already assigned VIP
                        '1.2.3.1',  # simulate interface IP
                    ]
                }
            })

            # the ingress backend
            s = RGWSpec(service_id="foo", placement=PlacementSpec(count=1),
                        rgw_frontend_type='beast')

            ispec = IngressSpec(service_type='ingress',
                                service_id='test',
                                backend_service='rgw.foo',
                                frontend_port=8089,
                                monitor_port=8999,
                                monitor_user='admin',
                                monitor_password='12345',
                                keepalived_password='12345',
                                virtual_interface_networks=['1.2.3.0/24'],
                                virtual_ip="1.2.3.4/32",
                                ssl=True,
                                enable_stats=True,
                                monitor_ssl=True,
                                monitor_cert_source='cephadm-signed'
                                )
            with with_service(cephadm_module, s) as backend_daemons, with_service(cephadm_module, ispec) as _:
                # generate the haproxy conf based on the specified spec
                haproxy_generated_conf = service_registry.get_service('ingress').haproxy_generate_config(
                    CephadmDaemonDeploySpec(host='test', daemon_id='ingress', service_name=ispec.service_name()))

                haproxy_expected_conf = {
                    'files':
                        {
                            'haproxy.cfg':
                                '# This file is generated by cephadm.'
                                '\nglobal\n    log         '
                                'stdout format raw local0 info\n    '
                                'chroot      /var/lib/haproxy\n    '
                                'pidfile     /var/lib/haproxy/haproxy.pid\n    '
                                'maxconn     8000\n    '
                                'daemon\n    '
                                'stats socket /var/lib/haproxy/stats\n'
                                '\ndefaults\n    '
                                'mode                    http\n    '
                                'log                     global\n    '
                                'option                  httplog\n    '
                                'option                  dontlognull\n    '
                                'option http-server-close\n    '
                                'option forwardfor       except 127.0.0.0/8\n    '
                                'option                  redispatch\n    '
                                'retries                 3\n    '
                                'timeout queue           20s\n    '
                                'timeout connect         5s\n    '
                                'timeout http-request    1s\n    '
                                'timeout http-keep-alive 5s\n    '
                                'timeout client          30s\n    '
                                'timeout server          30s\n    '
                                'timeout check           5s\n    '
                                'maxconn                 8000\n'
                                '\nfrontend stats\n    '
                                'mode http\n    '
                                'bind 1.2.3.4:8999 ssl crt /var/lib/haproxy/stats_haproxy.pem\n    '
                                'bind 1.2.3.7:8999 ssl crt /var/lib/haproxy/stats_haproxy.pem\n    '
                                'stats enable\n    '
                                'stats uri /stats\n    '
                                'stats refresh 10s\n    '
                                'stats auth admin:12345\n    '
                                'http-request use-service prometheus-exporter if { path /metrics }\n    '
                                'monitor-uri /health\n'
                                '\nfrontend frontend\n    '
                                'bind 1.2.3.4:8089 ssl crt /var/lib/haproxy/haproxy.pem\n    '
                                'default_backend backend\n\n'
                                'backend backend\n    '
                                'option forwardfor\n    '
                                'balance static-rr\n    '
                                'option httpchk HEAD / HTTP/1.0\n    '
                                'server '
                                + backend_daemons[0] + ' 1.2.3.7:80 check weight 100 inter 2s\n'
                        }
                }
                gen_config_lines = [line.rstrip() for line in haproxy_generated_conf[0]['files']['haproxy.cfg'].splitlines()]
                exp_config_lines = [line.rstrip() for line in haproxy_expected_conf['files']['haproxy.cfg'].splitlines()]
                assert gen_config_lines == exp_config_lines

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_ingress_haproxy_monitor_ip(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': [
                        '1.2.3.4',  # simulate already assigned VIP
                        '1.2.3.1',  # simulate interface IP
                    ]
                }
            })

            # the ingress backend
            s = RGWSpec(service_id="foo", placement=PlacementSpec(count=1),
                        rgw_frontend_type='beast')

            ispec = IngressSpec(service_type='ingress',
                                service_id='test',
                                backend_service='rgw.foo',
                                frontend_port=8089,
                                monitor_port=8999,
                                monitor_user='admin',
                                monitor_password='12345',
                                keepalived_password='12345',
                                virtual_interface_networks=['1.2.3.0/24'],
                                virtual_ip="1.2.3.4/32",
                                enable_stats=True,
                                monitor_ip_addrs={'test': '1.2.3.1'})
            with with_service(cephadm_module, s) as backend_daemons, with_service(cephadm_module, ispec) as _:
                # generate the haproxy conf based on the specified spec
                haproxy_generated_conf = service_registry.get_service('ingress').haproxy_generate_config(
                    CephadmDaemonDeploySpec(host='test', daemon_id='ingress', service_name=ispec.service_name()))

                haproxy_expected_conf = {
                    'files':
                        {
                            'haproxy.cfg':
                                '# This file is generated by cephadm.'
                                '\nglobal\n    log         '
                                'stdout format raw local0 info\n    '
                                'chroot      /var/lib/haproxy\n    '
                                'pidfile     /var/lib/haproxy/haproxy.pid\n    '
                                'maxconn     8000\n    '
                                'daemon\n    '
                                'stats socket /var/lib/haproxy/stats\n'
                                '\ndefaults\n    '
                                'mode                    http\n    '
                                'log                     global\n    '
                                'option                  httplog\n    '
                                'option                  dontlognull\n    '
                                'option http-server-close\n    '
                                'option forwardfor       except 127.0.0.0/8\n    '
                                'option                  redispatch\n    '
                                'retries                 3\n    '
                                'timeout queue           20s\n    '
                                'timeout connect         5s\n    '
                                'timeout http-request    1s\n    '
                                'timeout http-keep-alive 5s\n    '
                                'timeout client          30s\n    '
                                'timeout server          30s\n    '
                                'timeout check           5s\n    '
                                'maxconn                 8000\n'
                                '\nfrontend stats\n    '
                                'mode http\n    '
                                'bind 1.2.3.1:8999\n    '
                                'stats enable\n    '
                                'stats uri /stats\n    '
                                'stats refresh 10s\n    '
                                'stats auth admin:12345\n    '
                                'http-request use-service prometheus-exporter if { path /metrics }\n    '
                                'monitor-uri /health\n'
                                '\nfrontend frontend\n    '
                                'bind 1.2.3.4:8089\n    '
                                'default_backend backend\n\n'
                                'backend backend\n    '
                                'option forwardfor\n    '
                                'balance static-rr\n    '
                                'option httpchk HEAD / HTTP/1.0\n    '
                                'server '
                                + backend_daemons[0] + ' 1.2.3.7:80 check weight 100 inter 2s\n'
                        }
                }

                gen_config_lines = [line.rstrip() for line in haproxy_generated_conf[0]['files']['haproxy.cfg'].splitlines()]
                exp_config_lines = [line.rstrip() for line in haproxy_expected_conf['files']['haproxy.cfg'].splitlines()]

                assert gen_config_lines == exp_config_lines

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_tls(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.1']
                }
            })

            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']),
                                      ssl=True, ssl_cert=ceph_generated_cert, ssl_key=ceph_generated_key,
                                      ssl_ca_cert=cephadm_root_ca, certificate_source='inline', tls_ktls=True,
                                      tls_debug=True, tls_min_version='TLSv1.3',
                                      tls_ciphers='ECDHE-ECDSA-AES256')
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test', daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name())))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                expected_tls_block = (
                    'TLS_CONFIG{\n'
                    '        Enable_TLS = True;\n'
                    '        TLS_Cert_File = /etc/ganesha/tls/tls_cert.pem;\n'
                    '        TLS_Key_File = /etc/ganesha/tls/tls_key.pem;\n'
                    '        TLS_CA_File = /etc/ganesha/tls/tls_ca_cert.pem;\n'
                    '        TLS_Ciphers = "ECDHE-ECDSA-AES256";\n'
                    '        TLS_Min_Version = "TLSv1.3";\n'
                    '        Enable_KTLS = True;\n'
                    '        Enable_debug = True;\n'
                    '}\n'
                )
                assert expected_tls_block in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_cephadm_signed_cert_includes_virtual_ip(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """cephadm-signed NFS certs must include the managed VIP in SANs."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        vip = '1.2.3.100'
        host_addr = '1.2.3.7'
        tls_creds = TLSCredentials(
            cert=ceph_generated_cert,
            key=ceph_generated_key,
            ca_cert=cephadm_root_ca,
        )

        with with_host(cephadm_module, 'test', addr=host_addr):
            nfs_spec = NFSServiceSpec(
                service_id='foo',
                placement=PlacementSpec(hosts=['test']),
                virtual_ip=vip,
                ssl=True,
                certificate_source=CertificateSource.CEPHADM_SIGNED.value,
            )
            with with_service(cephadm_module, nfs_spec):
                nfs_svc = service_registry.get_service('nfs')
                with patch.object(nfs_svc, 'get_certificates',
                                  return_value=tls_creds) as get_certificates:
                    nfs_svc.generate_config(
                        DaemonDeployContext(CephadmDaemonDeploySpec(
                            host='test',
                            daemon_id='foo.test.0.0',
                            service_name=nfs_spec.service_name(),
                        )))
                    get_certificates.assert_called()
                    for args, kwargs in get_certificates.call_args_list:
                        assert kwargs.get('ca_cert_required') is True
                        assert kwargs.get('ips') == [host_addr, vip]

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_grpc_default(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """gRPC certs always generated with cephadm-signed source even when user sets nothing."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            nfs_spec = NFSServiceSpec(service_id='foo', placement=PlacementSpec(hosts=['test']))
            with with_service(cephadm_module, nfs_spec) as _:
                conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test', daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name())))

                ganesha_conf = conf['files']['ganesha.conf']

                # GRPC block must always be present with quoted paths
                assert 'GRPC {' in ganesha_conf
                assert 'GRPC_Server_Cert = "/etc/ganesha/certs/server.crt"' in ganesha_conf
                assert 'GRPC_Server_Key  = "/etc/ganesha/certs/server.key"' in ganesha_conf
                assert 'GRPC_CA_Cert     = "/etc/ganesha/certs/ca.crt"' in ganesha_conf

                # No client cert in ganesha.conf — Ganesha never makes outgoing gRPC calls
                assert 'GRPC_Client_Cert' not in ganesha_conf
                assert 'GRPC_Client_Key' not in ganesha_conf

                # Only server cert files in config-json — client cert NOT deployed to daemon
                for fname in ['grpc_server.crt', 'grpc_server.key', 'grpc_ca.crt']:
                    assert fname in conf['files'], f'Missing file: {fname}'
                    assert conf['files'][fname].startswith('-----BEGIN'), \
                        f'{fname} is not a PEM string'
                assert 'grpc_client.crt' not in conf['files']
                assert 'grpc_client.key' not in conf['files']

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_grpc_port_in_ganesha_conf(self, _run_cephadm,
                                           cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        def generate(nfs_spec, ports=None):
            daemon_spec = CephadmDaemonDeploySpec(
                host='test', daemon_id='foo.test.0.0',
                service_name=nfs_spec.service_name(), ports=ports)
            conf, _ = service_registry.get_service('nfs').generate_config(
                DaemonDeployContext(daemon_spec))
            return conf['files']['ganesha.conf'], daemon_spec

        scheduled_ports = [2049, 9587, 31311, 6000]
        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            # nothing set: no Grpc_Port, Ganesha uses its defaults
            nfs_spec = NFSServiceSpec(service_id='foo', placement=PlacementSpec(hosts=['test']))
            with with_service(cephadm_module, nfs_spec):
                conf, _ = generate(nfs_spec)
                assert 'Grpc_Port' not in conf

                # the port comes from the scheduled ports of the daemon
                conf, _ = generate(nfs_spec, scheduled_ports)
                assert 'Grpc_Port = 6000;' in conf

            # without scheduled ports the spec's grpc_port is used
            nfs_spec = NFSServiceSpec(service_id='foo', placement=PlacementSpec(hosts=['test']),
                                      grpc_port=7000)
            with with_service(cephadm_module, nfs_spec):
                conf, _ = generate(nfs_spec)
                assert 'Grpc_Port = 7000;' in conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_grpc_inline(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Inline source: user-provided server cert deployed to daemon, client cert not in daemon config."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            nfs_spec = NFSServiceSpec(
                service_id='foo',
                placement=PlacementSpec(hosts=['test']),
                grpc_certificate_source='inline',
                grpc_server_cert=ceph_generated_cert,
                grpc_server_key=ceph_generated_key,
                grpc_client_cert=ceph_generated_cert,
                grpc_client_key=ceph_generated_key,
                grpc_ca_cert=cephadm_root_ca,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test', daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name())))

                ganesha_conf = conf['files']['ganesha.conf']

                # ganesha.conf has GRPC block with quoted paths, no client cert entries
                assert 'GRPC {' in ganesha_conf
                assert 'GRPC_Server_Cert = "/etc/ganesha/certs/server.crt"' in ganesha_conf
                assert 'GRPC_CA_Cert     = "/etc/ganesha/certs/ca.crt"' in ganesha_conf
                assert 'GRPC_Client_Cert' not in ganesha_conf
                assert 'GRPC_Client_Key' not in ganesha_conf

                # user-provided server cert and CA deployed to daemon
                assert conf['files']['grpc_server.crt'] == ceph_generated_cert
                assert conf['files']['grpc_server.key'] == ceph_generated_key
                assert conf['files']['grpc_ca.crt'] == cephadm_root_ca

                # client cert NOT in daemon config-json (goes to mgr host instead)
                assert 'grpc_client.crt' not in conf['files']
                assert 'grpc_client.key' not in conf['files']

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_grpc_get_client_files(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """get_client_files deploys gRPC client cert to admin hosts after NFS service is deployed."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.inventory.add_label('test', '_admin')
            nfs_spec = NFSServiceSpec(service_id='foo', placement=PlacementSpec(hosts=['test']))
            with with_service(cephadm_module, nfs_spec, status_running=True) as _:
                # trigger cert generation by calling generate_config
                nfs_daemons = wait(cephadm_module, cephadm_module.list_daemons(daemon_type='nfs'))
                daemon_spec = CephadmDaemonDeploySpec.from_daemon_description(nfs_daemons[0])
                service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(daemon_spec))

                client_files = service_registry.get_service('nfs').get_client_files()
                assert isinstance(client_files, dict)

                # certs are deployed only to admin hosts (_admin label)
                assert 'test' in client_files, 'admin host missing from get_client_files() result'
                # cephadm-signed client certs go to a shared folder (not per-service)
                fsid = cephadm_module._cluster_fsid
                for fname in ['ca.crt', 'client.crt', 'client.key']:
                    path = f'/var/lib/ceph/{fsid}/nfs_grpc-client-certs/cephadm-signed/{fname}'
                    assert path in client_files['test'], f'Missing {fname} for admin host'

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_grpc_two_clusters_same_host_cephadm_signed(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Two NFS clusters on one host, both cephadm-signed: each daemon gets its own
        gRPC port and server cert, while the CA and the client cert are shared."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        def generate(spec, daemon_id):
            conf, _ = service_registry.get_service('nfs').generate_config(
                DaemonDeployContext(CephadmDaemonDeploySpec(
                    host='test', daemon_id=daemon_id, service_name=spec.service_name())))
            return conf

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.inventory.add_label('test', '_admin')
            spec1 = NFSServiceSpec(service_id='c1', placement=PlacementSpec(hosts=['test']),
                                   port=2049, grpc_port=6000)
            spec2 = NFSServiceSpec(service_id='c2', placement=PlacementSpec(hosts=['test']),
                                   port=2050, grpc_port=6010)
            with with_service(cephadm_module, spec1), with_service(cephadm_module, spec2):
                conf1 = generate(spec1, 'c1.test.0.0')
                conf2 = generate(spec2, 'c2.test.0.0')

                # each cluster listens on its own gRPC port
                assert 'Grpc_Port = 6000;' in conf1['files']['ganesha.conf']
                assert 'Grpc_Port = 6010;' in conf2['files']['ganesha.conf']

                # each daemon has its own server cert/key, signed by the same CA
                for fname in ['grpc_server.crt', 'grpc_server.key', 'grpc_ca.crt']:
                    assert conf1['files'][fname].startswith('-----BEGIN')
                    assert conf2['files'][fname].startswith('-----BEGIN')
                assert conf1['files']['grpc_server.crt'] != conf2['files']['grpc_server.crt']
                assert conf1['files']['grpc_server.key'] != conf2['files']['grpc_server.key']
                assert conf1['files']['grpc_ca.crt'] == conf2['files']['grpc_ca.crt']

                # client cert is never deployed to the daemons
                for conf in (conf1, conf2):
                    assert 'grpc_client.crt' not in conf['files']
                    assert 'grpc_client.key' not in conf['files']

                # one shared cephadm-signed client cert folder for both clusters
                client_files = service_registry.get_service('nfs').get_client_files()
                fsid = cephadm_module._cluster_fsid
                base = f'/var/lib/ceph/{fsid}/nfs_grpc-client-certs'
                assert sorted(client_files['test']) == sorted(
                    f'{base}/cephadm-signed/{f}' for f in ['ca.crt', 'client.crt', 'client.key'])

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_grpc_two_clusters_same_host_inline(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Two NFS clusters on one host with different user-provided gRPC certs: each
        daemon gets its own certs and each cluster gets its own client cert folder."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        def inline_spec(service_id, port, grpc_port, server_cert, ca_cert):
            return NFSServiceSpec(
                service_id=service_id,
                placement=PlacementSpec(hosts=['test']),
                port=port,
                grpc_port=grpc_port,
                grpc_certificate_source='inline',
                grpc_server_cert=server_cert,
                grpc_server_key=ceph_generated_key,
                grpc_client_cert=server_cert,
                grpc_client_key=ceph_generated_key,
                grpc_ca_cert=ca_cert,
            )

        def generate(spec, daemon_id):
            conf, _ = service_registry.get_service('nfs').generate_config(
                DaemonDeployContext(CephadmDaemonDeploySpec(
                    host='test', daemon_id=daemon_id, service_name=spec.service_name())))
            return conf

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.inventory.add_label('test', '_admin')
            spec1 = inline_spec('c1', 2049, 6000, ceph_generated_cert, cephadm_root_ca)
            spec2 = inline_spec('c2', 2050, 6010, cephadm_root_ca, ceph_generated_cert)
            with with_service(cephadm_module, spec1), with_service(cephadm_module, spec2):
                conf1 = generate(spec1, 'c1.test.0.0')
                conf2 = generate(spec2, 'c2.test.0.0')

                assert 'Grpc_Port = 6000;' in conf1['files']['ganesha.conf']
                assert 'Grpc_Port = 6010;' in conf2['files']['ganesha.conf']

                # each daemon gets the certs of its own spec
                assert conf1['files']['grpc_server.crt'] == ceph_generated_cert
                assert conf1['files']['grpc_ca.crt'] == cephadm_root_ca
                assert conf2['files']['grpc_server.crt'] == cephadm_root_ca
                assert conf2['files']['grpc_ca.crt'] == ceph_generated_cert

                for conf in (conf1, conf2):
                    assert 'grpc_client.crt' not in conf['files']
                    assert 'grpc_client.key' not in conf['files']

                # a client cert folder per cluster, holding that cluster's CA and client cert
                client_files = service_registry.get_service('nfs').get_client_files()
                fsid = cephadm_module._cluster_fsid
                base = f'/var/lib/ceph/{fsid}/nfs_grpc-client-certs'
                host_files = client_files['test']
                assert sorted(host_files) == sorted(
                    f'{base}/nfs.{c}/{f}'
                    for c in ('c1', 'c2') for f in ['ca.crt', 'client.crt', 'client.key'])
                assert host_files[f'{base}/nfs.c1/ca.crt'][3] == cephadm_root_ca.encode()
                assert host_files[f'{base}/nfs.c2/ca.crt'][3] == ceph_generated_cert.encode()

    @patch("cephadm.serve.CephadmServe._run_cephadm_json")
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_config_rdma_enabled(self, _run_cephadm, _run_cephadm_json, cephadm_module: CephadmOrchestrator):
        """NFS with enable_rdma=True: ganesha.conf has RDMA protocols (nfsrdma, rpcrdma)."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        # Mock list-rdma only: return RDMA devices for list-rdma; [] for ls; {} for others (.get)

        async def mock_list_rdma(host, entity, command, *args, **kwargs):
            if command == 'list-rdma':
                return [{'link': 'rdma0/1', 'state': 'ACTIVE',
                         'physical_state': 'LINK_UP', 'netdev': 'eth0'}]
            if command == 'ls':
                return []
            return {}
        _run_cephadm_json.side_effect = mock_list_rdma

        with with_host(cephadm_module, 'host1', addr='1.2.3.7'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['host1']),
                enable_rdma=True,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='host1',
                        daemon_id='foo.host1.0.0',
                        service_name=nfs_spec.service_name(),
                        ports=[2049, 9587, 20049],
                    )))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Protocols = 4, nfsrdma, rpcrdma" in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm_json")
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_config_rdma_custom_port(self, _run_cephadm, _run_cephadm_json, cephadm_module: CephadmOrchestrator):
        """NFS with enable_rdma and rdma_port: ganesha.conf has NFS_RDMA_Port."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        # Mock list-rdma only: return RDMA devices for list-rdma; [] for ls; {} for others (.get)

        async def mock_list_rdma(host, entity, command, *args, **kwargs):
            if command == 'list-rdma':
                return [{'link': 'rdma0/1', 'state': 'ACTIVE',
                         'physical_state': 'LINK_UP', 'netdev': 'eth0'}]
            if command == 'ls':
                return []
            return {}
        _run_cephadm_json.side_effect = mock_list_rdma

        with with_host(cephadm_module, 'host1', addr='1.2.3.7'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['host1']),
                enable_rdma=True,
                rdma_port=1234,
                enable_nfsv3=True,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='host1',
                        daemon_id='foo.host1.0.0',
                        service_name=nfs_spec.service_name(),
                        ports=[2049, 9587, 1234],
                    )))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Protocols = 3, 4, nfsrdma, rpcrdma" in ganesha_conf
                assert "NFS_RDMA_Port = 1234" in ganesha_conf

    @pytest.mark.parametrize(
        "rdma_netdevs,bond_members,expected_err",
        [
            # bind IP is on a bond whose member devices are RDMA-capable
            (['eno1', 'eno2'], ['eno1', 'eno2'], None),
            # only some members are RDMA-capable: allowed, but warned about
            (['eno1'], ['eno1', 'eno2'], None),
            # the bond exists but none of its members are RDMA-capable
            (['eno3'], ['eno1', 'eno2'], 'no member device of bond bond0'),
            # bond0 is not a bond at all, just a non RDMA-capable nic
            (['eno3'], [], 'interface bond0 (for this IP) is not RDMA-capable'),
        ],
    )
    @patch("cephadm.serve.CephadmServe._run_cephadm_json")
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_config_rdma_bind_addr_on_bond(self, _run_cephadm, _run_cephadm_json,
                                               rdma_netdevs, bond_members, expected_err,
                                               caplog, cephadm_module: CephadmOrchestrator):
        """The bind IP on a bond is checked against the bond's member devices, not its name."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        async def mock_run_cephadm_json(host, entity, command, *args, **kwargs):
            if command == 'list-rdma':
                return [{'link': f'rdma{i}/1', 'state': 'ACTIVE',
                         'physical_state': 'LINK_UP', 'netdev': netdev}
                        for i, netdev in enumerate(rdma_netdevs)]
            if command == 'ls':
                return []
            return {}
        _run_cephadm_json.side_effect = mock_run_cephadm_json

        with with_host(cephadm_module, 'host1', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('host1', {
                '1.2.3.0/24': {
                    'bond0': ['1.2.3.7']
                }
            })
            # gather-facts reports a bond's member devices as its lower_devs_list
            cephadm_module.cache.update_host_facts('host1', {
                'interfaces': {
                    'bond0': {
                        'nic_type': 'bonding' if bond_members else 'ethernet',
                        'lower_devs_list': list(bond_members),
                        'operstate': 'up',
                    },
                },
            })
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['host1']),
                enable_rdma=True,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                deploy_ctx = DaemonDeployContext(CephadmDaemonDeploySpec(
                    host='host1',
                    daemon_id='foo.host1.0.0',
                    service_name=nfs_spec.service_name(),
                    ip='1.2.3.7',
                    ports=[2049, 9587, 20049],
                ))
                nfs_svc = service_registry.get_service('nfs')
                if expected_err:
                    with pytest.raises(OrchestratorError, match=re.escape(expected_err)):
                        nfs_svc.generate_config(deploy_ctx)
                else:
                    with caplog.at_level(logging.WARNING, logger='cephadm.services.nfs'):
                        nfs_generated_conf, _ = nfs_svc.generate_config(deploy_ctx)
                    ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                    assert "Bind_addr = 1.2.3.7" in ganesha_conf
                    assert "Protocols = 4, nfsrdma, rpcrdma" in ganesha_conf
                    partially_rdma_capable = set(rdma_netdevs) != set(bond_members)
                    warned = 'only some member devices of bond bond0' in caplog.text
                    assert warned == partially_rdma_capable

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_config_rdma_disabled(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """NFS without RDMA: ganesha.conf has Protocols = 3, 4 and no NFS_RDMA_Port."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'host1', addr='1.2.3.7'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['host1']),
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='host1',
                        daemon_id='foo.host1.0.0',
                        service_name=nfs_spec.service_name(),
                    )))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Protocols = 4" in ganesha_conf
                assert "nfsrdma" not in ganesha_conf
                assert "NFS_RDMA_Port" not in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_enable_nfsv3(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            # Test with enable_nfsv3=False (default)
            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']))
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test', daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name())))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Protocols = 4;" in ganesha_conf
                assert 'register_service = true' in ganesha_conf
                assert 'nodeid = "foo.test.0.0"' in ganesha_conf

            # Test with enable_nfsv3=True
            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']),
                                      enable_nfsv3=True)
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(
                        host='test', daemon_id='foo.test.0.0',
                        service_name=nfs_spec.service_name())))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Protocols = 3, 4;" in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_client_object_cache_default_disabled(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Default: CEPH block has register_service and nodeid but no client object cache options."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']))
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0',
                                                                service_name=nfs_spec.service_name(),
                                                                rank=0)))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert 'register_service = true' in ganesha_conf
                assert 'nodeid = "foo.test.0.0"' in ganesha_conf
                assert "client_oc" not in ganesha_conf
                assert "client_oc_size" not in ganesha_conf
                assert "client_oc_max_dirty" not in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_client_object_cache_enabled(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """enable_client_object_cache settings are written into a CEPH block."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['test']),
                enable_client_object_cache=True,
                client_object_cache_size='1MiB',
                client_object_cache_max_dirty=0,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0',
                                                                service_name=nfs_spec.service_name(),
                                                                rank=0)))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert ganesha_conf.count('CEPH {') == 1
                assert "client_oc = true;" in ganesha_conf
                assert "client_oc_size = 1048576;" in ganesha_conf
                assert "client_oc_max_dirty = 0;" in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_enable_metrics(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """NFS metrics: Monitoring_Port and Enable_Metrics rendered only when enable_nfs_metrics=True."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            # Default (enable_nfs_metrics=False): no monitoring config
            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']))
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0',
                                                                service_name=nfs_spec.service_name(),
                                                                rank=0)))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Monitoring_Port" not in ganesha_conf
                assert "Enable_Metrics" not in ganesha_conf

            # Explicit enable_nfs_metrics=True: monitoring config rendered
            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']),
                                      enable_nfs_metrics=True)
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0',
                                                                service_name=nfs_spec.service_name(),
                                                                rank=0)))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Monitoring_Port = 9587;" in ganesha_conf
                assert "Enable_Metrics = true;" in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_mem_stats_disable_default(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Default: Mem_Stats_Disable not written when mem_stats_disable is unset."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']))
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0',
                                                                service_name=nfs_spec.service_name(),
                                                                rank=0)))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert 'Mem_Stats_Disable' not in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_colocation_metrics_disabled(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """Colocated NFS daemon with metrics disabled: no monitoring port in config or firewall."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['test']),
                enable_nfs_metrics=False,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                daemon_spec = CephadmDaemonDeploySpec(
                    host='test', daemon_id='foo.test.0.0',
                    service_name=nfs_spec.service_name(),
                    rank=0,
                    ports=[3049, 9588, 31312],
                )
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(daemon_spec))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert "Monitoring_Port" not in ganesha_conf
                assert "Enable_Metrics" not in ganesha_conf
                assert '9588' not in str(daemon_spec.port_ips)

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_mem_stats_disable_true(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """mem_stats_disable=True writes Mem_Stats_Disable = true; in NFS_CORE_PARAM."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['test']),
                mem_stats_disable=True,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0',
                                                                service_name=nfs_spec.service_name(),
                                                                rank=0)))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert 'Mem_Stats_Disable = true;' in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_mem_stats_disable_false_explicit(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """mem_stats_disable=False explicitly: Mem_Stats_Disable not written (uses Ganesha default)."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['test']),
                mem_stats_disable=False,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0',
                                                                service_name=nfs_spec.service_name(),
                                                                rank=0)))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert 'Mem_Stats_Disable' not in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_byok_config(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test', addr='1.2.3.7'):
            cephadm_module.cache.update_host_networks('test', {
                '1.2.3.0/24': {
                    'if0': ['1.2.3.1']
                }
            })

            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']),
                                      kmip_cert='kmip_cert', kmip_key='kmip_key',
                                      kmip_ca_cert='kmip_ca_cert', kmip_host_list=['test'])
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0', service_name=nfs_spec.service_name())))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                expected_kmip_block = (
                    '{\n'
                    '        HOST {\n'
                    '                addr = "test";\n'
                    '        }\n'
                    '        cert = /etc/ganesha/kmip/kmip_cert.pem;\n'
                    '        key = /etc/ganesha/kmip/kmip_key.pem;\n'
                    '        ca = /etc/ganesha/kmip/kmip_ca_cert.pem;\n'
                    '}'
                )
                assert expected_kmip_block in ganesha_conf
                assert '%plugin ganesha/libkmip_fscrypt.so' in ganesha_conf
                assert nfs_generated_conf['files']['kmip_cert.pem'] == 'kmip_cert'
                assert nfs_generated_conf['files']['kmip_key.pem'] == 'kmip_key'
                assert nfs_generated_conf['files']['kmip_ca_cert.pem'] == 'kmip_ca_cert'

            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']),
                                      kmip_cert='kmip_cert', kmip_key='kmip_key',
                                      kmip_ca_cert='kmip_ca_cert',
                                      kmip_host_list=[{'addr': 'test', 'port': 443}])
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0', service_name=nfs_spec.service_name())))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                expected_kmip_block = (
                    '{\n'
                    '        HOST {\n'
                    '                addr = "test";\n'
                    '                port = 443;\n'
                    '        }\n'
                    '        cert = /etc/ganesha/kmip/kmip_cert.pem;\n'
                    '        key = /etc/ganesha/kmip/kmip_key.pem;\n'
                    '        ca = /etc/ganesha/kmip/kmip_ca_cert.pem;\n'
                    '}'
                )
                assert expected_kmip_block in ganesha_conf
                assert nfs_generated_conf['files']['kmip_cert.pem'] == 'kmip_cert'
                assert nfs_generated_conf['files']['kmip_key.pem'] == 'kmip_key'
                assert nfs_generated_conf['files']['kmip_ca_cert.pem'] == 'kmip_ca_cert'

            nfs_spec = NFSServiceSpec(service_id="foo", placement=PlacementSpec(hosts=['test']),
                                      kmip_cert='kmip_cert', kmip_key='kmip_key',
                                      kmip_ca_cert='kmip_ca_cert',
                                      kmip_host_list=[{'addr': 'test', 'port': 443, 'servername': 'test', 'verify_hostname': 'test'}])
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0', service_name=nfs_spec.service_name())))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                expected_kmip_block = (
                    '{\n'
                    '        HOST {\n'
                    '                addr = "test";\n'
                    '                port = 443;\n'
                    '                servername = "test";\n'
                    '                verify_hostname = "test";\n'
                    '        }\n'
                    '        cert = /etc/ganesha/kmip/kmip_cert.pem;\n'
                    '        key = /etc/ganesha/kmip/kmip_key.pem;\n'
                    '        ca = /etc/ganesha/kmip/kmip_ca_cert.pem;\n'
                    '}'
                )
                assert expected_kmip_block in ganesha_conf
                assert nfs_generated_conf['files']['kmip_cert.pem'] == 'kmip_cert'
                assert nfs_generated_conf['files']['kmip_key.pem'] == 'kmip_key'
                assert nfs_generated_conf['files']['kmip_ca_cert.pem'] == 'kmip_ca_cert'

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_full_ganesha_conf(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """The whole rendered ganesha.conf, including Cluster_Members in NFS_CORE_PARAM."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'host1', addr='192.168.122.111'):
            with with_host(cephadm_module, 'host2', addr='192.168.122.222'):
                nfs_spec = NFSServiceSpec(
                    service_id="foo",
                    placement=PlacementSpec(hosts=['host1', 'host2']),
                )
                with with_service(cephadm_module, nfs_spec) as _:
                    nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                        DaemonDeployContext(CephadmDaemonDeploySpec(
                            host='host1', daemon_id='foo.host1.0.0',
                            service_name=nfs_spec.service_name(),
                            rank=0)))
                    ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                    expected = (
                        '# This file is generated by cephadm.\n'
                        'NFS_CORE_PARAM {\n'
                        '        Enable_NLM = false;\n'
                        '        Enable_RQUOTA = false;\n'
                        '        Protocols = 4;\n'
                        '        mount_path_pseudo = true;\n'
                        '        Enable_UDP = false;\n'
                        '        NFS_Port = 2049;\n'
                        '        allow_set_io_flusher_fail = true;\n'
                        '        Cluster_Members = 192.168.122.111, 192.168.122.222;\n'
                        '}\n'
                        '\n'
                        'NFSv4 {\n'
                        '        Delegations = false;\n'
                        '        RecoveryBackend = "rados_cluster";\n'
                        '        Server_Scope = "fsid-foo";\n'
                        '        IdmapConf = "/etc/ganesha/idmap.conf";\n'
                        '}\n'
                        '\n'
                        'RADOS_KV {\n'
                        '        UserId = "nfs.foo";\n'
                        '        nodeid = "0";\n'
                        '        pool = ".nfs";\n'
                        '        namespace = "foo";\n'
                        '}\n'
                        '\n'
                        'RADOS_URLS {\n'
                        '        UserId = "nfs.foo";\n'
                        '        watch_url = "rados://.nfs/foo/conf-nfs.foo";\n'
                        '}\n'
                        '\n'
                        'RGW {\n'
                        '        cluster = "ceph";\n'
                        '        name = "client.nfs.foo.host1.0.0-rgw";\n'
                        '}\n'
                        '\n'
                        'CEPH {\n'
                        '        register_service = true;\n'
                        '        nodeid = "foo.host1.0.0";\n'
                        '}\n'
                        '\n'
                        '\n'
                        '%url    rados://.nfs/foo/conf-nfs.foo'
                    )
                    assert ganesha_conf == expected

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_clients_per_pool_in_ganesha_conf(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """clients_per_pool is written into a CEPH block."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['test']),
                clients_per_pool=3,
            )
            with with_service(cephadm_module, nfs_spec) as _:
                nfs_generated_conf, _ = service_registry.get_service('nfs').generate_config(
                    DaemonDeployContext(CephadmDaemonDeploySpec(host='test', daemon_id='foo.test.0.0',
                                                                service_name=nfs_spec.service_name(),
                                                                rank=0)))
                ganesha_conf = nfs_generated_conf['files']['ganesha.conf']
                assert ganesha_conf.count('CEPH {') == 1
                assert "clients_per_pool = 3;" in ganesha_conf

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_clients_per_pool_enable_on_existing_cluster(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """A cluster without a client pool can be converted to one."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(
                service_id="foo",
                placement=PlacementSpec(hosts=['test']),
            )
            with with_service(cephadm_module, nfs_spec):
                changed = NFSServiceSpec(
                    service_id="foo",
                    placement=PlacementSpec(hosts=['test']),
                    clients_per_pool=3,
                )
                cephadm_module.apply_nfs(changed)
                stored = cephadm_module.spec_store['nfs.foo'].spec
                assert cast(NFSServiceSpec, stored).clients_per_pool == 3

                # Growing the pool is allowed too.
                grown = NFSServiceSpec(
                    service_id="foo",
                    placement=PlacementSpec(hosts=['test']),
                    clients_per_pool=5,
                )
                cephadm_module.apply_nfs(grown)
                stored = cephadm_module.spec_store['nfs.foo'].spec
                assert cast(NFSServiceSpec, stored).clients_per_pool == 5

                # A spec that says nothing about the pool leaves it alone.
                silent = NFSServiceSpec(
                    service_id="foo",
                    placement=PlacementSpec(hosts=['test']),
                )
                cephadm_module.apply_nfs(silent)
                stored = cephadm_module.spec_store['nfs.foo'].spec
                assert cast(NFSServiceSpec, stored).clients_per_pool == 5

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_clients_per_pool_cannot_shrink(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """clients_per_pool cannot be lowered on an existing cluster."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            pool_spec = NFSServiceSpec(
                service_id="bar",
                placement=PlacementSpec(hosts=['test']),
                clients_per_pool=4,
            )
            with with_service(cephadm_module, pool_spec):
                shrunk = NFSServiceSpec(
                    service_id="bar",
                    placement=PlacementSpec(hosts=['test']),
                    clients_per_pool=3,
                )
                with pytest.raises(OrchestratorError, match="cannot be lowered"):
                    cephadm_module.apply_nfs(shrunk)
                stored = cephadm_module.spec_store['nfs.bar'].spec
                assert cast(NFSServiceSpec, stored).clients_per_pool == 4

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_clients_per_pool_reconciles_and_reconfigures(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """config() tops up CEPH_USERS, the deps change reconfigures the daemons."""
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        def pool_calls():
            return [call.args for call in cephadm_module.remote.call_args_list
                    if call.args[:2] == ('nfs', 'reconcile_client_pool')]

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(
                service_id="baz",
                placement=PlacementSpec(hosts=['test']),
            )
            with with_service(cephadm_module, nfs_spec):
                svc = service_registry.get_service('nfs')
                before = svc.get_dependencies(cephadm_module, nfs_spec)

                # A cluster that asks for no pool never reaches the nfs module.
                cephadm_module.remote.reset_mock()
                svc.config(nfs_spec)
                assert pool_calls() == []

                pooled = NFSServiceSpec(
                    service_id="baz",
                    placement=PlacementSpec(hosts=['test']),
                    clients_per_pool=3,
                )
                # The pool size reaches ganesha.conf, so it has to be a
                # dependency or the running daemons would keep the old conf.
                after = svc.get_dependencies(cephadm_module, pooled)
                assert after != before
                assert 'clients_per_pool: 3' in after

                # config() runs once per apply, ahead of every path that can
                # write a ganesha.conf, so the pool is on disk before anything
                # names it.
                cephadm_module.remote.reset_mock()
                svc.config(pooled)
                assert pool_calls() == [('nfs', 'reconcile_client_pool', 'baz', 3)]

                # Choosing what to do with a daemon is free of side effects:
                # the deps change only picks the action.
                cephadm_module.remote.reset_mock()
                for _ in range(3):
                    assert svc.choose_next_action(
                        utils.Action.NO_ACTION, 'nfs', pooled,
                        curr_deps=after, last_deps=before,
                    ).action == utils.Action.REDEPLOY
                assert pool_calls() == []

                # Nothing is cached on the cephadm side. The nfs module owns
                # the "already this wide" check and makes it against the
                # CEPH_USERS object rather than against what this mgr happens
                # to remember doing, so damage to it is still seen.
                cephadm_module.remote.reset_mock()
                svc.config(pooled)
                svc.config(pooled)
                assert pool_calls() == [
                    ('nfs', 'reconcile_client_pool', 'baz', 3),
                    ('nfs', 'reconcile_client_pool', 'baz', 3),
                ]

                # Growing the pool asks the nfs module for the new size.
                grown = NFSServiceSpec(
                    service_id="baz",
                    placement=PlacementSpec(hosts=['test']),
                    clients_per_pool=5,
                )
                cephadm_module.remote.reset_mock()
                svc.config(grown)
                assert pool_calls() == [('nfs', 'reconcile_client_pool', 'baz', 5)]

    @patch("cephadm.serve.CephadmServe._run_cephadm")
    @patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
    @patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
    @patch("cephadm.services.nfs.NFSService.purge", MagicMock())
    @patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
    def test_nfs_clients_per_pool_unsizable_pool_fails_the_apply(
            self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        """A pool that cannot be sized fails the apply instead of reaching daemons.

        Ganesha tolerates a CEPH_USERS block wider than clients_per_pool but
        not a narrower one, so a daemon configured for a pool that was never
        written would fail to start. config() runs ahead of every daemon, so
        raising there keeps the whole apply off them.
        """
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))

        with with_host(cephadm_module, 'test'):
            nfs_spec = NFSServiceSpec(
                service_id="qux",
                placement=PlacementSpec(hosts=['test']),
            )
            with with_service(cephadm_module, nfs_spec):
                svc = service_registry.get_service('nfs')
                pooled = NFSServiceSpec(
                    service_id="qux",
                    placement=PlacementSpec(hosts=['test']),
                    clients_per_pool=3,
                )

                real_remote = cephadm_module.remote

                def failing_remote(module, method, *args, **kwargs):
                    if (module, method) == ('nfs', 'reconcile_client_pool'):
                        raise RuntimeError('mon is unavailable')
                    return real_remote(module, method, *args, **kwargs)

                with patch.object(cephadm_module, 'remote', failing_remote):
                    with pytest.raises(OrchestratorError, match='mon is unavailable'):
                        svc.config(pooled)

                # The nfs module being gone is no different, the pool is just
                # as unpersisted.
                with patch.object(cephadm_module, 'remote',
                                  MagicMock(side_effect=ImportError('no nfs module'))):
                    with pytest.raises(OrchestratorError, match='no nfs module'):
                        svc.config(pooled)

                # Generating a daemon's config is no longer a second place the
                # pool gets sized, config() has already run by then.
                with patch.object(cephadm_module, 'remote', failing_remote):
                    svc.generate_config(DaemonDeployContext(
                        CephadmDaemonDeploySpec(
                            host='test', daemon_id='qux.test.0.0',
                            service_name=pooled.service_name(), rank=0),
                        service_spec=pooled))

                # Nothing was remembered, so a later pass sizes it once the
                # nfs module answers again.
                cephadm_module.remote.reset_mock()
                svc.config(pooled)
                cephadm_module.remote.assert_any_call(
                    'nfs', 'reconcile_client_pool', 'qux', 3)


def test_nfs_enable_nfs_metrics_spec_roundtrip():
    """Verify enable_nfs_metrics survives JSON serialization round-trip."""
    from ceph.deployment.service_spec import ServiceSpec
    spec = NFSServiceSpec(service_id="foo", enable_nfs_metrics=True)
    json_data = spec.to_json()
    assert json_data['spec']['enable_nfs_metrics'] is True

    restored = ServiceSpec.from_json(json_data)
    assert restored.enable_nfs_metrics is True

    # Default (False) should not appear in serialized output
    spec_default = NFSServiceSpec(service_id="bar")
    json_default = spec_default.to_json()
    assert 'enable_nfs_metrics' not in json_default.get('spec', {})


def test_nfs_placement_count_per_host_rejected():
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(hosts=['h1'], count_per_host=1),
    )
    with pytest.raises(SpecValidationError, match="count_per_host.*not supported"):
        spec.validate()


def test_nfs_grpc_spec_validation():
    """Inline source with partial cert fields raises SpecValidationError."""
    # Partial inline fields — must provide all 5 or none
    with pytest.raises(SpecValidationError, match='grpc_server_cert'):
        NFSServiceSpec(
            service_id='foo',
            grpc_certificate_source='inline',
            grpc_server_cert=ceph_generated_cert,
            grpc_server_key=ceph_generated_key,
            # grpc_client_cert, grpc_client_key, grpc_ca_cert intentionally missing
        ).validate()

    # All 5 inline fields provided — no error
    NFSServiceSpec(
        service_id='foo',
        grpc_certificate_source='inline',
        grpc_server_cert=ceph_generated_cert,
        grpc_server_key=ceph_generated_key,
        grpc_client_cert=ceph_generated_cert,
        grpc_client_key=ceph_generated_key,
        grpc_ca_cert=cephadm_root_ca,
    ).validate()

    # cephadm-signed (default) — no error, no cert fields needed
    NFSServiceSpec(service_id='foo').validate()


def test_nfs_colocation_ports_validation():
    """Test validation of colocation_ports in NFSServiceSpec"""
    # Valid case: correct number of colocation_ports (count=3, need 2 additional)
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=3),
        port=2049,
        monitoring_port=9587,
        colocation_ports=[
            {'data_port': 3049, 'monitoring_port': 9588, 'cluster_qos_port': 31312},
            {'data_port': 4049, 'monitoring_port': 9589, 'cluster_qos_port': 31313}
        ]
    )
    spec.validate()  # Should not raise

    # Invalid case: too few colocation_ports (count=4, need 3 additional, but only 1 provided)
    with pytest.raises(SpecValidationError) as e:
        spec = NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=4),
            port=2049,
            monitoring_port=9587,
            colocation_ports=[{'data_port': 3049, 'monitoring_port': 9588, 'cluster_qos_port': 31312}]
        )
        spec.validate()
    assert "colocation_ports requires 3 entries for count=4 (got 1)" in str(e.value)

    # Invalid case: missing required field
    with pytest.raises(SpecValidationError) as e:
        spec = NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=3),
            port=2049,
            monitoring_port=9587,
            colocation_ports=[
                {'data_port': 3049},  # Missing monitoring_port
                {'data_port': 4049, 'monitoring_port': 9589, 'cluster_qos_port': 31312}
            ]
        )
        spec.validate()
    assert "missing required fields: monitoring_port" in str(e.value)


def test_nfs_colocation_ports_validation_with_rdma():
    """Test colocation_ports with enable_rdma requires rdma_port in each entry."""
    # Valid: enable_rdma=True, count=3, 2 colocation entries with data_port, monitoring_port, rdma_port
    spec = NFSServiceSpec(
        service_id='mynfs',
        placement=PlacementSpec(count=3),
        port=2049,
        monitoring_port=9587,
        enable_rdma=True,
        rdma_port=20049,
        colocation_ports=[
            {'data_port': 3049, 'monitoring_port': 9588, 'cluster_qos_port': 31312, 'rdma_port': 20050},
            {'data_port': 4049, 'monitoring_port': 9589, 'cluster_qos_port': 31313, 'rdma_port': 20051},
        ]
    )
    spec.validate()

    # Invalid: enable_rdma=True but colocation entry missing rdma_port
    with pytest.raises(SpecValidationError) as e:
        spec = NFSServiceSpec(
            service_id='mynfs',
            placement=PlacementSpec(count=3),
            port=2049,
            monitoring_port=9587,
            enable_rdma=True,
            colocation_ports=[
                {'data_port': 3049, 'monitoring_port': 9588, 'cluster_qos_port': 31312},  # missing rdma_port
                {'data_port': 4049, 'monitoring_port': 9589, 'cluster_qos_port': 31313, 'rdma_port': 20051},
            ]
        )
        spec.validate()
    assert "missing required fields: rdma_port" in str(e.value)


@patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
@patch("cephadm.services.nfs.NFSService.purge", MagicMock())
@patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
def test_nfs_choose_next_action(cephadm_module, mock_cephadm):
    nfs_spec = NFSServiceSpec(
        service_id="foo",
        placement=PlacementSpec(hosts=['test']),
        ssl=True,
        ssl_cert=ceph_generated_cert,
        ssl_key=ceph_generated_key,
        ssl_ca_cert=cephadm_root_ca,
        certificate_source='inline',
    )
    with contextlib.ExitStack() as stack:
        stack.enter_context(with_host(cephadm_module, "test"))
        stack.enter_context(with_service(cephadm_module, nfs_spec))
        nfs_spec.tls_ktls = True
        cephadm_module.apply([nfs_spec])
        # manually invoke _check_daemons to trigger a call to
        # _daemon_action so we can check what action was chosen
        mock_cephadm.serve(cephadm_module)._check_daemons()
        mock_cephadm._daemon_action.assert_called_with(ANY, action="redeploy")


@patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
@patch("cephadm.services.nfs.NFSService.purge", MagicMock())
@patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
def test_nfs_byok_choose_next_action(cephadm_module, mock_cephadm):
    nfs_spec = NFSServiceSpec(
        service_id="foo",
        placement=PlacementSpec(hosts=['test']),
        kmip_cert='kmip_cert_v1',
        kmip_key='kmip_key',
        kmip_ca_cert='kmip_ca_cert',
        kmip_host_list=['test'],
    )
    with contextlib.ExitStack() as stack:
        stack.enter_context(with_host(cephadm_module, "test"))
        stack.enter_context(with_service(cephadm_module, nfs_spec))
        nfs_spec.kmip_cert = 'kmip_cert_v2'
        cephadm_module.apply([nfs_spec])
        mock_cephadm._daemon_action.reset_mock()
        mock_cephadm.serve(cephadm_module)._check_daemons()
        mock_cephadm._daemon_action.assert_called_with(
            ANY,
            action="reconfig",
            skip_restart_for_reconfig=True,
            send_signal_to_daemon='SIGHUP',
        )


def test_nfs_choose_next_action_kmip_only_reconfig_with_sighup():
    mgr = MagicMock()
    svc = NFSService(mgr)
    spec = NFSServiceSpec(
        service_id='foo',
        placement=PlacementSpec(hosts=['test']),
        kmip_cert='kmip_cert',
        kmip_key='kmip_key',
        kmip_ca_cert='kmip_ca_cert',
        kmip_host_list=['test'],
    )
    curr_deps = NFSService.get_dependencies(mgr, spec)
    spec.kmip_cert = 'kmip_cert_updated'
    last_deps = curr_deps
    curr_deps = NFSService.get_dependencies(mgr, spec)
    next_step = svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        spec,
        curr_deps=curr_deps,
        last_deps=last_deps,
    )
    assert next_step.action is utils.Action.RECONFIG
    assert next_step.skip_restart_for_reconfig is True
    assert next_step.send_signal_to_daemon == 'SIGHUP'


def test_nfs_choose_next_action_kmip_and_tls_redeploy():
    mgr = MagicMock()
    svc = NFSService(mgr)
    spec = NFSServiceSpec(
        service_id='foo',
        placement=PlacementSpec(hosts=['test']),
        kmip_cert='kmip_cert',
        kmip_key='kmip_key',
        kmip_ca_cert='kmip_ca_cert',
        kmip_host_list=['test'],
        tls_ktls=True,
    )
    last_deps = NFSService.get_dependencies(mgr, spec)
    spec.kmip_cert = 'kmip_cert_updated'
    spec.tls_ktls = False
    curr_deps = NFSService.get_dependencies(mgr, spec)
    next_step = svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        spec,
        curr_deps=curr_deps,
        last_deps=last_deps,
    )
    assert next_step.action is utils.Action.REDEPLOY
    assert next_step.skip_restart_for_reconfig is False
    assert next_step.send_signal_to_daemon is None


def test_nfs_choose_next_action_deps_unchanged():
    mgr = MagicMock()
    svc = NFSService(mgr)
    spec = NFSServiceSpec(
        service_id='foo',
        placement=PlacementSpec(hosts=['test']),
        kmip_cert='kmip_cert',
        kmip_key='kmip_key',
        kmip_ca_cert='kmip_ca_cert',
        kmip_host_list=['test'],
    )
    deps = NFSService.get_dependencies(mgr, spec)
    next_step = svc.choose_next_action(
        utils.Action.RECONFIG,
        'nfs',
        spec,
        curr_deps=deps,
        last_deps=deps,
    )
    assert next_step.action is utils.Action.RECONFIG
    assert next_step.skip_restart_for_reconfig is False
    assert next_step.send_signal_to_daemon is None


@patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
@patch("cephadm.services.nfs.NFSService.purge", MagicMock())
@patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
def test_ingress_for_nfs_choose_next_action(cephadm_module, mock_cephadm):
    nfs_spec = NFSServiceSpec(
        service_id="foo",
        placement=PlacementSpec(hosts=['test']),
    )
    ingress_spec = IngressSpec(
        service_id='bar',
        backend_service='nfs.foo',
        frontend_port=2468,
        monitor_port=8642,
        virtual_ip='1.2.3.0/24',
        placement=PlacementSpec(hosts=['test']),
    )
    with contextlib.ExitStack() as stack:
        stack.enter_context(with_host(cephadm_module, "test"))
        stack.enter_context(with_host(cephadm_module, "test2"))
        cephadm_module.cache.update_host_networks(
            'test',
            {
                '1.2.3.0/24': {
                    'if0': [
                        '1.2.3.4',  # simulate already assigned VIP
                        '1.2.3.1',  # simulate interface IP
                    ]
                }
            },
        )
        stack.enter_context(with_service(cephadm_module, nfs_spec))
        # For whatever reason this mocked out version of the nfs deamon
        # doesn't get assigned ports and ingress needs them. So we
        # manually help it along here.
        nfs_dds = cephadm_module.cache.get_daemons_by_service(
            ingress_spec.backend_service
        )
        nfs_dd = nfs_dds[0]
        nfs_dd.ports = [8765]
        mock_cephadm.serve(cephadm_module)._check_daemons()
        stack.enter_context(with_service(cephadm_module, ingress_spec))
        ingress_spec.placement = PlacementSpec(hosts=['test', 'test2'])
        cephadm_module.apply([ingress_spec])
        # manually invoke _check_daemons to trigger a call to
        # _daemon_action so we can check what action was chosen
        mock_cephadm.serve(cephadm_module)._check_daemons()
        mock_cephadm._daemon_action.assert_called_with(ANY, action="redeploy")


@patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
@patch("cephadm.services.nfs.NFSService.purge", MagicMock())
@patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
def test_check_daemons_starts_keepalived_when_stopped_and_haproxy_running(
    cephadm_module, mock_cephadm
):
    """Regression: serve loop must issue 'start' for keepalived when deps are ok
    and colocated haproxy is running (keepalived is not systemd-enabled)."""
    nfs_spec = NFSServiceSpec(
        service_id="foo",
        placement=PlacementSpec(hosts=['test']),
        port=8765,
    )
    ingress_spec = IngressSpec(
        service_id='bar',
        backend_service='nfs.foo',
        frontend_port=2468,
        monitor_port=8642,
        virtual_ip='1.2.3.0/24',
        placement=PlacementSpec(hosts=['test']),
        keepalived_password='abcde',
    )
    with contextlib.ExitStack() as stack:
        stack.enter_context(with_host(cephadm_module, "test"))
        cephadm_module.cache.update_host_networks(
            'test',
            {
                '1.2.3.0/24': {
                    'if0': [
                        '1.2.3.4',
                        '1.2.3.1',
                    ]
                }
            },
        )
        stack.enter_context(with_service(cephadm_module, nfs_spec))
        stack.enter_context(with_service(cephadm_module, ingress_spec))

        ingress_svc = service_registry.get_service('ingress')
        ispec = cast(IngressSpec, cephadm_module.spec_store[ingress_spec.service_name()].spec)

        for dd in list(cephadm_module.cache.get_daemons_by_service(ingress_spec.service_name())):
            if dd.daemon_type == 'haproxy' and dd.hostname == 'test':
                dd.status = DaemonDescriptionStatus.running
            elif dd.daemon_type == 'keepalived' and dd.hostname == 'test':
                dd.status = DaemonDescriptionStatus.stopped
                assert dd.hostname is not None
                deps = ingress_svc.sorted_dependencies(
                    cephadm_module, ispec, 'keepalived'
                )
                cephadm_module.cache.update_daemon_config_deps(
                    dd.hostname, dd.name(), deps, datetime_now()
                )

        mock_cephadm._daemon_action.reset_mock()
        CephadmServe(cephadm_module)._check_daemons()

        keepalived_started = any(
            getattr(c.args[0], 'daemon_type', None) == 'keepalived'
            and (len(c.args) > 1 and c.args[1] == 'start' or c.kwargs.get('action') == 'start')
            for c in mock_cephadm._daemon_action.call_args_list
        )
        assert keepalived_started


def test_nfs_purge_clears_legacy_store_markers(cephadm_module: CephadmOrchestrator):
    nfs_svc = service_registry.get_service('nfs')
    cephadm_module.set_store('nfs_services_with_old_userid', 'nfs.foo,nfs.bar')
    cephadm_module.set_store('nfs_services_with_old_nodeid', 'nfs.foo')

    # service not in spec_store: purge clears markers then returns early
    nfs_svc.purge('nfs.foo')

    assert cephadm_module.get_store('nfs_services_with_old_userid') == 'nfs.bar'
    assert cephadm_module.get_store('nfs_services_with_old_nodeid') is None


@patch("cephadm.serve.CephadmServe._run_cephadm")
@patch("cephadm.services.nfs.NFSService.fence_old_ranks", MagicMock())
@patch("cephadm.services.nfs.NFSService.run_grace_tool", MagicMock())
@patch("cephadm.services.nfs.NFSService.purge", MagicMock())
@patch("cephadm.services.nfs.NFSService.create_rados_config_obj", MagicMock())
def test_remove_service_keeps_legacy_markers_until_purge(
        _run_cephadm, cephadm_module: CephadmOrchestrator):
    # Markers must remain through remove_service so post_remove can still
    # resolve legacy client.nfs.<daemon_id> entities via get_daemon_user().
    _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
    with with_host(cephadm_module, 'test'):
        nfs_spec = NFSServiceSpec(service_id='foo',
                                  placement=PlacementSpec(hosts=['test']))
        with with_service(cephadm_module, nfs_spec):
            cephadm_module.set_store('nfs_services_with_old_userid', 'nfs.foo')
            cephadm_module.set_store('nfs_services_with_old_nodeid', 'nfs.foo')

        assert cephadm_module.get_store('nfs_services_with_old_userid') == 'nfs.foo'
        assert cephadm_module.get_store('nfs_services_with_old_nodeid') == 'nfs.foo'


def test_nfs_choose_next_action_skips_legacy_default_deps():
    nfs_svc = service_registry.get_service('nfs')
    legacy_deps = [
        'enable_rdma: False',
        'rdma_port: None',
        'tls_ktls: False',
        'tls_debug: False',
        'tls_min_version: None',
        'tls_ciphers: None',
    ]
    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        None,
        curr_deps=[],
        last_deps=legacy_deps,
    )
    assert step.action is utils.Action.NO_ACTION


def test_nfs_choose_next_action_detects_explicit_value_change():
    nfs_svc = service_registry.get_service('nfs')
    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        None,
        curr_deps=['tls_ktls: True'],
        last_deps=['tls_ktls: False'],
    )
    assert step.action is utils.Action.REDEPLOY


def test_nfs_get_dependencies_client_object_cache(cephadm_module: CephadmOrchestrator):
    """Object-cache fields are included in deps only when set."""
    nfs_svc = service_registry.get_service('nfs')

    default_spec = NFSServiceSpec(service_id='foo')
    deps = nfs_svc.get_dependencies(cephadm_module, default_spec)
    assert not any(d.startswith('enable_client_object_cache:') for d in deps)
    assert not any(d.startswith('client_object_cache_size:') for d in deps)
    assert not any(d.startswith('client_object_cache_max_dirty:') for d in deps)

    oc_spec = NFSServiceSpec(
        service_id='foo',
        enable_client_object_cache=True,
        client_object_cache_size='1MiB',
        client_object_cache_max_dirty='512KiB',
    )
    deps = nfs_svc.get_dependencies(cephadm_module, oc_spec)
    assert 'enable_client_object_cache: True' in deps
    assert 'client_object_cache_size: 1MiB' in deps
    assert 'client_object_cache_max_dirty: 512KiB' in deps

    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        oc_spec,
        curr_deps=deps,
        last_deps=[],
    )
    assert step.action is utils.Action.REDEPLOY


def test_nfs_get_dependencies_rdma_and_tls_options(cephadm_module: CephadmOrchestrator):
    spec = NFSServiceSpec(
        service_id='foo',
        enable_rdma=True,
        rdma_port=20049,
        tls_ktls=True,
        tls_debug=True,
        tls_min_version='1.3',
        tls_ciphers='TLS_AES_256_GCM_SHA384',
    )

    assert service_registry.get_service('nfs').get_dependencies(
        cephadm_module, spec, 'nfs'
    ) == sorted([
        'ceph_nodes:',
        'enable_rdma: True',
        'rdma_port: 20049',
        'tls_ktls: True',
        'tls_debug: True',
        'tls_min_version: 1.3',
        'tls_ciphers: TLS_AES_256_GCM_SHA384',
    ])


def test_nfs_get_dependencies_enable_nfs_metrics(cephadm_module: CephadmOrchestrator):
    """enable_nfs_metrics is included in deps only when True."""
    nfs_svc = service_registry.get_service('nfs')

    default_spec = NFSServiceSpec(service_id='foo')
    deps = nfs_svc.get_dependencies(cephadm_module, default_spec)
    assert not any(d.startswith('enable_nfs_metrics:') for d in deps)

    metrics_spec = NFSServiceSpec(service_id='foo', enable_nfs_metrics=True)
    deps = nfs_svc.get_dependencies(cephadm_module, metrics_spec)
    assert 'enable_nfs_metrics: True' in deps

    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        metrics_spec,
        curr_deps=deps,
        last_deps=[],
    )
    assert step.action is utils.Action.REDEPLOY


def test_nfs_choose_next_action_kmip_only_update():
    """A KMIP-only change reconfigures and notifies the daemon with SIGHUP
    instead of restarting it."""
    nfs_svc = NFSService(MagicMock())
    spec = NFSServiceSpec(
        service_id='foo',
        kmip_cert='cert',
        kmip_key='key',
        kmip_ca_cert='ca',
        kmip_host_list=['kmip.example.com'],
    )

    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        spec,
        curr_deps=['kmip_cert: new_hash', 'kmip_host_list: kmip.example.com'],
        last_deps=['kmip_cert: old_hash', 'kmip_host_list: kmip.example.com'],
    )
    assert step.action is utils.Action.RECONFIG
    assert step.skip_restart_for_reconfig is True
    assert step.send_signal_to_daemon == 'SIGHUP'


def test_nfs_choose_next_action_non_kmip_update_redeploys():
    """A change beyond the KMIP settings still redeploys."""
    nfs_svc = NFSService(MagicMock())
    spec = NFSServiceSpec(service_id='foo')

    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        spec,
        curr_deps=['kmip_cert: new_hash', 'enable_nfs_metrics: True'],
        last_deps=['kmip_cert: old_hash'],
    )
    assert step.action is utils.Action.REDEPLOY
    assert step.send_signal_to_daemon is None


def test_nfs_get_dependencies_log_to_file(cephadm_module: CephadmOrchestrator):
    """log_to_file appears in deps only when True in the spec."""
    nfs_svc = service_registry.get_service('nfs')

    default_spec = NFSServiceSpec(service_id='foo')
    deps = nfs_svc.get_dependencies(cephadm_module, default_spec)
    assert not any(d.startswith('log_to_file:') for d in deps)

    log_spec = NFSServiceSpec(service_id='foo', log_to_file=True)
    deps = nfs_svc.get_dependencies(cephadm_module, log_spec)
    assert 'log_to_file: True' in deps

    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        log_spec,
        curr_deps=deps,
        last_deps=[],
    )
    assert step.action is utils.Action.REDEPLOY


def test_nfs_get_dependencies_log_to_file_unset_no_upgrade_churn(
    cephadm_module: CephadmOrchestrator,
):
    """Existing daemons with no log_to_file dep must not see action after upgrade."""
    nfs_svc = service_registry.get_service('nfs')
    default_spec = NFSServiceSpec(service_id='foo')
    deps = nfs_svc.get_dependencies(cephadm_module, default_spec)
    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        default_spec,
        curr_deps=deps,
        last_deps=deps,
    )
    assert step.action is utils.Action.NO_ACTION


def test_nfs_get_dependencies_log_to_file_with_cephfs_client_log(
    cephadm_module: CephadmOrchestrator,
):
    """When both log_to_file and enable_cephfs_client_log are set,
    cephfs_client_log_dir stays in deps because it still updates ceph.conf.
    """
    nfs_svc = service_registry.get_service('nfs')
    spec = NFSServiceSpec(
        service_id='foo',
        log_to_file=True,
        enable_cephfs_client_log=True,
        cephfs_client_log_dir='/custom/log/dir',
    )
    deps = nfs_svc.get_dependencies(cephadm_module, spec)
    assert 'log_to_file: True' in deps
    assert 'enable_cephfs_client_log: True' in deps
    assert 'cephfs_client_log_dir: /custom/log/dir' in deps


# ---------------------------------------------------------------------------
# Tests for ceph_nodes dependency tracking and SIGHUP-based reconfig
# (IBMCEPH-19447: CEPH_NODES_LIST not updated on existing NFS daemons)
# ---------------------------------------------------------------------------

@patch("cephadm.serve.CephadmServe._run_cephadm", MagicMock(side_effect=async_side_effect(('{}', '', 0))))
def test_nfs_get_dependencies_includes_ceph_nodes(cephadm_module: CephadmOrchestrator):
    """Test A: ceph_nodes appears in the dependency list and reflects
    placement hosts.  Changing placement must change the dependency."""
    nfs_svc = service_registry.get_service('nfs')

    spec_2hosts = NFSServiceSpec(
        service_id='foo',
        placement=PlacementSpec(hosts=['host1', 'host2']),
    )
    with contextlib.ExitStack() as stack:
        stack.enter_context(with_host(cephadm_module, 'host1', addr='10.0.0.1'))
        stack.enter_context(with_host(cephadm_module, 'host2', addr='10.0.0.2'))
        stack.enter_context(with_host(cephadm_module, 'host3', addr='10.0.0.3'))

        deps_2 = nfs_svc.get_dependencies(cephadm_module, spec_2hosts)
        ceph_nodes_deps = [d for d in deps_2 if d.startswith('ceph_nodes:')]
        assert len(ceph_nodes_deps) == 1
        assert ceph_nodes_deps[0] == 'ceph_nodes:host1,host2'

        # Expand placement to 3 hosts
        spec_3hosts = NFSServiceSpec(
            service_id='foo',
            placement=PlacementSpec(hosts=['host1', 'host2', 'host3']),
        )
        deps_3 = nfs_svc.get_dependencies(cephadm_module, spec_3hosts)
        ceph_nodes_deps_3 = [d for d in deps_3 if d.startswith('ceph_nodes:')]
        assert len(ceph_nodes_deps_3) == 1
        assert ceph_nodes_deps_3[0] == 'ceph_nodes:host1,host2,host3'

        # The overall dependency lists must differ
        assert deps_2 != deps_3


@patch("cephadm.serve.CephadmServe._run_cephadm", MagicMock(side_effect=async_side_effect(('{}', '', 0))))
def test_nfs_get_dependencies_ceph_nodes_is_sorted(cephadm_module: CephadmOrchestrator):
    """Verify that ceph_nodes hostnames are sorted so the dependency is
    deterministic regardless of placement host order."""
    nfs_svc = service_registry.get_service('nfs')

    with contextlib.ExitStack() as stack:
        stack.enter_context(with_host(cephadm_module, 'hostZ', addr='10.0.0.9'))
        stack.enter_context(with_host(cephadm_module, 'hostA', addr='10.0.0.1'))

        spec_za = NFSServiceSpec(
            service_id='foo',
            placement=PlacementSpec(hosts=['hostZ', 'hostA']),
        )
        spec_az = NFSServiceSpec(
            service_id='foo',
            placement=PlacementSpec(hosts=['hostA', 'hostZ']),
        )
        deps_za = nfs_svc.get_dependencies(cephadm_module, spec_za)
        deps_az = nfs_svc.get_dependencies(cephadm_module, spec_az)
        assert deps_za == deps_az
        ceph_nodes_dep = [d for d in deps_za if d.startswith('ceph_nodes:')][0]
        assert ceph_nodes_dep == 'ceph_nodes:hosta,hostz'


def test_nfs_choose_next_action_ceph_nodes_only_sighup():
    """Test B: When only ceph_nodes changed, the action must be RECONFIG
    with skip_restart_for_reconfig=True and send_signal_to_daemon='SIGHUP'."""
    nfs_svc = service_registry.get_service('nfs')
    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        None,
        curr_deps=['ceph_nodes:host1,host2,host3'],
        last_deps=['ceph_nodes:host1,host2'],
    )
    assert step.action is utils.Action.RECONFIG
    assert step.skip_restart_for_reconfig is True
    assert step.send_signal_to_daemon == 'SIGHUP'


def test_nfs_choose_next_action_ceph_nodes_plus_tls_redeploy():
    """Test C: When ceph_nodes changed together with another dep that
    requires redeploy (e.g. TLS), the result must remain REDEPLOY."""
    nfs_svc = service_registry.get_service('nfs')
    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        None,
        curr_deps=[
            'ceph_nodes:host1,host2,host3',
            'tls_ktls: True',
        ],
        last_deps=[
            'ceph_nodes:host1,host2',
            'tls_ktls: False',
        ],
    )
    assert step.action is utils.Action.REDEPLOY


def test_nfs_choose_next_action_no_change():
    """Test D: Unchanged dependencies must not trigger any action."""
    nfs_svc = service_registry.get_service('nfs')
    deps = ['ceph_nodes:host1,host2']
    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        None,
        curr_deps=deps,
        last_deps=deps,
    )
    assert step.action is utils.Action.NO_ACTION
    assert step.skip_restart_for_reconfig is False
    assert step.send_signal_to_daemon is None


def test_nfs_choose_next_action_placement_shrink_sighup():
    """Test E: Shrinking placement (removing a node) must also trigger
    the SIGHUP-based reconfig, not a redeploy."""
    nfs_svc = service_registry.get_service('nfs')
    step = nfs_svc.choose_next_action(
        utils.Action.NO_ACTION,
        'nfs',
        None,
        curr_deps=['ceph_nodes:host1,host2'],
        last_deps=['ceph_nodes:host1,host2,host3'],
    )
    assert step.action is utils.Action.RECONFIG
    assert step.skip_restart_for_reconfig is True
    assert step.send_signal_to_daemon == 'SIGHUP'
