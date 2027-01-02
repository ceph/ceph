import json
import logging
from datetime import timedelta
from unittest.mock import patch

import pytest

from ceph.deployment.service_spec import ServiceSpec
from ceph.utils import datetime_now
from cephadm.agent import CephadmAgentHelpers
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, DaemonDeployContext
from cephadm.services.service_registry import service_registry
from cephadm.tlsobject_types import TLSCredentials, EMPTY_TLS_CREDENTIALS
from cephadm.module import CephadmOrchestrator
from cephadm.serve import CephadmServe
from orchestrator import OrchestratorError
from cephadm.tests.fixtures import with_host, with_service, async_side_effect
from tests import mock


cephadm_root_ca = """-----BEGIN CERTIFICATE-----\nMIIE7DCCAtSgAwIBAgIUE8b2zZ64geu2ns3Zfn3/4L+Cf6MwDQYJKoZIhvcNAQEL\nBQAwFzEVMBMGA1UEAwwMY2VwaGFkbS1yb290MB4XDTI0MDYyNjE0NDA1M1oXDTM0\nMDYyNzE0NDA1M1owFzEVMBMGA1UEAwwMY2VwaGFkbS1yb290MIICIjANBgkqhkiG\n9w0BAQEFAAOCAg8AMIICCgKCAgEAsZRJsdtTr9GLG1lWFql5SGc46ldFanNJd1Gl\nqXq5vgZVKRDTmNgAb/XFuNEEmbDAXYIRZolZeYKMHfn0pouPRSel0OsC6/02ZUOW\nIuN89Wgo3IYleCFpkVIumD8URP3hwdu85plRxYZTtlruBaTRH38lssyCqxaOdEt7\nAUhvYhcMPJThB17eOSQ73mb8JEC83vB47fosI7IhZuvXvRSuZwUW30rJanWNhyZq\neS2B8qw2RSO0+77H6gA4ftBnitfsE1Y8/F9Z/f92JOZuSMQXUB07msznPbRJia3f\nueO8gOc32vxd1A1/Qzp14uX34yEGY9ko2lW226cZO29IVUtXOX+LueQttwtdlpz8\ne6Npm09pXhXAHxV/OW3M28MdXmobIqT/m9MfkeAErt5guUeC5y8doz6/3VQRjFEn\nRpN0WkblgnNAQ3DONPc+Qd9Fi/wZV2X7bXoYpNdoWDsEOiE/eLmhG1A2GqU/mneP\nzQ6u79nbdwTYpwqHpa+PvusXeLfKauzI8lLUJotdXy9EK8iHUofibB61OljYye6B\nG3b8C4QfGsw8cDb4APZd/6AZYyMx/V3cGZ+GcOV7WvsC8k7yx5Uqasm/kiGQ3EZo\nuNenNEYoGYrjb8D/8QzqNUTwlEh27/ps80tO7l2GGTvWVZL0PRZbmLDvO77amtOf\nOiRXMoUCAwEAAaMwMC4wGwYDVR0RBBQwEocQAAAAAAAAAAAAAAAAAAAAATAPBgNV\nHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4ICAQAxwzX5AhYEWhTV4VUwUj5+\nqPdl4Q2tIxRokqyE+cDxoSd+6JfGUefUbNyBxDt0HaBq8obDqqrbcytxnn7mpnDu\nhtiauY+I4Amt7hqFOiFA4cCLi2mfok6g2vL53tvhd9IrsfflAU2wy7hL76Ejm5El\nA+nXlkJwps01Whl9pBkUvIbOn3pXX50LT4hb5zN0PSu957rjd2xb4HdfuySm6nW4\n4GxtVWfmGA6zbC4XMEwvkuhZ7kD2qjkAguGDF01uMglkrkCJT3OROlNBuSTSBGqt\ntntp5VytHvb7KTF7GttM3ha8/EU2KYaHM6WImQQTrOfiImAktOk4B3lzUZX3HYIx\n+sByO4P4dCvAoGz1nlWYB2AvCOGbKf0Tgrh4t4jkiF8FHTXGdfvWmjgi1pddCNAy\nn65WOCmVmLZPERAHOk1oBwqyReSvgoCFo8FxbZcNxJdlhM0Z6hzKggm3O3Dl88Xl\n5euqJjh2STkBW8Xuowkg1TOs5XyWvKoDFAUzyzeLOL8YSG+gXV22gPTUaPSVAqdb\nwd0Fx2kjConuC5bgTzQHs8XWA930U3XWZraj21Vaa8UxlBLH4fUro8H5lMSYlZNE\nJHRNW8BkznAClaFSDG3dybLsrzrBFAu/Qb5zVkT1xyq0YkepGB7leXwq6vjWA5Pw\nmZbKSphWfh0qipoqxqhfkw==\n-----END CERTIFICATE-----\n"""

ceph_generated_cert = """-----BEGIN CERTIFICATE-----\nMIICxjCCAa4CEQDIZSujNBlKaLJzmvntjukjMA0GCSqGSIb3DQEBDQUAMCExDTAL\nBgNVBAoMBENlcGgxEDAOBgNVBAMMB2NlcGhhZG0wHhcNMjIwNzEzMTE0NzA3WhcN\nMzIwNzEwMTE0NzA3WjAhMQ0wCwYDVQQKDARDZXBoMRAwDgYDVQQDDAdjZXBoYWRt\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAyyMe4DMA+MeYK7BHZMHB\nq7zjliEOcNgxomjU8qbf5USF7Mqrf6+/87XWqj4pCyAW8x0WXEr6A56a+cmBVmt+\nqtWDzl020aoId6lL5EgLLn6/kMDCCJLq++Lg9cEofMSvcZh+lY2f+1p+C+00xent\nrLXvXGOilAZWaQfojT2BpRnNWWIFbpFwlcKrlg2G0cFjV5c1m6a0wpsQ9JHOieq0\nSvwCixajwq3CwAYuuiU1wjI4oJO4Io1+g8yB3nH2Mo/25SApCxMXuXh4kHLQr/T4\n4hqisvG4uJYgKMcSIrWj5o25mclByGi1UI/kZkCUES94i7Z/3ihx4Bad0AMs/9tw\nFwIDAQABMA0GCSqGSIb3DQEBDQUAA4IBAQAf+pwz7Gd7mDwU2LY0TQXsK6/8KGzh\nHuX+ErOb8h5cOAbvCnHjyJFWf6gCITG98k9nxU9NToG0WYuNm/max1y/54f0dtxZ\npUo6KSNl3w6iYCfGOeUIj8isi06xMmeTgMNzv8DYhDt+P2igN6LenqWTVztogkiV\nxQ5ZJFFLEw4sN0CXnrZX3t5ruakxLXLTLKeE0I91YJvjClSBGkVJq26wOKQNHMhx\npWxeydQ5EgPZY+Aviz5Dnxe8aB7oSSovpXByzxURSabOuCK21awW5WJCGNpmqhWK\nZzACBDEstccj57c4OGV0eayHJRsluVr2e9NHRINZA3qdB37e6gsI1xHo\n-----END CERTIFICATE-----\n"""

ceph_generated_key = """-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDLIx7gMwD4x5gr\nsEdkwcGrvOOWIQ5w2DGiaNTypt/lRIXsyqt/r7/ztdaqPikLIBbzHRZcSvoDnpr5\nyYFWa36q1YPOXTbRqgh3qUvkSAsufr+QwMIIkur74uD1wSh8xK9xmH6VjZ/7Wn4L\n7TTF6e2ste9cY6KUBlZpB+iNPYGlGc1ZYgVukXCVwquWDYbRwWNXlzWbprTCmxD0\nkc6J6rRK/AKLFqPCrcLABi66JTXCMjigk7gijX6DzIHecfYyj/blICkLExe5eHiQ\nctCv9PjiGqKy8bi4liAoxxIitaPmjbmZyUHIaLVQj+RmQJQRL3iLtn/eKHHgFp3Q\nAyz/23AXAgMBAAECggEAVoTB3Mm8azlPlaQB9GcV3tiXslSn+uYJ1duCf0sV52dV\nBzKW8s5fGiTjpiTNhGCJhchowqxoaew+o47wmGc2TvqbpeRLuecKrjScD0GkCYyQ\neM2wlshEbz4FhIZdgS6gbuh9WaM1dW/oaZoBNR5aTYo7xYTmNNeyLA/jO2zr7+4W\n5yES1lMSBXpKk7bDGKYY4bsX2b5RLr2Grh2u2bp7hoLABCEvuu8tSQdWXLEXWpXo\njwmV3hc6tabypIa0mj2Dmn2Dmt1ppSO0AZWG/WAizN3f4Z0r/u9HnbVrVmh0IEDw\n3uf2LP5o3msG9qKCbzv3lMgt9mMr70HOKnJ8ohMSKQKBgQDLkNb+0nr152HU9AeJ\nvdz8BeMxcwxCG77iwZphZ1HprmYKvvXgedqWtS6FRU+nV6UuQoPUbQxJBQzrN1Qv\nwKSlOAPCrTJgNgF/RbfxZTrIgCPuK2KM8I89VZv92TSGi362oQA4MazXC8RAWjoJ\nSu1/PHzK3aXOfVNSLrOWvIYeZQKBgQD/dgT6RUXKg0UhmXj7ExevV+c7oOJTDlMl\nvLngrmbjRgPO9VxLnZQGdyaBJeRngU/UXfNgajT/MU8B5fSKInnTMawv/tW7634B\nw3v6n5kNIMIjJmENRsXBVMllDTkT9S7ApV+VoGnXRccbTiDapBThSGd0wri/CuwK\nNWK1YFOeywKBgEDyI/XG114PBUJ43NLQVWm+wx5qszWAPqV/2S5MVXD1qC6zgCSv\nG9NLWN1CIMimCNg6dm7Wn73IM7fzvhNCJgVkWqbItTLG6DFf3/DPODLx1wTMqLOI\nqFqMLqmNm9l1Nec0dKp5BsjRQzq4zp1aX21hsfrTPmwjxeqJZdioqy2VAoGAXR5X\nCCdSHlSlUW8RE2xNOOQw7KJjfWT+WAYoN0c7R+MQplL31rRU7dpm1bLLRBN11vJ8\nMYvlT5RYuVdqQSP6BkrX+hLJNBvOLbRlL+EXOBrVyVxHCkDe+u7+DnC4epbn+N8P\nLYpwqkDMKB7diPVAizIKTBxinXjMu5fkKDs5n+sCgYBbZheYKk5M0sIxiDfZuXGB\nkf4mJdEkTI1KUGRdCwO/O7hXbroGoUVJTwqBLi1tKqLLarwCITje2T200BYOzj82\nqwRkCXGtXPKnxYEEUOiFx9OeDrzsZV00cxsEnX0Zdj+PucQ/J3Cvd0dWUspJfLHJ\n39gnaegswnz9KMQAvzKFdg==\n-----END PRIVATE KEY-----\n"""


class TestAgent:
    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: cephadm_root_ca)
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: TLSCredentials(ceph_generated_cert, ceph_generated_key))
    @patch(
        "cephadm.services.agent.CephadmAgent._get_ceph_volume_image",
        return_value="quay.io/ceph/ceph:test"
    )
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_deploy_cephadm_agent(self, _run_cephadm, _get_ceph_volume_image, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        # the agent service is owned by use_agent: 'orch apply' accepts only
        # the default spec, and 'orch rm' is refused while use_agent is true
        cephadm_module.use_agent = True
        agent_spec = CephadmAgentHelpers.agent_spec()
        agent_config = {
            "agent.json": json.dumps({
                "target_ip": "::1",
                "target_port": 7150,
                "listener_port": 4721,
                "host": "test",
                "container_image": "quay.io/ceph/ceph:test",
                "device_enhanced_scan": "False",
                "metadata_compresion_enabled": False,
                "refresh_period": 20,
                "initial_startup_delay_max": 10,
                "jitter_seconds": 10,
                "report_timeout": 20,
            }),
            "keyring": "[client.agent.test]\nkey = None\n",
            "root_cert.pem": f"{cephadm_root_ca}",
            "listener.crt": f"{ceph_generated_cert}",
            "listener.key": f"{ceph_generated_key}",
        }

        with with_host(cephadm_module, 'test'), \
                patch('cephadm.agent.CephadmAgentHelpers.check_agent_service_remove'):
            with with_service(cephadm_module, agent_spec):
                _run_cephadm.assert_called_with(
                    "test",
                    "agent.test",
                    ['_orch', 'deploy'],
                    [],
                    stdin=json.dumps({
                        "fsid": "fsid",
                        "name": 'agent.test',
                        "image": '',
                        "deploy_arguments": [],
                        "params": {
                            'tcp_ports': [4721],
                        },
                        "meta": {
                            'service_name': 'agent',
                            'ports': [4721],
                            'ip': None,
                            'deployed_by': [],
                            'rank': None,
                            'rank_generation': None,
                            'extra_container_args': None,
                            'extra_entrypoint_args': None,
                        },
                        "config_blobs": agent_config,
                    }),
                    error_ok=True,
                    use_current_daemon_image=False,
                )
        _get_ceph_volume_image.assert_called_with(cephadm_module)

    @patch(
        "cephadm.services.agent.CephadmAgent._get_ceph_volume_image",
        return_value="quay.io/ceph/ceph:test"
    )
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_agent_spec_without_ssl_gets_listener_credentials(
            self, _run_cephadm, _get_ceph_volume_image, cephadm_module: CephadmOrchestrator):
        # A hand-written agent spec (or one stored by tentacle) has no
        # 'ssl'. The agent must still be deployed with a cephadm-signed
        # listener certificate and key.
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        agent_spec = ServiceSpec.from_json({'service_type': 'agent',
                                            'placement': {'host_pattern': '*'}})
        # the agent service is owned by use_agent: 'orch apply' is refused
        # while it is false, and 'orch rm' while it is true
        cephadm_module.use_agent = True
        with with_host(cephadm_module, 'test'), \
                patch('cephadm.agent.CephadmAgentHelpers.check_agent_service_remove'):
            with with_service(cephadm_module, agent_spec):
                deploys = [c for c in _run_cephadm.call_args_list
                           if c.args[1] == 'agent.test' and c.args[2] == ['_orch', 'deploy']]
                assert deploys
                config = json.loads(deploys[-1].kwargs['stdin'])['config_blobs']
                assert config['listener.crt'].startswith('-----BEGIN CERTIFICATE-----')
                assert 'PRIVATE KEY-----' in config['listener.key']
                tls_creds = cephadm_module.cert_mgr.get_self_signed_tls_credentials('agent', 'test')
                assert tls_creds.cert == config['listener.crt']
                assert tls_creds.key == config['listener.key']

    @patch('cephadm.cert_mgr.CertMgr.get_root_ca', lambda instance: cephadm_root_ca)
    @patch("cephadm.services.cephadmservice.CephadmService.get_certificates",
           lambda instance, dspec, ips=None, fqdns=None: EMPTY_TLS_CREDENTIALS)
    @patch(
        "cephadm.services.agent.CephadmAgent._get_ceph_volume_image",
        return_value="quay.io/ceph/ceph:test"
    )
    @patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_agent_config_refused_without_listener_credentials(
            self, _run_cephadm, _get_ceph_volume_image, cephadm_module: CephadmOrchestrator):
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            daemon_spec = CephadmDaemonDeploySpec(
                host='test', daemon_id='test', service_name='agent', daemon_type='agent')
            daemon_spec.keyring = 'keyring'
            svc = service_registry.get_service('agent')
            with pytest.raises(OrchestratorError, match='no TLS certificate/key for the agent listener'):
                svc.generate_config(DaemonDeployContext(daemon_spec, ServiceSpec('agent')))

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_proceeds_when_agent_unreachable(self, _run_cephadm, cephadm_module: CephadmOrchestrator, caplog):
        # an agent can keep reporting in fine while the mgr still can't push
        # to it (e.g. its listener port is firewalled). 3 failed pushes in a
        # row should stop that host from blocking the apply of other specs.
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        cephadm_module.use_agent = True
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.metadata_up_to_date['test'] = False
            for _ in range(3):
                cephadm_module.agent_cache.record_message_failure('test')

            caplog.set_level(logging.WARNING)
            CephadmServe(cephadm_module)._apply_all_services()
            assert any('appears unreachable' in r.message for r in caplog.records)
            # the wait is over, not just skipped this one time
            assert cephadm_module.agent_cache.apply_services_wait_since is None

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_waits_on_genuinely_stale_host(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # a host that is simply slow to report in, with no messenger
        # failures recorded, should still block the apply as before
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        cephadm_module.use_agent = True
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.metadata_up_to_date['test'] = False
            assert cephadm_module.agent_helpers.ok_to_apply_despite_stale_metadata() is False

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_proceeds_after_wait_cap(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # even if a host is never flagged unreachable, the wait should not
        # go on forever
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        cephadm_module.use_agent = True
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.metadata_up_to_date['test'] = False
            now = datetime_now()
            cephadm_module.agent_cache.apply_services_wait_since = now - timedelta(seconds=301)
            with mock.patch('cephadm.agent.datetime_now', lambda: now):
                assert cephadm_module.agent_helpers.ok_to_apply_despite_stale_metadata() is True

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_apply_wait_timer_persists_across_cap_bypass(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # once the cap lets specs apply despite stale metadata, the next
        # pass should not restart the wait from scratch, or the cap only
        # ever unblocks one pass every 300 seconds instead of staying clear
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        cephadm_module.use_agent = True
        with with_host(cephadm_module, 'test'):
            cephadm_module.cache.metadata_up_to_date['test'] = False
            now = datetime_now()
            wait_since = now - timedelta(seconds=301)
            cephadm_module.agent_cache.apply_services_wait_since = wait_since
            with mock.patch('cephadm.agent.datetime_now', lambda: now):
                CephadmServe(cephadm_module)._apply_all_services()
                assert cephadm_module.agent_cache.apply_services_wait_since == wait_since

                CephadmServe(cephadm_module)._apply_all_services()
                assert cephadm_module.agent_cache.apply_services_wait_since == wait_since

    @mock.patch("cephadm.serve.CephadmServe._run_cephadm")
    def test_stale_ls_report_ignored_until_ack_catches_up(self, _run_cephadm, cephadm_module: CephadmOrchestrator):
        # a host's agent can keep sending its regular report even while its
        # ack is behind, for example while the mgr can't push anything to
        # it. If that report reflects a daemon list from before we deployed
        # something there over SSH, applying it would erase the new daemon
        # from the cache and cause a duplicate deploy on the next pass. Only
        # a report whose ack matches the latest request should be trusted.
        from cephadm.agent import HostData
        _run_cephadm.side_effect = async_side_effect(('{}', '', 0))
        with with_host(cephadm_module, 'test'):
            cephadm_module.agent_cache.agent_counter['test'] = 2
            stale_data = {'host': 'test', 'port': 4721, 'ack': '1', 'ls': [{'name': 'crash.test'}]}
            fresh_data = {'host': 'test', 'port': 4721, 'ack': '2', 'ls': [{'name': 'crash.test'}]}

            with mock.patch.object(cephadm_module, '_process_ls_output') as process_ls:
                HostData(cephadm_module).handle_metadata(stale_data)
                process_ls.assert_not_called()

            with mock.patch.object(cephadm_module, '_process_ls_output') as process_ls, \
                    mock.patch.object(cephadm_module, 'update_failed_daemon_health_check'):
                HostData(cephadm_module).handle_metadata(fresh_data)
                process_ls.assert_called_once()

    def test_message_thread_requires_ack(self, cephadm_module: CephadmOrchestrator):
        # the agent's listener sends back an error string, not a closed
        # connection, when it rejects a message. That must still count as
        # a failed delivery, not a successful one.
        from cephadm.agent import AgentMessageThread

        secure = mock.MagicMock(name='tls_socket')
        secure.__enter__.return_value = secure
        ctx = mock.MagicMock(name='ssl_ctx')
        ctx.wrap_socket.return_value = secure

        with mock.patch.object(cephadm_module.http_server.agent, 'get_client_ssl_context', return_value=ctx), \
                mock.patch('cephadm.agent.socket.socket') as sock:
            sock.return_value.__enter__.return_value = sock.return_value

            secure.recv.return_value = b'could not process message'
            AgentMessageThread('test', 4721, {'counter': 1}, cephadm_module).run()
            assert cephadm_module.agent_cache.mgr_to_agent_messenger_failures.get('test', 0) == 1

            secure.recv.return_value = b'ACK'
            AgentMessageThread('test', 4721, {'counter': 1}, cephadm_module).run()
            assert cephadm_module.agent_cache.mgr_to_agent_messenger_failures.get('test', 0) == 0

    def test_message_thread_counts_refused_connection(self, cephadm_module: CephadmOrchestrator):
        # a firewalled listener refuses the connection outright, which is
        # retried once and then given up on. That give-up must still count
        # as a failed delivery, same as a rejected message would.
        from cephadm.agent import AgentMessageThread

        secure = mock.MagicMock(name='tls_socket')
        secure.__enter__.return_value = secure
        secure.connect.side_effect = ConnectionRefusedError('refused')
        ctx = mock.MagicMock(name='ssl_ctx')
        ctx.wrap_socket.return_value = secure

        with mock.patch.object(cephadm_module.http_server.agent, 'get_client_ssl_context', return_value=ctx), \
                mock.patch('cephadm.agent.socket.socket') as sock, \
                mock.patch('cephadm.agent.time.sleep'):
            sock.return_value.__enter__.return_value = sock.return_value
            AgentMessageThread('test', 4721, {'counter': 1}, cephadm_module).run()

        assert secure.connect.call_count == 2
        assert cephadm_module.agent_cache.mgr_to_agent_messenger_failures.get('test', 0) == 1

    def test_messenger_failures_reset_on_config_delivered(self, cephadm_module: CephadmOrchestrator):
        # a confirmed config delivery, SSH or HTTP, means the host isn't
        # push unreachable anymore. Without this, an SSH redeploy could
        # reset the ack counter (making metadata look fresh again) while
        # the failure count stayed stuck, freezing that host's daemon list.
        from cephadm.services.cephadmservice import CephadmDaemonDeploySpec

        for _ in range(3):
            cephadm_module.agent_cache.record_message_failure('test')
        assert cephadm_module.agent_helpers.agent_push_unreachable('test') is True

        daemon_spec = CephadmDaemonDeploySpec(host='test', daemon_id='test', service_name='agent')
        cephadm_module.agent_cache.agent_config_successfully_delivered(daemon_spec)
        assert cephadm_module.agent_helpers.agent_push_unreachable('test') is False

    def test_messenger_failures_cleared_when_agent_disabled(self, cephadm_module: CephadmOrchestrator):
        # turning use_agent off and back on should not resurrect an old
        # failure count against a brand new agent that never tried a push
        cephadm_module.agent_cache.record_message_failure('test')
        cephadm_module.use_agent = False
        cephadm_module.agent_helpers._handle_use_agent_setting()
        assert cephadm_module.agent_cache.mgr_to_agent_messenger_failures == {}


def test_agent_get_dependencies():
    from unittest.mock import MagicMock
    from cephadm.services.agent import CephadmAgent

    mgr = MagicMock()
    mgr.http_server.agent.server_port = 7150
    mgr.get_mgr_ip.return_value = '10.0.0.1'
    mgr.cert_mgr.get_root_ca.return_value = 'ROOT-CA'
    mgr.get_container_image.return_value = 'quay.io/ceph/ceph:test'

    options = {
        'device_enhanced_scan': True,
        'agent_metadata_compresion_enabled': True,
        'agent_starting_port': 4721,
        'agent_refresh_rate': -1,
        'agent_avg_concurrency': -1,
        'agent_initial_startup_delay_max': -1,
        'agent_jitter_seconds': -1,
    }
    mgr.get_module_option.side_effect = lambda opt: options[opt]

    expected = sorted([
        '10.0.0.1',
        '7150',
        'ROOT-CA',
        'True',
        'quay.io/ceph/ceph:test',
        'device_enhanced_scan: True',
        'agent_metadata_compresion_enabled: True',
        'agent_starting_port: 4721',
        'agent_refresh_rate: -1',
        'agent_avg_concurrency: -1',
        'agent_initial_startup_delay_max: -1',
        'agent_jitter_seconds: -1',
    ])

    deps = CephadmAgent.get_dependencies(mgr)
    assert deps == expected
    mgr.http_server.agent.compute_agents_refrsh_rate.assert_not_called()
    mgr.http_server.agent.get_initial_delay.assert_not_called()
    mgr.http_server.agent.get_jitter.assert_not_called()

    # Auto-computed pacing values depend on host count, but host count itself
    # must not invalidate agent dependencies and trigger a config fan-out.
    mgr.cache.get_hosts.return_value = ['host1']
    assert CephadmAgent.get_dependencies(mgr) == deps
    mgr.cache.get_hosts.return_value = [f'host{i}' for i in range(300)]
    assert CephadmAgent.get_dependencies(mgr) == deps

    # An explicit user option change is a real configuration dependency.
    options['agent_refresh_rate'] = 60
    assert CephadmAgent.get_dependencies(mgr) != deps
