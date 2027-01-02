from unittest import mock

import pytest

from cephadm.agent import AGENT_MESSAGE_TIMEOUT, AgentMessageThread
from cephadm.tests.fixtures import _run_cephadm, with_host


@pytest.mark.parametrize('addr', ['10.0.0.1', '2001:db8::1'])
@mock.patch("cephadm.serve.CephadmServe._run_cephadm", _run_cephadm('[]'))
@mock.patch('cephadm.agent.socket.create_connection')
def test_agent_message_thread_connect(_create_connection, addr, cephadm_module):
    raw_socket = _create_connection.return_value.__enter__.return_value
    ssl_ctx = mock.MagicMock(name='ssl_ctx')
    secure_socket = ssl_ctx.wrap_socket.return_value.__enter__.return_value
    secure_socket.recv.return_value = b'ACK'
    with mock.patch.object(cephadm_module.http_server.agent, 'get_client_ssl_context',
                           return_value=ssl_ctx):
        with with_host(cephadm_module, 'host1', addr=addr):
            t = AgentMessageThread('host1', 7150, {'counter': 1}, cephadm_module)
            t.run()

            # no address family is forced: it follows the host's address
            _create_connection.assert_called_once_with(
                (addr, 7150), timeout=AGENT_MESSAGE_TIMEOUT)
            ssl_ctx.wrap_socket.assert_called_once_with(raw_socket, server_hostname=addr)
            secure_socket.sendall.assert_called_once()
            assert t.agent_response == 'ACK'
            assert cephadm_module.agent_cache.sending_agent_message['host1'] is False
