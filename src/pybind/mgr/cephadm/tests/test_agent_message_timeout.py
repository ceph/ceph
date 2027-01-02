import socket
from typing import Optional, Tuple
from unittest import mock

from cephadm.agent import AGENT_MESSAGE_TIMEOUT, AgentMessageThread


def _fake_mgr() -> mock.MagicMock:
    mgr = mock.MagicMock(name='mgr')
    mgr.inventory.__contains__.return_value = False
    mgr.agent_cache.sending_agent_message = {}
    return mgr


def _patched_socket(connect_side_effect: Optional[BaseException] = None) -> Tuple[mock.MagicMock, mock.MagicMock, mock.MagicMock]:
    raw = mock.MagicMock(name='raw_socket')
    raw.__enter__.return_value = raw
    secure = mock.MagicMock(name='tls_socket')
    secure.__enter__.return_value = secure
    secure.recv.return_value = b'ACK'
    if connect_side_effect is not None:
        secure.connect.side_effect = connect_side_effect
    ctx = mock.MagicMock(name='ssl_ctx')
    ctx.wrap_socket.return_value = secure
    return raw, secure, ctx


def _thread(mgr: mock.MagicMock, ctx: mock.MagicMock) -> AgentMessageThread:
    mgr.http_server.agent.get_client_ssl_context.return_value = ctx
    return AgentMessageThread('h', 1234, {'counter': 1}, mgr)


def test_send_sets_a_timeout_and_closes_the_socket() -> None:
    mgr = _fake_mgr()
    raw, secure, ctx = _patched_socket()
    thread = _thread(mgr, ctx)
    with mock.patch('cephadm.agent.socket.socket', return_value=raw):
        thread.run()
    assert thread.get_agent_response() == 'ACK'
    raw.settimeout.assert_called_once_with(AGENT_MESSAGE_TIMEOUT)
    assert ctx.wrap_socket.call_args[0][0] is raw
    raw.__exit__.assert_called_once()
    secure.__exit__.assert_called_once()
    mgr.log.error.assert_not_called()
    assert mgr.agent_cache.sending_agent_message['h'] is False


def test_refused_connection_is_retried_once() -> None:
    mgr = _fake_mgr()
    raw, secure, ctx = _patched_socket(ConnectionRefusedError('refused'))
    thread = _thread(mgr, ctx)
    with mock.patch('cephadm.agent.socket.socket', return_value=raw), \
            mock.patch('cephadm.agent.time.sleep') as sleep:
        thread.run()
    assert secure.connect.call_count == 2
    sleep.assert_called_once()
    assert raw.__exit__.call_count == 2
    mgr.log.error.assert_called_once()
    assert mgr.agent_cache.sending_agent_message['h'] is False


def test_refused_then_accepted_connection_is_delivered() -> None:
    mgr = _fake_mgr()
    raw, secure, ctx = _patched_socket()
    secure.connect.side_effect = [ConnectionRefusedError('refused'), None]
    thread = _thread(mgr, ctx)
    with mock.patch('cephadm.agent.socket.socket', return_value=raw), \
            mock.patch('cephadm.agent.time.sleep'):
        thread.run()
    assert secure.connect.call_count == 2
    assert thread.get_agent_response() == 'ACK'
    mgr.log.error.assert_not_called()
    assert mgr.agent_cache.sending_agent_message['h'] is False


def test_timeout_is_not_retried() -> None:
    mgr = _fake_mgr()
    raw, secure, ctx = _patched_socket(socket.timeout('timed out'))
    thread = _thread(mgr, ctx)
    with mock.patch('cephadm.agent.socket.socket', return_value=raw), \
            mock.patch('cephadm.agent.time.sleep') as sleep:
        thread.run()
    assert secure.connect.call_count == 1
    sleep.assert_not_called()
    raw.__exit__.assert_called_once()
    mgr.log.error.assert_called_once()
    assert mgr.agent_cache.sending_agent_message['h'] is False
