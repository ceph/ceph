import datetime
import io
import os
import selectors
import socket
import ssl
import tempfile
import threading
import time
import unittest
from unittest import mock
from unittest.mock import MagicMock, call, patch
import cherrypy
import cherrypy_mgr
from cheroot.makefile import SOCK_WRITE_BLOCKSIZE
import logging

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from cherrypy_mgr import (CherryPyMgr, CherryPyAccessFilter, _SSLBuiltinAdapter,
                          _SSLStreamWriter)


class TestCherryPyAccessFilter(unittest.TestCase):
    def setUp(self):
        self.filter = CherryPyAccessFilter(interval=300.0)
        self.monotonic_patcher = mock.patch('cherrypy_mgr.time.monotonic', return_value=100.0)
        self.mock_monotonic = self.monotonic_patcher.start()

    def tearDown(self):
        self.monotonic_patcher.stop()

    def _record(self, name: str, message: str) -> logging.LogRecord:
        return logging.LogRecord(name, logging.INFO, __file__, 0, message, (), None)

    def test_rate_limits_200_within_interval(self):
        record = self._record(
            'cherrypy.access.123',
            '127.0.0.1 - - [time] "GET /metrics HTTP/1.1" 200 1 "" "Prometheus/3.6.0"'
        )

        self.assertTrue(self.filter.filter(record))
        self.assertFalse(self.filter.filter(record))

    def test_non_200_always_passes(self):
        record = self._record(
            'cherrypy.access.123',
            '127.0.0.1 - - [time] "GET /metrics HTTP/1.1" 500 1 "" "Prometheus/3.6.0"'
        )

        self.assertTrue(self.filter.filter(record))
        self.assertTrue(self.filter.filter(record))
        self.assertEqual(self.filter._last, {})

    def test_regex_key_extraction_without_query_params(self):
        record = self._record(
            'cherrypy.access.123',
            '127.0.0.1 - - [time] "GET /metrics HTTP/1.1" 200 1 "" "Prometheus/3.6.0"'
        )

        self.assertTrue(self.filter.filter(record))
        self.assertEqual(self.filter._last, {'/metrics': 100.0})

    def test_regex_key_extraction_with_query_params(self):
        record = self._record(
            'cherrypy.access.123',
            '127.0.0.1 - - [time] "GET /sd/prometheus/sd-config?service=ceph HTTP/1.1" 200 1 "" "Prometheus/3.6.0"'
        )

        self.assertTrue(self.filter.filter(record))
        self.assertEqual(
            self.filter._last,
            {'/sd/prometheus/sd-config?service=ceph': 100.0}
        )

    def test_fallback_when_regex_does_not_match(self):
        message = 'raw" 200 message without an HTTP request pattern'
        record = self._record('cherrypy.access.123', message)

        self.assertTrue(self.filter.filter(record))
        self.assertEqual(
            self.filter._last,
            {'raw" 200 message without an HTTP request pattern': 100.0}
        )


class TestCherryPyMgr(unittest.TestCase):
    def setUp(self):
        CherryPyMgr._trees = {}
        CherryPyMgr._ssl_adapters = {}
        self.patcher_engine = mock.patch('cherrypy_mgr.cherrypy.engine')
        self.mock_engine = self.patcher_engine.start()
        self.mock_engine.state = cherrypy.engine.states.STOPPED

        self.patcher_config = mock.patch('cherrypy_mgr.cherrypy.config')
        self.mock_config = self.patcher_config.start()

        self.patcher_server = mock.patch('cherrypy_mgr.cherrypy.server')
        self.mock_server = self.patcher_server.start()

    def tearDown(self):
        self.patcher_engine.stop()
        self.patcher_config.stop()
        self.patcher_server.stop()
        self.patcher_engine.stop()
    
    @mock.patch('cherrypy_mgr.ServerAdapter')
    @mock.patch('cherrypy_mgr.WSGIServer')
    def test_mount(self, mock_wsgi_server, mock_server_adapter):
        tree = mock.MagicMock(spec=cherrypy._cptree.Tree)
        name = 'test_app'
        bind_addr = ('127.0.0.0', 8080)
        ssl_info = None

        adapter, _ = CherryPyMgr.mount(tree, name, bind_addr, ssl_info)

        self.assertIn(name, CherryPyMgr._trees)
        self.assertEqual(CherryPyMgr._trees[name], tree)
        self.mock_server.unsubscribe.assert_called_once()
        self.mock_engine.autoreload.unsubscribe.assert_called_once()
        self.mock_engine.start.assert_called_once()
        mock_wsgi_server.assert_called_with(
            bind_addr=bind_addr,
            wsgi_app=tree,
            numthreads=30,
            server_name='Ceph-Mgr'
        )
        mock_server_adapter.return_value.start.assert_called_once()

    @mock.patch('cherrypy_mgr.ServerAdapter')
    @mock.patch('cherrypy_mgr.WSGIServer')
    def test_mount_with_server_options(self, mock_wsgi_server, mock_server_adapter):
        tree = mock.MagicMock(spec=cherrypy._cptree.Tree)
        bind_addr = ('127.0.0.1', 8083)
        options = {'request_queue_size': 512}

        CherryPyMgr.mount(tree, 'opts_app', bind_addr, server_options=options)

        mock_wsgi_server.assert_called_with(
            bind_addr=bind_addr,
            wsgi_app=tree,
            numthreads=30,
            server_name='Ceph-Mgr',
            request_queue_size=512,
        )

    @mock.patch('cherrypy_mgr.ServerAdapter')
    @mock.patch('cherrypy_mgr.WSGIServer')
    def test_mount_engine_already_started(self, mock_wsgi_server, mock_server_adapter):
        self.mock_engine.state = cherrypy.engine.states.STARTED

        tree = mock.MagicMock(spec=cherrypy._cptree.Tree)
        name = 'another_app'
        bind_addr = ('127.0.0.1', 8082)

        adapter, _ = CherryPyMgr.mount(tree, name, bind_addr)

        self.mock_engine.start.assert_not_called()
        mock_server_adapter.return_value.start.assert_called_once()

    @mock.patch('cherrypy_mgr._SSLBuiltinAdapter')
    @mock.patch('cherrypy_mgr.ServerAdapter')
    @mock.patch('cherrypy_mgr.WSGIServer')
    def test_mount_with_ssl(self, mock_wsgi_server, mock_server_adapter, mock_ssl_adapter):
        tree = mock.MagicMock(spec=cherrypy._cptree.Tree)
        name = 'ssl_app'
        bind_addr = ('127.0.0.1', 8080)
        ssl_info = {
            'cert': '/path/to/cert.pem',
            'key': '/path/to/key.pem',
            'context': 'fake_context'
        }

        CherryPyMgr.mount(tree, name, bind_addr, ssl_info)

        mock_wsgi_server.assert_called_once()
        server_instance = mock_wsgi_server.return_value

        mock_ssl_adapter.assert_called_once_with(ssl_info['cert'], ssl_info['key'])
        self.assertEqual(mock_ssl_adapter.return_value.context, 'fake_context')
        self.assertEqual(server_instance.ssl_adapter, mock_ssl_adapter.return_value)

    @mock.patch('cherrypy_mgr.DeferredHandshakeSSLAdapter')
    @mock.patch('cherrypy_mgr._SSLBuiltinAdapter')
    @mock.patch('cherrypy_mgr.ServerAdapter')
    @mock.patch('cherrypy_mgr.WSGIServer')
    def test_mount_with_ssl_deferred_handshake(self, mock_wsgi_server, mock_server_adapter,
                                               mock_ssl_adapter, mock_deferred_ssl_adapter):
        tree = mock.MagicMock(spec=cherrypy._cptree.Tree)
        ssl_info = {
            'cert': '/path/to/cert.pem',
            'key': '/path/to/key.pem',
            'defer_handshake': True,
        }

        CherryPyMgr.mount(tree, 'deferred_app', ('127.0.0.1', 8080), ssl_info)

        mock_ssl_adapter.assert_not_called()
        mock_deferred_ssl_adapter.assert_called_once_with(ssl_info['cert'], ssl_info['key'])
        self.assertEqual(mock_wsgi_server.return_value.ssl_adapter,
                         mock_deferred_ssl_adapter.return_value)
        self.assertEqual(mock_wsgi_server.return_value.ConnectionClass,
                         cherrypy_mgr.DeferredHandshakeConnection)

    def test_get_server_config(self):
        tree = cherrypy._cptree.Tree()
        app_one = mock.Mock()
        app_one.config = {'id': 'app_one'}
        
        app_two = mock.Mock()
        app_two.config = {'id': 'app_two'}

        tree.apps['/app_one'] = app_one
        tree.apps['/app_two'] = app_two
        CherryPyMgr._trees['test_app'] = tree

        # get the config of app_two using different mount point formats
        result = CherryPyMgr.get_server_config('test_app', '/app_two')
        self.assertEqual(result, {'id': 'app_two'})
        result = CherryPyMgr.get_server_config('test_app', '/app_two/')
        self.assertEqual(result, {'id': 'app_two'})

        # for app_one, test with mount point '/' and '/app_one'
        result = CherryPyMgr.get_server_config('test_app', '/app_one')
        self.assertEqual(result, {'id': 'app_one'})
        result = CherryPyMgr.get_server_config('test_app', '/')
        self.assertIsNone(result, {'id': 'app_one'})

        # test non-existent app and mount point
        self.assertIsNone(CherryPyMgr.get_server_config('ghost_app'))
        self.assertIsNone(CherryPyMgr.get_server_config('test_app', '/missing'))

    def test_reload_ssl_contexts_preserves_explicit_floor_and_swaps_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            cert_path, key_path = _self_signed_cert(tmp)
            orig_ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            orig_ctx.load_cert_chain(cert_path, key_path)
            orig_ctx.minimum_version = ssl.TLSVersion.TLSv1_3

            tree = mock.MagicMock(spec=cherrypy._cptree.Tree)
            with mock.patch('cherrypy_mgr.ServerAdapter') as mock_sa:
                def fake_sa(engine, server, bind_addr):
                    sa = mock.MagicMock()
                    sa.httpserver = server
                    return sa
                mock_sa.side_effect = fake_sa

                dash_adapter, _ = CherryPyMgr.mount(
                    tree,
                    'dash_ssl',
                    ('127.0.0.1', 8443),
                    ssl_info={'cert': cert_path, 'key': key_path, 'context': orig_ctx},
                )
                prom_adapter, _ = CherryPyMgr.mount(
                    tree,
                    'prom_ssl',
                    ('127.0.0.1', 9283),
                    ssl_info={'cert': cert_path, 'key': key_path},
                )

                self.assertIs(dash_adapter.httpserver.ssl_adapter.context, orig_ctx)
                orig_prom_ctx = prom_adapter.httpserver.ssl_adapter.context
                reloaded = CherryPyMgr.reload_ssl_contexts()
                self.assertEqual(reloaded, 2)

                new_dash_ctx = dash_adapter.httpserver.ssl_adapter.context
                self.assertIsInstance(new_dash_ctx, ssl.SSLContext)
                self.assertIsNot(new_dash_ctx, orig_ctx)
                self.assertEqual(new_dash_ctx.minimum_version, ssl.TLSVersion.TLSv1_3)
                self.assertEqual(new_dash_ctx.verify_mode, orig_ctx.verify_mode)

                new_prom_ctx = prom_adapter.httpserver.ssl_adapter.context
                self.assertIsInstance(new_prom_ctx, ssl.SSLContext)
                self.assertIsNot(new_prom_ctx, orig_prom_ctx)

                CherryPyMgr.unregister('dash_ssl')
                CherryPyMgr.unregister('prom_ssl')
                self.assertEqual(CherryPyMgr.reload_ssl_contexts(), 0)

    def test_reload_ssl_contexts_keeps_existing_context_on_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            cert_path, key_path = _self_signed_cert(tmp)
            orig_ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            orig_ctx.load_cert_chain(cert_path, key_path)

            tree = mock.MagicMock(spec=cherrypy._cptree.Tree)
            with mock.patch('cherrypy_mgr.ServerAdapter') as mock_sa:
                def fake_sa(engine, server, bind_addr):
                    sa = mock.MagicMock()
                    sa.httpserver = server
                    return sa
                mock_sa.side_effect = fake_sa

                adapter, _ = CherryPyMgr.mount(
                    tree,
                    'bad_reload',
                    ('127.0.0.1', 8444),
                    ssl_info={
                        'cert': cert_path,
                        'key': key_path,
                        'context': orig_ctx,
                        'context_factory': mock.Mock(side_effect=RuntimeError('boom')),
                    },
                )

                reloaded = CherryPyMgr.reload_ssl_contexts()
                self.assertEqual(reloaded, 0)
                self.assertIs(adapter.httpserver.ssl_adapter.context, orig_ctx)


def _self_signed_cert(directory: str):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'localhost')])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName('localhost')]), critical=False)
        .sign(key, hashes.SHA256())
    )
    cert_path = os.path.join(directory, 'cert.pem')
    key_path = os.path.join(directory, 'key.pem')
    with open(cert_path, 'wb') as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))
    with open(key_path, 'wb') as f:
        f.write(key.private_bytes(serialization.Encoding.PEM,
                                  serialization.PrivateFormat.PKCS8,
                                  serialization.NoEncryption()))
    return cert_path, key_path


class TestDeferredHandshakeSSLAdapter(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cert, self.key = _self_signed_cert(self.tmp.name)
        self.listener = socket.create_server(('127.0.0.1', 0))
        self.port = self.listener.getsockname()[1]

    def tearDown(self):
        self.listener.close()
        self.tmp.cleanup()

    def test_wrap_leaves_the_handshake_to_the_first_read(self):
        adapter = cherrypy_mgr.DeferredHandshakeSSLAdapter(self.cert, self.key)
        client = socket.create_connection(('127.0.0.1', self.port))
        server, _ = self.listener.accept()
        server.settimeout(10)

        # The client has not started its handshake. BuiltinSSLAdapter.wrap()
        # would wait for it here; this one returns at once.
        start = time.monotonic()
        s, environ = adapter.wrap(server)
        self.assertLess(time.monotonic() - start, 1.0)
        self.assertEqual(environ, {'wsgi.url_scheme': 'https', 'HTTPS': 'on'})
        self.assertIsNone(s.cipher())

        def send_request():
            ctx = ssl.create_default_context(cafile=self.cert)
            with ctx.wrap_socket(client, server_hostname='localhost') as tls:
                tls.sendall(b'GET / HTTP/1.1\r\n')
        t = threading.Thread(target=send_request)
        t.start()
        line = s.makefile('rb').readline()
        t.join(10)
        self.assertEqual(line, b'GET / HTTP/1.1\r\n')
        self.assertIsNotNone(s.cipher())
        s.close()

    def _connection(self, server_sock):
        adapter = cherrypy_mgr.DeferredHandshakeSSLAdapter(self.cert, self.key)
        s, _ = adapter.wrap(server_sock)
        server = mock.MagicMock(protocol='HTTP/1.1', peercreds_enabled=False,
                                peercreds_resolve_enabled=False)
        return cherrypy_mgr.DeferredHandshakeConnection(server, s, adapter.makefile)

    def test_failed_handshake_closes_quietly(self):
        client = socket.create_connection(('127.0.0.1', self.port))
        server_sock, _ = self.listener.accept()
        server_sock.settimeout(10)
        conn = self._connection(server_sock)
        client.close()

        self.assertFalse(conn.communicate())
        conn.server.error_log.assert_not_called()
        conn.socket.close()

    def test_plain_http_gets_400(self):
        client = socket.create_connection(('127.0.0.1', self.port))
        server_sock, _ = self.listener.accept()
        server_sock.settimeout(10)
        conn = self._connection(server_sock)
        client.sendall(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')

        self.assertFalse(conn.communicate())
        conn.server.error_log.assert_not_called()
        client.settimeout(10)
        self.assertTrue(client.recv(100).startswith(b'HTTP/1.1 400 Bad Request'))
        client.close()
        conn.socket.close()

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_writer(raw_mock):
    """Return a minimal object that exercises _flush_unlocked and _ssl_wait.

    We avoid going through _pyio.BufferedWriter.__init__ (which requires a
    real socket and causes C-level crashes on exception propagation in some
    Python versions).  Instead we construct a plain object whose __class__ is
    _SSLStreamWriter and populate only the attributes the two methods touch:

      _write_buf  — bytearray consumed by _flush_unlocked
      raw         — object whose .write() is called
      _checkClosed — called at the top of _flush_unlocked (no-op here)
    """
    raw_mock.closed = False

    class _Bare(_SSLStreamWriter):
        """Subclass that skips BufferedWriter.__init__ entirely.

        Declaring 'raw' as a plain class attribute shadows the C-level
        property on BufferedWriter so instance assignment works normally.
        """
        raw = None  # shadows the C property; set to mock in __init__

        def __init__(self):
            # Deliberately do NOT call super().__init__() to avoid the
            # C-level buffer setup that requires a real socket descriptor.
            # We must still provide the attributes that _pyio's __del__
            # and close() access so we don't get noisy destructor warnings.
            self._write_buf = bytearray()
            self._write_lock = threading.RLock()
            self.raw = raw_mock
            self._checkClosed = MagicMock()

        def close(self):
            # No-op: skip the parent close() which tries to flush the
            # C-backed buffer and would crash without a real file descriptor.
            pass

    return _Bare()


# ---------------------------------------------------------------------------
# SSL exception hierarchy
# ---------------------------------------------------------------------------

class TestSSLExceptionHierarchy(unittest.TestCase):
    """Confirm the preconditions that make the bug possible."""

    def test_sslwantwriteerror_not_caught_by_blockingio(self):
        """ssl.SSLWantWriteError must NOT be a subclass of io.BlockingIOError.

        This is the invariant that the stock Cheroot _flush_unlocked misses.
        If this ever changes in CPython, the fix is redundant but still safe.
        """
        self.assertFalse(
            issubclass(ssl.SSLWantWriteError, io.BlockingIOError),
            "ssl.SSLWantWriteError is now a BlockingIOError subclass — "
            "_SSLStreamWriter is redundant but still correct.",
        )

    def test_sslwantreaderror_not_caught_by_blockingio(self):
        self.assertFalse(
            issubclass(ssl.SSLWantReadError, io.BlockingIOError),
            "ssl.SSLWantReadError is now a BlockingIOError subclass — "
            "_SSLStreamWriter is redundant but still correct.",
        )

    def test_sslwantwriteerror_is_sslerror(self):
        self.assertTrue(issubclass(ssl.SSLWantWriteError, ssl.SSLError))

    def test_sslwantreaderror_is_sslerror(self):
        self.assertTrue(issubclass(ssl.SSLWantReadError, ssl.SSLError))


# ---------------------------------------------------------------------------
# _SSLStreamWriter._flush_unlocked retry behaviour
# ---------------------------------------------------------------------------

class TestSSLStreamWriterFlush(unittest.TestCase):
    """Verify _SSLStreamWriter._flush_unlocked retry behaviour."""

    def test_write_is_limited_to_one_block(self):
        """The socket timeout applies per write(): never hand it the whole buffer."""
        raw = MagicMock()
        raw.write.side_effect = lambda b: len(b)
        writer = _make_writer(raw)
        total = SOCK_WRITE_BLOCKSIZE * 3 + 10
        writer._write_buf.extend(b'x' * total)

        writer._flush_unlocked()

        sizes = [len(c[0][0]) for c in raw.write.call_args_list]
        self.assertEqual(sizes, [SOCK_WRITE_BLOCKSIZE] * 3 + [10])
        self.assertEqual(len(writer._write_buf), 0)

    def test_none_write_keeps_buffer_and_retries(self):
        """raw.write() returning None must not clear the buffer (cheroot #822)."""
        raw = MagicMock()
        payload = b'hello world'
        raw.write.side_effect = [None, len(payload)]
        writer = _make_writer(raw)
        writer._write_buf.extend(payload)

        with patch.object(writer, '_ssl_wait') as mock_wait:
            writer._flush_unlocked()

        mock_wait.assert_called_once_with(write=True)
        self.assertEqual(raw.write.call_count, 2)
        self.assertEqual(len(writer._write_buf), 0)

    def test_want_write_calls_ssl_wait_then_retries(self):
        """SSLWantWriteError must call _ssl_wait(write=True) then retry."""
        raw = MagicMock()
        payload = b'hello world'
        raw.write.side_effect = [
            ssl.SSLWantWriteError(ssl.SSL_ERROR_WANT_WRITE, 'want write'),
            len(payload),
        ]
        writer = _make_writer(raw)
        writer._write_buf.extend(payload)

        with patch.object(writer, '_ssl_wait') as mock_wait:
            writer._flush_unlocked()

        mock_wait.assert_called_once_with(write=True)
        self.assertEqual(raw.write.call_count, 2)
        self.assertEqual(len(writer._write_buf), 0)

    def test_want_write_multiple_retries(self):
        """Multiple consecutive SSLWantWriteErrors each call _ssl_wait."""
        raw = MagicMock()
        payload = b'hello world'
        raw.write.side_effect = [
            ssl.SSLWantWriteError(ssl.SSL_ERROR_WANT_WRITE, 'want write'),
            ssl.SSLWantWriteError(ssl.SSL_ERROR_WANT_WRITE, 'want write again'),
            len(payload),
        ]
        writer = _make_writer(raw)
        writer._write_buf.extend(payload)

        with patch.object(writer, '_ssl_wait') as mock_wait:
            writer._flush_unlocked()

        self.assertEqual(mock_wait.call_count, 2)
        self.assertEqual(mock_wait.call_args_list, [call(write=True), call(write=True)])
        self.assertEqual(raw.write.call_count, 3)
        self.assertEqual(len(writer._write_buf), 0)

    def test_want_read_calls_ssl_wait_then_retries(self):
        """SSLWantReadError (TLS renegotiation) must call _ssl_wait(write=False)."""
        raw = MagicMock()
        payload = b'hello world'
        raw.write.side_effect = [
            ssl.SSLWantReadError(ssl.SSL_ERROR_WANT_READ, 'want read'),
            len(payload),
        ]
        writer = _make_writer(raw)
        writer._write_buf.extend(payload)

        with patch.object(writer, '_ssl_wait') as mock_wait:
            writer._flush_unlocked()

        mock_wait.assert_called_once_with(write=False)
        self.assertEqual(raw.write.call_count, 2)
        self.assertEqual(len(writer._write_buf), 0)

    def test_partial_write_advances_buffer(self):
        """BlockingIOError with characters_written must advance the buffer."""
        raw = MagicMock()
        payload = b'hello world'
        partial = 5  # "hello" written before EAGAIN
        err = BlockingIOError(None, "blocking", partial)
        raw.write.side_effect = [err, len(payload) - partial]

        writer = _make_writer(raw)
        writer._write_buf.extend(payload)

        writer._flush_unlocked()

        self.assertEqual(raw.write.call_count, 2)
        self.assertEqual(len(writer._write_buf), 0)
        # Second call received only the remaining bytes.
        second_call_arg = raw.write.call_args_list[1][0][0]
        self.assertEqual(second_call_arg, bytes(payload[partial:]))

    def test_fatal_oserror_propagates(self):
        """A genuine OSError (e.g. ECONNRESET) must still raise."""
        raw = MagicMock()
        raw.write.side_effect = OSError(104, "Connection reset by peer")

        writer = _make_writer(raw)
        writer._write_buf.extend(b'data')

        with self.assertRaises(OSError):
            writer._flush_unlocked()

    def test_fatal_sslerror_propagates(self):
        """An ssl.SSLError that is not a Want* variant must still raise."""
        raw = MagicMock()
        raw.write.side_effect = ssl.SSLError(ssl.SSL_ERROR_SSL, "bad record mac")

        writer = _make_writer(raw)
        writer._write_buf.extend(b'data')

        with self.assertRaises(ssl.SSLError):
            writer._flush_unlocked()

    def test_empty_buffer_does_not_write(self):
        """_flush_unlocked must not call raw.write when there is nothing to send."""
        raw = MagicMock()
        writer = _make_writer(raw)

        writer._flush_unlocked()

        raw.write.assert_not_called()

    def test_checkClosed_is_called(self):
        """_flush_unlocked must call _checkClosed at entry."""
        raw = MagicMock()
        writer = _make_writer(raw)

        writer._flush_unlocked()

        writer._checkClosed.assert_called_once_with('flush of closed file')


# ---------------------------------------------------------------------------
# _SSLStreamWriter._ssl_wait selector behaviour
# ---------------------------------------------------------------------------

class TestSSLStreamWriterWait(unittest.TestCase):
    """Verify _SSLStreamWriter._ssl_wait selector behaviour."""

    def _make_writer(self):
        raw = MagicMock()
        raw.fileno = MagicMock(return_value=5)  # dummy fd
        return _make_writer(raw)

    @patch('cherrypy_mgr.selectors.DefaultSelector')
    def test_wait_write_registers_write_event(self, mock_selector_cls):
        """_ssl_wait(write=True) must register EVENT_WRITE on the fd."""
        mock_selector = mock_selector_cls.return_value.__enter__.return_value
        mock_selector.select.return_value = [('key', selectors.EVENT_WRITE)]
        writer = self._make_writer()
        writer._ssl_wait(write=True)
        mock_selector.register.assert_called_once_with(5, selectors.EVENT_WRITE)
        mock_selector.select.assert_called_once_with(
            timeout=_SSLStreamWriter._SSL_SELECT_TIMEOUT
        )

    @patch('cherrypy_mgr.selectors.DefaultSelector')
    def test_wait_read_registers_read_event(self, mock_selector_cls):
        """_ssl_wait(write=False) must register EVENT_READ on the fd."""
        mock_selector = mock_selector_cls.return_value.__enter__.return_value
        mock_selector.select.return_value = [('key', selectors.EVENT_READ)]
        writer = self._make_writer()
        writer._ssl_wait(write=False)
        mock_selector.register.assert_called_once_with(5, selectors.EVENT_READ)
        mock_selector.select.assert_called_once_with(
            timeout=_SSLStreamWriter._SSL_SELECT_TIMEOUT
        )

    @patch('cherrypy_mgr.selectors.DefaultSelector')
    def test_wait_write_timeout_raises_sslerror(self, mock_selector_cls):
        """_ssl_wait(write=True) must raise ssl.SSLError when selector times out."""
        mock_selector = mock_selector_cls.return_value.__enter__.return_value
        mock_selector.select.return_value = []
        writer = self._make_writer()
        with self.assertRaises(ssl.SSLError) as ctx:
            writer._ssl_wait(write=True)
        self.assertEqual(ctx.exception.args[0], ssl.SSL_ERROR_WANT_WRITE)

    @patch('cherrypy_mgr.selectors.DefaultSelector')
    def test_wait_read_timeout_raises_sslerror(self, mock_selector_cls):
        """_ssl_wait(write=False) must raise ssl.SSLError when selector times out."""
        mock_selector = mock_selector_cls.return_value.__enter__.return_value
        mock_selector.select.return_value = []
        writer = self._make_writer()
        with self.assertRaises(ssl.SSLError) as ctx:
            writer._ssl_wait(write=False)
        self.assertEqual(ctx.exception.args[0], ssl.SSL_ERROR_WANT_READ)

    @patch('cherrypy_mgr.selectors.DefaultSelector')
    def test_wait_returns_normally_when_socket_ready(self, mock_selector_cls):
        """_ssl_wait must return without raising when selector reports ready."""
        mock_selector = mock_selector_cls.return_value.__enter__.return_value
        mock_selector.select.return_value = [('key', selectors.EVENT_WRITE)]
        writer = self._make_writer()
        writer._ssl_wait(write=True)  # must not raise

    def test_ssl_select_timeout_matches_cheroot_default(self):
        """_SSL_SELECT_TIMEOUT must equal Cheroot's HTTPServer.timeout (10s)."""
        self.assertEqual(_SSLStreamWriter._SSL_SELECT_TIMEOUT, 10.0)


# ---------------------------------------------------------------------------
# _SSLBuiltinAdapter.makefile returns the right writer class
# ---------------------------------------------------------------------------

class TestSSLBuiltinAdapterMakefile(unittest.TestCase):
    """Verify _SSLBuiltinAdapter.makefile returns the right class."""

    def _make_adapter(self):
        """Return an _SSLBuiltinAdapter instance without touching the filesystem."""
        with patch('cheroot.ssl.builtin.BuiltinSSLAdapter.__init__', return_value=None):
            return _SSLBuiltinAdapter.__new__(_SSLBuiltinAdapter)

    def test_write_mode_returns_ssl_stream_writer(self):
        from unittest.mock import create_autospec
        adapter = self._make_adapter()
        sock = create_autospec(ssl.SSLSocket, instance=True)
        result = adapter.makefile(sock, mode='w', bufsize=8192)
        self.assertIsInstance(result, _SSLStreamWriter)

    def test_read_mode_does_not_return_ssl_stream_writer(self):
        from cheroot.makefile import StreamReader
        from unittest.mock import create_autospec
        adapter = self._make_adapter()
        sock = create_autospec(ssl.SSLSocket, instance=True)
        result = adapter.makefile(sock, mode='r', bufsize=8192)
        self.assertIsInstance(result, StreamReader)
        self.assertNotIsInstance(result, _SSLStreamWriter)


