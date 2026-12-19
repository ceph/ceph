import ssl
import tempfile

import pytest

from cephadm.ssl_certs import SSLCerts

FSID = '00000000-0000-0000-0000-000000000000'


def _handshake(root_ca: str, cert: str, key: str) -> None:
    """Run a TLS handshake in memory, verifying the server like the agent does.

    The client context is the agent's (ssl.create_default_context() with the
    cephadm root CA), plus VERIFY_X509_STRICT, which Python sets by default
    since 3.13. Raises ssl.SSLCertVerificationError if the chain is rejected.
    """
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with tempfile.NamedTemporaryFile('w') as cert_file, \
            tempfile.NamedTemporaryFile('w') as key_file:
        cert_file.write(cert)
        cert_file.flush()
        key_file.write(key)
        key_file.flush()
        server_ctx.load_cert_chain(cert_file.name, key_file.name)

    client_ctx = ssl.create_default_context(cadata=root_ca)
    client_ctx.check_hostname = False
    client_ctx.verify_flags |= ssl.VERIFY_X509_STRICT

    c_in, c_out, s_in, s_out = (ssl.MemoryBIO() for _ in range(4))
    client = client_ctx.wrap_bio(c_in, c_out)
    server = server_ctx.wrap_bio(s_in, s_out, server_side=True)
    done = {client: False, server: False}
    for _ in range(10):
        for end, out_bio, peer_in in ((client, c_out, s_in), (server, s_out, c_in)):
            if not done[end]:
                try:
                    end.do_handshake()
                    done[end] = True
                except ssl.SSLWantReadError:
                    pass
            peer_in.write(out_bio.read())
        if all(done.values()):
            return
    raise AssertionError('TLS handshake did not complete')


@pytest.fixture
def ssl_certs() -> SSLCerts:
    certs = SSLCerts(FSID)
    certs.generate_root_cert(addr='10.0.0.1')
    return certs


def test_generated_cert_passes_strict_verification(ssl_certs: SSLCerts) -> None:
    cert, key = ssl_certs.generate_cert('host1', '10.0.0.2')
    _handshake(ssl_certs.get_root_cert(), cert, key)


def test_renewed_cert_passes_strict_verification(ssl_certs: SSLCerts) -> None:
    cert, _ = ssl_certs.generate_cert('host1', '10.0.0.2')
    renewed_cert, renewed_key = ssl_certs.renew_cert(cert)
    _handshake(ssl_certs.get_root_cert(), renewed_cert, renewed_key)


def test_cert_from_reloaded_root_passes_strict_verification(ssl_certs: SSLCerts) -> None:
    # The cert manager reloads the stored root CA on every mgr start.
    root_ca = ssl_certs.get_root_cert()
    reloaded = SSLCerts(FSID)
    reloaded.load_root_credentials(root_ca, ssl_certs.get_root_key())
    cert, key = reloaded.generate_cert('host2', '10.0.0.3')
    _handshake(root_ca, cert, key)
