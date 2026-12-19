"""Certificates must pass the strict X.509 checks Python 3.13+ enables by default."""
import datetime
import socket
import ssl
import threading
from datetime import timedelta, timezone

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from cephadm.ssl_certs import SSLCerts


def _handshake(ca_pem: str, leaf_pem: str, key_pem: str, server_hostname: str) -> None:
    """Present leaf_pem and verify it the way the cephadm agent does."""
    import os
    import tempfile

    server = socket.socket()
    server.bind(('127.0.0.1', 0))
    port = server.getsockname()[1]
    server.listen(1)
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with tempfile.NamedTemporaryFile(delete=False) as cert_file, \
            tempfile.NamedTemporaryFile(delete=False) as key_file:
        cert_file.write(leaf_pem.encode('utf-8'))
        cert_file.flush()
        key_file.write(key_pem.encode('utf-8'))
        key_file.flush()
        server_ctx.load_cert_chain(cert_file.name, key_file.name)
        cert_name, key_name = cert_file.name, key_file.name

    def serve() -> None:
        try:
            conn, _ = server.accept()
            try:
                tls = server_ctx.wrap_socket(conn, server_side=True)
                tls.recv(8)
                tls.close()
            except Exception:
                pass
        finally:
            server.close()

    thread = threading.Thread(target=serve)
    thread.start()
    client_ctx = ssl.create_default_context(cadata=ca_pem)
    client_ctx.verify_flags |= getattr(ssl, 'VERIFY_X509_STRICT', 0)
    raw = socket.create_connection(('127.0.0.1', port), timeout=5)
    try:
        tls = client_ctx.wrap_socket(raw, server_hostname=server_hostname)
        tls.send(b'hi')
        tls.close()
    finally:
        thread.join(timeout=5)
        os.unlink(cert_name)
        os.unlink(key_name)


def _legacy_root() -> tuple:
    """A CA shaped like certificates issued before the strict profile."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'cephadm-root-legacy')])
    now = datetime.datetime.now(timezone.utc) - timedelta(minutes=5)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .not_valid_before(now)
        .not_valid_after(now + timedelta(days=3650))
        .serial_number(x509.random_serial_number())
        .public_key(key.public_key())
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(x509.SubjectAlternativeName([x509.DNSName('fsid-legacy')]), critical=False)
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM).decode('utf-8')
    key_pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.TraditionalOpenSSL,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode('utf-8')
    return cert_pem, key_pem


def test_new_certificates_pass_strict_verification():
    issuer = SSLCerts('fsid')
    issuer.generate_root_cert(addr='192.0.2.10')
    assert issuer.root_cert_meets_strict_profile()
    leaf, key = issuer.generate_cert('ceph-node-0', '192.0.2.10')
    assert SSLCerts.certificate_has_authority_key_identifier(leaf)
    _handshake(issuer.get_root_cert(), leaf, key, '192.0.2.10')


def test_legacy_root_is_reissued_and_then_verifies():
    cert_pem, key_pem = _legacy_root()
    issuer = SSLCerts('fsid')
    issuer.load_root_credentials(cert_pem, key_pem)
    assert not issuer.root_cert_meets_strict_profile()
    assert issuer.ensure_strict_root_cert()
    assert not issuer.ensure_strict_root_cert()
    assert issuer.root_cert_meets_strict_profile()
    leaf, key = issuer.generate_cert('ceph-node-0', '192.0.2.10')
    renewed, renewed_key = issuer.renew_cert(leaf)
    assert SSLCerts.certificate_has_authority_key_identifier(renewed)
    _handshake(issuer.get_root_cert(), renewed, renewed_key, '192.0.2.10')


def test_empty_certificate_has_no_authority_key_identifier():
    assert not SSLCerts.certificate_has_authority_key_identifier('')
    assert not SSLCerts.certificate_has_authority_key_identifier('not a certificate')
