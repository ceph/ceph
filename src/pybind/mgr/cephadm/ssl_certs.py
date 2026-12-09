from typing import Any, Tuple, IO, List, Union, Optional
import ipaddress

from datetime import datetime, timedelta, timezone
from cryptography import x509
from cryptography.x509.oid import NameOID
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.backends import default_backend
from ceph.deployment.tls_utils import SSLConfigException


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _not_valid_after(cert: x509.Certificate) -> datetime:
    """Expiration as an aware datetime.

    ``not_valid_after_utc`` is the cryptography property that stays aware.
    Older releases only expose a naive ``not_valid_after``, which this
    codebase has always treated as UTC.
    """
    expires = getattr(cert, 'not_valid_after_utc', None)
    if expires is not None:
        return expires
    naive = cert.not_valid_after
    if naive.tzinfo is None:
        return naive.replace(tzinfo=timezone.utc)
    return naive


def _ca_key_usage() -> x509.KeyUsage:
    """keyUsage required on a CA by OpenSSL VERIFY_X509_STRICT."""
    return x509.KeyUsage(
        digital_signature=True,
        content_commitment=False,
        key_encipherment=False,
        data_encipherment=False,
        key_agreement=False,
        key_cert_sign=True,
        crl_sign=True,
        encipher_only=False,
        decipher_only=False,
    )


class SSLCerts:
    def __init__(self, fsid: str, _certificate_duration_days: int = (365 * 10 + 3)) -> None:

        self.root_certificate_duration_days = (365 * 10 + 3)
        self.certificate_duration_days = _certificate_duration_days
        self.root_cert: Any
        self.root_key: Any
        self.key_file: IO[bytes]
        self.cert_file: IO[bytes]
        self.cluster_fsid: str = fsid

    def generate_root_cert(
        self,
        addr: Optional[str] = None,
        custom_san_list: Optional[List[str]] = None
    ) -> Tuple[str, str]:
        self.root_key = rsa.generate_private_key(
            public_exponent=65537, key_size=4096, backend=default_backend())
        root_public_key = self.root_key.public_key()
        root_builder = x509.CertificateBuilder()
        root_ca_name = x509.Name([
            x509.NameAttribute(NameOID.COMMON_NAME, f'cephadm-root-{self.cluster_fsid}'),
        ])
        root_builder = root_builder.subject_name(root_ca_name)
        root_builder = root_builder.issuer_name(root_ca_name)
        # Backdate slightly so a host clock a few seconds behind the mgr
        # does not treat a just-issued certificate as not yet valid.
        now = _utcnow() - timedelta(minutes=1)
        root_builder = root_builder.not_valid_before(now)
        root_builder = root_builder.not_valid_after(now + timedelta(days=self.root_certificate_duration_days))
        root_builder = root_builder.serial_number(x509.random_serial_number())
        root_builder = root_builder.public_key(root_public_key)

        san_list: List[x509.GeneralName] = []
        san_list.append(x509.DNSName(f'fsid-{self.cluster_fsid}'))
        if addr:
            san_list.extend([x509.IPAddress(ipaddress.ip_address(addr))])
        if custom_san_list:
            san_list.extend([x509.DNSName(n) for n in custom_san_list])
        root_builder = root_builder.add_extension(
            x509.SubjectAlternativeName(
                san_list
            ),
            critical=False
        )

        root_builder = root_builder.add_extension(
            x509.BasicConstraints(ca=True, path_length=None), critical=True,
        )
        # Python 3.13+ ssl.create_default_context() sets VERIFY_X509_STRICT.
        # A CA without keyUsage keyCertSign, or a leaf without an Authority
        # Key Identifier, is rejected. SubjectKeyIdentifier is what the
        # leaf AKI is matched against.
        root_builder = root_builder.add_extension(
            x509.SubjectKeyIdentifier.from_public_key(root_public_key),
            critical=False,
        )
        root_builder = root_builder.add_extension(_ca_key_usage(), critical=True)

        self.root_cert = root_builder.sign(
            private_key=self.root_key, algorithm=hashes.SHA256(), backend=default_backend()
        )

        cert_str = self.root_cert.public_bytes(encoding=serialization.Encoding.PEM).decode('utf-8')
        key_str = self.root_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption()
        ).decode('utf-8')

        return (cert_str, key_str)

    def generate_cert(
        self,
        _hosts: Union[str, List[str]],
        _addrs: Union[str, List[str]],
        custom_san_list: Optional[List[str]] = None,
        duration_in_days: Optional[int] = None,
    ) -> Tuple[str, str]:

        cert_duration_in_days = duration_in_days or self.certificate_duration_days
        addrs = [_addrs] if isinstance(_addrs, str) else _addrs
        hosts = [_hosts] if isinstance(_hosts, str) else _hosts

        valid_ips = True
        try:
            ips = [x509.IPAddress(ipaddress.ip_address(addr)) for addr in addrs]
        except Exception:
            valid_ips = False

        private_key = rsa.generate_private_key(
            public_exponent=65537, key_size=4096, backend=default_backend())
        public_key = private_key.public_key()

        builder = x509.CertificateBuilder()
        builder = builder.subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, addrs[0]), ]))
        builder = builder.issuer_name(self.get_root_issuer_name())
        now = _utcnow() - timedelta(minutes=1)
        builder = builder.not_valid_before(now)
        builder = builder.not_valid_after(now + timedelta(days=cert_duration_in_days))
        builder = builder.serial_number(x509.random_serial_number())
        builder = builder.public_key(public_key)

        san_list: List[x509.GeneralName] = [x509.DNSName(host.lower()) for host in hosts]
        if valid_ips:
            san_list.extend(ips)
        if custom_san_list:
            san_list.extend([x509.DNSName(n.lower()) for n in custom_san_list])

        builder = builder.add_extension(
            x509.SubjectAlternativeName(
                san_list
            ),
            critical=False
        )
        builder = builder.add_extension(x509.BasicConstraints(
            ca=False, path_length=None), critical=True,)
        builder = builder.add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(self.root_key.public_key()),
            critical=False,
        )

        cert = builder.sign(private_key=self.root_key,
                            algorithm=hashes.SHA256(), backend=default_backend())
        cert_str = cert.public_bytes(encoding=serialization.Encoding.PEM).decode('utf-8')
        key_str = private_key.private_bytes(encoding=serialization.Encoding.PEM,
                                            format=serialization.PrivateFormat.TraditionalOpenSSL,
                                            encryption_algorithm=serialization.NoEncryption()
                                            ).decode('utf-8')

        return (cert_str, key_str)

    def renew_cert(
        self,
        old_cert: str,
        new_duration_days: Optional[int] = None
    ) -> Tuple[str, str]:
        """
        Renews a certificate, generating a new private key and extending its duration.

        :param old_cert: The existing certificate (PEM format) to be renewed.
        :param new_duration_days: The new validity duration for the certificate in days.
                                  If not provided, it defaults to `self.certificate_duration_days`.
        :return: A tuple containing the renewed certificate and the new private key (PEM format).
        """
        try:
            # Load the old certificate
            old_certificate = x509.load_pem_x509_certificate(old_cert.encode('utf-8'), backend=default_backend())

            # Generate a new private key
            new_private_key = rsa.generate_private_key(
                public_exponent=65537, key_size=4096, backend=default_backend()
            )

            # Extract existing SANs
            san_extension = old_certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName)
            san_list = san_extension.value

            # Build a new certificate with the same attributes
            builder = x509.CertificateBuilder()
            now = _utcnow() - timedelta(minutes=1)
            builder = builder.subject_name(old_certificate.subject)
            builder = builder.issuer_name(old_certificate.issuer)
            builder = builder.not_valid_before(now)
            builder = builder.not_valid_after(
                now + timedelta(days=new_duration_days or self.certificate_duration_days)
            )
            builder = builder.serial_number(x509.random_serial_number())
            builder = builder.public_key(new_private_key.public_key())

            # Reuse SANs
            builder = builder.add_extension(san_list, critical=False)

            # Retain the original basic constraints
            basic_constraints = old_certificate.extensions.get_extension_for_class(x509.BasicConstraints)
            builder = builder.add_extension(basic_constraints.value, critical=basic_constraints.critical)
            builder = builder.add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(self.root_key.public_key()),
                critical=False,
            )

            # Sign the new certificate
            renewed_cert = builder.sign(private_key=self.root_key, algorithm=hashes.SHA256(), backend=default_backend())

            # Convert certificate and key to PEM format
            cert_str = renewed_cert.public_bytes(encoding=serialization.Encoding.PEM).decode('utf-8')
            key_str = new_private_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption()
            ).decode('utf-8')

            return cert_str, key_str

        except Exception as e:
            raise SSLConfigException(f"Failed to renew certificate: {e}")

    def get_root_cert(self) -> str:
        try:
            return self.root_cert.public_bytes(encoding=serialization.Encoding.PEM).decode('utf-8')
        except AttributeError:
            return ''

    def get_root_issuer_name(self) -> x509.Name:
        if not self.root_cert:
            raise SSLConfigException("Root certificate not initialized.")
        return self.root_cert.subject

    def get_root_key(self) -> str:
        try:
            return self.root_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            ).decode('utf-8')
        except AttributeError:
            return ''

    def load_root_credentials(self, cert: str, priv_key: str) -> None:
        given_cert = x509.load_pem_x509_certificate(cert.encode('utf-8'), backend=default_backend())
        if _utcnow() >= _not_valid_after(given_cert):
            raise SSLConfigException('Given cert is expired')
        self.root_cert = given_cert
        self.root_key = serialization.load_pem_private_key(
            data=priv_key.encode('utf-8'), backend=default_backend(), password=None)

    @staticmethod
    def certificate_has_authority_key_identifier(cert_pem: str) -> bool:
        """True when cert_pem carries an Authority Key Identifier extension."""
        if not cert_pem or not cert_pem.strip():
            return False
        try:
            cert = x509.load_pem_x509_certificate(cert_pem.encode('utf-8'), backend=default_backend())
            cert.extensions.get_extension_for_class(x509.AuthorityKeyIdentifier)
        except (ValueError, x509.ExtensionNotFound):
            return False
        return True

    def root_cert_meets_strict_profile(self) -> bool:
        """True when the loaded CA has the extensions VERIFY_X509_STRICT requires."""
        try:
            key_usage = self.root_cert.extensions.get_extension_for_class(x509.KeyUsage)
            self.root_cert.extensions.get_extension_for_class(x509.SubjectKeyIdentifier)
        except (AttributeError, x509.ExtensionNotFound):
            return False
        return bool(key_usage.value.key_cert_sign)

    def ensure_strict_root_cert(self) -> bool:
        """Re-sign the loaded root CA so Python 3.13+ strict verification accepts it.

        The private key is kept. Certificates already signed by that key still
        chain to the new CA certificate; they also need their own Authority
        Key Identifier before a strict client will accept them. Returns True
        when a new certificate was produced.
        """
        if self.root_cert_meets_strict_profile():
            return False

        public_key = self.root_key.public_key()
        now = _utcnow() - timedelta(minutes=1)
        old_after = _not_valid_after(self.root_cert)
        not_after = (
            old_after if old_after > now + timedelta(days=1)
            else now + timedelta(days=self.root_certificate_duration_days)
        )

        builder = x509.CertificateBuilder()
        builder = builder.subject_name(self.root_cert.subject)
        builder = builder.issuer_name(self.root_cert.subject)
        builder = builder.not_valid_before(now)
        builder = builder.not_valid_after(not_after)
        builder = builder.serial_number(x509.random_serial_number())
        builder = builder.public_key(public_key)
        try:
            san = self.root_cert.extensions.get_extension_for_class(x509.SubjectAlternativeName)
            builder = builder.add_extension(san.value, critical=san.critical)
        except x509.ExtensionNotFound:
            pass
        builder = builder.add_extension(
            x509.BasicConstraints(ca=True, path_length=None), critical=True,
        )
        builder = builder.add_extension(
            x509.SubjectKeyIdentifier.from_public_key(public_key), critical=False,
        )
        builder = builder.add_extension(_ca_key_usage(), critical=True)
        self.root_cert = builder.sign(
            private_key=self.root_key, algorithm=hashes.SHA256(), backend=default_backend()
        )
        return True
