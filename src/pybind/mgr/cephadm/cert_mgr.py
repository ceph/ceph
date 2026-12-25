from typing import TYPE_CHECKING, Tuple, Union, List, Dict, Optional, cast, Any, Callable
import logging
from threading import Lock
from fnmatch import fnmatch
from enum import Enum

from cephadm.ssl_certs import SSLCerts
from cephadm.keyed_lock import KeyedLock
from mgr_util import verify_tls, certificate_days_to_expire, ServerConfigException
from ceph.deployment.tls_utils import (
    extract_ips_and_fqdns_from_cert,
    get_certificate_info,
    get_private_key_info,
    parse_tls_pem_bundle,
    contains_private_key,
    contains_multiple_pem_blocks,
    SSLConfigException
)
from cephadm.tlsobject_types import Cert, PrivKey, TLSObjectScope, TLSObjectException, TLSObjectProtocol, TLSCredentials
from cephadm.tlsobject_store import TLSObjectStore

if TYPE_CHECKING:
    from cephadm.module import CephadmOrchestrator

logger = logging.getLogger(__name__)


class CertFilterOption(str, Enum):
    NAME = 'name'
    STATUS = 'status'
    SIGNED_BY = 'signed-by'
    SCOPE = 'scope'
    SERVICE = 'service'

    def __str__(self) -> str:
        return self.value


class CertStatus(str, Enum):
    VALID = 'valid'
    INVALID = 'invalid'
    EXPIRED = 'expired'
    EXPIRING = 'expiring'

    def __str__(self) -> str:
        return self.value


class CertInfo:
    """
      - is_valid: True if the certificate is valid.
      - is_close_to_expiration: True if the certificate is close to expiration.
      - days_to_expiration: Number of days until expiration.
      - error_info: Details of any exception encountered during validation.
    """
    def __init__(self, cert_name: str,
                 target: Optional[str],
                 user_made: bool = False,
                 is_valid: bool = False,
                 is_close_to_expiration: bool = False,
                 days_to_expiration: int = 0,
                 error_info: str = ''):
        self.user_made = user_made
        self.cert_name = cert_name
        self.target = target or ''
        self.is_valid = is_valid
        self.is_close_to_expiration = is_close_to_expiration
        self.days_to_expiration = days_to_expiration
        self.error_info = error_info

    @property
    def signed_by(self) -> str:
        return "user" if self.user_made else "cephadm"

    @property
    def status(self) -> CertStatus:
        """Return certificate status as a CertStatus enum."""
        if not self.is_valid:
            return CertStatus.EXPIRED if 'expired' in self.error_info.lower() else CertStatus.INVALID
        if self.is_close_to_expiration:
            return CertStatus.EXPIRING
        return CertStatus.VALID

    def __str__(self) -> str:
        return f'{self.cert_name} ({self.target})' if self.target else f'{self.cert_name}'

    def is_operationally_valid(self) -> bool:
        return self.is_valid and not self.is_close_to_expiration

    def get_status_description(self) -> str:
        cert_source = 'user-made' if self.user_made else 'cephadm-signed'
        cert_target = f' ({self.target})' if self.target else ''
        cert_details = f"'{self.cert_name}{cert_target}' ({cert_source})"
        if not self.is_valid:
            if 'expired' in self.error_info.lower():
                return f'Certificate {cert_details} has expired'
            else:
                return f'Certificate {cert_details} is not valid (error: {self.error_info})'
        elif self.is_close_to_expiration:
            return f'Certificate {cert_details} is about to expire (remaining days: {self.days_to_expiration})'

        return 'Certificate is valid'


class CertMgr:
    """
    Cephadm Certificate Manager plays a crucial role in maintaining a secure and automated certificate
    lifecycle within Cephadm deployments. CertMgr manages SSL/TLS certificates for all services
    handled by cephadm, acting as the root Certificate Authority (CA) for all certificates.
    This class provides mechanisms for storing, validating, renewing, and monitoring certificate status.

    It tracks known certificates and private keys, associates them with services, and ensures
    their validity. If certificates are close to expiration or invalid, depending on the configuration
    (governed by the mgr/cephadm/certificate_automated_rotation_enabled parameter), CertMgr generates
    warnings or attempts renewal for cephadm-signed certificates.

    Additionally, CertMgr provides methods for certificate management, including retrieving, saving,
    and removing certificates and keys, as well as reporting certificate health status in case of issues.

    This class holds the following important mappings:
      - known_certs
      - known_keys
      - consumers_by_scope   (maps *consumers* to the certificate/key names bound at each scope)

    The first two mappings hold all the known certificate/key *names* (logical store identifiers such
    as "rgw_ssl_cert", "rgw_ssl_key"). These names are not X.509 subjects but certs in PEM (or similar)
    format in the internal TLS object store.

    Each certificate/key name has a pre-defined scope: Global, Host, or Service.

       - Global: The same certificate is used cluster-wide for the consumer (e.g., mgmt-gateway).
       - Host: Certificates specific to individual hosts where the consumer runs (e.g., grafana, oauth2-proxy).
       - Service: Certificates tied to a specific service type (e.g., RGW) and shared by all its daemons.

    In addition to the scope, every scoped certificate/key object may have an associated *target*.
    A target is the concrete identifier within a given scope:

       - For HOST-scoped objects: the target is the host FQDN or inventory-ip name where the certificate is bound.
       - For SERVICE-scoped objects: the target is the service instance name (e.g. "rgw.myzone").
       - For GLOBAL objects, the target is always None because the object applies cluster-wide.

    Scopes define *where* in the system an object conceptually lives, while targets specify the
    *which one* within that scope. The TLSObjectStore uses both pieces of information when saving,
    retrieving, or removing certificates/keys, ensuring that a single logical object name can have
    multiple per-target instances when required.

    Examples:

      - cephadm_root_ca_cert --> scope=GLOBAL, target=None
      - rgw_ssl_cert for rgw.myzone --> scope=SERVICE, target="rgw.myzone"
      - cephadm-signed_grafana_cert on host node12 --> scope=HOST, target="node12"

    The consumers_by_scope mapping associates each scoped consumer (service type or subsystem/integration such as
    "rgw", "nfs", "nvmeof", "grafana", "oauth2-proxy") with the certificate/key *names* it uses.
    This information is needed to trigger the corresponding service reconfiguration when updating some
    certificate and also when setting the cert/key pair from CLI.

    Notes and invariants:
      - The cephadm root CA certificate/key are GLOBAL and unique per cluster (include fsid).
      - Consumers are always service types or subsystems; hosts are never consumers. At HOST scope,
        the host is the target under the consumer. It doesn't own the certificate.
      - cephadm-signed names use a fixed prefix and are treated as HOST-scoped, e.g.:
            cephadm-signed_<service_name>__<label>_cert
            cephadm-signed_<service_name>__<label>_key
        (the label is optional; separator is defined by LABEL_SEPARATOR).
      - Each cert_name/key_name belongs to exactly one scope; SERVICE/HOST scoped names are stored
        per target (service name or host), while GLOBAL scoped names store a single object.
    """

    CEPHADM_ROOT_CA_CERT = 'cephadm_root_ca_cert'
    CEPHADM_ROOT_CA_KEY = 'cephadm_root_ca_key'

    CEPHADM_CERT_ERROR = 'CEPHADM_CERT_ERROR'
    CEPHADM_CERT_WARNING = 'CEPHADM_CERT_WARNING'

    CEPHADM_SIGNED = 'cephadm-signed'
    LABEL_SEPARATOR = "__lbl__"

    def __init__(self, mgr: "CephadmOrchestrator") -> None:
        self.mgr = mgr
        # CertMgr is used from several threads at once (parallel
        # prepare_create() during an upgrade, the serve loop, CLI handlers).
        # One lock per (service, host), so the daemons of one service end up
        # with the same credentials while other services are not blocked. The
        # stores protect their own writes, but a cert and its key are two
        # objects: every read, write, renewal and removal of a cert/key pair
        # takes this lock (see _self_signed_lock_key()) so that no caller ever
        # sees the new cert next to the old key.
        self._service_locks: KeyedLock[Tuple[Optional[str], Optional[str]]] = KeyedLock()
        # known_certs/known_keys/consumers_by_scope are updated with
        # check-then-append from concurrent register_cert_key_pair() callers.
        # known_certs/known_keys are also handed to the TLSObjectStores by
        # reference and become their scope lists, so register_object_name()
        # appends to the very same lists - hence one lock, owned here and
        # passed to both stores.
        self._registry_lock = Lock()
        self.certificates_health_report: List[CertInfo] = []
        self.known_certs: Dict[TLSObjectScope, List[str]] = {
            TLSObjectScope.SERVICE: [],
            TLSObjectScope.HOST: [],
            TLSObjectScope.GLOBAL: [self.CEPHADM_ROOT_CA_CERT],
        }
        self.known_keys: Dict[TLSObjectScope, List[str]] = {
            TLSObjectScope.SERVICE: [],
            TLSObjectScope.HOST: [],
            TLSObjectScope.GLOBAL: [self.CEPHADM_ROOT_CA_KEY],
        }
        self.consumers_by_scope: Dict[TLSObjectScope, Dict[str, Dict[str, List[str]]]] = {
            TLSObjectScope.SERVICE: {},
            TLSObjectScope.HOST: {},
            TLSObjectScope.GLOBAL: {},
        }

    def is_cephadm_signed_object(self, object_name: str) -> bool:
        return object_name.startswith(self.CEPHADM_SIGNED)

    def self_signed_cert(self, service_name: str, label: Optional[str] = None) -> str:
        if label:
            return f'{self.CEPHADM_SIGNED}_{service_name}{self.LABEL_SEPARATOR}{label}_cert'
        else:
            return f'{self.CEPHADM_SIGNED}_{service_name}_cert'

    def self_signed_key(self, service_name: str, label: Optional[str] = None) -> str:
        if label:
            return f'{self.CEPHADM_SIGNED}_{service_name}{self.LABEL_SEPARATOR}{label}_key'
        else:
            return f'{self.CEPHADM_SIGNED}_{service_name}_key'

    def service_name_from_cert(self, cert_name: str) -> str:
        prefix = f'{self.CEPHADM_SIGNED}_'
        suffix = '_cert'
        if cert_name.startswith(prefix) and cert_name.endswith(suffix):
            middle = cert_name[len(prefix):-len(suffix)]
            if self.LABEL_SEPARATOR in middle:
                service_name, _ = middle.split(self.LABEL_SEPARATOR, 1)
            else:
                service_name, _ = middle, None
            return service_name
        return 'unknown-service'

    def init_tlsobject_store(self) -> None:
        # the stores alias known_certs/known_keys, so they take our registry
        # lock rather than each inventing one (see _registry_lock)
        self.cert_store = TLSObjectStore(self.mgr, Cert, self.known_certs,
                                         self.is_cephadm_signed_object,
                                         registry_lock=self._registry_lock)
        self.cert_store.load()
        self.key_store = TLSObjectStore(self.mgr, PrivKey, self.known_keys,
                                        self.is_cephadm_signed_object,
                                        registry_lock=self._registry_lock)
        self.key_store.load()
        self._initialize_root_ca(self.mgr.get_mgr_ip())

    def load(self) -> None:
        self.init_tlsobject_store()

    def _initialize_root_ca(self, ip: str) -> None:
        self.ssl_certs: SSLCerts = SSLCerts(self.mgr._cluster_fsid, self.mgr.certificate_duration_days)
        old_cert = cast(Cert, self.cert_store.get_tlsobject(self.CEPHADM_ROOT_CA_CERT))
        old_key = cast(PrivKey, self.key_store.get_tlsobject(self.CEPHADM_ROOT_CA_KEY))
        if old_key and old_cert:
            try:
                self.ssl_certs.load_root_credentials(old_cert.cert, old_key.key)
            except SSLConfigException as e:
                raise SSLConfigException("Cannot load cephadm root CA certificates.") from e
        else:
            self.ssl_certs.generate_root_cert(addr=ip)
            self.cert_store.save_tlsobject(self.CEPHADM_ROOT_CA_CERT, self.ssl_certs.get_root_cert())
            self.key_store.save_tlsobject(self.CEPHADM_ROOT_CA_KEY, self.ssl_certs.get_root_key())

    def get_root_ca(self) -> str:
        return self.ssl_certs.get_root_cert()

    def register_self_signed_cert_key_pair(self, service_name: str, label: Optional[str] = None) -> None:
        """
        Registers a self-signed certificate/key for a given service under host scope.

        :param service_name: The name of the service.
        """
        self.cert_store.register_object_name(self.self_signed_cert(service_name, label), TLSObjectScope.HOST)
        self.key_store.register_object_name(self.self_signed_key(service_name, label), TLSObjectScope.HOST)

    def register_cert_key_pair(
        self,
        consumer: str,
        cert_name: str,
        key_name: str,
        scope: TLSObjectScope,
        ca_cert_name: Optional[str] = None
    ) -> None:
        """
        Registers a certificate/key for a given consumer under a specific scope.

        :param consumer: The consumer of the certificate (e.g., service-type, other gobal consumer).
        :param cert_name: The name of the certificate.
        :param key_name: The name of the key.
        :param scope: The TLSObjectScope (SERVICE, HOST, GLOBAL).
        """
        self.register_cert(consumer, cert_name, scope)
        self.register_key(consumer, key_name, scope)
        if ca_cert_name:
            self.register_cert(consumer, ca_cert_name, scope)

    def register_cert(self, consumer: str, cert_name: str, scope: TLSObjectScope) -> None:
        self._register_tls_object(consumer, cert_name, scope, "certs")

    def register_key(self, consumer: str, key_name: str, scope: TLSObjectScope) -> None:
        self._register_tls_object(consumer, key_name, scope, "keys")

    def _register_tls_object(self, consumer: str, obj_name: str, scope: TLSObjectScope, obj_type: str) -> None:
        """
        Registers a TLS-related object (certificate or key) for a given consumer under a specific scope.

        :param consumer: The consumer of the TLS object.
        :param obj_name: The name of the certificate or key.
        :param scope: The TLSObjectScope (SERVICE, HOST, GLOBAL).
        :param obj_type: either "certs" or "keys".
        """
        storage = self.known_certs if obj_type == "certs" else self.known_keys

        with self._registry_lock:
            if obj_name and obj_name not in storage[scope]:
                storage[scope].append(obj_name)

            if consumer not in self.consumers_by_scope[scope]:
                self.consumers_by_scope[scope][consumer] = {"certs": [], "keys": []}

            if obj_name not in self.consumers_by_scope[scope][consumer][obj_type]:
                self.consumers_by_scope[scope][consumer][obj_type].append(obj_name)

    def get_associated_service(self, cert_info: CertInfo) -> Optional[str]:
        """
        Retrieves the service associeted to the certificate
        """
        if self.is_cephadm_signed_object(cert_info.cert_name):
            return self.service_name_from_cert(cert_info.cert_name)
        for scoped_consumers in self.consumers_by_scope.values():
            for consumer, bundles in scoped_consumers.items():
                if cert_info.cert_name in bundles.get('certs', []):
                    cert_scope = self.get_cert_scope(cert_info.cert_name)
                    if cert_scope == TLSObjectScope.SERVICE:
                        return cert_info.target
                    else:
                        return consumer
        return None

    def generate_cert(
        self,
        host_fqdn: Union[str, List[str]],
        node_ip: Union[str, List[str]],
        custom_san_list: Optional[List[str]] = None,
        duration_in_days: Optional[int] = None,
    ) -> TLSCredentials:
        cert, key = self.ssl_certs.generate_cert(
            host_fqdn,
            node_ip,
            custom_san_list=custom_san_list,
            duration_in_days=duration_in_days
        )
        ca_cert = self.mgr.cert_mgr.get_root_ca()
        return TLSCredentials(cert=cert, key=key, ca_cert=ca_cert)

    def cert_exists(self, cert_name: str, service_name: Optional[str] = None, host: Optional[str] = None) -> bool:
        cert_obj = self.cert_store.get_tlsobject(cert_name, service_name, host)
        return cert_obj is not None

    def is_cert_editable(self, cert_name: str, service_name: Optional[str] = None, host: Optional[str] = None) -> bool:
        # By definition a certificate which doesn't not exist it's considered
        # editable so user can populate its content by using a custom value.
        if self.cert_store.tlsobject_exists(cert_name):
            cert_obj = cast(Cert, self.cert_store.get_tlsobject(cert_name, service_name, host))
            return cert_obj.editable if cert_obj else True
        else:
            return True

    def get_cert(self, cert_name: str, service_name: Optional[str] = None, host: Optional[str] = None) -> Optional[str]:
        cert_obj = cast(Cert, self.cert_store.get_tlsobject(cert_name, service_name, host))
        return cert_obj.cert if cert_obj else None

    def get_key(self, key_name: str, service_name: Optional[str] = None, host: Optional[str] = None) -> Optional[str]:
        key_obj = cast(PrivKey, self.key_store.get_tlsobject(key_name, service_name, host))
        return key_obj.key if key_obj else None

    def _self_signed_lock_key(self, service_name: Optional[str], host: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
        """The key guarding the cert/key pair of one service on one host.

        The label is deliberately not part of the key: a service's labelled
        pairs are few and are usually touched together (nvmeof server/client),
        so one key per (service, host) keeps the pairs of one daemon
        serialized among themselves without blocking other hosts.
        """
        return (service_name, host)

    def get_self_signed_tls_credentials(self, service_name: str, hostname: str, label: Optional[str] = None) -> TLSCredentials:
        # the pair is read under the lock, so a concurrent renewal, removal or
        # generation cannot be observed half-applied
        with self._service_locks.hold(self._self_signed_lock_key(service_name, hostname)):
            cert_obj = cast(Cert, self.cert_store.get_tlsobject(self.self_signed_cert(service_name, label), host=hostname))
            key_obj = cast(PrivKey, self.key_store.get_tlsobject(self.self_signed_key(service_name, label), host=hostname))
        cert = cert_obj.cert if cert_obj else ''
        key = key_obj.key if key_obj else ''
        ca_cert = self.mgr.cert_mgr.get_root_ca()
        return TLSCredentials(cert=cert, key=key, ca_cert=ca_cert)

    def save_cert(self, cert_name: str, cert: str, service_name: Optional[str] = None, host: Optional[str] = None,
                  user_made: bool = False, editable: bool = False) -> None:
        self.cert_store.save_tlsobject(cert_name, cert, service_name, host, user_made, editable)

    def save_key(self, key_name: str, key: str, service_name: Optional[str] = None, host: Optional[str] = None,
                 user_made: bool = False, editable: bool = False) -> None:
        self.key_store.save_tlsobject(key_name, key, service_name, host, user_made, editable)

    def save_cert_key_from_pem(
        self,
        cert_name: str,
        key_name: str,
        pem_data: str,
        service_name: Optional[str] = None,
        host: Optional[str] = None,
        user_made: bool = True,
        editable: bool = True,
    ) -> Tuple[str, str]:
        """Ingest user-provided PEM data and store certificate/key objects.

        This helper accepts either cert-only PEM data or a combined PEM bundle.

        * **Single cert-only PEM**:
          stored unchanged under *cert_name*. No key is saved and the returned
          private key is an empty string.

        * **Multi-block certificate chain without a key**:
          parsed and normalised via ``parse_tls_pem_bundle()``. The resulting
          certificate chain is stored under *cert_name*. No key is saved.

        * **Combined PEM bundle** containing a private key and one or more
          CERTIFICATE blocks:
          parsed and split on ingest. The certificate chain is stored under
          *cert_name* and the private key is stored under *key_name*. The private
          key is validated against the leaf certificate before either object is
          persisted.

        Note:
            Single-block cert-only input is not parsed or validated by this
            method; callers that require certificate validation must perform it
            separately.

        Args:
            cert_name: Logical certificate name in the TLS object store.
            key_name: Logical private-key name in the TLS object store.
            pem_data: Raw PEM string.
            service_name: Service target for SERVICE-scoped objects.
            host: Host target for HOST-scoped objects.
            user_made: Mark the stored objects as user-provided.
            editable: Allow subsequent CLI edits.

        Returns:
            ``(cert_chain, private_key)`` — the values stored or selected for
            storage. ``private_key`` is an empty string when no private key block
            was present.

        Raises:
            SSLConfigException: If bundle parsing or key/certificate validation
                fails, for example because the bundle has multiple private keys,
                no CERTIFICATE block, an encrypted/unsupported private key, or a
                private key that does not match the leaf certificate.
        """
        if contains_private_key(pem_data) or contains_multiple_pem_blocks(pem_data):
            # Combined PEM bundle or multi-block cert chain: parse and normalize before storing.
            cert_chain, private_key = parse_tls_pem_bundle(pem_data)
            logger.debug(
                'certmgr: split fullchain PEM for %s (service=%s host=%s)',
                cert_name, service_name, host,
            )
        else:
            # Single cert block (most common case for existing callers).
            cert_chain = pem_data
            private_key = ''

        # the chain and the key it was split from go in under the pair lock,
        # so a reader of the pair never sees one without the other
        with self._service_locks.hold(self._pair_lock_key(cert_name, service_name, host)):
            self.cert_store.save_tlsobject(cert_name, cert_chain, service_name, host, user_made, editable)
            if private_key:
                self.key_store.save_tlsobject(key_name, private_key, service_name, host, user_made, editable)

        return cert_chain, private_key

    @staticmethod
    def _sans_match(creds: TLSCredentials,
                    host_fqdn: Union[str, List[str]],
                    ip: Union[str, List[str]],
                    custom_san_list: Optional[List[str]]) -> bool:
        """True when the cert's SANs are exactly the ones generate_cert()
        would produce for these inputs.

        Kept next to generate_cert() on purpose: the two must agree on how
        the SANs are built (lowercased names, the custom SANs merged in). If
        they drift apart no stored cert ever matches, so every check
        regenerates the pair and redeploys the daemon.
        """
        fqdns = [host_fqdn] if isinstance(host_fqdn, str) else host_fqdn
        ips = [ip] if isinstance(ip, str) else ip
        want_fqdns = sorted({s.lower() for s in list(fqdns) + (custom_san_list or [])})
        try:
            cert_ips, cert_fqdns = extract_ips_and_fqdns_from_cert(creds.cert)
        except ValueError as e:
            # a stored certificate that cannot be read is replaced, not raised
            # over: this runs while a daemon is being prepared
            logger.warning(f'Cannot read the SANs of the stored certificate, regenerating it: {e}')
            return False
        # compared as sets: generate_cert() emits a name once per input, so a
        # name given both as fqdn and as a custom SAN lands in the cert twice
        return sorted(set(cert_ips)) == sorted(set(ips)) and sorted(set(cert_fqdns)) == want_fqdns

    def get_or_create_self_signed_cert(
        self,
        service_name: str,
        host: str,
        label: Optional[str],
        host_fqdn: Union[str, List[str]],
        ip: Union[str, List[str]],
        custom_san_list: Optional[List[str]] = None,
        regenerate_on_san_change: bool = False,
        duration_in_days: Optional[int] = None,
    ) -> TLSCredentials:
        """Get a cephadm-signed per-host cert, generating and saving it if needed.

        The get/check/generate/save sequence runs under a per-(service, host)
        lock, so all daemons of a service on a host end up with the same
        credentials while other services are not blocked.

        :param regenerate_on_san_change: set for server certs, whose SANs are
            what peers verify; leave unset for client certs, where SANs do not
            matter and regenerating would only cause redeploys.
        """
        with self._service_locks.hold(self._self_signed_lock_key(service_name, host)):
            creds = self.get_self_signed_tls_credentials(service_name, host, label)
            if creds and (not regenerate_on_san_change
                          or self._sans_match(creds, host_fqdn, ip, custom_san_list)):
                return creds
            creds = self.generate_cert(host_fqdn, ip, custom_san_list, duration_in_days=duration_in_days)
            self.save_self_signed_cert_key_pair(service_name, creds, host=host, label=label)
            return creds

    def save_cert_key_pair(
        self,
        cert_name: str,
        key_name: str,
        cert: Optional[str],
        key: Optional[str],
        ca_cert_name: Optional[str] = None,
        ca_cert: Optional[str] = None,
        service_name: Optional[str] = None,
        host: Optional[str] = None,
        user_made: bool = True,
        editable: bool = False,
    ) -> None:
        """Save a cert, its key and optionally its CA cert together.

        The three objects are written under one pair lock, keyed on
        `cert_name` - the key get_cert_key_pair() reads them back under. Each
        save is a separate mon store write, so without it a reader can land
        between them and see the new certificate next to the key it replaces,
        or a certificate with no key at all.
        """
        with self._service_locks.hold(self._pair_lock_key(cert_name, service_name, host)):
            if ca_cert_name and ca_cert:
                self.save_cert(ca_cert_name, ca_cert, service_name, host, user_made=user_made, editable=editable)
            if cert:
                self.save_cert(cert_name, cert, service_name, host, user_made=user_made, editable=editable)
            if key:
                self.save_key(key_name, key, service_name, host, user_made=user_made, editable=editable)

    def get_cert_key_pair(
        self,
        cert_name: str,
        key_name: str,
        service_name: Optional[str] = None,
        host: Optional[str] = None,
        ca_cert_name: Optional[str] = None,
    ) -> Tuple[Optional[str], Optional[str], Optional[str]]:
        """Read a cert, its key and optionally its CA cert together.

        The counterpart of save_cert_key_pair(): the objects are read under
        the same lock, so a save in progress is seen either not at all or
        whole.
        """
        with self._service_locks.hold(self._pair_lock_key(cert_name, service_name, host)):
            cert = self.get_cert(cert_name, service_name, host)
            key = self.get_key(key_name, service_name, host)
            ca_cert = self.get_cert(ca_cert_name, service_name, host) if ca_cert_name else ''
        return cert, key, ca_cert

    def save_self_signed_cert_key_pair(self, service_name: str, tls_creds: TLSCredentials, host: str,
                                       label: Optional[str] = None) -> None:
        ss_cert_name = self.self_signed_cert(service_name, label)
        ss_key_name = self.self_signed_key(service_name, label)
        with self._service_locks.hold(self._self_signed_lock_key(service_name, host)):
            self.cert_store.save_tlsobject(ss_cert_name, tls_creds.cert, host=host, user_made=False)
            self.key_store.save_tlsobject(ss_key_name, tls_creds.key, host=host, user_made=False)

    def _is_inline_saved_tlsobject(self, obj: Optional[TLSObjectProtocol]) -> bool:
        # Inline-saved credentials are persisted as user_made=True but editable=False.
        return bool(obj and getattr(obj, 'user_made', False) and not getattr(obj, 'editable', True))

    def rm_inline_saved_cert_key_pair(
        self,
        cert_name: str,
        key_name: str,
        service_name: Optional[str] = None,
        host: Optional[str] = None,
        ca_cert_name: Optional[str] = None,
    ) -> None:
        """Remove inline-saved (non-editable) TLS objects for a given service/host.
        This intentionally does *not* remove user-provisioned certmgr entries
        (editable=True), which are considered reusable references.
        """
        context = f"service={service_name!r}, host={host!r}" if host else f"service={service_name!r}"

        cert_obj = cast(Cert, self.cert_store.get_tlsobject_if_exists(cert_name, service_name, host))
        if self._is_inline_saved_tlsobject(cert_obj):
            logger.info("Removing inline-saved cert %r (%s)", cert_name, context)
            self.rm_cert_if_present(cert_name, service_name, host)
        elif cert_obj:
            logger.info("Skipping cert removal for %r — exists but is not inline-saved (editable=True) (%s)", cert_name, context)

        key_obj = cast(PrivKey, self.key_store.get_tlsobject_if_exists(key_name, service_name, host))
        if self._is_inline_saved_tlsobject(key_obj):
            logger.info("Removing inline-saved private key %r (%s)", key_name, context)
            self.rm_key_if_present(key_name, service_name, host)
        elif key_obj:
            logger.info("Skipping key removal for %r — exists but is not inline-saved (editable=True) (%s)", key_name, context)

        if ca_cert_name:
            ca_obj = cast(Cert, self.cert_store.get_tlsobject_if_exists(ca_cert_name, service_name, host))
            if self._is_inline_saved_tlsobject(ca_obj):
                logger.info("Removing inline-saved CA cert %r (%s)", ca_cert_name, context)
                self.rm_cert_if_present(ca_cert_name, service_name, host)
            elif ca_obj:
                logger.info("Skipping CA cert removal for %r — exists but is not inline-saved (editable=True) (%s)", ca_cert_name, context)

    def rm_cert(self, cert_name: str, service_name: Optional[str] = None, host: Optional[str] = None) -> bool:
        return self.cert_store.rm_tlsobject(cert_name, service_name, host)

    def rm_key(self, key_name: str, service_name: Optional[str] = None, host: Optional[str] = None) -> bool:
        return self.key_store.rm_tlsobject(key_name, service_name, host)

    def rm_self_signed_cert_key_pair(self, service_name: str, host: str, label: Optional[str] = None) -> None:
        with self._service_locks.hold(self._self_signed_lock_key(service_name, host)):
            self.rm_cert(self.self_signed_cert(service_name, label), service_name, host)
            self.rm_key(self.self_signed_key(service_name, label), service_name, host)

    def rm_cert_if_present(self, cert_name: str, service_name: Optional[str] = None, host: Optional[str] = None) -> bool:
        try:
            return self.rm_cert(cert_name, service_name, host)
        except TLSObjectException:
            return False

    def rm_key_if_present(self, key_name: str, service_name: Optional[str] = None, host: Optional[str] = None) -> bool:
        try:
            return self.rm_key(key_name, service_name, host)
        except TLSObjectException:
            return False

    def try_rm_self_signed_cert_key_pair(self, service_name: str, host: str, label: Optional[str] = None) -> None:
        with self._service_locks.hold(self._self_signed_lock_key(service_name, host)):
            cert_removed = self.rm_cert_if_present(self.self_signed_cert(service_name, label), service_name, host)
            key_removed = self.rm_key_if_present(self.self_signed_key(service_name, label), service_name, host)
        if cert_removed or key_removed:
            logger.info(
                f"Removing cephadm-signed cert/key for service: {service_name}, host: {host}: "
                f"key/cert removed: {key_removed}/{cert_removed}"
            )

    def cert_ls(self, filter_by: str = '',
                include_details: bool = False,
                include_cephadm_signed: bool = False) -> Dict:
        """
        signed-by filtering behavior in `cert_ls`:

        Defaults:
        - If `include_cephadm_signed` is False and no explicit `signed-by=` is provided,
          we auto-filter to show only user-made certs (and always include the root CA).
        - If the caller explicitly filters by `signed-by=...`, that explicit filter wins.

        Behavior matrix:
          +------------------------+-----------------------------+----------------------------------------------+
          | include_cephadm_signed | 'signed-by=' in filter_by?  | Effective behavior on signed-by               |
          +------------------------+-----------------------------+----------------------------------------------+
          | False                  | No                          | Auto-filter: signed-by=user  + root CA        |
          | False                  | Yes                         | Use user's explicit selector                  |
          | True                   | No                          | No auto filter (include user + cephadm)       |
          | True                   | Yes                         | Use user's explicit selector                  |
          +------------------------+-----------------------------+----------------------------------------------+
        """

        def _lhs(expr: str) -> str:
            return expr.partition('=')[0].strip().lower()

        def _build_cert_context(cert_info: CertInfo) -> Dict[CertFilterOption, Any]:
            scope = self.get_cert_scope(cert_info.cert_name)
            svc = self.get_associated_service(cert_info) or ''
            return {
                CertFilterOption.NAME: cert_info.cert_name,
                CertFilterOption.STATUS: cert_info.status,
                CertFilterOption.SIGNED_BY: cert_info.signed_by,
                CertFilterOption.SCOPE: scope,
                CertFilterOption.SERVICE: svc,
            }

        def _field_filter(expr: str) -> Callable[[Dict[CertFilterOption, Any]], bool]:
            key_str, _, value = expr.partition('=')
            key_str = key_str.strip().lower()
            value = value.strip()

            try:
                key = CertFilterOption(key_str)
            except ValueError:
                return lambda cert_ctx: True

            if key in (CertFilterOption.NAME, CertFilterOption.SERVICE):
                return lambda cert_ctx: fnmatch(cert_ctx.get(key, ''), value)

            if key in (CertFilterOption.SCOPE, CertFilterOption.STATUS, CertFilterOption.SIGNED_BY):
                return lambda cert_ctx: cert_ctx.get(key) == value

            # Default: unknown field selector -> nop filter (don't exclude)
            return lambda cert_ctx: True

        def build_filters() -> List[Callable[[Dict[CertFilterOption, Any]], bool]]:
            filter_exprs = [e.strip() for e in filter_by.split(',') if e.strip()]
            cert_filters = [_field_filter(expr) for expr in filter_exprs]
            # By default: filter out cephadm-signed certs unless explicitly included
            # with the exception of the cephadm root CA cert (CEPHADM_ROOT_CA_CERT) as
            # technically the user may be interested in adding it to his CA trust chain
            explicit_signed_by = any(_lhs(e) == str(CertFilterOption.SIGNED_BY) for e in filter_exprs)
            if not include_cephadm_signed and not explicit_signed_by:
                cert_filters.append(
                    lambda cert_ctx:
                    cert_ctx.get(CertFilterOption.SIGNED_BY) == 'user'
                    or cert_ctx[CertFilterOption.NAME] == self.CEPHADM_ROOT_CA_CERT
                )
            return cert_filters

        filters = build_filters()
        cert_objects: List = self.cert_store.list_tlsobjects()
        ls: Dict = {}
        for cert_name, cert_obj, target in cert_objects:

            cert_info = self._check_certificate_state(cert_name, target, cert_obj)
            ctx = _build_cert_context(cert_info)
            if not all(f(ctx) for f in filters):
                continue

            cert_extended_info = get_certificate_info(cert_obj.cert, include_details)
            cert_scope = self.get_cert_scope(cert_name)
            if cert_name not in ls:
                ls[cert_name] = {'scope': cert_scope.value, 'certificates': {}}
            if cert_scope == TLSObjectScope.GLOBAL:
                ls[cert_name]['certificates'] = cert_extended_info
            else:
                ls[cert_name]['certificates'][target] = cert_extended_info

        return ls

    def key_ls(self, include_cephadm_generated_keys: bool = False) -> Dict:
        key_objects: List = self.key_store.list_tlsobjects()
        ls: Dict = {}
        for key_name, key_obj, target in key_objects:
            if not include_cephadm_generated_keys and self.is_cephadm_signed_object(key_name):
                continue
            priv_key_info = get_private_key_info(key_obj.key)
            key_scope = self.get_key_scope(key_name)
            if key_name not in ls:
                ls[key_name] = {'scope': key_scope.value, 'keys': {}}
            if key_scope == TLSObjectScope.GLOBAL:
                ls[key_name]['keys'] = priv_key_info
            else:
                ls[key_name]['keys'].update({target: priv_key_info})

        # we don't want this key to be leaked
        ls.pop(self.CEPHADM_ROOT_CA_KEY, None)

        return ls

    def list_consumer_known_certificates(self, consumer: str) -> List[str]:
        """
        Retrieves all certificates associated with a given consumer.

        :param consumer: The consumer name.
        :return: A list of certificate names, or None if the consumer is not found.
        """
        for scope, scoped_consumers in self.consumers_by_scope.items():
            if consumer in scoped_consumers:
                return scoped_consumers[consumer]['certs']  # Return certs for the consumer
        return []

    def get_consumers(self, get_scope: bool = False) -> Dict[str, Any]:
        return {scope.value: consumers for scope, consumers in self.consumers_by_scope.items()}

    def list_consumers(self) -> List[str]:
        """
        Retrieves a list of all registered consumers across all scopes.
        :return: A list of consumer names.
        """
        consumers: List[str] = []
        for scoped_consumers in self.consumers_by_scope.values():
            consumers.extend(scoped_consumers.keys())
        return consumers

    def get_cert_scope(self, cert_name: str) -> TLSObjectScope:
        if self.is_cephadm_signed_object(cert_name):
            return TLSObjectScope.HOST
        for scope, certificates in self.known_certs.items():
            if cert_name in certificates:
                return scope
        return TLSObjectScope.UNKNOWN

    def get_key_scope(self, key_name: str) -> TLSObjectScope:
        for scope, keys in self.known_keys.items():
            if key_name in keys:
                return scope
        return TLSObjectScope.UNKNOWN

    def _notify_certificates_health_status(self, problematic_certificates: List[CertInfo]) -> None:

        previously_reported_issues = [(c.cert_name, c.target) for c in self.certificates_health_report]
        for cert_info in problematic_certificates:
            if (cert_info.cert_name, cert_info.target) not in previously_reported_issues:
                self.certificates_health_report.append(cert_info)

        # Nothing to report => clear both checks
        if not self.certificates_health_report:
            self.mgr.remove_health_warning(self.CEPHADM_CERT_ERROR)
            self.mgr.remove_health_warning(self.CEPHADM_CERT_WARNING)
            return

        # Split issues by severity
        error_certs: List[CertInfo] = []
        warn_certs: List[CertInfo] = []
        for cert_info in self.certificates_health_report:
            if cert_info.status in (CertStatus.INVALID, CertStatus.EXPIRED):
                error_certs.append(cert_info)
            elif cert_info.status == CertStatus.EXPIRING:
                warn_certs.append(cert_info)

        def _emit_health_issue(check_id: str, is_error: bool, certs: List[CertInfo]) -> None:
            invalid_count = sum(1 for c in certs if c.status == CertStatus.INVALID)
            expired_count = sum(1 for c in certs if c.status == CertStatus.EXPIRED)
            expiring_count = sum(1 for c in certs if c.status == CertStatus.EXPIRING)
            issues = [
                f'{invalid_count} {CertStatus.INVALID}' if invalid_count else '',
                f'{expired_count} {CertStatus.EXPIRED}' if expired_count else '',
                f'{expiring_count} {CertStatus.EXPIRING}' if expiring_count else '',
            ]
            total = len(certs)
            issues_description = ', '.join(filter(None, issues))
            short_msg = f'Detected {total} cephadm certificate(s) issues: {issues_description}'

            detailed_msgs = [c.get_status_description() for c in certs]
            if is_error:
                logger.error(short_msg)
                self.mgr.set_health_error(check_id, short_msg, total, detailed_msgs)
            else:
                logger.warning(short_msg)
                self.mgr.set_health_warning(check_id, short_msg, total, detailed_msgs)

        # Emit/clear error check
        if error_certs:
            _emit_health_issue(self.CEPHADM_CERT_ERROR, True, error_certs)
        else:
            self.mgr.remove_health_warning(self.CEPHADM_CERT_ERROR)

        # Emit/clear warning check
        if warn_certs:
            _emit_health_issue(self.CEPHADM_CERT_WARNING, False, warn_certs)
        else:
            self.mgr.remove_health_warning(self.CEPHADM_CERT_WARNING)

    def check_certificate_state(self, cert_name: str, target: str, cert: str, key: Optional[str] = None) -> CertInfo:
        """
        Checks if a certificate is valid and close to expiration.

        Returns:
            - is_valid: True if the certificate is valid.
            - is_close_to_expiration: True if the certificate is close to expiration.
            - days_to_expiration: Number of days until expiration.
            - exception_info: Details of any exception encountered during validation.
        """
        cert_obj = Cert(cert, True)
        key_obj = PrivKey(key, True) if key else None
        return self._check_certificate_state(cert_name, target, cert_obj, key_obj)

    def _check_certificate_state(self, cert_name: str, target: Optional[str], cert: Cert, key: Optional[PrivKey] = None) -> CertInfo:
        """
        Checks if a certificate is valid and close to expiration.

        Returns: CertInfo
        """
        try:
            days_to_expiration = verify_tls(cert.cert, key.key) if key else certificate_days_to_expire(cert.cert)
            is_close_to_expiration = days_to_expiration < self.mgr.certificate_renewal_threshold_days
            return CertInfo(cert_name, target, cert.user_made, True, is_close_to_expiration, days_to_expiration, "")
        except ServerConfigException as e:
            return CertInfo(cert_name, target, cert.user_made, False, False, 0, str(e))

    def _check_stored_cert_pair_state(self, cert_name: str,
                                      target: Optional[str]) -> Tuple[Optional[CertInfo], Optional[Cert]]:
        """Read the stored cert and its key under the pair lock, and judge them.

        Both objects are read in one critical section: read separately, a
        concurrent save can be caught half-applied, and the new certificate
        then gets checked against the key it replaced - which fails exactly
        like a genuinely mismatched pair and would have the certificate
        removed and its service reconfigured for nothing.

        The check itself runs after the lock is released: cert_obj and key_obj
        are immutable snapshots, so the verdict is the same either way, and
        verify_tls() stays out of the critical section.

        Returns (None, None) if the certificate is not (or no longer) stored.
        """
        tlsobj_target = self.cert_store.determine_tlsobject_target(cert_name, target)
        key_name = cert_name.replace('_cert', '_key')
        with self._service_locks.hold(self._cert_pair_lock_key(cert_name, target)):
            cert_obj = cast(Optional[Cert], self.cert_store.get_tlsobject_if_exists(
                cert_name, tlsobj_target.service, tlsobj_target.host))
            if not cert_obj:
                return None, None
            key_obj = cast(Optional[PrivKey], self.key_store.get_tlsobject_if_exists(
                key_name, tlsobj_target.service, tlsobj_target.host))

        if key_obj:
            # certificate has a key, let's check the cert/key pair
            cert_info = self._check_certificate_state(cert_name, target, cert_obj, key_obj)
        elif any(key_name in ks for ks in self.known_keys.values()) or self.is_cephadm_signed_object(key_name):
            # certificate is supposed to have a key but it's missing
            logger.error(f"Key '{key_name}' is missing for certificate '{cert_name}'.")
            cert_info = CertInfo(cert_name, target, cert_obj.user_made, False, False, 0, "missing key")
        else:
            # certificate has no associated key
            cert_info = self._check_certificate_state(cert_name, target, cert_obj)

        return cert_info, cert_obj

    def get_problematic_certificates(self) -> List[Tuple[CertInfo, Cert]]:
        # Filter non-empty entries skipping cephadm root CA cetificate
        certs_tlsobjs = [c for c in self.cert_store.list_tlsobjects() if c[1] and c[0] != self.CEPHADM_ROOT_CA_CERT]
        problematics_certs: List[Tuple[CertInfo, Cert]] = []
        for cert_name, _, target in certs_tlsobjs:
            # the listing is a snapshot, so re-read the pair under its lock
            # rather than checking the listed certificate against a key read
            # on its own
            cert_info, cert_obj = self._check_stored_cert_pair_state(cert_name, target)
            if cert_info is None or cert_obj is None:
                logger.debug(f'Certificate {cert_name} is no longer stored, skipping its check')
                continue

            if not cert_info.is_operationally_valid():
                problematics_certs.append((cert_info, cert_obj))
            else:
                target_info = f" ({target})" if target else ""
                logger.info(f'Certificate for "{cert_name}{target_info}" is still valid for {cert_info.days_to_expiration} days.')

        return problematics_certs

    def _cert_pair_lock_key(self, cert_name: str, target: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
        """The _service_locks key guarding the pair of `cert_name` for `target`.

        For cephadm-signed names this is the key
        get_or_create_self_signed_cert() uses, so the maintenance paths
        (renewal, invalidation) serialize against daemon preparation.
        """
        tlsobj_target = self.cert_store.determine_tlsobject_target(cert_name, target)
        if self.is_cephadm_signed_object(cert_name):
            return self._self_signed_lock_key(self.service_name_from_cert(cert_name), tlsobj_target.host)
        return self._self_signed_lock_key(tlsobj_target.service, tlsobj_target.host)

    def _pair_lock_key(self, cert_name: str, service_name: Optional[str],
                       host: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
        """_cert_pair_lock_key() for callers holding both scope candidates.

        Most callers pass service_name and host together and let the store
        pick the one `cert_name` is actually scoped to; do the same here so
        they derive the same key as the maintenance paths, which only ever
        have the single target.
        """
        _, target = self.cert_store.get_tlsobject_scope_and_target(cert_name, service_name, host)
        return self._cert_pair_lock_key(cert_name, target)

    def _renew_self_signed_certificate(self, cert_info: CertInfo, cert_obj: Cert) -> bool:
        try:
            tlsobj_target = self.cert_store.determine_tlsobject_target(cert_info.cert_name, cert_info.target)
            # cert and key are saved under the pair lock: a reader either sees
            # the old pair or the renewed one, never one of each. cert_obj was
            # read before the lock, so re-check it is still the stored one -
            # if another thread replaced the pair meanwhile, renewing from the
            # stale certificate would undo its work, and if it removed the
            # pair, saving the renewal would bring it back.
            with self._service_locks.hold(self._cert_pair_lock_key(cert_info.cert_name, cert_info.target)):
                stored = cast(Optional[Cert], self.cert_store.get_tlsobject_if_exists(
                    cert_info.cert_name, tlsobj_target.service, tlsobj_target.host))
                if not stored or stored.cert != cert_obj.cert:
                    logger.info(f'Certificate {cert_info.cert_name} was removed or replaced '
                                'while being checked, skipping renewal')
                    return False
                logger.info(f'Renewing cephadm-signed certificate for {cert_info.cert_name}')
                new_cert, new_key = self.ssl_certs.renew_cert(cert_obj.cert, self.mgr.certificate_duration_days)
                self.cert_store.save_tlsobject(cert_info.cert_name, new_cert, service_name=tlsobj_target.service, host=tlsobj_target.host)
                key_name = cert_info.cert_name.replace('_cert', '_key')
                self.key_store.save_tlsobject(key_name, new_key, service_name=tlsobj_target.service, host=tlsobj_target.host)
            return True
        except SSLConfigException as e:
            logger.error(f'Error while trying to renew cephadm-signed certificate for {cert_info.cert_name}: {e}')
            return False

    def check_services_certificates(self, fix_issues: bool = False) -> Tuple[List[str], List[CertInfo]]:
        """
        Checks services' certificates and optionally attempts to fix issues if fix_issues is True.

        :param fix_issues: Whether to attempt fixing issues automatically.
        :return: A tuple with:
            - List of services requiring reconfiguration.
            - List of certificates that require manual intervention.
        """

        def requires_user_intervention(cert_info: CertInfo, cert_obj: Cert) -> bool:
            """Determines if a certificate requires manual user intervention."""
            close_to_expiry = (not cert_info.is_operationally_valid() and not self.mgr.certificate_automated_rotation_enabled)
            user_made_and_invalid = cert_obj.user_made and not cert_info.is_operationally_valid()
            return close_to_expiry or user_made_and_invalid

        def trigger_auto_fix(cert_info: CertInfo, cert_obj: Cert) -> bool:
            """Attempts to automatically fix certificate issues if possible."""
            if not self.mgr.certificate_automated_rotation_enabled or cert_obj.user_made:
                return False

            # This is a cephadm-signed certificate, let's try to fix it
            if not cert_info.is_valid:
                # Remove the invalid certificate to force regeneration
                tlsobj_target = self.cert_store.determine_tlsobject_target(cert_info.cert_name, cert_info.target)
                # under the pair lock, so that a daemon being prepared does
                # not pick up the key of the certificate being dropped
                with self._service_locks.hold(self._cert_pair_lock_key(cert_info.cert_name, cert_info.target)):
                    # cert_info was judged before the lock was taken: check
                    # the stored pair again, so a certificate replaced in the
                    # meantime is not deleted on a verdict about the one it
                    # replaced
                    current, _ = self._check_stored_cert_pair_state(cert_info.cert_name, cert_info.target)
                    if current is None or current.is_valid:
                        logger.info(f'Certificate {cert_info.cert_name} was replaced while being checked, skipping removal')
                        return False
                    logger.info(
                        f'Removing invalid certificate for {cert_info.cert_name} to trigger regeneration '
                        f'(service: {tlsobj_target.service}, host: {tlsobj_target.host}).'
                    )
                    self.cert_store.rm_tlsobject(cert_info.cert_name, tlsobj_target.service, tlsobj_target.host)
                return True
            elif cert_info.is_close_to_expiration:
                return self._renew_self_signed_certificate(cert_info, cert_obj)
            else:
                return False

        def log_issue(cert_info: CertInfo) -> None:
            msg = cert_info.get_status_description()
            if cert_info.status in (CertStatus.INVALID, CertStatus.EXPIRED):
                logger.error(msg)
            elif cert_info.status == CertStatus.EXPIRING:
                logger.warning(msg)
            else:
                logger.info(msg)

        # Process all problematic certificates and try to fix them in case automated certs renewal
        # is enabled. Successfully fixed ones are collected to trigger a service reconfiguration.
        certs_with_issues: List[CertInfo] = []
        services_to_reconfig = set()
        for cert_info, cert_obj in self.get_problematic_certificates():

            log_issue(cert_info)

            if requires_user_intervention(cert_info, cert_obj):
                certs_with_issues.append(cert_info)
                continue

            if fix_issues and trigger_auto_fix(cert_info, cert_obj):
                svc = self.get_associated_service(cert_info)
                if svc:
                    services_to_reconfig.add(svc)
                else:
                    logger.error(f'Cannot find the service associated with the certificate {cert_info.cert_name}')

        # Clear previously reported issues as we are newly checking all the certificates
        self.certificates_health_report = []

        # All problematic certificates have been processed. certs_with_issues now only
        # contains certificates that couldn't be fixed either because they are user-made
        # or automated rotation is disabled. In these cases, health warning or error
        # is raised to notify the user.
        self._notify_certificates_health_status(certs_with_issues)

        return list(services_to_reconfig), certs_with_issues
