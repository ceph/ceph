import enum
import errno
import hashlib
import ipaddress
import logging
from typing import (
    Any,
    Dict,
    Iterable,
    List,
    Optional,
    TYPE_CHECKING,
    Tuple,
    Union,
    cast,
)

from mgr_module import HandleCommandResult
from ceph.smb.constants import (
    SMB_FEATURE_SUPPORTS_SSL,
)

from ceph.deployment.service_spec import (
    SMBExternalCephCluster,
    SMBSpec,
    ServiceSpec,
)
from .service_registry import register_cephadm_service

from orchestrator import DaemonDescription, OrchestratorError
from .cephadmservice import (
    AuthEntity,
    CephService,
    CephadmDaemonDeploySpec,
    DaemonDeployContext,
    simplified_keyring,
)
from ..tlsobject_types import TLSCredentials, EMPTY_TLS_CREDENTIALS
from ..schedule import DaemonPlacement
from cephadm import utils
from dataclasses import replace

if TYPE_CHECKING:
    from ..module import CephadmOrchestrator

logger = logging.getLogger(__name__)


def _add_cfg(cfg_dict: Dict[str, Any], key: str, value: Any) -> None:
    if value:
        cfg_dict[key] = value


def _redacted_config(config_blobs: Dict[str, Any]) -> Dict[str, Any]:
    """Return a copy of config_blobs that is safe to log.

    The keyring and file contents (TLS keys, external cluster keyrings) are
    secrets. Keep this in sync if new secret values are added to the config.
    """
    out = dict(config_blobs)
    if 'keyring' in out:
        out['keyring'] = '<redacted>'
    if 'files' in out:
        out['files'] = sorted(out['files'])
    return out


@register_cephadm_service
class SMBService(CephService):
    TYPE = 'smb'
    smb_pool = '.smb'  # minor layering violation. try to clean up later.

    @property
    def needs_monitoring(self) -> bool:
        return True

    def config(self, spec: ServiceSpec) -> None:
        assert self.TYPE == spec.service_type
        smb_spec = cast(SMBSpec, spec)
        self._configure_cluster_meta(smb_spec)

    def ranked(self, spec: ServiceSpec) -> bool:
        smb_spec = cast(SMBSpec, spec)
        return 'clustered' in smb_spec.features

    def fence(self, daemon_id: str) -> None:
        # ... but fencing still wont do anything real, because we
        # do not have per-service keys. but logging is fun
        logger.debug('Will not fence key for smb cluster %r', daemon_id)

    def fence_old_ranks(
        self,
        spec: ServiceSpec,
        rank_map: Dict[int, Dict[int, Optional[str]]],
        num_ranks: int,
    ) -> None:
        smb_spec = cast(SMBSpec, spec)
        logger.info('Fencing called for smb.%s', smb_spec.cluster_id)
        for rank, m in list(rank_map.items()):
            if rank >= num_ranks:
                for daemon_id in m.values():
                    if daemon_id is not None:
                        self.fence(smb_spec.cluster_id)
                del rank_map[rank]
                self.mgr.spec_store.save_rank_map(spec.service_name(), rank_map)
            else:
                max_gen = max(m.keys())
                for gen, daemon_id in list(m.items()):
                    if gen < max_gen:
                        if daemon_id is not None:
                            self.fence(smb_spec.cluster_id)
                        del rank_map[rank][gen]
                        self.mgr.spec_store.save_rank_map(
                            spec.service_name(), rank_map
                        )

    def filter_host_candidates(
        self,
        spec: ServiceSpec,
        candidates: Iterable[DaemonPlacement],
    ) -> List[DaemonPlacement]:
        logger.debug(
            'SMBService.filter_host_candidates with candidates: %r',
            candidates,
        )
        smb_spec = cast(SMBSpec, spec)
        if not smb_spec.bind_addrs:
            return list(candidates)
        addr_src = AddressPool.from_spec(smb_spec)
        filtered = [
            dc
            for dc in (self._candidate_in(c, addr_src) for c in candidates)
            if dc is not None
        ]
        if len(filtered) != len(list(candidates)):
            logger.debug('Filtered host candidates to: %r', filtered)
        return filtered

    def _candidate_in(
        self, candidate: DaemonPlacement, addr_src: 'AddressPool'
    ) -> Optional[DaemonPlacement]:
        hostnw = self.mgr.cache.networks.get(candidate.hostname, {})
        if not hostnw:
            return None
        ips = set()
        for net_vals in hostnw.values():
            for if_vals in net_vals.values():
                ips.update(if_vals)
        logger.debug(
            'Checking if IPs %r from %s are in bindable addrs',
            ips,
            candidate.hostname,
        )
        for ip in ips:
            if ip in addr_src:
                return candidate._replace(ip=ip)
        return None

    def prepare_create(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> CephadmDaemonDeploySpec:
        daemon_spec = deploy_ctx.daemon_spec
        assert self.TYPE == daemon_spec.daemon_type
        logger.debug('smb prepare_create')
        daemon_spec.final_config, daemon_spec.deps = self.generate_config(deploy_ctx)
        return daemon_spec

    # Flat SSL fields on SMBSpec per feature, used as a fallback when
    # ssl_certificates is not set (backward compatibility).
    _FEATURE_FLAT_ATTRS: Dict[str, Tuple[str, str, str]] = {
        "remote_control": (
            'remote_control_ssl_cert',
            'remote_control_ssl_key',
            'remote_control_ca_cert',
        ),
        "keybridge": (
            'keybridge_kmip_ssl_cert',
            'keybridge_kmip_ssl_key',
            'keybridge_kmip_ca_cert',
        ),
    }

    def _get_feature_certs(
        self,
        daemon_spec: CephadmDaemonDeploySpec,
        smb_spec: SMBSpec,
        feature: str,
    ) -> TLSCredentials:
        feature_creds = self.get_certificates(
            daemon_spec, ca_cert_required=True, feature=feature
        )
        if feature_creds:
            return feature_creds
        flat_attrs = self._FEATURE_FLAT_ATTRS.get(feature)
        if flat_attrs is None:
            return EMPTY_TLS_CREDENTIALS
        cert_attr, key_attr, ca_attr = flat_attrs
        tc = TLSCredentials(
            cert=getattr(smb_spec, cert_attr, None) or '',
            key=getattr(smb_spec, key_attr, None) or '',
            ca_cert=getattr(smb_spec, ca_attr, None) or '',
        )
        return tc if tc else EMPTY_TLS_CREDENTIALS

    def _get_certificates_from_spec_ssl_certificates(
        self,
        svc_spec: ServiceSpec,
        _daemon_spec: CephadmDaemonDeploySpec,
        feature: Optional[str] = None,
    ) -> TLSCredentials:
        smb_spec = cast(SMBSpec, svc_spec)
        ssl_certs = getattr(smb_spec, 'ssl_certificates', None)
        if not ssl_certs:
            return EMPTY_TLS_CREDENTIALS
        feature_key = feature if feature is not None else ''
        ssl_params = smb_spec.ssl_certificates.get(feature_key)
        if not ssl_params:
            return EMPTY_TLS_CREDENTIALS
        return TLSCredentials(
            cert=ssl_params.ssl_cert or '',
            key=ssl_params.ssl_key or '',
            ca_cert=ssl_params.ssl_ca_cert or '',
        )

    @classmethod
    def _lookup_rgw_creds_uris(
        cls, mgr: 'CephadmOrchestrator', cluster_id: str
    ) -> List[str]:
        """Return the uris of all the stubs holding RGW credentials. The
        credentials of a cluster are spread over multiple config-key entries.

        A failed lookup raises OrchestratorError rather than returning an
        empty list: the serve loop only survives OrchestratorError, and an
        empty list would look like "no credentials" and get daemons
        redeployed without them.
        """
        from smb.external import stored_rgw_stub_keys
        from smb.mon_store import MonKeyConfigStore
        store = MonKeyConfigStore(mgr)
        try:
            return [
                store[key].uri
                for key in stored_rgw_stub_keys(store, cluster_id)
            ]
        except (KeyError, ValueError) as err:
            raise OrchestratorError(
                f'failed to list smb rgw credential entries for cluster '
                f'{cluster_id!r}: {err}'
            )

    def _rgw_creds_uris(self, cluster_id: str) -> List[str]:
        return self._lookup_rgw_creds_uris(self.mgr, cluster_id)

    @staticmethod
    def _get_tls_policy(mgr: Any) -> Dict[str, str]:
        raw = mgr.get_tls_policy() if hasattr(mgr, 'get_tls_policy') else {}
        if not isinstance(raw, dict):
            return {}
        return {k: v for k, v in raw.items() if isinstance(k, str) and isinstance(v, str)}

    @classmethod
    def _resolve_keybridge_tls_policy(
        cls, mgr: Any, smb_spec: SMBSpec
    ) -> Dict[str, str]:
        if 'keybridge' not in (smb_spec.features or []):
            return {}
        policy = cls._get_tls_policy(mgr)
        keys = ('min_version', 'groups', 'ciphersuites', 'ciphers', 'sigalgs')
        return {k: policy[k] for k in keys if policy.get(k)}

    def generate_config(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> Tuple[Dict[str, Any], List[str]]:
        daemon_spec = deploy_ctx.daemon_spec
        logger.debug('smb generate_config')
        assert self.TYPE == daemon_spec.daemon_type
        super().register_for_certificates(daemon_spec)
        smb_spec = cast(
            SMBSpec, self.mgr.spec_store[daemon_spec.service_name].spec
        )
        config_blobs: Dict[str, Any] = {}

        config_blobs['cluster_id'] = smb_spec.cluster_id
        config_blobs['features'] = smb_spec.features
        config_blobs['config_uri'] = smb_spec.config_uri
        # For RGW clusters, append the private-store configs as extra URIs
        # loaded after the public config.  sambacc's config:merge is a general
        # merge mechanism; here the mgr populates it with only the RGW
        # credential fields, keeping the public config the primary source of
        # truth.
        rgw_creds_uris = self._rgw_creds_uris(smb_spec.cluster_id)
        if rgw_creds_uris:
            config_blobs['extra_config_uris'] = rgw_creds_uris
        _add_cfg(config_blobs, 'join_sources', smb_spec.join_sources)
        _add_cfg(config_blobs, 'user_sources', smb_spec.user_sources)
        _add_cfg(config_blobs, 'custom_dns', smb_spec.custom_dns)
        _add_cfg(config_blobs, 'cluster_meta_uri', smb_spec.cluster_meta_uri)
        _add_cfg(config_blobs, 'cluster_lock_uri', smb_spec.cluster_lock_uri)
        cluster_public_addrs = smb_spec.strict_cluster_ip_specs()
        _add_cfg(config_blobs, 'cluster_public_addrs', cluster_public_addrs)
        ceph_users = smb_spec.include_ceph_users or []

        config_blobs.update(
            self._ceph_config_and_keyring_for(
                smb_spec, daemon_spec.daemon_id, ceph_users
            )
        )
        config_blobs['metrics_image'] = (
            self.mgr.container_image_samba_metrics
        )
        if 'cephfs-proxy' in smb_spec.features:
            config_blobs['proxy_image'] = self.mgr.get_container_image(
                '', force_ceph_image=True
            )
        config_blobs['service_ports'] = smb_spec.service_ports()
        if smb_spec.bind_addrs:
            config_blobs['bind_networks'] = smb_spec.bind_networks()
        for feature in smb_spec.ssl_certificates.keys():
            if feature is not None and feature in SMB_FEATURE_SUPPORTS_SSL:
                feature_creds = self._get_feature_certs(
                    daemon_spec, smb_spec, feature
                )
                if feature_creds:
                    files = config_blobs.setdefault('files', {})
                    cert_pem = self._cert_or_uri(feature_creds.cert)
                    key_pem = self._cert_or_uri(feature_creds.key)
                    ca_pem = self._cert_or_uri(feature_creds.ca_cert)
                    _add_cfg(files, f'{feature}.ssl.crt', cert_pem)
                    _add_cfg(files, f'{feature}.ssl.key', key_pem)
                    _add_cfg(files, f'{feature}.ca.crt', ca_pem)
                    svc_name = smb_spec.service_name()
                    host = daemon_spec.host
                    cert_name = f'smb_{feature}_ssl_cert'
                    key_name = f'smb_{feature}_ssl_key'
                    ca_cert_name = f'smb_{feature}_ca_cert'
                    self.mgr.cert_mgr.register_cert_key_pair(
                        'smb', cert_name, key_name, self.SCOPE, ca_cert_name
                    )
                    self.mgr.cert_mgr.save_cert_key_pair(
                        cert_name, key_name, cert_pem, key_pem,
                        ca_cert_name=ca_cert_name, ca_cert=ca_pem,
                        service_name=svc_name, host=host)
        for ext_cluster in smb_spec.ceph_cluster_configs or []:
            files = config_blobs.setdefault('files', {})
            c_name = f'{ext_cluster.alias}.ceph.conf'
            _add_cfg(files, c_name, _to_conf(ext_cluster))
            k_name = f'{ext_cluster.alias}.ceph.keyring'
            _add_cfg(files, k_name, _to_keyring(ext_cluster))
        if smb_spec.tunables:
            config_blobs['tunables'] = smb_spec.tunables
        keybridge_tls_policy = self._resolve_keybridge_tls_policy(
            self.mgr, smb_spec
        )
        if keybridge_tls_policy:
            config_blobs['tls_policy'] = keybridge_tls_policy

        logger.debug(
            'smb generate_config: %r', _redacted_config(config_blobs)
        )
        self._configure_cluster_meta(smb_spec, daemon_spec)
        deps = self.get_dependencies(self.mgr, smb_spec, daemon_spec.daemon_type)
        return config_blobs, deps

    def _cert_or_uri(self, data: Optional[str]) -> Optional[str]:
        if data is None:
            return None
        if not data.startswith("URI:"):
            return data
        uri = data[4:]
        if not uri.startswith('rados:mon-config-key'):
            raise ValueError('unhandled URI scheme')

        from smb.mon_store import MonKeyConfigStore
        store = MonKeyConfigStore(self.mgr)
        entry = store.lookup_uri(uri)
        return entry.get_data()

    def config_dashboard(
        self, daemon_descrs: List[DaemonDescription]
    ) -> None:
        # TODO ???
        logger.warning('config_dashboard is a no-op')

    def post_remove(self, daemon: DaemonDescription, is_failed_deploy: bool) -> None:
        """
        Called after a daemon is removed.
        """
        super().post_remove(daemon, is_failed_deploy=is_failed_deploy)

        svc_name = daemon.service_name()
        host = daemon.hostname
        if self._other_daemons_in_service(daemon):
            logger.debug(
                "Not removing TLS cert/key for %s: daemons still present in service",
                svc_name
            )
            return
        for feature in SMB_FEATURE_SUPPORTS_SSL:
            self.mgr.cert_mgr.rm_inline_saved_cert_key_pair(
                f'smb_{feature}_ssl_cert',
                f'smb_{feature}_ssl_key',
                service_name=svc_name,
                host=host,
                ca_cert_name=f'smb_{feature}_ca_cert',
            )

    def get_auth_entity(self, daemon_id: str, host: str = "", rados_user: str = '') -> AuthEntity:
        # We want a clear, distinct auth entity for fetching the config versus
        # data path access.
        return AuthEntity(f'client.{self.TYPE}.config.{daemon_id}')

    def ignore_possible_stray(
        self, service_type: str, daemon_id: str, name: str
    ) -> bool:
        """Called to decide if a possible stray service should be ignored
        because it "virtually" belongs to a service.
        This is mainly needed when properly managed services spawn layered ceph
        services with different names (for example).
        """
        if service_type == 'ctdb':
            # in the future it would be good if the ctdb service registered
            # with a name/key we could associate with a cephadm deployed smb
            # service (or not). But for now we just suppress the stray service
            # warning for all ctdb lock helpers using the cluster
            logger.debug('ignoring possibly stray ctdb service: %s', name)
            return True
        return False

    def ok_to_stop(
        self, daemon_ids: List[str], force: bool = False, known: Optional[List[str]] = None
    ) -> HandleCommandResult:
        # if only 1 smb, alert user (this is not passable with --force)
        warn, warn_message = self._enough_daemons_to_stop(self.TYPE, daemon_ids, "SMB", 1, True)
        if warn:
            return HandleCommandResult(-errno.EBUSY, "", warn_message)

        # if reached here, there is > 1 smb daemon.
        if force:
            return HandleCommandResult(0, warn_message, "")

        # if reached here, > 1 smb daemon and no force flag.
        # Provide warning
        warn_message = "WARNING: Removing SMB daemons can cause clients to lose connectivity. "
        return HandleCommandResult(-errno.EBUSY, "", warn_message)

    def _allow_config_key_command(self, name: str) -> str:
        # permit the samba container config access to the mon config key store
        # with keys like smb/config/<cluster_id>/*.
        return f'allow command "config-key get" with "key" prefix "smb/config/{name}/"'

    def _pool_caps_from_uri(self, uri: str) -> List[str]:
        if not uri.startswith('rados://'):
            logger.debug("ignoring unexpected uri scheme: %r", uri)
            return []
        part = uri[8:].rstrip('/')
        if part.count('/') > 1:
            # assumes no extra "/"s
            pool, ns, _ = part.split('/', 2)
        else:
            pool, _ = part.split('/', 1)
            ns = ''
        if pool != self.smb_pool:
            logger.debug('extracted pool %r from uri %r', pool, uri)
            return [f'allow r pool={pool}']
        logger.debug(
            'found smb pool in uri [pool=%r, ns=%r]: %r', pool, ns, uri
        )
        # enhanced caps for smb pools to be used for ctdb mgmt.
        # scoped to this cluster's own namespace given cluster id acts as
        # a namespace so that a cluster's samba containers can't read
        # other clusters' config/join/user objects sharing the same pool.
        return [
            f'allow r pool={pool} namespace={ns}',
            # the x perm is needed to lock the cluster meta object
            f'allow rwx pool={pool} namespace={ns} object_prefix cluster.meta.',
        ]

    def _expand_osd_caps(self, smb_spec: SMBSpec) -> str:
        caps = set()
        uris = [smb_spec.config_uri]
        uris.extend(smb_spec.join_sources or [])
        uris.extend(smb_spec.user_sources or [])
        for uri in uris:
            for cap in self._pool_caps_from_uri(uri):
                caps.add(cap)
        return ', '.join(caps)

    def _key_for_user(self, entity: str) -> str:
        ret, keyring, err = self.mgr.mon_command(
            {
                'prefix': 'auth get',
                'entity': entity,
            }
        )
        if ret != 0:
            raise ValueError(f'no auth key for user: {entity!r}')
        return '\n' + simplified_keyring(entity, keyring)

    def _ceph_config_and_keyring_for(
        self, smb_spec: SMBSpec, daemon_id: str, ceph_users: List[str]
    ) -> Dict[str, str]:
        ackc = self._allow_config_key_command(smb_spec.cluster_id)
        wanted_caps = ['mon', f'allow r, {ackc}']
        osd_caps = self._expand_osd_caps(smb_spec)
        if osd_caps:
            wanted_caps.append('osd')
            wanted_caps.append(osd_caps)
        entity = self.get_auth_entity(daemon_id)
        keyring = self.get_keyring_with_caps(entity, wanted_caps)
        # add additional data-path users to the ceph keyring
        for ceph_user in ceph_users:
            keyring += self._key_for_user(ceph_user)
        return {
            'config': self.mgr.get_minimal_ceph_conf(),
            'keyring': keyring,
            'config_auth_entity': entity,
        }

    def _configure_cluster_meta(
        self,
        smb_spec: SMBSpec,
        daemon_spec: Optional[CephadmDaemonDeploySpec] = None,
    ) -> None:
        if 'clustered' not in smb_spec.features:
            logger.debug(
                'smb clustering disabled: %s: lacks feature flag',
                smb_spec.service_name(),
            )
            return
        uri = smb_spec.cluster_meta_uri
        if not uri:
            logger.error(
                'smb spec (%s) with clustering missing uri value',
                smb_spec.service_name(),
            )
            return

        logger.info('configuring smb/ctdb cluster metadata')
        name = smb_spec.service_name()
        rank_map = self.mgr.spec_store[name].rank_map or {}
        daemons = self.mgr.cache.get_daemons_by_service(name)
        logger.debug(
            'smb cluster meta: name=%r rank_map=%r daemons=%r daemon_spec=%r',
            name,
            rank_map,
            daemons,
            daemon_spec,
        )

        from smb import clustermeta

        addr_src = (
            AddressPool.from_spec(smb_spec) if smb_spec.bind_addrs else None
        )
        smb_dmap: clustermeta.DaemonMap = {}
        for dd in daemons:
            assert dd.daemon_type and dd.daemon_id
            assert dd.hostname
            host_ip = self._ctdb_node_ip(dd, addr_src)
            smb_dmap[dd.name()] = {
                'daemon_type': dd.daemon_type,
                'daemon_id': dd.daemon_id,
                'hostname': dd.hostname,
                'host_ip': host_ip,
                # specific ctdb_ip? (someday?)
            }
        if daemon_spec:
            host_ip = self._ctdb_node_ip(daemon_spec, addr_src)
            smb_dmap[daemon_spec.name()] = {
                'daemon_type': daemon_spec.daemon_type,
                'daemon_id': daemon_spec.daemon_id,
                'hostname': daemon_spec.host,
                'host_ip': host_ip,
                # specific ctdb_ip? (someday?)
            }
        logger.debug("smb daemon map: %r", smb_dmap)
        # rados_object() reads, mutates and writes back as separate steps, so
        # concurrent updates of one cluster must not interleave; other
        # clusters do not wait. This serializes only this mgr's updates, it is
        # not a cluster-wide lock on the RADOS object.
        with self.mgr.named_lock(f'smb-cluster-meta/{name}'):
            with clustermeta.rados_object(self.mgr, uri) as cmeta:
                cmeta.sync_ranks(rank_map, smb_dmap)

    def _ctdb_node_ip(
        self, daemon: Any, addr_src: Optional['AddressPool'] = None
    ) -> str:
        if isinstance(daemon, CephadmDaemonDeploySpec):
            ip = daemon.ip
            hostname = daemon.host or ''
        elif isinstance(daemon, DaemonDescription):
            ip = daemon.ip
            hostname = daemon.hostname or ''
        else:
            raise ValueError('unexpected deamon type: {daemon!r}')
        logger.debug('_ctdb_node_ip: ip=%r, hostname=%r', ip, hostname)
        if not ip:
            assert hostname, 'no hostname available'
            ip = self.mgr.inventory.get_addr(hostname)
        assert ip, "failed to assign ip"
        if addr_src and ip not in addr_src:
            raise ValueError(
                f'{ip} for host {hostname} does not match bind_addrs'
            )
        return ip

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: "CephadmOrchestrator",
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        if not spec:
            return []
        assert cls.TYPE == spec.service_type
        smb_spec = cast(SMBSpec, spec)
        # NOTE: to be very explicit and do a little future proofing our
        # 'dependencies' that are not the names of other services will be
        # "namespaced" using the Dep enum.
        out = []
        for ccc in smb_spec.ceph_cluster_configs or []:
            value = _hash_ceph_cluster_config(ccc)
            out.append(Dep.META(f'ceph_cluster_config.{ccc.alias}', value))
        # Add features as a dependency
        out.append(Dep.FIELD('features', ','.join(sorted(smb_spec.features or []))))

        # SMB has per-feature TLS settings rather than the generic ServiceSpec
        # TLS fields. Track the effective certificate inputs for each enabled
        # feature so certificate rotation triggers daemon reconfiguration.
        for feature, ssl_params in smb_spec.ssl_certificates.items():
            if feature not in SMB_FEATURE_SUPPORTS_SSL or not ssl_params.enabled:
                continue

            prefix = f'ssl_certificates.{feature}'
            out.append(
                Dep.FIELD(
                    f'{prefix}.certificate_source',
                    ssl_params.certificate_source or '',
                )
            )

            cert = ssl_params.ssl_cert
            key = ssl_params.ssl_key
            ca_cert = ssl_params.ssl_ca_cert

            # Keep supporting the legacy flat certificate fields used as a
            # fallback by _get_feature_certs().
            flat_attrs = cls._FEATURE_FLAT_ATTRS.get(feature)
            if flat_attrs:
                cert_attr, key_attr, ca_attr = flat_attrs
                cert = cert or getattr(smb_spec, cert_attr, None)
                key = key or getattr(smb_spec, key_attr, None)
                ca_cert = ca_cert or getattr(smb_spec, ca_attr, None)

            if cert:
                out.append(
                    Dep.FIELD(f'{prefix}.ssl_cert', utils.config_hash(cert))
                )
            if key:
                out.append(
                    Dep.FIELD(f'{prefix}.ssl_key', utils.config_hash(key))
                )
            if ca_cert:
                out.append(
                    Dep.FIELD(
                        f'{prefix}.ssl_ca_cert', utils.config_hash(ca_cert)
                    )
                )

        rgw_creds_uris = cls._lookup_rgw_creds_uris(mgr, smb_spec.cluster_id)
        out.append(Dep.FIELD('rgw_creds_uri', ','.join(rgw_creds_uris)))
        keybridge_tls_policy = cls._resolve_keybridge_tls_policy(mgr, smb_spec)
        for k, v in sorted(keybridge_tls_policy.items()):
            out.append(Dep.FIELD(f'tls_policy.{k}', v))
        return out

    def choose_next_action(
        self,
        scheduled_action: utils.Action,
        daemon_type: Optional[str],
        spec: Optional[ServiceSpec],
        curr_deps: List[str],
        last_deps: List[str],
        daemon: Optional[DaemonDescription] = None,
    ) -> utils.NextDaemonStep:
        step = super().choose_next_action(
            scheduled_action, daemon_type, spec, curr_deps, last_deps)
        if step.action is utils.Action.RECONFIG:
            sym_diff = set(curr_deps).symmetric_difference(last_deps)
            needs_redeploy_prefixes = (
                Dep.FIELD('features', ''),
                Dep.FIELD('rgw_creds_uri', ''),
                Dep.FIELD('tls_policy.', '').rstrip('='),
            )
            if any(
                d.startswith(p)
                for d in sym_diff
                for p in needs_redeploy_prefixes
            ):
                return replace(step, action=utils.Action.REDEPLOY)
        return step


Network = Union[ipaddress.IPv4Network, ipaddress.IPv6Network]


class AddressPool:
    def __init__(self, nets: Iterable[Network]) -> None:
        self._nets = set(nets)

    def __contains__(self, other: Union[str, ipaddress.IPv4Address]) -> bool:
        if isinstance(other, str):
            addr = ipaddress.ip_address(other)
        else:
            addr = other
        return any((addr in net) for net in self._nets)

    @classmethod
    def from_spec(cls, spec: SMBSpec) -> 'AddressPool':
        nets = set()
        for baddr in spec.bind_addrs or []:
            for net in baddr.as_networks():
                nets.add(net)
        return cls(nets)


def _to_conf(ext_cluster: SMBExternalCephCluster) -> str:
    return '\n'.join(
        (
            '[global]',
            f'fsid = {ext_cluster.fsid}',
            f'mon_host = {ext_cluster.mon_host}',
            '',
        )
    )


def _to_keyring(ext_cluster: SMBExternalCephCluster) -> str:
    entries = []
    if ext_cluster.user and ext_cluster.key:
        entries += [f'[{ext_cluster.user}]', f'key = {ext_cluster.key}', '']
    if ext_cluster.rgw_user and ext_cluster.rgw_key:
        entries += [f'[{ext_cluster.rgw_user}]', f'key = {ext_cluster.rgw_key}', '']
    return '\n'.join(entries)


def _hash_ceph_cluster_config(spec: SMBExternalCephCluster) -> str:
    _fields = ['alias', 'fsid', 'mon_host', 'user', 'key', 'rgw_user', 'rgw_key']
    fdg = hashlib.sha256()
    for field_name in _fields:
        value = getattr(spec, field_name, '')
        # Handle None values explicitly
        if value is None:
            value = ''
        fdg.update(value.encode())
    return f'sha256:{fdg.hexdigest()}'


class Dep(enum.Enum):
    META = 'smb+meta'  # multiple fields as a digest
    FIELD = 'smb+field'  # a single field and unmanged value

    def __call__(self, key: str, value: str) -> str:
        return f'{self.value}:{key}={value}'
