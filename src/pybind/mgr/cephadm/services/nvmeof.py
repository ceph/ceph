import errno
import logging
import json
from typing import Dict, List, cast, Optional, NamedTuple, TYPE_CHECKING, Any
from ipaddress import ip_address, IPv6Address
from dataclasses import replace

from mgr_module import HandleCommandResult
from ceph.deployment.service_spec import NvmeofServiceSpec, CertificateSource, ServiceSpec

from orchestrator import (
    OrchestratorError,
    DaemonDescription,
    DaemonDescriptionStatus,
    HostSpec,
)
from ceph.cephadm.constants import (
    NVMEOF_ENCRYPTION_KEY_CONTAINER_PATH,
    NVMEOF_ENCRYPTION_KEY_PATH_FILE,
)
from .cephadmservice import CephadmDaemonDeploySpec, CephService, DaemonDeployContext
from .service_registry import register_cephadm_service
from .. import utils
if TYPE_CHECKING:
    from ..module import CephadmOrchestrator

logger = logging.getLogger(__name__)
NVMEOF_CLIENT_CERT_LABEL = 'client'


class NvmeofTLSBundle(NamedTuple):
    server_cert: str = ''
    server_key: str = ''
    client_cert: str = ''
    client_key: str = ''
    ca_cert: str = ''


@register_cephadm_service
class NvmeofService(CephService):
    TYPE = 'nvmeof'
    PROMETHEUS_PORT = 10008

    @property
    def needs_monitoring(self) -> bool:
        return True

    @property
    def client_cert_name(self) -> str:
        return 'nvmeof_client_cert'

    @property
    def client_key_name(self) -> str:
        return 'nvmeof_client_key'

    @property
    def ca_cert_name(self) -> str:
        return 'nvmeof_root_ca_cert'

    def config(self, spec: NvmeofServiceSpec) -> None:  # type: ignore
        assert self.TYPE == spec.service_type
        # Looking at src/pybind/mgr/cephadm/services/iscsi.py
        # asserting spec.pool/spec.group might be appropriate
        if not spec.pool:
            raise OrchestratorError("pool should be in the spec")
        if spec.group is None:
            raise OrchestratorError("group should be in the spec")
        # unlike some other config funcs, if this fails we can't
        # go forward deploying the daemon and then retry later. For
        # that reason we make no attempt to catch the OrchestratorError
        # this may raise
        self.mgr._check_pool_exists(spec.pool, spec.service_name())
        self.mgr._check_pool_supports_omap(spec.pool, spec.service_name())

    @staticmethod
    def _get_tls_policy(mgr: Any) -> Dict[str, str]:
        raw = mgr.get_tls_policy() if hasattr(mgr, 'get_tls_policy') else {}
        if not isinstance(raw, dict):
            return {}
        return {k: v for k, v in raw.items() if isinstance(k, str) and isinstance(v, str)}

    @classmethod
    def _resolve_nvmeof_tls_policy(cls, mgr: Any) -> Dict[str, str]:
        policy = cls._get_tls_policy(mgr)
        keys = ('min_version', 'groups', 'ciphersuites', 'ciphers', 'sigalgs')
        return {k: policy[k] for k in keys if policy.get(k)}

    @staticmethod
    def _effective_sock_impl_options(
        spec: NvmeofServiceSpec, tls_policy: Dict[str, str]
    ) -> Optional[Dict[str, Any]]:
        """Merge SPDK SSL tls_version=13 into sock_impl_options when TLSv1.3 is required."""
        if tls_policy.get('min_version') != 'TLSv1.3':
            return spec.sock_impl_options
        if spec.sock_impl_options is None:
            return {
                'ssl': {
                    'recv_buf_size': 2097152,
                    'send_buf_size': 2097152,
                    'tls_version': 13,
                }
            }
        opts: Dict[str, Any] = {
            k: dict(v) if isinstance(v, dict) else v
            for k, v in spec.sock_impl_options.items()
        }
        ssl_opts = opts.setdefault('ssl', {})
        if isinstance(ssl_opts, dict):
            ssl_opts.setdefault('tls_version', 13)
        return opts

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: "CephadmOrchestrator",
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        if not spec:
            return []

        nvmeof_spec = cast(NvmeofServiceSpec, spec)
        deps: List[str] = []
        if nvmeof_spec.encryption_key:
            deps.append(f'encryption_key:{utils.config_hash(nvmeof_spec.encryption_key)}')
        # The declarations bind_addr reads. A gateway keeps the address it
        # was deployed with, so moving one has to reach the daemon as a
        # reconfig. `networks` is not here: the address it resolves to
        # lands on the placement, which the scheduler already compares
        # against the daemon it deployed.
        #
        # Only what is set, so a spec that declares no address at all
        # carries the deps it carried before and upgrading to this does
        # not reconfigure it. A map renders in insertion order, which a
        # reload of the spec need not repeat, so sort it: deps that differ
        # from one pass to the next reconfigure on every pass.
        if nvmeof_spec.addr:
            deps.append(f'addr: {nvmeof_spec.addr}')
        if nvmeof_spec.addr_map:
            deps.append(f'addr_map: {sorted(nvmeof_spec.addr_map.items())}')
        if nvmeof_spec.discovery_addr:
            deps.append(f'discovery_addr: {nvmeof_spec.discovery_addr}')
        if nvmeof_spec.discovery_addr_map:
            deps.append(
                f'discovery_addr_map: {sorted(nvmeof_spec.discovery_addr_map.items())}')
        tls_policy = cls._resolve_nvmeof_tls_policy(mgr)
        for k, v in sorted(tls_policy.items()):
            deps.append(f'tls_policy_{k}: {v}')
        return deps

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
            scheduled_action,
            daemon_type,
            spec,
            curr_deps,
            last_deps,
            daemon,
        )

        if step.action is utils.Action.RECONFIG:
            sym_diff = set(curr_deps).symmetric_difference(last_deps)

            if any(
                dep.startswith(('encryption_key:', 'tls_policy_'))
                for dep in sym_diff
            ):
                return replace(step, action=utils.Action.REDEPLOY)

        return step

    def configure_tls(self, spec: NvmeofServiceSpec, daemon_spec: CephadmDaemonDeploySpec) -> None:
        """
        Configure TLS and mTLS files for the NVMeoF daemon.

        - Always attaches server_cert/server_key if TLS is enabled.
        - If mTLS (enable_auth) is enabled, also attaches client_cert, client_key, and root_ca_cert.
        - Supports both cephadm-signed and user-provided certificates.
        """
        svc_name = spec.service_name()

        if not spec.ssl:
            self.mgr.log.info(f"TLS for nvmeof service {svc_name} is disabled.")
            return

        # Attach server-side certificates
        tls_creds = self.get_certificates(daemon_spec)
        daemon_spec.extra_files.update({
            'server_cert': tls_creds.cert,
            'server_key': tls_creds.key,
        })

        # If mTLS is not enabled, we're done
        if not spec.enable_auth:
            return

        tls_creds = None
        if spec.certificate_source == CertificateSource.CEPHADM_SIGNED.value:
            tls_creds = self.get_self_signed_certificates_with_label(
                spec, daemon_spec, NVMEOF_CLIENT_CERT_LABEL
            )
        elif spec.certificate_source in [CertificateSource.REFERENCE.value, CertificateSource.INLINE.value]:
            tls_creds = self.get_certificates_generic(
                svc_spec=spec,
                daemon_spec=daemon_spec,
                cert_source_attr='certificate_source',
                cert_attr='client_cert',
                cert_name=self.client_cert_name,
                key_attr='client_key',
                key_name=self.client_key_name,
                ca_cert_attr='root_ca_cert',
                ca_cert_name=self.ca_cert_name
            )

        if not (tls_creds and tls_creds.cert and tls_creds.key and tls_creds.ca_cert):
            raise OrchestratorError("mTLS is enabled, but or more of client_cert, client_key, or root_ca_cert is missing or was not set correctly.")

        daemon_spec.extra_files.update({
            'client_cert': tls_creds.cert,
            'client_key': tls_creds.key,
            'root_ca_cert': tls_creds.ca_cert,
        })

    def bind_addr(self,
                  listener: str,
                  host: str,
                  placement_addr: Optional[str],
                  addr_map: Optional[Dict[str, str]],
                  addr: Optional[str]) -> str:
        """Where a gateway's `listener` listens on `host`: the per host map,
        then the service wide address, then what the scheduler resolved for the
        placement from `networks`, and only then the address cephadm reaches
        the host at.
        """
        mapped_addr = addr_map.get(host) if addr_map else None
        host_addr = self.mgr.inventory.get_addr(host)
        chosen = mapped_addr or addr or placement_addr or host_addr
        self.mgr.log.info(f'{listener} address on {host}: {chosen}, from '
                          f'{mapped_addr=} {addr=} {placement_addr=} {host_addr=}')
        return chosen

    def prepare_create(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> CephadmDaemonDeploySpec:
        daemon_spec = deploy_ctx.daemon_spec
        spec = deploy_ctx.service_spec
        assert self.TYPE == daemon_spec.daemon_type

        spec = cast(NvmeofServiceSpec, self.mgr.spec_store[daemon_spec.service_name].spec)
        deploy_ctx.service_spec = spec
        nvmeof_gw_id = daemon_spec.daemon_id
        keyring = self.get_keyring_with_caps(self.get_auth_entity(nvmeof_gw_id),
                                             ['mon', 'profile rbd',
                                              'mgr', 'allow command "service dump"',
                                              'osd', 'profile rbd'])

        super().prepare_certificates(daemon_spec)
        self.mgr.cert_mgr.register_self_signed_cert_key_pair(spec.service_name(), NVMEOF_CLIENT_CERT_LABEL)
        self.configure_tls(spec, daemon_spec)

        tls_policy = self._resolve_nvmeof_tls_policy(self.mgr)
        eff_sock_impl_options = self._effective_sock_impl_options(spec, tls_policy)

        # TODO: check if we can force jinja2 to generate dicts with double quotes instead of using json.dumps
        transport_tcp_options = json.dumps(spec.transport_tcp_options) if spec.transport_tcp_options else None
        iobuf_options = json.dumps(spec.iobuf_options) if spec.iobuf_options else None
        sock_impl_options = json.dumps(eff_sock_impl_options) if eff_sock_impl_options else None
        name = f'{utils.name_to_config_section(self.TYPE)}.{nvmeof_gw_id}'
        rados_id = name[len('client.'):] if name.startswith('client.') else name

        addr = self.bind_addr('gateway', daemon_spec.host, daemon_spec.ip,
                              spec.addr_map, spec.addr)
        discovery_addr = self.bind_addr('discovery', daemon_spec.host, daemon_spec.ip,
                                        spec.discovery_addr_map, spec.discovery_addr)
        encryption_key_path = self._get_encryption_key_path(spec)
        context = {
            'spec': spec,
            'name': name,
            'addr': addr,
            'discovery_addr': discovery_addr,
            'port': spec.port,
            'spdk_log_level': '',
            'rpc_socket_dir': '/var/tmp/',
            'rpc_socket_name': 'spdk.sock',
            'transport_tcp_options': transport_tcp_options,
            'iobuf_options': iobuf_options,
            'sock_impl_options': sock_impl_options,
            'rados_id': rados_id,
            'encryption_key_path': encryption_key_path,
        }
        gw_conf = self.mgr.template.render('services/nvmeof/ceph-nvmeof.conf.j2', context)

        daemon_spec.keyring = keyring
        daemon_spec.extra_files.update({'ceph-nvmeof.conf': gw_conf})

        # Indicate to the daemon whether to utilize huge pages
        if spec.spdk_mem_size:
            daemon_spec.extra_files['spdk_mem_size'] = str(spec.spdk_mem_size)
        elif spec.spdk_huge_pages:
            try:
                huge_pages_value = int(spec.spdk_huge_pages)
                daemon_spec.extra_files['spdk_huge_pages'] = str(huge_pages_value)
            except ValueError:
                logger.error(f"Invalid value for SPDK huge pages: {spec.spdk_huge_pages}")

        # Enable DSA probing
        if spec.enable_dsa_acceleration:
            daemon_spec.extra_files['enable_dsa_acceleration'] = str(spec.enable_dsa_acceleration)

        if spec.encryption_key:
            daemon_spec.extra_files['encryption_key'] = spec.encryption_key

        if spec.enable_encryption and spec.encryption_key_path:
            daemon_spec.extra_files[NVMEOF_ENCRYPTION_KEY_PATH_FILE] = spec.encryption_key_path

        daemon_spec.final_config, _ = self.generate_config(deploy_ctx)
        if tls_policy:
            daemon_spec.final_config['tls_policy'] = tls_policy
        daemon_spec.deps = self.get_dependencies(self.mgr, spec, daemon_spec.daemon_type)
        return daemon_spec

    def daemon_check_post(self, daemon_descrs: List[DaemonDescription]) -> None:
        """ Overrides the daemon_check_post to add nvmeof gateways safely
        """
        self.mgr.log.info(f"nvmeof daemon_check_post {daemon_descrs}")
        for dd in daemon_descrs:
            spec = cast(NvmeofServiceSpec,
                        self.mgr.spec_store.all_specs.get(dd.service_name(), None))
            if not spec:
                self.mgr.log.error(f'Failed to find spec for {dd.name()}')
                return
            pool = spec.pool
            group = spec.group
            # Notify monitor about this gateway creation
            cmd = {
                'prefix': 'nvme-gw create',
                'id': f'{utils.name_to_config_section("nvmeof")}.{dd.daemon_id}',
                'group': group,
                'pool': pool
            }
            self.mgr.log.info(f"create gateway: monitor command {cmd}")
            _, _, err = self.mgr.mon_command(cmd)
            if err:
                err_msg = (f"Unable to send monitor command {cmd}, error {err}")
                logger.error(err_msg)
                raise OrchestratorError(err_msg)
        super().daemon_check_post(daemon_descrs)

    def config_dashboard(self, daemon_descrs: List[DaemonDescription]) -> None:
        def get_set_cmd_dicts(out: str) -> List[dict]:

            try:
                gateways = json.loads(out).get('gateways', [])
            except json.decoder.JSONDecodeError as e:
                logger.error(f'Error while trying to parse gateways JSON: {e}')
                return []

            cmd_dicts = []
            for dd in daemon_descrs:
                spec = cast(NvmeofServiceSpec,
                            self.mgr.spec_store.all_specs.get(dd.service_name(), None))
                service_name = dd.service_name()
                if dd.hostname is None:
                    err_msg = ('Trying to config_dashboard nvmeof but no hostname is defined')
                    logger.error(err_msg)
                    raise OrchestratorError(err_msg)

                if not spec:
                    logger.warning(f'No ServiceSpec found for {service_name}')
                    continue

                # Register where the gateway listens, not where cephadm reaches
                # the host, or the mgr dials an address nothing is bound to.
                ip = utils.resolve_ip(
                    self.bind_addr('gateway', dd.hostname, dd.ip,
                                   spec.addr_map, spec.addr))
                if ip_address(ip).is_unspecified:
                    # a wildcard listener takes in every interface and so names
                    # none of them. The host address is one it answers on, and
                    # the mgr already reaches the host there.
                    ip = utils.resolve_ip(self.mgr.inventory.get_addr(dd.hostname))
                if type(ip_address(ip)) is IPv6Address:
                    ip = f'[{ip}]'
                service_url = '{}:{}'.format(ip, spec.port or '5500')
                gw = gateways.get(dd.hostname)
                if not gw or gw['service_url'] != service_url:
                    logger.info(f'Adding NVMeoF gateway {service_url} to Dashboard')
                    cmd_dicts.append({
                        'prefix': 'dashboard nvmeof-gateway-add',
                        'inbuf': service_url,
                        'name': service_name,
                        'group': spec.group if spec.group else '',
                        'daemon_name': dd.name()
                    })
            return cmd_dicts

        self._check_and_set_dashboard(
            service_name='nvmeof',
            get_cmd='dashboard nvmeof-gateway-list',
            get_set_cmd_dicts=get_set_cmd_dicts
        )

    def ok_to_stop(
        self,
        daemon_ids: List[str],
        force: bool = False,
        known: Optional[List[str]] = None,
    ) -> HandleCommandResult:
        daemon_ids_set = set(daemon_ids)
        daemons = [
            daemon
            for daemon in self.mgr.cache.get_daemons_by_type(self.TYPE)
            if daemon.daemon_id in daemon_ids_set
        ]

        if len(daemons) != len(daemon_ids_set):
            found = {daemon.daemon_id for daemon in daemons}
            missing = daemon_ids_set - found
            return HandleCommandResult(
                -errno.EINVAL,
                '',
                f'Unable to find nvmeof daemon(s): {sorted(missing)}',
            )

        groups: List[tuple[str, str]] = []
        seen_groups: set[tuple[str, str]] = set()

        for daemon in daemons:
            spec = self._get_gateway_spec(daemon)
            if not spec:
                return HandleCommandResult(
                    -errno.EINVAL,
                    '',
                    f'Unable to find service spec for {daemon.service_name()}',
                )

            gateway_group = (spec.pool, spec.group)
            if gateway_group in seen_groups:
                return HandleCommandResult(
                    -errno.EBUSY,
                    '',
                    f'It is not safe to stop more than one nvmeof gateway '
                    f'from pool {spec.pool}, group {spec.group} at the same time',
                )

            seen_groups.add(gateway_group)
            groups.append(gateway_group)

        for pool, group_name in groups:
            result, _ = self._mon_ok_to_stop(pool, group_name)
            if result.retval:
                return result

        names = [f'{self.TYPE}.{daemon_id}' for daemon_id in daemon_ids]
        return HandleCommandResult(
            0,
            f'It is safe to stop {names}',
            '',
        )

    def ok_to_redeploy(
        self,
        daemon: DaemonDescription,
        already_redeployed_groups: set[tuple[str, str]],
        force: bool = False,
    ) -> tuple[
        HandleCommandResult,
        Optional[tuple[str, str]],
        bool,
        bool,
    ]:
        if daemon.daemon_id is None:
            return (
                HandleCommandResult(
                    -errno.EINVAL,
                    '',
                    'Unable to redeploy NVMe-oF daemon without a daemon id',
                ),
                None,
                False,
                False,
            )

        spec = self._get_gateway_spec(daemon)
        if not spec:
            return (
                HandleCommandResult(
                    -errno.EINVAL,
                    '',
                    f'Unable to find NVMe-oF service spec for {daemon.name()}',
                ),
                None,
                False,
                False,
            )

        group = (spec.pool, spec.group)

        if group in already_redeployed_groups:
            return (
                HandleCommandResult(
                    -errno.EBUSY,
                    '',
                    f'Another gateway from pool {spec.pool}, group {spec.group} '
                    f'was already redeployed in this serve iteration',
                ),
                group,
                False,
                True,
            )

        if force or daemon.status != DaemonDescriptionStatus.running:
            return HandleCommandResult(0, '', ''), group, False, False

        result, gateway_disabled = self.check_and_disable_gateway(daemon)

        retry_soon = result.retval in (-errno.EBUSY, -errno.EINVAL)

        return (
            result,
            group,
            gateway_disabled if not result.retval else False,
            retry_soon,
        )

    def _gateway_id(self, daemon: DaemonDescription) -> str:
        assert daemon.daemon_id is not None
        return f'{utils.name_to_config_section(self.TYPE)}.{daemon.daemon_id}'

    def _get_gateway_spec(
        self,
        daemon: DaemonDescription,
    ) -> Optional[NvmeofServiceSpec]:
        spec = self.mgr.spec_store.all_specs.get(daemon.service_name())
        return cast(Optional[NvmeofServiceSpec], spec)

    def _mon_ok_to_stop(
        self,
        pool: str,
        group: str,
        gw_id: Optional[str] = None,
    ) -> tuple[HandleCommandResult, bool]:
        cmd: dict[str, Any] = {
            'prefix': 'nvme-gw ok-to-stop',
            'pool': pool,
            'group': group,
        }

        if gw_id is not None:
            cmd['id'] = gw_id
            cmd['disable-if-ok'] = True

        ret, out, err = self.mgr.mon_command(cmd)

        if ret == -errno.ENOENT:
            logger.info(
                'NVMe-oF gateway for pool %s, group %s is not known to MON; '
                'treating it as safe to stop',
                pool,
                group,
            )
            return HandleCommandResult(0, '', ''), False

        if ret == -errno.EALREADY and gw_id is not None:
            logger.info(
                'NVMe-oF gateway %s is already administratively disabled; '
                'proceeding without re-enabling it after the daemon action',
                gw_id,
            )
            return HandleCommandResult(0, out, ''), False

        if ret:
            return HandleCommandResult(ret, out, err), False

        # With id + disable-if-ok=true, a successful command means
        # MON also administratively disabled the gateway.
        return HandleCommandResult(0, out, ''), gw_id is not None

    def check_and_disable_gateway(
        self,
        daemon: DaemonDescription,
    ) -> tuple[HandleCommandResult, bool]:
        if daemon.daemon_id is None:
            return (
                HandleCommandResult(
                    -errno.EINVAL,
                    '',
                    'Unable to check NVMe-oF gateway without a daemon id',
                ),
                False,
            )

        spec = self._get_gateway_spec(daemon)
        if not spec:
            return (
                HandleCommandResult(
                    -errno.EINVAL,
                    '',
                    f'Unable to find NVMe-oF service spec for {daemon.name()}',
                ),
                False,
            )

        return self._mon_ok_to_stop(
            spec.pool,
            spec.group,
            gw_id=self._gateway_id(daemon),
        )

    def enable_gateway(
        self,
        daemon: DaemonDescription,
    ) -> HandleCommandResult:
        if daemon.daemon_id is None:
            return HandleCommandResult(
                -errno.EINVAL,
                '',
                'Unable to enable NVMe-oF gateway without a daemon id',
            )

        spec = self._get_gateway_spec(daemon)
        if not spec:
            return HandleCommandResult(
                -errno.EINVAL,
                '',
                f'Unable to find NVMe-oF service spec for {daemon.name()}',
            )

        gw_id = self._gateway_id(daemon)
        ret, out, err = self.mgr.mon_command({
            'prefix': 'nvme-gw enable',
            'id': gw_id,
            'pool': spec.pool,
            'group': spec.group,
        })

        if not ret:
            logger.info(
                'Enabled NVMe-oF gateway %s after daemon action',
                gw_id,
            )

        return HandleCommandResult(ret, out, err if ret else '')

    def ignore_possible_stray(
        self, service_type: str, daemon_id: str, name: str
    ) -> bool:
        if service_type == 'nvmeof':
            return False
        # Some newer versions of nvmeof will register with the cluster
        # with a name that does not include the pool or group name
        # getting us from "nvmeof.<pool>.<group>.<hostname>.<6-random-chars>"
        # to "nvmeof.<hostname>.<6-random-chars>"
        #
        # This isn't a perfect solution, but we're assuming here if the
        # random chars at the end of the daemon name match a daemon
        # we know, it's likely not a stray
        try:
            random_chars = daemon_id.split('.')[-1]
        except ValueError:
            logger.debug('got nvmeof daemon id: "%s" with no dots', daemon_id)
            return False
        for nvmeof_daemon in self.mgr.cache.get_daemons_by_type('nvmeof'):
            if nvmeof_daemon.name().endswith(random_chars):
                logger.debug('ignoring possibly stray nvmeof daemon: %s', name)
                return True
        return False

    def post_remove(self, daemon: DaemonDescription, is_failed_deploy: bool) -> None:
        """
        Called after the daemon is removed.
        """
        # to clean the keyring up
        assert daemon.hostname

        super().post_remove(daemon, is_failed_deploy=is_failed_deploy)
        service_name = daemon.service_name()
        daemon_name = daemon.name()

        # remove config for dashboard nvmeof gateways if any
        ret, _, err = self.mgr.mon_command({
            'prefix': 'dashboard nvmeof-gateway-rm',
            'name': service_name,
            'daemon_name': daemon_name
        })
        if not ret:
            logger.info(f'{daemon_name} removed from nvmeof gateways dashboard config')

        spec = cast(NvmeofServiceSpec,
                    self.mgr.spec_store.all_specs.get(daemon.service_name(), None))
        if not spec:
            self.mgr.log.error(f'Failed to find spec for {daemon_name}')
            return
        pool = spec.pool
        group = spec.group

        # Notify monitor about this gateway deletion
        cmd = {
            'prefix': 'nvme-gw delete',
            'id': f'{utils.name_to_config_section("nvmeof")}.{daemon.daemon_id}',
            'group': group,
            'pool': pool
        }
        self.mgr.log.info(f"delete gateway: monitor command {cmd}")
        _, _, err = self.mgr.mon_command(cmd)
        if err:
            self.mgr.log.error(f"Unable to send monitor command {cmd}, error {err}")

        self.mgr.cert_mgr.rm_self_signed_cert_key_pair(service_name, daemon.hostname, label=NVMEOF_CLIENT_CERT_LABEL)
        if spec.enable_auth and spec.certificate_source == CertificateSource.INLINE.value:
            for entry in [self.client_cert_name, self.client_key_name, self.ca_cert_name]:
                if 'cert' in entry:
                    self.mgr.cert_mgr.rm_cert(entry, spec.service_name(), daemon.hostname)
                elif 'key' in entry:
                    self.mgr.cert_mgr.rm_key(entry, spec.service_name(), daemon.hostname)

    def get_blocking_daemon_hosts(self, service_name: str) -> List[HostSpec]:
        # we should not deploy nvmeof daemons on hosts that already have nvmeof daemons
        spec = cast(NvmeofServiceSpec, self.mgr.spec_store[service_name].spec)
        blocking_daemons: List[DaemonDescription] = []
        other_nvmeof_services = [
            nspec for nspec in self.mgr.spec_store.get_specs_by_type('nvmeof').values()
            if nspec.service_name() != spec.service_name()
        ]
        for other_nvmeof_service in other_nvmeof_services:
            blocking_daemons += self.mgr.cache.get_daemons_by_service(other_nvmeof_service.service_name())
        blocking_daemon_hosts = [
            HostSpec(hostname=blocking_daemon.hostname)
            for blocking_daemon in blocking_daemons if blocking_daemon.hostname is not None
        ]
        return blocking_daemon_hosts

    def _get_daemon_hostname(self, service_name: str, daemon_name: str) -> Optional[str]:
        """
        Resolve a deterministic host for a service when HOST-scoped objects are needed.
        Picks the first RUNNING daemon host from the orchestrator cache.
        Returns None if none found.
        """
        try:
            dds = self.mgr.cache.get_daemons_by_service(service_name)
        except Exception:
            return None

        for dd in dds:
            # dd.hostname is the short host name used for HOST-scoped certmgr objects
            if dd.name() == daemon_name:
                return dd.hostname

        return None

    def get_nvmeof_tls_bundle(self, service_name: str, daemon_name: str) -> Optional[NvmeofTLSBundle]:
        """
        Deterministic NVMeoF TLS bundle retrieval based on the NVMeoF spec's certificate_source.

        - INLINE: read from spec fields (ssl_cert/ssl_key[/client_cert/client_key/root_ca_cert]).
        - REFERENCE: read from certmgr store objects (nvmeof_* names).
        - CEPHADM_SIGNED: read from cephadm-signed objects (self_signed_* names) + certmgr root CA.

        """
        spec = cast(NvmeofServiceSpec, self.mgr.spec_store.all_specs.get(service_name, None))
        if spec is None:
            return None

        # NVMeoF TLS may be disabled at spec level
        if not getattr(spec, 'ssl', False):
            return NvmeofTLSBundle()

        cert_source = getattr(spec, 'certificate_source', None)
        valid_sources = [source.value for source in CertificateSource]
        if cert_source not in valid_sources:
            # Unknown / unset certificate_source
            logger.error(f"Found unknown/invalid certificate_source='{cert_source}' for service '{service_name}'")
            return None

        server_cert = ''
        server_key = ''
        client_cert = ''
        client_key = ''
        ca_cert = ''
        cert_mgr = self.mgr.cert_mgr
        enable_mtls = getattr(spec, 'enable_auth', False)

        # -------- INLINE --------
        if cert_source == CertificateSource.INLINE.value:
            server_cert = getattr(spec, 'server_cert', None) or getattr(spec, 'ssl_cert', '') or ''
            server_key = getattr(spec, 'server_key', None) or getattr(spec, 'ssl_key', '') or ''
            ca_cert = getattr(spec, 'root_ca_cert', '') or ''
            if enable_mtls:
                client_cert = getattr(spec, 'client_cert', '') or ''
                client_key = getattr(spec, 'client_key', '') or ''

        # -------- REFERENCE --------
        elif cert_source == CertificateSource.REFERENCE.value:
            server_cert = cert_mgr.get_cert(self.cert_name, service_name=service_name) or ''
            server_key = cert_mgr.get_key(self.key_name, service_name=service_name) or ''
            ca_cert = cert_mgr.get_cert(self.ca_cert_name, service_name=service_name) or ''
            if enable_mtls:
                client_cert = cert_mgr.get_cert(self.client_cert_name, service_name=service_name) or ''
                client_key = cert_mgr.get_key(self.client_key_name, service_name=service_name) or ''

        # -------- CEPHADM_SIGNED --------
        elif cert_source == CertificateSource.CEPHADM_SIGNED.value:
            hostname = self._get_daemon_hostname(service_name, daemon_name)
            if not hostname:
                logger.error(f"certificate_source=cephadm-signed for '{service_name}' but no hostname could be resolved")
                return None

            server_creds = cert_mgr.get_self_signed_tls_credentials(service_name, hostname)
            server_cert = server_creds.cert
            server_key = server_creds.key
            ca_cert = server_creds.ca_cert or ''
            if enable_mtls:
                client_creds = cert_mgr.get_self_signed_tls_credentials(service_name, hostname, NVMEOF_CLIENT_CERT_LABEL)
                client_cert = client_creds.cert
                client_key = client_creds.key

        # -------- Build bundle --------
        # Return bundle with client creds only if mTLS is enabled
        if enable_mtls:
            return NvmeofTLSBundle(
                client_cert=client_cert,
                client_key=client_key,
                server_cert=server_cert,
                server_key=server_key,
                ca_cert=ca_cert
            )
        else:
            return NvmeofTLSBundle(
                server_cert=server_cert,
                server_key=server_key,
                ca_cert=ca_cert
            )

    def _get_encryption_key_path(self, spec: NvmeofServiceSpec) -> Optional[str]:
        if spec.encryption_key_path or spec.encryption_key:
            return NVMEOF_ENCRYPTION_KEY_CONTAINER_PATH

        return None
