import ipaddress
import logging
import random
import string
from typing import List, Dict, Any, Tuple, cast, Optional, TYPE_CHECKING

from ceph.deployment.service_spec import ServiceSpec, IngressSpec, MgmtGatewaySpec, MonitorCertSource
from ceph.deployment.utils import is_ipv6
from mgr_util import build_url
from cephadm import utils
from orchestrator import OrchestratorError, DaemonDescription, DaemonDescriptionStatus
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, CephService, DaemonDeployContext
from .service_registry import register_cephadm_service
from cephadm.tlsobject_types import TLSCredentials
from cephadm.schedule import get_placement_hosts

if TYPE_CHECKING:
    from ..module import CephadmOrchestrator

logger = logging.getLogger(__name__)

# keepalived's backend health check: fail on HTTP errors too (curl exits 0
# on them otherwise) and never hang the check
HEALTH_CHECK_CURL = '/usr/bin/curl -fs --connect-timeout 2 --max-time 3'

# A dependency diff confined to these prefixes is a log-only change for haproxy.
HAPROXY_LOG_DEP_PREFIXES = ('haproxy_log_target:', 'haproxy_log_level:')


@register_cephadm_service
class IngressService(CephService):
    TYPE = 'ingress'
    MAX_KEEPALIVED_PASS_LEN = 8

    @property
    def needs_monitoring(self) -> bool:
        return True

    @property
    def haproxy_stats_cert_name(self) -> str:
        return 'haproxy_monitor_ssl_cert'

    @property
    def haproxy_stats_key_name(self) -> str:
        return 'haproxy_monitor_ssl_key'

    @classmethod
    def _include_tls_dependencies(
        cls,
        spec: Optional[ServiceSpec],
        daemon_type: Optional[str] = None,
    ) -> bool:
        return (
            daemon_type == 'haproxy'
            and super()._include_tls_dependencies(spec, daemon_type)
        )

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: "CephadmOrchestrator",
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        if daemon_type == 'haproxy':
            return IngressService.get_haproxy_dependencies(mgr, spec)
        elif daemon_type == 'keepalived':
            return IngressService.get_keepalived_dependencies(mgr, spec)
        return []

    def primary_daemon_type(self, spec: Optional[ServiceSpec] = None) -> str:
        if spec:
            ispec = cast(IngressSpec, spec)
            # in keepalive only setups, we are only deploying keepalived,
            # so that should be marked as the primary daemon type. Otherwise,
            # we consider haproxy to be the primary.
            if hasattr(spec, 'keepalive_only') and ispec.keepalive_only:
                return 'keepalived'
        return 'haproxy'

    def per_host_daemon_type(self, spec: Optional[ServiceSpec] = None) -> Optional[str]:
        if spec:
            ispec = cast(IngressSpec, spec)
            # if we are using "keepalive_only" mode on this ingress service
            # we are only deploying keepalived daemons, so there should
            # only be a primary daemon type and the per host daemon type
            # should be empty
            if hasattr(spec, 'keepalive_only') and ispec.keepalive_only:
                return None
        return 'keepalived'

    def prepare_create(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> CephadmDaemonDeploySpec:
        daemon_spec = deploy_ctx.daemon_spec
        super().prepare_create(deploy_ctx)
        if daemon_spec.daemon_type == 'haproxy':
            return self.haproxy_prepare_create(daemon_spec)
        if daemon_spec.daemon_type == 'keepalived':
            return self.keepalived_prepare_create(daemon_spec)
        assert False, "unexpected daemon type"

    def generate_config(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> Tuple[Dict[str, Any], List[str]]:
        daemon_spec = deploy_ctx.daemon_spec
        if daemon_spec.daemon_type == 'haproxy':
            return self.haproxy_generate_config(daemon_spec)
        else:
            return self.keepalived_generate_config(daemon_spec)
        assert False, "unexpected daemon type"

    def _get_or_generate_password(self, pw_key: str, from_spec: Optional[str]) -> str:
        """The password stored under `pw_key`, generated and saved if missing.

        Runs for every daemon of the service, concurrently, so the whole
        get-then-set sequence is held under the key's lock: without it two
        daemons of one service can generate different passwords.
        """
        with self.mgr.named_lock(pw_key):
            if from_spec:
                # the spec wins, drop any previously generated password
                if self.mgr.get_store(pw_key) is not None:
                    self.mgr.set_store(pw_key, None)
                return from_spec
            password = self.mgr.get_store(pw_key)
            if password is None:
                password = ''.join(random.choice(string.ascii_lowercase)
                                   for _ in range(self.MAX_KEEPALIVED_PASS_LEN))
                self.mgr.set_store(pw_key, password)
            return password

    def haproxy_prepare_create(
            self,
            daemon_spec: CephadmDaemonDeploySpec,
    ) -> CephadmDaemonDeploySpec:
        assert daemon_spec.daemon_type == 'haproxy'

        daemon_id = daemon_spec.daemon_id
        host = daemon_spec.host
        spec = cast(IngressSpec, self.mgr.spec_store[daemon_spec.service_name].spec)

        logger.debug('prepare_create haproxy.%s on host %s with spec %s' % (
            daemon_id, host, spec))

        daemon_spec.final_config, daemon_spec.deps = self.haproxy_generate_config(daemon_spec)

        return daemon_spec

    @staticmethod
    def _get_tls_policy(mgr: Any) -> Dict[str, str]:
        raw = mgr.get_tls_policy() if hasattr(mgr, 'get_tls_policy') else {}
        if not isinstance(raw, dict):
            return {}
        return {k: v for k, v in raw.items() if isinstance(k, str) and isinstance(v, str)}

    @staticmethod
    def _get_haproxy_mode(ingress_spec: IngressSpec, backend_spec: ServiceSpec) -> str:
        if backend_spec.service_type == 'nfs':
            return 'tcp'
        return 'tcp' if ingress_spec.use_tcp_mode_over_rgw else 'http'

    @classmethod
    def _resolve_haproxy_tls(
        cls,
        mgr: Any,
        ingress_spec: IngressSpec,
        backend_spec: ServiceSpec,
        mode: str,
    ) -> Dict[str, str]:
        frontend_tls = bool(ingress_spec.ssl or ingress_spec.ssl_cert or ingress_spec.monitor_ssl)
        backend_tls = bool(mode == 'http' and getattr(backend_spec, 'ssl', False))
        tls_policy = cls._get_tls_policy(mgr) if (frontend_tls or backend_tls) else {}

        resolved: Dict[str, str] = {
            'ssl_dh_param': '',
            'bind_ciphers': '',
            'bind_ciphersuites': '',
            'bind_curves': '',
            'bind_sigalgs': '',
            'bind_options': '',
            'server_ciphers': '',
            'server_ciphersuites': '',
            'server_curves': '',
            'server_sigalgs': '',
            'server_options': '',
        }

        if frontend_tls:
            if ingress_spec.ssl_dh_param:
                resolved['ssl_dh_param'] = str(ingress_spec.ssl_dh_param)
            resolved['bind_ciphers'] = (
                ':'.join(ingress_spec.ssl_ciphers)
                if ingress_spec.ssl_ciphers
                else tls_policy.get('ciphers', '')
            )
            resolved['bind_ciphersuites'] = (
                ':'.join(ingress_spec.ssl_ciphersuites)
                if ingress_spec.ssl_ciphersuites
                else tls_policy.get('ciphersuites', '')
            )
            resolved['bind_curves'] = (
                ':'.join(ingress_spec.ssl_curves)
                if ingress_spec.ssl_curves
                else tls_policy.get('groups', '')
            )
            resolved['bind_sigalgs'] = (
                ':'.join(ingress_spec.ssl_sigalgs)
                if ingress_spec.ssl_sigalgs
                else tls_policy.get('sigalgs', '')
            )
            bind_opts = list(ingress_spec.ssl_options) if ingress_spec.ssl_options else []
            eff_min_ver = ingress_spec.ssl_min_ver or tls_policy.get('min_version', '')
            if eff_min_ver and 'ssl-min-ver' not in bind_opts:
                bind_opts.extend(['ssl-min-ver', eff_min_ver])
            resolved['bind_options'] = ' '.join(bind_opts)

        if backend_tls:
            resolved['server_ciphers'] = tls_policy.get('ciphers', '')
            resolved['server_ciphersuites'] = tls_policy.get('ciphersuites', '')
            resolved['server_curves'] = tls_policy.get('groups', '')
            resolved['server_sigalgs'] = tls_policy.get('sigalgs', '')
            min_ver = tls_policy.get('min_version', '')
            if min_ver:
                resolved['server_options'] = f'ssl-min-ver {min_ver}'

        return resolved

    @staticmethod
    def get_haproxy_dependencies(mgr: "CephadmOrchestrator", spec: Optional[ServiceSpec]) -> List[str]:
        # because cephadm creates new daemon instances whenever
        # port or ip changes, identifying daemons by name is
        # sufficient to detect changes.
        if not spec:
            return []

        ingress_spec = cast(IngressSpec, spec)
        assert ingress_spec.backend_service
        daemons = mgr.cache.get_daemons_by_service(ingress_spec.backend_service)
        deps = [d.name() for d in daemons]
        backend_spec = mgr.spec_store[ingress_spec.backend_service].spec
        if backend_spec.service_type == 'nfs':
            hosts = get_placement_hosts(spec, mgr.cache.get_schedulable_hosts(), mgr.cache.get_draining_hosts())
            deps.append(f'placement_hosts:{",".join(sorted(h.hostname for h in hosts))}')

        if ingress_spec.monitor_ssl:
            deps.append(f'monitor_cert_source: {ingress_spec.monitor_cert_source}')
            if (
                ingress_spec.monitor_cert_source != MonitorCertSource.REUSE_SERVICE_CERT.value
                and ingress_spec.monitor_ssl_cert
                and ingress_spec.monitor_ssl_key
            ):
                deps.append(
                    f'monitor_ssl_cert: {utils.config_hash(ingress_spec.monitor_ssl_cert)}'
                )
                deps.append(
                    f'monitor_ssl_key: {utils.config_hash(ingress_spec.monitor_ssl_key)}'
                )

        # A changed spec or an upgrade reconfigures the daemon
        # with new log config without a manual redeploy.
        deps.append(f'haproxy_log_target: {ingress_spec.haproxy_log_target}')
        deps.append(f'haproxy_log_level: {ingress_spec.haproxy_log_level}')

        mode = IngressService._get_haproxy_mode(ingress_spec, backend_spec)
        haproxy_tls = IngressService._resolve_haproxy_tls(mgr, ingress_spec, backend_spec, mode)
        for key, val in haproxy_tls.items():
            if val:
                deps.append(f'haproxy_tls_{key}: {val}')

        return sorted(deps)

    def haproxy_generate_config(
            self,
            daemon_spec: CephadmDaemonDeploySpec,
    ) -> Tuple[Dict[str, Any], List[str]]:
        spec = cast(IngressSpec, self.mgr.spec_store[daemon_spec.service_name].spec)
        assert spec.backend_service
        if spec.backend_service not in self.mgr.spec_store:
            raise RuntimeError(
                f'{spec.service_name()} backend service {spec.backend_service} does not exist')
        backend_spec = self.mgr.spec_store[spec.backend_service].spec
        daemons = self.mgr.cache.get_daemons_by_service(spec.backend_service)

        password = self._get_or_generate_password(
            f'{spec.service_name()}/monitor_password', spec.monitor_password)

        peer_hosts = {}
        if backend_spec.service_type == 'nfs':
            mode = 'tcp'
            # we need to get the nfs daemon with the highest rank_generation for
            # each rank we are currently deploying for the haproxy config
            # for example if we had three (rank, rank_generation) pairs of
            # (0, 0), (0, 1), (1, 0) we would want the nfs daemon corresponding
            # to (0, 1) and (1, 0) because those are the two with the highest
            # rank_generation for the existing ranks (0 and 1, with the highest
            # rank_generation for rank 0 being 1 and highest rank_generation for
            # rank 1 being 0)
            ranked_daemons = [d for d in daemons if (d.rank is not None and d.rank_generation is not None)]
            by_rank: Dict[int, DaemonDescription] = {}
            for d in ranked_daemons:
                # It doesn't seem like mypy can figure out that rank
                # and rank_generation for both the daemon we're looping on
                # and all those in by_rank cannot be None due to the filtering
                # when creating the ranked_daemons list, which is why these
                # seemingly unnecessary assertions are here.
                assert d.rank is not None
                if d.rank not in by_rank:
                    by_rank[d.rank] = d
                else:
                    same_rank_nfs = by_rank[d.rank]
                    assert d.rank_generation is not None
                    assert same_rank_nfs.rank_generation is not None
                    # if we have multiple of the same rank. take the one
                    # with the highesr rank generation
                    if d.rank_generation > same_rank_nfs.rank_generation:
                        by_rank[d.rank] = d
            servers = []

            # try to establish how many ranks we *should* have
            num_ranks = backend_spec.placement.count
            if not num_ranks:
                num_ranks = 1 + max(by_rank.keys())

            for rank in range(num_ranks):
                if rank in by_rank:
                    d = by_rank[rank]
                    assert d.ports
                    servers.append({
                        'name': f"{spec.backend_service}.{rank}",
                        'ip': d.ip or utils.resolve_ip(self.mgr.inventory.get_addr(str(d.hostname))),
                        'port': d.ports[0],
                    })
                else:
                    # offline/missing server; leave rank in place
                    servers.append({
                        'name': f"{spec.backend_service}.{rank}",
                        'ip': '0.0.0.0',
                        'port': 0,
                    })
            # Get peer hosts for haproxy active-active configuration using placement hosts
            hosts = get_placement_hosts(
                spec,
                self.mgr.cache.get_schedulable_hosts(),
                self.mgr.cache.get_draining_hosts()
            )
            if hosts:
                for host in hosts:
                    peer_ip = self.mgr.inventory.get_addr(host.hostname)
                    peer_hosts[host.hostname] = peer_ip
                logger.debug(f"HAProxy peer hosts for {spec.service_name()}: {peer_hosts}")

        else:
            mode = 'tcp' if spec.use_tcp_mode_over_rgw else 'http'
            servers = [
                {
                    'name': d.name(),
                    'ip': d.ip or utils.resolve_ip(self.mgr.inventory.get_addr(str(d.hostname))),
                    'port': d.ports[0],
                } for d in daemons if d.ports
            ]

        host_ip = daemon_spec.ip or self.mgr.inventory.get_addr(daemon_spec.host)
        server_opts = []
        if spec.enable_haproxy_protocol:
            server_opts.append("send-proxy-v2")
        logger.debug("enabled default server opts: %r", server_opts)
        ip = '[::]' if spec.virtual_ips_list else str(spec.virtual_ip).split('/')[0] or daemon_spec.ip or '[::]'
        v4v6_flag = "v4v6" if ip == "[::]" else ""

        frontend_port = daemon_spec.ports[0] if daemon_spec.ports else spec.frontend_port
        if ip != '[::]' and frontend_port:
            daemon_spec.port_ips = {str(frontend_port): ip}

        monitor_ip, monitor_port = self.get_monitoring_details(daemon_spec.service_name, daemon_spec.host)
        if monitor_ip:
            monitor_ips = [monitor_ip]
            daemon_spec.port_ips.update({str(monitor_port): monitor_ip})
        else:
            monitor_ips = [ip, host_ip]

        if spec.virtual_ips_list:
            cert_ips = [str(v).split('/')[0] for v in spec.virtual_ips_list if v]
        elif ip and ip != '[::]':
            cert_ips = [ip]
        else:
            cert_ips = [host_ip]
        monitor_ssl_file = None
        if spec.monitor_ssl:
            if spec.monitor_cert_source == MonitorCertSource.REUSE_SERVICE_CERT.value:
                monitor_ssl_file = 'haproxy.pem'
                for mip in monitor_ips:
                    if mip and mip not in cert_ips:
                        cert_ips.append(mip)
            else:
                monitor_ssl_file = 'stats_haproxy.pem'

        haproxy_tls = self._resolve_haproxy_tls(self.mgr, spec, backend_spec, mode)

        haproxy_conf = self.mgr.template.render(
            'services/ingress/haproxy.cfg.j2',
            {
                'spec': spec,
                'backend_spec': backend_spec,
                'mode': mode,
                'servers': servers,
                'user': spec.monitor_user or 'admin',
                'password': password,
                'ip': ip,
                'monitor_ips': monitor_ips,
                'frontend_port': frontend_port,
                'monitor_port': spec.monitor_port,
                'default_server_opts': server_opts,
                'health_check_interval': spec.health_check_interval or ('30s' if backend_spec.service_type == 'nfs' else '2s'),
                'v4v6_flag': v4v6_flag,
                'monitor_ssl_file': monitor_ssl_file,
                'peer_hosts': peer_hosts,
                'is_ipv6': is_ipv6(ip),
                'haproxy_tls': haproxy_tls,
            }
        )
        config_files = {
            'files': {
                "haproxy.cfg": haproxy_conf,
            }
        }

        if spec.ssl:
            tls_pair = self.get_certificates(daemon_spec, ips=cert_ips)
            combined_pem = tls_pair.cert + '\n' + tls_pair.key
            config_files['files']['haproxy.pem'] = combined_pem

        if spec.monitor_ssl and spec.monitor_cert_source != MonitorCertSource.REUSE_SERVICE_CERT.value:
            tls_creds = self.get_stats_certs(spec, daemon_spec, monitor_ips)
            monitor_ssl_cert = [tls_creds.cert, tls_creds.key]
            config_files['files']['stats_haproxy.pem'] = '\n'.join(monitor_ssl_cert)

        return config_files, self.get_dependencies(self.mgr, spec, 'haproxy')

    def get_stats_certs(
        self,
        svc_spec: IngressSpec,
        daemon_spec: CephadmDaemonDeploySpec,
        ips: Optional[List[str]] = None,
    ) -> TLSCredentials:
        return self.get_certificates_generic(
            svc_spec=svc_spec,
            daemon_spec=daemon_spec,
            cert_attr='monitor_ssl_cert',
            key_attr='monitor_ssl_key',
            cert_source_attr='monitor_cert_source',
            cert_name=self.haproxy_stats_cert_name,
            key_name=self.haproxy_stats_key_name,
            ips=ips
        )

    def keepalived_prepare_create(
            self,
            daemon_spec: CephadmDaemonDeploySpec,
    ) -> CephadmDaemonDeploySpec:
        assert daemon_spec.daemon_type == 'keepalived'

        daemon_id = daemon_spec.daemon_id
        host = daemon_spec.host
        spec = cast(IngressSpec, self.mgr.spec_store[daemon_spec.service_name].spec)

        logger.debug('prepare_create keepalived.%s on host %s with spec %s' % (
            daemon_id, host, spec))

        daemon_spec.final_config, daemon_spec.deps = self.keepalived_generate_config(daemon_spec)

        return daemon_spec

    @staticmethod
    def _ingress_keepalived_required_count(
        mgr: "CephadmOrchestrator",
        ispec: IngressSpec,
    ) -> int:
        """
        get keepalived slot count from ingress placement only
        """
        return ispec.placement.get_target_count(mgr.cache.get_schedulable_hosts())

    @staticmethod
    def keepalived_should_auto_start(
        mgr: "CephadmOrchestrator",
        dd: DaemonDescription,
        spec: ServiceSpec,
    ) -> bool:
        """
        Whether a stopped keepalived unit should be started by the serve loop.
        Does not auto-start while more keepalived daemons exist than the placement target.
        Daemons on unreachable (offline/maintenance) hosts are ignored, they cannot be
        removed until the host returns and must not block the live daemon after failover.
        """
        ispec = cast(IngressSpec, spec)
        ingress_daemons = mgr.cache.get_daemons_by_service(ispec.service_name())
        keepalived_total = len(
            [
                d for d in ingress_daemons
                if d.daemon_type == 'keepalived'
                and d.hostname
                and (d.hostname == dd.hostname or not mgr.cache.is_host_unreachable(d.hostname))
            ]
        )
        required = IngressService._ingress_keepalived_required_count(mgr, ispec)
        if keepalived_total > required:
            return False
        if ispec.keepalive_only:
            if not ispec.backend_service:
                return False
            for d in mgr.cache.get_daemons_by_service(ispec.backend_service):
                if d.hostname != dd.hostname:
                    continue
                if d.status in (
                    DaemonDescriptionStatus.running,
                    DaemonDescriptionStatus.starting,
                ):
                    return True
            return False
        for d in mgr.cache.get_daemons_by_service(spec.service_name()):
            if d.daemon_type != 'haproxy' or d.hostname != dd.hostname:
                continue
            if d.status in (
                DaemonDescriptionStatus.running,
                DaemonDescriptionStatus.starting,
            ):
                return True
        return False

    @staticmethod
    def get_keepalived_dependencies(mgr: "CephadmOrchestrator", spec: Optional[ServiceSpec]) -> List[str]:
        # because cephadm creates new daemon instances whenever
        # port or ip changes, identifying daemons by name is
        # sufficient to detect changes.
        if not spec:
            return []
        daemons = mgr.cache.get_daemons_by_service(spec.service_name())
        return sorted([d.name() for d in daemons if d.daemon_type == 'haproxy'])

    def keepalived_generate_config(
            self,
            daemon_spec: CephadmDaemonDeploySpec,
    ) -> Tuple[Dict[str, Any], List[str]]:
        spec = cast(IngressSpec, self.mgr.spec_store[daemon_spec.service_name].spec)
        assert spec.backend_service

        password = self._get_or_generate_password(
            f'{spec.service_name()}/keepalived_password', spec.keepalived_password)

        if spec.keepalive_only:
            # when keepalive_only instead of haproxy, we have to monitor the backend service daemons
            if spec.backend_service is not None:
                daemons = self.mgr.cache.get_daemons_by_service(spec.backend_service)
        else:
            daemons = self.mgr.cache.get_daemons_by_service(spec.service_name())

        if not daemons and not spec.keepalive_only:
            raise OrchestratorError(
                f'Failed to generate keepalived.conf: No daemons deployed for {spec.service_name()}')

        host = daemon_spec.host
        hosts = sorted(list(set([host] + [str(d.hostname) for d in daemons])))

        def _get_valid_interface_and_ip(vip: str, host: str) -> Tuple[str, str]:
            # interface
            bare_ip = ipaddress.ip_interface(vip).ip
            host_ip = ''
            interface = None
            for subnet, ifaces in self.mgr.cache.networks.get(host, {}).items():
                if ifaces and ipaddress.ip_address(bare_ip) in ipaddress.ip_network(subnet):
                    interface = list(ifaces.keys())[0]
                    for ip_addr in ifaces[interface]:
                        if ip_addr != str(bare_ip):
                            host_ip = ip_addr
                            break
                    logger.info(
                        f'{bare_ip} is in {subnet} on {host} interface {interface}'
                    )
                    break
            # try to find interface by matching spec.virtual_interface_networks
            if not interface and spec.virtual_interface_networks:
                for subnet, ifaces in self.mgr.cache.networks.get(host, {}).items():
                    if subnet in spec.virtual_interface_networks:
                        interface = list(ifaces.keys())[0]
                        for ip_addr in ifaces[interface]:
                            if ip_addr != str(bare_ip):
                                host_ip = ip_addr
                                break
                        logger.info(
                            f'{spec.virtual_ip} will be configured on {host} interface '
                            f'{interface} (which is in subnet {subnet})'
                        )
                        break
            if not interface:
                raise OrchestratorError(
                    f"Unable to identify interface for {spec.virtual_ip} on {host}"
                )
            return interface, host_ip

        # script to monitor health
        script = '/usr/bin/false'
        for d in daemons:
            if d.hostname == host:
                if d.daemon_type == 'haproxy':
                    assert d.ports
                    port = d.ports[1]   # monitoring port
                    host_ip = d.ip or self.mgr.inventory.get_addr(d.hostname)
                    script = f'{HEALTH_CHECK_CURL} {build_url(scheme="http", host=host_ip, port=port)}/health'
                elif d.daemon_type == 'mgmt-gateway':
                    mgmt_gw_spec = cast(MgmtGatewaySpec, self.mgr.spec_store[d.service_name()].spec)
                    mgmt_gw_port = d.ports[0] if d.ports else None
                    # Check the gateway on this host through the loopback:
                    # with a virtual_ip nginx serves clients on the VIP only
                    # (not on the host address, see tracker 74929) and
                    # answers this check on 127.0.0.1; keepalived and nginx
                    # both use the host network. The certificate is not issued
                    # for 127.0.0.1, so skip verification (-k) over https.
                    if mgmt_gw_spec.ssl:
                        url = build_url(scheme='https', host='127.0.0.1', port=mgmt_gw_port)
                        script = f'{HEALTH_CHECK_CURL} -k {url}/health'
                    else:
                        url = build_url(scheme='http', host='127.0.0.1', port=mgmt_gw_port)
                        script = f'{HEALTH_CHECK_CURL} {url}/health'
        assert script

        states = []
        priorities = []
        virtual_ips = []

        # Set state and priority. Have one master for each VIP. Or at least the first one as master if only one VIP.
        if spec.virtual_ip:
            virtual_ips.append(spec.virtual_ip)
            if hosts[0] == host:
                states.append('MASTER')
                priorities.append(100)
            else:
                states.append('BACKUP')
                priorities.append(90)

        elif spec.virtual_ips_list:
            virtual_ips = spec.virtual_ips_list
            if len(virtual_ips) > len(hosts):
                raise OrchestratorError(
                    "Number of virtual IPs for ingress is greater than number of available hosts"
                )
            for x in range(len(virtual_ips)):
                if hosts[x] == host:
                    states.append('MASTER')
                    priorities.append(100)
                else:
                    states.append('BACKUP')
                    priorities.append(90)

        # remove host, daemon is being deployed on from hosts list for
        # other_ips in conf file and converter to ips
        if host in hosts:
            hosts.remove(host)
        host_ips: List[str] = []
        other_ips: List[List[str]] = []
        interfaces: List[str] = []
        for vip in virtual_ips:
            interface, ip = _get_valid_interface_and_ip(vip, host)
            host_ips.append(ip)
            interfaces.append(interface)
            ips: List[str] = []
            for h in hosts:
                _, ip = _get_valid_interface_and_ip(vip, h)
                ips.append(ip)
            other_ips.append(ips)

        # Use interface as vrrp_interface for vrrp traffic if vrrp_interface_network not set on the spec
        vrrp_interfaces: List[str] = []
        if not spec.vrrp_interface_network:
            vrrp_interfaces = interfaces
        else:
            for subnet, ifaces in self.mgr.cache.networks.get(host, {}).items():
                if subnet == spec.vrrp_interface_network:
                    vrrp_interfaces = [list(ifaces.keys())[0]] * len(interfaces)
                    logger.info(
                        f'vrrp will be configured on {host} interface '
                        f'{vrrp_interfaces} (which is in subnet {subnet})'
                    )
                    break
            else:
                raise OrchestratorError(
                    f"Unable to identify vrrp interface for {spec.vrrp_interface_network} on {host}"
                )

        keepalived_conf = self.mgr.template.render(
            'services/ingress/keepalived.conf.j2',
            {
                'spec': spec,
                'script': script,
                'password': password,
                'interfaces': interfaces,
                'vrrp_interfaces': vrrp_interfaces,
                'virtual_ips': virtual_ips,
                'first_virtual_router_id': spec.first_virtual_router_id,
                'states': states,
                'priorities': priorities,
                'other_ips': other_ips,
                'host_ips': host_ips,
            }
        )

        config_file = {
            'files': {
                "keepalived.conf": keepalived_conf,
            }
        }

        return config_file, self.get_dependencies(self.mgr, spec, 'keepalived')

    def get_monitoring_details(self, service_name: str, host: str) -> Tuple[Optional[str], Optional[int]]:
        spec = cast(IngressSpec, self.mgr.spec_store[service_name].spec)
        monitor_port = spec.monitor_port

        # check if monitor needs to be bind on specific ip
        monitor_addr = spec.monitor_ip_addrs.get(host) if spec.monitor_ip_addrs else None
        if monitor_addr and monitor_addr not in self.mgr.cache.get_host_network_ips(host):
            logger.debug(f"Monitoring IP {monitor_addr} is not configured on host {host}.")
            monitor_addr = None
        if not monitor_addr and spec.monitor_networks:
            monitor_addr = self.mgr.get_first_matching_network_ip(host, spec, spec.monitor_networks)
            if not monitor_addr:
                logger.debug(f"No IP address found in the network {spec.monitor_networks} on host {host}.")
        return monitor_addr, monitor_port

    def has_placement_changed(self, deps: List[str], spec: ServiceSpec) -> bool:
        """Check if placement hosts have changed"""
        def extract_hosts(deps: List[str]) -> List[str]:
            for dep in deps:
                if dep.startswith('placement_hosts:'):
                    host_string = dep.split(':', 1)[1]
                    return host_string.split(',') if host_string else []
            return []

        hosts = extract_hosts(deps)
        current_hosts = get_placement_hosts(
            spec,
            self.mgr.cache.get_schedulable_hosts(),
            self.mgr.cache.get_draining_hosts()
        )
        current_hosts = sorted(h.hostname for h in current_hosts)
        if current_hosts != hosts:
            logger.debug(f'Placement has changed for {spec.service_name()} from {hosts} -> {current_hosts}')
            return True
        return False

    @staticmethod
    def get_haproxy_sighup_reload_step() -> utils.NextDaemonStep:
        """Return the NextDaemonStep that reloads HAProxy via SIGHUP.
        """
        return utils.NextDaemonStep(
            utils.Action.RECONFIG,
            skip_restart_for_reconfig=True,
            send_signal_to_daemon='SIGHUP',
        )

    def choose_next_action(
        self,
        scheduled_action: utils.Action,
        daemon_type: Optional[str],
        spec: Optional[ServiceSpec],
        curr_deps: List[str],
        last_deps: List[str],
        daemon: Optional[DaemonDescription] = None,
    ) -> utils.NextDaemonStep:
        """Given the scheduled_action, service spec, daemon_type, and
        current and previous dependency lists return the next action that
        this service would prefer cephadm take.
        """
        step = super().choose_next_action(
            scheduled_action, daemon_type, spec, curr_deps, last_deps
        )
        action = step.action
        # keepalived is not systemd-enabled; when stopped, redeploy rewrites
        # the unit and container so the serve loop can start the daemon again.
        if (
            daemon_type == 'keepalived'
            and action is utils.Action.RECONFIG
            and daemon is not None
            and daemon.status == DaemonDescriptionStatus.stopped
        ):
            logger.debug(
                'Redeploy wanted %s: keepalived deps changed (daemon stopped)',
                spec.service_name() if spec else daemon_type,
            )
            return utils.NextDaemonStep(utils.Action.REDEPLOY)

        # HAProxy logging options can be applied with a graceful SIGHUP reload
        # Here the master keeps the listening sockets, a new worker is forked
        # with the new config, and the old worker drains.
        #
        # Reload only a running daemon with no pending start/restart, for a
        # log-only dep change. Any other case (mixed changes, stopped/failed
        # daemon, queued start/restart, non-haproxy) falls through to the
        # restart-capable reconfigure/redeploy path.
        if (
            daemon_type == 'haproxy'
            and action is utils.Action.RECONFIG
            and daemon is not None
            and daemon.status == DaemonDescriptionStatus.running
            and scheduled_action in (
                utils.Action.NO_ACTION, utils.Action.RECONFIG
            )
        ):
            sym_diff = set(curr_deps).symmetric_difference(last_deps)
            if sym_diff and all(
                s.startswith(HAPROXY_LOG_DEP_PREFIXES) for s in sym_diff
            ):
                logger.debug(
                    'Reload HAProxy with SIGHUP: logging options changed (%s)',
                    spec.service_name() if spec else daemon_type,
                )
                return self.get_haproxy_sighup_reload_step()

        if (
            action is not utils.Action.REDEPLOY
            and daemon_type == 'haproxy'
            and spec
            and hasattr(spec, 'backend_service')
        ):
            backend_spec = self.mgr.spec_store[spec.backend_service].spec
            if backend_spec.service_type == 'nfs':
                if self.has_placement_changed(last_deps, spec):
                    logger.debug(
                        'Redeploy wanted %s: placement has changed',
                        spec.service_name(),
                    )
                    return utils.NextDaemonStep(utils.Action.REDEPLOY)
                sym_diff = set(curr_deps).symmetric_difference(last_deps)
                if sym_diff and all(
                    s.startswith(f'nfs.{backend_spec.service_id}')
                    for s in sym_diff
                ):
                    logger.debug(
                        'Reconfigure HAProxy with SIGHUP due to change in NFS backend '
                        '(%s)',
                        spec.service_name(),
                    )
                    return self.get_haproxy_sighup_reload_step()
        return step
