from typing import TYPE_CHECKING
from typing import List, Any, Tuple, Dict, Optional
from ..service_registry import register_cephadm_service
from cephadm.tlsobject_types import TLSCredentials
from orchestrator import DaemonDescription
from ceph.deployment.service_spec import ServiceSpec
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, CephadmService, DaemonDeployContext
from mgr_util import build_url
import logging

logger = logging.getLogger(__name__)


if TYPE_CHECKING:
    from ...module import CephadmOrchestrator


@register_cephadm_service
class LokiService(CephadmService):
    TYPE = 'loki'
    DEFAULT_SERVICE_PORT = 3100

    def get_loki_certificates(self, daemon_spec: CephadmDaemonDeploySpec) -> TLSCredentials:
        host_ips = [self.mgr.inventory.get_addr(daemon_spec.host)]
        host_fqdns = [self.mgr.get_fqdn(daemon_spec.host), 'loki_servers']
        return self.get_certificates(daemon_spec, ips=host_ips, fqdns=host_fqdns)

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: "CephadmOrchestrator",
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        deps = []
        deps.append(f'secure_monitoring_stack:{mgr.secure_monitoring_stack}')
        deps += mgr.cache.get_daemons_by_types(['mgmt-gateway'])
        return sorted(deps)

    def generate_config(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> Tuple[Dict[str, Any], List[str]]:
        daemon_spec = deploy_ctx.daemon_spec
        spec = deploy_ctx.service_spec
        assert self.TYPE == daemon_spec.daemon_type

        security_enabled, mgmt_gw_enabled, _ = self.mgr._get_security_config()
        context = {
            'enable_tls': security_enabled,
            'enable_mtls': mgmt_gw_enabled,
        }
        yml = self.mgr.template.render('services/loki.yml.j2', context)

        files: Dict[str, Any] = {
            'loki.yml': yml
        }
        if security_enabled:
            tls_pair = self.get_loki_certificates(daemon_spec)
            files.update({
                'loki.crt': tls_pair.cert,
                'loki.key': tls_pair.key,
                'root_cert.pem': self.mgr.cert_mgr.get_root_ca(),
            })

        return {
            'files': files,
        }, self.get_dependencies(self.mgr, spec, daemon_spec.daemon_type)

    def get_active_daemon(self, daemon_descrs: List[DaemonDescription]) -> DaemonDescription:
        if daemon_descrs:
            return daemon_descrs[0]
        return DaemonDescription()

    def config_dashboard(self, daemon_descrs: List[DaemonDescription]) -> None:
        dd = self.get_active_daemon(daemon_descrs)
        assert dd.hostname is not None
        addr = dd.ip if dd.ip else self.mgr.get_fqdn(dd.hostname)
        port = dd.ports[0] if dd.ports else self.DEFAULT_SERVICE_PORT
        security_enabled, mgmt_gw_enabled, _ = self.mgr._get_security_config()
        protocol = 'https' if security_enabled else 'http'
        # mgmt-gateway does not yet proxy Loki; always point dashboard at Loki directly.
        service_url = build_url(scheme=protocol, host=addr, port=port)
        self._set_value_on_dashboard(
            'Loki',
            'dashboard get-loki-api-host',
            'dashboard set-loki-api-host',
            service_url
        )
        if security_enabled and mgmt_gw_enabled:
            # Client certs are used for mTLS; skip verify against custom CA path via access_info.
            self._set_value_on_dashboard(
                'Loki',
                'dashboard get-loki-api-ssl-verify',
                'dashboard set-loki-api-ssl-verify',
                'false'
            )

    def pre_remove(self, daemon: DaemonDescription) -> None:
        if daemon.hostname is None:
            return
        try:
            current_api_host = self.mgr.check_mon_command(
                {"prefix": "dashboard get-loki-api-host"}).stdout.strip()
            daemon_addr = daemon.ip if daemon.ip else self.mgr.get_fqdn(daemon.hostname)
            daemon_port = daemon.ports[0] if daemon.ports else self.DEFAULT_SERVICE_PORT
            security_enabled, _, _ = self.mgr._get_security_config()
            protocol = 'https' if security_enabled else 'http'
            service_url = build_url(scheme=protocol, host=daemon_addr, port=daemon_port)

            if current_api_host == service_url:
                remaining_daemons = [
                    d for d in self.mgr.cache.get_daemons_by_service(self.TYPE)
                    if d.name() != daemon.name()
                ]
                if remaining_daemons:
                    self.config_dashboard(remaining_daemons)
                    logger.info("Updated dashboard API settings to point to a remaining Loki daemon")
                else:
                    self.mgr.check_mon_command({"prefix": "dashboard reset-loki-api-host"})
                    self.mgr.check_mon_command({"prefix": "dashboard reset-loki-api-ssl-verify"})
                    logger.info("Reset dashboard API settings as no Loki daemons are remaining")
            else:
                logger.info(f"Loki {daemon.name()} removed; no changes to dashboard API settings")
        except Exception as e:
            logger.error(f"Error in Loki pre_remove: {str(e)}")
