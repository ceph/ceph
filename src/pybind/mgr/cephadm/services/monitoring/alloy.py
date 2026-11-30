from typing import TYPE_CHECKING
from typing import List, Any, Tuple, Dict, Optional
from ..service_registry import register_cephadm_service
from ceph.deployment.service_spec import ServiceSpec
from cephadm.services.cephadmservice import CephadmDaemonDeploySpec, CephadmService, DaemonDeployContext


if TYPE_CHECKING:
    from ...module import CephadmOrchestrator


@register_cephadm_service
class AlloyService(CephadmService):
    TYPE = 'alloy'
    DEFAULT_SERVICE_PORT = 9080

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: "CephadmOrchestrator",
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        deps = list(mgr.cache.get_daemons_by_types(['loki']))
        deps.append(f'secure_monitoring_stack:{mgr.secure_monitoring_stack}')
        return sorted(deps)

    def prepare_create(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> CephadmDaemonDeploySpec:
        daemon_spec = deploy_ctx.daemon_spec
        assert self.TYPE == daemon_spec.daemon_type
        daemon_spec.final_config, daemon_spec.deps = self.generate_config(deploy_ctx)
        return daemon_spec

    def generate_config(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> Tuple[Dict[str, Any], List[str]]:
        daemon_spec = deploy_ctx.daemon_spec
        spec = deploy_ctx.service_spec
        assert self.TYPE == daemon_spec.daemon_type
        daemons = self.mgr.cache.get_daemons_by_service('loki')
        loki_host = ''
        for i, dd in enumerate(daemons):
            assert dd.hostname is not None
            if i == 0:
                loki_host = dd.ip if dd.ip else self.mgr.get_fqdn(dd.hostname)

        security_enabled, mgmt_gw_enabled, _ = self.mgr._get_security_config()
        protocol = 'https' if security_enabled else 'http'
        context = {
            'client_hostname': loki_host,
            'loki_protocol': protocol,
            'enable_tls': security_enabled,
            'enable_mtls': mgmt_gw_enabled,
        }

        files: Dict[str, Any] = {
            'config.alloy': self.mgr.template.render('services/alloy.j2', context)
        }
        if security_enabled:
            tls_pair = self.get_certificates(daemon_spec)
            files.update({
                'root_cert.pem': self.mgr.cert_mgr.get_root_ca(),
                'alloy.crt': tls_pair.cert,
                'alloy.key': tls_pair.key,
            })

        return {
            "files": files
        }, self.get_dependencies(self.mgr, spec, daemon_spec.daemon_type)
