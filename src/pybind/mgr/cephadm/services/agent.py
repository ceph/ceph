from typing import TYPE_CHECKING
import json
from typing import List, Optional, Dict, Any, Tuple
from ceph.deployment.service_spec import ServiceSpec
from orchestrator import DaemonDescription, OrchestratorError
from .service_registry import register_cephadm_service
from .cephadmservice import CephService, CephadmDaemonDeploySpec, DaemonDeployContext


if TYPE_CHECKING:
    from cephadm.module import CephadmOrchestrator


@register_cephadm_service
class CephadmAgent(CephService):
    TYPE = 'agent'

    @classmethod
    def _get_ceph_volume_image(cls, mgr: "CephadmOrchestrator") -> str:
        return mgr.get_container_image('osd') or ''

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: "CephadmOrchestrator",
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        """Return service-specific dependencies.

        Protected override hook for subclasses to provide dependencies specific to
        the service. This method should not be called directly; callers should use
        ``get_dependencies()``, which is the public entry point and computes the
        complete dependency set.
        """
        container_image = cls._get_ceph_volume_image(mgr)

        agent_options = [
            'device_enhanced_scan',
            'agent_metadata_compresion_enabled',
            'agent_starting_port',
            'agent_refresh_rate',
            'agent_avg_concurrency',
            'agent_initial_startup_delay_max',
            'agent_jitter_seconds',
        ]
        # Dependencies must reflect user configuration, not auto-computed
        # values derived from the current host count. Otherwise routine host
        # additions/removals invalidate every agent's deps and trigger a
        # cluster-wide config push.
        agent_static_cfg_opts = [f"{opt}: {mgr.get_module_option(opt)}" for opt in agent_options]
        tls_policy = mgr.get_tls_policy()

        return sorted(
            [
                str(mgr.get_mgr_ip()),
                str(mgr.http_server.agent.server_port),
                mgr.cert_mgr.get_root_ca(),
                str(mgr.get_module_option("device_enhanced_scan")),
                container_image,
                f"tls_groups: {tls_policy.get('groups', '') or ''}",
                f"tls_ciphersuites: {tls_policy.get('ciphersuites', '') or ''}",
                f"tls_ciphers: {tls_policy.get('ciphers', '') or ''}",
                f"tls_sigalgs: {tls_policy.get('sigalgs', '') or ''}",
                f"tls_min_version: {tls_policy.get('min_version', '') or ''}",
                *agent_static_cfg_opts,
            ]
        )

    def prepare_create(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> CephadmDaemonDeploySpec:
        daemon_spec = deploy_ctx.daemon_spec
        assert self.TYPE == daemon_spec.daemon_type
        super().prepare_create(deploy_ctx)
        daemon_id, host = daemon_spec.daemon_id, daemon_spec.host
        daemon_spec.ports = [self.mgr.agent_starting_port]

        if not self.mgr.http_server.agent:
            raise OrchestratorError('Cannot deploy agent before creating cephadm endpoint')

        keyring = self.get_keyring_with_caps(self.get_auth_entity(daemon_id, host=host), [])
        daemon_spec.keyring = keyring
        self.mgr.agent_cache.agent_keys[host] = keyring

        daemon_spec.final_config, daemon_spec.deps = self.generate_config(deploy_ctx)

        return daemon_spec

    def generate_config(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> Tuple[Dict[str, Any], List[str]]:
        daemon_spec = deploy_ctx.daemon_spec
        spec = deploy_ctx.service_spec
        agent = self.mgr.http_server.agent
        try:
            assert agent
            assert agent.server_port
        except Exception:
            raise OrchestratorError(
                'Cannot deploy agent daemons until cephadm endpoint has finished generating certs')

        container_image = self._get_ceph_volume_image(self.mgr)
        tls_policy = self.mgr.get_tls_policy()
        cfg = {'target_ip': self.mgr.get_mgr_ip(),
               'target_port': agent.server_port,
               'listener_port': self.mgr.agent_starting_port,
               'host': daemon_spec.host,
               'container_image': container_image,
               'device_enhanced_scan': str(self.mgr.device_enhanced_scan),
               'metadata_compresion_enabled': self.mgr.agent_metadata_compresion_enabled,
               'refresh_period': agent.compute_agents_refrsh_rate(),
               'initial_startup_delay_max': agent.get_initial_delay(),
               'jitter_seconds': agent.get_jitter(),
               'report_timeout': agent.get_report_timeout(),
               'tls_groups': str(tls_policy.get('groups', '') or ''),
               'tls_ciphersuites': str(tls_policy.get('ciphersuites', '') or ''),
               'tls_ciphers': str(tls_policy.get('ciphers', '') or ''),
               'tls_sigalgs': str(tls_policy.get('sigalgs', '') or ''),
               'tls_min_version': str(tls_policy.get('min_version', '') or '')}

        tls_creds = self.get_certificates(daemon_spec)
        if not tls_creds.cert or not tls_creds.key:
            # An agent without listener credentials keeps reporting but
            # can't be reached by the mgr, so don't deploy one.
            raise OrchestratorError(
                f'Cannot generate the agent config for host {daemon_spec.host}: '
                'no TLS certificate/key for the agent listener. Check that the '
                'agent spec uses ssl: true and certificate_source: cephadm-signed '
                "('ceph orch ls agent --export')")
        config = {
            'agent.json': json.dumps(cfg),
            'keyring': daemon_spec.keyring,
            'root_cert.pem': self.mgr.cert_mgr.get_root_ca(),
            'listener.crt': tls_creds.cert,
            'listener.key': tls_creds.key,
        }

        return config, self.get_dependencies(
            self.mgr, spec, daemon_spec.daemon_type)

    def post_remove(self, daemon: DaemonDescription, is_failed_deploy: bool) -> None:
        super().post_remove(daemon, is_failed_deploy=is_failed_deploy)
        # Drop the agent's keyring, counter and listener port. Otherwise a
        # report still in flight from the removed agent is accepted, and a
        # later agent on this host starts with the old counter and port: the
        # mgr then sees every report as out of date and keeps messaging it.
        assert daemon.hostname is not None
        self.mgr.agent_cache.rm_agent(daemon.hostname)
