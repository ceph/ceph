from typing import List, Optional, Dict, Any, cast, TYPE_CHECKING

from mgr_util import build_url
from ceph.deployment.service_spec import (
    RGWGapListSpec, ServiceSpec, SpecValidationError)
from .service_registry import register_cephadm_service
from .cephadmservice import CephService, CephadmDaemonDeploySpec, DaemonDeployContext
import logging

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from cephadm.module import CephadmOrchestrator


@register_cephadm_service
class RgwGapListService(CephService):
    TYPE = 'rgw-gap-list'

    def allow_colo(self) -> bool:
        # The scanner coordinates through RADOS, so several instances can
        # share a host (count_per_host > 1).
        return True

    def prepare_create(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> CephadmDaemonDeploySpec:
        daemon_spec = deploy_ctx.daemon_spec
        assert self.TYPE == daemon_spec.daemon_type
        daemon_id, host = daemon_spec.daemon_id, daemon_spec.host
        spec = cast(RGWGapListSpec, deploy_ctx.service_spec)

        D = RGWGapListSpec  # shorthand for defaults
        if (not isinstance(spec.pool, str) or not spec.pool.strip()
                or not isinstance(spec.sync_pool, str)
                or not spec.sync_pool.strip()):
            raise SpecValidationError('pool and sync_pool are required')
        data_pool = spec.pool
        sync_pool = spec.sync_pool
        ns = spec.namespace or D.DEFAULT_NAMESPACE

        # Build OSD caps:
        # - read on each data pool (for aio_stat on rados objects)
        # - read/write on sync pool+namespace (for OMAP coordination objects)
        # - rwx on rgw-tagged pools: the script shells out to radosgw-admin,
        #   which is an admin tool and requires rwx on the RGW pools
        #   (read-only caps fail with EPERM loading the realm/zone)
        osd_caps_parts = []
        for dp in data_pool.split():
            osd_caps_parts.append(f'allow r pool={dp}')
        osd_caps_parts.append(
            f'allow rwx pool={sync_pool} namespace={ns}')
        osd_caps_parts.append('allow rwx tag rgw *=*')
        osd_caps = ', '.join(osd_caps_parts)

        keyring = self.get_keyring_with_caps(
            self.get_auth_entity(daemon_id, host=host),
            ['mon', 'allow r',
             'mgr', 'allow r',
             'osd', osd_caps])

        daemon_spec.keyring = keyring

        # Pass gap-list config to the cephadm binary via the config dict
        gap_list_config: Dict[str, Any] = {}
        gap_list_config['scan_interval'] = spec.scan_interval or D.DEFAULT_SCAN_INTERVAL
        gap_list_config['scan_timeout'] = spec.scan_timeout or D.DEFAULT_SCAN_TIMEOUT
        gap_list_config['max_age'] = (
            spec.max_age if spec.max_age is not None else D.DEFAULT_MAX_AGE)
        gap_list_config['pool'] = data_pool
        gap_list_config['sync_pool'] = sync_pool
        gap_list_config['namespace'] = ns
        gap_list_config['inflight'] = spec.inflight or D.DEFAULT_INFLIGHT
        if spec.bucket_list:
            gap_list_config['bucket_list'] = spec.bucket_list
        if spec.exclude_list:
            gap_list_config['exclude_list'] = spec.exclude_list
        if spec.extra_opts:
            gap_list_config['extra_opts'] = spec.extra_opts

        # A deployed Pushgateway receives the gauges after each successful
        # scan. No daemon means the scan still runs and nothing is posted.
        pushgateway_url = self._get_pushgateway_url()
        if pushgateway_url:
            gap_list_config['pushgateway_url'] = pushgateway_url
            security_enabled, _, _ = self.mgr._get_security_config()
            if security_enabled:
                gap_list_config['root_cert'] = self.mgr.cert_mgr.get_root_ca()
                self.mgr.cert_mgr.register_self_signed_cert_key_pair(
                    spec.service_name(), 'gap_list_push')
                tls_pair = self.get_self_signed_certificates_with_label(
                    spec, daemon_spec, 'gap_list_push')
                gap_list_config['client_cert'] = tls_pair.cert
                gap_list_config['client_key'] = tls_pair.key

        daemon_spec.final_config, daemon_spec.deps = self.generate_config(deploy_ctx)
        daemon_spec.final_config['gap_list'] = gap_list_config
        return daemon_spec

    def _get_pushgateway_url(self) -> str:
        """Return the URL of a pushgateway daemon.

        Daemon status is ignored. A daemon that is still starting would
        otherwise leave the URL empty, and nothing would reconfigure this
        service once that daemon reached running.
        """
        daemons = sorted(
            self.mgr.cache.get_daemons_by_type('pushgateway'),
            key=lambda d: d.name(),
        )
        for dd in daemons:
            if dd.hostname:
                port = dd.ports[0] if dd.ports else 9091
                host = dd.ip or self.mgr.inventory.get_addr(dd.hostname)
                security_enabled, _, _ = self.mgr._get_security_config()
                scheme = 'https' if security_enabled else 'http'
                return build_url(scheme=scheme, host=host, port=port)
        return ''

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: "CephadmOrchestrator",
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        # Track spec fields so config changes trigger a reconfig
        deps: List[str] = []
        if spec:
            s = cast(RGWGapListSpec, spec)
            D = RGWGapListSpec  # shorthand for defaults
            deps.append(f'scan_interval:{s.scan_interval or D.DEFAULT_SCAN_INTERVAL}')
            deps.append(f'scan_timeout:{s.scan_timeout or D.DEFAULT_SCAN_TIMEOUT}')
            deps.append(
                f'max_age:{s.max_age if s.max_age is not None else D.DEFAULT_MAX_AGE}')
            deps.append(f'pool:{s.pool}')
            deps.append(f'sync_pool:{s.sync_pool}')
            deps.append(f'namespace:{s.namespace or D.DEFAULT_NAMESPACE}')
            deps.append(f'inflight:{s.inflight or D.DEFAULT_INFLIGHT}')
            if s.bucket_list:
                deps.append(f'bucket_list:{s.bucket_list}')
            if s.exclude_list:
                deps.append(f'exclude_list:{s.exclude_list}')
            if s.extra_opts:
                deps.append(f'extra_opts:{s.extra_opts}')
        # Reconfigure the timer when Pushgateway appears, moves, or when
        # the monitoring stack starts requiring TLS.
        security_enabled, _, _ = mgr._get_security_config()
        deps.append(f'security_enabled:{security_enabled}')
        for dd in mgr.cache.get_daemons_by_type('pushgateway'):
            host = dd.ip or (
                mgr.inventory.get_addr(dd.hostname) if dd.hostname else ''
            )
            port = dd.ports[0] if dd.ports else 9091
            deps.append(f'pushgateway:{dd.name()}:{host}:{port}')
        return deps
