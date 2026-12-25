import errno
import ipaddress
import logging
import os
import subprocess
import tempfile
import time
from asyncio import to_thread
from threading import Lock
from typing import Dict, Tuple, Any, List, Set, cast, Optional, TYPE_CHECKING
from configparser import ConfigParser
from io import StringIO
from ceph.deployment.utils import wrap_ipv6
from cephadm import utils
from mgr_module import HandleCommandResult
from mgr_module import NFS_POOL_NAME as POOL_NAME

try:
    import grpc  # type: ignore
    from nfs.nfs_grpc_stub import NfsUpgradeStub, OkToUpgradeRequest, get_grpc_port
    GRPC_AVAILABLE = True
except Exception:
    GRPC_AVAILABLE = False

from ceph.deployment.service_spec import ServiceSpec, NFSServiceSpec
from ceph.utils import with_units_to_int
from .service_registry import register_cephadm_service

from orchestrator import DaemonDescription, OrchestratorError
from cephadm.services.cephadmservice import AuthEntity, CephadmDaemonDeploySpec, CephService, DaemonDeployContext, \
    RGW_PROFILE_RELEASE
from cephadm.schedule import get_placement_hosts
if TYPE_CHECKING:
    from ..module import CephadmOrchestrator

logger = logging.getLogger(__name__)


@register_cephadm_service
class NFSService(CephService):
    TYPE = 'nfs'
    DEFAULT_EXPORTER_PORT = 9587

    def __init__(self, mgr: "CephadmOrchestrator"):
        super().__init__(mgr)
        self._fencing_store_lock = Lock()
        self._skip_grpc_clusters: Set[str] = set()

    def allow_colo(self) -> bool:
        return True

    def get_certificate_ips(
        self,
        spec: NFSServiceSpec,
        daemon_spec: CephadmDaemonDeploySpec,
    ) -> List[str]:
        ips: List[str] = []
        host_ip = self.mgr.inventory.get_addr(daemon_spec.host)
        if host_ip:
            ips.append(host_ip)

        if spec.virtual_ip and spec.virtual_ip not in ips:
            ips.append(spec.virtual_ip)

        return ips

    @property
    def needs_monitoring(self) -> bool:
        return True

    def ranked(self, spec: ServiceSpec) -> bool:
        return True

    def _update_failed_fencing_services(
        self,
        service_name: str,
        add_if_failed: bool,
        remove_if_success: bool
    ) -> None:
        with self._fencing_store_lock:
            failed_services = self.mgr.get_store('nfs_fencing_failed_services')
            services = failed_services.split(',') if failed_services else []
            if add_if_failed:
                if service_name not in services:
                    services.append(service_name)
            elif remove_if_success:
                if service_name in services:
                    services.remove(service_name)
            val = ','.join(services) if services else None
            if failed_services or services:
                self.mgr.set_store('nfs_fencing_failed_services', val)

    def update_failed_fencing_services_remove_missing(self, services_to_remove: List[str]) -> None:
        if not services_to_remove:
            return
        with self._fencing_store_lock:
            failed_services = self.mgr.get_store('nfs_fencing_failed_services')
            services = failed_services.split(',') if failed_services else []
            updated = [s for s in services if s not in services_to_remove]
            val = ','.join(updated) if updated else None
            self.mgr.set_store('nfs_fencing_failed_services', val)

    def fence(self, service_name: str, daemon_id: str) -> None:
        logger.info(f'Fencing old nfs.{daemon_id}')

        rados_user = self.get_daemon_user(service_name, daemon_id)
        entity = self.get_auth_entity(daemon_id, rados_user=rados_user)

        # as new auth entity is common across cluster, we will need to delete it for last daemon
        if rados_user == service_name and self.mgr.cache.get_daemons_by_service(service_name):
            logger.debug(f'Not removing key for {entity} as daemons still exists')
            return

        logger.info(f'Removing key for {entity}')
        ret, out, err = self.mgr.mon_command({
            'prefix': 'auth rm',
            'entity': entity,
        })

        # TODO: block/fence this entity (in case it is still running somewhere)

    def fence_old_ranks(self,
                        spec: ServiceSpec,
                        rank_map: Dict[int, Dict[int, Optional[str]]],
                        num_ranks: int) -> None:
        service_name = spec.service_name()
        fence_failed = False
        for rank, m in list(rank_map.items()):
            if rank >= num_ranks:
                for daemon_id in m.values():
                    if daemon_id is not None:
                        self.fence(spec.service_name(), daemon_id)
                nodeid = self.get_daemon_nodeid(spec.service_name(), rank)
                self.mgr.log.info(
                    "Removing %s from the ganesha grace table for service %s", nodeid, service_name
                )
                try:
                    self.run_grace_tool(cast(NFSServiceSpec, spec), 'remove', nodeid)
                    # Only delete from rank_map if grace tool succeeds
                    del rank_map[rank]
                    self.mgr.spec_store.save_rank_map(service_name, rank_map)
                except RuntimeError:
                    self.mgr.log.exception('Got exception while removing node id from grace table')
                    fence_failed = True
            else:
                max_gen = max(m.keys())
                for gen, daemon_id in list(m.items()):
                    if gen < max_gen:
                        if daemon_id is not None:
                            self.fence(spec.service_name(), daemon_id)
                        del rank_map[rank][gen]
                        self.mgr.spec_store.save_rank_map(service_name, rank_map)
        self._update_failed_fencing_services(service_name, fence_failed, not fence_failed)

    def config(self, spec: NFSServiceSpec) -> None:  # type: ignore
        from nfs.cluster import create_ganesha_pool

        assert self.TYPE == spec.service_type
        create_ganesha_pool(self.mgr)
        self._reconcile_client_pool(spec)

    def _reconcile_client_pool(self, spec: NFSServiceSpec) -> None:
        """Have the nfs module size the CephFS client pool to the spec.

        Pool users are normally provisioned by the first cmount_path=/ export
        of a filesystem. A cluster that enables or raises clients_per_pool
        when those exports already exist has no such trigger, so the pools are
        topped up from here instead.

        config() runs once per apply, ahead of every path that can write a
        ganesha.conf, so raising here keeps clients_per_pool out of a config
        the CEPH_USERS object cannot back.
        """
        clients_per_pool = spec.clients_per_pool
        if not clients_per_pool or not spec.service_id:
            return
        service_name = spec.service_name()
        try:
            created = self.mgr.remote('nfs', 'reconcile_client_pool',
                                      spec.service_id, clients_per_pool)
        except Exception as e:
            raise OrchestratorError(
                f'Cannot size the CephFS client pool of {service_name} to '
                f'{clients_per_pool}: {e}') from e
        if created:
            logger.info('Added CephFS client pool users to %s: %s',
                        service_name, created)

    @classmethod
    def _get_service_dependencies(
        cls,
        mgr: "CephadmOrchestrator",
        spec: Optional[ServiceSpec] = None,
        daemon_type: Optional[str] = None,
    ) -> List[str]:
        assert spec
        deps: List[str] = []
        nfs_spec = cast(NFSServiceSpec, spec)
        # choose_next_action() ignores False/None in the symmetric diff, so
        # False <-> None transitions do not trigger reconfig or redeploy.

        # Placement-derived ceph_nodes: sorted hostnames of all placement hosts.
        # When placement changes the hostname list changes, deps diverge, and
        # choose_next_action() triggers a SIGHUP-based reconfig so every
        # existing NFS daemon receives an updated CEPH_NODES_LIST without
        # a full redeploy.
        try:
            hosts = get_placement_hosts(
                spec,
                mgr.cache.get_schedulable_hosts(),
                mgr.cache.get_draining_hosts(),
            )
        except OrchestratorError:
            hosts = []
        ceph_node_hostnames = sorted(
            h.hostname for h in hosts
        )
        deps.append(f'ceph_nodes:{",".join(ceph_node_hostnames)}')

        # Metrics related
        if nfs_spec.enable_nfs_metrics:
            deps.append(f'enable_nfs_metrics: {nfs_spec.enable_nfs_metrics}')
        # BYOK related
        if (nfs_spec.kmip_cert and nfs_spec.kmip_key and nfs_spec.kmip_ca_cert and nfs_spec.kmip_host_list):
            deps.append(f'kmip_cert: {str(utils.config_hash(nfs_spec.kmip_cert))}')
            deps.append(f'kmip_key: {str(utils.config_hash(nfs_spec.kmip_key))}')
            deps.append(f'kmip_ca_cert: {str(utils.config_hash(nfs_spec.kmip_ca_cert))}')
            deps.append(f'kmip_host_list: {nfs_spec.kmip_host_list}')
        # RDMA related
        if nfs_spec.enable_rdma:
            deps.append(f'enable_rdma: {nfs_spec.enable_rdma}')
            if nfs_spec.rdma_port is not None:
                deps.append(f'rdma_port: {nfs_spec.rdma_port}')
        # CephFS client logging
        if nfs_spec.enable_cephfs_client_log:
            deps.append(f'enable_cephfs_client_log: {nfs_spec.enable_cephfs_client_log}')
            if nfs_spec.cephfs_client_log_level is not None:
                deps.append(f'cephfs_client_log_level: {nfs_spec.cephfs_client_log_level}')
            # cephfs_client_log_dir controls the bind-mount source as well
            # as the ceph.conf log path.  When log_to_file is also True the
            # per-daemon directory is used for the mount, but ceph.conf still
            # references cephfs_client_log_dir, so changing it must trigger a
            # redeploy regardless of log_to_file.
            if nfs_spec.cephfs_client_log_dir is not None:
                deps.append(f'cephfs_client_log_dir: {nfs_spec.cephfs_client_log_dir}')
        # TLS related
        if nfs_spec.tls_ktls:
            deps.append(f'tls_ktls: {nfs_spec.tls_ktls}')
        if nfs_spec.tls_debug:
            deps.append(f'tls_debug: {nfs_spec.tls_debug}')
        if nfs_spec.tls_min_version is not None:
            deps.append(f'tls_min_version: {nfs_spec.tls_min_version}')
        if nfs_spec.tls_ciphers is not None:
            deps.append(f'tls_ciphers: {nfs_spec.tls_ciphers}')
        # Ceph client object cache related
        if nfs_spec.enable_client_object_cache:
            deps.append(f'enable_client_object_cache: {nfs_spec.enable_client_object_cache}')
            if nfs_spec.client_object_cache_size is not None:
                deps.append(
                    f'client_object_cache_size: {nfs_spec.client_object_cache_size}'
                )
            if nfs_spec.client_object_cache_max_dirty is not None:
                deps.append(
                    f'client_object_cache_max_dirty: '
                    f'{nfs_spec.client_object_cache_max_dirty}'
                )
        if nfs_spec.mem_stats_disable:
            deps.append(f'mem_stats_disable: {nfs_spec.mem_stats_disable}')
        # CephFS client pool: the size reaches Ganesha through ganesha.conf,
        # so a pool that is enabled or grown has to reconfigure the daemons.
        if nfs_spec.clients_per_pool is not None:
            deps.append(f'clients_per_pool: {nfs_spec.clients_per_pool}')
        # NFS-Ganesha server file logging (opt-in via spec)
        if nfs_spec.log_to_file:
            deps.append('log_to_file: True')

        return sorted(deps)

    def prepare_create(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> CephadmDaemonDeploySpec:
        # May run concurrently for the other daemons of this service.
        # Everything reached from here is either per call (deploy_ctx,
        # daemon_spec), read-only (mgr.cache, mgr.inventory, mgr.spec_store,
        # mgr.template, the nfs_services_with_old_{nodeid,userid} store keys)
        # or guarded by its owner (the cert store, by CertMgr).
        #
        # The mon auth entities are per daemon except create_keyring()'s:
        # get_daemon_user() returns the bare service name unless the service
        # is in nfs_services_with_old_userid, so every daemon of a service
        # shares one entity. That is safe only because 'auth get-or-create' is
        # idempotent and the caps depend on the spec, not on the daemon - caps
        # differing per daemon would make concurrent calls fight over it.
        daemon_spec = deploy_ctx.daemon_spec
        assert self.TYPE == daemon_spec.daemon_type
        daemon_spec.final_config, daemon_spec.deps = self.generate_config(deploy_ctx)
        return daemon_spec

    def get_daemon_nodeid(self, service_name: str, rank: Optional[int]) -> str:
        out = self.mgr.get_store('nfs_services_with_old_nodeid')
        if out and service_name in out.split(','):
            return f'{service_name}.{rank}'
        return str(rank)

    def get_daemon_user(self, service_name: str, daemon_id: str) -> str:
        out = self.mgr.get_store('nfs_services_with_old_userid')
        if out and service_name in out.split(','):
            return f'nfs.{daemon_id}'
        return f'{service_name}'

    @staticmethod
    def _extra_ceph_conf(spec: NFSServiceSpec) -> Optional[str]:
        strand = spec.objecter_dispatch_to_session_strand

        conf_lines = [
            '[client]',
            f'\tobjecter_dispatch_to_session_strand = {str(strand).lower()}',
        ]

        if spec.enable_cephfs_client_log:
            level = 10 if spec.cephfs_client_log_level is None else spec.cephfs_client_log_level
            conf_lines.append(f'\tdebug client = {level}')
            conf_lines.append('\tlog file = /var/log/ceph/$name.$pid.log')

        return '\n'.join(conf_lines) + '\n'

    def _get_cephfs_client_log_dir(self, spec: NFSServiceSpec) -> str:
        if spec.cephfs_client_log_dir:
            return spec.cephfs_client_log_dir
        return f'/var/log/ceph/{self.mgr._cluster_fsid}'

    def _validate_rdma_support(self, host: str, bind_addr: str) -> None:
        """Check that host can serve NFS over RDMA on bind_addr.

        Raises OrchestratorError if it cannot, and warns if RDMA traffic on
        bind_addr is only partly covered by RDMA-capable devices.
        """
        from cephadm.serve import CephadmServe

        # During a cluster upgrade, prepare_create() runs on the asyncio
        # event-loop thread; a nested wait_async(cephadm list-rdma) there would
        # block the loop. Skip the check while upgrade_state is set. Revisit
        # this with the change that moves prepare_create() to worker threads:
        # off the event-loop thread the reason no longer applies.
        if self.mgr.upgrade.upgrade_state is not None:
            self.mgr.log.info('NFS: RDMA list-rdma skipped (cluster upgrade in progress)')
            return

        rdma_devices = self.mgr.wait_async(
            CephadmServe(self.mgr).get_rdma_devices(host)
        )
        if not rdma_devices:
            raise OrchestratorError(
                f'NFS RDMA is enabled but host {host} has no RDMA devices. '
                "Run 'cephadm list-rdma' on the host to verify RDMA is available."
            )
        if not bind_addr:
            return

        bind_ip = bind_addr.split('/')[0]
        iface = self.mgr.cache.get_interface_for_ip(host, bind_ip)
        rdma_netdevs = {d.get('netdev', '') for d in rdma_devices}
        if not iface or iface in rdma_netdevs:
            return

        # the IP may sit on a bond, in which case the RDMA netdev is one of the
        # bond's member devices, not the bond itself
        members = self.mgr.get_bond_members(host, iface)
        if not members:
            raise OrchestratorError(
                f'NFS RDMA is enabled with bind address {bind_addr} on host {host}, '
                f'but interface {iface} (for this IP) is not RDMA-capable. '
                f'RDMA netdevs on host: {sorted(rdma_netdevs)}. '
                "Use an IP on an RDMA-capable interface or run 'rdma link show' on the host."
            )

        rdma_members = members & rdma_netdevs
        if not rdma_members:
            raise OrchestratorError(
                f'NFS RDMA is enabled with bind address {bind_addr} on host {host}, '
                f'but no member device of bond {iface} (for this IP) is RDMA-capable. '
                f'Members of {iface}: {sorted(members)}. '
                f'RDMA netdevs on host: {sorted(rdma_netdevs)}. '
                "Use an IP on an RDMA-capable interface or run 'rdma link show' on the host."
            )

        if rdma_members != members:
            logger.warning(
                'NFS RDMA is enabled with bind address %s on host %s, but only '
                'some member devices of bond %s are RDMA-capable: %s of %s. '
                'RDMA traffic may fail when it is sent over a member that is not '
                'RDMA-capable.',
                bind_addr, host, iface,
                sorted(rdma_members), sorted(members),
            )

    def generate_config(
            self,
            deploy_ctx: DaemonDeployContext,
    ) -> Tuple[Dict[str, Any], List[str]]:
        daemon_spec = deploy_ctx.daemon_spec
        spec = deploy_ctx.service_spec
        assert self.TYPE == daemon_spec.daemon_type
        super().prepare_certificates(daemon_spec)
        daemon_type = daemon_spec.daemon_type
        daemon_id = daemon_spec.daemon_id
        host = daemon_spec.host
        nfs_spec = cast(
            NFSServiceSpec,
            spec if spec is not None else self.mgr.spec_store[daemon_spec.service_name].spec,
        )

        nodeid = self.get_daemon_nodeid(nfs_spec.service_name(), daemon_spec.rank)

        nfs_idmap_conf = '/etc/ganesha/idmap.conf'

        # create the RADOS recovery pool keyring
        rados_user = self.get_daemon_user(daemon_spec.service_name, daemon_id)
        rados_keyring = self.create_keyring(daemon_spec, rados_user)

        # ensure rank is known to ganesha
        self.mgr.log.info(
            'Ensuring %s is in the ganesha grace table for service %s', nodeid, daemon_spec.service_name
        )
        self.run_grace_tool(nfs_spec, 'add', nodeid)

        port = daemon_spec.ports[0] if daemon_spec.ports else 2049
        monitoring_ip: Optional[str] = None
        monitoring_port: Optional[int] = None
        if nfs_spec.enable_nfs_metrics:
            monitoring_ip, monitoring_port = self.get_monitoring_details(
                daemon_spec.service_name, host, daemon_spec)

        # create the RGW keyring
        rgw_user = f'{daemon_type}.{daemon_id}-rgw'
        rgw_keyring = self.create_rgw_keyring(daemon_spec)
        bind_addr = ''

        if nfs_spec.virtual_ip and not nfs_spec.enable_haproxy_protocol:
            # keepalive_only mode: prioritize virtual_ip
            bind_addr = nfs_spec.virtual_ip
            daemon_spec.port_ips = {str(port): nfs_spec.virtual_ip}
            # update daemon nfs_spec ip for prometheus, as monitoring will happen on this
            # ip, if no monitor ip specified
            daemon_spec.ip = bind_addr
        elif daemon_spec.ip:
            # daemon_spec.ip is already set by scheduler from ip_addrs if specified
            bind_addr = daemon_spec.ip
            daemon_spec.port_ips = {str(port): daemon_spec.ip}
        if not bind_addr:
            logger.warning(f'Bind address in {daemon_type}.{daemon_id}\'s ganesha conf is defaulting to empty')
        else:
            logger.debug("using haproxy bind address: %r", bind_addr)

        if nfs_spec.enable_rdma:
            self._validate_rdma_support(host, bind_addr)

        if nfs_spec.enable_nfs_metrics and monitoring_ip:
            daemon_spec.port_ips.update({str(monitoring_port): monitoring_ip})

        ceph_nodes = []
        hosts = get_placement_hosts(nfs_spec, self.mgr.cache.get_schedulable_hosts(), self.mgr.cache.get_draining_hosts())
        for host in hosts:
            host_ip = self.mgr.inventory.get_addr(host.hostname)
            ceph_nodes.append(host_ip)

        cluster_qos_port = None
        if daemon_spec.ports and len(daemon_spec.ports) > 2:
            cluster_qos_port = daemon_spec.ports[2]
        elif nfs_spec.cluster_qos_port:
            cluster_qos_port = nfs_spec.cluster_qos_port

        add_kmip_block = (nfs_spec.kmip_cert and nfs_spec.kmip_key and nfs_spec.kmip_ca_cert and nfs_spec.kmip_host_list)

        # generate the ganesha config
        rdma_port = None
        if nfs_spec.enable_rdma and daemon_spec.ports and len(daemon_spec.ports) > 3:
            rdma_port = daemon_spec.ports[3]
        elif nfs_spec.enable_rdma:
            rdma_port = nfs_spec.rdma_port

        def get_ganesha_conf() -> str:
            context: Dict[str, Any] = {
                "user": rados_user,
                "nodeid": nodeid,
                "pool": POOL_NAME,
                "namespace": nfs_spec.service_id,
                "rgw_user": rgw_user,
                "url": f'rados://{POOL_NAME}/{nfs_spec.service_id}/{nfs_spec.rados_config_name()}',
                # fall back to default NFS port if not present in daemon_spec
                "port": port,
                "monitoring_addr": monitoring_ip,
                "monitoring_port": monitoring_port,
                "cqos_port": cluster_qos_port,
                "bind_addr": bind_addr,
                "haproxy_hosts": [],
                "nfs_idmap_conf": nfs_idmap_conf,
                "enable_nlm": str(nfs_spec.enable_nlm).lower(),
                "enable_rdma": nfs_spec.enable_rdma,
                "rdma_port": rdma_port,
                "cluster_id": self.mgr._cluster_fsid,
                "tls_add": nfs_spec.ssl,
                "tls_ciphers": nfs_spec.tls_ciphers,
                "tls_min_version": nfs_spec.tls_min_version,
                "tls_ktls": nfs_spec.tls_ktls,
                "tls_debug": nfs_spec.tls_debug,
                "kmip_addrs": nfs_spec.kmip_host_list if add_kmip_block else None,
                "ceph_nodes": ceph_nodes,
                "protocols": "3, 4" if nfs_spec.enable_nfsv3 else "4",
                "enable_nfs_metrics": nfs_spec.enable_nfs_metrics,
                "use_old_nodeid": False if nodeid.isdigit() else True,
                "enable_client_object_cache": nfs_spec.enable_client_object_cache,
                "client_object_cache_size": (
                    with_units_to_int(str(nfs_spec.client_object_cache_size))
                    if nfs_spec.client_object_cache_size is not None else None
                ),
                "client_object_cache_max_dirty": (
                    with_units_to_int(str(nfs_spec.client_object_cache_max_dirty))
                    if nfs_spec.client_object_cache_max_dirty is not None else None
                ),
                "mem_stats_disable": nfs_spec.mem_stats_disable,
                "clients_per_pool": nfs_spec.clients_per_pool,
                "ceph_nodeid": daemon_id
            }
            if nfs_spec.enable_haproxy_protocol:
                context["haproxy_hosts"] = self._haproxy_hosts()
                if nfs_spec.virtual_ip and nfs_spec.virtual_ip not in context["haproxy_hosts"]:
                    context["haproxy_hosts"].append(nfs_spec.virtual_ip)
                logger.debug("selected haproxy_hosts: %r", context["haproxy_hosts"])
            return self.mgr.template.render('services/nfs/ganesha.conf.j2', context)

        # generate the idmap config
        def get_idmap_conf() -> str:
            idmap_conf = nfs_spec.idmap_conf
            output = ''
            if idmap_conf is not None:
                cp = ConfigParser()
                out = StringIO()
                cp.read_dict(idmap_conf)
                cp.write(out)
                out.seek(0)
                output = out.read()
                out.close()
            return output

        # generate the cephadm config json
        def get_cephadm_config() -> Dict[str, Any]:
            config: Dict[str, Any] = {}
            config['pool'] = POOL_NAME
            config['namespace'] = nfs_spec.service_id
            config['userid'] = rados_user
            config['extra_args'] = ['-N', 'NIV_EVENT']
            config['files'] = {
                'ganesha.conf': get_ganesha_conf(),
                'idmap.conf': get_idmap_conf()
            }

            if add_kmip_block:
                for kmip_cert_key_field in [
                    'kmip_cert',
                    'kmip_key',
                    'kmip_ca_cert',
                ]:
                    config['files'][f'{kmip_cert_key_field}.pem'] = getattr(nfs_spec, kmip_cert_key_field)

            if nfs_spec.ssl:
                tls_creds = self.get_certificates(
                    daemon_spec,
                    ips=self.get_certificate_ips(nfs_spec, daemon_spec),
                    ca_cert_required=True,
                )
                config['files'].update({
                    'tls_cert.pem': tls_creds.cert,
                    'tls_key.pem': tls_creds.key,
                    'tls_ca_cert.pem': tls_creds.ca_cert,
                })

            config.update(
                self.get_config_and_keyring(
                    daemon_type, daemon_id,
                    keyring=rados_keyring,
                    host=host,
                    extra_ceph_config=self._extra_ceph_conf(nfs_spec),
                )
            )
            if nfs_spec.enable_cephfs_client_log:
                config['enable_cephfs_client_log'] = True
                config['cephfs_client_log_dir'] = self._get_cephfs_client_log_dir(nfs_spec)
            config['rgw'] = {
                'cluster': 'ceph',
                'user': rgw_user,
                'keyring': rgw_keyring,
            }
            config['enable_rdma'] = nfs_spec.enable_rdma
            config['log_to_file'] = nfs_spec.log_to_file
            logger.debug('Generated cephadm config-json: %s' % config)
            return config

        return get_cephadm_config(), self.get_dependencies(
            self.mgr, nfs_spec, daemon_spec.daemon_type)

    def pre_daemon_service_config(self, spec: ServiceSpec) -> None:
        nfs_spec = cast(NFSServiceSpec, spec)
        self.config(nfs_spec)
        self.create_rados_config_obj(nfs_spec)

    def create_rados_config_obj(self,
                                spec: NFSServiceSpec,
                                clobber: bool = False) -> None:
        config_file_data = None
        objname = spec.rados_config_name()
        cmd = [
            'rados',
            '-n', f"mgr.{self.mgr.get_mgr_id()}",
            '-k', str(self.mgr.get_ceph_option('keyring')),
            '-p', POOL_NAME,
            '--namespace', cast(str, spec.service_id),
        ]
        result = subprocess.run(
            cmd + ['get', objname, '-'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            timeout=10)
        if not result.returncode and not clobber:
            logger.info('Rados config object exists: %s' % objname)
            config_file_data = result.stdout
        else:
            logger.info('Creating rados config object: %s' % objname)
            result = subprocess.run(
                cmd + ['put', objname, '-'],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                timeout=10)
            if result.returncode:
                self.mgr.log.warning(
                    f'Unable to create rados config object {objname}: {result.stderr.decode("utf-8")}'
                )
                raise RuntimeError(result.stderr.decode("utf-8"))
        if spec.cluster_qos_config:
            # set cluster level qos config
            from nfs.cluster import config_cluster_qos_from_dict
            assert spec.service_id
            update_obj = False
            if config_file_data and 'qosconf-nfs' in config_file_data.decode('utf-8'):
                update_obj = True

            config_cluster_qos_from_dict(
                mgr=self.mgr,
                cluster_id=spec.service_id,
                qos_dict=spec.cluster_qos_config,
                update_existing_obj=update_obj
            )

    def get_auth_entity(self, daemon_id: str, host: str = "", rados_user: str = '') -> AuthEntity:
        if rados_user:
            return AuthEntity(f'client.{rados_user}')
        return AuthEntity(f'client.{self.TYPE}.{daemon_id}')

    def create_keyring(self, daemon_spec: CephadmDaemonDeploySpec, rados_user: str) -> str:
        daemon_id = daemon_spec.daemon_id
        spec = cast(NFSServiceSpec, self.mgr.spec_store[daemon_spec.service_name].spec)
        entity: AuthEntity = self.get_auth_entity(daemon_id, rados_user=rados_user)

        osd_caps = 'allow rw pool=%s namespace=%s' % (POOL_NAME, spec.service_id)

        logger.info('Creating key for %s' % entity)
        keyring = self.get_keyring_with_caps(entity,
                                             ['mon', 'allow r',
                                              'osd', osd_caps])

        return keyring

    def create_rgw_keyring(self, daemon_spec: CephadmDaemonDeploySpec) -> str:
        daemon_id = daemon_spec.daemon_id
        entity: AuthEntity = self.get_auth_entity(f'{daemon_id}-rgw')

        logger.info('Creating key for %s' % entity)
        # the profile grants nothing on a mon or osd that predates it
        osdmap = self.mgr.get('osd_map')
        release = osdmap.get('require_osd_release', 'argonaut')
        if utils.ceph_release_to_major(release) >= RGW_PROFILE_RELEASE:
            osd_caps = 'profile rgw'
        else:
            osd_caps = 'allow rwx tag rgw *=*'
        keyring = self.get_keyring_with_caps(entity,
                                             ['mon', 'allow r',
                                              'osd', osd_caps])

        return keyring

    def run_grace_tool(self,
                       spec: NFSServiceSpec,
                       action: str,
                       nodeid: str = '') -> str:
        # write a temp keyring and referencing config file.  this is a kludge
        # because the ganesha-grace-tool can only authenticate as a client (and
        # not a mgr).  Also, it doesn't allow you to pass a keyring location via
        # the command line, nor does it parse the CEPH_ARGS env var.
        # The id includes the nodeid because this runs concurrently for the
        # daemons of one service (one nodeid each) and every call removes its
        # own temporary entity when it ends.
        tmp_id = f'mgr.nfs.grace.{spec.service_name()}'
        if nodeid:
            tmp_id += f'.{nodeid}'
        entity = AuthEntity(f'client.{tmp_id}')
        keyring = self.get_keyring_with_caps(
            entity,
            ['mon', 'allow r', 'osd', f'allow rwx pool {POOL_NAME}']
        )
        tmp_keyring = tempfile.NamedTemporaryFile(mode='w', prefix='mgr-grace-keyring')
        os.fchmod(tmp_keyring.fileno(), 0o600)
        tmp_keyring.write(keyring)
        tmp_keyring.flush()
        tmp_conf = tempfile.NamedTemporaryFile(mode='w', prefix='mgr-grace-conf')
        tmp_conf.write(self.mgr.get_minimal_ceph_conf())
        tmp_conf.write(f'\tkeyring = {tmp_keyring.name}\n')
        tmp_conf.flush()
        try:
            cmd: List[str] = [
                'ganesha-rados-grace',
                '--cephconf', tmp_conf.name,
                '--userid', tmp_id,
                '--pool', POOL_NAME,
                '--ns', cast(str, spec.service_id),
                action, nodeid,
            ]
            self.mgr.log.debug(cmd)
            result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    timeout=10)
            if result.returncode:
                stderr = result.stderr.decode("utf-8")
                self.mgr.log.warning(
                    'ganesha-rados-grace tool failed for service %s, err: %s rc: %s',
                    spec.service_name(), stderr, result.returncode
                )
                if action == 'remove' and 'Failure: -126' in stderr:
                    self.mgr.log.info(
                        'Ignore ganesha-rados-grace tool remove failure as %s does not exists for %s service',
                        nodeid, spec.service_name()
                    )
                    return ''

                raise RuntimeError(f'grace tool failed for service {spec.service_name()}: {stderr}')
            return result.stdout.decode("utf-8")

        finally:
            self.mgr.check_mon_command({
                'prefix': 'auth rm',
                'entity': entity,
            })

    def remove_rgw_keyring(self, daemon: DaemonDescription) -> None:
        assert daemon.daemon_id is not None
        daemon_id: str = daemon.daemon_id
        entity: AuthEntity = self.get_auth_entity(f'{daemon_id}-rgw')

        logger.info(f'Removing key for {entity}')
        self.mgr.check_mon_command({
            'prefix': 'auth rm',
            'entity': entity,
        })

    def remove_nfs_keyring(self, service_name: str, daemon_id: str) -> None:
        rados_user = self.get_daemon_user(service_name, daemon_id)
        entity = self.get_auth_entity(daemon_id, rados_user=rados_user)

        # as new auth entity is common across cluster, we will need to delete it for last daemon
        if rados_user == service_name and self.mgr.cache.get_daemons_by_service(service_name):
            logger.debug(f'Not removing key for {entity} as daemons still exists')
            return

        logger.info(f'Removing key for {entity}')
        ret, out, err = self.mgr.mon_command({
            'prefix': 'auth rm',
            'entity': entity,
        })

    def remove_keyring(self, daemon: DaemonDescription) -> None:
        assert daemon.daemon_id is not None
        daemon_id: str = daemon.daemon_id
        service_name = daemon.service_name()

        self.remove_nfs_keyring(service_name, daemon_id)

    def post_remove(self, daemon: DaemonDescription, is_failed_deploy: bool) -> None:
        super().post_remove(daemon, is_failed_deploy=is_failed_deploy)
        self.remove_rgw_keyring(daemon)
        self.remove_keyring(daemon)

    def ok_to_stop(self,
                   daemon_ids: List[str],
                   force: bool = False,
                   known: Optional[List[str]] = None) -> HandleCommandResult:
        # if only 1 nfs, alert user (this is not passable with --force)
        warn, warn_message = self._enough_daemons_to_stop(self.TYPE, daemon_ids, 'NFS', 1, True)
        if warn:
            return HandleCommandResult(-errno.EBUSY, '', warn_message)

        # if reached here, there is > 1 nfs daemon.
        if force:
            return HandleCommandResult(0, warn_message, '')

        # if reached here, > 1 nfs daemon and no force flag.
        # Provide warning
        warn_message = "WARNING: Removing NFS daemons can cause clients to lose connectivity. "
        return HandleCommandResult(-errno.EBUSY, '', warn_message)

    def ok_to_upgrade(self,
                      to_upgrade: str,
                      known: Optional[List[str]] = None) -> HandleCommandResult:
        """Check via gRPC if the NFS daemon is safe to upgrade.

        Args:
            to_upgrade: daemon name e.g. "nfs.mynfs.0.0.ceph-node-0.xxx"
            known:      output list — daemon name appended if safe
        """

        try:
            daemon = self.mgr.cache.get_daemon(to_upgrade)
        except Exception:
            return HandleCommandResult(
                -errno.EINVAL, '',
                f'Upgrade: cannot find daemon {to_upgrade}'
            )
        if daemon.daemon_type != 'nfs':
            return HandleCommandResult(
                -errno.EINVAL, '',
                f'Upgrade: {to_upgrade} is not an NFS daemon'
            )

        grpc_port = self._get_grpc_port(daemon)

        if daemon.rank is None:
            return HandleCommandResult(
                -errno.EINVAL, '',
                f'Upgrade: daemon {to_upgrade} has no rank assigned'
            )
        ganesha_id = daemon.rank

        try:
            svc_name = daemon.service_name()
            ca_cert = self.mgr.cert_mgr.get_root_ca()
            client_cert = self.mgr.cert_mgr.get_cert(NFS_GRPC_CLIENT_CERT, service_name=svc_name)
            client_key = self.mgr.cert_mgr.get_key(NFS_GRPC_CLIENT_KEY, service_name=svc_name)

            if not (ca_cert and client_cert and client_key):
                return HandleCommandResult(
                    -errno.EINVAL, '',
                    f'TLS certs not found for {svc_name}'
                )

            credentials = grpc.ssl_channel_credentials(
                root_certificates=ca_cert.encode(),
                private_key=client_key.encode(),
                certificate_chain=client_cert.encode(),
            )
            assert daemon.hostname is not None
            host_ip = self.mgr.inventory.get_addr(daemon.hostname)
            with grpc.secure_channel(f'{wrap_ipv6(host_ip)}:{grpc_port}', credentials) as channel:
                stub = NfsUpgradeStub(channel)
                request = OkToUpgradeRequest(ganesha_id=ganesha_id)
                response = stub.OkToUpgrade(request)

        except Exception as e:
            err_msg = e.code().name if isinstance(e, grpc.RpcError) else str(e)
            return HandleCommandResult(-errno.EBUSY, '', err_msg)

        if not response.ok_to_upgrade:
            return HandleCommandResult(
                -errno.EBUSY, '',
                f'Upgrade: NFS-Ganesha says {to_upgrade} is not safe to upgrade yet'
            )

        if known is not None:
            known.append(to_upgrade)

        logger.info(f'Upgrade: {to_upgrade} is safe to upgrade')
        return HandleCommandResult(0, '', '')

    def _get_grpc_port(self, daemon: 'DaemonDescription') -> int:
        """Return the gRPC server port for this NFS daemon."""
        return get_grpc_port()

    def _is_tsm_enabled(self, service_name: str) -> bool:
        """Return True if TSM is enabled for the given NFS service."""
        try:
            spec = cast(NFSServiceSpec, self.mgr.spec_store[service_name].spec)
            return bool(getattr(spec, 'enable_tsm', False))
        except Exception:
            return False

    def _wait_for_ok_to_upgrade(self, d: 'DaemonDescription') -> bool:
        """Retry ok_to_upgrade up to 2 times, then fall back to traditional.

        Currently the NFS gRPC API does not return differentiated errors,
        so we retry twice to handle transient server unavailability.
        This will need to be updated once NFS-Ganesha starts returning
        multiple error types that require different handling.
        """
        tries = 2
        while tries > 0:
            us = self.mgr.upgrade.upgrade_state
            if not us or us.paused:
                return False

            r = self.ok_to_upgrade(to_upgrade=d.name())

            if not r.retval:
                logger.info(f'Upgrade: {d.name()} is safe to upgrade')
                return True

            logger.info(
                f'Upgrade: ok-to-upgrade not ready for {d.name()} '
                f'(attempt {3 - tries}/2): {r.stderr}'
            )
            time.sleep(2)
            tries -= 1

        logger.warning(
            f'Upgrade: ok-to-upgrade failed for {d.name()} after 2 attempts, '
            f'proceeding with traditional upgrade'
        )
        self._skip_grpc_clusters.add(d.service_name())
        return True

    async def _async_check_cluster(
            self,
            cluster_name: str,
            d_entry: tuple,
    ) -> Dict[str, Any]:
        """Check ok_to_upgrade for one daemon in one cluster.
        Runs as one task inside asyncio.gather().
        Uses _wait_for_ok_to_upgrade for retry/pause logic (4 retries, then fallback).
        Uses to_thread so the blocking call doesn't freeze the event loop."""
        d = d_entry[0]
        ok = await to_thread(self._wait_for_ok_to_upgrade, d)
        return {
            'cluster_name': cluster_name,
            'd_entry': d_entry,
            'ok': ok,
        }

    def _clear_legacy_nfs_store_markers(self, service_name: str) -> None:
        # Keep these markers until daemon post_remove has finished so
        # get_daemon_user()/get_daemon_nodeid() still resolve legacy entities.
        mon_keys = ['nfs_services_with_old_nodeid', 'nfs_services_with_old_userid']
        for key in mon_keys:
            nfs_services = self.mgr.get_store(key)
            if nfs_services:
                nfs_services = nfs_services.split(',')
                if service_name in nfs_services:
                    nfs_services.remove(service_name)
                    val = ','.join(nfs_services) if nfs_services else None
                    self.mgr.set_store(key, val)

    def purge(self, service_name: str) -> None:
        # Clear after all daemons are gone (post_remove already cleaned keys).
        self._clear_legacy_nfs_store_markers(service_name)

        if service_name not in self.mgr.spec_store:
            return
        spec = cast(NFSServiceSpec, self.mgr.spec_store[service_name].spec)

        logger.info(f'Removing grace file for {service_name}')
        cmd = [
            'rados',
            '-n', f"mgr.{self.mgr.get_mgr_id()}",
            '-k', str(self.mgr.get_ceph_option('keyring')),
            '-p', POOL_NAME,
            '--namespace', cast(str, spec.service_id),
            'rm', 'grace',
        ]
        try:
            result = subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=10
            )
        except Exception as e:
            err_msg = f'Got unexpected exception trying to remove ganesha grace file for nfs.{spec.service_id} service: {str(e)}'
            self.mgr.log.warning(err_msg)
            raise OrchestratorError(err_msg)
        if result.returncode:
            if "No such file" in result.stderr.decode('utf-8'):
                logger.info(f'Grace file for nfs.{spec.service_id} already deleted')
            else:
                err_msg = f'Failed to remove ganesha grace file for nfs.{spec.service_id} service: {result.stderr.decode("utf-8")}'
                self.mgr.log.warning(err_msg)
                raise OrchestratorError(err_msg)

    def _haproxy_hosts(self) -> List[str]:
        # NB: Ideally, we would limit the list to IPs on hosts running
        # haproxy/ingress only, but due to the nature of cephadm today
        # we'd "only know the set of haproxy hosts after they've been
        # deployed" (quoth @adk7398). As it is today we limit the list
        # of hosts we know are managed by cephadm. That ought to be
        # good enough to prevent acceping haproxy protocol messages
        # from "rouge" systems that are not under our control. At
        # least until we learn otherwise.
        cluster_ips: Set[str] = set()
        for host in self.mgr.inventory.keys():
            default_addr = self.mgr.inventory.get_addr(host)
            cluster_ips.add(default_addr)
            nets = self.mgr.cache.networks.get(host)
            if not nets:
                continue
            for subnet, iface in nets.items():
                ip_subnet = ipaddress.ip_network(subnet)
                if ipaddress.ip_address(default_addr) in ip_subnet:
                    continue  # already present
                if ip_subnet.is_loopback or ip_subnet.is_link_local:
                    continue  # ignore special subnets
                addrs: List[str] = sum((addr_list for addr_list in iface.values()), [])
                if addrs:
                    # one address per interface/subnet is enough
                    cluster_ips.add(addrs[0])
        return list(cluster_ips)

    def get_monitoring_details(
        self,
        service_name: str,
        host: str,
        daemon_spec: Optional['CephadmDaemonDeploySpec'] = None
    ) -> Tuple[Optional[str], Optional[int]]:
        spec = cast(NFSServiceSpec, self.mgr.spec_store[service_name].spec)

        # For colocation, use the incremented monitoring port from daemon_spec.ports[1] if available
        # Otherwise fall back to the spec's monitoring_port
        if daemon_spec and daemon_spec.ports and len(daemon_spec.ports) > 1:
            monitoring_port = daemon_spec.ports[1]
        else:
            monitoring_port = spec.monitoring_port if spec.monitoring_port else 9587

        # check if monitor needs to be bind on specific ip
        monitoring_addr = spec.monitoring_ip_addrs.get(host) if spec.monitoring_ip_addrs else None

        if monitoring_addr:
            try:
                ip = ipaddress.ip_address(monitoring_addr)

                # Fetch host IPs once and normalize to strings
                host_ips = set(self.mgr.cache.get_host_network_ips(host))

                # Allow loopback addresses without requiring them on an interface
                if not ip.is_loopback and str(ip) not in host_ips:
                    logger.debug(
                        f"Monitoring IP {monitoring_addr} is not configured on host {host}."
                    )
                    monitoring_addr = None

            except ValueError:
                logger.warning(
                    f"Invalid monitoring IP address {monitoring_addr} for host {host}."
                )
                monitoring_addr = None
        if not monitoring_addr and spec.monitoring_networks:
            monitoring_addr = self.mgr.get_first_matching_network_ip(host, spec, spec.monitoring_networks)
            if not monitoring_addr:
                logger.debug(f"No IP address found in the network {spec.monitoring_networks} on host {host}.")
        return monitoring_addr, monitoring_port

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
        def is_default_value_dep(dep: str) -> bool:
            # Ignoring False and None as both represent an unset/default option
            if ':' not in dep:
                return False
            return dep.split(':', 1)[1].strip() in ('False', 'None')

        if curr_deps == last_deps:
            return utils.NextDaemonStep(scheduled_action)
        sym_diff = {
            d for d in set(curr_deps).symmetric_difference(last_deps)
            if not is_default_value_dep(d)
        }
        if not sym_diff:
            return utils.NextDaemonStep(scheduled_action)
        logger.info(
            'Reconfigure wanted %s: deps %r -> %r (diff %r)',
            spec.service_name() if spec else daemon_type,
            last_deps,
            curr_deps,
            sym_diff,
        )
        # Placement-only change (ceph_nodes): push updated ganesha.conf
        # and signal ganesha.nfsd to reload via SIGHUP instead of a full
        # container restart or redeploy.
        only_ceph_nodes_updated = all(
            s.startswith('ceph_nodes:') for s in sym_diff
        )
        if only_ceph_nodes_updated:
            logger.info(
                'Reconfigure NFS with SIGHUP due to ceph_nodes change (%s)',
                spec.service_name() if spec else daemon_type,
            )
            return utils.NextDaemonStep(
                utils.Action.RECONFIG,
                skip_restart_for_reconfig=True,
                send_signal_to_daemon='SIGHUP',
            )
        action = utils.Action.RECONFIG
        # check what has changed, based on that decide action
        only_kmip_updated = all(s.startswith('kmip') for s in sym_diff)
        if not only_kmip_updated:
            action = utils.Action.REDEPLOY
        else:
            return utils.NextDaemonStep(
                utils.Action.RECONFIG,
                skip_restart_for_reconfig=True,
                send_signal_to_daemon='SIGHUP',
            )
        return utils.NextDaemonStep(action)
