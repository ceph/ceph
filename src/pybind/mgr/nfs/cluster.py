import ipaddress
import json
import logging
import re
import socket
from typing import cast, Dict, List, Any, Optional, Tuple, TYPE_CHECKING, Union

from ceph.deployment.utils import wrap_ipv6

try:
    import grpc  # type: ignore
    from .nfs_grpc_stub import NfsUpgradeStub, OkToUpgradeRequest, get_grpc_port
    GRPC_AVAILABLE = True
except ImportError:
    GRPC_AVAILABLE = False

from mgr_module import NFS_POOL_NAME as POOL_NAME
from ceph.deployment.service_spec import (
    IngressSpec,
    NFSServiceSpec,
    PlacementSpec,
    ServiceSpec,
)
from object_format import ErrorResponse

import orchestrator
from orchestrator.module import IngressType

from .exception import NFSInvalidOperation, ClusterNotFound, NFSObjectNotFound
from .utils import (
    ManualRestartRequired,
    NonFatalError,
    available_clusters,
    conf_obj_name,
    get_nfs_spec_for_cluster,
    restart_nfs_service,
    redeploy_nfs_service,
    user_conf_obj_name,
    USER_CONF_PREFIX,
    qos_conf_obj_name,
    normalize_auth_entity,
    entity_belongs_to_nfs_cluster)
from .rados_utils import NFSRados
from .ganesha_conf import format_block, GaneshaConfParser
from .qos_conf import (
    QOS,
    QOSType,
    QOSBandwidthControl,
    QOSOpsControl,
    QOSParams,
    validate_clust_qos_msg_interval)

if TYPE_CHECKING:
    from nfs.module import Module
    from mgr_module import MgrModule


log = logging.getLogger(__name__)

ROTATE_KEY_SELECTION_REQUIRED = (
    "no keys selected for rotation. Rotating cephx keys must be requested "
    "explicitly, so pass exactly one of:\n"
    "  --all-daemon-and-export-keys: rotate every auth entity belonging to NFS "
    "cluster {cluster_id}, that is the daemon keyrings and the CephFS "
    "export keyrings\n"
    "  --auth-entities <entity> [<entity>...]: rotate only the listed entities. "
    "The names must match the entity names reported by `ceph auth ls` and must "
    "belong to NFS cluster {cluster_id}\n"
    "Note that rotating a subset leaves the cluster with a mix of old and new "
    "keys"
)


def _backend_ports_from_daemon(ports: Optional[List[int]]) -> Dict[str, Optional[int]]:
    """Map NFS daemon ports to named fields.

    NFSServiceSpec.get_port_start() orders ports as:
    data/nfs, monitoring, cluster_qos, and optionally rdma. Colocated
    daemons can use different values than the base service-spec ports, so
    callers should prefer these per-daemon values over the cluster spec.
    """
    port_list = list(ports or [])
    result: Dict[str, Optional[int]] = {
        'port': port_list[0] if port_list else None,
    }
    if len(port_list) > 1:
        result['monitoring_port'] = port_list[1]
    if len(port_list) > 3:
        result['rdma_port'] = port_list[3]
    return result


def _is_log_only_config(nfs_config: str) -> bool:
    """Return True if nfs_config contains only LOG block(s).

    NFS-Ganesha picks up LOG changes via RADOS watch/notify without
    requiring a daemon restart.  If the config is empty, unparseable,
    or contains any non-LOG top-level block, return False so the caller
    falls back to the safe restart path.
    """
    try:
        blocks = GaneshaConfParser(nfs_config).parse()
    except Exception:
        log.warning("Failed to parse user config, assuming restart is needed")
        return False
    if not blocks:
        return False
    block_names = [b.block_name for b in blocks]
    log.debug("Parsed user config blocks: %s", block_names)
    return all(name == 'LOG' for name in block_names)


def resolve_ip(hostname: str) -> str:
    # Tolerate the legacy mgr/rook get_hosts() format ("<ip>/<hostname>"),
    # which older Rook backends may still produce; take just the address.
    hostname = hostname.split("/")[0]
    try:
        r = socket.getaddrinfo(hostname, None, flags=socket.AI_CANONNAME,
                               type=socket.SOCK_STREAM)
        # pick first v4 IP, if present
        for a in r:
            if a[0] == socket.AF_INET:
                return a[4][0]
        return r[0][4][0]
    except socket.gaierror as e:
        raise NFSInvalidOperation(f"Cannot resolve IP for host {hostname}: {e}")


def create_ganesha_pool(mgr: 'MgrModule') -> None:
    pool_list = [p['pool_name'] for p in mgr.get_osdmap().dump().get('pools', [])]
    if POOL_NAME not in pool_list:
        mgr.check_mon_command({'prefix': 'osd pool create',
                               'pool': POOL_NAME,
                               'yes_i_really_mean_it': True})
        mgr.check_mon_command({'prefix': 'osd pool application enable',
                               'pool': POOL_NAME,
                               'app': 'nfs'})
        log.debug("Successfully created nfs-ganesha pool %s", POOL_NAME)


def config_cluster_qos_from_dict(
    mgr: 'MgrModule',
    cluster_id: str,
    qos_dict: Dict[str, Union[str, bool, int]],
    update_existing_obj: bool = False,
) -> None:
    qos_type = qos_dict.get(QOSParams.qos_type.value)
    if not qos_type:
        raise NFSInvalidOperation('qos_type is not specified in qos dict')
    qos_type = QOSType[str(qos_type)]
    clust_qos_msg_interval = int(qos_dict.get(QOSParams.clust_qos_msg_interval.value, 0))
    enable_bw_ctrl = qos_dict.get(QOSParams.enable_bw_ctrl.value)
    combined_bw_ctrl = qos_dict.get(QOSParams.combined_bw_ctrl.value)
    enable_iops_ctrl = qos_dict.get(QOSParams.enable_iops_ctrl.value)
    bw_obj = ops_obj = None
    if enable_bw_ctrl:
        bw_obj = QOSBandwidthControl(
            bool(enable_bw_ctrl),
            bool(combined_bw_ctrl),
            export_writebw=str(qos_dict.get(QOSParams.export_writebw.value, "0")),
            export_readbw=str(qos_dict.get(QOSParams.export_readbw.value, "0")),
            client_writebw=str(qos_dict.get(QOSParams.client_writebw.value, "0")),
            client_readbw=str(qos_dict.get(QOSParams.client_readbw.value, "0")),
            export_rw_bw=str(qos_dict.get(QOSParams.export_rw_bw.value, "0")),
            client_rw_bw=str(qos_dict.get(QOSParams.client_rw_bw.value, "0")),
        )
        bw_obj.qos_bandwidth_checks(qos_type)
    if enable_iops_ctrl:
        ops_obj = QOSOpsControl(
            bool(enable_iops_ctrl),
            max_export_iops=int(qos_dict.get(QOSParams.max_export_iops.value, 0)),
            max_client_iops=int(qos_dict.get(QOSParams.max_client_iops.value, 0)),
        )
        ops_obj.qos_ops_checks(qos_type)

    write_cluster_qos_obj(
        mgr=mgr,
        cluster_id=cluster_id,
        qos_obj=None,
        enable_qos=True,
        clust_qos_msg_interval=clust_qos_msg_interval,
        qos_type=qos_type,
        bw_obj=bw_obj,
        ops_obj=ops_obj,
        update_existing_obj=update_existing_obj
    )


def write_cluster_qos_obj(
    mgr: 'MgrModule',
    cluster_id: str,
    qos_obj: Optional[QOS],
    enable_qos: bool,
    clust_qos_msg_interval: int = 0,
    qos_type: Optional[QOSType] = None,
    bw_obj: Optional[QOSBandwidthControl] = None,
    ops_obj: Optional[QOSOpsControl] = None,
    update_existing_obj: bool = False
) -> None:
    qos_obj_exists = False
    if not qos_obj:
        log.debug(f"Creating new QoS block for cluster {cluster_id}")
        qos_obj = QOS(True, enable_qos, clust_qos_msg_interval, qos_type, bw_obj, ops_obj)
    else:
        log.debug(f"Updating existing QoS block for cluster {cluster_id}")
        qos_obj_exists = True
        qos_obj.enable_qos = enable_qos
        qos_obj.clust_qos_msg_interval = validate_clust_qos_msg_interval(clust_qos_msg_interval)
        qos_obj.qos_type = qos_type
        if bw_obj:
            qos_obj.bw_obj = bw_obj
        if ops_obj:
            qos_obj.ops_obj = ops_obj

    qos_config = format_block(qos_obj.to_qos_block())
    rados_obj = NFSRados(mgr.rados, cluster_id)
    if not qos_obj_exists and not update_existing_obj:
        rados_obj.write_obj(qos_config, qos_conf_obj_name(cluster_id),
                            conf_obj_name(cluster_id))
    else:
        rados_obj.update_obj(qos_config, qos_conf_obj_name(cluster_id),
                             conf_obj_name(cluster_id), should_notify=False)
    log.debug(f"Successfully saved {cluster_id}s QOS bandwidth control config: \n {qos_config}")


class NFSCluster:
    def __init__(self, mgr: 'Module') -> None:
        self.mgr = mgr

    def _call_orch_apply_nfs(
            self,
            cluster_id: str,
            placement: Optional[str] = None,
            virtual_ip: Optional[str] = None,
            ingress_mode: Optional[IngressType] = None,
            port: Optional[int] = None,
            cluster_qos_config: Optional[Dict[str, Union[str, bool, int]]] = None,
            enable_nfsv3: bool = False,
            enable_nfs_metrics: bool = False,
            kmip_cert: Optional[str] = None,
            kmip_key: Optional[str] = None,
            kmip_ca_cert: Optional[str] = None,
            kmip_host_list: Optional[List[Union[str, Dict[str, Union[str, int]]]]] = None,
            ssl: bool = False,
            ssl_cert: Optional[str] = None,
            ssl_key: Optional[str] = None,
            ssl_ca_cert: Optional[str] = None,
            tls_ktls: bool = False,
            tls_debug: bool = False,
            tls_min_version: Optional[str] = None,
            tls_ciphers: Optional[str] = None,
            ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_port: Optional[int] = None,
            enable_rdma: bool = False,
            rdma_port: Optional[int] = None,
            ingress_placement: Optional[str] = None,
            networks: Optional[List[str]] = None,
            clients_per_pool: Optional[int] = None,
    ) -> None:
        if not port:
            port = 2049   # default nfs port
        if virtual_ip:
            # nfs + ingress
            # run NFS on non-standard port
            if not ingress_mode:
                ingress_mode = IngressType.default
            ingress_mode = ingress_mode.canonicalize()
            pspec = PlacementSpec.from_string(placement)
            ingress_pspec = PlacementSpec.from_string(ingress_placement) if ingress_placement else None
            if ingress_mode == IngressType.keepalive_only:
                # enforce count=1 for nfs over keepalive only
                pspec.count = 1
                if ingress_pspec:
                    ingress_pspec.count = 1

            ganesha_port = 10000 + port  # semi-arbitrary, fix me someday
            frontend_port: Optional[int] = port
            virtual_ip_for_ganesha: Optional[str] = None
            keepalive_only: bool = False
            enable_haproxy_protocol: bool = False
            if ingress_mode == IngressType.haproxy_protocol:
                enable_haproxy_protocol = True
            elif ingress_mode == IngressType.keepalive_only:
                keepalive_only = True
                virtual_ip_for_ganesha = virtual_ip.split('/')[0]
                ganesha_port = port
                frontend_port = None

            spec = NFSServiceSpec(service_type='nfs', service_id=cluster_id,
                                  placement=pspec,
                                  # use non-default port so we don't conflict with ingress
                                  port=ganesha_port,
                                  virtual_ip=virtual_ip_for_ganesha,
                                  enable_haproxy_protocol=enable_haproxy_protocol,
                                  cluster_qos_config=cluster_qos_config,
                                  enable_nfsv3=enable_nfsv3,
                                  enable_nfs_metrics=enable_nfs_metrics,
                                  kmip_cert=kmip_cert,
                                  kmip_key=kmip_key,
                                  kmip_ca_cert=kmip_ca_cert,
                                  kmip_host_list=kmip_host_list,
                                  ssl=ssl,
                                  ssl_cert=ssl_cert,
                                  ssl_key=ssl_key,
                                  ssl_ca_cert=ssl_ca_cert,
                                  tls_ktls=tls_ktls,
                                  tls_debug=tls_debug,
                                  tls_min_version=tls_min_version,
                                  tls_ciphers=tls_ciphers,
                                  ip_addrs=ip_addrs,
                                  monitoring_ip_addrs=monitoring_ip_addrs,
                                  monitoring_port=monitoring_port,
                                  enable_rdma=enable_rdma,
                                  rdma_port=rdma_port,
                                  networks=networks,
                                  clients_per_pool=clients_per_pool)
            completion = self.mgr.apply_nfs(spec)
            orchestrator.raise_if_exception(completion)
            ispec = IngressSpec(service_type='ingress',
                                service_id='nfs.' + cluster_id,
                                backend_service='nfs.' + cluster_id,
                                placement=ingress_pspec or pspec,
                                frontend_port=frontend_port,
                                monitor_port=7000 + port,   # semi-arbitrary, fix me someday
                                virtual_ip=virtual_ip,
                                keepalive_only=keepalive_only,
                                enable_haproxy_protocol=enable_haproxy_protocol)
            completion = self.mgr.apply_ingress(ispec)
            orchestrator.raise_if_exception(completion)
        else:
            # standalone nfs
            spec = NFSServiceSpec(service_type='nfs', service_id=cluster_id,
                                  placement=PlacementSpec.from_string(placement),
                                  port=port,
                                  cluster_qos_config=cluster_qos_config,
                                  enable_nfsv3=enable_nfsv3,
                                  enable_nfs_metrics=enable_nfs_metrics,
                                  kmip_cert=kmip_cert,
                                  kmip_key=kmip_key,
                                  kmip_ca_cert=kmip_ca_cert,
                                  kmip_host_list=kmip_host_list,
                                  ssl=ssl,
                                  ssl_cert=ssl_cert,
                                  ssl_key=ssl_key,
                                  ssl_ca_cert=ssl_ca_cert,
                                  tls_ktls=tls_ktls,
                                  tls_debug=tls_debug,
                                  tls_min_version=tls_min_version,
                                  tls_ciphers=tls_ciphers,
                                  ip_addrs=ip_addrs,
                                  monitoring_ip_addrs=monitoring_ip_addrs,
                                  monitoring_port=monitoring_port,
                                  enable_rdma=enable_rdma,
                                  rdma_port=rdma_port,
                                  networks=networks,
                                  clients_per_pool=clients_per_pool)
            completion = self.mgr.apply_nfs(spec)
            orchestrator.raise_if_exception(completion)
        log.debug("Successfully deployed nfs daemons with cluster id %s and placement %s",
                  cluster_id, placement)

    def prepare_cluster_update(
            self,
            existing_nfs: NFSServiceSpec,
            existing_ingress: Optional[IngressSpec],
            cluster_id: str,
            placement: Optional[str] = None,
            virtual_ip: Optional[str] = None,
            ingress_mode: Optional[IngressType] = None,
            port: Optional[int] = None,
            enable_nfsv3: Optional[bool] = None,
            ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_port: Optional[int] = None,
            enable_rdma: Optional[bool] = None,
            rdma_port: Optional[int] = None,
            ingress_placement: Optional[str] = None,
            networks: Optional[List[str]] = None,
    ) -> Tuple[NFSServiceSpec, Optional[IngressSpec]]:
        """Build an updated NFS spec from the deployed spec.

        Fields the editor does not send, such as TLS, KMIP, metrics, and
        monitoring address bindings, stay as they are. Only the requested
        placement, protocol, and ingress settings are replaced.
        """
        spec = cast(NFSServiceSpec, ServiceSpec.from_json(existing_nfs.to_json()))
        # Prefer an explicit port. If omitted, reuse the deployed ingress
        # frontend when HA is present; otherwise keep the NFS service port.
        # Do not infer by subtracting 10000 (standalone listeners above 10000
        # are valid).
        stored_port = getattr(spec, 'port', None)
        if port:
            client_port = port
        elif existing_ingress is not None and not existing_ingress.keepalive_only:
            client_port = existing_ingress.frontend_port or 2049
        else:
            client_port = stored_port or 2049
        if placement is not None:
            spec.placement = PlacementSpec.from_string(placement)
        if networks is not None:
            spec.networks = networks
        if ip_addrs is not None:
            spec.ip_addrs = ip_addrs
        if monitoring_port is not None:
            spec.monitoring_port = int(monitoring_port)
        if enable_rdma is not None:
            spec.enable_rdma = enable_rdma
        if rdma_port is not None:
            spec.rdma_port = int(rdma_port)
        if enable_nfsv3 is not None:
            spec.enable_nfsv3 = enable_nfsv3

        updated_ingress: Optional[IngressSpec] = None
        if virtual_ip:
            if not ingress_mode:
                # Partial updates reuse the deployed VIP without sending mode.
                # Keep the existing ingress type; default only when adding HA.
                if existing_ingress is not None:
                    if existing_ingress.keepalive_only:
                        ingress_mode = IngressType.keepalive_only
                    elif existing_ingress.enable_haproxy_protocol:
                        ingress_mode = IngressType.haproxy_protocol
                    else:
                        ingress_mode = IngressType.haproxy_standard
                else:
                    ingress_mode = IngressType.default
            ingress_mode = ingress_mode.canonicalize()
            ingress_pspec = (PlacementSpec.from_string(ingress_placement)
                             if ingress_placement else None)
            keepalive_only = ingress_mode == IngressType.keepalive_only
            enable_haproxy_protocol = ingress_mode == IngressType.haproxy_protocol
            if keepalive_only:
                spec.placement.count = 1
                if ingress_pspec:
                    ingress_pspec.count = 1
                spec.port = client_port
                spec.virtual_ip = virtual_ip.split('/')[0]
                spec.enable_haproxy_protocol = False
                spec.networks = []
                spec.ip_addrs = None
                frontend_port = None
            else:
                spec.port = 10000 + client_port
                spec.virtual_ip = None
                spec.enable_haproxy_protocol = enable_haproxy_protocol
                frontend_port = client_port

            # Only replace ingress placement when the caller sent one. Omission
            # must keep dedicated ingress hosts; "same as NFS" is an explicit send.
            if existing_ingress is not None:
                updated_ingress = cast(
                    IngressSpec, ServiceSpec.from_json(existing_ingress.to_json()))
                updated_ingress.virtual_ip = virtual_ip
                if ingress_pspec is not None:
                    updated_ingress.placement = ingress_pspec
                elif keepalive_only and updated_ingress.placement is not None:
                    updated_ingress.placement.count = 1
                updated_ingress.backend_service = 'nfs.' + cluster_id
                updated_ingress.keepalive_only = keepalive_only
                updated_ingress.enable_haproxy_protocol = enable_haproxy_protocol
                # Always apply the derived frontend port so an edit that changes
                # only the service port is not skipped by an equality check.
                # Keep a configured monitor port; the editor cannot set it.
                updated_ingress.frontend_port = frontend_port
                if updated_ingress.monitor_port is None:
                    updated_ingress.monitor_port = 7000 + client_port
            else:
                updated_ingress = IngressSpec(
                    service_type='ingress',
                    service_id='nfs.' + cluster_id,
                    backend_service='nfs.' + cluster_id,
                    placement=ingress_pspec or spec.placement,
                    frontend_port=frontend_port,
                    monitor_port=7000 + client_port,
                    virtual_ip=virtual_ip,
                    keepalive_only=keepalive_only,
                    enable_haproxy_protocol=enable_haproxy_protocol)
        else:
            if port:
                spec.port = port
            spec.virtual_ip = None
            spec.enable_haproxy_protocol = False

        spec.validate()
        if updated_ingress is not None:
            updated_ingress.validate()
        return spec, updated_ingress

    def apply_prepared_cluster_update(
            self,
            nfs_spec: NFSServiceSpec,
            ingress_spec: Optional[IngressSpec],
    ) -> None:
        completion = self.mgr.apply_nfs(nfs_spec)
        orchestrator.raise_if_exception(completion)
        if ingress_spec is not None:
            completion = self.mgr.apply_ingress(ingress_spec)
            orchestrator.raise_if_exception(completion)

    def create_empty_rados_obj(self, cluster_id: str) -> None:
        common_conf = conf_obj_name(cluster_id)
        self._rados(cluster_id).write_obj('', conf_obj_name(cluster_id))
        log.info("Created empty object:%s", common_conf)

    def delete_config_obj(self, cluster_id: str) -> None:
        self._rados(cluster_id).remove_all_obj()
        log.info("Deleted %s object and all objects in %s",
                 conf_obj_name(cluster_id), cluster_id)

    def create_nfs_cluster(
            self,
            cluster_id: str,
            placement: Optional[str],
            virtual_ip: Optional[str],
            ingress: Optional[bool] = None,
            ingress_mode: Optional[IngressType] = None,
            port: Optional[int] = None,
            cluster_qos_config: Optional[Dict[str, Union[str, bool, int]]] = None,
            enable_nfsv3: bool = False,
            enable_nfs_metrics: bool = False,
            kmip_cert: Optional[str] = None,
            kmip_key: Optional[str] = None,
            kmip_ca_cert: Optional[str] = None,
            kmip_host_list: Optional[List[Union[str, Dict[str, Union[str, int]]]]] = None,
            ssl: bool = False,
            ssl_cert: Optional[str] = None,
            ssl_key: Optional[str] = None,
            ssl_ca_cert: Optional[str] = None,
            tls_ktls: bool = False,
            tls_debug: bool = False,
            tls_min_version: Optional[str] = None,
            tls_ciphers: Optional[str] = None,
            ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_ip_addrs: Optional[Dict[str, str]] = None,
            monitoring_port: Optional[int] = None,
            enable_rdma: bool = False,
            rdma_port: Optional[int] = None,
            ingress_placement: Optional[str] = None,
            networks: Optional[List[str]] = None,
            clients_per_pool: Optional[int] = None,
    ) -> None:
        try:
            if virtual_ip:
                # validate virtual_ip value: ip_address throws a ValueError
                # exception in case it's not a valid ipv4 or ipv6 address
                ip = virtual_ip.split('/')[0]
                ipaddress.ip_address(ip)
            if virtual_ip and not ingress:
                raise NFSInvalidOperation('virtual_ip can only be provided with ingress enabled')
            if not virtual_ip and ingress:
                raise NFSInvalidOperation('ingress currently requires a virtual_ip')
            if ingress_mode and not ingress:
                raise NFSInvalidOperation('--ingress-mode must be passed along with --ingress')
            if ingress_mode == IngressType.keepalive_only \
                    and (networks or ip_addrs):
                raise NFSInvalidOperation(
                    'networks and bind addresses cannot be used with keepalive-only '
                    'ingress mode; they conflict with virtual_ip'
                )
            invalid_str = re.search('[^A-Za-z0-9-_.]', cluster_id)
            if invalid_str:
                raise NFSInvalidOperation(f"cluster id {cluster_id} is invalid. "
                                          f"{invalid_str.group()} is char not permitted")

            create_ganesha_pool(self.mgr)

            self.create_empty_rados_obj(cluster_id)

            if cluster_id not in available_clusters(self.mgr):
                try:
                    self._call_orch_apply_nfs(
                        cluster_id,
                        placement,
                        virtual_ip,
                        ingress_mode,
                        port,
                        cluster_qos_config=cluster_qos_config,
                        enable_nfsv3=enable_nfsv3,
                        enable_nfs_metrics=enable_nfs_metrics,
                        kmip_cert=kmip_cert,
                        kmip_key=kmip_key,
                        kmip_ca_cert=kmip_ca_cert,
                        kmip_host_list=kmip_host_list,
                        ssl=ssl,
                        ssl_cert=ssl_cert,
                        ssl_key=ssl_key,
                        ssl_ca_cert=ssl_ca_cert,
                        tls_ktls=tls_ktls,
                        tls_debug=tls_debug,
                        tls_min_version=tls_min_version,
                        tls_ciphers=tls_ciphers,
                        ip_addrs=ip_addrs,
                        monitoring_ip_addrs=monitoring_ip_addrs,
                        monitoring_port=monitoring_port,
                        enable_rdma=enable_rdma,
                        rdma_port=rdma_port,
                        ingress_placement=ingress_placement,
                        networks=networks,
                        clients_per_pool=clients_per_pool
                    )
                except Exception:
                    try:
                        self.delete_config_obj(cluster_id)
                    except Exception:
                        log.exception(
                            "Failed to clean up rados objects after NFS cluster "
                            "create failure for %s", cluster_id)
                    raise
                return
            raise NonFatalError(f"{cluster_id} cluster already exists")
        except Exception as e:
            log.exception(f"NFS Cluster {cluster_id} could not be created")
            raise ErrorResponse.wrap(e)

    def remove_ingress_service(self,
                               cluster_id: str,
                               existing_ingress: Optional[Any] = None) -> None:
        """Remove ingress.nfs.<cluster_id> when an ingress service is present.

        existing_ingress=None means there is nothing to remove. Pass a non-None
        value (the described IngressSpec, or True when presence is assumed) to
        attempt removal; failure is propagated so callers are not left half-changed.
        """
        if existing_ingress is None:
            return
        completion = self.mgr.remove_service(f'ingress.nfs.{cluster_id}')
        orchestrator.raise_if_exception(completion)

    def delete_nfs_cluster(self, cluster_id: str) -> None:
        try:
            cluster_list = available_clusters(self.mgr)
            if cluster_id in cluster_list:
                self.mgr.export_mgr.delete_all_exports(cluster_id)
                # Cluster delete always attempts ingress removal (assumed present).
                self.remove_ingress_service(cluster_id, existing_ingress=True)
                completion = self.mgr.remove_service('nfs.' + cluster_id)
                orchestrator.raise_if_exception(completion)
            # The NFS service may have already been removed via 'ceph orch rm'.
            # Check if orphaned RADOS config objects remain and clean them up.
            elif self._rados(cluster_id).has_objects():
                log.warning(
                    f"NFS cluster '{cluster_id}' not found in orchestrator but RADOS objects "
                    f"still exist. Cleaning up orphaned objects."
                )
            else:
                raise NonFatalError("Cluster does not exist")
            export_mgr = self.mgr.export_mgr
            with export_mgr._ceph_users_locked(cluster_id):
                # A cluster taken down through its exports has already retired
                # its pool users. One whose service went away under 'ceph orch
                # rm' never ran that path, so its CephX users are still around
                # and the CEPH_USERS object naming them is about to go with
                # the rest of the namespace. Retire them while it can still be
                # read, or nothing records them again.
                ceph_users = export_mgr._read_ceph_users(cluster_id)
                if ceph_users and ceph_users.users:
                    export_mgr._remove_pool_users(ceph_users.users)
                self.delete_config_obj(cluster_id)
            if export_mgr._exports is not None:
                export_mgr.exports.pop(cluster_id, None)
            # The lock _ceph_users_locked() made for this cluster stays in
            # its registry. Dropping it would race: a caller that resolved
            # the lock but has not taken it yet would hold one the registry
            # no longer has, and the next caller would make a second one and
            # run beside it. Keeping it costs an RLock per cluster id the mgr
            # has served, and that goes with the mgr.
        except Exception as e:
            log.exception(f"Failed to delete NFS Cluster {cluster_id}")
            raise ErrorResponse.wrap(e)

    def _resolve_entities(
            self,
            cluster_id: str,
            auth_entities: List[str]
    ) -> List[str]:
        entities: List[str] = []
        for raw in auth_entities:
            normalized = normalize_auth_entity(raw)
            if not entity_belongs_to_nfs_cluster(normalized, cluster_id):
                raise NFSInvalidOperation(
                    f"{normalized} does not belong to NFS cluster {cluster_id}"
                )
            entities.append(normalized)
        # remove duplicates if any
        return list(dict.fromkeys(entities))

    def _list_cluster_auth_entities(self, cluster_id: str) -> List[str]:
        """Return all auth entities belonging to this NFS cluster."""
        result = self.mgr.check_mon_command({
            'prefix': 'auth ls',
            'format': 'json',
        })
        try:
            auth_data = json.loads(result.stdout)
        except ValueError as e:
            raise NFSInvalidOperation(f"Failed to parse auth ls output: {e}")

        auth_dump = auth_data.get('auth_dump', []) if isinstance(auth_data, dict) else auth_data
        return [
            entry['entity']
            for entry in auth_dump
            if isinstance(entry, dict)
            and entry.get('entity')
            and entity_belongs_to_nfs_cluster(entry['entity'], cluster_id)
        ]

    def _auth_rotate(self, entity: str, cluster_id: str, key_type: Optional[str]) -> None:
        log.info(
            "Rotating NFS key %s for cluster %s%s",
            entity, cluster_id,
            f" with key_type {key_type}" if key_type else ""
        )
        rotate_cmd: Dict[str, str] = {
            'prefix': 'auth rotate',
            'entity': entity,
        }
        if key_type:
            rotate_cmd['key_type'] = key_type
        self.mgr.check_mon_command(rotate_cmd)

    def rotate_keys(
            self,
            cluster_id: str,
            all_daemon_and_export_keys: bool = False,
            auth_entities: Optional[List[str]] = None,
            key_type: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Rotate NFS auth keys for a cluster.

        Exactly one of `all_daemon_and_export_keys` (rotate every auth entity
        of the cluster) or `auth_entities` (rotate only the listed entities)
        must be given. Export configs are refreshed after export-key rotation.
        The NFS service is redeployed when any daemon key is rotated.
        """
        try:
            if all_daemon_and_export_keys and auth_entities:
                raise NFSInvalidOperation(
                    "--all-daemon-and-export-keys and --auth-entities are mutually "
                    "exclusive. Pass --all-daemon-and-export-keys to rotate every key "
                    "of the cluster, or --auth-entities to rotate only specific ones."
                )
            if not all_daemon_and_export_keys and not auth_entities:
                raise NFSInvalidOperation(ROTATE_KEY_SELECTION_REQUIRED.format(
                    cluster_id=cluster_id))

            if cluster_id not in available_clusters(self.mgr):
                raise ClusterNotFound()

            if all_daemon_and_export_keys:
                all_entities = self._list_cluster_auth_entities(cluster_id)
            else:
                all_entities = self._resolve_entities(cluster_id, auth_entities or [])
            if not all_entities:
                raise NFSObjectNotFound(
                    f"No auth entities found for NFS cluster {cluster_id}"
                )

            # A stale cache would make an export look like a daemon key, so it
            # would be rotated but never refreshed.
            self.mgr.export_mgr.reload_exports()
            export_user_ids = self.mgr.export_mgr.get_cephfs_export_user_ids(cluster_id)

            problems: List[str] = []
            rotated: List[str] = []
            for ent in all_entities:
                try:
                    self._auth_rotate(ent, cluster_id, key_type)
                except Exception as e:
                    log.exception("Failed to rotate NFS key %s for cluster %s", ent, cluster_id)
                    problems.append(f"failed to rotate {ent}: {e}")
                    break
                rotated.append(ent)

            export_entities = [
                ent for ent in rotated if ent[len('client.'):] in export_user_ids
            ]
            daemon_entities = [
                ent for ent in rotated if ent[len('client.'):] not in export_user_ids
            ]

            updated_exports: List[str] = []
            if export_entities:
                try:
                    updated_exports, stale = self.mgr.export_mgr.refresh_export_keys(
                        cluster_id, export_entities
                    )
                    if stale:
                        problems.append(
                            "exports or client-pool users left with a "
                            f"pre-rotation keyring: {', '.join(stale)}")
                except Exception as e:
                    log.exception("Failed to refresh exports of cluster %s", cluster_id)
                    problems.append(f"failed to refresh export keyrings: {e}")

            service_redeployed = False
            if daemon_entities:
                log.info(
                    "Redeploying NFS service nfs.%s after rotating daemon keys: %s",
                    cluster_id, daemon_entities
                )
                try:
                    redeploy_nfs_service(self.mgr, cluster_id)
                    service_redeployed = True
                except Exception as e:
                    log.exception("Failed to redeploy NFS service nfs.%s", cluster_id)
                    problems.append(
                        f"failed to redeploy nfs.{cluster_id} ({e}); its daemons still "
                        "run with pre-rotation keyrings and must be redeployed manually"
                    )

            result: Dict[str, Any] = {
                "cluster_id": cluster_id,
                "rotated": rotated,
                "export_keys": export_entities,
                "daemon_keys": daemon_entities,
                "updated_exports": updated_exports,
                "service_redeployed": service_redeployed,
            }
            if key_type:
                result["key_type"] = key_type

            if problems:
                raise ErrorResponse(
                    f"NFS key rotation for cluster {cluster_id} did not complete: "
                    f"{'; '.join(problems)}."
                )
            return result
        except Exception as e:
            log.exception("Failed to rotate NFS keys for cluster %s", cluster_id)
            raise ErrorResponse.wrap(e)

    def list_nfs_cluster(self) -> List[str]:
        try:
            return available_clusters(self.mgr)
        except Exception as e:
            log.exception("Failed to list NFS Cluster")
            raise ErrorResponse.wrap(e)

    def _show_nfs_cluster_info(self, cluster_id: str) -> Dict[str, Any]:
        """
        Retrieve and format NFS cluster information including daemon status,
        placement, and ingress configuration.
        """
        # Get all NFS daemons
        cluster_daemons = []
        try:
            completion = self.mgr.list_daemons(daemon_type='nfs')
            all_nfs_daemons = orchestrator.raise_if_exception(completion) or []
            cluster_daemons = [d for d in all_nfs_daemons if d.service_id() == cluster_id]
        except orchestrator.OrchestratorError:
            log.debug("Failed to list NFS daemons for cluster %s", cluster_id)

        # Cache hosts data to avoid O(n) orchestrator calls
        hosts_map = {}
        try:
            hosts_completion = self.mgr.get_hosts()
            hosts = orchestrator.raise_if_exception(hosts_completion)
            hosts_map = {h.hostname: h for h in hosts}
        except orchestrator.OrchestratorError:
            log.debug("Failed to get hosts for IP resolution")

        # Determine ingress configuration
        ingress_mode: Optional[IngressType] = None
        virtual_ip: Optional[str] = None
        ingress_port: Optional[int] = None
        monitor_port: Optional[int] = None
        ingress_placement = None

        deployment_type = "standalone"
        placement = None
        enable_nfsv3 = False
        enable_rdma = False
        enable_nfs_metrics = False
        clients_per_pool = None
        nfs_networks: List[str] = []
        nfs_ip_addrs: Dict[str, str] = {}

        nfs_port = None
        monitoring_port = None
        rdma_port = None
        nfs_spec = get_nfs_spec_for_cluster(self.mgr, cluster_id)
        if nfs_spec:
            placement = nfs_spec.placement
            enable_nfsv3 = bool(getattr(nfs_spec, 'enable_nfsv3', False))
            enable_rdma = bool(getattr(nfs_spec, 'enable_rdma', False))
            enable_nfs_metrics = bool(getattr(nfs_spec, 'enable_nfs_metrics', False))
            clients_per_pool = getattr(nfs_spec, 'clients_per_pool', None)
            nfs_networks = list(getattr(nfs_spec, 'networks', []) or [])
            nfs_ip_addrs = dict(getattr(nfs_spec, 'ip_addrs', {}) or {})
            # Service-spec ports are the configured values (updated immediately on
            # edit). Per-daemon runtime ports remain on backend[] for colocation.
            nfs_port = getattr(nfs_spec, 'port', None)
            monitoring_port = getattr(nfs_spec, 'monitoring_port', None)
            rdma_port = getattr(nfs_spec, 'rdma_port', None)

        sc = self.mgr.describe_service(
            service_type='ingress',
            service_name=f'ingress.nfs.{cluster_id}'
        )
        try:
            ingress_services = orchestrator.raise_if_exception(sc)
            if ingress_services:
                svc = ingress_services[0]
                spec = cast(IngressSpec, svc.spec)
                if spec.placement:
                    ingress_placement = spec.placement
                # Keep the configured CIDR so edit UIs can preserve/resubmit it.
                virtual_ip = spec.virtual_ip or svc.virtual_ip or None
                if spec.keepalive_only:
                    ingress_mode = IngressType.keepalive_only
                elif nfs_spec and nfs_spec.enable_haproxy_protocol:
                    ingress_mode = IngressType.haproxy_protocol
                else:
                    ingress_mode = IngressType.haproxy_standard
                if svc.ports:
                    ingress_port = svc.ports[0]
                    if len(svc.ports) > 1:
                        monitor_port = svc.ports[1]
        except orchestrator.OrchestratorError:
            log.debug(f"No ingress service found for NFS cluster {cluster_id}")

        # Build backend list with daemon information
        backends: List[Dict[str, Any]] = []
        for daemon in cluster_daemons:
            if not daemon.hostname:
                continue

            try:
                if daemon.ip:
                    ip = daemon.ip
                elif daemon.hostname in hosts_map:
                    ip = resolve_ip(hosts_map[daemon.hostname].addr)
                else:
                    ip = resolve_ip(daemon.hostname)

                status = orchestrator.DaemonDescriptionStatus.to_str(daemon.status)

                backend: Dict[str, Any] = {
                    "hostname": daemon.hostname,
                    "ip": ip,
                    "status": status,
                }
                backend.update(_backend_ports_from_daemon(daemon.ports))
                backends.append(backend)
            except orchestrator.OrchestratorError:
                log.warning(
                    "Failed to get info for NFS daemon"
                    f" on {daemon.hostname} in cluster {cluster_id}")
                continue

        backends.sort(key=lambda x: x["hostname"])

        if ingress_mode:
            if placement and placement.count and placement.count > 1:
                deployment_type = "active-active"
            elif len(backends) > 1:
                deployment_type = "active-active"
            else:
                deployment_type = "active-passive"

        bind_addrs = [{'hostname': h, 'ip': ip} for h, ip in nfs_ip_addrs.items() if h and ip]

        r: Dict[str, Any] = {
            'deployment_type': deployment_type,
            'virtual_ip': virtual_ip,
            'backend': backends,
            'placement': placement.to_json() if placement else {},
            'enable_nfsv3': enable_nfsv3,
            'enable_rdma': enable_rdma,
            'enable_nfs_metrics': enable_nfs_metrics,
        }

        if nfs_networks:
            r['networks'] = nfs_networks
        if bind_addrs:
            r['bind_addrs'] = bind_addrs

        if ingress_mode:
            r['ingress_mode'] = ingress_mode.value
        if ingress_placement is not None:
            r['ingress_placement'] = ingress_placement.to_json()
        # Client-facing port for editors: HAProxy frontend, else NFS service-spec
        # port (standalone / keepalive-only). Avoid daemon-only fallback when the
        # spec is set but no daemon has started yet.
        if (ingress_mode is not None
                and ingress_mode != IngressType.keepalive_only
                and ingress_port is not None):
            r['port'] = ingress_port
        elif nfs_port is not None:
            r['port'] = nfs_port
        if monitor_port is not None:
            r['monitor_port'] = monitor_port
        if monitoring_port is not None:
            r['monitoring_port'] = monitoring_port
        if rdma_port is not None:
            r['rdma_port'] = rdma_port
        if clients_per_pool is not None:
            r['clients_per_pool'] = clients_per_pool

        log.debug("Successfully fetched %s info: %s", cluster_id, r)
        return r

    def show_nfs_cluster_info(self, cluster_id: Optional[str] = None) -> Dict[str, Any]:
        try:
            if cluster_id and cluster_id not in available_clusters(self.mgr):
                raise ClusterNotFound()
            info_res = {}
            if cluster_id:
                cluster_ls = [cluster_id]
            else:
                cluster_ls = available_clusters(self.mgr)

            for cid in cluster_ls:
                try:
                    res = self._show_nfs_cluster_info(cid)
                    if res:
                        info_res[cid] = res
                except Exception as e:
                    log.exception("Failed to show info for NFS cluster %s", cid)
                    # Still surface the cluster in listings even if details fail
                    info_res[cid] = {
                        'deployment_type': 'standalone',
                        'virtual_ip': None,
                        'backend': [],
                        'placement': {},
                        'error': str(e),
                    }
            return info_res
        except Exception as e:
            log.exception("Failed to show info for cluster")
            raise ErrorResponse.wrap(e)

    def get_nfs_cluster_config(self, cluster_id: str) -> str:
        try:
            if cluster_id in available_clusters(self.mgr):
                rados_obj = self._rados(cluster_id)
                conf = rados_obj.read_obj(user_conf_obj_name(cluster_id))
                return conf or ""
            raise ClusterNotFound()
        except Exception as e:
            log.exception(f"Fetching NFS-Ganesha Config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    def set_nfs_cluster_config(self, cluster_id: str, nfs_config: str) -> None:
        try:
            if cluster_id in available_clusters(self.mgr):
                rados_obj = self._rados(cluster_id)
                if rados_obj.check_config(USER_CONF_PREFIX):
                    raise NonFatalError("NFS-Ganesha User Config already exists")
                rados_obj.write_obj(nfs_config, user_conf_obj_name(cluster_id),
                                    conf_obj_name(cluster_id))
                log.debug("Successfully saved %s's user config: \n %s", cluster_id, nfs_config)
                if _is_log_only_config(nfs_config):
                    log.debug("LOG-only config detected for %s, "
                              "skipping restart (RADOS notify will reload)",
                              cluster_id)
                else:
                    log.debug("Non-LOG config detected for %s, "
                              "restarting NFS service", cluster_id)
                    restart_nfs_service(self.mgr, cluster_id)
                return
            raise ClusterNotFound()
        except NotImplementedError:
            raise ManualRestartRequired("NFS-Ganesha Config Added Successfully")
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha Config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    def reset_nfs_cluster_config(self, cluster_id: str) -> None:
        try:
            if cluster_id in available_clusters(self.mgr):
                rados_obj = self._rados(cluster_id)
                if not rados_obj.check_config(USER_CONF_PREFIX):
                    raise NonFatalError("NFS-Ganesha User Config does not exist")
                existing_conf = rados_obj.read_obj(user_conf_obj_name(cluster_id))
                rados_obj.remove_obj(user_conf_obj_name(cluster_id),
                                     conf_obj_name(cluster_id))
                if existing_conf and _is_log_only_config(existing_conf):
                    log.debug("LOG-only config removed for %s, "
                              "skipping restart (RADOS notify will reload)",
                              cluster_id)
                else:
                    log.debug("Non-LOG config removed for %s, "
                              "restarting NFS service", cluster_id)
                    restart_nfs_service(self.mgr, cluster_id)
                return
            raise ClusterNotFound()
        except NotImplementedError:
            raise ManualRestartRequired("NFS-Ganesha Config Removed Successfully")
        except Exception as e:
            log.exception(f"Resetting NFS-Ganesha Config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    def _rados(self, cluster_id: str) -> NFSRados:
        """Return a new NFSRados object for the given cluster id."""
        return NFSRados(self.mgr.rados, cluster_id)

    def get_cluster_qos_config(self, cluster_id: str) -> Optional[QOS]:
        """Return QOS object for the given cluster id."""
        rados_obj = self._rados(cluster_id)
        conf = rados_obj.read_obj(qos_conf_obj_name(cluster_id))
        if conf:
            qos_block = GaneshaConfParser(conf).parse()
            qos_obj = QOS.from_qos_block(qos_block[0], True)
            return qos_obj
        return None

    def update_cluster_qos_obj(self,
                               cluster_id: str,
                               qos_obj: Optional[QOS],
                               enable_qos: bool,
                               clust_qos_msg_interval: int = 0,
                               qos_type: Optional[QOSType] = None,
                               bw_obj: Optional[QOSBandwidthControl] = None,
                               ops_obj: Optional[QOSOpsControl] = None) -> None:
        """Update cluster QOS config"""
        write_cluster_qos_obj(
            mgr=self.mgr,
            cluster_id=cluster_id,
            qos_obj=qos_obj,
            enable_qos=enable_qos,
            clust_qos_msg_interval=clust_qos_msg_interval,
            qos_type=qos_type,
            bw_obj=bw_obj,
            ops_obj=ops_obj
        )

    def update_cluster_qos(self,
                           cluster_id: str,
                           qos_obj: Optional[QOS],
                           enable_qos: bool,
                           clust_qos_msg_interval: int = 0,
                           qos_type: Optional[QOSType] = None,
                           bw_obj: Optional[QOSBandwidthControl] = None,
                           ops_obj: Optional[QOSOpsControl] = None) -> None:
        try:
            if cluster_id in available_clusters(self.mgr):
                self.update_cluster_qos_obj(cluster_id, qos_obj, enable_qos,
                                            clust_qos_msg_interval, qos_type, bw_obj, ops_obj)
                restart_nfs_service(self.mgr, cluster_id)
                return
            raise ClusterNotFound()
        except NotImplementedError:
            raise ManualRestartRequired(f"NFS-Ganesha QoS config added successfully for {cluster_id}")

    def validate_qos_type(self,
                          qos_obj: QOS,
                          qos_type: QOSType,
                          bw_obj: Optional[QOSBandwidthControl] = None,
                          ops_obj: Optional[QOSOpsControl] = None) -> None:
        if not qos_obj or not (bw_obj or ops_obj):
            return
        # if qos is not enabled then we can set new directly
        if not (qos_obj.enable_qos and qos_obj.qos_type):
            return

        other_qos_obj: Any = None
        if bw_obj:
            other_qos_obj = qos_obj.ops_obj
            is_other_enable = qos_obj.ops_obj.enable_iops_ctrl if qos_obj.ops_obj else False
            is_this_enable = qos_obj.bw_obj.enable_bw_ctrl if qos_obj.bw_obj else False
            ctrl_type = "IOPS"
        else:
            other_qos_obj = qos_obj.bw_obj
            is_other_enable = qos_obj.bw_obj.enable_bw_ctrl if qos_obj.bw_obj else False
            is_this_enable = qos_obj.ops_obj.enable_iops_ctrl if qos_obj.ops_obj else False
            ctrl_type = "Bandwidth"

        if other_qos_obj and is_other_enable:
            # if earlier only other qos control is enabled
            if not is_this_enable and qos_obj.qos_type != qos_type:
                raise Exception(f"{ctrl_type} control is using {qos_obj.qos_type.name} QoS type, please update that QoS type for {ctrl_type} first.")
            # if both qos control are enabled, the user will need to disable one first to change qos type
            elif is_this_enable and qos_obj.qos_type != qos_type:
                raise Exception(f"{ctrl_type} control is using {qos_obj.qos_type.name} QoS type, please disable {ctrl_type} control to update QoS type and then enable {ctrl_type} control again with new QoS type")

    def enable_cluster_qos_bw(self,
                              cluster_id: str,
                              qos_type: QOSType,
                              bw_obj: QOSBandwidthControl
                              ) -> None:
        """
        There are 2 cases to consider:
        1. If combined bandwith control is disabled
            a. If qos_type is pershare, then export_writebw and export_readbw parameters are compulsory
            b. If qos_type is perclient, then client_writebw and client_readbw parameters are compulsory
            c. If qos_type is pershare_perclient then export_writebw, export_readbw, client_writebw and
               client_readbw are compulsory parameters
        2. If combined bandwidth control is enabled
            a. If qos_type is pershare, then export_rw_bw parameter is compulsory
            b. If qos_type is perclient, then client_rw_bw parameter is compulsory
            c. If qos_type is pershare_perclient, then export_rw_bw and client_rw_bw parameters are compulsory
        """
        try:
            qos_obj = self.get_cluster_qos_config(cluster_id)
            if qos_obj:
                self.validate_qos_type(qos_obj, qos_type, bw_obj=bw_obj)
            bw_obj.qos_bandwidth_checks(qos_type)
            self.update_cluster_qos(
                cluster_id,
                qos_obj,
                True,
                qos_type=qos_type,
                bw_obj=bw_obj
            )
            log.info(f"QoS bandwidth control has been successfully enabled for cluster {cluster_id}. "
                     "If the qos_type is changed during this process, ensure that the bandwidth "
                     "values for all exports are updated accordingly.")
            return
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS bandwidth control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    def get_cluster_qos(self, cluster_id: str, ret_bw_in_bytes: bool = False) -> Dict[str, Any]:
        try:
            if cluster_id in available_clusters(self.mgr):
                qos_obj = self.get_cluster_qos_config(cluster_id)
                return qos_obj.to_dict(ret_bw_in_bytes) if qos_obj else {}
            raise ClusterNotFound()
        except Exception as e:
            log.exception(f"Fetching NFS-Ganesha QoS bandwidth control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    def disable_cluster_qos_bw(self, cluster_id: str) -> None:
        try:
            qos_obj = self.get_cluster_qos_config(cluster_id)
            status = False
            qos_type = None
            clust_qos_msg_interval = 0
            if qos_obj:
                status = qos_obj.get_enable_qos_val(disable_bw=True)
                if status:
                    qos_type = qos_obj.qos_type
                    if qos_obj.clust_qos_msg_interval:
                        clust_qos_msg_interval = qos_obj.clust_qos_msg_interval
            self.update_cluster_qos(cluster_id, qos_obj, status,
                                    clust_qos_msg_interval, qos_type=qos_type, bw_obj=QOSBandwidthControl())
            log.info("Cluster-level QoS bandwidth control has been successfully disabled for "
                     f"cluster {cluster_id}. As a result, export-level bandwidth control will "
                     "no longer have any effect, even if enabled.")
            return
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS bandwidth control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    def enable_cluster_qos_ops(self, cluster_id: str, qos_type: QOSType, ops_obj: QOSOpsControl) -> None:
        try:
            qos_obj = self.get_cluster_qos_config(cluster_id)
            if qos_obj:
                self.validate_qos_type(qos_obj, qos_type, ops_obj=ops_obj)
            ops_obj.qos_ops_checks(qos_type)
            self.update_cluster_qos(
                cluster_id,
                qos_obj,
                True,
                qos_type=qos_type,
                ops_obj=ops_obj
            )
            log.info(f"QOS IOPS control has been successfully enabled for cluster {cluster_id}. "
                     "If the qos_type is changed during this process, ensure that ops count "
                     "values for all exports are updated accordingly.")
            return
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QOS IOPS control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    def disable_cluster_qos_ops(self, cluster_id: str) -> None:
        try:
            qos_obj = self.get_cluster_qos_config(cluster_id)
            status = False
            qos_type = None
            clust_qos_msg_interval = 0
            if qos_obj:
                status = qos_obj.get_enable_qos_val(disable_ops=True)
                if status:
                    qos_type = qos_obj.qos_type
                    if qos_obj.clust_qos_msg_interval:
                        clust_qos_msg_interval = qos_obj.clust_qos_msg_interval
            self.update_cluster_qos(cluster_id, qos_obj, status,
                                    clust_qos_msg_interval, qos_type=qos_type, ops_obj=QOSOpsControl())
            log.info("Cluster-level QoS IOPS control has been successfully disabled for "
                     f"cluster {cluster_id}. As a result, export-level ops control will "
                     "no longer have any effect, even if enabled.")
            return
        except Exception as e:
            log.exception(f"Setting NFS-Ganesha QoS IOPS control config failed for {cluster_id}")
            raise ErrorResponse.wrap(e)

    def cluster_qos_set_config(
        self,
        cluster_id: str,
        msg_interval: int = 0
    ) -> None:
        try:
            qos_obj = self.get_cluster_qos_config(cluster_id)
            if not qos_obj:
                err_msg = f'No existing QoS configuration found for cluster {cluster_id}.'
                log.error(err_msg)
                raise Exception(err_msg)

            self.update_cluster_qos(
                cluster_id=cluster_id,
                qos_obj=qos_obj,
                enable_qos=qos_obj.enable_qos,
                clust_qos_msg_interval=msg_interval,
                qos_type=qos_obj.qos_type
            )
            log.info("Cluster-level QoS config updated successfully for cluster %s", cluster_id)
        except Exception as e:
            log.exception("Failed to update cluster-level QoS config for cluster %s", cluster_id)
            raise ErrorResponse.wrap(e)

    def _get_grpc_channel(self, host_ip: str, port: int,
                          cluster_id: str = '',
                          ca_cert: Optional[bytes] = None,
                          client_cert: Optional[bytes] = None,
                          client_key: Optional[bytes] = None) -> Any:
        """Open a TLS gRPC channel to NFS-Ganesha.

        Requires valid TLS certs — raises NFSInvalidOperation if not provided.
        """
        if ca_cert and client_cert and client_key:
            credentials = grpc.ssl_channel_credentials(
                root_certificates=ca_cert,
                private_key=client_key,
                certificate_chain=client_cert,
            )
            log.debug(f'gRPC: TLS channel to {wrap_ipv6(host_ip)}:{port}')
            return grpc.secure_channel(f'{wrap_ipv6(host_ip)}:{port}', credentials)

        raise NFSInvalidOperation('gRPC TLS certs required but not provided')

    def ok_to_stop(self,
                        cluster_id: str,
                        daemon_name: str,
                        ca_cert: Optional[bytes] = None,
                        client_cert: Optional[bytes] = None,
                        client_key: Optional[bytes] = None) -> Dict[str, Any]:
        """Call ok_to_stop gRPC API on NFS-Ganesha.

        Sends ganesha_id (integer rank extracted from daemon name).
        No already_upgraded needed — NFS-Ganesha handles state internally.
        """
        # Find the specific daemon to connect to its host
        all_daemons = orchestrator.raise_if_exception(
            self.mgr.list_daemons(daemon_type='nfs'))
        target = next((d for d in all_daemons if d.name() == daemon_name), None)
        if target is None or target.rank is None:
            raise NFSInvalidOperation(f'Daemon {daemon_name} not found or has no rank')
        if target.service_name() != f'nfs.{cluster_id}':
            raise NFSInvalidOperation(
                f'Daemon {daemon_name} does not belong to cluster {cluster_id}'
            )
        ganesha_id = target.rank

        # Resolve host IP from the target daemon
        host_ip = target.hostname
        try:
            hosts = orchestrator.raise_if_exception(self.mgr.get_hosts())
            for h in hosts:
                if h.hostname == target.hostname and h.addr:
                    host_ip = h.addr
                    break
        except Exception:
            pass

        grpc_port = get_grpc_port()

        channel = self._get_grpc_channel(
            host_ip, grpc_port, cluster_id=cluster_id,
            ca_cert=ca_cert, client_cert=client_cert, client_key=client_key,
        )

        result = {
            'cluster_id': cluster_id,
            'daemon': daemon_name,
            'ok_to_stop': False,
            'response': '',
        }
        try:
            stub = NfsUpgradeStub(channel)
            request = OkToUpgradeRequest(ganesha_id=ganesha_id)
            response = stub.OkToUpgrade(request)
            log.info(f'ok_to_stop for {daemon_name} (ganesha_id={ganesha_id}): ok={response.ok_to_upgrade}')
            result['ok_to_stop'] = response.ok_to_upgrade
            result['response'] = 'safe to stop' if response.ok_to_upgrade else 'not safe to stop'
            return result
        except Exception as e:
            if isinstance(e, grpc.RpcError):
                code_name = e.code().name
                details = e.details()
                result['response'] = f'{code_name}: {details}' if details else code_name
            else:
                result['response'] = str(e)
            return result
        finally:
            channel.close()
