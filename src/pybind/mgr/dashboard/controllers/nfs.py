import errno
import json
import logging
import os
from functools import partial, wraps
from typing import Any, Dict, List, Optional, Union

import cephfs
from mgr_module import NFS_GANESHA_SUPPORTED_FSALS
from object_format import ErrorResponse
from orchestrator import OrchestratorError

from .. import mgr
from ..security import Scope
from ..services.cephfs import CephFS
from ..services.exception import DashboardException, handle_cephfs_error, \
    serialize_dashboard_exception
from ..tools import str_to_bool
from . import APIDoc, APIRouter, BaseController, CreatePermission, \
    DeletePermission, Endpoint, EndpointDoc, ReadPermission, RESTController, \
    Task, UIRouter, UpdatePermission
from ._version import APIVersion

logger = logging.getLogger(__name__)


class NFSException(DashboardException):
    def __init__(self, msg):
        super(NFSException, self).__init__(component="nfs", msg=msg)


def raise_on_failure(func):
    """Decorator to raise NFSException if the remote call fails.

    Handles both dict-style failures and CLI EmptyResponder tuples
    ``(retval, body, status)`` returned by ``mgr.remote('nfs', '_cmd_...')``.
    """
    @wraps(func)
    def wrapper(*args, **kwargs):
        try:
            result = func(*args, **kwargs)
        except (OrchestratorError, RuntimeError) as e:
            msg = str(e)
            if 'Remote method threw exception:' in msg:
                last_line = msg.strip().splitlines()[-1].strip()
                if ': ' in last_line:
                    prefix, _, error_msg = last_line.partition(': ')
                    if 'Error' in prefix or 'Exception' in prefix:
                        last_line = error_msg
                msg = last_line
            raise NFSException(msg)
        if isinstance(result, dict) and result.get('success') is False:
            msg = result.get('msg', 'Operation failed')
            raise NFSException(msg)
        # EmptyResponder / CLI command style: (retval, body, status)
        if isinstance(result, (list, tuple)) and len(result) >= 1:
            retval = result[0]
            status = result[2] if len(result) > 2 else ''
            if retval not in (0, None):
                raise NFSException(status or 'Operation failed')
            return None
        return result
    return wrapper


# documentation helpers
EXPORT_SCHEMA = {
    'export_id': (int, 'Export ID'),
    'path': (str, 'Export path'),
    'cluster_id': (str, 'Cluster identifier'),
    'pseudo': (str, 'Pseudo FS path'),
    'access_type': (str, 'Export access type'),
    'squash': (str, 'Export squash policy'),
    'security_label': (str, 'Security label'),
    'protocols': ([int], 'List of protocol types'),
    'transports': ([str], 'List of transport types'),
    'fsal': ({
        'name': (str, 'name of FSAL'),
        'fs_name': (str, 'CephFS filesystem name', True),
        'sec_label_xattr': (str, 'Name of xattr for security label', True),
        'user_id': (str, 'User id', True)
    }, 'FSAL configuration'),
    'clients': ([{
        'addresses': ([str], 'list of IP addresses'),
        'access_type': (str, 'Client access type'),
        'squash': (str, 'Client squash policy')
    }], 'List of client configurations'),
}


CLUSTER_SCHEMA = {
    'name': (str, 'Cluster identifier'),
    'deployment_type': (str, 'Deployment type (standalone, active-active, or active-passive)',
                        True),
    'virtual_ip': (str, 'Virtual IP address', True),
    'backend': ([{
        'hostname': (str, 'Backend hostname'),
        'ip': (str, 'Backend IP address'),
        'port': (int, 'NFS daemon data port', True),
        'monitoring_port': (int, 'NFS daemon monitoring port', True),
        'rdma_port': (int, 'NFS daemon RDMA port', True),
        'status': (str, 'Backend daemon status', True)
    }], 'List of NFS backend daemons'),
    'placement': ({
        'hosts': ([str], 'List of hosts', True),
        'count': (int, 'Number of daemons', True),
        'label': (str, 'Host label', True)
    }, 'Orchestrator placement specification'),
    'networks': ([str], 'Public networks the NFS service listens on', True),
    'bind_addrs': ([{
        'hostname': (str, 'Hostname'),
        'ip': (str, 'IP address')
    }], 'Per-host bind address mappings', True),
    'enable_rdma': (bool, 'Whether RDMA transport is enabled for the cluster', True),
    'enable_nfsv3': (bool, 'Whether NFSv3 protocol is enabled', True),
    'error': (str, 'Error encountered while fetching the cluster info', True),
    'ingress_mode': (str, 'Ingress mode', True),
    'ingress_placement': ({
        'hosts': ([str], 'List of ingress hosts', True),
        'count': (int, 'Number of ingress daemons', True),
    }, 'Ingress placement specification', True),
    'port': (int, 'Ingress frontend port', True),
    'monitor_port': (int, 'Ingress monitor port', True),
}


CREATE_EXPORT_SCHEMA = {
    'path': (str, 'Export path'),
    'cluster_id': (str, 'Cluster identifier'),
    'pseudo': (str, 'Pseudo FS path'),
    'access_type': (str, 'Export access type'),
    'squash': (str, 'Export squash policy'),
    'security_label': (str, 'Security label'),
    'protocols': ([int], 'List of protocol types'),
    'transports': ([str], 'List of transport types'),
    'fsal': ({
        'name': (str, 'name of FSAL'),
        'fs_name': (str, 'CephFS filesystem name', True),
        'sec_label_xattr': (str, 'Name of xattr for security label', True)
    }, 'FSAL configuration'),
    'clients': ([{
        'addresses': ([str], 'list of IP addresses'),
        'access_type': (str, 'Client access type'),
        'squash': (str, 'Client squash policy')
    }], 'List of client configurations')
}

CLUSTER_QOS_APPLY_SCHEMA = {
    'cluster_id': (str, 'Cluster identifier'),
    'qos_type': (str, 'QoS scope: PerShare, PerClient, or PerShare_PerClient', True),
    'enable_bw': (bool, 'Enable bandwidth QoS as part of this apply', True),
    'enable_ops': (bool, 'Enable IOPS QoS as part of this apply', True),
    'disable_qos': (bool, 'If true, disable cluster bandwidth QoS', True),
    'disable_ops': (bool, 'If true, disable cluster IOPS QoS', True),
    'combined_rw_bw_control': (bool, 'Use combined read/write bandwidth limits', True),
    'max_export_write_bw': (int, 'Max export write bandwidth in bytes/s', True),
    'max_export_read_bw': (int, 'Max export read bandwidth in bytes/s', True),
    'max_client_write_bw': (int, 'Max client write bandwidth in bytes/s', True),
    'max_client_read_bw': (int, 'Max client read bandwidth in bytes/s', True),
    'max_export_combined_bw': (int, 'Max combined export read/write bandwidth in bytes/s', True),
    'max_client_combined_bw': (int, 'Max combined client read/write bandwidth in bytes/s', True),
    'max_export_iops': (int, 'Max export IOPS limit', True),
    'max_client_iops': (int, 'Max client IOPS limit', True),
}

EXPORT_QOS_BW_SCHEMA = {
    'cluster_id': (str, 'Cluster identifier'),
    'pseudo_path': (str, 'Export pseudo path'),
    'combined_rw_bw_control': (bool, 'Use combined read/write bandwidth limits', True),
    'max_export_write_bw': (int, 'Max export write bandwidth in bytes/s', True),
    'max_export_read_bw': (int, 'Max export read bandwidth in bytes/s', True),
    'max_client_write_bw': (int, 'Max client write bandwidth in bytes/s', True),
    'max_client_read_bw': (int, 'Max client read bandwidth in bytes/s', True),
    'max_export_combined_bw': (int, 'Max combined export read/write bandwidth in bytes/s', True),
    'max_client_combined_bw': (int, 'Max combined client read/write bandwidth in bytes/s', True),
    'disable_qos': (bool, 'If true, disable export bandwidth QoS', True),
}

EXPORT_QOS_OPS_SCHEMA = {
    'cluster_id': (str, 'Cluster identifier'),
    'pseudo_path': (str, 'Export pseudo path'),
    'max_export_iops': (int, 'Max export IOPS limit', True),
    'max_client_iops': (int, 'Max client IOPS limit', True),
    'disable_ops': (bool, 'If true, disable export IOPS QoS', True),
}


# pylint: disable=not-callable
def NfsTask(name, metadata, wait_for):  # noqa: N802
    def composed_decorator(func):
        return Task("nfs/{}".format(name), metadata, wait_for,
                    partial(serialize_dashboard_exception,
                            include_http_status=True))(func)
    return composed_decorator


def _build_qos_dict(
    max_export_write_bw: Optional[int] = None,
    max_export_read_bw: Optional[int] = None,
    max_client_write_bw: Optional[int] = None,
    max_client_read_bw: Optional[int] = None,
    max_export_combined_bw: Optional[int] = None,
    max_client_combined_bw: Optional[int] = None,
    max_export_iops: int = 0,
    max_client_iops: int = 0,
) -> Dict[str, Any]:
    qos_obj: Dict[str, Any] = {}
    bw_fields = {
        'max_export_write_bw': max_export_write_bw,
        'max_export_read_bw': max_export_read_bw,
        'max_client_write_bw': max_client_write_bw,
        'max_client_read_bw': max_client_read_bw,
        'max_export_combined_bw': max_export_combined_bw,
        'max_client_combined_bw': max_client_combined_bw,
    }
    for key, val in bw_fields.items():
        if val:
            qos_obj[key] = str(val)
    if max_export_iops:
        qos_obj['max_export_iops'] = max_export_iops
    if max_client_iops:
        qos_obj['max_client_iops'] = max_client_iops
    return qos_obj


@APIRouter('/nfs-ganesha/cluster', Scope.NFS_GANESHA)
@APIDoc("NFS-Ganesha Cluster Management API", "NFS-Ganesha")
class NFSGaneshaCluster(RESTController):
    RESOURCE_ID = "cluster_id"

    @staticmethod
    def _format_cluster(cluster_id: str, info: Dict[str, Any]) -> Dict[str, Any]:
        return {"name": cluster_id, **info}

    @ReadPermission
    @RESTController.MethodMap(version=APIVersion.EXPERIMENTAL)
    @EndpointDoc("List NFS-Ganesha clusters",
                 parameters={
                     'info': (bool, 'If true, return detailed cluster info including '
                              'backends, placement, and enable_rdma')
                 },
                 responses={200: [CLUSTER_SCHEMA]})
    def list(self, info: Optional[bool] = False):
        if str_to_bool(info):
            cluster_info = mgr.remote('nfs', 'cluster_info')
            if not isinstance(cluster_info, dict):
                logger.error("Unexpected nfs.cluster_info response: %s", type(cluster_info))
                return []
            return [
                self._format_cluster(key, value)
                for key, value in cluster_info.items()
            ]
        return mgr.remote('nfs', 'cluster_ls')

    @ReadPermission
    @RESTController.MethodMap(version=APIVersion.EXPERIMENTAL)
    @EndpointDoc("Get a single NFS-Ganesha cluster",
                 parameters={
                     'cluster_id': (str, 'Cluster identifier')
                 },
                 responses={200: CLUSTER_SCHEMA})
    def get(self, cluster_id: str) -> Optional[Dict[str, Any]]:
        try:
            info = mgr.remote('nfs', 'cluster_info', cluster_id)
        except ErrorResponse as exc:
            if exc.errno != errno.ENOENT:
                raise
            return None
        if not isinstance(info, dict):
            logger.error("Unexpected nfs.cluster_info response: %s", type(info))
            return None
        if cluster_id not in info:
            return None
        return self._format_cluster(cluster_id, info[cluster_id])

    @raise_on_failure
    @CreatePermission
    @NfsTask('cluster/create', {'cluster_id': '{cluster_id}'}, 2.0)
    @EndpointDoc(
        "Create an NFS cluster",
        parameters={
            'cluster_id': (str, 'Cluster identifier'),
            'placement': (str, 'Placement spec as string (e.g. "2 host1 host2") or '
                          'object with hosts/label/count properties', {'optional': True}),
            'ingress': (bool, 'Enable ingress', {'optional': True}),
            'virtual_ip': (str, 'Virtual IP for ingress', {'optional': True}),
            'ingress_mode': (str, 'Ingress mode (one of: keepalive-only, '
                             'haproxy-standard, haproxy-protocol)', {'optional': True}),
            'port': (int, 'Port to use', {'optional': True}),
            'enable_rdma': (bool, 'Enable NFS over RDMA', {'optional': True}),
            'rdma_port': (int, 'RDMA port', {'optional': True}),
            'enable_nfsv3': (bool, 'Enable NFSv3 protocol', {'optional': True}),
            'ingress_placement': (str, 'Ingress placement spec', {'optional': True}),
            'bind_addrs': ([dict], 'Host to IP bind address mappings', {'optional': True}),
            'monitoring_addrs': ([dict], 'Host to IP monitoring address mappings',
                                 {'optional': True}),
            'monitoring_port': (int, 'Monitoring port', {'optional': True}),
            'networks': ([str], 'Public networks', {'optional': True}),
        }
    )
    @RESTController.MethodMap()
    def create(self, cluster_id: str, placement: Optional[Union[str, Dict]] = None,
               ingress: Optional[bool] = None, virtual_ip: Optional[str] = None,
               ingress_mode: Optional[str] = None, port: Optional[int] = None,
               enable_rdma: Optional[bool] = None,
               rdma_port: Optional[int] = None,
               enable_nfsv3: Optional[bool] = None,
               ingress_placement: Optional[Union[str, Dict]] = None,
               bind_addrs: Optional[List[Dict[str, str]]] = None,
               monitoring_addrs: Optional[List[Dict[str, str]]] = None,
               monitoring_port: Optional[int] = None,
               networks: Optional[Union[str, List[str]]] = None) -> Any:
        """Create an NFS-Ganesha cluster."""
        logger.debug(
            "Creating NFS cluster: cluster_id=%s, placement=%s, ingress=%s",
            cluster_id, placement, ingress
        )

        try:
            return mgr.remote(
                'nfs',
                'cluster_create',
                cluster_id=str(cluster_id),
                placement=placement,
                ingress=ingress,
                virtual_ip=virtual_ip,
                ingress_mode=ingress_mode,
                port=port,
                enable_rdma=enable_rdma or False,
                rdma_port=rdma_port,
                enable_nfsv3=enable_nfsv3 or False,
                ingress_placement=ingress_placement,
                bind_addrs=bind_addrs,
                monitoring_addrs=monitoring_addrs,
                monitoring_port=monitoring_port,
                networks=networks,
            )
        except Exception as e:
            raise NFSException(str(e)) from e

    @raise_on_failure
    @UpdatePermission
    @NfsTask('cluster/edit', {'cluster_id': '{cluster_id}'}, 2.0)
    @EndpointDoc(
        "Update an NFS cluster",
        parameters={
            'cluster_id': (str, 'Cluster identifier'),
            'placement': (str, 'Placement spec as string (e.g. "2 host1 host2") or '
                          'object with hosts/label/count properties', {'optional': True}),
            'ingress': (bool, 'Enable ingress', {'optional': True}),
            'virtual_ip': (str, 'Virtual IP for ingress', {'optional': True}),
            'ingress_mode': (str, 'Ingress mode', {'optional': True}),
            'port': (int, 'Port to use', {'optional': True}),
            'enable_rdma': (bool, 'Enable NFS over RDMA', {'optional': True}),
            'rdma_port': (int, 'RDMA port', {'optional': True}),
            'enable_nfsv3': (bool, 'Enable NFSv3 protocol', {'optional': True}),
            'ingress_placement': (str, 'Ingress placement spec', {'optional': True}),
            'bind_addrs': ([dict], 'Host to IP bind address mappings', {'optional': True}),
            'monitoring_port': (int, 'Monitoring port', {'optional': True}),
            'networks': ([str], 'Public networks', {'optional': True}),
        }
    )
    @RESTController.MethodMap()
    def set(self, cluster_id: str, placement: Optional[Union[str, Dict]] = None,
            ingress: Optional[bool] = None, virtual_ip: Optional[str] = None,
            ingress_mode: Optional[str] = None, port: Optional[int] = None,
            enable_rdma: Optional[bool] = None,
            rdma_port: Optional[int] = None,
            enable_nfsv3: Optional[bool] = None,
            ingress_placement: Optional[Union[str, Dict]] = None,
            bind_addrs: Optional[List[Dict[str, str]]] = None,
            monitoring_port: Optional[int] = None,
            networks: Optional[Union[str, List[str]]] = None) -> Any:
        """Update an NFS-Ganesha cluster by re-applying the spec."""
        logger.debug(
            "Updating NFS cluster: cluster_id=%s, placement=%s",
            cluster_id, placement
        )
        try:
            return mgr.remote(
                'nfs',
                'cluster_update',
                cluster_id=str(cluster_id),
                placement=placement,
                ingress=ingress,
                virtual_ip=virtual_ip,
                ingress_mode=ingress_mode,
                port=port,
                enable_rdma=enable_rdma,
                rdma_port=rdma_port,
                enable_nfsv3=enable_nfsv3,
                ingress_placement=ingress_placement,
                bind_addrs=bind_addrs,
                monitoring_port=monitoring_port,
                networks=networks,
            )
        except Exception as e:
            raise NFSException(str(e)) from e

    @raise_on_failure
    @DeletePermission
    @NfsTask('cluster/delete', {'cluster_id': '{cluster_id}'}, 2.0)
    @EndpointDoc("Delete an NFS cluster",
                 parameters={
                     'cluster_id': (str, 'Cluster identifier')
                 })
    @RESTController.MethodMap()
    def delete(self, cluster_id: str) -> Any:
        """Delete an NFS-Ganesha cluster."""
        logger.debug("Deleting NFS cluster: cluster_id=%s", cluster_id)
        try:
            return mgr.remote('nfs', 'cluster_rm', cluster_id=str(cluster_id))
        except Exception as e:
            raise NFSException(str(e)) from e

    @Endpoint(method='GET', path='/qos', query_params=['cluster_id'])
    @EndpointDoc("Get the cluster QoS configuration for bandwidth and iops",
                 parameters={
                     'cluster_id': (str, 'Cluster identifier')
                 })
    @ReadPermission
    def qos(self, cluster_id: str) -> Dict[str, Any]:
        return mgr.remote('nfs', 'get_cluster_qos', cluster_id, True)

    @Endpoint(method='PATCH', path='/qos')
    @EndpointDoc(
        "Apply cluster bandwidth and IOPS QoS together in one update",
        parameters=CLUSTER_QOS_APPLY_SCHEMA)
    @UpdatePermission
    def apply_cluster_qos(self,
                          cluster_id: str,
                          qos_type: str = '',
                          enable_bw: bool = False,
                          enable_ops: bool = False,
                          disable_qos: bool = False,
                          disable_ops: bool = False,
                          combined_rw_bw_control: bool = False,
                          max_export_write_bw: Optional[int] = None,
                          max_export_read_bw: Optional[int] = None,
                          max_client_write_bw: Optional[int] = None,
                          max_client_read_bw: Optional[int] = None,
                          max_export_combined_bw: Optional[int] = None,
                          max_client_combined_bw: Optional[int] = None,
                          max_export_iops: int = 0,
                          max_client_iops: int = 0) -> Any:
        try:
            qos_obj = _build_qos_dict(
                max_export_write_bw=max_export_write_bw,
                max_export_read_bw=max_export_read_bw,
                max_client_write_bw=max_client_write_bw,
                max_client_read_bw=max_client_read_bw,
                max_export_combined_bw=max_export_combined_bw,
                max_client_combined_bw=max_client_combined_bw,
                max_export_iops=max_export_iops,
                max_client_iops=max_client_iops,
            )
            return mgr.remote(
                'nfs', 'apply_cluster_qos', cluster_id, qos_type,
                enable_bw and not disable_qos,
                enable_ops and not disable_ops,
                disable_qos,
                disable_ops,
                combined_rw_bw_control,
                **qos_obj)
        except Exception as e:
            raise NFSException(
                f"Failed to apply QoS for cluster '{cluster_id}': {e}")


@APIRouter('/nfs-ganesha/export', Scope.NFS_GANESHA)
@APIDoc(group="NFS-Ganesha")
class NFSGaneshaExports(RESTController):
    RESOURCE_ID = "cluster_id/export_id"

    @staticmethod
    def _get_schema_export(export: Dict[str, Any]) -> Dict[str, Any]:
        """
        Method that avoids returning export info not exposed in the export schema
        e.g., rgw user access/secret keys.
        """
        schema_fsal_info = {}
        for key in export['fsal'].keys():
            if key in EXPORT_SCHEMA['fsal'][0].keys():  # type: ignore
                schema_fsal_info[key] = export['fsal'][key]
        export['fsal'] = schema_fsal_info
        return export

    @EndpointDoc("List all or cluster specific NFS-Ganesha exports",
                 responses={200: [EXPORT_SCHEMA]})
    def list(self, cluster_id=None) -> List[Dict[str, Any]]:
        exports = []
        for export in mgr.remote('nfs', 'export_ls', cluster_id, True):
            exports.append(self._get_schema_export(export))

        return exports

    @handle_cephfs_error()
    @NfsTask('create', {'path': '{path}', 'fsal': '{fsal.name}',
                        'cluster_id': '{cluster_id}'}, 2.0)
    @EndpointDoc("Creates a new NFS-Ganesha export",
                 parameters=CREATE_EXPORT_SCHEMA,
                 responses={201: EXPORT_SCHEMA})
    @RESTController.MethodMap(version=APIVersion(2, 0))  # type: ignore
    def create(self, path, cluster_id, pseudo, access_type,
               squash, security_label, protocols, transports, fsal, clients) -> Dict[str, Any]:
        if hasattr(fsal, 'user_id'):
            fsal.pop('user_id')  # mgr/nfs does not let you customize user_id
        raw_ex = {
            'path': path,
            'pseudo': pseudo,
            'cluster_id': cluster_id,
            'access_type': access_type,
            'squash': squash,
            'security_label': security_label,
            'protocols': protocols,
            'transports': transports,
            'fsal': fsal,
            'clients': clients
        }
        result = mgr.remote('nfs', 'export_apply', cluster_id, json.dumps(raw_ex))
        if result.has_error:
            raise NFSException(
                result.mgr_status_value() or 'Failed to create export'
            )

        return self._get_schema_export(raw_ex)

    @EndpointDoc("Get an NFS-Ganesha export",
                 parameters={
                     'cluster_id': (str, 'Cluster identifier'),
                     'export_id': (str, "Export ID")
                 },
                 responses={200: EXPORT_SCHEMA})
    def get(self, cluster_id, export_id) -> Optional[Dict[str, Any]]:
        export_id = int(export_id)
        export = mgr.remote('nfs', 'export_get', cluster_id, export_id)
        if export:
            export = self._get_schema_export(export)

        return export

    @NfsTask('edit', {'cluster_id': '{cluster_id}', 'export_id': '{export_id}'},
             2.0)
    @EndpointDoc("Updates an NFS-Ganesha export",
                 parameters=dict(export_id=(int, "Export ID"),
                                 **CREATE_EXPORT_SCHEMA),
                 responses={200: EXPORT_SCHEMA})
    @RESTController.MethodMap(version=APIVersion(2, 0))  # type: ignore
    def set(self, cluster_id, export_id, path, pseudo, access_type,
            squash, security_label, protocols, transports, fsal, clients) -> Dict[str, Any]:

        if hasattr(fsal, 'user_id'):
            fsal.pop('user_id')  # mgr/nfs does not let you customize user_id
        raw_ex = {
            'path': path,
            'pseudo': pseudo,
            'cluster_id': cluster_id,
            'export_id': export_id,
            'access_type': access_type,
            'squash': squash,
            'security_label': security_label,
            'protocols': protocols,
            'transports': transports,
            'fsal': fsal,
            'clients': clients
        }

        existing_export = mgr.remote('nfs', 'export_get', cluster_id, export_id)
        if existing_export and raw_ex:
            ss_export_fsal = existing_export.get('fsal', {})
            for key, value in ss_export_fsal.items():
                raw_ex['fsal'][key] = value
            # A CephFS export moved to another path cannot keep the client it
            # is mounted on, nor the user_id derived from that client, so both
            # are left for mgr/nfs to work out for the new path. An export
            # stored before cmount_path existed has no client to keep either,
            # and its user_id is the one mgr/nfs is about to replace, so it
            # goes the same way rather than being sent back as a mismatch.
            if (ss_export_fsal.get('name') == NFS_GANESHA_SUPPORTED_FSALS[0]
                    and (not ss_export_fsal.get('cmount_path')
                         or os.path.normpath(existing_export.get('path', ''))
                         != os.path.normpath(path))):
                raw_ex['fsal'].pop('cmount_path', None)
                raw_ex['fsal'].pop('user_id', None)

            # Preserve existing QoS on export update.
            if existing_export.get('qos_block'):
                raw_ex['qos_block'] = existing_export['qos_block']

        result = mgr.remote('nfs', 'export_apply', cluster_id, json.dumps(raw_ex))
        if result.has_error:
            raise NFSException(
                result.mgr_status_value() or 'Failed to update export'
            )
        return self._get_schema_export(raw_ex)

    @NfsTask('delete', {'cluster_id': '{cluster_id}',
                        'export_id': '{export_id}'}, 2.0)
    @EndpointDoc("Deletes an NFS-Ganesha export",
                 parameters={
                     'cluster_id': (str, 'Cluster identifier'),
                     'export_id': (int, "Export ID")
                 })
    @RESTController.MethodMap(version=APIVersion(2, 0))  # type: ignore
    def delete(self, cluster_id, export_id):
        export_id = int(export_id)

        export = mgr.remote('nfs', 'export_get', cluster_id, export_id)
        if not export:
            raise DashboardException(
                http_status_code=404,
                msg=f'Export with id {export_id} not found.',
                component='nfs')
        mgr.remote('nfs', 'export_rm', cluster_id, export['pseudo'])

    @Endpoint(method='GET', path='/qos', query_params=['cluster_id', 'pseudo_path'])
    @EndpointDoc("Get the export QoS configuration for bandwidth and IOPS",
                 parameters={
                     'cluster_id': (str, 'Cluster identifier'),
                     'pseudo_path': (str, 'Export pseudo path')
                 })
    @ReadPermission
    def qos(self, cluster_id: str, pseudo_path: str) -> Dict[str, Any]:
        return mgr.remote('nfs', 'get_export_qos', cluster_id, pseudo_path, True)

    @Endpoint(method='PATCH', path='/qos')
    @EndpointDoc("Enable/disable export QoS configuration for bandwidth",
                 parameters=EXPORT_QOS_BW_SCHEMA)
    @UpdatePermission
    def toggle_export_qos_bandwidth(self,
                                    cluster_id: str,
                                    pseudo_path: str,
                                    max_export_write_bw: Optional[int] = None,
                                    max_export_read_bw: Optional[int] = None,
                                    max_client_write_bw: Optional[int] = None,
                                    max_client_read_bw: Optional[int] = None,
                                    max_export_combined_bw: Optional[int] = None,
                                    max_client_combined_bw: Optional[int] = None,
                                    combined_rw_bw_control: bool = False,
                                    disable_qos: bool = False) -> Any:
        try:
            if disable_qos:
                return mgr.remote('nfs', 'disable_export_qos_bw', cluster_id, pseudo_path)
            qos_obj = _build_qos_dict(
                max_export_write_bw=max_export_write_bw,
                max_export_read_bw=max_export_read_bw,
                max_client_write_bw=max_client_write_bw,
                max_client_read_bw=max_client_read_bw,
                max_export_combined_bw=max_export_combined_bw,
                max_client_combined_bw=max_client_combined_bw,
            )
            return mgr.remote('nfs', 'enable_export_qos_bw', cluster_id, pseudo_path,
                              combined_rw_bw_control, **qos_obj)
        except Exception as e:
            raise NFSException(
                f"Failed to update QoS bandwidth for export '{pseudo_path}': {e}")

    @Endpoint(method='PATCH', path='/qos/ops')
    @EndpointDoc("Enable/disable export QoS configuration for operations",
                 parameters=EXPORT_QOS_OPS_SCHEMA)
    @UpdatePermission
    def toggle_export_qos_operations(self,
                                     cluster_id: str,
                                     pseudo_path: str,
                                     max_export_iops: int = 0,
                                     max_client_iops: int = 0,
                                     disable_ops: bool = False) -> Any:
        try:
            if disable_ops:
                return mgr.remote('nfs', 'disable_export_qos_ops', cluster_id, pseudo_path)
            obj = _build_qos_dict(
                max_export_iops=max_export_iops,
                max_client_iops=max_client_iops,
            )
            return mgr.remote('nfs', 'enable_export_qos_ops', cluster_id, pseudo_path, **obj)
        except Exception as e:
            raise NFSException(
                f"Failed to update QoS IOPS for export '{pseudo_path}': {e}")


@UIRouter('/nfs-ganesha', Scope.NFS_GANESHA)
class NFSGaneshaUi(BaseController):
    @Endpoint('GET', '/fsals')
    @ReadPermission
    def fsals(self):
        return NFS_GANESHA_SUPPORTED_FSALS

    @Endpoint('GET', '/lsdir')
    @ReadPermission
    def lsdir(self, fs_name, root_dir=None, depth=1):  # pragma: no cover
        if root_dir is None:
            root_dir = "/"
        if not root_dir.startswith('/'):
            root_dir = '/{}'.format(root_dir)
        root_dir = os.path.normpath(root_dir)

        try:
            depth = int(depth)
            error_msg = ''
            if depth < 0:
                error_msg = '`depth` must be greater or equal to 0.'
            if depth > 5:
                logger.warning("Limiting depth to maximum value of 5: "
                               "input depth=%s", depth)
                depth = 5
        except ValueError:
            error_msg = '`depth` must be an integer.'
        finally:
            if error_msg:
                raise DashboardException(code=400,
                                         component='nfs',
                                         msg=error_msg)

        try:
            cfs = CephFS(fs_name)
            paths = [root_dir]
            paths.extend([p['path'].rstrip('/')
                          for p in cfs.ls_dir(root_dir, depth)])
        except (cephfs.ObjectNotFound, cephfs.PermissionError):
            paths = []
        return {'paths': paths}

    @Endpoint('GET', '/cephfs/filesystems')
    @ReadPermission
    def filesystems(self):
        return CephFS.list_filesystems()

    @Endpoint()
    @ReadPermission
    def status(self):
        status = {'available': True, 'message': None}
        try:
            mgr.remote('nfs', 'cluster_ls')
        except (ImportError, RuntimeError) as error:
            logger.exception(error)
            status['available'] = False
            status['message'] = str(error)  # type: ignore

        return status
