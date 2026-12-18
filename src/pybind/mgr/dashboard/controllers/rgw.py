# -*- coding: utf-8 -*-

# pylint: disable=C0302

import json
import logging
import re
from typing import Any, Dict, List, NamedTuple, Optional, Union

import cherrypy

from .. import mgr
from ..exceptions import DashboardException, ViewCacheNoDataException
from ..model.rgw import KmipConfig, KmsProviders, VaultConfig
from ..rest_client import RequestException
from ..security import Permission, Scope
from ..services.auth import AuthManager, JwtManager
from ..services.ceph_service import CephService
from ..services.rgw_client import _SYNC_GROUP_ID, NoRgwDaemonsException, \
    RgwClient, RgwMultisite, RgwMultisiteAutomation, RgwRateLimit, \
    RgwTopicmanagement
from ..services.rgw_iam import RgwAccounts
from ..services.service import RgwServiceManager, wait_for_daemon_to_start
from ..tools import ViewCache, json_str_to_object, str_to_bool
from . import APIDoc, APIRouter, BaseController, CreatePermission, \
    CRUDCollectionMethod, CRUDEndpoint, DeletePermission, Endpoint, \
    EndpointDoc, ReadPermission, RESTController, UIRouter, UpdatePermission, \
    allow_empty_body
from ._crud import CRUDMeta, Form, FormField, FormTaskInfo, Icon, MethodType, \
    TableAction, Validator, VerticalContainer
from ._version import APIVersion

logger = logging.getLogger("controllers.rgw")


# radosgw-admin updates a limit only when its flag is present. 0 disables that
# limit; omit the field to leave the current value unchanged. uid is supplied
# per endpoint (bucket name or user ID).
_RATE_LIMIT_UNCHANGED = (
    '0 disables this limit. Omit to leave the current value unchanged.')
RATE_LIMIT_SET_PARAMS = {
    'enabled': (bool, 'Enable or disable the rate limit. '
                'Omit to leave the current state unchanged.', True),
    'max_read_ops': (
        int, 'Max read ops per interval per RGW. ' + _RATE_LIMIT_UNCHANGED,
        True),
    'max_write_ops': (
        int, 'Max write ops per interval per RGW. ' + _RATE_LIMIT_UNCHANGED,
        True),
    'max_read_bytes': (
        int, 'Max read bytes per interval per RGW. ' + _RATE_LIMIT_UNCHANGED,
        True),
    'max_write_bytes': (
        int, 'Max write bytes per interval per RGW. ' + _RATE_LIMIT_UNCHANGED,
        True),
    'max_list_ops': (
        int, 'Max list ops per interval per RGW. ' + _RATE_LIMIT_UNCHANGED,
        True),
    'max_delete_ops': (
        int, 'Max delete ops per interval per RGW. ' + _RATE_LIMIT_UNCHANGED,
        True),
    'daemon_name': (str, 'RGW daemon name.', True),
}


RGW_SCHEMA = {
    "available": (bool, "Is RGW available?"),
    "message": (str, "Descriptions")
}

RGW_DAEMON_SCHEMA = {
    "id": (str, "Daemon ID"),
    "version": (str, "Ceph Version"),
    "server_hostname": (str, ""),
    "zonegroup_name": (str, "Zone Group"),
    "zone_name": (str, "Zone"),
    "port": (int, "Port"),
    "http_port": (int, "HTTP Port")
}

RGW_USER_SCHEMA = {
    "list_of_users": ([str], "list of rgw users")
}


def _get_owner(owner, daemon_name=None):
    accounts = RgwAccounts().get_accounts(daemon_name)

    # if the owner is present in the accounts list,
    # then the bucket is owned by an account.
    # hence we will use dashboard user to fetch the
    # bucket info
    return owner if owner not in accounts else RgwServiceManager.user


@UIRouter('/rgw', Scope.RGW)
@APIDoc("RGW Management API", "Rgw")
class Rgw(BaseController):
    @Endpoint()
    @ReadPermission
    @EndpointDoc("Display RGW Status",
                 responses={200: RGW_SCHEMA})
    def status(self) -> dict:
        status = {'available': False, 'message': None}
        try:
            instance = RgwClient.admin_instance()
            # Check if the service is online.
            try:
                is_online = instance.is_service_online()
            except RequestException as e:
                # Drop this instance because the RGW client seems not to
                # exist anymore (maybe removed via orchestrator). Removing
                # the instance from the cache will result in the correct
                # error message next time when the backend tries to
                # establish a new connection (-> 'No RGW found' instead
                # of 'RGW REST API failed request ...').
                # Note, this only applies to auto-detected RGW clients.
                RgwClient.drop_instance(instance)
                raise e
            if not is_online:
                msg = 'Failed to connect to the Object Gateway\'s Admin Ops API.'
                raise RequestException(msg)
            # Ensure the system flag is set for the API user ID.
            if not instance.is_system_user():  # pragma: no cover - no complexity there
                msg = 'The system flag is not set for user "{}".'.format(
                    instance.userid)
                raise RequestException(msg)
            status['available'] = True
        except (DashboardException, RequestException, NoRgwDaemonsException) as ex:
            status['message'] = str(ex)  # type: ignore
        return status


@UIRouter('/rgw/multisite')
class RgwMultisiteStatus(RESTController):
    @Endpoint()
    @ReadPermission
    @EndpointDoc("Get the multisite sync status")
    # pylint: disable=R0801
    def status(self):
        status = {'available': True, 'message': None}
        multisite_instance = RgwMultisite()
        is_multisite_configured = multisite_instance.get_multisite_status()
        if not is_multisite_configured:
            status['available'] = False
            status['message'] = 'Multi-site provides disaster recovery and may also \
                serve as a foundation for content delivery networks'  # type: ignore
        return status

    @RESTController.Collection(method='PUT', path='/migrate')
    @allow_empty_body
    # pylint: disable=W0102,W0613
    def migrate(self, daemon_name=None, realm_name=None, zonegroup_name=None, zone_name=None,
                zonegroup_endpoints=None, zone_endpoints=None, username=None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.migrate_to_multisite(realm_name, zonegroup_name,
                                                         zone_name, zonegroup_endpoints,
                                                         zone_endpoints, username)
        return result

    @RESTController.Collection(method='POST', path='/multisite-replications')
    @allow_empty_body
    # pylint: disable=W0102,W0613
    def setup_multisite_replication(self, daemon_name=None, realm_name=None, zonegroup_name=None,
                                    zonegroup_endpoints=None, zone_name=None,
                                    zone_endpoints=None, username=None, cluster_fsid=None,
                                    replication_zone_name=None, cluster_details=None,
                                    selectedRealmName=None, secondary_tier_type=None):
        multisite_instance = RgwMultisiteAutomation()
        result = multisite_instance.setup_multisite_replication(realm_name, zonegroup_name,
                                                                zonegroup_endpoints, zone_name,
                                                                zone_endpoints,
                                                                username, cluster_fsid,
                                                                replication_zone_name,
                                                                cluster_details,
                                                                selectedRealmName,
                                                                secondary_tier_type)
        return result

    @RESTController.Collection(method='PUT', path='/setup-rgw-credentials')
    @allow_empty_body
    # pylint: disable=W0102,W0613
    def restart_rgw_daemons_and_set_credentials(self):
        rgw_service_manager_instance = RgwServiceManager()
        result = rgw_service_manager_instance.configure_rgw_credentials()
        return result

    @RESTController.Collection(method='GET', path='/available-ports')
    @allow_empty_body
    # pylint: disable=W0102,W0613
    def get_available_ports(self):
        rgw_service_manager_instance = RgwServiceManager()
        result = rgw_service_manager_instance.find_available_port()
        return result

    @RESTController.Collection(method='GET', path='/check-daemons-status')
    @allow_empty_body
    # pylint: disable=W0102,W0613
    def check_daemons_status(self, service_name=None):
        result = wait_for_daemon_to_start(service_name=service_name)
        return result


@APIRouter('rgw/multisite', Scope.RGW)
@APIDoc("RGW Multisite Management API", "RgwMultisite")
class RgwMultisiteController(RESTController):
    @Endpoint(path='/sync_status')
    @EndpointDoc("Get the sync status")
    @ReadPermission
    @allow_empty_body
    # pylint: disable=W0102,W0613
    def get_sync_status(self, daemon_name=None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_multisite_sync_status(daemon_name)
        return result

    @Endpoint(path='/sync-policy')
    @EndpointDoc("Get the sync policy")
    @ReadPermission
    def get_sync_policy(self, bucket_name='', zonegroup_name='', all_policy=None, daemon_name=''):
        multisite_instance = RgwMultisite()
        all_policy = str_to_bool(all_policy)
        if all_policy:
            sync_policy_list = []
            # Filter buckets by daemon_name to only get buckets from that daemon's zone/zonegroup
            buckets = json.loads(RgwBucket().list(
                stats=False, daemon_name=daemon_name if daemon_name else None))
            # Get zonegroup from daemon if daemon_name is provided, otherwise use default
            target_zonegroup = ''
            if daemon_name:
                target_zonegroup = (
                    multisite_instance.get_zonegroup_from_daemon(daemon_name) or '')
            if not target_zonegroup:
                zonegroups_info = RgwMultisite().get_all_zonegroups_info()
                if 'zonegroups' in zonegroups_info and 'default_zonegroup' in zonegroups_info:
                    target_zonegroup = next(
                        (zonegroup['name'] for zonegroup in zonegroups_info['zonegroups']
                            if 'id' in zonegroup and 'name' in zonegroup
                            and zonegroup['id'] == zonegroups_info['default_zonegroup']),
                        ''
                    )
            for bucket in buckets:
                try:
                    sync_policy = multisite_instance.get_sync_policy(
                        bucket, zonegroup_name, daemon_name)
                    for policy in sync_policy['groups']:
                        policy['bucketName'] = bucket
                        sync_policy_list.append(policy)
                except DashboardException:
                    # Skip buckets that don't have sync policies or aren't accessible
                    logger.debug("Skipping bucket %s - no sync policy or not accessible", bucket)
                    continue
            other_sync_policy = multisite_instance.get_sync_policy(
                bucket_name, zonegroup_name, daemon_name)
            for policy in other_sync_policy['groups']:
                policy['zonegroup'] = target_zonegroup
                sync_policy_list.append(policy)
            return sync_policy_list
        return multisite_instance.get_sync_policy(bucket_name, zonegroup_name, daemon_name)

    @Endpoint(path='/sync-policy-group')
    @EndpointDoc("Get the sync policy group")
    @ReadPermission
    def get_sync_policy_group(self, group_id: str, bucket_name='', daemon_name=''):
        multisite_instance = RgwMultisite()
        return multisite_instance.get_sync_policy_group(group_id, bucket_name, '', daemon_name)

    @Endpoint(method='POST', path='/sync-policy-group')
    @EndpointDoc("Create the sync policy group")
    @CreatePermission
    def create_sync_policy_group(self, group_id: str, status: str, bucket_name='', daemon_name=''):
        multisite_instance = RgwMultisite()
        return multisite_instance.create_sync_policy_group(
            group_id, status, bucket_name, True, daemon_name)

    @Endpoint(method='PUT', path='/sync-policy-group')
    @EndpointDoc("Update the sync policy group")
    @UpdatePermission
    def update_sync_policy_group(self, group_id: str, status: str, bucket_name='', daemon_name=''):
        multisite_instance = RgwMultisite()
        return multisite_instance.update_sync_policy_group(
            group_id, status, bucket_name, True, daemon_name)

    @Endpoint(method='DELETE', path='/sync-policy-group')
    @EndpointDoc("Remove the sync policy group")
    @DeletePermission
    def remove_sync_policy_group(self, group_id: str, bucket_name='', daemon_name=''):
        multisite_instance = RgwMultisite()
        return multisite_instance.remove_sync_policy_group(group_id, bucket_name, True, daemon_name)

    @Endpoint(method='PUT', path='/sync-flow')
    @EndpointDoc("Create or update the sync flow")
    @CreatePermission
    def create_sync_flow(self, flow_id: str, flow_type: str, group_id: str,
                         source_zone: Optional[str] = None,
                         destination_zone: Optional[str] = None,
                         zones: Optional[Dict[str, List]] = None,
                         bucket_name='', daemon_name=''):
        multisite_instance = RgwMultisite()
        return multisite_instance.create_sync_flow(
            group_id, flow_id, flow_type, zones, bucket_name, source_zone,
            destination_zone, True, daemon_name)

    @Endpoint(method='DELETE', path='/sync-flow')
    @EndpointDoc("Remove the sync flow")
    @DeletePermission
    def remove_sync_flow(self, flow_id: str, flow_type: str, group_id: str,
                         source_zone='', destination_zone='', zones: Optional[List[str]] = None,
                         bucket_name='', daemon_name=''):
        multisite_instance = RgwMultisite()
        return multisite_instance.remove_sync_flow(
            group_id, flow_id, flow_type, source_zone, destination_zone,
            zones, bucket_name, True, daemon_name)

    @Endpoint(method='PUT', path='/sync-pipe')
    @EndpointDoc("Create or update the sync pipe")
    @CreatePermission
    def create_sync_pipe(self, group_id: str, pipe_id: str,
                         source_zones: Dict[str, Any],
                         destination_zones: Dict[str, Any],
                         source_bucket: str = '',
                         destination_bucket: str = '', bucket_name: str = '',
                         user: str = '', mode: str = '', daemon_name=''):
        multisite_instance = RgwMultisite()
        return multisite_instance.create_sync_pipe(group_id, pipe_id, source_zones,
                                                   destination_zones, source_bucket,
                                                   destination_bucket, bucket_name, True,
                                                   user, mode, daemon_name)

    @Endpoint(method='DELETE', path='/sync-pipe')
    @EndpointDoc("Remove the sync pipe")
    @DeletePermission
    def remove_sync_pipe(self, group_id: str, pipe_id: str,
                         source_zones: Optional[List[str]] = None,
                         destination_zones: Optional[List[str]] = None,
                         bucket_name: str = '', daemon_name=''):
        multisite_instance = RgwMultisite()
        return multisite_instance.remove_sync_pipe(
            group_id, pipe_id, source_zones, destination_zones,
            bucket_name, True, daemon_name)


@APIRouter('/rgw/daemon', Scope.RGW)
@APIDoc("RGW Daemon Management API", "RgwDaemon")
class RgwDaemon(RESTController):
    @EndpointDoc("Display RGW Daemons",
                 responses={200: [RGW_DAEMON_SCHEMA]})
    def list(self) -> List[dict]:
        daemons: List[dict] = []
        try:
            instance = RgwClient.admin_instance()
        except NoRgwDaemonsException:
            return daemons

        for hostname, server in CephService.get_service_map('rgw').items():
            for service in server['services']:
                metadata = service['metadata']

                frontend_config = metadata['frontend_config#0']

                # The first port option wins: cephadm writes the ports it
                # manages (ssl_port/ssl_endpoint, then port/endpoint) before
                # any rgw_frontend_extra_args. A secondary (plain HTTP) port is
                # only reported when the first option is an SSL one. Values may
                # carry an address ("port=1.2.3.4:80"); only the port is kept.
                port_options = re.findall(
                    r"(?<!\S)(ssl_)?(?:port=(?:\S*:)?|endpoint=\S+:)(\d+)", frontend_config)
                port = None
                http_port = None
                if port_options:
                    is_ssl, port = port_options[0]
                    if is_ssl:
                        http_port = next(
                            (p for ssl, p in port_options[1:] if not ssl), None)

                # extract per-daemon service data and health
                daemon = {
                    'id': metadata['id'],
                    'service_map_id': service['id'],
                    'version': metadata['ceph_version'],
                    'server_hostname': hostname,
                    'realm_name': metadata['realm_name'],
                    'zonegroup_name': metadata['zonegroup_name'],
                    'zonegroup_id': metadata['zonegroup_id'],
                    'zone_name': metadata['zone_name'],
                    'default': instance.daemon.name == metadata['id'],
                    'port': int(port) if port else None,
                    'http_port': int(http_port) if http_port else None,
                }

                daemons.append(daemon)

        return sorted(daemons, key=lambda k: k['id'])

    def get(self, svc_id):
        # type: (str) -> dict
        daemon = {
            'rgw_metadata': [],
            'rgw_id': svc_id,
            'rgw_status': []
        }
        service = CephService.get_service('rgw', svc_id)
        if not service:
            raise cherrypy.NotFound('Service rgw {} is not available'.format(svc_id))

        metadata = service['metadata']
        status = service['status']
        if 'json' in status:
            try:
                status = json.loads(status['json'])
            except ValueError:
                logger.warning('%s had invalid status json', service['id'])
                status = {}
        else:
            logger.warning('%s has no key "json" in status', service['id'])

        daemon['rgw_metadata'] = metadata
        daemon['rgw_status'] = status
        return daemon

    @RESTController.Collection(method='PUT', path='/set_multisite_config')
    @allow_empty_body
    def set_multisite_config(self, realm_name=None, zonegroup_name=None,
                             zone_name=None, daemon_name=None):
        CephService.set_multisite_config(realm_name, zonegroup_name, zone_name, daemon_name)


class RgwRESTController(RESTController):
    def proxy(self, daemon_name, method, path, params=None, json_response=True):
        try:
            instance = RgwClient.admin_instance(daemon_name=daemon_name)
            result = instance.proxy(method, path, params, None)
            if json_response:
                result = json_str_to_object(result)
            return result
        except (DashboardException, RequestException) as e:
            response = getattr(e, 'response', None)
            if isinstance(e, RequestException) and response is not None:
                http_status_code = getattr(response, 'status_code', 500)
            else:
                http_status_code = getattr(e, 'status_code', getattr(e, 'status', None)) or 500
            raise DashboardException(e, http_status_code=http_status_code, component='rgw')


@APIRouter('/rgw/site', Scope.RGW)
@APIDoc("RGW Site Management API", "RgwSite")
class RgwSite(RgwRESTController):
    def list(self, query=None, daemon_name=None):
        if query == 'placement-targets':
            return RgwClient.admin_instance(daemon_name=daemon_name).get_placement_targets()
        if query == 'realms':
            return RgwClient.admin_instance(daemon_name=daemon_name).get_realms()
        if query == 'default-realm':
            return RgwClient.admin_instance(daemon_name=daemon_name).get_default_realm()
        if query == 'default-zonegroup':
            return RgwMultisite().get_all_zonegroups_info()['default_zonegroup']

        # @TODO: for multisite: by default, retrieve cluster topology/map.
        raise DashboardException(http_status_code=501, component='rgw', msg='Not Implemented')


@APIRouter('/rgw/bucket', Scope.RGW)
@APIDoc("RGW Bucket Management API", "RgwBucket")
class RgwBucket(RgwRESTController):
    def _append_bid(self, bucket):
        """
        Append the bucket identifier that looks like [<tenant>/]<bucket>.
        See http://docs.ceph.com/docs/nautilus/radosgw/multitenancy/ for
        more information.
        :param bucket: The bucket parameters.
        :type bucket: dict
        :return: The modified bucket parameters including the 'bid' parameter.
        :rtype: dict
        """
        if isinstance(bucket, dict):
            bucket['bid'] = '{}/{}'.format(bucket['tenant'], bucket['bucket']) \
                if bucket['tenant'] else bucket['bucket']
        return bucket

    def _get_versioning(self, owner, daemon_name, bucket_name):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.get_bucket_versioning(bucket_name)

    def _set_versioning(self, owner, daemon_name, bucket_name, versioning_state, mfa_delete,
                        mfa_token_serial, mfa_token_pin):
        bucket_versioning = self._get_versioning(owner, daemon_name, bucket_name)
        if versioning_state != bucket_versioning['Status']\
                or (mfa_delete and mfa_delete != bucket_versioning['MfaDelete']):
            rgw_client = RgwClient.instance(owner, daemon_name)
            rgw_client.set_bucket_versioning(bucket_name, versioning_state, mfa_delete,
                                             mfa_token_serial, mfa_token_pin)

    def _set_encryption(self, bid, encryption_type, key_id, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        rgw_client.set_bucket_encryption(bid, key_id, encryption_type)

    def _get_encryption(self, bucket_name, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.get_bucket_encryption(bucket_name)

    def _delete_encryption(self, bucket_name, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.delete_bucket_encryption(bucket_name)

    def _get_locking(self, owner, daemon_name, bucket_name):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.get_bucket_locking(bucket_name)

    def _set_locking(self, owner, daemon_name, bucket_name, mode,
                     retention_period_days, retention_period_years):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.set_bucket_locking(bucket_name, mode,
                                             retention_period_days,
                                             retention_period_years)

    def _get_policy(self, bucket: str, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.get_bucket_policy(bucket)

    def _set_policy(self, bucket_name: str, policy: str, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.set_bucket_policy(bucket_name, policy)

    def _set_tags(self, bucket_name, tags, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.set_tags(bucket_name, tags)

    def _get_lifecycle_progress(self, daemon_name=None):
        try:
            rgw_client = RgwClient.admin_instance(daemon_name=daemon_name)
            progress = rgw_client.get_lifecycle_progress()
        except (DashboardException, RequestException):
            logger.exception('Failed to get lifecycle progress')
            return []
        return progress if isinstance(progress, list) else []

    def _get_lifecycle(self, bucket_name: str, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.get_lifecycle(bucket_name)

    def _set_lifecycle(self, bucket_name: str, lifecycle: str, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.set_lifecycle(bucket_name, lifecycle)

    def _delete_lifecycle(self, bucket_name: str, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.delete_lifecycle(bucket_name)

    def _get_notification(self, bucket_name: str = '',
                          daemon_name=None, owner=None):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.get_notification(bucket_name)

    def _set_notification(self, bucket_name: str,
                          notification: Optional[str] = None,
                          daemon_name=None, owner=None):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.set_notification(bucket_name, notification)

    def _delete_notification(self, bucket_name: str, notification_id: str,
                             daemon_name=None, owner=None):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.delete_notification(bucket_name, notification_id)

    def _get_acl(self, bucket_name, daemon_name, owner):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return str(rgw_client.get_acl(bucket_name))

    def _set_acl(self, bucket_name: str, acl: str, owner, daemon_name):
        rgw_client = RgwClient.instance(owner, daemon_name)
        return rgw_client.set_acl(bucket_name, acl)

    def _set_replication(self, bucket_name: str, replication: bool, owner, daemon_name):
        multisite = RgwMultisite()
        # return immediately if the multisite is not configured
        if not multisite.get_multisite_status():
            return None

        rgw_client = RgwClient.instance(owner, daemon_name)

        if replication:
            zonegroup_name = RgwClient.admin_instance(
                daemon_name=daemon_name).get_default_zonegroup()
            policy_exists = multisite.policy_group_exists(
                _SYNC_GROUP_ID, zonegroup_name, daemon_name=daemon_name)
            if not policy_exists:
                multisite.create_dashboard_admin_sync_group(
                    zonegroup_name=zonegroup_name, daemon_name=daemon_name)
            return rgw_client.set_bucket_replication(bucket_name)

        return rgw_client.delete_bucket_replication(bucket_name)

    def _get_replication(self, bucket_name: str, owner, daemon_name):
        multisite = RgwMultisite()
        rgw_client = RgwClient.instance(owner, daemon_name)
        replication_config = rgw_client.get_bucket_replication(bucket_name)

        # Check if there's a valid S3 replication config with actual rules
        replication_rules_configured = bool(replication_config and replication_config.get('Rule'))

        # Check for sync policies
        sync_policy_active = False
        try:
            sync_policy = multisite.get_sync_policy(
                bucket_name=bucket_name, daemon_name=daemon_name)
            # Check if there are sync policy groups with 'enabled' status
            groups = sync_policy.get('groups', [])
            sync_policy_active = any(g.get('status', '').lower() == 'enabled' for g in groups)
        except (RequestException, DashboardException):
            # Silently ignore errors from sync policy check
            pass

        return {
            'sync_policy_active': sync_policy_active,
            'replication_rules_configured': replication_rules_configured,
            'policy': replication_config if replication_config else {}
        }

    @staticmethod
    def strip_tenant_from_bucket_name(bucket_name):
        # type (str) -> str
        """
        >>> RgwBucket.strip_tenant_from_bucket_name('tenant/bucket-name')
        'bucket-name'
        >>> RgwBucket.strip_tenant_from_bucket_name('bucket-name')
        'bucket-name'
        """
        return bucket_name[bucket_name.find('/') + 1:]

    @staticmethod
    def get_s3_bucket_name(bucket_name, tenant=None):
        # type (str, str) -> str
        """
        >>> RgwBucket.get_s3_bucket_name('bucket-name', 'tenant')
        'tenant:bucket-name'
        >>> RgwBucket.get_s3_bucket_name('tenant/bucket-name', 'tenant')
        'tenant:bucket-name'
        >>> RgwBucket.get_s3_bucket_name('bucket-name')
        'bucket-name'
        """
        bucket_name = RgwBucket.strip_tenant_from_bucket_name(bucket_name)
        if tenant:
            bucket_name = '{}:{}'.format(tenant, bucket_name)
        return bucket_name

    def map_bucket_owners(self, result, daemon_name):
        """
        Replace bucket owner IDs with account names for a list of buckets.

        :param result: List of bucket dicts with 'owner' keys.
        :param daemon_name: RGW daemon identifier.
        :return: Modified result with owner names instead of IDs.
        """
        # Get unique owner IDs from buckets
        owner_ids = {bucket['owner'] for bucket in result}

        # Get available account IDs
        valid_accounts = set(RgwAccounts().get_accounts(daemon_name))

        # Determine which owner IDs are valid and need querying
        query_ids = owner_ids & valid_accounts

        # Fetch account names for valid owner IDs
        id_to_name = {}
        for owner_id in query_ids:
            try:
                account = self.proxy(daemon_name, 'GET', 'account', {'id': owner_id})
                if 'name' in account:
                    id_to_name[owner_id] = account['name']
            except RequestException:
                continue

        # Replace owner IDs with names in the bucket list
        for bucket in result:
            owner_id = bucket.get('owner')
            if owner_id in id_to_name:
                bucket['owner'] = id_to_name[owner_id]

        return result

    @RESTController.MethodMap(version=APIVersion(1, 1))  # type: ignore
    def list(self, stats: bool = False, daemon_name: Optional[str] = None,
             uid: Optional[str] = None) -> List[Union[str, Dict[str, Any]]]:
        query_params = f'?stats={str_to_bool(stats)}'
        if uid and uid.strip():
            query_params = f'{query_params}&uid={uid.strip()}'
        result = self.proxy(daemon_name, 'GET', 'bucket{}'.format(query_params))
        if str_to_bool(stats):
            result = [self._append_bid(bucket) for bucket in result]
            result = self.map_bucket_owners(result, daemon_name)

        return result

    def get(self, bucket, daemon_name=None):
        # type: (str, Optional[str]) -> dict
        result = self.proxy(daemon_name, 'GET', 'bucket', {'bucket': bucket})
        bucket_name = RgwBucket.get_s3_bucket_name(result['bucket'],
                                                   result['tenant'])

        owner = _get_owner(result['owner'], daemon_name)
        # Append the versioning configuration.
        versioning = self._get_versioning(owner, daemon_name, bucket_name)
        encryption = self._get_encryption(bucket_name, daemon_name, owner)
        result['encryption'] = encryption['Status']
        result['versioning'] = versioning['Status']
        result['mfa_delete'] = versioning['MfaDelete']
        result['bucket_policy'] = self._get_policy(bucket_name, daemon_name, owner)
        result['acl'] = self._get_acl(bucket_name, daemon_name, owner)
        result['replication'] = self._get_replication(bucket_name, owner, daemon_name)
        result['lifecycle'] = self._get_lifecycle(bucket_name, daemon_name, owner)
        result['lifecycle_progress'] = self._get_lifecycle_progress(daemon_name)
        # Append the locking configuration.
        locking = self._get_locking(owner, daemon_name, bucket_name)
        result.update(locking)

        return self._append_bid(result)

    @allow_empty_body
    def create(self, bucket, uid, zonegroup=None, placement_target=None,
               lock_enabled='false', lock_mode=None,
               lock_retention_period_days=None,
               lock_retention_period_years=None, encryption_state='false',
               encryption_type=None, key_id=None, tags=None,
               bucket_policy=None, canned_acl=None, replication='false',
               daemon_name=None):
        lock_enabled = str_to_bool(lock_enabled)
        encryption_state = str_to_bool(encryption_state)
        replication = str_to_bool(replication)
        try:
            rgw_client = RgwClient.instance(uid, daemon_name)
            result = rgw_client.create_bucket(bucket, zonegroup,
                                              placement_target,
                                              lock_enabled)
            if lock_enabled:
                self._set_locking(uid, daemon_name, bucket, lock_mode,
                                  lock_retention_period_days,
                                  lock_retention_period_years)

            if encryption_state:
                self._set_encryption(bucket, encryption_type, key_id, daemon_name, uid)

            if tags:
                self._set_tags(bucket, tags, daemon_name, uid)

            if bucket_policy:
                self._set_policy(bucket, bucket_policy, daemon_name, uid)

            if canned_acl:
                self._set_acl(bucket, canned_acl, uid, daemon_name)

            if replication:
                self._set_replication(bucket, replication, uid, daemon_name)
            return result
        except RequestException as e:  # pragma: no cover - handling is too obvious
            raise DashboardException(e, http_status_code=500, component='rgw')

    @allow_empty_body
    def set(self, bucket, bucket_id, uid=None, versioning_state=None,
            encryption_state='false', encryption_type=None, key_id=None,
            mfa_delete=None, mfa_token_serial=None, mfa_token_pin=None,
            lock_mode=None, lock_retention_period_days=None,
            lock_retention_period_years=None, tags=None, bucket_policy=None,
            canned_acl=None, replication=None, lifecycle=None, daemon_name=None):
        # pylint: disable=R0912
        encryption_state = str_to_bool(encryption_state)
        if replication is not None:
            replication = str_to_bool(replication)

        result = None
        if uid:
            # When linking a non-tenant-user owned bucket to a tenanted user, we
            # need to prefix bucket name with '/'. e.g. photos -> /photos
            if '$' in uid and '/' not in bucket:
                bucket = '/{}'.format(bucket)

            # Link bucket to new user:
            params = {
                'bucket': bucket,
                'bucket-id': bucket_id,
            }

            accounts = RgwAccounts().get_accounts(daemon_name)
            if uid in accounts:
                # If the bucket is owned by an account, we need to use the account-id
                # instead of uid.
                params['account-id'] = uid
            else:
                params['uid'] = uid
            result = self.proxy(daemon_name,
                                'PUT',
                                'bucket', params,
                                json_response=False)

        if uid:
            uid_tenant = uid[:uid.find('$')] if '$' in uid else None
            owner = uid
        else:
            # The owner is not being changed, so take the tenant and the
            # owner from the bucket itself (same approach as get()).
            bucket_info = self.proxy(daemon_name, 'GET', 'bucket', {'bucket': bucket})
            uid_tenant = bucket_info['tenant'] or None
            owner = bucket_info['owner']
        bucket_name = RgwBucket.get_s3_bucket_name(bucket, uid_tenant)
        uid = _get_owner(owner, daemon_name)

        locking = self._get_locking(uid, daemon_name, bucket_name)
        if versioning_state:
            if versioning_state == 'Suspended' and locking['lock_enabled']:
                raise DashboardException(msg='Bucket versioning cannot be disabled/suspended '
                                             'on buckets with object lock enabled ',
                                             http_status_code=409, component='rgw')
            self._set_versioning(uid, daemon_name, bucket_name, versioning_state,
                                 mfa_delete, mfa_token_serial, mfa_token_pin)

        # Update locking if it is enabled.
        if locking['lock_enabled']:
            self._set_locking(uid, daemon_name, bucket_name, lock_mode,
                              lock_retention_period_days,
                              lock_retention_period_years)

        encryption_status = self._get_encryption(bucket_name, daemon_name, uid)
        if encryption_state and encryption_status['Status'] != 'Enabled':
            self._set_encryption(bucket_name, encryption_type, key_id, daemon_name, uid)
        if encryption_status['Status'] == 'Enabled' and (not encryption_state):
            self._delete_encryption(bucket_name, daemon_name, uid)
        if tags:
            self._set_tags(bucket_name, tags, daemon_name, uid)
        if bucket_policy:
            self._set_policy(bucket_name, bucket_policy, daemon_name, uid)
        if canned_acl:
            self._set_acl(bucket_name, canned_acl, uid, daemon_name)
        if replication is not None:
            self._set_replication(bucket_name, replication, uid, daemon_name)
        if lifecycle and not lifecycle == '{}':
            self._set_lifecycle(bucket_name, lifecycle, daemon_name, uid)
        else:
            self._delete_lifecycle(bucket_name, daemon_name, uid)
        return self._append_bid(result) if result else None

    def delete(self, bucket, daemon_name=None):
        try:
            bucket_info = self.proxy(daemon_name, 'GET', 'bucket', {'bucket': bucket})
            num_objects = bucket_info.get('usage', {}).get('rgw.main', {}).get('num_objects', 0)
            if num_objects > 0:
                raise DashboardException(msg='Unable to delete bucket"{}" - Bucket is not empty. '
                                         'Remove all objects before deletion.'.format(bucket))
            return self.proxy(daemon_name, 'DELETE', 'bucket', {
                'bucket': bucket
            }, json_response=False)
        except (DashboardException, RequestException) as e:  # pragma: no cover
            raise DashboardException(e, component='rgw')

    @RESTController.Collection(method='PUT', path='/setEncryptionConfig')
    def set_encryption_config(self, encryption_type: Optional[str] = None,
                              kms_provider: Optional[str] = None,
                              config: Optional[Union[VaultConfig, KmipConfig]] = None,
                              daemon_name: Optional[str] = None):
        if encryption_type is None or daemon_name is None:
            raise ValueError("Both 'encryption_type' and 'daemon_name' must be provided.")

        if kms_provider == KmsProviders.VAULT.value:
            config = config if config else VaultConfig(
                addr="", auth="", prefix="", secret_engine=""
            )
        elif kms_provider == KmsProviders.KMIP.value:
            config = config if config else KmipConfig(
                addr=""
            )
        else:
            raise ValueError("Invalid KMS provider specified.")

        return CephService.set_encryption_config(
            encryption_type, kms_provider, config, daemon_name
        )

    @RESTController.Collection(method='GET', path='/getEncryption')
    @allow_empty_body
    def get_encryption(self, bucket_name, daemon_name=None, owner=None):
        return self._get_encryption(bucket_name, daemon_name, owner)

    @RESTController.Collection(method='DELETE', path='/deleteEncryption')
    @allow_empty_body
    def delete_encryption(self, bucket_name, daemon_name=None, owner=None):
        return self._delete_encryption(bucket_name, daemon_name, owner)

    @RESTController.Collection(method='GET', path='/getEncryptionConfig')
    @allow_empty_body
    # pylint: disable=W0613
    def get_encryption_config(self, daemon_name=None, owner=None):
        return CephService.get_encryption_config(daemon_name)

    @RESTController.Collection(method='PUT', path='/lifecycle')
    @allow_empty_body
    def set_lifecycle_policy(self, bucket_name: str = '', lifecycle: str = '', daemon_name=None,
                             owner=None, tenant=None):
        owner = _get_owner(owner)
        bucket_name = RgwBucket.get_s3_bucket_name(bucket_name, tenant)
        if lifecycle == '{}':
            return self._delete_lifecycle(bucket_name, daemon_name, owner)
        return self._set_lifecycle(bucket_name, lifecycle, daemon_name, owner)

    @RESTController.Collection(method='GET', path='/lifecycle')
    def get_lifecycle_policy(self, bucket_name: str = '', daemon_name=None, owner=None,
                             tenant=None):
        owner = _get_owner(owner)
        bucket_name = RgwBucket.get_s3_bucket_name(bucket_name, tenant)
        return self._get_lifecycle(bucket_name, daemon_name, owner)

    @RESTController.Collection(method='GET', path='/notification')
    @EndpointDoc("Get the bucket notification")
    def get_notification(self, bucket_name: str,
                         daemon_name=None, owner=None):
        owner = _get_owner(owner)
        bucket_name = RgwBucket.get_s3_bucket_name(bucket_name)
        return self._get_notification(bucket_name, daemon_name, owner)

    @RESTController.Collection(method='PUT', path='/notification')
    @allow_empty_body
    @EndpointDoc("Create or update the bucket notification")
    def set_notification(self, bucket_name: str, notification: str = '', daemon_name=None,
                         owner=None):
        owner = _get_owner(owner)
        bucket_name = RgwBucket.get_s3_bucket_name(bucket_name)
        if notification == '{}':
            return self._delete_notification(bucket_name, daemon_name, owner)
        return self._set_notification(bucket_name, notification, daemon_name, owner)

    @RESTController.Collection(method='DELETE', path='/notification')
    @EndpointDoc("Delete the bucket notification")
    def delete_notification(self, bucket_name: str, notification_id: str,
                            daemon_name=None, owner=None):
        owner = _get_owner(owner)
        s3_bucket_name = RgwBucket.get_s3_bucket_name(bucket_name)
        return self._delete_notification(s3_bucket_name, notification_id, daemon_name, owner)

    @Endpoint(method='GET', path='/ratelimit')
    @EndpointDoc("Get the bucket global rate limit")
    @ReadPermission
    def get_global_rate_limit(self, daemon_name: Optional[str] = None):
        rgwBucketRateLimit_instance = RgwRateLimit()
        return rgwBucketRateLimit_instance.get_global_rateLimit(daemon_name=daemon_name)

    @Endpoint(method='GET', path='{uid}/ratelimit')
    @EndpointDoc("Get the bucket rate limit")
    @ReadPermission
    def get_rate_limit(self, uid: str, daemon_name: Optional[str] = None):
        rgwBucketRateLimit_instance = RgwRateLimit()
        return rgwBucketRateLimit_instance.get_rateLimit('bucket', uid, daemon_name=daemon_name)

    @Endpoint(method='PUT', path='{uid}/ratelimit')
    @UpdatePermission
    @allow_empty_body
    @EndpointDoc("Update the bucket rate limit",
                 parameters={'uid': (str, 'Bucket name'), **RATE_LIMIT_SET_PARAMS})
    def set_rate_limit(self, uid: str, enabled: Optional[bool] = None,
                       max_read_ops: Optional[int] = None,
                       max_write_ops: Optional[int] = None,
                       max_read_bytes: Optional[int] = None,
                       max_write_bytes: Optional[int] = None,
                       max_list_ops: Optional[int] = None,
                       max_delete_ops: Optional[int] = None,
                       daemon_name: Optional[str] = None):
        rgwBucketRateLimit_instance = RgwRateLimit()
        return rgwBucketRateLimit_instance.set_rateLimit('bucket', enabled, uid,
                                                         max_read_ops, max_write_ops,
                                                         max_read_bytes, max_write_bytes,
                                                         max_list_ops, max_delete_ops,
                                                         daemon_name=daemon_name)


@UIRouter('/rgw/bucket', Scope.RGW)
class RgwBucketUi(RgwBucket):
    _MAX_PAGE_SIZE = 50

    def _bucket_page(self, daemon_name, marker, limit):
        params = {'stats': 'true', 'max-entries': limit}
        if marker:
            params['marker'] = marker
        page = self.proxy(daemon_name, 'GET', 'bucket', params)
        if isinstance(page, list) and not marker:
            # Older RGWs either ignore max-entries or stop at the limit
            # without a marker. Never present a capped list as a full one.
            if len(page) == limit:
                page = self.proxy(daemon_name, 'GET', 'bucket?stats=true')
            return page, None

        if isinstance(page, dict) and isinstance(page.get('buckets'), list):
            buckets = page['buckets']
            if page.get('count') == len(buckets) <= limit:
                if page.get('truncated') is False:
                    return buckets, None
                following = page.get('marker')
                if (page.get('truncated') is True and isinstance(following, str)
                        and following and following != marker):
                    return buckets, following
        raise DashboardException(msg='Invalid RGW bucket page', component='rgw',
                                 http_status_code=502)

    @Endpoint('GET')
    @ReadPermission
    def stats_page(self, daemon_name=None, marker=None, limit: int = 20):
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            limit = 0
        if not 1 <= limit <= self._MAX_PAGE_SIZE:
            raise DashboardException(
                msg=f'Bucket page size must be between 1 and {self._MAX_PAGE_SIZE}',
                component='rgw', http_status_code=400)
        buckets, following = self._bucket_page(daemon_name, marker, limit)
        rows = [self._append_bid(bucket) for bucket in buckets]
        return {'buckets': self.map_bucket_owners(rows, daemon_name), 'marker': following}

    @Endpoint('GET')
    @ReadPermission
    # pylint: disable=W0613
    def buckets_and_users_count(self, daemon_name=None):
        # Daemons without a realm share the same single-site metadata.
        realms = {}
        for daemon in json.loads(RgwDaemon().list()):
            realms.setdefault(daemon.get('realm_name') or '', daemon['id'])
        try:
            _, totals = self._bucket_totals(tuple(realms.values()))
        except ViewCacheNoDataException:
            raise DashboardException(msg='RGW bucket statistics are still being collected',
                                     component='rgw', http_status_code=503)
        return totals

    # Share the scan between refreshes and only publish complete totals.
    @ViewCache()
    def _bucket_totals(self, daemon_ids):
        buckets_count = users_count = objects_count = objects_size = 0
        for daemon_id in daemon_ids:
            marker = None
            seen = set()
            while True:
                buckets, marker = self._bucket_page(daemon_id, marker, self._MAX_PAGE_SIZE)
                buckets_count += len(buckets)
                for bucket in buckets:
                    usage = bucket.get('usage', {}).get('rgw.main', {})
                    objects_count += usage.get('num_objects', 0) or 0
                    objects_size += usage.get('size_actual', 0) or 0
                if not marker:
                    break
                if marker in seen:
                    raise DashboardException(msg='Repeated RGW bucket marker',
                                             component='rgw', http_status_code=502)
                seen.add(marker)
            users_count += len(RgwUser().list_users(daemon_id))

        return {
            'buckets_count': buckets_count,
            'users_count': users_count,
            'objects_count': objects_count,
            'objects_size': objects_size,
        }


@APIRouter('/rgw/user', Scope.RGW)
@APIDoc("RGW User Management API", "RgwUser")
class RgwUser(RgwRESTController):
    @staticmethod
    def _keys_allowed():
        permissions = AuthManager.get_user(JwtManager.get_username()).permissions_dict()
        edit_permissions = [Permission.CREATE, Permission.UPDATE, Permission.DELETE]
        return Scope.RGW in permissions and Permission.READ in permissions[Scope.RGW] \
            and len(set(edit_permissions).intersection(set(permissions[Scope.RGW]))) > 0

    @EndpointDoc("Display RGW Users",
                 parameters={
                     'detailed': (bool, "If true, returns complete user details for each user. "
                                  "If false, returns only the list of usernames.")
                 },
                 responses={200: RGW_USER_SCHEMA})
    def list(self, daemon_name=None, detailed: bool = False):
        return self.list_users(daemon_name, str_to_bool(detailed))

    def list_users(self, daemon_name, detailed=False):
        users = []  # type: List[Union[str, Dict[str, Any]]]
        marker = None
        while True:
            params = {}  # type: dict
            if marker:
                params['marker'] = marker
            result = self.proxy(daemon_name, 'GET', 'user?list', params)
            if detailed:
                for user in result['keys']:
                    users.append(self._get(user, daemon_name=daemon_name, stats=False))
                return users
            users.extend(result['keys'])
            if not result['truncated']:
                break
            # Make sure there is a marker.
            assert result['marker']
            # Make sure the marker has changed.
            assert marker != result['marker']
            marker = result['marker']
        return users

    def get(self, uid, daemon_name=None, stats=True) -> dict:
        return self._get(uid, daemon_name=daemon_name, stats=stats)

    def _get(self, uid, daemon_name=None, stats=True) -> dict:
        query_params = '?stats' if stats else ''
        result = self.proxy(daemon_name, 'GET', 'user{}'.format(query_params),
                            {'uid': uid, 'stats': stats})
        if not self._keys_allowed():
            del result['keys']
            del result['swift_keys']
        if result.get('account_id') not in (None, '') and result.get('type') != 'root':
            rgwAccounts = RgwAccounts()
            result['managed_user_policies'] = rgwAccounts.list_managed_policy(uid)
        result['uid'] = result['full_user_id']
        return result

    @Endpoint()
    @ReadPermission
    def get_emails(self, daemon_name=None):
        # type: (Optional[str]) -> List[str]
        emails = []
        for uid in json.loads(self.list(daemon_name)):  # type: ignore
            user = self._get(uid, daemon_name)  # type: ignore
            if user["email"]:
                emails.append(user["email"])
        return emails

    @allow_empty_body
    def create(self, uid, display_name, email=None, max_buckets=None,
               system=None, suspended=None, generate_key=None, access_key=None,
               secret_key=None, daemon_name=None, account_id: Optional[str] = None,
               account_root_user: Optional[bool] = False,
               account_policies: Optional[str] = None):
        """Create a new RGW user."""

        account_root_user_bool = str_to_bool(account_root_user) \
            if account_root_user is not None else False

        # Enforce account-level user limit before creating
        if account_id and not account_root_user_bool:
            self._check_account_user_limit(daemon_name, account_id)

        params = {'uid': uid, 'display-name': display_name}

        # Add optional parameters
        optional_params = {
            'email': email,
            'max-buckets': max_buckets,
            'system': system,
            'suspended': suspended,
            'generate-key': generate_key,
            'access-key': access_key,
            'secret-key': secret_key,
            'account-id': account_id
        }

        # Add only non-None parameters
        for key, value in optional_params.items():
            if value is not None:
                params[key] = value

        # Handle boolean parameter separately
        if account_root_user:
            params['account-root'] = account_root_user

        # Make the API request
        result = self.proxy(daemon_name, 'PUT', 'user', params)
        result['uid'] = result['full_user_id']

        # Process account policies
        if account_policies is not None:
            self._process_account_policies(uid, account_policies)

        return result

    def _check_account_user_limit(self, daemon_name, account_id: str) -> None:
        account = self.proxy(daemon_name, 'GET', 'account', {'id': account_id})
        max_users = account.get('max_users', -1)

        if max_users < 0:
            # Negative values mean unlimited — no restriction.
            return

        current_count = RgwAccounts.get_account_user_count(account_id)

        if current_count >= max_users:
            raise DashboardException(
                msg=f'User limit for this account has been reached '
                    f'(max_users={max_users}, current={current_count})',
                http_status_code=400,
                component='rgw'
            )

    def _process_account_policies(self, uid, account_policies):
        """Process account policies for a user."""
        rgw_accounts = RgwAccounts()
        # Parse the policies JSON if it's a string
        if isinstance(account_policies, str):
            account_policies = json.loads(account_policies)

        # Attach policies
        for policy_arn in account_policies.get('attach', []):
            rgw_accounts.attach_managed_policy(uid, policy_arn)

        # Detach policies
        for policy_arn in account_policies.get('detach', []):
            rgw_accounts.detach_managed_policy(uid, policy_arn)

    @allow_empty_body
    def set(self, uid, display_name=None, email=None, max_buckets=None,
            system=None, suspended=None, daemon_name=None, account_id: Optional[str] = None,
            account_root_user: Optional[bool] = False,
            account_policies: Optional[str] = None):
        """Update an existing RGW user."""

        params = {'uid': uid}

        # Add optional parameters
        optional_params = {
            'display-name': display_name,
            'email': email,
            'max-buckets': max_buckets,
            'system': system,
            'suspended': suspended,
            'account-id': account_id
        }

        # Add only non-None parameters
        for key, value in optional_params.items():
            if value is not None:
                params[key] = value

        # Handle boolean parameter separately
        if account_root_user:
            params['account-root'] = account_root_user

        # Make the API request
        result = self.proxy(daemon_name, 'POST', 'user', params)
        result['uid'] = result['full_user_id']

        # Process account policies
        if account_policies is not None:
            self._process_account_policies(uid, account_policies)

        return result

    def delete(self, uid, daemon_name=None):
        try:
            instance = RgwClient.admin_instance(daemon_name=daemon_name)
            # Ensure the user is not configured to access the RGW Object Gateway.
            if instance.userid == uid:
                raise DashboardException(msg='Unable to delete "{}" - this user '
                                             'account is required for managing the '
                                             'Object Gateway'.format(uid))
            daemon_name_to_use = daemon_name if daemon_name else instance.daemon.name
            user_instance = RgwClient.get_cached_user_instance(daemon_name_to_use, uid)
            result = self.proxy(daemon_name, 'DELETE', 'user', {'uid': uid}, json_response=False)
            # Only invalidate cache after successful deletion to prevent negative cache hits
            # when the user is recreated with the same UID. This fixes the issue where
            # Dashboard fails to authenticate after deleting and recreating a user.
            if user_instance:
                RgwClient.drop_instance(user_instance)
            return result
        except (DashboardException, RequestException) as e:  # pragma: no cover
            raise DashboardException(e, component='rgw')

    # pylint: disable=redefined-builtin
    @RESTController.Resource(method='POST', path='/capability', status=201)
    @allow_empty_body
    def create_cap(self, uid, type, perm, daemon_name=None):
        return self.proxy(daemon_name, 'PUT', 'user?caps', {
            'uid': uid,
            'user-caps': '{}={}'.format(type, perm)
        })

    # pylint: disable=redefined-builtin
    @RESTController.Resource(method='DELETE', path='/capability', status=204)
    def delete_cap(self, uid, type, perm, daemon_name=None):
        return self.proxy(daemon_name, 'DELETE', 'user?caps', {
            'uid': uid,
            'user-caps': '{}={}'.format(type, perm)
        })

    @RESTController.Resource(method='POST', path='/key', status=201)
    @allow_empty_body
    def create_key(self, uid, key_type='s3', subuser=None, generate_key='true',
                   access_key=None, secret_key=None, daemon_name=None):
        params = {'uid': uid, 'key-type': key_type, 'generate-key': generate_key}
        if subuser is not None:
            params['subuser'] = subuser
        if access_key is not None:
            params['access-key'] = access_key
        if secret_key is not None:
            params['secret-key'] = secret_key
        return self.proxy(daemon_name, 'PUT', 'user?key', params)

    @RESTController.Resource(method='DELETE', path='/key', status=204)
    def delete_key(self, uid, key_type='s3', subuser=None, access_key=None, daemon_name=None):
        params = {'uid': uid, 'key-type': key_type}
        if subuser is not None:
            params['subuser'] = subuser
        if access_key is not None:
            params['access-key'] = access_key
        return self.proxy(daemon_name, 'DELETE', 'user?key', params, json_response=False)

    @RESTController.Resource(method='GET', path='/quota')
    def get_quota(self, uid, daemon_name=None):
        return self.proxy(daemon_name, 'GET', 'user?quota', {'uid': uid})

    @RESTController.Resource(method='PUT', path='/quota')
    @allow_empty_body
    def set_quota(self, uid, quota_type, enabled, max_size_kb, max_objects, daemon_name=None):
        return self.proxy(daemon_name, 'PUT', 'user?quota', {
            'uid': uid,
            'quota-type': quota_type,
            'enabled': enabled,
            'max-size-kb': max_size_kb,
            'max-objects': max_objects
        }, json_response=False)

    @RESTController.Resource(method='POST', path='/subuser', status=201)
    @allow_empty_body
    def create_subuser(self, uid, subuser, access, key_type='s3',
                       generate_secret='true', access_key=None,
                       secret_key=None, daemon_name=None):
        # pylint: disable=R1705
        subusr_array = []
        user = self._get(uid, daemon_name)  # type: ignore
        subusers = user["subusers"]
        for sub_usr in subusers:
            subusr_array.append(sub_usr["id"])
        if subuser in subusr_array:
            return self.proxy(daemon_name, 'POST', 'user', {
                'uid': uid,
                'subuser': subuser,
                'key-type': key_type,
                'access': access,
                'generate-secret': generate_secret,
                'access-key': access_key,
                'secret-key': secret_key
            })
        else:
            return self.proxy(daemon_name, 'PUT', 'user', {
                'uid': uid,
                'subuser': subuser,
                'key-type': key_type,
                'access': access,
                'generate-secret': generate_secret,
                'access-key': access_key,
                'secret-key': secret_key
            })

    @RESTController.Resource(method='DELETE', path='/subuser/{subuser}', status=204)
    def delete_subuser(self, uid, subuser, purge_keys='true', daemon_name=None):
        """
        :param purge_keys: Set to False to do not purge the keys.
                           Note, this only works for s3 subusers.
        """
        return self.proxy(daemon_name, 'DELETE', 'user', {
            'uid': uid,
            'subuser': subuser,
            'purge-keys': purge_keys
        }, json_response=False)

    @Endpoint(method='GET', path='/ratelimit')
    @EndpointDoc("Get the user global rate limit")
    @ReadPermission
    def get_global_rate_limit(self, daemon_name: Optional[str] = None):
        rgwUserRateLimit_instance = RgwRateLimit()
        return rgwUserRateLimit_instance.get_global_rateLimit(daemon_name=daemon_name)

    @Endpoint(method='GET', path='{uid}/ratelimit')
    @EndpointDoc("Get the user rate limit")
    @ReadPermission
    def get_rate_limit(self, uid: str, daemon_name: Optional[str] = None):
        rgwUserRateLimit_instance = RgwRateLimit()
        return rgwUserRateLimit_instance.get_rateLimit('user', uid, daemon_name=daemon_name)

    @Endpoint(method='PUT', path='{uid}/ratelimit')
    @UpdatePermission
    @allow_empty_body
    @EndpointDoc("Update the user rate limit",
                 parameters={'uid': (str, 'User ID'), **RATE_LIMIT_SET_PARAMS})
    def set_rate_limit(self, uid: str, enabled: Optional[bool] = None,
                       max_read_ops: Optional[int] = None,
                       max_write_ops: Optional[int] = None,
                       max_read_bytes: Optional[int] = None,
                       max_write_bytes: Optional[int] = None,
                       max_list_ops: Optional[int] = None,
                       max_delete_ops: Optional[int] = None,
                       daemon_name: Optional[str] = None):
        rgwUserRateLimit_instance = RgwRateLimit()
        return rgwUserRateLimit_instance.set_rateLimit('user', enabled,
                                                       uid, max_read_ops, max_write_ops,
                                                       max_read_bytes, max_write_bytes,
                                                       max_list_ops, max_delete_ops,
                                                       daemon_name=daemon_name)


class RGWRoleEndpoints:
    @staticmethod
    def role_list(_, account_id: Optional[str] = None):
        rgw_client = RgwClient.admin_instance()
        roles = rgw_client.list_roles(account_id)
        return roles

    @staticmethod
    def role_create(_, role_name: str = '', role_path: str = '', role_assume_policy_doc: str = '',
                    account_id: Optional[str] = None):
        assert role_name
        assert role_path
        rgw_client = RgwClient.admin_instance()
        rgw_client.create_role(role_name, role_path, role_assume_policy_doc, account_id)
        return f'Role {role_name} created successfully'

    @staticmethod
    def role_update(_, role_name: str, max_session_duration: str, account_id: Optional[str] = None):
        assert role_name
        assert max_session_duration
        # convert max_session_duration which is in hours to seconds
        max_session_duration = int(float(max_session_duration) * 3600)
        rgw_client = RgwClient.admin_instance()
        rgw_client.update_role(role_name, str(max_session_duration), account_id)
        return f'Role {role_name} updated successfully'

    @staticmethod
    def role_delete(_, role_name: str, account_id: Optional[str] = None):
        assert role_name
        rgw_client = RgwClient.admin_instance()
        rgw_client.delete_role(role_name, account_id)
        return f'Role {role_name} deleted successfully'

    @staticmethod
    def get(_, role_name: str, account_id: Optional[str] = None):
        assert role_name
        rgw_client = RgwClient.admin_instance()
        role = rgw_client.get_role(role_name, account_id)
        model = {'role_name': role['RoleName'], 'max_session_duration': ''}
        # convert maxsessionduration which is in seconds to hours
        if role['MaxSessionDuration']:
            model['max_session_duration'] = role['MaxSessionDuration'] / 3600
        return model

    @staticmethod
    def model(role_name: str, account_id: Optional[str] = None):
        return RGWRoleEndpoints.get(None, role_name, account_id)


# pylint: disable=C0301
assume_role_policy_help = (
    'Paste a json assume role policy document, to find more information on how to get this document, <a '  # noqa: E501
    'href="https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-iam-role.html#cfn-iam-role-assumerolepolicydocument"'  # noqa: E501
    'target="_blank">click here.</a>'
)

max_session_duration_help = (
    'The maximum session duration (in hours) that you want to set for the specified role.This setting can have a value from 1 hour to 12 hours.'  # noqa: E501
)

create_container = VerticalContainer('Create Role', 'create_role', fields=[
    FormField('Role name', 'role_name', validators=[Validator.RGW_ROLE_NAME]),
    FormField('Path', 'role_path', validators=[Validator.RGW_ROLE_PATH]),
    FormField('Assume Role Policy Document',
              'role_assume_policy_doc',
              help=assume_role_policy_help,
              field_type='textarea',
              validators=[Validator.JSON]),
])

edit_container = VerticalContainer('Edit Role', 'edit_role', fields=[
    FormField('Role name', 'role_name', readonly=True),
    FormField('Max Session Duration', 'max_session_duration',
              help=max_session_duration_help,
              validators=[Validator.RGW_ROLE_SESSION_DURATION])
])

create_role_form = Form(path='/create',
                        root_container=create_container,
                        task_info=FormTaskInfo("IAM RGW Role '{role_name}' created successfully",
                                               ['role_name']),
                        method_type=MethodType.POST.value)

edit_role_form = Form(path='/edit',
                      root_container=edit_container,
                      task_info=FormTaskInfo("IAM RGW Role '{role_name}' edited successfully",
                                             ['role_name']),
                      method_type=MethodType.PUT.value,
                      model_callback=RGWRoleEndpoints.model)


@CRUDEndpoint(
    router=APIRouter('/rgw/accounts/{account_id}/roles', Scope.RGW),
    doc=APIDoc("List of RGW roles", "RGW"),
    actions=[
        TableAction(name='Create', permission='create', icon=Icon.ADD.value,
                    routerLink='/rgw/roles/create'),
        TableAction(name='Edit', permission='update', icon=Icon.EDIT.value,
                    click='edit', routerLink='/rgw/roles/edit'),
        TableAction(name='Delete', permission='delete', icon=Icon.DESTROY.value,
                    click='delete', disable=True),
    ],
    forms=[create_role_form, edit_role_form],
    column_key='RoleName',
    resource='Role',
    permissions=[Scope.RGW],
    get_all=CRUDCollectionMethod(
        func=RGWRoleEndpoints.role_list,
        doc=EndpointDoc("List RGW roles")
    ),
    extra_endpoints=[
        ('get', CRUDCollectionMethod(
            func=RGWRoleEndpoints.get,
            doc=EndpointDoc("Get RGW role")
        ))
    ],
    create=CRUDCollectionMethod(
        func=RGWRoleEndpoints.role_create,
        doc=EndpointDoc("Create RGW role")
    ),
    edit=CRUDCollectionMethod(
        func=RGWRoleEndpoints.role_update,
        doc=EndpointDoc("Edit RGW role")
    ),
    delete=CRUDCollectionMethod(
        func=RGWRoleEndpoints.role_delete,
        doc=EndpointDoc("Delete RGW role")
    ),
    set_column={
        "CreateDate": {'cellTemplate': 'date'},
        "MaxSessionDuration": {'cellTemplate': 'duration'},
        "RoleId": {'isHidden': True},
        "AssumeRolePolicyDocument": {'isHidden': True},
        "PermissionPolicies": {'isHidden': True},
        "Description": {'isHidden': True},
        "AccountId": {'isHidden': True}
    },
    detail_columns=['RoleId', 'Description',
                    'AssumeRolePolicyDocument', 'PermissionPolicies', 'AccountId'],
    meta=CRUDMeta()
)
class RgwUserRole(NamedTuple):
    RoleId: int
    RoleName: str
    Path: str
    Arn: str
    CreateDate: str
    MaxSessionDuration: int
    AssumeRolePolicyDocument: str
    PermissionPolicies: List
    Description: str
    AccountId: str


@APIRouter('/rgw/realm', Scope.RGW)
class RgwRealm(RESTController):
    @allow_empty_body
    # pylint: disable=W0613
    def create(self, realm_name, default):
        multisite_instance = RgwMultisite()
        result = multisite_instance.create_realm(realm_name, default)
        return result

    @allow_empty_body
    # pylint: disable=W0613
    def list(self, replicable: Optional[bool] = None):
        if replicable:
            try:
                multisite_automation_instance = RgwMultisiteAutomation()
                return multisite_automation_instance.get_replicable_realms_list()
            except NoRgwDaemonsException as e:
                raise DashboardException(e, http_status_code=404, component='rgw')
        else:
            multisite_instance = RgwMultisite()
            return multisite_instance.list_realms()

    @allow_empty_body
    # pylint: disable=W0613
    def get(self, realm_name):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_realm(realm_name)
        return result

    @Endpoint()
    @ReadPermission
    def get_all_realms_info(self):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_all_realms_info()
        return result

    @allow_empty_body
    # pylint: disable=W0613
    def set(self, realm_name: str, new_realm_name: str, default: str = ''):
        multisite_instance = RgwMultisite()
        result = multisite_instance.edit_realm(realm_name, new_realm_name, default)
        return result

    @Endpoint()
    @ReadPermission
    def get_realm_tokens(self):
        try:
            result = CephService.get_realm_tokens()
            return result
        except NoRgwDaemonsException as e:
            raise DashboardException(e, http_status_code=404, component='rgw')

    @Endpoint(method='POST')
    @UpdatePermission
    @allow_empty_body
    # pylint: disable=W0613
    def import_realm_token(self, realm_token, zone_name, port, placement_spec=None, tier_type=None):
        try:
            result = CephService.import_realm_token(realm_token, zone_name, port, placement_spec,
                                                    tier_type)
            return result
        except NoRgwDaemonsException as e:
            raise DashboardException(e, http_status_code=404, component='rgw')

    def delete(self, realm_name):
        multisite_instance = RgwMultisite()
        result = multisite_instance.delete_realm(realm_name)
        return result


@APIRouter('/rgw/zonegroup', Scope.RGW)
class RgwZonegroup(RESTController):
    @allow_empty_body
    # pylint: disable=W0613
    def create(self, realm_name, zonegroup_name, default=None, master=None,
               zonegroup_endpoints=None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.create_zonegroup(realm_name, zonegroup_name, default,
                                                     master, zonegroup_endpoints)
        return result

    @allow_empty_body
    # pylint: disable=W0613
    def list(self):
        multisite_instance = RgwMultisite()
        result = multisite_instance.list_zonegroups()
        return result

    @allow_empty_body
    # pylint: disable=W0613
    def get(self, zonegroup_name, realm_name: Optional[str] = None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_zonegroup(zonegroup_name, realm_name)
        return result

    @Endpoint('GET')
    @ReadPermission
    def get_placement_target_by_placement_id(self, placement_id, zonegroup_name: str = ''):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_placement_by_placement_id(placement_id, zonegroup_name)
        return result

    @Endpoint('DELETE', path='storage-class')
    @DeletePermission
    def remove_storage_class(self, placement_id: str, storage_class: str, zone_name: str = '',
                             zonegroup_name: str = '', realm_name: str = ''):
        multisite_instance = RgwMultisite()
        result = multisite_instance.delete_placement_targets(placement_id, storage_class,
                                                             zone_name, realm_name,
                                                             zonegroup_name)
        return result

    @Endpoint('POST', path='storage-class')
    @CreatePermission
    # pylint: disable=W0102
    def storage_class(self, zone_group, placement_targets: List[Dict[str, str]] = [],
                      realm_name: Optional[str] = None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.add_placement_targets(zone_group, placement_targets,
                                                          realm_name)
        return result

    @Endpoint('PUT', path='storage-class')
    @CreatePermission
    # pylint: disable=W0102
    def editStorageClass(self, zone_group, placement_targets: List[Dict[str, str]] = [],
                         realm_name: Optional[str] = None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.modify_placement_targets(zone_group, placement_targets,
                                                             realm_name)
        return result

    @Endpoint()
    @ReadPermission
    def get_all_zonegroups_info(self):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_all_zonegroups_info()
        return result

    def delete(self, zonegroup_name, delete_pools, pools: Optional[List[str]] = None,
               realm_name: Optional[str] = None):
        if pools is None:
            pools = []
        try:
            multisite_instance = RgwMultisite()
            result = multisite_instance.delete_zonegroup(zonegroup_name, delete_pools,
                                                         pools, realm_name)
            return result
        except NoRgwDaemonsException as e:
            raise DashboardException(e, http_status_code=404, component='rgw')

    @allow_empty_body
    # pylint: disable=W0613,W0102
    def set(self, zonegroup_name: str, new_zonegroup_name: str,
            realm_name: Optional[str] = None, default: str = '', master: str = '',
            zonegroup_endpoints: str = '', add_zones: List[str] = [],
            remove_zones: List[str] = [], placement_targets: List[Dict[str, str]] = []):
        multisite_instance = RgwMultisite()
        result = multisite_instance.edit_zonegroup(realm_name, zonegroup_name, new_zonegroup_name,
                                                   default, master, zonegroup_endpoints, add_zones,
                                                   remove_zones, placement_targets)
        return result


@APIRouter('/rgw/zone', Scope.RGW)
class RgwZone(RESTController):
    @allow_empty_body
    # pylint: disable=W0613
    def create(self, zone_name, zonegroup_name=None, default=False, master=False,
               zone_endpoints=None, access_key=None, secret_key=None, tier_type='',
               sync_from: str = '', sync_from_all: str = '',
               realm_name: Optional[str] = None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.create_zone(zone_name, zonegroup_name, default,
                                                master, zone_endpoints, access_key,
                                                secret_key, tier_type, sync_from,
                                                sync_from_all, realm_name=realm_name)
        return result

    @allow_empty_body
    # pylint: disable=W0613
    def list(self):
        multisite_instance = RgwMultisite()
        result = multisite_instance.list_zones()
        return result

    @allow_empty_body
    # pylint: disable=W0613
    def get(self, zone_name):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_zone(zone_name)
        return result

    @Endpoint()
    @ReadPermission
    def get_all_zones_info(self):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_all_zones_info()
        return result

    def delete(self, zone_name, delete_pools, pools: Optional[List[str]] = None,
               zonegroup_name=None, realm_name: Optional[str] = None):
        if pools is None:
            pools = []
        if zonegroup_name is None:
            zonegroup_name = ''
        try:
            multisite_instance = RgwMultisite()
            result = multisite_instance.delete_zone(zone_name, delete_pools,
                                                    pools, zonegroup_name,
                                                    realm_name)
            return result
        except NoRgwDaemonsException as e:
            raise DashboardException(e, http_status_code=404, component='rgw')

    @allow_empty_body
    # pylint: disable=W0613,W0102
    def set(self, zone_name: str, new_zone_name: str, zonegroup_name: str, default: str = '',
            master: str = '', zone_endpoints: str = '', access_key: str = '', secret_key: str = '',
            placement_target: str = '', data_pool: str = '', index_pool: str = '',
            data_extra_pool: str = '', storage_class: str = '', data_pool_class: str = '',
            compression: str = '', tier_type: str = '', sync_from: str = '',
            sync_from_rm: str = '', sync_from_all: str = '', realm_name: Optional[str] = None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.edit_zone(zone_name, new_zone_name, zonegroup_name, default,
                                              master, zone_endpoints, access_key, secret_key,
                                              placement_target, data_pool, index_pool,
                                              data_extra_pool, storage_class, data_pool_class,
                                              compression, tier_type, sync_from, sync_from_rm,
                                              sync_from_all, realm_name)
        return result

    @Endpoint()
    @ReadPermission
    def get_pool_names(self):
        pool_names = []
        ret, out, _ = mgr.check_mon_command({
            'prefix': 'osd lspools',
            'format': 'json',
        })
        if ret == 0 and out is not None:
            pool_names = json.loads(out)
        return pool_names

    @Endpoint('PUT')
    @CreatePermission
    def create_system_user(self, userName: str, zoneName: str):
        multisite_instance = RgwMultisite()
        result = multisite_instance.create_system_user(userName, zoneName)
        return result

    @Endpoint()
    @ReadPermission
    def get_user_list(self, zoneName=None, realmName=None):
        multisite_instance = RgwMultisite()
        result = multisite_instance.get_user_list(zoneName, realmName)
        return result

    @Endpoint('POST', path='storage-class')
    @CreatePermission
    def create_storage_class(self, zone_name: str, placement_target: str, storage_class: str,
                             data_pool: str, compression='', zonegroup_name: str = ''):
        return self.handle_storage_class(zone_name, placement_target, storage_class, data_pool,
                                         operation='create', compression=compression,
                                         zonegroup_name=zonegroup_name)

    @Endpoint('PUT', path='storage-class')
    @CreatePermission
    def edit_storage_class(self, zone_name: str, placement_target: str, storage_class: str,
                           data_pool: str, compression='', zonegroup_name: str = ''):
        return self.handle_storage_class(zone_name, placement_target, storage_class, data_pool,
                                         operation='edit', compression=compression,
                                         zonegroup_name=zonegroup_name)

    def handle_storage_class(self, zone_name: str, placement_target: str, storage_class: str,
                             data_pool: str, operation: str, compression='',
                             zonegroup_name: str = ''):
        if not (placement_target and storage_class and data_pool):
            raise DashboardException(
                msg='Failed to get placement target',
                http_status_code=404,
                component='rgw'
            )
        multisite_instance = RgwMultisite()

        # Resolve the realm before mutating anything: a lookup failure must abort the
        # request instead of leaving the change uncommitted while reporting success.
        realm_name = None
        if zonegroup_name:
            realm_name = multisite_instance.get_realm_from_zonegroup(zonegroup_name)
        if not realm_name and zone_name:
            realm_name = multisite_instance.get_realm_from_zone(zone_name)

        try:
            if operation == 'create':
                multisite_instance.add_storage_class_zone(
                    zone_name=zone_name,
                    placement_target=placement_target,
                    storage_class=storage_class,
                    data_pool=data_pool,
                    compression=compression,
                    zonegroup_name=zonegroup_name
                )
            elif operation == 'edit':
                multisite_instance.edit_storage_class_zone(
                    zone_name=zone_name,
                    placement_target=placement_target,
                    storage_class=storage_class,
                    data_pool=data_pool,
                    compression=compression,
                    zonegroup_name=zonegroup_name
                )
        except DashboardException as e:
            raise DashboardException(e, http_status_code=404, component='rgw')

        if realm_name:
            multisite_instance.update_period(realm_name=realm_name)

        return {
            'placement_target': placement_target,
            'storage_class': storage_class,
            'data_pool': data_pool,
            'status': 'success'
        }


@APIRouter('/rgw/topic', Scope.RGW)
@APIDoc("RGW Topic Management API", "RGW Topic Management")
class RgwTopic(RESTController):

    @EndpointDoc(
        "Create a new RGW Topic",
        parameters={
            "name": (str, "Name of the topic"),
            "owner": (str, "Name of the owner"),
            "daemon_name": (str, "Name of the daemon"),
            "push_endpoint": (str, "Push Endpoint"),
            "opaque_data": (str, "OpaqueData"),
            "persistent": (bool, "Persistent"),
            "time_to_live": (str, "Time to live"),
            "max_retries": (str, "Max retries"),
            "retry_sleep_duration": (str, "Retry sleep duration"),
            "policy": (str, "Policy"),
            "verify_ssl": (bool, 'Verify ssl'),
            "cloud_events": (str, 'Cloud events'),
            "ca_location": (str, 'Ca location'),
            "amqp_exchange": (str, 'Amqp exchange'),
            "ack_level": (str, 'Amqp ack level'),
            "use_ssl": (bool, 'Use ssl'),
            "kafka_brokers": (str, 'Kafka brokers'),
            "mechanism": (str, 'Mechanism'),
        },
    )
    def create(
        self,
        name: str,
        daemon_name=None,
        owner=None,
        push_endpoint: Optional[str] = None,
        opaque_data: Optional[str] = None,
        persistent: Optional[bool] = False,
        time_to_live: Optional[str] = None,
        max_retries: Optional[str] = None,
        retry_sleep_duration: Optional[str] = None,
        policy: Optional[str] = None,
        verify_ssl: Optional[bool] = False,
        cloud_events: Optional[bool] = False,
        ca_location: Optional[str] = None,
        amqp_exchange: Optional[str] = None,
        ack_level: Optional[str] = None,
        use_ssl: Optional[bool] = False,
        kafka_brokers: Optional[str] = None,
        mechanism: Optional[str] = None
    ):
        owner = _get_owner(owner)
        rgw_topic_instance = RgwClient.instance(owner, daemon_name=daemon_name)
        return rgw_topic_instance.create_topic(
            name=name,
            daemon_name=daemon_name,
            push_endpoint=push_endpoint,
            opaque_data=opaque_data,
            persistent=persistent,
            time_to_live=time_to_live,
            max_retries=max_retries,
            retry_sleep_duration=retry_sleep_duration,
            policy=policy,
            verify_ssl=verify_ssl,
            cloud_events=cloud_events,
            ca_location=ca_location,
            amqp_exchange=amqp_exchange,
            ack_level=ack_level,
            use_ssl=use_ssl,
            kafka_brokers=kafka_brokers,
            mechanism=mechanism
        )

    @EndpointDoc(
        "Get RGW Topic List",
    )
    def list(self):
        rgw_topic_instance = RgwTopicmanagement()
        result = rgw_topic_instance.list_topics()
        return result

    @EndpointDoc(
        "Get RGW Topic",
        parameters={
            "key": (str, "The metadata object key to retrieve the topic e.g owner:topic_name"),
        },
    )
    def get(self, key: str):
        rgw_topic_instance = RgwTopicmanagement()
        result = rgw_topic_instance.get_topic(key)
        return result

    @EndpointDoc(
        "Delete RGW Topic",
        parameters={
            "key": (str, "The metadata object key to retrieve the topic e.g topic:topic_name"),
        },
    )
    def delete(self, key: str):
        rgw_topic_instance = RgwTopicmanagement()
        result = rgw_topic_instance.delete_topic(key=key)
        return result
