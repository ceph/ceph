# -*- coding: utf-8 -*-
# pylint: disable=C0302
# pylint: disable=too-many-branches
# pylint: disable=too-many-lines

import ipaddress
import json
import logging
import os
import re
import socket
import tempfile
import time
import uuid
import xml.etree.ElementTree as ET  # noqa: N814
from collections import defaultdict
from enum import Enum
from subprocess import SubprocessError
from urllib.parse import urlparse, urlunparse
from xml.sax.saxutils import escape

import requests

try:
    import xmltodict  # type: ignore
except ModuleNotFoundError:
    logging.error("Module 'xmltodict' is not installed.")

from mgr_util import build_url, name_to_config_section

from .. import mgr
from ..awsauth import S3Auth
from ..controllers.multi_cluster import MultiCluster
from ..exceptions import DashboardException
from ..model.certificate import CEPHADM_ROOT_CA_CERT
from ..rest_client import RequestException, RestClient
from ..settings import Settings
from ..tools import dict_contains_path, dict_get, json_str_to_object, str_to_bool
from .ceph_service import CephService
from .multicluster_config import ClusterConfig, MultiClusterConfig
from .orchestrator import OrchClient
from .service import RgwServiceManager, wait_for_daemon_to_start

try:
    from typing import Any, Dict, List, Optional, Tuple, Union
except ImportError:
    pass  # For typing only

logger = logging.getLogger(__name__)

_SYNC_GROUP_ID = 'dashboard_admin_group'
_SYNC_FLOW_ID = 'dashboard_admin_flow'
_SYNC_PIPE_ID = 'dashboard_admin_pipe'
DEFAULT_USER_RATELIMIT = {
    "user_ratelimit": {
        "max_read_ops": 0,
        "max_write_ops": 0,
        "max_read_bytes": 0,
        "max_write_bytes": 0,
        "enabled": False
    }
}


class NoRgwDaemonsException(Exception):
    def __init__(self):
        super().__init__('No RGW service is running.')


class RgwAdminException(Exception):
    pass


class RgwDaemon:
    """Simple representation of a daemon."""
    host: str
    name: str
    port: int
    ssl: bool
    realm_name: str
    zonegroup_name: str
    zonegroup_id: str
    zone_name: str


def append_rgw_realm_zone(command: List[str],
                          daemon: Optional[RgwDaemon] = None,
                          daemon_name: Optional[str] = None) -> List[str]:
    """
    Append --rgw-realm / --rgw-zone flags for the given daemon.

    Prefer passing an already-resolved ``daemon``. Callers that only have a
    daemon name can pass ``daemon_name``; the lookup stays inside this module
    so ``_get_daemons`` remains private.
    """
    if daemon is None and daemon_name:
        daemon = _get_daemons().get(daemon_name)
    if daemon:
        if daemon.realm_name:
            command.extend(['--rgw-realm', daemon.realm_name])
        if daemon.zone_name:
            command.extend(['--rgw-zone', daemon.zone_name])
    return command


_RGW_CEPHADM_CA_BUNDLE_DIR = os.path.join(tempfile.gettempdir(), 'ceph-dashboard-ca')
_RGW_CEPHADM_CA_BUNDLE_PATH = os.path.join(_RGW_CEPHADM_CA_BUNDLE_DIR, 'rgw-cephadm-root-ca.pem')


def _get_daemons() -> Dict[str, RgwDaemon]:
    """
    Retrieve RGW daemon info from MGR.
    """
    service_map = mgr.get('service_map')
    if not dict_contains_path(service_map, ['services', 'rgw', 'daemons']):
        raise NoRgwDaemonsException

    daemons = {}
    daemon_map = service_map['services']['rgw']['daemons']
    for key in daemon_map.keys():
        if dict_contains_path(daemon_map[key], ['metadata', 'frontend_config#0']):
            daemon = _determine_rgw_addr(daemon_map[key])
            daemon.name = daemon_map[key]['metadata']['id']
            daemon.realm_name = daemon_map[key]['metadata']['realm_name']
            daemon.zonegroup_name = daemon_map[key]['metadata']['zonegroup_name']
            daemon.zonegroup_id = daemon_map[key]['metadata']['zonegroup_id']
            daemon.zone_name = daemon_map[key]['metadata']['zone_name']
            daemons[daemon.name] = daemon
            logger.info('Found RGW daemon with configuration: host=%s, port=%d, ssl=%s',
                        daemon.host, daemon.port, str(daemon.ssl))
    if not daemons:
        raise NoRgwDaemonsException

    return daemons


def _determine_rgw_addr(daemon_info: Dict[str, Any]) -> RgwDaemon:
    """
    Parse RGW daemon info to determine the configured host (IP address) and port.
    """
    daemon = RgwDaemon()
    rgw_dns_name = ''
    if (
        Settings.RGW_HOSTNAME_PER_DAEMON
        and daemon_info['metadata']['id'] in Settings.RGW_HOSTNAME_PER_DAEMON
    ):
        rgw_dns_name = Settings.RGW_HOSTNAME_PER_DAEMON[daemon_info['metadata']['id']]

    daemon.port, daemon.ssl = _parse_frontend_config(daemon_info['metadata']['frontend_config#0'])

    if rgw_dns_name:
        daemon.host = rgw_dns_name
    elif daemon.ssl:
        daemon.host = daemon_info['metadata']['hostname']
    else:
        daemon.host = _parse_addr(daemon_info['addr'])

    return daemon


def _is_reachable(daemon: RgwDaemon) -> bool:
    try:
        with socket.create_connection((daemon.host, daemon.port), timeout=2):
            return True
    except OSError as e:
        logger.warning('RGW daemon %s at %s:%d is unreachable: %s',
                       daemon.name, daemon.host, daemon.port, e)
        return False


def _parse_addr(value) -> str:
    """
    Get the IP address the RGW is running on.

    >>> _parse_addr('192.168.178.3:49774/1534999298')
    '192.168.178.3'

    >>> _parse_addr('[2001:db8:85a3::8a2e:370:7334]:49774/1534999298')
    '2001:db8:85a3::8a2e:370:7334'

    >>> _parse_addr('xyz')
    Traceback (most recent call last):
    ...
    LookupError: Failed to determine RGW address

    >>> _parse_addr('192.168.178.a:8080/123456789')
    Traceback (most recent call last):
    ...
    LookupError: Invalid RGW address '192.168.178.a' found

    >>> _parse_addr('[2001:0db8:1234]:443/123456789')
    Traceback (most recent call last):
    ...
    LookupError: Invalid RGW address '2001:0db8:1234' found

    >>> _parse_addr('2001:0db8::1234:49774/1534999298')
    Traceback (most recent call last):
    ...
    LookupError: Failed to determine RGW address

    :param value: The string to process. The syntax is '<HOST>:<PORT>/<NONCE>'.
    :type: str
    :raises LookupError if parsing fails to determine the IP address.
    :return: The IP address.
    :rtype: str
    """
    match = re.search(r'^(\[)?(?(1)([^\]]+)\]|([^:]+)):\d+/\d+?', value)
    if match:
        # IPv4:
        #   Group 0: 192.168.178.3:49774/1534999298
        #   Group 3: 192.168.178.3
        # IPv6:
        #   Group 0: [2001:db8:85a3::8a2e:370:7334]:49774/1534999298
        #   Group 1: [
        #   Group 2: 2001:db8:85a3::8a2e:370:7334
        addr = match.group(3) if match.group(3) else match.group(2)
        try:
            ipaddress.ip_address(addr)
            return addr
        except ValueError:
            raise LookupError('Invalid RGW address \'{}\' found'.format(addr))
    raise LookupError('Failed to determine RGW address')


def _parse_frontend_config(config) -> Tuple[int, bool]:
    """
    Get the port the RGW is running on. Due the complexity of the
    syntax not all variations are supported.

    If there are multiple (ssl_)ports/(ssl_)endpoints options, then
    the first found option will be returned.

    Get more details about the configuration syntax here:
    http://docs.ceph.com/en/latest/radosgw/frontends/
    https://civetweb.github.io/civetweb/UserManual.html

    :param config: The configuration string to parse.
    :type config: str
    :raises LookupError if parsing fails to determine the port.
    :return: A tuple containing the port number and the information
             whether SSL is used.
    :rtype: (int, boolean)
    """
    match = re.search(r'^(beast|civetweb)\s+.+$', config)
    if match:
        if match.group(1) == 'beast':
            match = re.search(r'(port|ssl_port|endpoint|ssl_endpoint)=(.+)',
                              config)
            if match:
                option_name = match.group(1)
                if option_name in ['port', 'ssl_port']:
                    match = re.search(r'(\d+)', match.group(2))
                    if match:
                        port = int(match.group(1))
                        ssl = option_name == 'ssl_port'
                        return port, ssl
                if option_name in ['endpoint', 'ssl_endpoint']:
                    match = re.search(r'([\d.]+|\[.+\])(:(\d+))?',
                                      match.group(2))  # type: ignore
                    if match:
                        port = int(match.group(3)) if \
                            match.group(2) is not None else 443 if \
                            option_name == 'ssl_endpoint' else \
                            80
                        ssl = option_name == 'ssl_endpoint'
                        return port, ssl
        if match.group(1) == 'civetweb':  # type: ignore
            match = re.search(r'port=(.*:)?(\d+)(s)?', config)
            if match:
                port = int(match.group(2))
                ssl = match.group(3) == 's'
                return port, ssl
    raise LookupError('Failed to determine RGW port from "{}"'.format(config))


# pylint: disable=R0904
class RgwClient(RestClient):
    _host = None
    _port = None
    _ssl = None
    _user_instances = {}  # type: Dict[str, Dict[str, RgwClient]]
    _config_instances = {}  # type: Dict[str, RgwClient]
    _rgw_settings_snapshot = None
    _daemons: Dict[str, RgwDaemon] = {}
    _default_daemon: Optional[str] = None
    _ssl_ca_bundle_written: bool = False
    daemon: RgwDaemon
    got_keys_from_config: bool
    userid: str

    @staticmethod
    def _handle_response_status_code(status_code: int) -> int:
        # Do not return auth error codes (so they are not handled as ceph API user auth errors).
        return 404 if status_code in [401, 403] else status_code

    @staticmethod
    def _get_daemon_connection_info(daemon_name: str) -> dict:
        access_key = None
        secret_key = None

        try:
            # Try to fetch realm-specific credentials first
            realm_name = RgwClient._daemons[daemon_name].realm_name
            access_key = Settings.RGW_API_ACCESS_KEY[realm_name]
            secret_key = Settings.RGW_API_SECRET_KEY[realm_name]
        except TypeError:
            # Handle legacy case where credentials are simple strings, not per-realm
            access_key = Settings.RGW_API_ACCESS_KEY
            secret_key = Settings.RGW_API_SECRET_KEY
        except KeyError as error:
            # If the realm-specific credentials are not found, try fetching dashboard user keys
            rgw_service_manager = RgwServiceManager()
            # pylint: disable=protected-access
            access_key, secret_key = rgw_service_manager._get_user_keys('dashboard')
            if not access_key:
                raise DashboardException(msg='Credentials not found for RGW Daemon: {}'.format(error),  # noqa E501  # pylint: disable=line-too-long
                                         http_status_code=404,
                                         component='rgw')

        return {'access_key': access_key, 'secret_key': secret_key}

    def _get_daemon_zone_info(self):  # type: () -> dict
        return json_str_to_object(self.proxy('GET', 'config?type=zone', None, None))

    def _get_realms_info(self):  # type: () -> dict
        return json_str_to_object(self.proxy('GET', 'realm?list', None, None))

    def _get_realm_info(self, realm_id: str) -> Dict[str, Any]:
        return json_str_to_object(self.proxy('GET', f'realm?id={realm_id}', None, None))

    @staticmethod
    def _rgw_settings():
        return (Settings.RGW_API_ACCESS_KEY,
                Settings.RGW_API_SECRET_KEY,
                Settings.RGW_API_ADMIN_RESOURCE,
                Settings.RGW_API_SSL_VERIFY,
                Settings.RGW_HOSTNAME_PER_DAEMON
                )

    @staticmethod
    def instance(userid: Optional[str] = None,
                 daemon_name: Optional[str] = None) -> 'RgwClient':
        # pylint: disable=too-many-branches

        RgwClient._daemons = _get_daemons()

        # The API access key and secret key are mandatory for a minimal configuration.
        if not (Settings.RGW_API_ACCESS_KEY and Settings.RGW_API_SECRET_KEY):
            rgw_service_manager = RgwServiceManager()
            rgw_service_manager.configure_rgw_credentials()

        # Discard all cached instances if any rgw setting has changed
        if RgwClient._rgw_settings_snapshot != RgwClient._rgw_settings():
            RgwClient._rgw_settings_snapshot = RgwClient._rgw_settings()
            RgwClient.drop_instance()

        daemon_keys = RgwClient._daemons.keys()
        # Keep the daemon picked last time while it is running and its client is cached.
        if not daemon_name and RgwClient._default_daemon in daemon_keys \
                and RgwClient._default_daemon in RgwClient._config_instances:
            daemon_name = RgwClient._default_daemon
        if daemon_name:
            # An unknown name is left for the constructor to reject.
            candidates = [daemon_name] if daemon_name in daemon_keys \
                and daemon_name not in RgwClient._config_instances else []
        else:
            candidates = list(daemon_keys)
            try:
                if len(candidates) > 1:
                    default_zonegroup = (
                        RgwMultisite()
                        .get_all_zonegroups_info()['default_zonegroup']
                    )
                    if default_zonegroup:
                        candidates.sort(key=lambda name: RgwClient._daemons[name].zonegroup_id
                                        != default_zonegroup)
            except Exception as e:  # pylint: disable=broad-except
                logger.exception('Failed to determine default RGW daemon: %s', str(e))
        if candidates:
            reachable_daemon = next((name for name in candidates
                                     if _is_reachable(RgwClient._daemons[name])), None)
            if not reachable_daemon:
                raise DashboardException(msg='No RGW daemon is reachable: {}'.format(
                    ', '.join(candidates)), http_status_code=503, component='rgw')
            if not daemon_name:
                RgwClient._default_daemon = reachable_daemon
            daemon_name = reachable_daemon

        if daemon_name not in RgwClient._config_instances:
            connection_info = RgwClient._get_daemon_connection_info(daemon_name)  # type: ignore
            RgwClient._config_instances[daemon_name] = RgwClient(connection_info['access_key'],  # type: ignore  # noqa E501  #pylint: disable=line-too-long
                                                                 connection_info['secret_key'],
                                                                 daemon_name)  # type: ignore

        if not userid or userid == RgwClient._config_instances[daemon_name].userid:  # type: ignore
            return RgwClient._config_instances[daemon_name]  # type: ignore

        if daemon_name not in RgwClient._user_instances \
                or userid not in RgwClient._user_instances[daemon_name]:
            # Get the access and secret keys for the specified user.
            keys = RgwClient._config_instances[daemon_name].get_user_keys(userid)  # type: ignore
            if not keys:
                raise RequestException(
                    "User '{}' does not have any keys configured.".format(
                        userid))
            instance = RgwClient(keys['access_key'],
                                 keys['secret_key'],
                                 daemon_name,  # type: ignore
                                 userid)
            RgwClient._user_instances.update({daemon_name: {userid: instance}})  # type: ignore

        return RgwClient._user_instances[daemon_name][userid]  # type: ignore

    @staticmethod
    def admin_instance(daemon_name: Optional[str] = None) -> 'RgwClient':
        return RgwClient.instance(daemon_name=daemon_name)

    @staticmethod
    def get_cached_user_instance(daemon_name: str, userid: str) -> Optional['RgwClient']:
        """
        Get a cached user instance if it exists.

        :param daemon_name: The daemon name
        :param userid: The user ID
        :return: The cached RgwClient instance or None if not found
        """
        if daemon_name in RgwClient._user_instances and \
           userid in RgwClient._user_instances[daemon_name]:
            return RgwClient._user_instances[daemon_name][userid]
        return None

    @staticmethod
    def drop_instance(instance: Optional['RgwClient'] = None):
        """
        Drop a cached instance or all.
        """
        if instance:
            if instance.got_keys_from_config:
                del RgwClient._config_instances[instance.daemon.name]
            else:
                del RgwClient._user_instances[instance.daemon.name][instance.userid]
        else:
            RgwClient._config_instances.clear()
            RgwClient._user_instances.clear()
            RgwClient._default_daemon = None

    def _reset_login(self):
        if self.got_keys_from_config:
            raise RequestException('Authentication failed for the "{}" user: wrong credentials'
                                   .format(self.userid), status_code=401)
        logger.info("Fetching new keys for user: %s", self.userid)
        keys = RgwClient.admin_instance(daemon_name=self.daemon.name).get_user_keys(self.userid)
        self.auth = S3Auth(keys['access_key'], keys['secret_key'],
                           service_url=self.service_url)

    @classmethod
    def _get_ssl_ca_bundle(cls, fallback):
        """Fetch the cephadm root CA cert and write it to a fixed file for SSL verification.

        The file lives under a mgr-owned subdirectory of /tmp so that
        os.replace works without sticky-bit issues.  Falls back to the provided
        default if the cert store is unavailable or the root CA certificate is
        not found.  The file is refreshed after _SSL_CA_BUNDLE_TTL seconds to
        pick up CA rotations.
        """
        path = _RGW_CEPHADM_CA_BUNDLE_PATH
        if (cls._ssl_ca_bundle_written
                and os.path.isfile(path)
                and os.path.getsize(path) > 0):
            return path
        try:
            orch = OrchClient.instance()
            if not orch.available():
                logger.warning("Orchestrator is not available, "
                               "cannot fetch root CA cert for RGW SSL verification")
                return fallback
            root_ca_cert = orch.cert_store.get_cert(CEPHADM_ROOT_CA_CERT)
            if not root_ca_cert:
                logger.warning("cephadm root CA cert not found in cert store, "
                               "falling back to default SSL verification")
                return fallback
            os.makedirs(_RGW_CEPHADM_CA_BUNDLE_DIR, mode=0o700, exist_ok=True)
            fd, tmp_path = tempfile.mkstemp(
                dir=_RGW_CEPHADM_CA_BUNDLE_DIR, prefix='.rgw-ca-', suffix='.tmp')
            try:
                with os.fdopen(fd, 'wb') as tmp_file:
                    os.fchmod(tmp_file.fileno(), 0o600)
                    tmp_file.write(root_ca_cert.encode('utf-8'))
                os.replace(tmp_path, path)
            except Exception:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise
            cls._ssl_ca_bundle_written = True
            logger.info("Using cephadm root CA cert for RGW SSL verification: %s", path)
            return path
        except Exception as ex:  # pylint: disable=broad-except
            logger.warning("Could not fetch cephadm root CA cert: %s. "
                           "Falling back to default SSL verification", ex,
                           exc_info=True)
        return fallback

    def __init__(self,
                 access_key: str,
                 secret_key: str,
                 daemon_name: str,
                 user_id: Optional[str] = None) -> None:
        try:
            daemon = RgwClient._daemons[daemon_name]
        except KeyError as error:
            raise DashboardException(msg='RGW Daemon not found: {}'.format(error),
                                     http_status_code=404,
                                     component='rgw')
        ssl_verify = Settings.RGW_API_SSL_VERIFY
        if ssl_verify and daemon.ssl:
            ssl_verify = RgwClient._get_ssl_ca_bundle(ssl_verify)
        self.admin_path = Settings.RGW_API_ADMIN_RESOURCE
        self.service_url = build_url(host=daemon.host, port=daemon.port)

        self.auth = S3Auth(access_key, secret_key, service_url=self.service_url)
        super(RgwClient, self).__init__(daemon.host,
                                        daemon.port,
                                        'RGW',
                                        daemon.ssl,
                                        self.auth,
                                        ssl_verify=ssl_verify)
        self.got_keys_from_config = not user_id
        try:
            self.userid = self._get_user_id(self.admin_path) if self.got_keys_from_config \
                else user_id
        except RequestException as error:
            logger.exception(error)
            msg = 'Error connecting to Object Gateway'
            if error.status_code == 404:
                msg = '{}: {}'.format(msg, str(error))
            raise DashboardException(msg=msg,
                                     http_status_code=error.status_code,
                                     component='rgw')
        self.daemon = daemon

        logger.info("Created new connection: daemon=%s, host=%s, port=%s, ssl=%d, sslverify=%s",
                    daemon.name, daemon.host, daemon.port, daemon.ssl, ssl_verify)

    @RestClient.api_get('/', resp_structure='[0] > (ID & DisplayName)')
    def is_service_online(self, request=None) -> bool:
        """
        Consider the service as online if the response contains the
        specified keys. Nothing more is checked here.
        """
        _ = request({'format': 'json'})
        return True

    @RestClient.api_get('/{admin_path}/metadata/user?myself',
                        resp_structure='data > user_id')
    def _get_user_id(self, admin_path, request=None):
        # pylint: disable=unused-argument
        """
        Get the user ID of the user that is used to communicate with the
        RGW Admin Ops API.
        :rtype: str
        :return: The user ID of the user that is used to sign the
                 RGW Admin Ops API calls.
        """
        response = request()
        return response['data']['user_id']

    @RestClient.api_get('/{admin_path}/metadata/user', resp_structure='[+]')
    def _user_exists(self, admin_path, user_id, request=None):
        # pylint: disable=unused-argument
        response = request()
        if user_id:
            return user_id in response
        return self.userid in response

    def user_exists(self, user_id=None):
        return self._user_exists(self.admin_path, user_id)

    @RestClient.api_get('/{admin_path}/metadata/user?key={userid}',
                        resp_structure='data > system')
    def _is_system_user(self, admin_path, userid, request=None) -> bool:
        # pylint: disable=unused-argument
        response = request()
        return response['data']['system']

    def is_system_user(self) -> bool:
        return self._is_system_user(self.admin_path, self.userid)

    @RestClient.api_get(
        '/{admin_path}/user',
        resp_structure='tenant & user_id & email & keys[*] > '
        ' (user & access_key & secret_key)')
    def _admin_get_user_keys(self, admin_path, userid, request=None):
        # pylint: disable=unused-argument
        colon_idx = userid.find(':')
        user = userid if colon_idx == -1 else userid[:colon_idx]
        response = request({'uid': user})
        for key in response['keys']:
            if key['user'] == userid:
                return {
                    'access_key': key['access_key'],
                    'secret_key': key['secret_key']
                }
        return None

    def get_user_keys(self, userid):
        return self._admin_get_user_keys(self.admin_path, userid)

    @RestClient.api('/{admin_path}/{path}')
    def _proxy_request(
            self,  # pylint: disable=too-many-arguments
            admin_path,
            path,
            method,
            params,
            data,
            request=None):
        # pylint: disable=unused-argument
        return request(method=method, params=params, data=data,
                       raw_content=True)

    def proxy(self, method, path, params, data):
        logger.debug("proxying method=%s path=%s params=%s data=%s",
                     method, path, params, data)
        return self._proxy_request(self.admin_path, path, method,
                                   params, data)

    @RestClient.api_get('/', resp_structure='[1][*] > Name')
    def get_buckets(self, request=None):
        """
        Get a list of names from all existing buckets of this user.
        :return: Returns a list of bucket names.
        """
        response = request({'format': 'json'})
        return [bucket['Name'] for bucket in response[1]]

    @RestClient.api_get('/{bucket_name}')
    def bucket_exists(self, bucket_name, userid, request=None):
        """
        Check if the specified bucket exists for this user.
        :param bucket_name: The name of the bucket.
        :return: Returns True if the bucket exists, otherwise False.
        """
        # pylint: disable=unused-argument
        try:
            request()
            my_buckets = self.get_buckets()
            if bucket_name not in my_buckets:
                raise RequestException(
                    'Bucket "{}" belongs to other user'.format(bucket_name),
                    403)
            return True
        except RequestException as e:
            if e.status_code == 404:
                return False

            raise e

    @RestClient.api_put('/{bucket_name}')
    def create_bucket(self, bucket_name, zonegroup=None,
                      placement_target=None, lock_enabled=False,
                      request=None):
        logger.info("Creating bucket: %s, zonegroup: %s, placement_target: %s",
                    bucket_name, zonegroup, placement_target)
        data = None
        if zonegroup and placement_target:
            create_bucket_configuration = ET.Element('CreateBucketConfiguration')
            location_constraint = ET.SubElement(create_bucket_configuration, 'LocationConstraint')
            location_constraint.text = '{}:{}'.format(zonegroup, placement_target)
            data = ET.tostring(create_bucket_configuration, encoding='unicode')

        headers = None  # type: Optional[dict]
        if lock_enabled:
            headers = {'x-amz-bucket-object-lock-enabled': 'true'}

        return request(data=data, headers=headers)

    def get_placement_targets(self):  # type: () -> dict
        zone = self._get_daemon_zone_info()
        placement_targets = []  # type: List[Dict]
        for placement_pool in zone['placement_pools']:
            placement_targets.append(
                {
                    'name': placement_pool['key'],
                    'data_pool': placement_pool['val']['storage_classes']['STANDARD']['data_pool']
                }
            )

        return {'zonegroup': self.daemon.zonegroup_name,
                'placement_targets': placement_targets}

    def get_realms(self):  # type: () -> List
        realms_info = self._get_realms_info()
        if 'realms' in realms_info and realms_info['realms']:
            return realms_info['realms']
        return []

    def get_default_realm(self):
        realms_info = self._get_realms_info()
        if 'default_info' in realms_info and realms_info['default_info']:
            realm_info = self._get_realm_info(realms_info['default_info'])
            if 'name' in realm_info and realm_info['name']:
                return realm_info['name']
        return None

    def get_default_zonegroup(self):
        return self.daemon.zonegroup_name

    @RestClient.api_get('/{bucket_name}?versioning')
    def get_bucket_versioning(self, bucket_name, request=None):
        """
        Get bucket versioning.
        :param str bucket_name: the name of the bucket.
        :return: versioning info
        :rtype: Dict
        """
        # pylint: disable=unused-argument
        result = request()
        if not isinstance(result, dict):
            result = {}
        # RGW omits Status when versioning has never been configured (CLI/radosgw-admin
        # reports "off"). That must not be shown as "Suspended", which means versioning was enabled
        if not result.get('Status'):
            result['Status'] = 'Off'
        if 'MfaDelete' not in result:
            result['MfaDelete'] = 'Disabled'
        return result

    @RestClient.api_put('/{bucket_name}?versioning')
    def set_bucket_versioning(self, bucket_name, versioning_state, mfa_delete,
                              mfa_token_serial, mfa_token_pin, request=None):
        """
        Set bucket versioning.
        :param str bucket_name: the name of the bucket.
        :param str versioning_state:
            https://docs.aws.amazon.com/AmazonS3/latest/API/RESTBucketPUTVersioningStatus.html
        :param str mfa_delete: MFA Delete state.
        :param str mfa_token_serial:
            https://docs.ceph.com/docs/master/radosgw/mfa/
        :param str mfa_token_pin: value of a TOTP token at a certain time (auth code)
        :return: None
        """
        # pylint: disable=unused-argument
        versioning_configuration = ET.Element('VersioningConfiguration')
        status_element = ET.SubElement(versioning_configuration, 'Status')
        status_element.text = versioning_state

        headers = {}
        if mfa_delete and mfa_token_serial and mfa_token_pin:
            headers['x-amz-mfa'] = '{} {}'.format(mfa_token_serial, mfa_token_pin)
            mfa_delete_element = ET.SubElement(versioning_configuration, 'MfaDelete')
            mfa_delete_element.text = mfa_delete

        data = ET.tostring(versioning_configuration, encoding='unicode')

        try:
            request(data=data, headers=headers)
        except RequestException as error:
            msg = str(error)
            if mfa_delete and mfa_token_serial and mfa_token_pin \
                    and 'AccessDenied' in error.content.decode():
                msg = 'Bad MFA credentials: {}'.format(msg)
            raise DashboardException(msg=msg,
                                     http_status_code=error.status_code,
                                     component='rgw')

    @RestClient.api_get('/{bucket_name}?acl')
    def get_acl(self, bucket_name, request=None):
        # pylint: disable=unused-argument
        try:
            result = request(raw_content=True)  # type: ignore
            return result.decode("utf-8")
        except RequestException as error:
            msg = 'Error getting ACLs'
            if error.status_code == 404:
                msg = '{}: {}'.format(msg, str(error))
            raise DashboardException(msg=msg,
                                     http_status_code=error.status_code,
                                     component='rgw')

    @RestClient.api_put('/{bucket_name}?acl')
    def set_acl(self, bucket_name, acl, request=None):
        # pylint: disable=unused-argument
        headers = {'x-amz-acl': acl}
        try:
            result = request(headers=headers)  # type: ignore
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')
        return result

    @RestClient.api_get('/{bucket_name}?encryption')
    def get_bucket_encryption(self, bucket_name, request=None):
        # pylint: disable=unused-argument
        try:
            result = request()  # type: ignore
            result['Status'] = 'Enabled'
            return result
        except RequestException as e:
            if e.content:
                content = json_str_to_object(e.content)
                if content.get(
                        'Code') == 'ServerSideEncryptionConfigurationNotFoundError':
                    return {
                        'Status': 'Disabled',
                    }
            raise e

    @RestClient.api_delete('/{bucket_name}?encryption')
    def delete_bucket_encryption(self, bucket_name, request=None):
        # pylint: disable=unused-argument
        result = request()  # type: ignore
        return result

    @RestClient.api_put('/{bucket_name}?encryption')
    def set_bucket_encryption(self, bucket_name, key_id,
                              sse_algorithm, request: Optional[object] = None):
        # pylint: disable=unused-argument
        encryption_configuration = ET.Element('ServerSideEncryptionConfiguration')
        rule_element = ET.SubElement(encryption_configuration, 'Rule')
        default_encryption_element = ET.SubElement(rule_element,
                                                   'ApplyServerSideEncryptionByDefault')
        sse_algo_element = ET.SubElement(default_encryption_element,
                                         'SSEAlgorithm')
        sse_algo_element.text = sse_algorithm
        if sse_algorithm == 'aws:kms':
            kms_master_key_element = ET.SubElement(default_encryption_element,
                                                   'KMSMasterKeyID')
            kms_master_key_element.text = key_id
        data = ET.tostring(encryption_configuration, encoding='unicode')
        try:
            _ = request(data=data)  # type: ignore
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')

    @RestClient.api_put('/{bucket_name}?tagging')
    def set_tags(self, bucket_name, tags, request=None):
        # pylint: disable=unused-argument
        try:
            ET.fromstring(tags)
        except ET.ParseError:
            return "Data must be properly formatted"
        try:
            result = request(data=tags)  # type: ignore
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')
        return result

    @staticmethod
    def _handle_rules(pairs):
        result = defaultdict(list)
        for key, value in pairs:
            if key == 'Rule':
                result['Rules'].append(value)
            else:
                result[key] = value
        return result

    @RestClient.api_get('/{bucket_name}?lifecycle')
    def get_lifecycle(self, bucket_name, request=None):
        # pylint: disable=unused-argument

        # xmltodict parser will prepend namespace to json keys as {ns0:key}
        def remove_namespace(xml: str):
            """Remove namespace in given xml string."""
            root = ET.fromstring(xml)
            for elem in root.iter():
                tag_elements = elem.tag.split("}")  # tag: {ns}tagname
                # Removing namespaces and attributes
                elem.tag = tag_elements[1]
                elem.attrib.clear()

            return ET.tostring(root)

        try:
            result = request(
                raw_content=True, headers={'Accept': 'text/xml'}).decode()  # type: ignore
            lifecycle = xmltodict.parse(remove_namespace(result), process_namespaces=False)
            if lifecycle is not None:
                lifecycle_config = lifecycle.get('LifecycleConfiguration', {})
                rule = lifecycle_config.get('Rule')

                if isinstance(rule, dict):
                    lifecycle_config['Rule'] = [rule]

                lifecycle['LifecycleConfiguration'] = lifecycle_config
            return lifecycle
        except RequestException as e:
            if e.content:
                root = ET.fromstring(e.content)
                code = root.find('Code')
                if code is not None and code.text == 'NoSuchLifecycleConfiguration':
                    return None
            raise DashboardException(msg=str(e), component='rgw')

    @staticmethod
    def dict_to_xml(data):
        if not data or data == '{}':
            return ''
        if isinstance(data, str):
            try:
                data = json.loads(data)
            except json.JSONDecodeError:
                raise DashboardException('Could not load json string')

        def process_event(value):
            events = value if isinstance(value, list) else [value]
            return ''.join(f'<Event>{escape(str(event))}</Event>\n' for event in events)

        def process_filter(value):
            xml = '<Filter>\n'
            for filter_key in ['S3Key', 'S3Metadata', 'S3Tags']:
                rules = value.get(filter_key, {}).get('FilterRules', [])
                if rules:
                    xml += f'<{filter_key}>\n'
                    for rule in rules:
                        xml += (
                            '<FilterRule>\n'
                            f'<Name>{escape(str(rule["Name"]))}</Name>\n'
                            f'<Value>{escape(str(rule["Value"]))}</Value>\n'
                            '</FilterRule>\n'
                        )
                    xml += f'</{filter_key}>\n'
            xml += '</Filter>\n'
            return xml

        def transform(data):
            xml = ''
            if isinstance(data, dict):
                for key, value in data.items():
                    if key == 'Event':
                        xml += process_event(value)
                        continue
                    if key == 'Filter':
                        xml += process_filter(value)
                        continue

                    tag = 'Rule' if key == 'Rules' else key

                    if isinstance(value, list):
                        for item in value:
                            xml += f'<{tag}>\n{transform(item)}</{tag}>\n'
                    elif isinstance(value, dict):
                        xml += f'<{tag}>\n{transform(value)}</{tag}>\n'
                    else:
                        xml += f'<{tag}>{escape(str(value))}</{tag}>\n'

            elif isinstance(data, list):
                for item in data:
                    xml += transform(item)
            else:
                xml += escape(str(data))

            return xml

        return transform(data)

    @RestClient.api_put('/{bucket_name}?lifecycle')
    def set_lifecycle(self, bucket_name, lifecycle, request=None):
        # pylint: disable=unused-argument
        lifecycle = lifecycle.strip()
        if lifecycle.startswith('{'):
            lifecycle = RgwClient.dict_to_xml(lifecycle)
        try:
            if lifecycle and '<LifecycleConfiguration>' not in str(lifecycle):
                lifecycle = f'<LifecycleConfiguration>\n{lifecycle}\n</LifecycleConfiguration>'
            result = request(data=lifecycle)  # type: ignore
        except RequestException as e:
            msg = ''
            if e.content:
                content = json_str_to_object(e.content)
                if content.get("Code") == "MalformedXML":
                    msg = "Invalid Lifecycle document"
            raise DashboardException(msg=msg or str(e), component='rgw')
        return result

    @RestClient.api_delete('/{bucket_name}?lifecycle')
    def delete_lifecycle(self, bucket_name, request=None):
        # pylint: disable=unused-argument
        try:
            result = request()
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')
        return result

    @RestClient.api_get('/{bucket_name}?object-lock')
    def get_bucket_locking(self, bucket_name, request=None):
        # type: (str, Optional[object]) -> dict
        """
        Gets the locking configuration for a bucket. The locking
        configuration will be applied by default to every new object
        placed in the specified bucket.
        :param bucket_name: The name of the bucket.
        :type bucket_name: str
        :return: The locking configuration.
        :rtype: Dict
        """
        # pylint: disable=unused-argument

        # Try to get the Object Lock configuration. If there is none,
        # then return default values.
        try:
            result = request()  # type: ignore
            return {
                'lock_enabled': dict_get(result, 'ObjectLockEnabled') == 'Enabled',
                'lock_mode': dict_get(result, 'Rule.DefaultRetention.Mode'),
                'lock_retention_period_days': dict_get(result, 'Rule.DefaultRetention.Days', 0),
                'lock_retention_period_years': dict_get(result, 'Rule.DefaultRetention.Years', 0)
            }
        except RequestException as e:
            if e.content:
                content = json_str_to_object(e.content)
                if content.get(
                        'Code') == 'ObjectLockConfigurationNotFoundError':
                    return {
                        'lock_enabled': False,
                        'lock_mode': 'compliance',
                        'lock_retention_period_days': None,
                        'lock_retention_period_years': None
                    }
            raise e

    @RestClient.api_put('/{bucket_name}?object-lock')
    def set_bucket_locking(self,
                           bucket_name: str,
                           mode: str,
                           retention_period_days: Optional[Union[int, str]] = None,
                           retention_period_years: Optional[Union[int, str]] = None,
                           request: Optional[object] = None) -> None:
        """
        Places the locking configuration on the specified bucket. The
        locking configuration will be applied by default to every new
        object placed in the specified bucket.
        :param bucket_name: The name of the bucket.
        :type bucket_name: str
        :param mode: The lock mode, e.g. `COMPLIANCE` or `GOVERNANCE`.
        :type mode: str
        :param retention_period_days:
        :type retention_period_days: int
        :param retention_period_years:
        :type retention_period_years: int
        :rtype: None
        """
        # pylint: disable=unused-argument

        retention_period_days, retention_period_years = self.perform_validations(
            retention_period_days, retention_period_years, mode)

        # Generate the XML data like this:
        # <ObjectLockConfiguration>
        #    <ObjectLockEnabled>string</ObjectLockEnabled>
        #    <Rule>
        #       <DefaultRetention>
        #          <Days>integer</Days>
        #          <Mode>string</Mode>
        #          <Years>integer</Years>
        #       </DefaultRetention>
        #    </Rule>
        # </ObjectLockConfiguration>
        locking_configuration = ET.Element('ObjectLockConfiguration')
        enabled_element = ET.SubElement(locking_configuration,
                                        'ObjectLockEnabled')
        enabled_element.text = 'Enabled'  # Locking can't be disabled.
        rule_element = ET.SubElement(locking_configuration, 'Rule')
        default_retention_element = ET.SubElement(rule_element,
                                                  'DefaultRetention')
        mode_element = ET.SubElement(default_retention_element, 'Mode')
        mode_element.text = mode.upper()
        if retention_period_days:
            days_element = ET.SubElement(default_retention_element, 'Days')
            days_element.text = str(retention_period_days)
        if retention_period_years:
            years_element = ET.SubElement(default_retention_element, 'Years')
            years_element.text = str(retention_period_years)

        data = ET.tostring(locking_configuration, encoding='unicode')

        try:
            _ = request(data=data)  # type: ignore
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')

    def list_roles(self, account_id: Optional[str] = None) -> List[Dict[str, Any]]:
        rgw_list_roles_command = ['role', 'list']
        if account_id:
            rgw_list_roles_command += ['--account-id', account_id]

        append_rgw_realm_zone(rgw_list_roles_command, self.daemon)

        code, roles, err = mgr.send_rgwadmin_command(rgw_list_roles_command)
        if code != 0:
            logger.warning('Error listing roles with code %d: %s', code, err)
            return []

        if isinstance(roles, dict):
            roles = roles.get('Roles', [])

        result = []
        for role in roles:
            if isinstance(role, dict) and 'member' in role:
                role = role['member']
            if not isinstance(role, dict):
                continue
            if 'PermissionPolicies' not in role:
                role['PermissionPolicies'] = []
            result.append(role)
        return result

    def create_role(self, role_name: str, role_path: str, role_assume_policy_doc: str,
                    account_id: Optional[str] = None) -> None:
        try:
            json.loads(role_assume_policy_doc)
        except:  # noqa: E722
            raise DashboardException('Assume role policy document is not a valid json')

        # valid values:
        # pylint: disable=C0301
        # https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-iam-role.html#cfn-iam-role-path # noqa: E501
        if len(role_name) > 64:
            raise DashboardException(
                f'Role name "{role_name}" is invalid. Should be 64 characters or less')

        role_name_regex = '[0-9a-zA-Z_+=,.@-]+'
        if not re.fullmatch(role_name_regex, role_name):
            raise DashboardException(
                f'Role name "{role_name}" is invalid. Valid characters are "{role_name_regex}"')

        if not os.path.isabs(role_path):
            raise DashboardException(
                f'Role path "{role_path}" is invalid. It should be an absolute path')
        if role_path[-1] != '/':
            raise DashboardException(
                f'Role path "{role_path}" is invalid. It should start and end with a slash')
        path_regex = '(\u002F)|(\u002F[\u0021-\u007E]+\u002F)'
        if not re.fullmatch(path_regex, role_path):
            raise DashboardException(
                (f'Role path "{role_path}" is invalid.'
                 f'Role path should follow the pattern "{path_regex}"'))

        rgw_create_role_command = ['role', 'create', '--role-name', role_name, '--path', role_path]
        if role_assume_policy_doc:
            rgw_create_role_command += ['--assume-role-policy-doc', f"{role_assume_policy_doc}"]
        if account_id:
            rgw_create_role_command += ['--account-id', account_id]

        code, _roles, _err = mgr.send_rgwadmin_command(rgw_create_role_command,
                                                       stdout_as_json=False)
        if code != 0:
            # pylint: disable=C0301
            link = 'https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/aws-resource-iam-role.html#cfn-iam-role-path'  # noqa: E501
            msg = (f'Error creating role with code {code}: '
                   'Looks like the document has a wrong format.'
                   f' For more information about the format look at {link}')
            raise DashboardException(msg=msg, component='rgw')

    def get_lifecycle_progress(self):
        rgw_bucket_lc_progress_command = ['lc', 'list']
        realm_name = getattr(self.daemon, 'realm_name', None)
        if realm_name:
            rgw_bucket_lc_progress_command += ['--rgw-realm', realm_name]
        code, lifecycle_progress, _err = mgr.send_rgwadmin_command(rgw_bucket_lc_progress_command)
        if code != 0:
            raise DashboardException(msg=f'Error getting lifecycle status: {_err}',
                                     component='rgw')
        return lifecycle_progress

    def get_role(self, role_name: str, account_id: Optional[str] = None):
        rgw_get_role_command = ['role', 'get', '--role-name', role_name]
        if account_id:
            rgw_get_role_command += ['--account-id', account_id]
        code, role, _err = mgr.send_rgwadmin_command(rgw_get_role_command)
        if code != 0:
            raise DashboardException(msg=f'Error getting role with code {code}: {_err}',
                                     component='rgw')
        if isinstance(role, dict) and 'role' in role:
            role = role['role']
        return role

    def update_role(self, role_name: str, max_session_duration: str,
                    account_id: Optional[str] = None):
        rgw_update_role_command = ['role', 'update', '--role-name',
                                   role_name, '--max_session_duration', max_session_duration]
        if account_id:
            rgw_update_role_command += ['--account-id', account_id]
        code, _, _err = mgr.send_rgwadmin_command(rgw_update_role_command,
                                                  stdout_as_json=False)
        if code != 0:
            raise DashboardException(msg=f'Error updating role with code {code}: {_err}',
                                     component='rgw')

    def delete_role(self, role_name: str, account_id: Optional[str] = None) -> None:
        rgw_delete_role_command = ['role', 'delete', '--role-name', role_name]
        if account_id:
            rgw_delete_role_command += ['--account-id', account_id]
        code, _, _err = mgr.send_rgwadmin_command(rgw_delete_role_command,
                                                  stdout_as_json=False)
        if code != 0:
            raise DashboardException(msg=f'Error deleting role with code {code}: {_err}',
                                     component='rgw')

    @RestClient.api_get('/{bucket_name}?policy')
    def get_bucket_policy(self, bucket_name: str, request=None):
        """
        Gets the bucket policy for a bucket.
        :param bucket_name: The name of the bucket.
        :type bucket_name: str
        :rtype: None
        """
        # pylint: disable=unused-argument

        try:
            request = request()
            return request
        except RequestException as e:
            if e.content:
                content = json_str_to_object(e.content)
                if content.get(
                        'Code') == 'NoSuchBucketPolicy':
                    return None
            raise e

    @RestClient.api_put('/{bucket_name}?policy')
    def set_bucket_policy(self, bucket_name: str, policy: str, request=None):
        """
        Sets the bucket policy for a bucket.
        :param bucket_name: The name of the bucket.
        :type bucket_name: str
        :param policy: The bucket policy.
        :type policy: JSON Structured Document
        :return: The bucket policy.
        :rtype: Dict
        """
        # pylint: disable=unused-argument
        try:
            request = request(data=policy)
        except RequestException as e:
            if e.content:
                content = json_str_to_object(e.content)
                if content.get("Code") == "InvalidArgument":
                    msg = "Invalid JSON document"
                    raise DashboardException(msg=msg, component='rgw')
            raise DashboardException(e)

    def perform_validations(self, retention_period_days, retention_period_years, mode):
        try:
            retention_period_days = int(retention_period_days) if retention_period_days else 0
            retention_period_years = int(retention_period_years) if retention_period_years else 0
            if retention_period_days < 0 or retention_period_years < 0:
                raise ValueError
        except (TypeError, ValueError):
            msg = "Retention period must be a positive integer."
            raise DashboardException(msg=msg, component='rgw')
        if retention_period_days and retention_period_years:
            # https://docs.aws.amazon.com/AmazonS3/latest/API/archive-RESTBucketPUTObjectLockConfiguration.html
            msg = "Retention period requires either Days or Years. "\
                "You can't specify both at the same time."
            raise DashboardException(msg=msg, component='rgw')
        if not retention_period_days and not retention_period_years:
            msg = "Retention period requires either Days or Years. "\
                "You must specify at least one."
            raise DashboardException(msg=msg, component='rgw')
        if not isinstance(mode, str) or mode.upper() not in ['COMPLIANCE', 'GOVERNANCE']:
            msg = "Retention mode must be either COMPLIANCE or GOVERNANCE."
            raise DashboardException(msg=msg, component='rgw')
        return retention_period_days, retention_period_years

    @RestClient.api_put('/{bucket_name}?replication')
    def set_bucket_replication(self, bucket_name, request=None):
        # pGenerate the minimum replication configuration
        # required for enabling the replication
        root = ET.Element('ReplicationConfiguration',
                          xmlns='http://s3.amazonaws.com/doc/2006-03-01/')
        role = ET.SubElement(root, 'Role')
        role.text = f'{bucket_name}_replication_role'

        rule = ET.SubElement(root, 'Rule')
        rule_id = ET.SubElement(rule, 'ID')
        rule_id.text = _SYNC_PIPE_ID

        status = ET.SubElement(rule, 'Status')
        status.text = 'Enabled'

        filter_elem = ET.SubElement(rule, 'Filter')
        prefix = ET.SubElement(filter_elem, 'Prefix')
        prefix.text = ''

        destination = ET.SubElement(rule, 'Destination')

        bucket = ET.SubElement(destination, 'Bucket')
        bucket.text = 'arn:aws:s3:::'f'{bucket_name}'

        replication_config = ET.tostring(root, encoding='utf-8', method='xml').decode()

        try:
            request = request(data=replication_config)
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')

    @RestClient.api_get('/{bucket_name}?replication')
    def get_bucket_replication(self, bucket_name, request=None):
        # pylint: disable=unused-argument
        try:
            result = request()
            return result
        except RequestException as e:
            if e.content:
                content = json_str_to_object(e.content)
                if content.get('Code') == 'ReplicationConfigurationNotFoundError':
                    return None
            raise e

    @RestClient.api_delete('/{bucket_name}?replication')
    def delete_bucket_replication(self, bucket_name, request=None):
        # pylint: disable=unused-argument
        try:
            request()
        except RequestException as e:
            if e.content:
                content = json_str_to_object(e.content)
                if content.get('Code') == 'ReplicationConfigurationNotFoundError':
                    return None
            raise DashboardException(msg=str(e), component='rgw')
        return None

    @RestClient.api_post('?Action=CreateTopic&Name={name}')
    def create_topic(self, request=None, name: str = '',
                     daemon_name: str = '',
                     push_endpoint: Optional[str] = '', opaque_data: Optional[str] = '',
                     persistent: Optional[bool] = False, time_to_live: Optional[str] = '',
                     max_retries: Optional[str] = '', retry_sleep_duration: Optional[str] = '',
                     policy: Optional[str] = '',
                     verify_ssl: Optional[bool] = False, cloud_events: Optional[bool] = False,
                     ca_location: Optional[str] = None, amqp_exchange: Optional[str] = None,
                     ack_level: Optional[str] = None,
                     use_ssl: Optional[bool] = False,
                     kafka_brokers: Optional[str] = None, mechanism: Optional[str] = None,
                     ):
        params = {'Name': name}

        if push_endpoint:
            params['push-endpoint'] = push_endpoint
        if opaque_data:
            params['OpaqueData'] = opaque_data
        if persistent:
            params['persistent'] = 'true' if persistent else 'false'
        if time_to_live:
            params['time_to_live'] = time_to_live
        if max_retries:
            params['max_retries'] = max_retries
        if retry_sleep_duration:
            params['retry_sleep_duration'] = retry_sleep_duration
        if policy:
            params['Policy'] = policy
        if verify_ssl:
            params['verify_ssl'] = 'true' if verify_ssl else 'false'
        if cloud_events:
            params['cloud_events'] = 'true' if cloud_events else 'false'
        if ca_location:
            params['ca_location'] = ca_location
        if amqp_exchange:
            params['amqp_exchange'] = amqp_exchange
        if ack_level:
            params['ack_level'] = ack_level
        if use_ssl:
            params['use_ssl'] = 'true' if use_ssl else 'false'
        if kafka_brokers:
            params['kafka_brokers'] = kafka_brokers
        if mechanism:
            params['mechanism'] = mechanism
        if push_endpoint and '://' in push_endpoint and '@' in push_endpoint:
            try:
                full_daemon_name = f'rgw.{daemon_name}'
                CephService.send_command(
                    'mon', 'config set',
                    who=name_to_config_section(full_daemon_name),
                    name='rgw_allow_notification_secrets_in_cleartext',
                    value='true'
                )
            except Exception as e:
                raise DashboardException(
                    msg=f'Failed to set cleartext secret config: {e}', component='rgw'
                )
        try:
            result = request(params=params)
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')
        return result

    @RestClient.api_put('/{bucket_name}?notification')
    def set_notification(self, bucket_name, notification, request=None):
        # pylint: disable=unused-argument

        notification = notification.strip()

        if notification.startswith('{'):
            notification = self.dict_to_xml(notification)

        if not notification.startswith('<NotificationConfiguration'):
            notification = (
                f'<NotificationConfiguration>{notification}</NotificationConfiguration>'
            )

        try:
            result = request(data=notification)  # type: ignore
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')

        return result

    @RestClient.api_get('/{bucket_name}?notification')
    def get_notification(self, bucket_name, request=None):
        # pylint: disable=unused-argument
        try:
            result = request(
                raw_content=True,
                headers={'Accept': 'text/xml'}
            ).decode()  # type: ignore
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')

        notification_config_dict = xmltodict.parse(result)
        notification_configuration = notification_config_dict.get(
            'NotificationConfiguration'
        ) or {}
        topic_configuration = notification_configuration.get('TopicConfiguration')
        if not topic_configuration:
            return []

        if isinstance(topic_configuration, dict):
            topic_configuration = [topic_configuration]

        def normalize_filter_rules(filter_dict):
            if not isinstance(filter_dict, dict):
                return
            for key in ['S3Key', 'S3Metadata', 'S3Tags']:
                if key in filter_dict:
                    rules = filter_dict[key].get('FilterRule')
                    if rules and isinstance(rules, dict):
                        filter_dict[key]['FilterRule'] = [rules]

        for topic in topic_configuration:
            topic_filter = topic.get('Filter')
            if topic_filter:
                normalize_filter_rules(topic_filter)

        return topic_configuration

    @RestClient.api_delete('/{bucket_name}?notification={notification_id}')
    def delete_notification(self, bucket_name, notification_id, request=None):
        # pylint: disable=unused-argument
        try:
            result = request()
        except RequestException as e:
            raise DashboardException(msg=str(e), component='rgw')
        return result


class SyncStatus(Enum):
    enabled = 'enabled'
    allowed = 'allowed'
    forbidden = 'forbidden'


class SyncFlowTypes(Enum):
    directional = 'directional'
    symmetrical = 'symmetrical'


class RgwMultisiteAutomation:
    def __init__(self):
        self.progress_id = str(uuid.uuid4())
        self.progress_title = ''
        self.progress_done = 0
        self.progress_total = 2  # Total number of major steps

    def update_progress(self, progress_title, progress_action='update', failure_msg=None):
        self.progress_title = 'Multisite-Setup: ' + progress_title
        progress = (self.progress_done / self.progress_total)
        if progress_action == 'update':
            mgr.remote('progress', progress_action, self.progress_id,
                       ev_msg=self.progress_title,
                       ev_progress=progress,
                       add_to_ceph_s=True)
        if progress_action == 'fail':
            mgr.remote('progress', 'fail', self.progress_id, failure_msg)
        if progress_action == 'complete':
            mgr.remote('progress', 'complete', self.progress_id)

    def replace_hostname(self, endpoint, hostname_to_ip):
        # Replace the hostname in the endpoint URL with its corresponding IP address.
        parsed_url = urlparse(endpoint)
        hostname = parsed_url.hostname
        if hostname in hostname_to_ip:
            return endpoint.replace(hostname, hostname_to_ip[hostname])
        return endpoint

    @staticmethod
    def resolve_primary(primary_cluster: Optional[str] = None,
                        primary_user: Optional[str] = None) -> Optional[ClusterConfig]:
        """
        The remote cluster the request explicitly targets as the primary of the
        setup, or None when the primary is this cluster. The shared UI selection
        is never used: it may be changed by another administrator at any time.
        """
        if not primary_cluster or primary_cluster == MultiClusterConfig.local_fsid():
            return None
        primary = MultiClusterConfig.load().find_by_name(primary_cluster, primary_user or '')
        if primary is None or not primary.token:
            raise DashboardException('The selected primary cluster is not connected',
                                     http_status_code=400, component='rgw')
        return primary

    @staticmethod
    def uses_stored_credentials(primary: Optional[ClusterConfig],
                                cluster_fsid: Optional[str]) -> bool:
        """Whether the setup acts on a remote cluster with stored credentials."""
        secondary_is_remote = bool(cluster_fsid) and cluster_fsid != MultiClusterConfig.local_fsid()
        return primary is not None or secondary_is_remote

    def _setup_on_remote_primary(self, primary, realm_name, zonegroup_name, zonegroup_endpoints,
                                 zone_name, zone_endpoints, username, cluster_fsid,
                                 replication_zone_name, cluster_details, selectedRealmName,
                                 secondary_tier_type, cluster_user=None):
        """
        The primary cluster only sets itself up and returns the realm tokens.
        It is asked as any local setup (no secondary), so it works with remote
        dashboards of any version. The secondary, which may be the hub itself,
        is configured from here: the credentials are the hub's.
        """
        multi_cluster_instance = MultiCluster()
        params = {'realm_name': realm_name, 'zonegroup_name': zonegroup_name,
                  'zonegroup_endpoints': zonegroup_endpoints, 'zone_name': zone_name,
                  'zone_endpoints': zone_endpoints, 'username': username}
        if selectedRealmName:
            params['selectedRealmName'] = selectedRealmName
        # pylint: disable=protected-access
        realm_token_info = multi_cluster_instance._proxy(
            method='POST', base_url=primary.url,
            path='ui-api/rgw/multisite/multisite-replications', params=params,
            token=primary.token, verify=primary.ssl_verify, cert=primary.ssl_certificate)
        if not isinstance(realm_token_info, list):
            raise DashboardException('Failed to set up the selected cluster',
                                     http_status_code=500, component='rgw')
        if selectedRealmName:
            # The system user of an existing realm lives in the primary. Remote
            # dashboards that predate this route cannot tell it.
            # pylint: disable=protected-access
            username = multi_cluster_instance._proxy(
                method='GET', base_url=primary.url,
                path='ui-api/rgw/multisite/realm-system-user',
                params={'realm_name': selectedRealmName}, token=primary.token,
                verify=primary.ssl_verify, cert=primary.ssl_certificate)
            if not isinstance(username, str):
                raise DashboardException(
                    'The selected primary cluster must be upgraded to set up the replication '
                    'of an existing realm', http_status_code=400, component='rgw')
            realm_name = selectedRealmName
        if cluster_fsid and replication_zone_name and cluster_details:
            self.progress_total = 2 if selectedRealmName else 4
            self.import_realm_token_to_cluster(
                cluster_fsid, realm_name, zonegroup_name, realm_token_info, username,
                replication_zone_name, cluster_details, None, secondary_tier_type,
                cluster_user)
        return realm_token_info

    def setup_multisite_replication(self, realm_name: str, zonegroup_name: str,
                                    zonegroup_endpoints: str, zone_name: str,
                                    zone_endpoints: str, username: str,
                                    cluster_fsid: Optional[str] = None,
                                    replication_zone_name: Optional[str] = None,
                                    cluster_details: Optional[str] = None,
                                    selectedRealmName: Optional[str] = None,
                                    secondary_tier_type: Optional[str] = None,
                                    primary: Optional[ClusterConfig] = None,
                                    cluster_user: Optional[str] = None):

        logger.info("Starting multisite replication setup")

        cluster_details_dict = json.loads(cluster_details) if cluster_details else {}

        # The request is client-controlled: reject a cluster that would be both the primary
        # and the secondary before any cluster is touched.
        primary_fsid = primary.name if primary else MultiClusterConfig.local_fsid()
        if cluster_fsid and cluster_fsid == primary_fsid:
            raise DashboardException('The secondary cluster cannot be the primary one',
                                     http_status_code=400, component='rgw')
        if primary:
            return self._setup_on_remote_primary(
                primary, realm_name, zonegroup_name, zonegroup_endpoints, zone_name,
                zone_endpoints, username, cluster_fsid, replication_zone_name,
                cluster_details_dict, selectedRealmName, secondary_tier_type, cluster_user)

        orch = OrchClient.instance()

        if cluster_fsid:
            self.progress_total = 4

        if selectedRealmName:
            self.progress_total = 2

        zonegroup_ip_url = ','.join(self.get_updated_endpoints(zonegroup_endpoints, orch))
        zone_ip_url = ','.join(self.get_updated_endpoints(zone_endpoints, orch))

        if not selectedRealmName:
            self.create_realm_and_zonegroup(
                realm_name, zonegroup_name, zone_name, zonegroup_ip_url, username)
            self.create_zone_and_user(zone_name, zonegroup_name, username, zone_ip_url)
            self.restart_daemons()

        return self.export_and_import_realm(
            realm_name, zonegroup_name, cluster_fsid, replication_zone_name,
            cluster_details_dict, selectedRealmName, username, secondary_tier_type,
            cluster_user
        )

    def get_updated_endpoints(self, endpoints: str, orch: OrchClient) -> list[str]:
        try:
            hostname_to_ip = {host['hostname']: host['addr'] for host in
                              (h.to_json() for h in orch.hosts.list())}
            return [self.replace_hostname(endpoint, hostname_to_ip) for endpoint
                    in endpoints.split(',')]
        except Exception as e:
            logger.error("Failed to update endpoints: %s", e)
            raise

    def create_realm_and_zonegroup(self, realm: str, zg: str, zone: str, zg_url: str,
                                   username: str):
        try:
            rgw_multisite_instance = RgwMultisite()
            self.update_progress(
                f"Initializing multi-site configuration || Creating realm: "
                f"{realm}, zonegroup: {zg}, and zone: {zone} along "
                f"with system user: {username}"
            )
            rgw_multisite_instance.create_realm(realm_name=realm, default=True)
            rgw_multisite_instance.create_zonegroup(realm_name=realm, zonegroup_name=zg,
                                                    default=True, master=True, endpoints=zg_url)
        except Exception as e:
            logger.error("Failed to create realm or zonegroup: %s", e)
            self.update_progress("Failed to create realm or zonegroup", 'fail', str(e))
            raise

    def create_zone_and_user(self, zone: str, zg: str, username: str,
                             zone_url: str):
        try:
            rgw_multisite_instance = RgwMultisite()
            if rgw_multisite_instance.create_zone(zone_name=zone, zonegroup_name=zg, default=True,
                                                  master=True, endpoints=zone_url,
                                                  access_key=None, secret_key=None):
                self.progress_done += 1
                user_details = rgw_multisite_instance.create_system_user(username, zone)
                keys = user_details.get('keys', [{}])[0]
                access_key = keys.get('access_key')
                secret_key = keys.get('secret_key')
                if access_key and secret_key:
                    rgw_multisite_instance.modify_zone(
                        zone_name=zone, zonegroup_name=zg, default='true',
                        master='true', endpoints=zone_url, access_key=access_key,
                        secret_key=secret_key)
                else:
                    raise DashboardException("Access key or secret key is missing",
                                             component='rgw', http_status_code=500)
        except Exception as e:
            logger.error("Failed to create zone or system user: %s", e)
            self.update_progress("Failed to create zone or system user", 'fail', str(e))
            raise

    def restart_daemons(self):
        try:
            self.update_progress(
                "Restarting RGW daemons and configuring credentials || Restarts rgw services and \
                applies access and secret keys on the source cluster"
            )
            RgwServiceManager().restart_rgw_daemons_and_set_credentials()
            self.progress_done += 1
        except Exception as e:
            logger.error("Failed to restart RGW daemon: %s", e)
            self.update_progress("Failed to restart RGW daemons", 'fail', str(e))
            raise

    def export_and_import_realm(self, realm: str, zg: str,
                                fsid: Optional[str], rep_zone: Optional[str],
                                details_dict: dict, selectedRealm: Optional[str],
                                username: str, secondary_tier_type: Optional[str] = None,
                                cluster_user: Optional[str] = None):
        try:
            realm_token_info = CephService.get_realm_tokens()
            if fsid and realm_token_info and rep_zone and details_dict:
                self.update_progress(
                    f"Setting up replication on cluster {fsid} || Enabling RGW module on \
                        target cluster (if disabled), importing realm \
                            configuration, and establishing the target zone"
                )
                self.import_realm_token_to_cluster(fsid, realm, zg, realm_token_info, username,
                                                   rep_zone, details_dict, selectedRealm,
                                                   secondary_tier_type, cluster_user)
            else:
                self.update_progress("Realm Export Token fetched successfully", 'complete')
            logger.info("Multisite replication setup completed")
            return realm_token_info
        except Exception as e:
            logger.error("Failed to get realm tokens or import to cluster: %s", e)
            self.update_progress("Failed to get realm tokens or import to cluster",
                                 'fail', str(e))
            raise

    def import_realm_token_to_cluster(self, cluster_fsid, realm_name, zonegroup_name,
                                      realm_token_info, username, replication_zone_name,
                                      cluster_details, selectedRealmName,
                                      secondary_tier_type=None, cluster_user=None):
        try:
            if selectedRealmName:
                rgw_service_manager = RgwServiceManager()
                username = rgw_service_manager.get_username_from_realm_name(selectedRealmName)
                realm_name = selectedRealmName

            realm_export_token = self._get_realm_export_token(realm_token_info, realm_name)
            if cluster_fsid == MultiClusterConfig.local_fsid():
                return self._import_realm_token_locally(
                    cluster_fsid, realm_name, zonegroup_name, realm_export_token, username,
                    replication_zone_name, secondary_tier_type)
            cluster_url, cluster_token = self._get_cluster_details(cluster_fsid, cluster_user)

            self._enable_rgw_module(cluster_url=cluster_url, cluster_token=cluster_token)

            self._configure_selected_cluster(cluster_url, cluster_token, realm_name,
                                             zonegroup_name, replication_zone_name)

            token_import_response = self._import_realm_token(
                cluster_url, cluster_token, realm_export_token,
                replication_zone_name, secondary_tier_type)

            self.progress_done += 1
            self.update_progress(
                f"Verifying system user and completing replication setup on "
                f"cluster {cluster_fsid} || Ensuring presence of user "
                f"'{username}' and assigning necessary RGW credentials"
            )

            self._verify_user_and_daemons(cluster_url, cluster_token, realm_name,
                                          replication_zone_name, username)

            return token_import_response

        except Exception as e:
            logger.error("Failed to import realm token to cluster: %s", e)
            self.update_progress("Failed to import realm token to cluster:", 'fail', str(e))
            raise

    def _import_realm_token_locally(self, cluster_fsid, realm_name, zonegroup_name,
                                    realm_export_token, username, replication_zone_name,
                                    secondary_tier_type=None):
        """The hub is the secondary: it has no stored credentials, do it directly."""
        self._enable_local_rgw_module()
        CephService.set_multisite_config(realm_name, zonegroup_name, replication_zone_name,
                                         f"{realm_name}.{replication_zone_name}")
        port = RgwServiceManager().find_available_port()
        token_import_response = CephService.import_realm_token(
            realm_export_token, replication_zone_name, port, {"placement": {}},
            secondary_tier_type or None)
        self.progress_done += 1
        self.update_progress(
            f"Verifying system user and completing replication setup on "
            f"cluster {cluster_fsid} || Ensuring presence of user "
            f"'{username}' and assigning necessary RGW credentials"
        )
        service_name = f"rgw.{realm_name}.{replication_zone_name}"
        if wait_for_daemon_to_start(service_name) is not True:
            self.update_progress("Failed to set credentials in selected cluster", 'fail',
                                 "RGW daemons failed to start")
            return token_import_response
        multisite = RgwMultisite()
        has_default_realm = bool(multisite.list_realms().get('default_info'))
        start_time = time.time()
        while username not in multisite.get_user_list(
                None if has_default_realm else replication_zone_name,
                realm_name if has_default_realm else None):
            if time.time() - start_time > 300:  # Timeout after 5 minutes
                raise DashboardException(
                    code='user_replication_timeout',
                    msg="Timeout reached while waiting for user %s to appear "
                        "in the second cluster." % username)
            logger.info("User %s not found yet, retrying in 5 seconds", username)
            time.sleep(5)
        RgwServiceManager().configure_rgw_credentials()
        self.progress_done += 1
        self.update_progress("Multisite replication setup completed", 'complete')
        return token_import_response

    @staticmethod
    def _enable_local_rgw_module():
        def is_enabled():
            mgr_map = mgr.get('mgr_map')
            always_on = mgr_map['always_on_modules'].get(mgr.release_name, [])
            return 'rgw' in mgr_map['modules'] or 'rgw' in always_on

        if is_enabled():
            return
        logger.info("RGW module not enabled. Enabling it.")
        CephService.send_command('mon', 'mgr module enable', module='rgw')
        for _ in range(10):
            time.sleep(5)
            if is_enabled():
                return
        raise DashboardException('RGW module failed to enable after maximum retries',
                                 http_status_code=500, component='rgw')

    def _enable_rgw_module(self, cluster_url, cluster_token):
        # Enable RGW module if not already enabled
        mgr_modules_path = 'api/mgr/module'
        multi_cluster_instance = MultiCluster()
        # pylint: disable=protected-access
        mgr_modules_info = multi_cluster_instance._proxy(
            method='GET',
            base_url=cluster_url,
            path=mgr_modules_path,
            token=cluster_token
        )
        logger.debug("mgr modules info in the selected cluster: %s", mgr_modules_info)

        rgw_module = next((mod for mod in mgr_modules_info if mod["name"] == "rgw"), None)
        rgw_module_status = rgw_module and rgw_module.get('enabled', False)

        if not rgw_module_status:
            logger.info("RGW module not enabled. Sending request to enable it.")
            try:
                # pylint: disable=protected-access
                multi_cluster_instance._proxy(
                    method='POST',
                    base_url=cluster_url,
                    path='api/mgr/module/rgw/enable',
                    token=cluster_token
                )
            except Exception as e:  # pylint: disable=broad-except
                logger.warning("RGW enable request failed (likely due to connection reset).\
                               Ignoring and retrying later: %s", e)

            max_retries = 10
            delay = 5
            retries = 0

            while retries < max_retries:
                time.sleep(delay)
                try:
                    # pylint: disable=protected-access
                    mgr_modules_info = multi_cluster_instance._proxy(
                        method='GET',
                        base_url=cluster_url,
                        path=mgr_modules_path,
                        token=cluster_token
                    )
                    rgw_module = next((mod for mod in mgr_modules_info if mod["name"] == "rgw"),
                                      None)
                    if rgw_module and rgw_module.get('enabled'):
                        logger.info("RGW module is now enabled after %d retries.", retries)
                        break
                except Exception as e:  # pylint: disable=broad-except
                    logger.warning("Failed to fetch RGW module status on retry %d: %s",
                                   retries, str(e))
                retries += 1
            else:
                logger.error("RGW module failed to enable after %d retries.", max_retries)
                raise DashboardException('RGW module failed to enable after maximum retries',
                                         http_status_code=500, component='rgw')

    def _get_realm_export_token(self, realm_token_info, realm_name):
        for realm_token in realm_token_info:
            if realm_token['realm'] == realm_name:
                return realm_token['token']
        raise DashboardException('Realm token not found',
                                 http_status_code=500, component='rgw')

    def _get_cluster_details(self, cluster_fsid, cluster_user=None):
        """
        The URL and token of the connection to the secondary cluster. It is looked up
        by cluster and user in the stored configuration, never from what the client
        sent: several connections (users) may exist to the same cluster.
        """
        candidates = [c for c in MultiClusterConfig.load().clusters
                      if c.name == cluster_fsid and (not cluster_user or c.user == cluster_user)]
        if len(candidates) > 1:
            raise DashboardException('Several connections exist to the secondary cluster: '
                                     'the user to use is required',
                                     http_status_code=400, component='rgw')
        if not candidates or not candidates[0].token:
            raise DashboardException("Cluster details not found",
                                     http_status_code=500, component='rgw')
        # The API does not expose the tokens: use the stored one
        return candidates[0].url.rstrip('/') + '/', candidates[0].token

    def _configure_selected_cluster(self, cluster_url, cluster_token, realm_name,
                                    zonegroup_name, replication_zone_name):
        daemon_name = f"{realm_name}.{replication_zone_name}"
        config_payload = {
            'realm_name': realm_name,
            'zonegroup_name': zonegroup_name,
            'zone_name': replication_zone_name,
            'daemon_name': daemon_name,
        }
        multi_cluster_instance = MultiCluster()
        # pylint: disable=protected-access
        config_info = multi_cluster_instance._proxy(method='PUT', base_url=cluster_url,
                                                    path='api/rgw/daemon/set_multisite_config',
                                                    payload=config_payload,
                                                    token=cluster_token)
        logger.info("setting config response: %s", config_info)

    def _import_realm_token(self, cluster_url, cluster_token, realm_token, zone_name,
                            secondary_tier_type=None):
        multi_cluster_instance = MultiCluster()
        # pylint: disable=protected-access
        available_port = multi_cluster_instance._proxy(
            method='GET', base_url=cluster_url, path='ui-api/rgw/multisite/available-ports',
            token=cluster_token)
        payload = {
            'realm_token': realm_token,
            'zone_name': zone_name,
            'port': available_port,
            'placement_spec': {"placement": {}}
        }
        if secondary_tier_type:
            payload['tier_type'] = secondary_tier_type
        # pylint: disable=protected-access
        token_import_response = multi_cluster_instance._proxy(
            method='POST', base_url=cluster_url, path='api/rgw/realm/import_realm_token',
            payload=payload, token=cluster_token)
        logger.info("Import realm token response: %s", token_import_response)
        return token_import_response

    def _verify_user_and_daemons(self, cluster_url, cluster_token, realm_name, zone_name,
                                 username):
        multi_cluster_instance = MultiCluster()
        daemon_name = f"{realm_name}.{zone_name}"
        service_name = f"rgw.{daemon_name}"
        # pylint: disable=protected-access
        daemons_status = multi_cluster_instance._proxy(
            method='GET', base_url=cluster_url,
            path=f'ui-api/rgw/multisite/check-daemons-status?service_name={service_name}',
            token=cluster_token)
        logger.debug("Daemons status: %s", daemons_status)
        # pylint: disable=protected-access
        realms_list = multi_cluster_instance._proxy(method='GET',
                                                    base_url=cluster_url,
                                                    path='api/rgw/realm',
                                                    token=cluster_token)
        logger.debug("Realms info in the selected cluster: %s", realms_list)

        system_user_param = "realmName" if realms_list.get('default_info') else "zoneName"

        if daemons_status is True:
            self.check_user_in_second_cluster(cluster_url, cluster_token, username, zone_name,
                                              system_user_param, realm_name)
        else:
            self.update_progress("Failed to set credentials in selected cluster", 'fail',
                                 "RGW daemons failed to start")

    def check_user_in_second_cluster(self, cluster_url, cluster_token, username,
                                     replication_zone_name, system_user_param,
                                     realm_name):
        logger.info("Checking for user %s in the second cluster", username)
        params = {
            "zoneName": f"zoneName={replication_zone_name}",
            "realmName": f"realmName={realm_name}",
        }
        if system_user_param in params:
            path = f"api/rgw/zone/get_user_list?{params[system_user_param]}"
        else:
            raise ValueError(f"Invalid system_user_param: {system_user_param}")
        user_found = False
        start_time = time.time()
        while not user_found:
            if time.time() - start_time > 300:  # Timeout after 5 minutes
                logger.error("Timeout reached while waiting for user %s to appear \
                             in the second cluster", username)
                raise DashboardException(code='user_replication_timeout',
                                         msg="Timeout reached while waiting for \
                                         user %s to appear in the second cluster." % username)
            try:
                multi_cluster_instance = MultiCluster()
                # pylint: disable=protected-access
                user_content = multi_cluster_instance._proxy(method='GET', base_url=cluster_url,
                                                             path=path, token=cluster_token)
                logger.debug("user_content in selected cluster: %s", user_content)
                if isinstance(user_content, list) and username in user_content:
                    user_found = True
                    logger.info("User %s found in the second cluster", username)
                    # pylint: disable=protected-access
                    set_creds_cont = multi_cluster_instance._proxy(
                        method='PUT', base_url=cluster_url,
                        path='ui-api/rgw/multisite/setup-rgw-credentials',
                        token=cluster_token)
                    logger.info("set credentials in selected cluster response: %s",
                                set_creds_cont)
                    self.progress_done += 1
                    self.update_progress("Multisite replication setup completed",
                                         'complete')
                    break
            except requests.RequestException as e:
                logger.error("Error checking user in the second cluster: %s", e)
                self.update_progress("Error checking user in the second cluster", 'fail', str(e))
            logger.info("User %s not found yet, retrying in 5 seconds", username)
            time.sleep(5)

    # For a realm to be replicable it must have a master zone,
    # valid endpoints and access/secret keys should be set
    def get_replicable_realms_list(self):
        replicable_realms = []
        realms_info = RgwMultisite().list_realms()
        realm_list = realms_info.get('realms', [])
        for realm_name in realm_list:  # pylint: disable=R1702
            try:
                realm_period = RgwMultisite().get_realm_period(realm_name)
                master_zone_name = None
                for zg in realm_period['period_map']['zonegroups']:
                    if not zg.get('is_master'):
                        continue
                    for zone in zg.get('zones', []):
                        if zone.get('id') == zg.get('master_zone'):
                            if zone.get('endpoints'):
                                master_zone_name = zone.get('name')
                                break
                if not master_zone_name:
                    continue
                zone_info = RgwMultisite().get_zone(master_zone_name)
                system_key = zone_info.get('system_key', {})
                access_key = system_key.get('access_key')
                secret_key = system_key.get('secret_key')
                if access_key and secret_key:
                    replicable_realms.append(realm_name)
            except Exception as e:  # pylint: disable=broad-except
                logger.warning("Skipping realm '%s' due to error: %s", realm_name, e)
                continue

        return replicable_realms


class RgwRateLimit:
    @staticmethod
    def _realm_name_for_daemon(daemon_name: Optional[str]) -> Optional[str]:
        """Resolve daemon_name to its realm name, or None for the default realm."""
        return RgwMultisite().get_realm_from_daemon(daemon_name) if daemon_name else None

    def get_global_rateLimit(self, daemon_name: Optional[str] = None,
                             realm_name: Optional[str] = None):
        if daemon_name and realm_name is None:
            realm_name = self._realm_name_for_daemon(daemon_name)
        rate_limit_cmd = ['global', 'ratelimit', 'get']
        if realm_name:
            rate_limit_cmd += ['--rgw-realm', realm_name]
        try:
            exit_code, out, err = mgr.send_rgwadmin_command(rate_limit_cmd)
            if exit_code > 0:
                raise DashboardException(f'Unable to get rate limit: {err}',
                                         http_status_code=500, component='rgw')
            return out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def get_rateLimit(self, scope: str, name: str, daemon_name: Optional[str] = None,
                      realm_name: Optional[str] = None):
        if daemon_name and realm_name is None:
            realm_name = self._realm_name_for_daemon(daemon_name)
        rate_limit_cmd = ['ratelimit', 'get', '--ratelimit-scope', scope]
        if realm_name:
            rate_limit_cmd += ['--rgw-realm', realm_name]
        if scope == 'user':
            rate_limit_cmd.extend(['--uid', name])
        if scope == 'bucket':
            rate_limit_cmd.extend(['--bucket', name])
        try:
            exit_code, out, err = mgr.send_rgwadmin_command(rate_limit_cmd)
            if exit_code > 0:
                if "No such file or directory" in str(err):
                    return DEFAULT_USER_RATELIMIT
                raise DashboardException(f'Unable to get rate limit: {err}',
                                         http_status_code=500, component='rgw')
            return out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def set_rateLimit(self, scope: str, enabled: bool, name: str,
                      max_read_ops: int, max_write_ops: int,
                      max_read_bytes: int, max_write_bytes: int,
                      daemon_name: Optional[str] = None,
                      realm_name: Optional[str] = None):
        if daemon_name and realm_name is None:
            realm_name = self._realm_name_for_daemon(daemon_name)
        enabled = str(enabled)
        rgw_rate_limit_cmd = ['ratelimit', 'set', '--ratelimit-scope', scope,
                              '--max-read-ops', str(max_read_ops), '--max-write-ops',
                              str(max_write_ops), '--max-write-bytes', str(max_write_bytes),
                              '--max-read-bytes', str(max_read_bytes)]

        rgw_rate_limit_enable_cmd = ['ratelimit', 'enable' if enabled == 'True' else 'disable',
                                     '--ratelimit-scope', scope]
        if realm_name:
            rgw_rate_limit_cmd += ['--rgw-realm', realm_name]
            rgw_rate_limit_enable_cmd += ['--rgw-realm', realm_name]

        if scope == 'user':
            rgw_rate_limit_cmd.extend(['--uid', name])
            rgw_rate_limit_enable_cmd.extend(['--uid', name])

        if scope == 'bucket':
            rgw_rate_limit_cmd.extend(['--bucket', name])
            rgw_rate_limit_enable_cmd.extend(['--bucket', name])
        try:
            if enabled == 'True':
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_rate_limit_cmd)
                if exit_code > 0:
                    raise DashboardException(f'Unable to set rate limit: {err}',
                                             http_status_code=500, component='rgw')
            exit_code1, _, err = mgr.send_rgwadmin_command(rgw_rate_limit_enable_cmd)

            if exit_code1 > 0:
                raise DashboardException(f'Unable to enable rate limit: {err}',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')


class RgwMultisite:
    def migrate_to_multisite(self, realm_name: str, zonegroup_name: str, zone_name: str,
                             zonegroup_endpoints: str, zone_endpoints: str, username: str):
        rgw_realm_create_cmd = ['realm', 'create', '--rgw-realm', realm_name, '--default']
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_realm_create_cmd, False)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to create realm',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

        rgw_zonegroup_edit_cmd = ['zonegroup', 'rename', '--rgw-zonegroup', 'default',
                                  '--zonegroup-new-name', zonegroup_name]
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zonegroup_edit_cmd, False)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to rename zonegroup to {}'.format(zonegroup_name),  # noqa E501  #pylint: disable=line-too-long
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

        rgw_zone_edit_cmd = ['zone', 'rename', '--rgw-zone',
                             'default', '--zone-new-name', zone_name,
                             '--rgw-zonegroup', zonegroup_name]
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zone_edit_cmd, False)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to rename zone to {}'.format(zone_name),  # noqa E501 #pylint: disable=line-too-long
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

        rgw_zonegroup_modify_cmd = ['zonegroup', 'modify',
                                    '--rgw-realm', realm_name,
                                    '--rgw-zonegroup', zonegroup_name]
        if zonegroup_endpoints:
            rgw_zonegroup_modify_cmd.append('--endpoints')
            rgw_zonegroup_modify_cmd.append(zonegroup_endpoints)
        rgw_zonegroup_modify_cmd.append('--master')
        rgw_zonegroup_modify_cmd.append('--default')
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zonegroup_modify_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to modify zonegroup {}'.format(zonegroup_name),  # noqa E501  #pylint: disable=line-too-long
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

        rgw_zone_modify_cmd = ['zone', 'modify', '--rgw-realm', realm_name,
                               '--rgw-zonegroup', zonegroup_name,
                               '--rgw-zone', zone_name]
        if zone_endpoints:
            rgw_zone_modify_cmd.append('--endpoints')
            rgw_zone_modify_cmd.append(zone_endpoints)
        rgw_zone_modify_cmd.append('--master')
        rgw_zone_modify_cmd.append('--default')
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zone_modify_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to modify zone',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        self.update_period(realm_name=realm_name)

        try:
            user_details = self.create_system_user(username, zone_name)
            if user_details:
                keys = user_details['keys'][0]
                access_key = keys['access_key']
                secret_key = keys['secret_key']
                if access_key and secret_key:
                    self.modify_zone(zone_name=zone_name,
                                     zonegroup_name=zonegroup_name,
                                     default='true', master='true',
                                     endpoints=zone_endpoints,
                                     access_key=keys['access_key'],
                                     secret_key=keys['secret_key'])
                else:
                    raise DashboardException(msg='Access key or secret key is missing',
                                             http_status_code=500, component='rgw')
        except Exception as e:
            raise DashboardException(msg='Failed to modify zone or create system user: %s' % e,
                                     http_status_code=500, component='rgw')

        try:
            rgw_service_manager = RgwServiceManager()
            rgw_service_manager.restart_rgw_daemons_and_set_credentials()
        except Exception as e:
            raise DashboardException(msg='Failed to restart RGW daemon: %s' % e,
                                     http_status_code=500, component='rgw')

    def create_realm(self, realm_name: str, default: bool):
        rgw_realm_create_cmd = ['realm', 'create']
        cmd_create_realm_options = ['--rgw-realm', realm_name]
        if str_to_bool(default):
            cmd_create_realm_options.append('--default')
        rgw_realm_create_cmd += cmd_create_realm_options
        try:
            exit_code, _, _ = mgr.send_rgwadmin_command(rgw_realm_create_cmd)
            if exit_code > 0:
                raise DashboardException(msg='Unable to create realm',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def list_realms(self):
        rgw_realm_list = {}
        rgw_realm_list_cmd = ['realm', 'list']
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_realm_list_cmd)
            if exit_code > 0:
                raise DashboardException(msg='Unable to fetch realm list',
                                         http_status_code=500, component='rgw')
            rgw_realm_list = out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return rgw_realm_list

    def get_realm_period(self, realm_name: str):
        realm_period = {}
        rgw_realm_period_cmd = ['period', 'get', '--rgw-realm', realm_name]
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_realm_period_cmd)
            if exit_code > 0:
                raise DashboardException('Unable to get realm period',
                                         http_status_code=500, component='rgw')
            realm_period = out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return realm_period

    def get_realm(self, realm_name: str):
        realm_info = {}
        rgw_realm_info_cmd = ['realm', 'get', '--rgw-realm', realm_name]
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_realm_info_cmd)
            if exit_code > 0:
                raise DashboardException('Unable to get realm info',
                                         http_status_code=500, component='rgw')
            realm_info = out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return realm_info

    def get_all_realms_info(self):
        all_realms_info = {}
        realms_info = []
        rgw_realm_list = self.list_realms()
        if 'realms' in rgw_realm_list:
            if rgw_realm_list['realms'] != []:
                for rgw_realm in rgw_realm_list['realms']:
                    realm_info = self.get_realm(rgw_realm)
                    realms_info.append(realm_info)
                    all_realms_info['realms'] = realms_info  # type: ignore
            else:
                all_realms_info['realms'] = []  # type: ignore
        if 'default_info' in rgw_realm_list and rgw_realm_list['default_info'] != '':
            all_realms_info['default_realm'] = rgw_realm_list['default_info']  # type: ignore
        else:
            all_realms_info['default_realm'] = ''  # type: ignore
        return all_realms_info

    def edit_realm(self, realm_name: str, new_realm_name: str, default: str = ''):
        rgw_realm_edit_cmd = []
        if new_realm_name != realm_name:
            rgw_realm_edit_cmd = ['realm', 'rename', '--rgw-realm',
                                  realm_name, '--realm-new-name', new_realm_name]
            try:
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_realm_edit_cmd, False)
                if exit_code > 0:
                    raise DashboardException(e=err, msg='Unable to edit realm',
                                             http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')
        if default and str_to_bool(default):
            rgw_realm_edit_cmd = ['realm', 'default', '--rgw-realm', new_realm_name]
            try:
                exit_code, _, _ = mgr.send_rgwadmin_command(rgw_realm_edit_cmd, False)
                if exit_code > 0:
                    raise DashboardException(msg='Unable to set {} as default realm'.format(new_realm_name),  # noqa E501  #pylint: disable=line-too-long
                                             http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')

    def delete_realm(self, realm_name: str):
        rgw_delete_realm_cmd = ['realm', 'rm', '--rgw-realm', realm_name]
        try:
            exit_code, _, _ = mgr.send_rgwadmin_command(rgw_delete_realm_cmd)
            if exit_code > 0:
                raise DashboardException(msg='Unable to delete realm',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def create_zonegroup(self, realm_name: str, zonegroup_name: str,
                         default: bool, master: bool, endpoints: str):
        rgw_zonegroup_create_cmd = ['zonegroup', 'create']
        cmd_create_zonegroup_options = ['--rgw-zonegroup', zonegroup_name]
        if realm_name != 'null':
            cmd_create_zonegroup_options.append('--rgw-realm')
            cmd_create_zonegroup_options.append(realm_name)
        if str_to_bool(default):
            cmd_create_zonegroup_options.append('--default')
        if str_to_bool(master):
            cmd_create_zonegroup_options.append('--master')
        if endpoints:
            cmd_create_zonegroup_options.append('--endpoints')
            cmd_create_zonegroup_options.append(endpoints)
        rgw_zonegroup_create_cmd += cmd_create_zonegroup_options
        try:
            exit_code, out, err = mgr.send_rgwadmin_command(rgw_zonegroup_create_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to get realm info',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return out

    def list_zonegroups(self, realm_name: Optional[str] = None):
        rgw_zonegroup_list = {}
        rgw_zonegroup_list_cmd = ['zonegroup', 'list']
        if realm_name:
            rgw_zonegroup_list_cmd += ['--rgw-realm', realm_name]
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_zonegroup_list_cmd)
            if exit_code > 0:
                raise DashboardException(msg='Unable to fetch zonegroup list',
                                         http_status_code=500, component='rgw')
            rgw_zonegroup_list = out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return rgw_zonegroup_list

    def get_zonegroup(self, zonegroup_name: str, realm_name: Optional[str] = None):
        zonegroup_info = {}
        rgw_zonegroup_info_cmd = ['zonegroup', 'get', '--rgw-zonegroup', zonegroup_name]
        if realm_name:
            rgw_zonegroup_info_cmd += ['--rgw-realm', realm_name]
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_zonegroup_info_cmd)
            if exit_code > 0:
                raise DashboardException('Unable to get zonegroup info',
                                         http_status_code=500, component='rgw')
            zonegroup_info = out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return zonegroup_info

    def get_all_zonegroups_info(self):
        all_zonegroups_info = {}
        zonegroups_info = []
        rgw_zonegroup_list = self.list_zonegroups()
        if 'zonegroups' in rgw_zonegroup_list:
            if rgw_zonegroup_list['zonegroups'] != []:
                for rgw_zonegroup in rgw_zonegroup_list['zonegroups']:
                    zonegroup_info = self.get_zonegroup(rgw_zonegroup)
                    zonegroups_info.append(zonegroup_info)
                all_zonegroups_info['zonegroups'] = zonegroups_info  # type: ignore
            else:
                all_zonegroups_info['zonegroups'] = []  # type: ignore
        if 'default_info' in rgw_zonegroup_list and rgw_zonegroup_list['default_info'] != '':
            all_zonegroups_info['default_zonegroup'] = rgw_zonegroup_list['default_info']
        else:
            all_zonegroups_info['default_zonegroup'] = ''  # type: ignore
        return all_zonegroups_info

    def delete_zonegroup(self, zonegroup_name: str,
                         delete_pools: str, pools: List[str],
                         realm_name: Optional[str] = None):
        if not realm_name:
            realm_name = self.get_realm_from_zonegroup(zonegroup_name)
        if delete_pools == 'true':
            zonegroup_info = self.get_zonegroup(zonegroup_name, realm_name)
        rgw_delete_zonegroup_cmd = ['zonegroup', 'delete', '--rgw-zonegroup', zonegroup_name]
        if realm_name:
            rgw_delete_zonegroup_cmd += ['--rgw-realm', realm_name]
        try:
            exit_code, _, _ = mgr.send_rgwadmin_command(rgw_delete_zonegroup_cmd)
            if exit_code > 0:
                raise DashboardException(msg='Unable to delete zonegroup',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        self.update_period(realm_name=realm_name)
        if delete_pools == 'true':
            for zone in zonegroup_info['zones']:
                self.delete_zone(zone['name'], 'true', pools, realm_name=realm_name)

    def modify_zonegroup(self, realm_name: Optional[str], zonegroup_name: str, default: str,
                         master: str,
                         endpoints: str):

        rgw_zonegroup_modify_cmd = ['zonegroup', 'modify', '--rgw-zonegroup', zonegroup_name]
        if realm_name:
            rgw_zonegroup_modify_cmd += ['--rgw-realm', realm_name]
        if endpoints:
            rgw_zonegroup_modify_cmd.append('--endpoints')
            rgw_zonegroup_modify_cmd.append(endpoints)
        if master and str_to_bool(master):
            rgw_zonegroup_modify_cmd.append('--master')
        if default and str_to_bool(default):
            rgw_zonegroup_modify_cmd.append('--default')
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zonegroup_modify_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to modify zonegroup {}'.format(zonegroup_name),  # noqa E501  #pylint: disable=line-too-long
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        self.update_period(realm_name=realm_name)

    def add_or_remove_zone(self, zonegroup_name: str, zone_name: str, action: str,
                           realm_name: Optional[str] = None):
        if action == 'add':
            rgw_zonegroup_add_zone_cmd = ['zonegroup', 'add', '--rgw-zonegroup',
                                          zonegroup_name, '--rgw-zone', zone_name]
            if realm_name:
                rgw_zonegroup_add_zone_cmd += ['--rgw-realm', realm_name]
            try:
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_zonegroup_add_zone_cmd)
                if exit_code > 0:
                    raise DashboardException(e=err, msg='Unable to add zone {} to zonegroup {}'.format(zone_name, zonegroup_name),  # noqa E501  #pylint: disable=line-too-long
                                             http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')
            self.update_period(realm_name=realm_name)
        if action == 'remove':
            rgw_zonegroup_rm_zone_cmd = ['zonegroup', 'remove',
                                         '--rgw-zonegroup', zonegroup_name, '--rgw-zone', zone_name]
            if realm_name:
                rgw_zonegroup_rm_zone_cmd += ['--rgw-realm', realm_name]
            try:
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_zonegroup_rm_zone_cmd)
                if exit_code > 0:
                    raise DashboardException(e=err, msg='Unable to remove zone {} from zonegroup {}'.format(zone_name, zonegroup_name),  # noqa E501  #pylint: disable=line-too-long
                                             http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')
            self.update_period(realm_name=realm_name)

    def get_placement_targets_by_zonegroup(self, zonegroup_name: str,
                                           realm_name: Optional[str] = None):
        rgw_get_placement_cmd = ['zonegroup', 'placement',
                                 'list', '--rgw-zonegroup', zonegroup_name]
        if realm_name:
            rgw_get_placement_cmd += ['--rgw-realm', realm_name]
        try:
            exit_code, out, err = mgr.send_rgwadmin_command(rgw_get_placement_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to get placement targets',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return out

    def get_placement_by_placement_id(self, placement_id: str, zonegroup_name: str = ''):
        radosgw_get_placement_cmd = ['zonegroup', 'placement',
                                     'get', '--placement-id', placement_id]
        # Without an explicit zonegroup radosgw-admin falls back to the default
        # zonegroup, which is the wrong one for non-default zonegroups.
        if zonegroup_name:
            radosgw_get_placement_cmd += ['--rgw-zonegroup', zonegroup_name]
        try:
            exit_code, out, err = mgr.send_rgwadmin_command(radosgw_get_placement_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to get placement details by id',
                                         http_status_code=500, component='rgw')

        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return out

    # If realm list is empty, restart RGW daemons. Otherwise, update the period.
    def ensure_realm_and_sync_period(self, realm_name: Optional[str] = None,
                                     zonegroup_name: Optional[str] = None):
        rgw_realm_list = self.list_realms()
        if len(rgw_realm_list['realms']) < 1:
            rgw_service_manager = RgwServiceManager()
            rgw_service_manager.restart_rgw_daemons()
        else:
            if not realm_name and zonegroup_name:
                realm_name = self.get_realm_from_zonegroup(zonegroup_name)
            self.update_period(realm_name=realm_name)

    def modify_retain_head(self, tier_config: dict) -> List[str]:
        tier_config_items = []
        for key, value in tier_config.items():
            if isinstance(value, bool):
                value = str(value).lower()
            tier_config_items.append(f'{key}={value}')
        return tier_config_items

    def add_placement_targets(self, zonegroup_name: str, placement_targets: List[Dict],
                              realm_name: Optional[str] = None):
        rgw_add_placement_cmd = ['zonegroup', 'placement', 'add']
        STANDARD_STORAGE_CLASS = "STANDARD"
        CLOUD_S3_TIER_TYPES = ["cloud-s3", "cloud-s3-glacier"]

        for placement_target in placement_targets:  # pylint: disable=R1702
            cmd_add_placement_options = [
                '--rgw-zonegroup', zonegroup_name,
                '--placement-id', placement_target['placement_id']
            ]
            storage_class_name = placement_target.get('storage_class', None)
            tier_type = placement_target.get('tier_type', None)

            if tier_type in CLOUD_S3_TIER_TYPES and storage_class_name != STANDARD_STORAGE_CLASS:
                tier_config = placement_target.get('tier_config', {})
                if tier_config:
                    tier_config_items = self.modify_retain_head(tier_config)
                    tier_config_str = ','.join(tier_config_items)
                    cmd_add_placement_options += [
                        '--tier-type', tier_type,
                        '--tier-config', tier_config_str
                    ]

            if placement_target.get('tags') and storage_class_name != STANDARD_STORAGE_CLASS:
                cmd_add_placement_options += ['--tags', placement_target['tags']]

            storage_classes = (
                placement_target['storage_class'].split(",")
                if placement_target['storage_class']
                else []
            )
            rgw_add_placement_cmd += cmd_add_placement_options

            if not storage_classes:
                try:
                    exit_code, _, err = mgr.send_rgwadmin_command(rgw_add_placement_cmd)
                    if exit_code > 0:
                        raise DashboardException(
                            e=err,
                            msg=(
                                f'Unable to add placement target '
                                f'{placement_target["placement_id"]} '
                                f'to zonegroup {zonegroup_name}'
                            )
                        )
                except SubprocessError as error:
                    raise DashboardException(error, http_status_code=500, component='rgw')
                if tier_type in CLOUD_S3_TIER_TYPES:
                    self.ensure_realm_and_sync_period(
                        realm_name=realm_name, zonegroup_name=zonegroup_name)

            if storage_classes:
                for sc in storage_classes:
                    if sc == storage_class_name:
                        cmd_add_placement_options = ['--storage-class', sc]
                        try:
                            exit_code, _, err = mgr.send_rgwadmin_command(
                                rgw_add_placement_cmd + cmd_add_placement_options
                            )
                            if exit_code > 0:
                                raise DashboardException(
                                    e=err,
                                    msg=(
                                        f'Unable to add placement target '
                                        f'{placement_target["placement_id"]} '
                                        f'to zonegroup {zonegroup_name}'
                                    ),
                                    http_status_code=500,
                                    component='rgw'
                                )
                        except SubprocessError as error:
                            raise DashboardException(error, http_status_code=500, component='rgw')
                        if tier_type in CLOUD_S3_TIER_TYPES:
                            self.ensure_realm_and_sync_period(
                                realm_name=realm_name, zonegroup_name=zonegroup_name)

    def modify_placement_targets(self, zonegroup_name: str, placement_targets: List[Dict],
                                 realm_name: Optional[str] = None):
        rgw_add_placement_cmd = ['zonegroup', 'placement', 'modify']
        STANDARD_STORAGE_CLASS = "STANDARD"
        CLOUD_S3_TIER_TYPES = ["cloud-s3", "cloud-s3-glacier"]

        for placement_target in placement_targets:  # pylint: disable=R1702,line-too-long # noqa: E501
            cmd_add_placement_options = [
                '--rgw-zonegroup', zonegroup_name,
                '--placement-id', placement_target['placement_id']
            ]
            storage_class_name = placement_target.get('storage_class', None)
            tier_type = placement_target.get('tier_type', None)

            if tier_type in CLOUD_S3_TIER_TYPES and storage_class_name != STANDARD_STORAGE_CLASS:
                tier_config = placement_target.get('tier_config', {})
                if tier_config:
                    tier_config_items = self.modify_retain_head(tier_config)
                    tier_config_str = ','.join(tier_config_items)
                    cmd_add_placement_options += [
                        '--tier-type', tier_type, '--tier-config', tier_config_str
                    ]

            tier_config_rm = placement_target.get('tier_config_rm', {})
            if tier_config_rm:
                tier_config_rm_str = ','.join(
                    f"{key}={value}" for key, value in tier_config_rm.items()
                )
                cmd_add_placement_options += ['--tier-config-rm', tier_config_rm_str]

            if placement_target.get('tags') and storage_class_name != STANDARD_STORAGE_CLASS:
                cmd_add_placement_options += ['--tags', placement_target['tags']]

            storage_classes = (
                placement_target['storage_class'].split(",")
                if placement_target['storage_class']
                else []
            )
            rgw_add_placement_cmd += cmd_add_placement_options

            if not storage_classes:
                try:
                    exit_code, _, err = mgr.send_rgwadmin_command(rgw_add_placement_cmd)
                    if exit_code > 0:
                        raise DashboardException(
                            e=err,
                            msg=(
                                f'Unable to add placement target '
                                f'{placement_target["placement_id"]} '
                                f'to zonegroup {zonegroup_name}'
                            )
                        )
                except SubprocessError as error:
                    raise DashboardException(error, http_status_code=500, component='rgw')
                if tier_type in CLOUD_S3_TIER_TYPES:
                    self.ensure_realm_and_sync_period(
                        realm_name=realm_name, zonegroup_name=zonegroup_name)

            if storage_classes:
                for sc in storage_classes:
                    if sc == storage_class_name:
                        cmd_add_placement_options = ['--storage-class', sc]
                        try:
                            exit_code, _, err = mgr.send_rgwadmin_command(
                                rgw_add_placement_cmd + cmd_add_placement_options
                            )
                            if exit_code > 0:
                                raise DashboardException(
                                    e=err,
                                    msg=(
                                        f'Unable to add placement target '
                                        f'{placement_target["placement_id"]} '
                                        f'to zonegroup {zonegroup_name}'
                                    ),
                                    http_status_code=500,
                                    component='rgw'
                                )
                        except SubprocessError as error:
                            raise DashboardException(error, http_status_code=500, component='rgw')
                        if tier_type in CLOUD_S3_TIER_TYPES:
                            self.ensure_realm_and_sync_period(
                                realm_name=realm_name, zonegroup_name=zonegroup_name)

    def get_realm_from_zone(self, zone_name: Optional[str] = None) -> Optional[str]:
        """
        Extract realm_name for a given zone_name if available.
        Returns None only when the zone does not belong to any realm; a failure to
        query the realms is raised so that callers never skip a required period commit.
        """
        if not zone_name:
            return None
        try:
            daemons = _get_daemons()
            for daemon in daemons.values():
                if getattr(daemon, 'zone_name', None) == zone_name:
                    realm_name = getattr(daemon, 'realm_name', None)
                    if realm_name:
                        return realm_name
        except (NoRgwDaemonsException, KeyError, AttributeError):
            pass

        realms_info = self.get_all_realms_info()
        for realm in realms_info.get('realms', []):
            r_name = realm.get('name') if isinstance(realm, dict) else None
            if not r_name:
                continue
            period = self.get_realm_period(r_name)
            for zg in period.get('period_map', {}).get('zonegroups', []):
                for z in zg.get('zones', []):
                    if z.get('name') == zone_name or z.get('id') == zone_name:
                        return r_name
        return None

    def get_realm_from_zonegroup(self, zonegroup_name: Optional[str] = None) -> Optional[str]:
        """
        Extract realm_name for a given zonegroup_name if it belongs to a realm.
        The zonegroup is looked up within each realm's own scope, as the same name can
        exist in several realms. Returns None only for a zonegroup that belongs to no
        realm. Lookup failures are raised, and so is an ambiguous name, so that callers
        never act on (or commit the period of) the wrong realm.
        """
        if not zonegroup_name:
            return None
        matches = []
        for realm_name in self.list_realms().get('realms', []):
            realm_id = (self.get_realm(realm_name) or {}).get('id')
            zonegroups = self.list_zonegroups(realm_name=realm_name).get('zonegroups', [])
            if zonegroup_name not in zonegroups:
                continue
            zonegroup = self.get_zonegroup(zonegroup_name, realm_name) or {}
            if realm_id and zonegroup.get('realm_id') == realm_id:
                matches.append(realm_name)
        if len(matches) > 1:
            raise DashboardException(
                msg='Zonegroup {} exists in several realms ({}); please specify the realm'.format(
                    zonegroup_name, ', '.join(matches)),
                http_status_code=400, component='rgw')
        return matches[0] if matches else None

    def delete_placement_targets(self, placement_id: str, storage_class: str,
                                 zone_name: str = '', realm_name: str = '',
                                 zonegroup_name: str = ''):
        if not realm_name and zonegroup_name:
            realm_name = self.get_realm_from_zonegroup(zonegroup_name) or ''
        if not realm_name and zone_name:
            realm_name = self.get_realm_from_zone(zone_name) or ''

        # Delete from zone first if zone_name is provided
        if zone_name:
            rgw_zone_delete_cmd = ['zone', 'placement', 'rm', '--rgw-zone', zone_name,
                                   '--placement-id', placement_id,
                                   '--storage-class', storage_class]

            try:
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_zone_delete_cmd)
                if exit_code > 0:
                    raise DashboardException(
                        e=err,
                        msg=(f'Unable to delete placement {placement_id} '
                             f'with storage-class {storage_class} from zone {zone_name}'),
                        http_status_code=500,
                        component='rgw'
                    )
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')

        # Delete from zonegroup. Without an explicit zonegroup radosgw-admin falls
        # back to the default zonegroup, which is the wrong one for non-default ones.
        rgw_zonegroup_delete_cmd = ['zonegroup', 'placement', 'rm',
                                    '--placement-id', placement_id,
                                    '--storage-class', storage_class]
        if zonegroup_name:
            rgw_zonegroup_delete_cmd += ['--rgw-zonegroup', zonegroup_name]
        if realm_name:
            rgw_zonegroup_delete_cmd += ['--rgw-realm', realm_name]

        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zonegroup_delete_cmd)
            if exit_code > 0:
                raise DashboardException(
                    e=err,
                    msg=(f'Unable to delete placement {placement_id} '
                         f'with storage-class {storage_class}'),
                    http_status_code=500,
                    component='rgw'
                )
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

        self.ensure_realm_and_sync_period(
            realm_name=realm_name, zonegroup_name=zonegroup_name)

    # pylint: disable=W0102
    def edit_zonegroup(self, realm_name: Optional[str], zonegroup_name: str,
                       new_zonegroup_name: str,
                       default: str = '', master: str = '', endpoints: str = '',
                       add_zones: List[str] = [], remove_zones: List[str] = [],
                       placement_targets: List[Dict[str, str]] = []):
        if not realm_name:
            realm_name = self.get_realm_from_zonegroup(zonegroup_name)
        # The form always submits default=true for an already-default zonegroup
        # (disabled control, getRawValue), so only act on a real transition.
        # Validate before changing anything: the default zone must belong to the default
        # zonegroup, otherwise the period commit (and every later radosgw-admin call)
        # fails with "zonegroup ... does not contain zone id".
        default_zone_id = None
        if (default and str_to_bool(default)
                and not self.is_default_zonegroup(zonegroup_name, realm_name)):
            default_zone_id = self.get_zone_id_for_default(
                zonegroup_name, realm_name, exclude_zones=remove_zones)
            if not default_zone_id:
                raise DashboardException(
                    msg='Zonegroup {} cannot be made the default zonegroup of this cluster '
                        'because none of its zones exist on it'.format(zonegroup_name),
                    http_status_code=400, component='rgw')
        rgw_zonegroup_edit_cmd = []
        if new_zonegroup_name != zonegroup_name:
            rgw_zonegroup_edit_cmd = ['zonegroup', 'rename', '--rgw-zonegroup', zonegroup_name,
                                      '--zonegroup-new-name', new_zonegroup_name]
            if realm_name:
                rgw_zonegroup_edit_cmd += ['--rgw-realm', realm_name]
            try:
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_zonegroup_edit_cmd, False)
                if exit_code > 0:
                    raise DashboardException(e=err, msg='Unable to rename zonegroup to {}'.format(new_zonegroup_name),  # noqa E501  #pylint: disable=line-too-long
                                             http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')
            self.update_period(realm_name=realm_name)
        if default_zone_id:
            # Set the default zone first, so the period commit done by modify_zonegroup
            # runs with a default zone that is part of the new default zonegroup.
            # Remember the previous default zone to restore it if the transition fails,
            # otherwise the realm is left with a default zone outside its default zonegroup.
            previous_zone_id = self._get_default_zone_id()
            self.set_zone_as_default(default_zone_id, new_zonegroup_name)
            try:
                self.modify_zonegroup(realm_name, new_zonegroup_name, default, master, endpoints)
            except (DashboardException, SubprocessError):
                self._restore_default_zone(previous_zone_id, default_zone_id,
                                           new_zonegroup_name)
                raise
        else:
            self.modify_zonegroup(realm_name, new_zonegroup_name, default, master, endpoints)
        if add_zones:
            for zone_name in add_zones:
                self.add_or_remove_zone(new_zonegroup_name, zone_name, 'add', realm_name)
        if remove_zones:
            for zone_name in remove_zones:
                self.add_or_remove_zone(new_zonegroup_name, zone_name, 'remove', realm_name)
        existing_placement_targets = self.get_placement_targets_by_zonegroup(new_zonegroup_name,
                                                                             realm_name)
        existing_placement_targets_ids = [pt['key'] for pt in existing_placement_targets]
        if placement_targets:
            for pt in placement_targets:
                if pt['placement_id'] in existing_placement_targets_ids:
                    self.modify_placement_targets(new_zonegroup_name, placement_targets, realm_name)
                else:
                    self.add_placement_targets(new_zonegroup_name, placement_targets, realm_name)

    def is_default_zonegroup(self, zonegroup_name: str,
                             realm_name: Optional[str] = None) -> bool:
        zonegroup_id = (self.get_zonegroup(zonegroup_name, realm_name) or {}).get('id')
        zonegroup_list = self.list_zonegroups(realm_name=realm_name)
        default_id = (zonegroup_list.get('default_info')
                      if isinstance(zonegroup_list, dict) else None)
        return bool(zonegroup_id) and zonegroup_id == default_id

    def get_zone_id_for_default(self, zonegroup_name: str,
                                realm_name: Optional[str] = None,
                                exclude_zones: Optional[List[str]] = None) -> Optional[str]:
        """
        A default zone can only exist in the default zonegroup, so when a zonegroup
        becomes the default one, one of its zones must become the default zone too.
        Only zones stored on this cluster can be made default, so this returns the
        master zone if it is local (the usual case on a primary cluster), otherwise
        any other local zone of the zonegroup (e.g. on a secondary cluster).
        Zones listed in exclude_zones (e.g. being removed in the same edit) are ignored.
        Returns None when the zonegroup has no remaining zone on this cluster.
        """
        zonegroup = self.get_zonegroup(zonegroup_name, realm_name) or {}
        local_zones = self.list_zones()
        local_zones = local_zones.get('zones', []) if isinstance(local_zones, dict) else []
        zonegroup_local_zones = [zone for zone in zonegroup.get('zones', [])
                                 if zone.get('name') in local_zones
                                 and (not exclude_zones
                                      or (zone.get('name') not in exclude_zones
                                          and zone.get('id') not in exclude_zones))]
        for zone in zonegroup_local_zones:
            if zone.get('id') == zonegroup.get('master_zone'):
                return zone['id']
        return zonegroup_local_zones[0].get('id') if zonegroup_local_zones else None

    def _get_default_zone_id(self) -> Optional[str]:
        try:
            zones = self.list_zones()
        except (DashboardException, SubprocessError) as error:
            logger.warning('Unable to determine the current default zone: %s', error)
            return None
        return zones.get('default_info') if isinstance(zones, dict) else None

    def _restore_default_zone(self, previous_zone_id: Optional[str], new_zone_id: str,
                              zonegroup_name: str):
        if not previous_zone_id or previous_zone_id == new_zone_id:
            return
        try:
            self.set_zone_as_default(previous_zone_id, zonegroup_name)
        except (DashboardException, SubprocessError) as error:
            logger.error('Unable to restore default zone %s after failing to make '
                         'zonegroup %s the default: %s', previous_zone_id, zonegroup_name, error)

    def set_zone_as_default(self, zone_id: str, zonegroup_name: str):
        rgw_zone_default_cmd = ['zone', 'default', '--zone-id', zone_id]
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zone_default_cmd, False)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to set a zone of zonegroup {} as default'.format(zonegroup_name),  # noqa E501  #pylint: disable=line-too-long
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def _get_master_site_args(self, realm_name: Optional[str]) -> List[str]:
        """
        ``period update --commit`` runs as the local site that radosgw-admin picks
        from the realm's default zone/zonegroup. After changing a default that site
        can be a non-master zone (the commit is then pushed over REST to the master
        and may be denied) or a zonegroup that does not contain the default zone
        ("zonegroup ... does not contain zone id"). Pin the realm's master zone,
        when it exists on this cluster, so the commit is always applied locally.
        Resolves the master site from current local zonegroup configuration rather
        than the previous period to reflect recent membership and role changes.
        Returns no args when it cannot be resolved, keeping radosgw-admin's default.
        """
        if not realm_name:
            return []
        try:
            realm = self.get_realm(realm_name)
            realm_id = realm.get('id') if isinstance(realm, dict) else None
            if not realm_id:
                return []
            local_zones = self.list_zones()
            local_zones = local_zones.get('zones', []) if isinstance(local_zones, dict) else []
            local_zonegroups = self.list_zonegroups(realm_name=realm_name)
            local_zonegroups = (local_zonegroups.get('zonegroups', [])
                                if isinstance(local_zonegroups, dict) else [])
            candidate_zonegroups = []
            for zg_name in local_zonegroups:
                try:
                    zonegroup = self.get_zonegroup(zg_name, realm_name)
                    # 'zonegroup list' is not scoped to the realm, so only keep the
                    # zonegroups that really belong to it; a master zone of another
                    # realm would make the commit run as the wrong site.
                    if isinstance(zonegroup, dict) and zonegroup.get('realm_id') == realm_id:
                        candidate_zonegroups.append(zonegroup)
                except (DashboardException, SubprocessError):
                    continue

            # Prioritize master zonegroups if marked
            candidate_zonegroups.sort(
                key=lambda zg: str_to_bool(zg.get('is_master', False)),
                reverse=True
            )

            for zonegroup in candidate_zonegroups:
                master_zone_id = zonegroup.get('master_zone')
                if not master_zone_id:
                    continue
                for zone in zonegroup.get('zones', []):
                    if (zone.get('id') == master_zone_id
                            and zone.get('name') in local_zones):
                        return ['--rgw-zone', zone['name'],
                                '--rgw-zonegroup', zonegroup.get('name', '')]
        except (DashboardException, SubprocessError) as error:
            logger.warning('Unable to resolve master zone for realm %s: %s', realm_name, error)
        return []

    def update_period(self, realm_name=None, realm_id=None):
        rgw_update_period_cmd = ['period', 'update', '--commit']
        if realm_name:
            rgw_update_period_cmd.append('--rgw-realm')
            rgw_update_period_cmd.append(realm_name)
            rgw_update_period_cmd += self._get_master_site_args(realm_name)
        if realm_id:
            rgw_update_period_cmd.append('--realm-id')
            rgw_update_period_cmd.append(realm_id)
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_update_period_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to update period',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def create_zone(self, zone_name, zonegroup_name, default, master, endpoints, access_key,
                    secret_key, tier_type: Optional[str] = None, sync_from: Optional[str] = None,
                    sync_from_all: Optional[str] = None, realm_name: Optional[str] = None):
        rgw_zone_create_cmd = ['zone', 'create']
        cmd_create_zone_options = ['--rgw-zone', zone_name]
        if zonegroup_name != 'null':
            cmd_create_zone_options.append('--rgw-zonegroup')
            cmd_create_zone_options.append(zonegroup_name)
        if realm_name:
            cmd_create_zone_options.extend(['--rgw-realm', realm_name])
        if str_to_bool(default):
            cmd_create_zone_options.append('--default')
        if str_to_bool(master):
            cmd_create_zone_options.append('--master')
        if endpoints != 'null':
            cmd_create_zone_options.append('--endpoints')
            cmd_create_zone_options.append(endpoints)
        if access_key is not None:
            cmd_create_zone_options.append('--access-key')
            cmd_create_zone_options.append(access_key)
        if secret_key is not None:
            cmd_create_zone_options.append('--secret')
            cmd_create_zone_options.append(secret_key)
        if tier_type:
            cmd_create_zone_options.append('--tier-type')
            cmd_create_zone_options.append(tier_type)
        if sync_from is not None:
            cmd_create_zone_options.append('--sync-from')
            cmd_create_zone_options.append(sync_from)
        if sync_from_all not in (None, ''):
            cmd_create_zone_options.append('--sync-from-all')
            cmd_create_zone_options.append(str(sync_from_all).lower())
        rgw_zone_create_cmd += cmd_create_zone_options
        try:
            exit_code, out, err = mgr.send_rgwadmin_command(rgw_zone_create_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to create zone',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

        self.update_period(realm_name=realm_name)
        return out

    def parse_secrets(self, user, data):
        for key in data.get('keys', []):
            if key.get('user') == user:
                access_key = key.get('access_key')
                secret_key = key.get('secret_key')
                return access_key, secret_key
        return '', ''

    def modify_zone(self, zone_name: str, zonegroup_name: str, default: str, master: str,
                    endpoints: str, access_key: str, secret_key: str,
                    tier_type: Optional[str] = None, sync_from: Optional[str] = None,
                    sync_from_rm: Optional[str] = None, sync_from_all: Optional[str] = None,
                    realm_name: Optional[str] = None):
        rgw_zone_modify_cmd = ['zone', 'modify', '--rgw-zonegroup',
                               zonegroup_name, '--rgw-zone', zone_name]
        if realm_name:
            rgw_zone_modify_cmd += ['--rgw-realm', realm_name]
        if endpoints:
            rgw_zone_modify_cmd.append('--endpoints')
            rgw_zone_modify_cmd.append(endpoints)
        if default and str_to_bool(default):
            rgw_zone_modify_cmd.append('--default')
        if master and str_to_bool(master):
            rgw_zone_modify_cmd.append('--master')
        if access_key is not None:
            rgw_zone_modify_cmd.append('--access-key')
            rgw_zone_modify_cmd.append(access_key)
        if secret_key is not None:
            rgw_zone_modify_cmd.append('--secret')
            rgw_zone_modify_cmd.append(secret_key)
        # None means "no change"; an empty string resets to the default sync module.
        if tier_type is not None:
            rgw_zone_modify_cmd.append('--tier-type')
            rgw_zone_modify_cmd.append(tier_type)
        if sync_from_all not in (None, ''):
            rgw_zone_modify_cmd.append('--sync-from-all')
            rgw_zone_modify_cmd.append(str(sync_from_all).lower())
        if sync_from_rm:
            rgw_zone_modify_cmd.extend(['--sync-from-rm', sync_from_rm])
        if sync_from is not None:
            rgw_zone_modify_cmd.extend(['--sync-from', sync_from])
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zone_modify_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to modify zone',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        self.update_period(realm_name=realm_name)

    def add_placement_targets_storage_class_zone(self, zone_name: str, placement_target: str,
                                                 data_pool: str, index_pool: str,
                                                 data_extra_pool: str, storage_class: str,
                                                 data_pool_class: str, compression: str,
                                                 realm_name: Optional[str],
                                                 zonegroup_name: str = ''):
        rgw_zone_add_placement_cmd = ['zone', 'placement', 'add', '--rgw-zone', zone_name,
                                      '--placement-id', placement_target,
                                      '--data-pool', data_pool,
                                      '--index-pool', index_pool,
                                      '--data-extra-pool', data_extra_pool,
                                      '--storage-class', storage_class,
                                      '--data-pool', data_pool_class]
        # radosgw-admin validates the placement target against a zonegroup and
        # falls back to the default one when none is given. Zonegroup names are
        # scoped by realm, so pass the realm along as well.
        if realm_name:
            rgw_zone_add_placement_cmd += ['--rgw-realm', realm_name]
        if zonegroup_name:
            rgw_zone_add_placement_cmd += ['--rgw-zonegroup', zonegroup_name]

        if compression:
            rgw_zone_add_placement_cmd.extend(['--compression', compression])

        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zone_add_placement_cmd)
            if exit_code > 0:
                raise DashboardException(
                    e=err,
                    msg='Unable to add placement target {} to \
                        zone {}'.format(placement_target, zone_name),
                    http_status_code=500,
                    component='rgw'
                )
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        self.update_period(realm_name=realm_name)

    def add_storage_class_zone(self, zone_name: str, placement_target: str, storage_class: str,
                               data_pool: str, compression: str, zonegroup_name: str = ''):
        rgw_zone_add_storage_class_cmd = ['zone', 'placement', 'add', '--rgw-zone', zone_name,
                                          '--placement-id', placement_target,
                                          '--storage-class', storage_class,
                                          '--data-pool', data_pool]
        # radosgw-admin validates the storage class against a zonegroup and
        # falls back to the default one when none is given.
        if zonegroup_name:
            rgw_zone_add_storage_class_cmd += ['--rgw-zonegroup', zonegroup_name]
        if compression:
            rgw_zone_add_storage_class_cmd.extend(['--compression', compression])
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_zone_add_storage_class_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg='Unable to add storage class {} to zone {}'.format(storage_class, zone_name),  # noqa E501 #pylint: disable=line-too-long
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def edit_storage_class_zone(self, zone_name: str, placement_target: str, storage_class: str,
                                data_pool: str, compression: str, zonegroup_name: str = ''):
        edit_placement_target_cmd = ['zone', 'placement', 'modify', '--rgw-zone', zone_name,
                                     '--placement-id', placement_target,
                                     '--storage-class', storage_class,
                                     '--data-pool', data_pool]
        if zonegroup_name:
            edit_placement_target_cmd += ['--rgw-zonegroup', zonegroup_name]
        if compression:
            edit_placement_target_cmd.extend(['--compression', compression])
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(edit_placement_target_cmd)
            if exit_code > 0:
                raise DashboardException(e=err, msg=f'Unable to modify storage class \
                                         {storage_class} to zone {zone_name}',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def edit_zone(self, zone_name: str, new_zone_name: str, zonegroup_name: str, default: str = '',
                  master: str = '', endpoints: str = '', access_key: str = '', secret_key: str = '',
                  placement_target: str = '', data_pool: str = '', index_pool: str = '',
                  data_extra_pool: str = '', storage_class: str = '', data_pool_class: str = '',
                  compression: str = '', tier_type: Optional[str] = None, sync_from: str = '',
                  sync_from_rm: str = '', sync_from_all: str = '',
                  realm_name: Optional[str] = None):
        if new_zone_name != zone_name:
            rgw_zone_rename_cmd = ['zone', 'rename', '--rgw-zone',
                                   zone_name, '--zone-new-name', new_zone_name]
            if realm_name:
                rgw_zone_rename_cmd += ['--rgw-realm', realm_name]
            try:
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_zone_rename_cmd, False)
                if exit_code > 0:
                    raise DashboardException(
                        e=err, msg='Unable to rename zone to {}'.format(new_zone_name),
                        http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')
            self.update_period(realm_name=realm_name)
        self.modify_zone(new_zone_name, zonegroup_name, default, master, endpoints, access_key,
                         secret_key, tier_type, sync_from, sync_from_rm, sync_from_all,
                         realm_name)

        if placement_target:
            self.add_placement_targets_storage_class_zone(
                new_zone_name, placement_target,
                data_pool, index_pool,
                data_extra_pool, storage_class,
                data_pool_class, compression,
                realm_name, zonegroup_name)

    def list_zones(self):
        rgw_zone_list = {}
        rgw_zone_list_cmd = ['zone', 'list']
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_zone_list_cmd)
            if exit_code > 0:
                raise DashboardException(msg='Unable to fetch zone list',
                                         http_status_code=500, component='rgw')
            rgw_zone_list = out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return rgw_zone_list

    def get_zone(self, zone_name: str):
        zone_info = {}
        rgw_zone_info_cmd = ['zone', 'get', '--rgw-zone', zone_name]
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_zone_info_cmd)
            if exit_code > 0:
                raise DashboardException('Unable to get zone info',
                                         http_status_code=500, component='rgw')
            zone_info = out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return zone_info

    def get_all_zones_info(self):
        all_zones_info = {}
        zones_info = []
        rgw_zone_list = self.list_zones()
        if 'zones' in rgw_zone_list:
            if rgw_zone_list['zones'] != []:
                for rgw_zone in rgw_zone_list['zones']:
                    zone_info = self.get_zone(rgw_zone)
                    zones_info.append(zone_info)
                    all_zones_info['zones'] = zones_info  # type: ignore
            else:
                all_zones_info['zones'] = []
        if 'default_info' in rgw_zone_list and rgw_zone_list['default_info'] != '':
            all_zones_info['default_zone'] = rgw_zone_list['default_info']  # type: ignore
        else:
            all_zones_info['default_zone'] = ''  # type: ignore
        return all_zones_info

    def delete_zone(self, zone_name: str, delete_pools: str, pools: List[str],
                    zonegroup_name: str = '', realm_name: Optional[str] = None):
        rgw_remove_zone_from_zonegroup_cmd = ['zonegroup', 'remove', '--rgw-zonegroup',
                                              zonegroup_name, '--rgw-zone', zone_name]
        rgw_delete_zone_cmd = ['zone', 'delete', '--rgw-zone', zone_name]
        if realm_name:
            rgw_remove_zone_from_zonegroup_cmd += ['--rgw-realm', realm_name]
            rgw_delete_zone_cmd += ['--rgw-realm', realm_name]
        if zonegroup_name:
            try:
                exit_code, _, _ = mgr.send_rgwadmin_command(rgw_remove_zone_from_zonegroup_cmd)
                if exit_code > 0:
                    raise DashboardException(msg='Unable to remove zone from zonegroup',
                                             http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')
            self.update_period(realm_name=realm_name)
        try:
            exit_code, _, _ = mgr.send_rgwadmin_command(rgw_delete_zone_cmd)
            if exit_code > 0:
                raise DashboardException(msg='Unable to delete zone',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        self.update_period(realm_name=realm_name)
        if delete_pools == 'true':
            self.delete_pools(pools)

    def delete_pools(self, pools):
        for pool in pools:
            if mgr.rados.pool_exists(pool):
                mgr.rados.delete_pool(pool)

    def create_system_user(self, userName: str, zoneName: str):
        rgw_user_create_cmd = ['user', 'create', '--uid', userName,
                               '--display-name', userName, '--rgw-zone', zoneName, '--system']
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_user_create_cmd)
            if exit_code > 0:
                raise DashboardException(msg='Unable to create system user',
                                         http_status_code=500, component='rgw')
            return out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def get_user_list(self, zoneName=None, realmName=None):
        user_list = []
        rgw_user_list_cmd = ['user', 'list']
        if zoneName:
            rgw_user_list_cmd.extend(['--rgw-zone', zoneName])
        if realmName:
            rgw_user_list_cmd.extend(['--rgw-realm', realmName])
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_user_list_cmd)
            if exit_code > 0:
                raise DashboardException('Unable to get user list',
                                         http_status_code=500, component='rgw')
            user_list = out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return user_list

    def get_realm_from_daemon(self, daemon_name: Optional[str] = None) -> Optional[str]:
        """Extract realm_name from daemon if daemon_name is provided."""
        if not daemon_name:
            return None
        try:
            daemons = _get_daemons()
            return daemons[daemon_name].realm_name
        except (KeyError, AttributeError):
            # If daemon not found or has no realm_name, return None
            return None

    def get_zonegroup_from_daemon(self, daemon_name: Optional[str] = None) -> Optional[str]:
        """Extract zonegroup_name from daemon if daemon_name is provided."""
        if not daemon_name:
            return None
        try:
            daemons = _get_daemons()
            return daemons[daemon_name].zonegroup_name
        except (KeyError, AttributeError):
            # If daemon not found or has no zonegroup_name, return None
            return None

    def _add_realm_zonegroup_args(
            self, cmd: List[str], daemon_name: Optional[str] = None,
            explicit_zonegroup: str = '') -> None:
        """
        Add --rgw-realm and --rgw-zonegroup arguments to a radosgw-admin command.

        Args:
            cmd: The command list to append arguments to
            daemon_name: The daemon name to extract realm/zonegroup from
            explicit_zonegroup: If provided, use this instead of daemon's zonegroup
        """
        realm_name = self.get_realm_from_daemon(daemon_name)
        if realm_name:
            cmd += ['--rgw-realm', realm_name]

        if explicit_zonegroup:
            zonegroup_name: Optional[str] = explicit_zonegroup
        else:
            zonegroup_name = self.get_zonegroup_from_daemon(daemon_name)
        if zonegroup_name:
            cmd += ['--rgw-zonegroup', zonegroup_name]

    def get_multisite_status(self):
        is_multisite_configured = True
        rgw_realm_list = self.list_realms()
        rgw_zonegroup_list = self.list_zonegroups()
        rgw_zone_list = self.list_zones()
        if len(rgw_realm_list['realms']) < 1 and len(rgw_zonegroup_list['zonegroups']) <= 1 \
                and len(rgw_zone_list['zones']) <= 1:
            is_multisite_configured = False
        return is_multisite_configured

    def get_multisite_sync_status(self, daemon_name: Optional[str] = None):
        rgw_multisite_sync_status_cmd = ['sync', 'status']
        if daemon_name is not None:
            if not daemon_name:
                raise DashboardException('daemon_name must not be empty',
                                         http_status_code=400, component='rgw')
            daemon = _get_daemons().get(daemon_name)
            if daemon is None:
                raise DashboardException(f'RGW daemon {daemon_name!r} not found',
                                         http_status_code=404, component='rgw')
            if daemon.realm_name:
                rgw_multisite_sync_status_cmd.extend(['--rgw-realm', daemon.realm_name])
        try:
            exit_code, out, _ = mgr.send_rgwadmin_command(rgw_multisite_sync_status_cmd, False)
            if exit_code > 0:
                raise DashboardException('Unable to get sync status',
                                         http_status_code=500, component='rgw')
            if out:
                return self.process_data(out)
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        return {}

    def process_data(self, data):
        primary_zone_data, metadata_sync_data = self.extract_metadata_and_primary_zone_data(data)
        replica_zones_info = []
        if metadata_sync_data != {}:
            datasync_info = self.extract_datasync_info(data)
            replica_zones_info = [self.extract_replica_zone_data(item) for item in datasync_info]

        replica_zones_info_object = {
            'metadataSyncInfo': metadata_sync_data,
            'dataSyncInfo': replica_zones_info,
            'primaryZoneData': primary_zone_data
        }

        return replica_zones_info_object

    def extract_metadata_and_primary_zone_data(self, data):
        primary_zone_info, metadata_sync_infoormation = self.extract_zones_data(data)

        primary_zone_tree = primary_zone_info.split('\n') if primary_zone_info else []
        realm = self.get_primary_zonedata(primary_zone_tree[0])
        zonegroup = self.get_primary_zonedata(primary_zone_tree[1])
        zone = self.get_primary_zonedata(primary_zone_tree[2])

        primary_zone_data = [realm, zonegroup, zone]
        zonegroup_info = self.get_zonegroup(zonegroup)
        metadata_sync_data = {}
        if len(zonegroup_info['zones']) > 1:
            metadata_sync_data = self.extract_metadata_sync_data(metadata_sync_infoormation)

        return primary_zone_data, metadata_sync_data

    def extract_zones_data(self, data):
        result = data
        primary_zone_info = result.split('metadata sync')[0] if 'metadata sync' in result else None
        metadata_sync_infoormation = result.split('metadata sync')[1] if 'metadata sync' in result else None  # noqa E501  #pylint: disable=line-too-long
        return primary_zone_info, metadata_sync_infoormation

    def extract_metadata_sync_data(self, metadata_sync_infoormation):
        metadata_sync_info = metadata_sync_infoormation.split('data sync source')[0].strip() if 'data sync source' in metadata_sync_infoormation else None  # noqa E501  #pylint: disable=line-too-long

        if metadata_sync_info == 'no sync (zone is master)':
            return metadata_sync_info

        metadata_sync_data = {}
        metadata_sync_info_array = metadata_sync_info.split('\n') if metadata_sync_info else []
        metadata_sync_data['syncstatus'] = metadata_sync_info_array[0].strip() if len(metadata_sync_info_array) > 0 else None  # noqa E501  #pylint: disable=line-too-long

        for item in metadata_sync_info_array:
            self.extract_metadata_sync_info(metadata_sync_data, item)

        metadata_sync_data['fullSyncStatus'] = metadata_sync_info_array
        return metadata_sync_data

    def extract_metadata_sync_info(self, metadata_sync_data, item):
        if 'oldest incremental change not applied:' in item:
            metadata_sync_data['timestamp'] = item.split('applied:')[1].split()[0].strip()

    def extract_datasync_info(self, data):
        metadata_sync_infoormation = data.split('metadata sync')[1] if 'metadata sync' in data else None  # noqa E501  #pylint: disable=line-too-long
        if 'data sync source' in metadata_sync_infoormation:
            datasync_info = metadata_sync_infoormation.split('data sync source')[1].split('source:')
            return datasync_info
        return []

    def extract_replica_zone_data(self, datasync_item):
        replica_zone_data = {}
        datasync_info_array = datasync_item.split('\n')
        replica_zone_name = self.get_primary_zonedata(datasync_info_array[0])
        replica_zone_data['name'] = replica_zone_name.strip()
        replica_zone_data['syncstatus'] = datasync_info_array[1].strip()
        replica_zone_data['fullSyncStatus'] = datasync_info_array
        for item in datasync_info_array:
            self.extract_metadata_sync_info(replica_zone_data, item)
        return replica_zone_data

    def get_primary_zonedata(self, data):
        regex = r'\(([^)]+)\)'
        match = re.search(regex, data)

        if match and match.group(1):
            return match.group(1)

        return ''

    def get_sync_policy(self, bucket_name: str = '',
                        zonegroup_name: str = '',
                        daemon_name: Optional[str] = None):
        rgw_sync_policy_cmd = ['sync', 'policy', 'get']
        if bucket_name:
            rgw_sync_policy_cmd += ['--bucket', bucket_name]
        # Use daemon's realm and zonegroup when daemon_name is provided
        realm_name = self.get_realm_from_daemon(daemon_name)
        if realm_name:
            rgw_sync_policy_cmd += ['--rgw-realm', realm_name]
        # Using daemon's zonegroup if no explicit zonegroup provided
        target_zonegroup = zonegroup_name or self.get_zonegroup_from_daemon(daemon_name)
        if target_zonegroup:
            rgw_sync_policy_cmd += ['--rgw-zonegroup', target_zonegroup]
        try:
            exit_code, out, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
            if exit_code > 0:
                raise DashboardException(f'Unable to get sync policy: {err}',
                                         http_status_code=500, component='rgw')
            return out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def get_sync_policy_group(self, group_id: str, bucket_name: str = '',
                              zonegroup_name: str = '', daemon_name: Optional[str] = None):
        rgw_sync_policy_cmd = ['sync', 'group', 'get', '--group-id', group_id]
        if bucket_name:
            rgw_sync_policy_cmd += ['--bucket', bucket_name]
        self._add_realm_zonegroup_args(rgw_sync_policy_cmd, daemon_name, zonegroup_name)
        try:
            exit_code, out, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
            if exit_code > 0:
                raise DashboardException(f'Unable to get sync policy group: {err}',
                                         http_status_code=500, component='rgw')
            return out
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')

    def create_sync_policy_group(self, group_id: str, status: str, bucket_name: str = '',
                                 update_period=False, daemon_name: Optional[str] = None):
        rgw_sync_policy_cmd = ['sync', 'group', 'create', '--group-id', group_id,
                               '--status', SyncStatus[status].value]
        if bucket_name:
            rgw_sync_policy_cmd += ['--bucket', bucket_name]
        self._add_realm_zonegroup_args(rgw_sync_policy_cmd, daemon_name)
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
            if exit_code > 0:
                raise DashboardException(f'Unable to create sync policy group: {err}',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        if not bucket_name and update_period:
            realm_name = self.get_realm_from_daemon(daemon_name)
            self.update_period(realm_name=realm_name)

    def update_sync_policy_group(self, group_id: str, status: str, bucket_name: str = '',
                                 update_period=False, daemon_name: Optional[str] = None):
        rgw_sync_policy_cmd = ['sync', 'group', 'modify', '--group-id', group_id,
                               '--status', SyncStatus[status].value]
        if bucket_name:
            rgw_sync_policy_cmd += ['--bucket', bucket_name]
        self._add_realm_zonegroup_args(rgw_sync_policy_cmd, daemon_name)
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
            if exit_code > 0:
                raise DashboardException(f'Unable to update sync policy group: {err}',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        if not bucket_name and update_period:
            realm_name = self.get_realm_from_daemon(daemon_name)
            self.update_period(realm_name=realm_name)

    def remove_sync_policy_group(self, group_id: str, bucket_name='',
                                 update_period=False,
                                 daemon_name: Optional[str] = None):
        rgw_sync_policy_cmd = ['sync', 'group', 'remove', '--group-id', group_id]
        if bucket_name:
            rgw_sync_policy_cmd += ['--bucket', bucket_name]
        self._add_realm_zonegroup_args(rgw_sync_policy_cmd, daemon_name)
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
            if exit_code > 0:
                raise DashboardException(f'Unable to remove sync policy group: {err}',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        if not bucket_name and update_period:
            realm_name = self.get_realm_from_daemon(daemon_name)
            self.update_period(realm_name=realm_name)

    def create_sync_flow(self, group_id: str, flow_id: str, flow_type: str,
                         zones: Optional[Dict[str, List]] = None, bucket_name: str = '',
                         source_zone: Optional[str] = None,
                         destination_zone: Optional[str] = None,
                         update_period=False, daemon_name: Optional[str] = None):
        rgw_sync_policy_cmd = ['sync', 'group', 'flow', 'create', '--group-id', group_id,
                               '--flow-id', flow_id, '--flow-type', SyncFlowTypes[flow_type].value]

        if bucket_name:
            rgw_sync_policy_cmd += ['--bucket', bucket_name]
        self._add_realm_zonegroup_args(rgw_sync_policy_cmd, daemon_name)

        if SyncFlowTypes[flow_type].value == 'directional':

            if source_zone is not None:
                rgw_sync_policy_cmd += ['--source-zone', source_zone]

            if destination_zone is not None:
                rgw_sync_policy_cmd += ['--dest-zone', destination_zone]

            logger.info("Creating directional flow! %s", rgw_sync_policy_cmd)
            try:
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
                if exit_code > 0:
                    raise DashboardException(f'Unable to create sync flow: {err}',
                                             http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')

        else:
            if zones is not None and (zones['added'] or zones['removed']):
                if len(zones['added']) > 0:
                    rgw_sync_policy_cmd += ['--zones', ','.join(zones['added'])]

                    logger.info("Creating symmetrical flow! %s", rgw_sync_policy_cmd)
                    try:
                        exit_code, _, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
                        if exit_code > 0:
                            raise DashboardException(f'Unable to create sync flow: {err}',
                                                     http_status_code=500, component='rgw')
                    except SubprocessError as error:
                        raise DashboardException(error, http_status_code=500, component='rgw')

                if len(zones['removed']) > 0:
                    self.remove_sync_flow(
                        group_id, flow_id, flow_type, source_zone,
                        destination_zone, zones['removed'], bucket_name,
                        daemon_name=daemon_name)
        if not bucket_name and update_period:
            realm_name = self.get_realm_from_daemon(daemon_name)
            self.update_period(realm_name=realm_name)

    def remove_sync_flow(self, group_id: str, flow_id: str, flow_type: str,
                         source_zone='', destination_zone='',
                         zones: Optional[List[str]] = None, bucket_name: str = '',
                         update_period=False, daemon_name: Optional[str] = None):
        rgw_sync_policy_cmd = ['sync', 'group', 'flow', 'remove', '--group-id', group_id,
                               '--flow-id', flow_id, '--flow-type', SyncFlowTypes[flow_type].value]

        if SyncFlowTypes[flow_type].value == 'directional':
            rgw_sync_policy_cmd += ['--source-zone', source_zone, '--dest-zone', destination_zone]
        else:
            if zones:
                rgw_sync_policy_cmd += ['--zones', ','.join(zones)]

        if bucket_name:
            rgw_sync_policy_cmd += ['--bucket', bucket_name]
        self._add_realm_zonegroup_args(rgw_sync_policy_cmd, daemon_name)

        logger.info("Removing sync flow! %s", rgw_sync_policy_cmd)
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
            if exit_code > 0:
                raise DashboardException(f'Unable to remove sync flow: {err}',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        if not bucket_name and update_period:
            realm_name = self.get_realm_from_daemon(daemon_name)
            self.update_period(realm_name=realm_name)

    def create_sync_pipe(self, group_id: str, pipe_id: str,
                         source_zones: Dict[str, Any],
                         destination_zones: Dict[str, Any],
                         source_bucket: str = '',
                         destination_bucket: str = '',
                         bucket_name: str = '',
                         update_period=False,
                         user: str = '', mode: str = '', daemon_name: Optional[str] = None):

        if source_zones['added'] or destination_zones['added']:
            rgw_sync_policy_cmd = ['sync', 'group', 'pipe', 'create',
                                   '--group-id', group_id, '--pipe-id', pipe_id]

            if bucket_name:
                rgw_sync_policy_cmd += ['--bucket', bucket_name]
            self._add_realm_zonegroup_args(rgw_sync_policy_cmd, daemon_name)

            rgw_sync_policy_cmd += ['--source-bucket', source_bucket]

            rgw_sync_policy_cmd += ['--dest-bucket', destination_bucket]

            if source_zones['added']:
                rgw_sync_policy_cmd += ['--source-zones', ','.join(source_zones['added'])]

            if destination_zones['added']:
                rgw_sync_policy_cmd += ['--dest-zones', ','.join(destination_zones['added'])]

            if user:
                rgw_sync_policy_cmd += ['--uid', user]

            if mode:
                rgw_sync_policy_cmd += ['--mode', mode]

            logger.info("Creating sync pipe!")
            try:
                exit_code, _, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
                if exit_code > 0:
                    raise DashboardException(f'Unable to create sync pipe: {err}',
                                             http_status_code=500, component='rgw')
            except SubprocessError as error:
                raise DashboardException(error, http_status_code=500, component='rgw')
            if not bucket_name and update_period:
                realm_name = self.get_realm_from_daemon(daemon_name)
                self.update_period(realm_name=realm_name)

        if ((source_zones['removed'] and '*' not in source_zones['added'])
                or (destination_zones['removed'] and '*' not in destination_zones['added'])):
            self.remove_sync_pipe(group_id, pipe_id, source_zones['removed'],
                                  destination_zones['removed'],
                                  bucket_name, True, daemon_name=daemon_name)

    def remove_sync_pipe(self, group_id: str, pipe_id: str,
                         source_zones: Optional[List[str]] = None,
                         destination_zones: Optional[List[str]] = None,
                         bucket_name: str = '',
                         update_period=False, daemon_name: Optional[str] = None):
        rgw_sync_policy_cmd = ['sync', 'group', 'pipe', 'remove',
                               '--group-id', group_id, '--pipe-id', pipe_id]

        if bucket_name:
            rgw_sync_policy_cmd += ['--bucket', bucket_name]
        self._add_realm_zonegroup_args(rgw_sync_policy_cmd, daemon_name)

        if source_zones:
            rgw_sync_policy_cmd += ['--source-zones', ','.join(source_zones)]

        if destination_zones:
            rgw_sync_policy_cmd += ['--dest-zones', ','.join(destination_zones)]

        logger.info("Removing sync pipe! %s", rgw_sync_policy_cmd)
        try:
            exit_code, _, err = mgr.send_rgwadmin_command(rgw_sync_policy_cmd)
            if exit_code > 0:
                raise DashboardException(f'Unable to remove sync pipe: {err}',
                                         http_status_code=500, component='rgw')
        except SubprocessError as error:
            raise DashboardException(error, http_status_code=500, component='rgw')
        if not bucket_name and update_period:
            realm_name = self.get_realm_from_daemon(daemon_name)
            self.update_period(realm_name=realm_name)

    def create_dashboard_admin_sync_group(self, zonegroup_name: str = '',
                                          daemon_name: Optional[str] = None):
        realm_name = self.get_realm_from_daemon(daemon_name)
        zonegroup_info = self.get_zonegroup(zonegroup_name, realm_name=realm_name)
        zone_names = []
        for zones in zonegroup_info['zones']:
            zone_names.append(zones['name'])

        # create a sync policy group with status allowed
        self.create_sync_policy_group(_SYNC_GROUP_ID, SyncStatus.allowed.value,
                                      daemon_name=daemon_name)
        # create a sync flow with source and destination zones
        self.create_sync_flow(_SYNC_GROUP_ID, _SYNC_FLOW_ID,
                              SyncFlowTypes.symmetrical.value,
                              zones={'added': zone_names, 'removed': []},
                              daemon_name=daemon_name)
        # create a sync pipe with source and destination zones
        self.create_sync_pipe(_SYNC_GROUP_ID, _SYNC_PIPE_ID,
                              source_zones={'added': '*', 'removed': []},
                              destination_zones={'added': '*', 'removed': []}, source_bucket='*',
                              destination_bucket='*', daemon_name=daemon_name)
        # period update --commit
        self.update_period(realm_name=realm_name)

    @staticmethod
    def _is_not_found_sync_policy_error(error: DashboardException) -> bool:
        message = str(error).lower()
        not_found_markers = ['not found', 'no such', 'does not exist']
        return any(marker in message for marker in not_found_markers)

    def remove_dashboard_admin_sync_group(self, zonegroup_name: str = '',
                                          daemon_name: Optional[str] = None):
        if not self.policy_group_exists(_SYNC_GROUP_ID, zonegroup_name,
                                        daemon_name=daemon_name):
            return

        try:
            self.remove_sync_pipe(_SYNC_GROUP_ID, _SYNC_PIPE_ID,
                                  daemon_name=daemon_name)
        except DashboardException as error:
            if not self._is_not_found_sync_policy_error(error):
                raise

        try:
            self.remove_sync_flow(_SYNC_GROUP_ID, _SYNC_FLOW_ID,
                                  SyncFlowTypes.symmetrical.value,
                                  daemon_name=daemon_name)
        except DashboardException as error:
            if not self._is_not_found_sync_policy_error(error):
                raise

        self.remove_sync_policy_group(_SYNC_GROUP_ID, update_period=True,
                                      daemon_name=daemon_name)

    def policy_group_exists(self, group_name: str, zonegroup_name: str,
                            daemon_name: Optional[str] = None):
        try:
            _ = self.get_sync_policy_group(
                group_id=group_name, zonegroup_name=zonegroup_name,
                daemon_name=daemon_name)
            return True
        except DashboardException:
            return False


class RgwTopicmanagement:

    @staticmethod
    def push_endpoint_password(push_endpoint: str) -> str:
        parsed = urlparse(push_endpoint)
        if parsed.username and parsed.password:
            netloc = f"{parsed.username}: ****@{parsed.hostname}"
            if parsed.port:
                netloc += f": {parsed.port}"
            parsed = parsed._replace(netloc=netloc)
            return urlunparse(parsed)
        return push_endpoint

    def list_topics(self):
        try:
            list_cmd = ['metadata', 'list', 'topic']
            exit_code, topic_keys, _ = mgr.send_rgwadmin_command(list_cmd)

            if exit_code > 0:
                raise DashboardException(
                    'Unable to fetch topic list',
                    http_status_code=500,
                    component='rgw'
                )

            topics_info = []

            for key in topic_keys:
                get_cmd = ['metadata', 'get', f'topic:{key}']
                exit_code, topic_info, _ = mgr.send_rgwadmin_command(get_cmd)

                if exit_code == 0 and 'data' in topic_info:
                    data = topic_info['data']
                    modified_data = data.copy()
                    modified_data['key'] = key
                    push_endpoint = data.get('dest', {}).get('push_endpoint')
                    if push_endpoint:
                        modified_data.setdefault('dest', {})
                        modified_data['dest']['push_endpoint'] = self.push_endpoint_password(
                            push_endpoint
                        )

                    topics_info.append(modified_data)

            return topics_info

        except SubprocessError as error:
            raise DashboardException(str(error), http_status_code=500, component='rgw')

    def get_topic(self, key):
        rgw_topic_info_cmd = ['metadata', 'get', f'topic:{key}']
        try:
            exit_code, topic_info, _ = mgr.send_rgwadmin_command(rgw_topic_info_cmd)
            if exit_code > 0:
                raise DashboardException(
                    'Unable to get topic info',
                    http_status_code=500,
                    component='rgw'
                )

            topic_info = topic_info.get('data', {})
            topic_info['key'] = key
            push_endpoint = topic_info.get('dest', {}).get('push_endpoint')
            if push_endpoint:
                topic_info.setdefault('dest', {})
                topic_info['dest']['push_endpoint'] = self.push_endpoint_password(push_endpoint)

            return topic_info
        except SubprocessError as error:
            raise DashboardException(str(error), http_status_code=500, component='rgw')

    def delete_topic(self, key: str):
        rgw_delete_metadata_cmd = ['metadata', 'rm', f'topic:{key}']
        try:
            exit_code, _, _ = mgr.send_rgwadmin_command(rgw_delete_metadata_cmd)
            if exit_code > 0:
                raise DashboardException(
                    msg=f'Unable to remove metadata for topic: {key}',
                    http_status_code=500,
                    component='rgw'
                )

            return {
                "status": "success",
                "message": f"Metadata for topic '{key}' removed successfully."
            }

        except SubprocessError as error:
            raise DashboardException(str(error), http_status_code=500, component='rgw')
