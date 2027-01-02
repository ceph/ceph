# -*- coding: utf-8 -*-

import base64
import ipaddress
import json
import logging
import tempfile
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import cherrypy
import requests

from .. import mgr
from ..exceptions import DashboardException, UserDoesNotExist
from ..security import Scope
from ..services.access_control import ADMIN_ROLE
from ..services.auth import AuthManager, JwtManager
from ..services.multicluster_config import ClusterConfig, MultiClusterConfig
from ..services.orchestrator import OrchClient
from ..settings import Settings
from ..tools import configure_cors
from . import APIDoc, APIRouter, CreatePermission, DeletePermission, Endpoint, \
    EndpointDoc, ReadPermission, RESTController, UIRouter, UpdatePermission
from ._version import APIVersion

logger = logging.getLogger(__name__)


@APIRouter('/multi-cluster', Scope.CONFIG_OPT)
@APIDoc('Multi-cluster Management API', 'Multi-cluster')
# pylint: disable=R0904
class MultiCluster(RESTController):
    # Serializes deletions: the cleanup shared by the connections to one cluster depends
    # on whether another connection remains, which concurrent requests would misjudge.
    _delete_lock = threading.Lock()
    # Seconds before a request to a remote cluster is given up, so that an unreachable
    # remote cannot hold _delete_lock (or any request) indefinitely.
    _PROXY_TIMEOUT = 30

    def _proxy(self, method, base_url, path, params=None, payload=None, verify=False,
               token=None, cert=None):
        if not base_url.endswith('/'):
            base_url = base_url + '/'

        try:
            if token:
                headers = {
                    'Accept': 'application/vnd.ceph.api.v1.0+json',
                    'Authorization': 'Bearer ' + token,
                }
            else:
                headers = {
                    'Accept': 'application/vnd.ceph.api.v1.0+json',
                    'Content-Type': 'application/json',
                }
            cert_file_path = verify
            if verify:
                with tempfile.NamedTemporaryFile(delete=False) as cert_file:
                    cert_file.write(cert.encode('utf-8'))
                    cert_file_path = cert_file.name
            response = requests.request(method, base_url + path, params=params,
                                        json=payload, verify=cert_file_path,
                                        headers=headers, timeout=self._PROXY_TIMEOUT)
        except Exception as e:
            raise DashboardException(
                "Could not reach {}, {}".format(base_url+path, e),
                http_status_code=404,
                component='dashboard')

        try:
            content = json.loads(response.content, strict=False)
        except json.JSONDecodeError as e:
            raise DashboardException(
                "Error parsing Dashboard API response: {}".format(e.msg),
                component='dashboard')
        return content

    def _wants_per_user_shapes(self) -> bool:
        """
        Whether the client asks for API 2.0 (one entry per connection, i.e. per cluster and
        user) instead of API 1.0 (one entry per cluster). A single path serves both, as the
        endpoint framework cannot route two versions of one path to different handlers.
        """
        client_version = self.get_client_version()
        if APIVersion(1, 0).supports(client_version):  # type: ignore
            return False
        if APIVersion(2, 0).supports(client_version):  # type: ignore
            return True
        raise cherrypy.HTTPError(
            415, f"Incorrect version: endpoint is '1.0' or '2.0', "
                 f"client requested '{client_version!s}'")

    @Endpoint('POST')
    @CreatePermission
    @EndpointDoc("Authenticate to a remote cluster")
    def auth(self, url: str, cluster_alias: str, username: str,
             password=None, hub_url=None, ssl_verify=False, ssl_certificate=None):
        try:
            hub_fsid = mgr.get('config')['fsid']
        except KeyError:
            hub_fsid = ''

        if password:
            payload = {
                'username': username,
                'password': password
            }
            cluster_token = self.check_cluster_connection(url, payload, username,
                                                          ssl_verify, ssl_certificate,
                                                          'connect')

            cors_endpoints_string = self.get_cors_endpoints_string(hub_url)

            self._proxy('PUT', url, 'ui-api/multi-cluster/set_cors_endpoint',
                        payload={'url': cors_endpoints_string}, token=cluster_token,
                        verify=ssl_verify, cert=ssl_certificate)

            fsid = self._proxy('GET', url, 'api/health/get_cluster_fsid', token=cluster_token,
                               verify=ssl_verify, cert=ssl_certificate)

            managed_by_clusters_content = self._proxy('GET', url,
                                                      'api/settings/MANAGED_BY_CLUSTERS',
                                                      token=cluster_token,
                                                      verify=ssl_verify, cert=ssl_certificate)

            managed_by_clusters_config = managed_by_clusters_content['value']

            if managed_by_clusters_config is not None:
                managed_by_clusters_config.append({'url': hub_url, 'fsid': hub_fsid})

            self._proxy('PUT', url, 'api/settings/MANAGED_BY_CLUSTERS',
                        payload={'value': managed_by_clusters_config}, token=cluster_token,
                        verify=ssl_verify, cert=ssl_certificate)

            # add prometheus targets
            prometheus_url = self._proxy('GET', url, 'api/multi-cluster/get_prometheus_api_url',
                                         token=cluster_token, verify=ssl_verify,
                                         cert=ssl_certificate)
            logger.info('prometheus_url: %s', prometheus_url)
            prometheus_access_info = self._proxy('GET', url,
                                                 'ui-api/multi-cluster/get_prometheus_access_info',  # noqa E501 #pylint: disable=line-too-long
                                                 token=cluster_token, verify=ssl_verify,
                                                 cert=ssl_certificate)

            _set_prometheus_targets(prometheus_url)

            self.set_multi_cluster_config(fsid, username, url, cluster_alias,
                                          cluster_token, prometheus_url, ssl_verify,
                                          ssl_certificate, prometheus_access_info, hub_url)
            return True
        return False

    def get_cors_endpoints_string(self, hub_url):
        parsed_url = urlparse(hub_url)
        hostname = parsed_url.hostname
        cors_endpoints_set = set()
        cors_endpoints_set.add(hub_url)

        orch = OrchClient.instance()
        inventory_hosts = [host.to_json() for host in orch.hosts.list()]

        for host in inventory_hosts:
            host_addr = host['addr']
            host_ip_url = hub_url.replace(hostname, host_addr)
            host_hostname_url = hub_url.replace(hostname, host['hostname'])

            cors_endpoints_set.add(host_ip_url)
            cors_endpoints_set.add(host_hostname_url)

        cors_endpoints_string = ", ".join(cors_endpoints_set)
        return cors_endpoints_string

    def check_cluster_connection(self, url, payload, username, ssl_verify, ssl_certificate,
                                 action, cluster_token=None):
        try:
            hub_cluster_version = mgr.version.split('ceph version ')[1]
            multi_cluster_content = self._proxy('GET', url, 'api/multi-cluster/get_config',
                                                verify=ssl_verify, cert=ssl_certificate)
            if 'status' in multi_cluster_content and multi_cluster_content['status'] == '404 Not Found':   # noqa E501 #pylint: disable=line-too-long
                raise DashboardException(msg=f'The ceph cluster you are attempting to connect \
                                         to does not support the multi-cluster feature. \
                                         Please ensure that the cluster you are connecting \
                                         to is upgraded to { hub_cluster_version } to enable the \
                                         multi-cluster functionality.',
                                         code='invalid_version', component='multi-cluster')
            content = self._proxy('POST', url, 'api/auth', payload=payload,
                                  verify=ssl_verify, cert=ssl_certificate)
            if 'token' not in content:
                raise DashboardException(msg=content['detail'], code='invalid_credentials',
                                         component='multi-cluster')

            user_content = self._proxy('GET', url, f'api/user/{username}',
                                       token=content['token'], verify=ssl_verify,
                                       cert=ssl_certificate)

            if 'status' in user_content and user_content['status'] == '403 Forbidden':
                raise DashboardException(msg='User is not an administrator',
                                         code='invalid_permission', component='multi-cluster')
            if 'roles' in user_content and 'administrator' not in user_content['roles']:
                raise DashboardException(msg='User is not an administrator',
                                         code='invalid_permission', component='multi-cluster')

        except Exception as e:
            if '[Errno 111] Connection refused' in str(e):
                raise DashboardException(msg='Connection refused',
                                         code='connection_refused', component='multi-cluster')
            raise DashboardException(msg=str(e), code='connection_failed',
                                     component='multi-cluster')

        cluster_token = content['token']

        if cluster_token:
            self.check_connection_errors(url, cluster_token, ssl_verify, ssl_certificate, action)
        return cluster_token

    def check_connection_errors(self, url, cluster_token, ssl_verify, ssl_certificate, action):
        managed_by_clusters_content = self._proxy('GET', url, 'api/settings/MANAGED_BY_CLUSTERS',
                                                  token=cluster_token, verify=ssl_verify,
                                                  cert=ssl_certificate)

        managed_by_clusters_config = managed_by_clusters_content['value']

        if len(managed_by_clusters_config) > 1 and action == 'connect':
            raise DashboardException(msg='Cluster is already managed by another cluster',
                                     code='cluster_managed_by_another_cluster',
                                     component='multi-cluster')

        self.check_security_config(url, cluster_token, ssl_verify, ssl_certificate)

    def check_security_config(self, url, cluster_token, ssl_verify, ssl_certificate):
        remote_security_cfg = self._proxy('GET', url,
                                          'api/multi-cluster/security_config',
                                          token=cluster_token, verify=ssl_verify,
                                          cert=ssl_certificate)
        local_security_cfg = self._get_security_config()

        if remote_security_cfg and local_security_cfg:
            remote_security_enabled = remote_security_cfg['security_enabled']
            local_security_enabled = local_security_cfg['security_enabled']

            def raise_mismatch_exception(config_name, local_enabled):
                enabled_on = "local" if local_enabled else "remote"
                disabled_on = "remote" if local_enabled else "local"
                raise DashboardException(
                    msg=f'{config_name} is enabled on the {enabled_on} cluster, but not on the {disabled_on} cluster. '  # noqa E501 #pylint: disable=line-too-long
                        f'Both clusters should either have {config_name} enabled or disabled.',
                    code=f'{config_name.lower()}_mismatch', component='multi-cluster'
                )

            if remote_security_enabled != local_security_enabled:
                raise_mismatch_exception('Security', local_security_enabled)

    @staticmethod
    def _is_prometheus_access_info(value: Any) -> bool:
        """A remote that cannot answer (e.g. no cephadm) returns an error document instead."""
        return isinstance(value, dict) and {'user', 'password', 'certificate'} <= value.keys()

    def set_multi_cluster_config(self, fsid, username, url, cluster_alias, token,
                                 prometheus_url=None, ssl_verify=False, ssl_certificate=None,
                                 prometheus_access_info=None, hub_url=None):
        config = MultiClusterConfig.load()
        config.set_hub_url(hub_url)
        if config.find_by_name(fsid, username) is None:
            # A remote without Prometheus (e.g. no cephadm orchestrator) answers with an error
            # instead of the values: storing it would make the record invalid, and the
            # connection would be dropped when the configuration is loaded.
            if not isinstance(prometheus_url, str):
                prometheus_url = ''
            if not self._is_prometheus_access_info(prometheus_access_info):
                prometheus_access_info = None
            config.save_cluster(ClusterConfig(
                name=fsid, url=url, user=username, cluster_alias=cluster_alias, token=token,
                prometheus_url=prometheus_url, ssl_verify=ssl_verify,
                ssl_certificate=ssl_certificate or '',
                prometheus_access_info=prometheus_access_info))

    @staticmethod
    def _is_hub_administrator() -> bool:
        try:
            user = AuthManager.get_user(JwtManager.get_username())
        except UserDoesNotExist:
            return False
        return ADMIN_ROLE in user.roles

    @staticmethod
    def _to_response(config: MultiClusterConfig,
                     reveal_token_for: Optional[Tuple[str, str, str]] = None) -> Dict[str, Any]:
        """
        The only way to return the configuration to API clients: it never
        includes credentials, but for the token of ``reveal_token_for``.
        """
        # the browser does not send an Origin header on same-origin GET requests
        default_hub_url = cherrypy.request.headers.get('Origin') or cherrypy.request.base
        return config.to_dict(JwtManager.get_username() or '', default_hub_url,
                              reveal_token_for)

    @staticmethod
    def _to_v1_response(response: Dict[str, Any]) -> Dict[str, Any]:
        # API 1.0 has no 'current_name': it identified the current cluster by URL and user
        return {key: value for key, value in response.items() if key != 'current_name'}

    @staticmethod
    def _with_cluster_name(multicluster_config: MultiClusterConfig,
                           config: Dict[str, Any]) -> Dict[str, Any]:
        """API 1.0 identified the cluster to select by its URL and user: find its name."""
        url, user = config.get('url'), config.get('user')
        if config.get('name') or not isinstance(url, str) or not isinstance(user, str):
            return config  # complete, or rejected as invalid by the caller
        stored = multicluster_config.find(url, user)
        return {**config, 'name': stored.name if stored else MultiClusterConfig.local_fsid()}

    @Endpoint('PUT', version=None)
    @UpdatePermission
    def set_config(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """API 2.0 needs the cluster name and returns current_name, API 1.0 does not."""
        per_user = self._wants_per_user_shapes()
        multicluster_config = MultiClusterConfig.load()
        if not per_user:
            config = self._with_cluster_name(multicluster_config, config)
        if not all(isinstance(config.get(key), str) and config[key]
                   for key in ('name', 'url', 'user')):
            raise DashboardException('The cluster to select must be identified by its name, '
                                     'url and user', http_status_code=400,
                                     component='multi-cluster')
        name, url, user = config['name'], config['url'], config['user']
        # Only the local cluster or a stored connection, with its stored URL, can be selected:
        # the browser sends the selected cluster's token to the selected URL.
        stored = multicluster_config.find_by_name(name, user)
        if stored is not None:
            valid = url.rstrip('/') == stored.url.rstrip('/')
        else:
            default_hub_url = cherrypy.request.headers.get('Origin') or cherrypy.request.base
            hub_url = multicluster_config.hub_url or default_hub_url
            valid = (name == MultiClusterConfig.local_fsid()
                     and user == (JwtManager.get_username() or '')
                     and url.rstrip('/') == hub_url.rstrip('/'))
        if not valid:
            raise DashboardException('The cluster to select is not a known connection',
                                     http_status_code=400, component='multi-cluster')
        # The token of a remote cluster is the one of an administrator of that cluster: the
        # browser only gets it, and the selection is only shared, with an administrator here.
        if stored is not None and not self._is_hub_administrator():
            raise DashboardException('Only an administrator can select a remote cluster',
                                     http_status_code=403, component='multi-cluster')
        multicluster_config.select(name, url, user)
        # The browser talks directly to the selected cluster, so it needs the
        # token of that cluster (and only that one: the URL and user may be shared
        # with the connection to another cluster).
        response = self._to_response(
            multicluster_config,
            reveal_token_for=(config['name'], config['url'], config['user']))
        return response if per_user else self._to_v1_response(response)

    @Endpoint('PUT')
    @UpdatePermission
    def reconnect_cluster(self, url: str, username=None, password=None,
                          ssl_verify=False, ssl_certificate=None, name: Optional[str] = None):
        multicluster_config = MultiClusterConfig.load()
        if name:
            cluster = multicluster_config.find_by_name(name, username)
        else:
            # several connections may share a URL and user: do not pick one of them
            candidates = [c for c in multicluster_config.clusters
                          if c.url == url and c.user == username]
            if len(candidates) > 1:
                raise DashboardException(
                    msg='Several clusters match the URL and user: the cluster name is required',
                    http_status_code=400, component='multi-cluster')
            cluster = candidates[0] if candidates else None
        if password:
            # The token is stored in the identified connection: it must be issued by its URL.
            if cluster and url.rstrip('/') != cluster.url.rstrip('/'):
                raise DashboardException(
                    msg='The URL does not match the one of the cluster to reconnect',
                    http_status_code=400, component='multi-cluster')
            payload = {
                'username': username,
                'password': password
            }
            cluster_token = self.check_cluster_connection(url, payload, username,
                                                          ssl_verify, ssl_certificate,
                                                          'reconnect')
        else:
            # Tokens are not sent to the browser, so reconnecting without a
            # password uses the one stored on the server.
            if cluster is None or not cluster.token:
                raise DashboardException(msg='A password is required to reconnect the cluster',
                                         code='invalid_credentials', component='multi-cluster')
            cluster_token = cluster.token
            # The stored token must only be sent where it was issued: the URL and the TLS
            # settings of the request are not trusted, the stored connection's are used.
            url = cluster.url
            ssl_verify = cluster.ssl_verify
            ssl_certificate = cluster.ssl_certificate
            self.check_connection_errors(url, cluster_token, ssl_verify, ssl_certificate,
                                         'reconnect')

        prometheus_url = self._proxy('GET', url, 'api/multi-cluster/get_prometheus_api_url',
                                     token=cluster_token, verify=ssl_verify,
                                     cert=ssl_certificate)
        prometheus_access_info = self._proxy('GET', url,
                                             'ui-api/multi-cluster/get_prometheus_access_info',  # noqa E501 #pylint: disable=line-too-long
                                             token=cluster_token, verify=ssl_verify,
                                             cert=ssl_certificate)

        # A remote without Prometheus (e.g. no cephadm orchestrator) answers with an error
        # instead of the values: storing it would make the record invalid, and the
        # connection would be dropped when the configuration is loaded.
        has_prometheus = (isinstance(prometheus_url, str) and bool(prometheus_url)
                          and self._is_prometheus_access_info(prometheus_access_info))
        if not has_prometheus:
            prometheus_url = ''
            prometheus_access_info = None

        if cluster:
            if cluster.prometheus_url:
                _remove_prometheus_targets(cluster.prometheus_url)
                time.sleep(5)
            # The remote calls above are slow: the cluster may have been deleted meanwhile.
            # Check it still exists, with the lock of the deletions, before restoring anything.
            with self._delete_lock:
                multicluster_config = MultiClusterConfig.load()
                current = multicluster_config.find_by_name(cluster.name, cluster.user)
                if current is None:
                    raise DashboardException(
                        msg='The cluster was removed while it was being reconnected',
                        http_status_code=404, component='multi-cluster')
                current.token = cluster_token
                current.ssl_verify = ssl_verify
                current.ssl_certificate = ssl_certificate
                current.prometheus_access_info = prometheus_access_info
                current.prometheus_url = prometheus_url
                if has_prometheus:
                    _set_prometheus_targets(prometheus_url)
                multicluster_config.save_cluster(current)
        return True

    @Endpoint('PUT')
    @UpdatePermission
    def edit_cluster(self, name, url, cluster_alias, username, verify=False,
                     ssl_certificate=None) -> Dict[str, Any]:
        multicluster_config = MultiClusterConfig.load()
        cluster = multicluster_config.find_by_name(name, username)
        if cluster:
            if url.rstrip('/') != cluster.url.rstrip('/'):
                # the stored token was issued by the previous endpoint: never send it to
                # another one, a password is required to reconnect
                cluster.token = ''
            cluster.url = url
            cluster.cluster_alias = cluster_alias
            cluster.ssl_verify = verify
            cluster.ssl_certificate = ssl_certificate if verify else ''
            multicluster_config.save_cluster(cluster)
        return self._to_response(multicluster_config)

    @Endpoint(method='DELETE')
    @DeletePermission
    def delete_cluster(self, cluster_name, cluster_user) -> Dict[str, Any]:
        with self._delete_lock:
            return self._delete_cluster(cluster_name, cluster_user)

    def _delete_cluster(self, cluster_name: str, cluster_user: str) -> Dict[str, Any]:
        multicluster_config = MultiClusterConfig.load()
        try:
            hub_fsid = mgr.get('config')['fsid']
        except KeyError:
            hub_fsid = ''
        cluster = multicluster_config.find_by_name(cluster_name, cluster_user)
        if cluster:
            # The Prometheus target and the managed-by metadata are shared by every
            # connection (user) to the same cluster: keep them while another one remains.
            others = [c for c in multicluster_config.clusters if c is not cluster]
            if not any(c.prometheus_url == cluster.prometheus_url for c in others):
                _remove_prometheus_targets(cluster.prometheus_url)

            if not any(c.name == cluster.name for c in others):
                managed_by_clusters_content = self._proxy('GET', cluster.url,
                                                          'api/settings/MANAGED_BY_CLUSTERS',
                                                          token=cluster.token,
                                                          verify=cluster.ssl_verify,
                                                          cert=cluster.ssl_certificate)

                # An expired token makes the remote answer with an error document that has
                # no 'value': the remote cannot be cleaned up, but the connection is removed.
                remote_value = (managed_by_clusters_content.get('value')
                                if isinstance(managed_by_clusters_content, dict) else None)
                if isinstance(remote_value, list):
                    managed_by_clusters_config = [
                        managed_by for managed_by in remote_value
                        if managed_by['fsid'] != hub_fsid]

                    self._proxy('PUT', cluster.url, 'api/settings/MANAGED_BY_CLUSTERS',
                                payload={'value': managed_by_clusters_config},
                                token=cluster.token, verify=cluster.ssl_verify,
                                cert=cluster.ssl_certificate)
                else:
                    logger.warning('Could not clean up the managed-by clusters of the cluster '
                                   '%s: its answer is unexpected, its token may have expired',
                                   cluster.name)

            multicluster_config.remove_cluster(cluster)
        return self._to_response(multicluster_config)

    @Endpoint(version=None)
    @ReadPermission
    def get_config(self) -> Dict[str, Any]:
        """API 2.0 returns current_name too, API 1.0 does not."""
        response = self._to_response(MultiClusterConfig.load())
        return response if self._wants_per_user_shapes() else self._to_v1_response(response)

    def is_token_expired(self, jwt_token):
        split_message = jwt_token.split(".")
        base64_message = split_message[1]
        decoded_token = json.loads(base64.urlsafe_b64decode(base64_message + "===="))
        expiration_time = decoded_token['exp']
        current_time = time.time()
        return expiration_time < current_time

    def get_time_left(self, jwt_token):
        split_message = jwt_token.split(".")
        base64_message = split_message[1]
        decoded_token = json.loads(base64.urlsafe_b64decode(base64_message + "===="))
        expiration_time = decoded_token['exp']
        current_time = time.time()
        time_left = expiration_time - current_time
        return max(0, time_left)

    def check_token_status_expiration(self, token):
        if self.is_token_expired(token):
            return 1
        return 0

    def _token_status(self, cluster: ClusterConfig) -> Dict[str, Any]:
        try:
            status = self.check_token_status_expiration(cluster.token)
            time_left = self.get_time_left(cluster.token)
        except (ValueError, KeyError, IndexError):
            status, time_left = 1, 0
        return {'status': status, 'user': cluster.user, 'time_left': time_left}

    def check_token_status_array(self):
        """Token status per connection, keyed by '<fsid>-<user>'."""
        return {f'{cluster.name}-{cluster.user}': self._token_status(cluster)
                for cluster in MultiClusterConfig.load().clusters}

    def _check_token_status_per_cluster(self):
        """Token status per cluster, keyed by '<fsid>': the first connection of each."""
        token_status_map: Dict[str, Any] = {}
        for cluster in MultiClusterConfig.load().clusters:
            if cluster.name not in token_status_map:
                token_status_map[cluster.name] = self._token_status(cluster)
        return token_status_map

    @Endpoint(version=None)
    @ReadPermission
    def check_token_status(self) -> Dict[str, Any]:
        """API 2.0 is keyed by fsid and user, API 1.0 by fsid only."""
        if self._wants_per_user_shapes():
            return self.check_token_status_array()
        return self._check_token_status_per_cluster()

    @Endpoint()
    @ReadPermission
    def security_config(self):
        return self._get_security_config()

    def _get_security_config(self):
        orch_backend = mgr.get_module_option_ex('orchestrator', 'orchestrator')
        if orch_backend == 'cephadm':
            cmd = {
                'prefix': 'orch get-security-config',
            }
            ret_status, out, _ = mgr.mon_command(cmd)
            if ret_status == 0 and out is not None:
                security_info = json.loads(out)
                security_enabled = security_info['security_enabled']
                mgmt_gw_enabled = security_info['mgmt_gw_enabled']
                return {
                    'security_enabled': bool(security_enabled),
                    'mgmt_gw_enabled': bool(mgmt_gw_enabled)
                }
        return None

    @Endpoint()
    @ReadPermission
    def get_prometheus_api_url(self):
        security_content = self._get_security_config()
        mgmt_gw_enabled = security_content['mgmt_gw_enabled']
        prometheus_url = Settings.PROMETHEUS_API_HOST

        if prometheus_url is not None:
            if '.ceph-dashboard' in prometheus_url:
                prometheus_url = prometheus_url.replace('.ceph-dashboard', '')
            parsed_url = urlparse(prometheus_url)
            scheme = parsed_url.scheme
            hostname = parsed_url.hostname
            try:
                # Check if the hostname is already an IP address
                ipaddress.ip_address(hostname)
                valid_ip_url = True
            except ValueError:
                valid_ip_url = False

            orch = OrchClient.instance()
            inventory_hosts = (
                [host.to_json() for host in orch.hosts.list()]
                if not valid_ip_url
                else []
            )

            def find_node_ip():
                for host in inventory_hosts:
                    if host['hostname'] == hostname or hostname in host['hostname']:
                        return host['addr']
                return None

            node_ip = find_node_ip() if not valid_ip_url else None
            prometheus_url = prometheus_url.replace(hostname, node_ip) if node_ip else prometheus_url  # noqa E501 #pylint: disable=line-too-long
            if mgmt_gw_enabled:
                prometheus_url = f"{scheme}://{node_ip if node_ip else hostname}"
        return prometheus_url

    def find_prometheus_credentials(self, multicluster_config: MultiClusterConfig,
                                    target: str) -> Optional[Dict[str, Any]]:
        for cluster in multicluster_config.clusters:
            if cluster.prometheus_url:
                endpoint = (
                    cluster.prometheus_url.replace("https://", "").replace("http://", "")
                )  # since target URLs are without scheme

                if endpoint == target:
                    return cluster.prometheus_access_info
        return None

    def get_cluster_credentials(self, targets: List[str]) -> Dict[str, Any]:
        clusters_credentials: Dict[str, Dict[str, Any]] = {}
        multicluster_config = MultiClusterConfig.load()

        for target in targets:
            credentials = self.find_prometheus_credentials(multicluster_config, target)
            if credentials:
                clusters_credentials[target] = dict(credentials, cert_file_name='')
            else:
                logger.error('Credentials not found for target: %s', target)

        return clusters_credentials

    def get_cluster_credentials_files(self, targets: List[str]) -> Tuple[Dict[str, Any], Dict[str, Any]]:  # noqa E501 #pylint: disable=line-too-long
        cluster_credentials_files: Dict[str, Any] = {'files': {}}
        clusters_credentials = self.get_cluster_credentials(targets=targets)
        for i, (_, credentials) in enumerate(clusters_credentials.items()):
            cluster_credentials_files['files'][f'prometheus_{i+1}_cert.crt'] = credentials['certificate']  # noqa E501 #pylint: disable=line-too-long
            credentials['cert_file_name'] = f'prometheus_{i+1}_cert.crt'
        return cluster_credentials_files, clusters_credentials


@UIRouter('/multi-cluster', Scope.CONFIG_OPT)
class MultiClusterUi(RESTController):
    @Endpoint('PUT')
    @UpdatePermission
    def set_cors_endpoint(self, url: str):
        configure_cors(url)

    @Endpoint('GET')
    @ReadPermission
    def get_prometheus_access_info(self):
        orch_backend = mgr.get_module_option_ex('orchestrator', 'orchestrator')
        if orch_backend == 'cephadm':
            cmd = {
                'prefix': 'orch prometheus get-credentials',
            }
            ret_status, out, _ = mgr.mon_command(cmd)
            if ret_status == 0 and out is not None:
                prom_access_info = json.loads(out)
                user = prom_access_info.get('user', '')
                password = prom_access_info.get('password', '')
                certificate = prom_access_info.get('certificate', '')
            return {
                'user': user,
                'password': password,
                'certificate': certificate
            }
        return None


def _set_prometheus_targets(prometheus_url: str):
    orch_backend = mgr.get_module_option_ex('orchestrator', 'orchestrator')
    try:
        if orch_backend == 'cephadm':
            cmd = {
                'prefix': 'orch prometheus set-target',
                'url': prometheus_url
            }
            mgr.mon_command(cmd)
    except KeyError:
        logger.exception('Failed to set prometheus targets')


def _remove_prometheus_targets(prometheus_url: str):
    orch_backend = mgr.get_module_option_ex('orchestrator', 'orchestrator')
    try:
        if orch_backend == 'cephadm':
            cmd = {
                'prefix': 'orch prometheus remove-target',
                'url': prometheus_url.replace('http://', '').replace('https://', '')
            }
            mgr.mon_command(cmd)
    except KeyError:
        logger.exception('Failed to remove prometheus targets')
