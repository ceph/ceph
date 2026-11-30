# -*- coding: utf-8 -*-
import os
import tempfile
import time
from typing import NamedTuple, Optional

import requests
from requests.auth import HTTPBasicAuth

from .. import mgr
from ..exceptions import DashboardException
from ..security import Scope
from ..services.orchestrator import OrchClient
from ..settings import Settings
from ..tools import json_str_to_object
from . import APIDoc, APIRouter, RESTController


class Credentials(NamedTuple):
    user: Optional[str]
    password: Optional[str]
    ca_cert_file: Optional[object]
    cert_file: Optional[object]
    pkey_file: Optional[object]


class LokiRESTController(RESTController):

    # Cache credentials for a short TTL (reuse prometheus/alertmanager setting)
    _credentials_cache = {}
    _cache_timestamp = {}

    def close_unlink_files(self, files):
        valid_entries = [f for f in files if f is not None]
        for f in valid_entries:
            f.close()
            os.unlink(f.name)

    def _is_cache_valid(self, module_name):
        if module_name not in self._cache_timestamp:
            return False
        return ((time.time() - self._cache_timestamp[module_name])
                < Settings.PROM_ALERT_CREDENTIAL_CACHE_TTL)

    def _get_cached_credentials(self, module_name):
        if self._is_cache_valid(module_name):
            return self._credentials_cache.get(module_name)
        old_creds = self._credentials_cache.get(module_name)
        if old_creds:
            self.close_unlink_files([
                old_creds.ca_cert_file,
                old_creds.cert_file,
                old_creds.pkey_file
            ])
            self._credentials_cache.pop(module_name, None)
            self._cache_timestamp.pop(module_name, None)
        return None

    def _cache_credentials(self, module_name, credentials):
        self._credentials_cache[module_name] = credentials
        self._cache_timestamp[module_name] = time.time()

    def _get_api_url(self, host: str) -> str:
        return f'{host.rstrip("/")}/loki/api/v1'

    def _resolve_loki_host(self) -> str:
        host = (Settings.LOKI_API_HOST or '').strip()
        if host and '://' in host:
            return host.rstrip('/')

        raise DashboardException(
            "Loki API host is not configured. Deploy the loki service or set "
            "'ceph dashboard set-loki-api-host <scheme>://<host>:3100'.",
            http_status_code=503,
            component='loki')

    @staticmethod
    def _prepare_loki_params(params: Optional[dict]) -> Optional[dict]:
        if params and 'params' in params:
            params = dict(params)
            params['query'] = params.pop('params')
        return params

    def get_access_info(self):
        """
        Fetches credentials and certificate files for Loki API access.

        Loki has no built-in basic auth (unlike Prometheus/Alertmanager). When
        the secure monitoring stack is enabled we still fetch the root CA and
        dashboard client cert/key for TLS / mTLS.
        """

        def write_to_tmp_file(content):
            if content is None:
                return None
            tmp_file = tempfile.NamedTemporaryFile(delete=False)
            tmp_file.write(content.encode('utf-8'))
            tmp_file.flush()
            tmp_file.close()
            return tmp_file

        orch_backend = mgr.get_module_option_ex('orchestrator', 'orchestrator')
        is_cephadm = orch_backend == 'cephadm'

        user = None
        password = None
        cert_file = None
        pkey_file = None
        ca_cert_file = None

        if not is_cephadm:
            return Credentials(user, password, ca_cert_file, cert_file, pkey_file)

        cached_creds = self._get_cached_credentials('loki')
        if cached_creds:
            return cached_creds

        orch_client = OrchClient.instance()
        security_config = orch_client.monitoring.get_security_config()
        if not security_config.get('security_enabled', False):
            return Credentials(user, password, ca_cert_file, cert_file, pkey_file)

        if orch_client.available():
            access_info = orch_client.monitoring.get_loki_access_info()
            if access_info:
                user = access_info.get('user')
                password = access_info.get('password')
                ca_cert_file = write_to_tmp_file(access_info.get('certificate'))
                cert_file = write_to_tmp_file(mgr.get_localized_store('crt'))
                pkey_file = write_to_tmp_file(mgr.get_localized_store('key'))
                self._cache_credentials(
                    'loki',
                    Credentials(user, password, ca_cert_file, cert_file, pkey_file)
                )

        return Credentials(user, password, ca_cert_file, cert_file, pkey_file)

    def loki_proxy(self, method: str, path: str, params: Optional[dict] = None,
                   payload: Optional[dict] = None):
        user, password, ca_cert_file, cert_file, key_file = self.get_access_info()
        verify = ca_cert_file.name if ca_cert_file else Settings.LOKI_API_SSL_VERIFY
        cert = (cert_file.name, key_file.name) if cert_file and key_file else None
        return self._proxy(self._get_api_url(self._resolve_loki_host()),
                           method, path, 'Loki', params, payload,
                           user=user, password=password, verify=verify, cert=cert)

    def _proxy(self, base_url: str, method: str, path: str, api_name: str,
               params: Optional[dict] = None, payload: Optional[dict] = None,
               verify=True, user=None, password=None, cert=None):
        content = None
        try:
            auth = HTTPBasicAuth(user, password) if user and password else None
            response = requests.request(method, base_url + path, params=params,
                                        json=payload, verify=verify,
                                        cert=cert, auth=auth)
        except requests.RequestException as e:
            raise DashboardException(
                "Could not reach {}'s API on {} error {}".format(api_name, base_url, e),
                http_status_code=502,
                component='loki')
        try:
            if response.content:
                content = json_str_to_object(response.content, component='loki')
        except DashboardException:
            raise
        if content is None:
            raise DashboardException(
                'Empty Loki response',
                http_status_code=502,
                component='loki')
        if not isinstance(content, dict) or 'status' not in content:
            raise DashboardException(
                'Invalid Loki response',
                http_status_code=502,
                component='loki')
        if content.get('status') == 'success':
            return content.get('data', content)
        raise DashboardException(content, http_status_code=400, component='loki')


@APIRouter('/loki', Scope.LOG)
@APIDoc("Loki Management API", "Loki")
class Loki(LokiRESTController):
    """
    Proxy controller for the Loki HTTP query API.

    Supports instant and range LogQL queries, plus label discovery endpoints.
    """

    @RESTController.Collection(method='GET', path='/query')
    def query(self, **params):
        """
        Instant query against Loki.

        Evaluates a LogQL query at a single point in time. Intended for metric
        queries such as rate() or count_over_time(). Accepts Loki query params:
        query, limit, time, direction.
        """
        return self.loki_proxy('GET', '/query', self._prepare_loki_params(params))

    @RESTController.Collection(method='GET', path='/query_range')
    def query_range(self, **params):
        """
        Range query against Loki.

        Queries logs or metrics over a time range. Accepts Loki query params:
        query, limit, start, end, since, step, interval, direction.
        """
        return self.loki_proxy('GET', '/query_range', self._prepare_loki_params(params))

    @RESTController.Collection(method='GET', path='/labels')
    def labels(self, **params):
        """
        List known label names within a time span.

        Accepts Loki query params: start, end, since, query.
        """
        return self.loki_proxy('GET', '/labels', self._prepare_loki_params(params))

    @RESTController.Collection(method='GET', path='/label/{name}/values')
    def label_values(self, name, **params):
        """
        List known values for a label within a time span.

        Accepts Loki query params: start, end, since, query.
        """
        return self.loki_proxy('GET', f'/label/{name}/values',
                               self._prepare_loki_params(params))
