# -*- coding: utf-8 -*-
# pylint: disable=protected-access
try:
    from mock import Mock, patch
except ImportError:
    from unittest.mock import Mock, patch

from urllib.parse import urlencode

from requests import Response

from .. import mgr
from ..controllers.loki import Loki
from ..tests import ControllerTestCase


class LokiControllerTest(ControllerTestCase):
    loki_host = 'http://loki:3100'
    loki_host_api = loki_host + '/loki/api/v1'

    @classmethod
    def setup_server(cls):
        settings = {
            'LOKI_API_HOST': cls.loki_host,
        }
        cls._get_module_option = settings.get
        mgr.get_module_option.side_effect = cls._get_module_option
        cls.setup_controllers([Loki])

    @staticmethod
    def _url_with_params(url, params):
        if not params:
            return url
        return '{}?{}'.format(url, urlencode(params))

    @patch("dashboard.controllers.loki.mgr.get_module_option_ex", return_value=None)
    @patch('requests.request')
    def test_query(self, mock_request, _mock_get_module_option_ex):
        r = Response()
        r.status_code = 200
        r._content = b'{"status":"success","data":{"resultType":"vector","result":[]}}'
        mock_request.return_value = r

        self._get(self._url_with_params(
            '/api/loki/query',
            {'params': 'sum(rate({job="varlogs"}[10m]))'}))
        mock_request.assert_called_with(
            'GET',
            self.loki_host_api + '/query',
            json=None,
            params={'query': 'sum(rate({job="varlogs"}[10m]))'},
            verify=True,
            cert=None,
            auth=None)
        self.assertStatus(200)

    @patch("dashboard.controllers.loki.mgr.get_module_option_ex", return_value=None)
    @patch('requests.request')
    def test_query_range(self, mock_request, _mock_get_module_option_ex):
        r = Response()
        r.status_code = 200
        r._content = b'{"status":"success","data":{"resultType":"streams","result":[]}}'
        mock_request.return_value = r

        self._get(self._url_with_params(
            '/api/loki/query_range',
            {'params': '{job="varlogs"}',
             'start': '1609459200000000000',
             'end': '1609462800000000000'}))
        mock_request.assert_called_with(
            'GET',
            self.loki_host_api + '/query_range',
            json=None,
            params={'query': '{job="varlogs"}',
                    'start': '1609459200000000000',
                    'end': '1609462800000000000'},
            verify=True,
            cert=None,
            auth=None)
        self.assertStatus(200)

    @patch("dashboard.controllers.loki.mgr.get_module_option_ex", return_value=None)
    @patch('requests.request')
    def test_labels(self, mock_request, _mock_get_module_option_ex):
        r = Response()
        r.status_code = 200
        r._content = b'{"status":"success","data":["filename","job"]}'
        mock_request.return_value = r

        self._get(self._url_with_params('/api/loki/labels', {'since': '6h'}))
        mock_request.assert_called_with(
            'GET',
            self.loki_host_api + '/labels',
            json=None,
            params={'since': '6h'},
            verify=True,
            cert=None,
            auth=None)
        self.assertStatus(200)
        self.assertJsonBody(['filename', 'job'])

    @patch("dashboard.controllers.loki.mgr.get_module_option_ex", return_value=None)
    @patch('requests.request')
    def test_label_values(self, mock_request, _mock_get_module_option_ex):
        r = Response()
        r.status_code = 200
        r._content = b'{"status":"success","data":["Cluster Logs"]}'
        mock_request.return_value = r

        self._get(self._url_with_params(
            '/api/loki/label/job/values',
            {'params': '{job="Cluster Logs"}', 'since': '24h'}))
        mock_request.assert_called_with(
            'GET',
            self.loki_host_api + '/label/job/values',
            json=None,
            params={'query': '{job="Cluster Logs"}', 'since': '24h'},
            verify=True,
            cert=None,
            auth=None)
        self.assertStatus(200)
        self.assertJsonBody(['Cluster Logs'])

    @patch("dashboard.controllers.loki.mgr.get_module_option_ex", return_value='cephadm')
    @patch('dashboard.controllers.loki.mgr.get_localized_store', return_value=None)
    @patch('dashboard.services.orchestrator.OrchClient.instance')
    @patch('dashboard.services.orchestrator.OrchClient.status', return_value={'available': True})
    @patch('dashboard.services.orchestrator.OrchClient.available', return_value=True)
    @patch('requests.request')
    def test_query_secure_stack(self, mock_request, _mock_available, _mock_status,
                                mock_instance, _mock_get_localized_store,
                                _mock_get_module_option_ex):
        fake_orch = Mock()
        fake_orch.monitoring.get_security_config.return_value = {
            'security_enabled': True,
            'mgmt_gw_enabled': False,
        }
        fake_orch.monitoring.get_loki_access_info.return_value = {
            'certificate': '-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----',
        }
        fake_orch.available.return_value = True
        mock_instance.return_value = fake_orch

        r = Response()
        r.status_code = 200
        r._content = b'{"status":"success","data":{"resultType":"vector","result":[]}}'
        mock_request.return_value = r

        self._get(self._url_with_params(
            '/api/loki/query',
            {'params': '{job="Cluster Logs"}'}))
        self.assertStatus(200)
        call_kwargs = mock_request.call_args[1]
        self.assertIsNotNone(call_kwargs.get('verify'))
        self.assertNotEqual(call_kwargs.get('verify'), True)
        self.assertIsNone(call_kwargs.get('auth'))

    @patch("dashboard.controllers.loki.mgr.get_module_option_ex", return_value=None)
    @patch('requests.request')
    def test_query_error(self, mock_request, _mock_get_module_option_ex):
        r = Response()
        r.status_code = 200
        r._content = b'{"status":"error","error":"parse error"}'
        mock_request.return_value = r

        self._get(self._url_with_params('/api/loki/query', {'params': 'invalid'}))
        self.assertStatus(400)

    def test_query_unconfigured_host(self):
        mgr.get_module_option.side_effect = lambda name, default=None: ''
        try:
            self._get(self._url_with_params(
                '/api/loki/query',
                {'params': '{job="Cluster Logs"}'}))
            self.assertStatus(503)
            self.assertIn(b'Loki API host is not configured', self.body)
        finally:
            mgr.get_module_option.side_effect = self._get_module_option
