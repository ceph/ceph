# -*- coding: utf-8 -*-
from unittest import TestCase
from unittest.mock import Mock, patch

from ..controllers.rgw_object import RgwObjectController
from ..exceptions import DashboardException
from ..rest_client import RequestException
from ..services.rgw_object import RgwObjects
from ..tests import ControllerTestCase

LIST_RESULT = {
    'objects': [{'key': 'a.txt', 'size': 1, 'last_modified': 'x',
                 'etag': 'e', 'storage_class': 'STANDARD'}],
    'common_prefixes': [],
    'is_truncated': True,
    'key_count': 1,
    'prefix': '',
    'next_continuation_token': 'tok2',
}


class RgwObjectControllerTestCase(ControllerTestCase):
    URL = '/test/api/rgw/bucket/{}/object'

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([RgwObjectController], '/test')

    @patch.object(RgwObjects, 'list_objects', return_value=LIST_RESULT)
    def test_list_defaults(self, mock_list):
        self._get(self.URL.format('b1'))

        self.assertStatus(200)
        self.assertJsonBody(LIST_RESULT)
        mock_list.assert_called_once_with('b1', prefix=None, delimiter=None, max_keys=1000,
                                          continuation_token=None, daemon_name=None)

    @patch.object(RgwObjects, 'list_objects', return_value=LIST_RESULT)
    def test_list_prefix_and_pagination(self, mock_list):
        self._get(self.URL.format('kenny%2Fb1') + '?prefix=logs%2F&delimiter=%2F&max_keys=50'
                  '&continuation_token=tok1&daemon_name=d1')

        self.assertStatus(200)
        mock_list.assert_called_once_with('kenny/b1', prefix='logs/', delimiter='/',
                                          max_keys='50', continuation_token='tok1',
                                          daemon_name='d1')

    @patch.object(RgwObjects, 'list_objects')
    def test_list_service_error(self, mock_list):
        mock_list.side_effect = DashboardException(msg='boom', http_status_code=503,
                                                   component='rgw')

        self._get(self.URL.format('b1'))

        self.assertStatus(503)

    @patch('dashboard.services.rgw_object.RgwClient')
    def test_list_invalid_max_keys(self, mock_client):
        for value in ('0', '1001', '-1', 'abc'):
            self._get(self.URL.format('b1') + '?max_keys=' + value)
            self.assertStatus(400)
        mock_client.admin_instance.assert_not_called()


@patch('dashboard.services.rgw_object.RgwAccounts')
@patch('dashboard.services.rgw_object.RgwClient')
class RgwObjectsServiceTest(TestCase):
    BUCKET_INFO = '{"bucket": "b1", "tenant": "", "owner": "testuser"}'
    BUCKET_INFO_WITH_USAGE = ('{"bucket": "b1", "tenant": "", "owner": "testuser", '
                              '"usage": {"rgw.main": {"num_objects": 42}}}')

    def test_get_s3_bucket_name(self, _mock_client, _mock_accounts):
        self.assertEqual(RgwObjects.get_s3_bucket_name('b1'), 'b1')
        self.assertEqual(RgwObjects.get_s3_bucket_name('b1', 'kenny'), 'kenny:b1')
        self.assertEqual(RgwObjects.get_s3_bucket_name('kenny/b1', 'kenny'), 'kenny:b1')

    def test_list_objects_defaults(self, mock_client, mock_accounts):
        mock_client.admin_instance.return_value.proxy.return_value = self.BUCKET_INFO
        mock_accounts.get_accounts.return_value = []
        mock_client.instance.return_value.list_objects.return_value = LIST_RESULT

        result = RgwObjects.list_objects('b1')

        self.assertEqual(result, {**LIST_RESULT, 'bucket_num_objects': 0})
        mock_client.admin_instance.assert_called_once_with(daemon_name=None)
        mock_client.admin_instance.return_value.proxy.assert_called_once_with(
            'GET', 'bucket', {'bucket': 'b1'}, None)
        mock_client.instance.assert_called_once_with('testuser', None)
        mock_client.instance.return_value.list_objects.assert_called_once_with(
            'b1', prefix=None, delimiter=None, max_keys=1000, continuation_token=None)

    def test_list_objects_bucket_num_objects(self, mock_client, mock_accounts):
        mock_client.admin_instance.return_value.proxy.return_value = self.BUCKET_INFO_WITH_USAGE
        mock_accounts.get_accounts.return_value = []
        mock_client.instance.return_value.list_objects.return_value = LIST_RESULT

        result = RgwObjects.list_objects('b1', prefix='logs/')

        self.assertEqual(result['bucket_num_objects'], 42)
        # the result of the client must not be modified
        self.assertNotIn('bucket_num_objects', LIST_RESULT)

    def test_list_objects_prefix_and_pagination(self, mock_client, mock_accounts):
        mock_client.admin_instance.return_value.proxy.return_value = self.BUCKET_INFO
        mock_accounts.get_accounts.return_value = []

        RgwObjects.list_objects('b1', prefix='logs/', delimiter='/', max_keys='50',
                                continuation_token='tok1', daemon_name='d1')

        mock_accounts.get_accounts.assert_called_once_with('d1')
        mock_client.instance.assert_called_once_with('testuser', 'd1')
        mock_client.instance.return_value.list_objects.assert_called_once_with(
            'b1', prefix='logs/', delimiter='/', max_keys=50, continuation_token='tok1')

    def test_list_objects_tenant_bucket(self, mock_client, mock_accounts):
        mock_client.admin_instance.return_value.proxy.return_value = (
            '{"bucket": "b1", "tenant": "kenny", "owner": "testuser"}')
        mock_accounts.get_accounts.return_value = []

        RgwObjects.list_objects('kenny/b1')

        mock_client.instance.return_value.list_objects.assert_called_once_with(
            'kenny:b1', prefix=None, delimiter=None, max_keys=1000, continuation_token=None)

    def test_list_objects_account_owned_bucket_uses_dashboard_user(self, mock_client,
                                                                   mock_accounts):
        mock_client.admin_instance.return_value.proxy.return_value = (
            '{"bucket": "b1", "tenant": "", "owner": "RGW123"}')
        mock_accounts.get_accounts.return_value = ['RGW123']

        RgwObjects.list_objects('b1')

        mock_client.instance.assert_called_once_with('dashboard', None)

    def test_list_objects_invalid_max_keys(self, mock_client, _mock_accounts):
        for value in (0, 1001, -1, 'abc', None):
            with self.assertRaises(DashboardException) as ctx:
                RgwObjects.list_objects('b1', max_keys=value)
            self.assertEqual(ctx.exception.status, 400)
        mock_client.admin_instance.assert_not_called()

    def test_list_objects_max_keys_bounds(self, mock_client, mock_accounts):
        mock_client.admin_instance.return_value.proxy.return_value = self.BUCKET_INFO
        mock_accounts.get_accounts.return_value = []

        for value in (1, 1000):
            RgwObjects.list_objects('b1', max_keys=value)
            self.assertEqual(
                mock_client.instance.return_value.list_objects.call_args[1]['max_keys'], value)

    def test_list_objects_bucket_not_found(self, mock_client, _mock_accounts):
        error = RequestException('RGW REST API failed request')
        error.status_code = 404
        mock_client.admin_instance.return_value.proxy.side_effect = error

        with self.assertRaises(DashboardException) as ctx:
            RgwObjects.list_objects('missing')

        self.assertEqual(ctx.exception.status, 404)
        mock_client.instance.assert_not_called()

    def test_list_objects_bucket_lookup_response_status(self, mock_client, _mock_accounts):
        error = RequestException('RGW REST API failed request')
        error.response = Mock(status_code=403)
        mock_client.admin_instance.return_value.proxy.side_effect = error

        with self.assertRaises(DashboardException) as ctx:
            RgwObjects.list_objects('b1')

        self.assertEqual(ctx.exception.status, 403)

    def test_list_objects_client_error_propagates(self, mock_client, mock_accounts):
        mock_client.admin_instance.return_value.proxy.return_value = self.BUCKET_INFO
        mock_accounts.get_accounts.return_value = []
        mock_client.instance.return_value.list_objects.side_effect = DashboardException(
            msg='boom', http_status_code=503, component='rgw')

        with self.assertRaises(DashboardException) as ctx:
            RgwObjects.list_objects('b1')

        self.assertEqual(ctx.exception.status, 503)
