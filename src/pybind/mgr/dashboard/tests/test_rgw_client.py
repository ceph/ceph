# -*- coding: utf-8 -*-
# pylint: disable=too-many-public-methods
import errno
from unittest import TestCase
from unittest.mock import Mock, patch

from .. import mgr
from ..exceptions import DashboardException
from ..services.rgw_client import NoRgwDaemonsException, RgwClient, \
    RgwMultisite, _determine_rgw_addr, _parse_frontend_config, \
    append_rgw_realm_zone
from ..services.service import NoCredentialsException
from ..settings import Settings
from ..tests import CLICommandTestMixin, CmdException, RgwStub


@patch('dashboard.services.rgw_client.RgwClient._get_user_id', Mock(
    return_value='dummy_admin'))
@patch('dashboard.services.ceph_service.CephService.send_command', Mock(
    return_value=''))
@patch('dashboard.services.rgw_client._is_reachable', Mock(return_value=True))
class RgwClientTest(TestCase, CLICommandTestMixin):
    _dashboard_user_realm1_access_key = 'VUOFXZFK24H81ISTVBTR'
    _dashboard_user_realm1_secret_key = '0PGsCvXPGWS3AGgibUZEcd9efLrbbshlUkY3jruR'
    _dashboard_user_realm2_access_key = 'OMDR282VYLBC1ZYMYDL0'
    _dashboard_user_realm2_secret_key = 'N3thf7jAiwQ90PsPrhC2DIcvCFOsBXtBvPJJMdC3'
    _radosgw_admin_result_error = (-errno.EINVAL, '', 'fake error')
    _radosgw_admin_result_no_realms = (0, {}, '')
    _radosgw_admin_result_realms = (0, {"realms": ["realm1", "realm2"]}, '')
    _radosgw_admin_result_user_realm1 = (
        0,
        {
            "keys": [
                {
                    "user": "dashboard",
                    "access_key": _dashboard_user_realm1_access_key,
                    "secret_key": _dashboard_user_realm1_secret_key
                }
            ],
            "system": "true"
        },
        '')
    _radosgw_admin_result_user_realm2 = (
        0,
        {
            "keys": [
                {
                    "user": "dashboard",
                    "access_key": _dashboard_user_realm2_access_key,
                    "secret_key": _dashboard_user_realm2_secret_key
                }
            ],
            "system": "true"
        },
        '')

    def setUp(self):
        RgwStub.get_daemons()
        RgwClient.drop_instance()
        self.mock_kv_store()
        self.CONFIG_KEY_DICT.update({
            'RGW_API_ACCESS_KEY': 'klausmustermann',
            'RGW_API_SECRET_KEY': 'supergeheim',
        })

    def test_configure_credentials_error(self):
        self.CONFIG_KEY_DICT.update({
            'RGW_API_ACCESS_KEY': '',
            'RGW_API_SECRET_KEY': '',
        })
        # Get no realms, get no user, user creation fails.
        mgr.send_rgwadmin_command.side_effect = [
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_error,
        ]
        with self.assertRaises(NoCredentialsException) as cm:
            RgwClient.admin_instance()
        self.assertIn('No RGW credentials found', str(cm.exception))

    def test_configure_credentials_error_with_realms(self):
        self.CONFIG_KEY_DICT.update({
            'RGW_API_ACCESS_KEY': '',
            'RGW_API_SECRET_KEY': '',
        })
        # Get realms, get no user, user creation fails.
        mgr.send_rgwadmin_command.side_effect = [
            self._radosgw_admin_result_realms,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_error,
        ]
        with self.assertRaises(NoCredentialsException) as cm:
            RgwClient.admin_instance()
        self.assertIn('No RGW credentials found', str(cm.exception))

    def test_set_rgw_credentials_command(self):
        # Get no realms, get user.
        mgr.send_rgwadmin_command.side_effect = [
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_user_realm1
        ]
        result = self.exec_cmd('set-rgw-credentials')
        self.assertEqual(result, 'RGW credentials configured')
        self.assertEqual(Settings.RGW_API_ACCESS_KEY, self._dashboard_user_realm1_access_key)
        self.assertEqual(Settings.RGW_API_SECRET_KEY, self._dashboard_user_realm1_secret_key)

        # Get no realms, get no user, user creation.
        mgr.send_rgwadmin_command.side_effect = [
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_user_realm1
        ]
        result = self.exec_cmd('set-rgw-credentials')
        self.assertEqual(result, 'RGW credentials configured')
        self.assertEqual(Settings.RGW_API_ACCESS_KEY, self._dashboard_user_realm1_access_key)
        self.assertEqual(Settings.RGW_API_SECRET_KEY, self._dashboard_user_realm1_secret_key)

        # Get realms, get users.
        mgr.send_rgwadmin_command.side_effect = [
            self._radosgw_admin_result_realms,
            self._radosgw_admin_result_user_realm1,
            self._radosgw_admin_result_user_realm2
        ]
        result = self.exec_cmd('set-rgw-credentials')
        self.assertEqual(result, 'RGW credentials configured')
        self.assertEqual(Settings.RGW_API_ACCESS_KEY, {
            'realm1': self._dashboard_user_realm1_access_key,
            'realm2': self._dashboard_user_realm2_access_key
        })
        self.assertEqual(Settings.RGW_API_SECRET_KEY, {
            'realm1': self._dashboard_user_realm1_secret_key,
            'realm2': self._dashboard_user_realm2_secret_key
        })

        # Get realms, get no users, users' creation.
        mgr.send_rgwadmin_command.side_effect = [
            self._radosgw_admin_result_realms,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_user_realm1,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_user_realm2
        ]
        result = self.exec_cmd('set-rgw-credentials')
        self.assertEqual(result, 'RGW credentials configured')
        self.assertEqual(Settings.RGW_API_ACCESS_KEY, {
            'realm1': self._dashboard_user_realm1_access_key,
            'realm2': self._dashboard_user_realm2_access_key
        })
        self.assertEqual(Settings.RGW_API_SECRET_KEY, {
            'realm1': self._dashboard_user_realm1_secret_key,
            'realm2': self._dashboard_user_realm2_secret_key
        })

        # Get realms, get no users, realm 2 user creation fails.
        mgr.send_rgwadmin_command.side_effect = [
            self._radosgw_admin_result_realms,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_user_realm1,
            self._radosgw_admin_result_error,
            self._radosgw_admin_result_error,
        ]
        result = self.exec_cmd('set-rgw-credentials')
        self.assertEqual(result, 'RGW credentials configured')
        self.assertEqual(Settings.RGW_API_ACCESS_KEY, {
            'realm1': self._dashboard_user_realm1_access_key,
        })
        self.assertEqual(Settings.RGW_API_SECRET_KEY, {
            'realm1': self._dashboard_user_realm1_secret_key,
        })

    def test_ssl_verify(self):
        Settings.RGW_API_SSL_VERIFY = True
        instance = RgwClient.admin_instance()
        self.assertTrue(instance.session.verify)

    def test_no_ssl_verify(self):
        Settings.RGW_API_SSL_VERIFY = False
        instance = RgwClient.admin_instance()
        self.assertFalse(instance.session.verify)

    def test_no_daemons(self):
        RgwStub.get_mgr_no_services()
        with self.assertRaises(NoRgwDaemonsException) as cm:
            RgwClient.admin_instance()
        self.assertIn('No RGW service is running.', str(cm.exception))

    @patch.object(RgwClient, '_get_daemon_zone_info')
    def test_get_placement_targets_from_zone(self, zone_info):
        zone_info.return_value = {
            'id': 'a0df30ea-4b5b-4830-b143-2bedf684663d',
            'placement_pools': [
                {
                    'key': 'default-placement',
                    'val': {
                        'index_pool': 'default.rgw.buckets.index',
                        'storage_classes': {
                            'STANDARD': {
                                'data_pool': 'default.rgw.buckets.data'
                            }
                        }
                    }
                }
            ]
        }

        instance = RgwClient.admin_instance()
        expected_result = {
            'zonegroup': 'zonegroup1',
            'placement_targets': [
                {
                    'name': 'default-placement',
                    'data_pool': 'default.rgw.buckets.data'
                }
            ]
        }
        self.assertEqual(expected_result, instance.get_placement_targets())

    @patch.object(RgwClient, '_get_realms_info')
    def test_get_realms(self, realms_info):
        realms_info.side_effect = [
            {
                'default_info': '51de8373-bc24-4f74-a9b7-8e9ef4cb71f7',
                'realms': [
                    'realm1',
                    'realm2'
                ]
            },
            {}
        ]
        instance = RgwClient.admin_instance()

        self.assertEqual(['realm1', 'realm2'], instance.get_realms())
        self.assertEqual([], instance.get_realms())

    def test_set_bucket_locking_error(self):
        instance = RgwClient.admin_instance()
        test_params = [
            ('COMPLIANCE', 'null', None, 'must be a positive integer'),
            ('COMPLIANCE', None, 'null', 'must be a positive integer'),
            ('COMPLIANCE', -1, None, 'must be a positive integer'),
            ('COMPLIANCE', None, -1, 'must be a positive integer'),
            ('COMPLIANCE', 1, 1, 'You can\'t specify both at the same time'),
            ('COMPLIANCE', None, None, 'You must specify at least one'),
            ('COMPLIANCE', 0, 0, 'You must specify at least one'),
            (None, 1, 0, 'must be either COMPLIANCE or GOVERNANCE'),
            ('', 1, 0, 'must be either COMPLIANCE or GOVERNANCE'),
            ('FAKE_MODE', 1, 0, 'must be either COMPLIANCE or GOVERNANCE')
        ]
        for params in test_params:
            mode, days, years, error_msg = params
            with self.assertRaises(DashboardException) as cm:
                instance.set_bucket_locking(
                    bucket_name='test',
                    mode=mode,
                    retention_period_days=days,
                    retention_period_years=years
                )
            self.assertIn(error_msg, str(cm.exception))

    @patch('dashboard.rest_client._Request', Mock())
    def test_set_bucket_locking_success(self):
        instance = RgwClient.admin_instance()
        test_params = [
            ('Compliance', '1', None),
            ('Governance', 1, None),
            ('COMPLIANCE', None, '1'),
            ('GOVERNANCE', None, 1),
        ]
        for params in test_params:
            mode, days, years = params
            self.assertIsNone(instance.set_bucket_locking(
                bucket_name='test',
                mode=mode,
                retention_period_days=days,
                retention_period_years=years
            ))

    def test_set_rgw_hostname(self):
        result = self.exec_cmd(
            'set-rgw-hostname',
            daemon_name='test_daemon',
            hostname='example.hostname.com'
        )
        self.assertEqual(
            result,
            'RGW hostname for daemon test_daemon configured'
        )
        self.assertEqual(
            Settings.RGW_HOSTNAME_PER_DAEMON,
            {'test_daemon': 'example.hostname.com'}
        )

    @patch("dashboard.services.rgw_client.RgwDaemon")
    def test_hostname_when_rgw_hostname_config_is_set(self, mock_daemons):
        mock_instance = Mock()
        mock_daemons.return_value = mock_instance

        self.test_set_rgw_hostname()

        daemon_info = {
            'metadata': {
                'id': 'test_daemon',
                'hostname': 'my-hostname.com',
                'frontend_config#0': 'beast port=8000'
            },
            'addr': '192.0.2.1'
        }

        result = _determine_rgw_addr(daemon_info)
        self.assertEqual(result.host, "example.hostname.com")

    @patch("dashboard.services.rgw_client.RgwDaemon")
    def test_hostname_when_rgw_hostname_config_is_not_set(self, mock_daemons):
        mock_instance = Mock()
        mock_daemons.return_value = mock_instance

        daemon_info = {
            'metadata': {
                'id': 'test_daemon',
                'hostname': 'my.hostname.com',
                'frontend_config#0': 'beast port=8000'
            },
            'addr': '192.168.178.3:49774/1534999298'
        }

        result = _determine_rgw_addr(daemon_info)
        self.assertEqual(result.host, "192.168.178.3")

    def test_unreachable_daemon_is_skipped(self):
        with patch('dashboard.services.rgw_client._is_reachable',
                   side_effect=lambda daemon: daemon.name != 'daemon1'):
            instance = RgwClient.admin_instance()
        self.assertEqual(instance.daemon.name, 'daemon2')

    def test_no_reachable_daemon_raises(self):
        with patch('dashboard.services.rgw_client._is_reachable', return_value=False), \
                self.assertRaises(DashboardException) as cm:
            RgwClient.admin_instance()
        self.assertEqual(cm.exception.status, 503)

    def test_vanished_daemon_is_not_reused(self):
        RgwClient.admin_instance()
        del mgr.get('service_map')['services']['rgw']['daemons']['5297']
        instance = RgwClient.admin_instance()
        self.assertEqual(instance.daemon.name, 'daemon2')

    @patch.object(RgwMultisite, 'get_all_zonegroups_info',
                  Mock(return_value={'default_zonegroup': 'zonegroup2-id'}))
    def test_default_zonegroup_preferred_over_other_zonegroups(self):
        daemons = mgr.get('service_map')['services']['rgw']['daemons']
        daemons['5499'] = {'addr': '192.168.178.4:49774/1534999298',
                           'metadata': dict(daemons['5398']['metadata'], id='daemon3')}
        with patch('dashboard.services.rgw_client._is_reachable',
                   side_effect=lambda daemon: daemon.name != 'daemon2'):
            instance = RgwClient.admin_instance()
        self.assertEqual(instance.daemon.name, 'daemon3')

    def test_explicitly_selected_unreachable_daemon_raises(self):
        with patch('dashboard.services.rgw_client._is_reachable', return_value=False), \
                self.assertRaises(DashboardException) as cm:
            RgwClient.admin_instance(daemon_name='daemon2')
        self.assertEqual(cm.exception.status, 503)

    def test_explicitly_selected_daemon_does_not_become_default(self):
        RgwClient.admin_instance(daemon_name='daemon2')
        instance = RgwClient.admin_instance()
        self.assertEqual(instance.daemon.name, 'daemon1')

    def test_cached_daemon_is_not_probed(self):
        RgwClient.admin_instance()
        with patch('dashboard.services.rgw_client._is_reachable') as is_reachable:
            instance = RgwClient.admin_instance()
        is_reachable.assert_not_called()
        self.assertEqual(instance.daemon.name, 'daemon1')

    def _set_endpoints(self, endpoints):
        self.CONFIG_KEY_DICT['RGW_API_ENDPOINTS'] = str(endpoints)

    def test_configured_endpoint_is_used(self):
        Settings.RGW_API_SSL_VERIFY = False
        self._set_endpoints({'daemon1': 'https://rgw1.example.com:8443'})
        instance = RgwClient.admin_instance()
        self.assertEqual(instance.daemon.name, 'daemon1')
        self.assertEqual(instance.base_url, 'https://rgw1.example.com:8443')
        self.assertEqual(instance.daemon.realm_name, 'realm1')
        self.assertEqual(instance.daemon.zone_name, 'zone1')

    def test_configured_endpoint_kept_for_other_entry_with_same_name(self):
        daemons = mgr.get('service_map')['services']['rgw']['daemons']
        daemons['9999'] = {
            'addr': '192.0.2.99:6800/1',
            'metadata': dict(daemons['5297']['metadata'], **{
                'frontend_config#0': 'beast port=9999',
                'hostname': 'other.example.com'})
        }
        self._set_endpoints({'daemon1': 'http://rgw1.example.com:8000'})
        instance = RgwClient.admin_instance(daemon_name='daemon1')
        self.assertEqual(instance.base_url, 'http://rgw1.example.com:8000')

    def test_configured_endpoint_kept_when_entry_is_replaced(self):
        entry = mgr.get('service_map')['services']['rgw']['daemons']['5297']
        entry['addr'] = '192.0.2.99:6800/1'
        entry['metadata']['frontend_config#0'] = 'beast port=9999'
        entry['metadata']['hostname'] = 'other.example.com'
        self._set_endpoints({'daemon1': 'http://rgw1.example.com:8000'})
        instance = RgwClient.admin_instance(daemon_name='daemon1')
        self.assertEqual(instance.base_url, 'http://rgw1.example.com:8000')

    @patch.object(RgwMultisite, 'get_all_zonegroups_info',
                  Mock(return_value={'default_zonegroup': 'zonegroup1-id'}))
    def test_daemon_without_configured_endpoint_is_not_used(self):
        self._set_endpoints({'daemon2': 'http://rgw2.example.com:8002'})
        instance = RgwClient.admin_instance()
        self.assertEqual(instance.daemon.name, 'daemon2')
        self.assertEqual(instance.base_url, 'http://rgw2.example.com:8002')

        with patch.object(mgr, 'send_rgwadmin_command',
                          return_value=self._radosgw_admin_result_user_realm1), \
                self.assertRaises(DashboardException) as cm:
            RgwClient.admin_instance(daemon_name='daemon1')
        self.assertEqual(cm.exception.status, 404)

    def test_configured_endpoint_without_service_map_entry(self):
        RgwStub.get_mgr_no_services()
        self._set_endpoints({'gateway': 'http://[2001:db8::1]:8080'})
        instance = RgwClient.admin_instance()
        self.assertEqual(instance.base_url, 'http://[2001:db8::1]:8080')
        self.assertEqual(instance.daemon.realm_name, '')

    def test_invalid_configured_endpoint_raises(self):
        for value in ['http://rgw1.example.com:8000',
                      {'daemon1': 'rgw1.example.com:8000'},
                      {'daemon1': 'ftp://rgw1.example.com'},
                      {'daemon1': 'http://rgw1.example.com:8000/admin'},
                      {'daemon1': 'http://rgw1.example.com:99999'},
                      {'daemon1': 'http://user@rgw1.example.com'}]:
            with self.subTest(value=value):
                RgwClient.drop_instance()
                self._set_endpoints(value)
                with self.assertRaises(DashboardException) as cm:
                    RgwClient.admin_instance()
                self.assertEqual(cm.exception.status, 500)

    def test_changed_endpoint_setting_replaces_cached_client(self):
        self._set_endpoints({'daemon1': 'http://rgw1.example.com:8000'})
        RgwClient.admin_instance()
        self._set_endpoints({'daemon1': 'http://rgw1b.example.com:8000'})
        instance = RgwClient.admin_instance()
        self.assertEqual(instance.base_url, 'http://rgw1b.example.com:8000')

    def test_set_rgw_endpoint_command(self):
        result = self.exec_cmd('set-rgw-endpoint', daemon_name='daemon1',
                               url='https://rgw1.example.com:8443')
        self.assertEqual(result, 'RGW endpoint for daemon daemon1 configured')
        self.exec_cmd('set-rgw-endpoint', daemon_name='daemon2', url='http://rgw2.example.com')
        self.assertEqual(Settings.RGW_API_ENDPOINTS, {
            'daemon1': 'https://rgw1.example.com:8443',
            'daemon2': 'http://rgw2.example.com'
        })

        result = self.exec_cmd('unset-rgw-endpoint', daemon_name='daemon1')
        self.assertEqual(result, 'RGW endpoint for daemon daemon1 removed')
        self.assertEqual(Settings.RGW_API_ENDPOINTS, {'daemon2': 'http://rgw2.example.com'})

    def test_set_rgw_endpoint_command_refuses_invalid_url(self):
        with self.assertRaises(CmdException) as cm:
            self.exec_cmd('set-rgw-endpoint', daemon_name='daemon1',
                          url='rgw1.example.com:8443')
        self.assertEqual(cm.exception.retcode, -errno.EINVAL)
        self.assertIn('Invalid RGW endpoint', str(cm.exception))
        self.assertNotIn('RGW_API_ENDPOINTS', self.CONFIG_KEY_DICT)


class RgwClientHelperTest(TestCase):
    def test_parse_frontend_config_1(self):
        self.assertEqual(_parse_frontend_config('beast port=8000'), (8000, False))

    def test_parse_frontend_config_2(self):
        self.assertEqual(_parse_frontend_config('beast port=80 port=8000'), (80, False))

    def test_parse_frontend_config_3(self):
        self.assertEqual(_parse_frontend_config('beast ssl_port=443 port=8000'), (443, True))

    def test_parse_frontend_config_4(self):
        self.assertEqual(_parse_frontend_config('beast endpoint=192.168.0.100:8000'), (8000, False))

    def test_parse_frontend_config_5(self):
        self.assertEqual(_parse_frontend_config('beast endpoint=[::1]'), (80, False))

    def test_parse_frontend_config_6(self):
        self.assertEqual(_parse_frontend_config(
            'beast ssl_endpoint=192.168.0.100:8443'), (8443, True))

    def test_parse_frontend_config_7(self):
        self.assertEqual(_parse_frontend_config('beast ssl_endpoint=192.168.0.100'), (443, True))

    def test_parse_frontend_config_8(self):
        self.assertEqual(_parse_frontend_config(
            'beast ssl_endpoint=[::1]:8443 endpoint=192.0.2.3:80'), (8443, True))

    def test_parse_frontend_config_9(self):
        self.assertEqual(_parse_frontend_config(
            'beast port=8080 endpoint=192.0.2.3:80'), (8080, False))

    def test_parse_frontend_config_10(self):
        self.assertEqual(_parse_frontend_config(
            'beast ssl_endpoint=192.0.2.3:8443 port=8080'), (8443, True))

    def test_parse_frontend_config_11(self):
        self.assertEqual(_parse_frontend_config('civetweb port=8000s'), (8000, True))

    def test_parse_frontend_config_12(self):
        self.assertEqual(_parse_frontend_config('civetweb port=443s port=8000'), (443, True))

    def test_parse_frontend_config_13(self):
        self.assertEqual(_parse_frontend_config('civetweb port=192.0.2.3:80'), (80, False))

    def test_parse_frontend_config_14(self):
        self.assertEqual(_parse_frontend_config('civetweb port=172.5.2.51:8080s'), (8080, True))

    def test_parse_frontend_config_15(self):
        self.assertEqual(_parse_frontend_config('civetweb port=[::]:8080'), (8080, False))

    def test_parse_frontend_config_16(self):
        self.assertEqual(_parse_frontend_config('civetweb port=ip6-localhost:80s'), (80, True))

    def test_parse_frontend_config_17(self):
        self.assertEqual(_parse_frontend_config('civetweb port=[2001:0db8::1234]:80'), (80, False))

    def test_parse_frontend_config_18(self):
        self.assertEqual(_parse_frontend_config('civetweb port=[::1]:8443s'), (8443, True))

    def test_parse_frontend_config_19(self):
        self.assertEqual(_parse_frontend_config('civetweb port=127.0.0.1:8443s+8000'), (8443, True))

    def test_parse_frontend_config_20(self):
        self.assertEqual(_parse_frontend_config('civetweb port=127.0.0.1:8080+443s'), (8080, False))

    def test_parse_frontend_config_21(self):
        with self.assertRaises(LookupError) as ctx:
            _parse_frontend_config('civetweb port=xyz')
        self.assertEqual(str(ctx.exception),
                         'Failed to determine RGW port from "civetweb port=xyz"')

    def test_parse_frontend_config_22(self):
        with self.assertRaises(LookupError) as ctx:
            _parse_frontend_config('civetweb')
        self.assertEqual(str(ctx.exception), 'Failed to determine RGW port from "civetweb"')

    def test_parse_frontend_config_23(self):
        with self.assertRaises(LookupError) as ctx:
            _parse_frontend_config('mongoose port=8080')
        self.assertEqual(str(ctx.exception),
                         'Failed to determine RGW port from "mongoose port=8080"')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_list_roles_includes_realm_zone(self, mock_cmd):
        mock_cmd.return_value = (0, {'Roles': []}, '')
        client = RgwClient.admin_instance()
        client.list_roles(account_id='RGW123')

        cmd = mock_cmd.call_args[0][0]
        self.assertEqual(cmd[:2], ['role', 'list'])
        self.assertIn('--account-id', cmd)
        self.assertIn('RGW123', cmd)
        self.assertIn('--rgw-realm', cmd)
        self.assertIn(client.daemon.realm_name, cmd)
        self.assertIn('--rgw-zone', cmd)
        self.assertIn(client.daemon.zone_name, cmd)


class TestDictToXML(TestCase):
    def test_empty_dict(self):
        result = RgwClient.dict_to_xml({})
        self.assertEqual(result, '')

    def test_empty_string(self):
        result = RgwClient.dict_to_xml("")
        self.assertEqual(result, '')

    def test_invalid_json_string(self):
        with self.assertRaises(DashboardException):
            RgwClient.dict_to_xml("invalid json")

    def test_simple_dict(self):
        data = {"name": "Foo", "age": 30}
        expected_xml = "<name>Foo</name>\n<age>30</age>\n"
        result = RgwClient.dict_to_xml(data)
        self.assertEqual(result, expected_xml)

    def test_nested_dict(self):
        data = {"person": {"name": "Foo", "age": 30}}
        expected_xml = "<person>\n<name>Foo</name>\n<age>30</age>\n</person>\n"
        result = RgwClient.dict_to_xml(data)
        self.assertEqual(result, expected_xml)

    def test_list_in_dict(self):
        data = {"names": ["Foo", "Boo"]}
        expected_xml = "<names>\nFoo</names>\n<names>\nBoo</names>\n"
        result = RgwClient.dict_to_xml(data)
        self.assertEqual(result, expected_xml)

    def test_rules_list_in_dict(self):
        data = {"Rules": [{"id": 1}, {"id": 2}]}
        expected_xml = "<Rule>\n<id>1</id>\n</Rule>\n<Rule>\n<id>2</id>\n</Rule>\n"
        result = RgwClient.dict_to_xml(data)
        self.assertEqual(result, expected_xml)

    def test_json_string(self):
        data = '{"name": "Foo", "age": 30}'
        expected_xml = "<name>Foo</name>\n<age>30</age>\n"
        result = RgwClient.dict_to_xml(data)
        self.assertEqual(result, expected_xml)


class TestAppendRgwRealmZone(TestCase):
    def test_append_rgw_realm_zone(self):
        daemon = Mock()
        daemon.realm_name = 'test_realm'
        daemon.zone_name = 'test_zone'
        cmd = ['role', 'list']
        append_rgw_realm_zone(cmd, daemon)
        self.assertEqual(
            cmd,
            ['role', 'list', '--rgw-realm', 'test_realm', '--rgw-zone', 'test_zone'])

        cmd = ['role', 'list']
        append_rgw_realm_zone(cmd, None)
        self.assertEqual(cmd, ['role', 'list'])

        daemon.realm_name = ''
        daemon.zone_name = ''
        cmd = ['role', 'list']
        append_rgw_realm_zone(cmd, daemon)
        self.assertEqual(cmd, ['role', 'list'])

    @patch('dashboard.services.rgw_client._get_daemons')
    def test_append_rgw_realm_zone_by_daemon_name(self, mock_get_daemons):
        daemon = Mock()
        daemon.realm_name = 'test_realm'
        daemon.zone_name = 'test_zone'
        mock_get_daemons.return_value = {'dummy-daemon': daemon}

        cmd = ['account', 'list']
        append_rgw_realm_zone(cmd, daemon_name='dummy-daemon')
        self.assertEqual(
            cmd,
            ['account', 'list', '--rgw-realm', 'test_realm', '--rgw-zone', 'test_zone'])
        mock_get_daemons.assert_called_once_with()


class RgwMultisiteTest(TestCase):
    """Test cases for RgwMultisite class with daemon_name parameter support."""

    def setUp(self):
        RgwStub.get_daemons()

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_get_sync_policy_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test get_sync_policy with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, {'groups': []}, '')

        multisite = RgwMultisite()
        result = multisite.get_sync_policy(bucket_name='test_bucket', daemon_name='test_daemon')

        self.assertEqual(result, {'groups': []})
        # Verify the command includes realm and zonegroup
        call_args = mock_send_command.call_args[0][0]
        self.assertIn('--rgw-realm', call_args)
        self.assertIn('test_realm', call_args)
        self.assertIn('--rgw-zonegroup', call_args)
        self.assertIn('test_zonegroup', call_args)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_get_sync_policy_group_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test get_sync_policy_group with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, {'id': 'test_group'}, '')

        multisite = RgwMultisite()
        result = multisite.get_sync_policy_group('test_group', daemon_name='test_daemon')

        self.assertEqual(result, {'id': 'test_group'})
        call_args = mock_send_command.call_args[0][0]
        self.assertIn('--rgw-realm', call_args)
        self.assertIn('test_realm', call_args)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_create_sync_policy_group_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test create_sync_policy_group with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, '', '')

        multisite = RgwMultisite()
        multisite.create_sync_policy_group('test_group', 'enabled', daemon_name='test_daemon')

        call_args = mock_send_command.call_args[0][0]
        self.assertIn('sync', call_args)
        self.assertIn('group', call_args)
        self.assertIn('create', call_args)
        self.assertIn('--rgw-realm', call_args)
        self.assertIn('test_realm', call_args)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_update_sync_policy_group_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test update_sync_policy_group with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, '', '')

        multisite = RgwMultisite()
        multisite.update_sync_policy_group('test_group', 'enabled', daemon_name='test_daemon')

        call_args = mock_send_command.call_args[0][0]
        self.assertIn('sync', call_args)
        self.assertIn('group', call_args)
        self.assertIn('modify', call_args)
        self.assertIn('--rgw-realm', call_args)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_remove_sync_policy_group_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test remove_sync_policy_group with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, '', '')

        multisite = RgwMultisite()
        multisite.remove_sync_policy_group('test_group', daemon_name='test_daemon')

        call_args = mock_send_command.call_args[0][0]
        self.assertIn('sync', call_args)
        self.assertIn('group', call_args)
        self.assertIn('remove', call_args)
        self.assertIn('--rgw-realm', call_args)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_create_sync_flow_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test create_sync_flow with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, '', '')

        multisite = RgwMultisite()
        # For symmetrical flow, need to provide zones with added zones
        multisite.create_sync_flow(
            'test_group', 'test_flow', 'symmetrical',
            zones={'added': ['zone1', 'zone2'], 'removed': []},
            daemon_name='test_daemon'
        )

        call_args = mock_send_command.call_args[0][0]
        self.assertIn('sync', call_args)
        self.assertIn('group', call_args)
        self.assertIn('flow', call_args)
        self.assertIn('create', call_args)
        self.assertIn('--rgw-realm', call_args)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_remove_sync_flow_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test remove_sync_flow with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, '', '')

        multisite = RgwMultisite()
        multisite.remove_sync_flow(
            'test_group', 'test_flow', 'symmetrical',
            daemon_name='test_daemon'
        )

        call_args = mock_send_command.call_args[0][0]
        self.assertIn('sync', call_args)
        self.assertIn('group', call_args)
        self.assertIn('flow', call_args)
        self.assertIn('remove', call_args)
        self.assertIn('--rgw-realm', call_args)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_create_sync_pipe_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test create_sync_pipe with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, '', '')

        multisite = RgwMultisite()
        multisite.create_sync_pipe(
            'test_group', 'test_pipe',
            {'added': ['zone1'], 'removed': []},
            {'added': ['zone2'], 'removed': []},
            'source_bucket',
            daemon_name='test_daemon'
        )

        call_args = mock_send_command.call_args[0][0]
        self.assertIn('sync', call_args)
        self.assertIn('group', call_args)
        self.assertIn('pipe', call_args)
        self.assertIn('create', call_args)
        self.assertIn('--rgw-realm', call_args)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.services.rgw_client._get_daemons')
    def test_remove_sync_pipe_with_daemon_name(self, mock_get_daemons, mock_send_command):
        """Test remove_sync_pipe with daemon_name parameter."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        mock_send_command.return_value = (0, '', '')

        multisite = RgwMultisite()
        multisite.remove_sync_pipe(
            'test_group', 'test_pipe',
            source_zones=['zone1'],
            destination_zones=['zone2'],
            daemon_name='test_daemon'
        )

        call_args = mock_send_command.call_args[0][0]
        self.assertIn('sync', call_args)
        self.assertIn('group', call_args)
        self.assertIn('pipe', call_args)
        self.assertIn('remove', call_args)
        self.assertIn('--rgw-realm', call_args)

    @patch('dashboard.services.rgw_client._get_daemons')
    def test_get_zonegroup_from_daemon(self, mock_get_daemons):
        """Test get_zonegroup_from_daemon method."""
        mock_daemon = Mock()
        mock_daemon.zonegroup_name = 'test_zonegroup'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        multisite = RgwMultisite()
        result = multisite.get_zonegroup_from_daemon('test_daemon')

        self.assertEqual(result, 'test_zonegroup')

    @patch('dashboard.services.rgw_client._get_daemons')
    def test_get_zonegroup_from_daemon_not_found(self, mock_get_daemons):
        """Test get_zonegroup_from_daemon with non-existent daemon."""
        mock_get_daemons.return_value = {}

        multisite = RgwMultisite()
        result = multisite.get_zonegroup_from_daemon('non_existent_daemon')

        self.assertIsNone(result)

    @patch('dashboard.services.rgw_client._get_daemons')
    def test_get_realm_from_daemon(self, mock_get_daemons):
        """Test get_realm_from_daemon method."""
        mock_daemon = Mock()
        mock_daemon.realm_name = 'test_realm'
        mock_get_daemons.return_value = {'test_daemon': mock_daemon}

        multisite = RgwMultisite()
        result = multisite.get_realm_from_daemon('test_daemon')

        self.assertEqual(result, 'test_realm')

    @patch('dashboard.services.rgw_client._get_daemons')
    def test_get_realm_from_daemon_not_found(self, mock_get_daemons):
        """Test get_realm_from_daemon with non-existent daemon."""
        mock_get_daemons.return_value = {}

        multisite = RgwMultisite()
        result = multisite.get_realm_from_daemon('non_existent_daemon')

        self.assertIsNone(result)
