# -*- coding: utf-8 -*-
# pylint: disable=C0302
# pylint: disable=too-many-public-methods
import errno
from unittest import TestCase
from unittest.mock import Mock, patch

import rados

from .. import mgr
from ..exceptions import DashboardException
from ..services.rgw_client import NoRgwDaemonsException, RgwClient, \
    RgwMultisite, _determine_rgw_addr, _get_daemons, _parse_frontend_config, \
    append_rgw_realm_zone
from ..services.service import NoCredentialsException
from ..settings import Settings
from ..tests import CLICommandTestMixin, RgwStub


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

    @patch.object(mgr, 'send_rgwadmin_command', return_value=(0, '', ''))
    def test_get_multisite_sync_status(self, send):
        multisite = RgwMultisite()

        multisite.get_multisite_sync_status()
        send.assert_called_with(['sync', 'status'], False)

        send.reset_mock()
        with self.assertRaises(DashboardException) as cm:
            multisite.get_multisite_sync_status('')
        self.assertEqual(400, cm.exception.status)
        send.assert_not_called()

        multisite.get_multisite_sync_status('daemon1')
        send.assert_called_with(['sync', 'status', '--rgw-realm', 'realm1'], False)

        with self.assertRaises(DashboardException) as cm:
            multisite.get_multisite_sync_status('nosuchdaemon')
        self.assertEqual(404, cm.exception.status)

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
            ('COMPLIANCE', 'null', None, 'must be a non-negative integer'),
            ('COMPLIANCE', None, 'null', 'must be a non-negative integer'),
            ('COMPLIANCE', -1, None, 'must be a non-negative integer'),
            ('COMPLIANCE', None, -1, 'must be a non-negative integer'),
            ('COMPLIANCE', 1, 1, 'You can\'t specify both at the same time'),
            ('COMPLIANCE', None, None, 'You must specify at least one'),
            ('COMPLIANCE', '', '', 'You must specify at least one'),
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

    @patch('dashboard.rest_client.RestClient.do_request')
    def test_set_bucket_locking_rule(self, do_request):
        instance = RgwClient.admin_instance()
        test_params = [
            ('COMPLIANCE', 0, None, False),
            ('COMPLIANCE', '0', None, False),
            ('COMPLIANCE', 0, 0, False),
            (None, '0', None, False),
            ('COMPLIANCE', '1', None, True),
            ('COMPLIANCE', '0', '1', True),
        ]
        for mode, days, years, has_rule in test_params:
            with self.subTest(mode=mode, days=days, years=years):
                do_request.reset_mock()
                instance.set_bucket_locking('test', mode, days, years)
                do_request.assert_called_once()
                self.assertIn('<ObjectLockEnabled>Enabled</ObjectLockEnabled>',
                              str(do_request.call_args))
                self.assertEqual('<Rule>' in str(do_request.call_args), has_rule)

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

    def _plant_duplicate_daemon_id(self):
        daemons = mgr.get('service_map')['services']['rgw']['daemons']
        daemons['6666'] = {'addr': '203.0.113.9:49774/1534999298',
                           'metadata': dict(daemons['5297']['metadata'])}

    def test_get_daemons_rejects_duplicate_id(self):
        self._plant_duplicate_daemon_id()
        with self.assertRaises(DashboardException) as cm:
            _get_daemons()
        self.assertEqual(cm.exception.status, 503)

    def test_admin_instance_rejects_duplicate_id(self):
        self._plant_duplicate_daemon_id()
        with self.assertRaises(DashboardException) as cm:
            RgwClient.admin_instance()
        self.assertEqual(cm.exception.status, 503)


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


class RgwMultisiteRealmPropagationTest(TestCase):
    """The realm must be forwarded to radosgw-admin for non-default entities."""

    @staticmethod
    def _cmds(mock_send):
        return [c[0][0] for c in mock_send.call_args_list]

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_zone_passes_realm(self, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().delete_zone('z1', 'false', [], 'zg1', 'realm1')
        cmds = self._cmds(mock_send)
        rm_cmd = next(c for c in cmds if c[:2] == ['zonegroup', 'remove'])
        del_cmd = next(c for c in cmds if c[:2] == ['zone', 'delete'])
        for cmd in (rm_cmd, del_cmd):
            self.assertEqual(cmd[cmd.index('--rgw-realm') + 1], 'realm1')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_zone_without_realm_unchanged(self, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().delete_zone('z1', 'false', [], 'zg1')
        for cmd in self._cmds(mock_send):
            self.assertNotIn('--rgw-realm', cmd)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_zonegroup_with_pools_passes_realm_to_zone_delete(self, mock_send):
        mock_send.return_value = (0, {'zones': [{'name': 'z1'}]}, '')
        RgwMultisite().delete_zonegroup('zg1', 'true', [], 'realm1')
        cmds = self._cmds(mock_send)
        zone_delete = next(c for c in cmds if c[:2] == ['zone', 'delete'])
        self.assertEqual(zone_delete[zone_delete.index('--rgw-realm') + 1], 'realm1')

    @staticmethod
    def _fake_admin(responses):
        """radosgw-admin stub: the first two words of the command select the response."""
        def fake(cmd, *_args):
            return (0, responses.get(tuple(cmd[:2]), ''), '')
        return fake

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_master_zonegroup_is_rejected(self, mock_send):
        mock_send.side_effect = self._fake_admin({
            ('zonegroup', 'get'): {'is_master': True, 'zones': [{'name': 'z1'}]}})
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisite().delete_zonegroup('zg1', 'true', [], 'realm1')
        self.assertEqual(ctx.exception.status, 400)
        self.assertIn('master zonegroup', str(ctx.exception))
        cmds = self._cmds(mock_send)
        self.assertFalse(any(c[:2] in (['zonegroup', 'delete'], ['zone', 'delete'])
                             for c in cmds))

    @patch('dashboard.services.rgw_client.mgr.rados')
    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_non_master_zonegroup_with_zones_and_pools(self, mock_send, mock_rados):
        mock_rados.pool_exists.return_value = True
        mock_send.side_effect = self._fake_admin({
            ('zonegroup', 'get'): {'is_master': False, 'zones': [{'name': 'z1'}]}})
        RgwMultisite().delete_zonegroup('zg1', 'true', ['z1.rgw.log'], 'realm1')
        order = [c[:2] for c in self._cmds(mock_send)]
        self.assertLess(order.index(['zonegroup', 'delete']), order.index(['zone', 'delete']))
        mock_rados.delete_pool.assert_called_once_with('z1.rgw.log')

    @patch('dashboard.services.rgw_client.mgr.rados')
    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_non_master_zonegroup_keeps_pools_by_default(self, mock_send, mock_rados):
        mock_send.side_effect = self._fake_admin({
            ('zonegroup', 'get'): {'is_master': False, 'zones': [{'name': 'z1'}]}})
        RgwMultisite().delete_zonegroup('zg1', 'false', ['z1.rgw.log'], 'realm1')
        cmds = self._cmds(mock_send)
        self.assertFalse(any(c[:2] == ['zone', 'delete'] for c in cmds))
        mock_rados.delete_pool.assert_not_called()

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_master_zone_is_rejected(self, mock_send):
        mock_send.side_effect = self._fake_admin({
            ('zonegroup', 'get'): {'master_zone': 'id1',
                                   'zones': [{'id': 'id1', 'name': 'z1'},
                                             {'id': 'id2', 'name': 'z2'}]}})
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisite().delete_zone('z1', 'true', [], 'zg1', 'realm1')
        self.assertEqual(ctx.exception.status, 400)
        self.assertIn('master zone', str(ctx.exception))
        cmds = self._cmds(mock_send)
        self.assertFalse(any(c[:2] in (['zonegroup', 'remove'], ['zone', 'delete'])
                             for c in cmds))

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_non_master_zone_is_allowed(self, mock_send):
        mock_send.side_effect = self._fake_admin({
            ('zonegroup', 'get'): {'master_zone': 'id1',
                                   'zones': [{'id': 'id1', 'name': 'z1'},
                                             {'id': 'id2', 'name': 'z2'}]}})
        RgwMultisite().delete_zone('z2', 'false', [], 'zg1', 'realm1')
        self.assertTrue(any(c[:2] == ['zone', 'delete'] for c in self._cmds(mock_send)))

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_master_zone_without_zonegroup_is_rejected(self, mock_send):
        mock_send.side_effect = self._fake_admin({
            ('zone', 'get'): {'id': 'id1', 'name': 'z1'},
            ('zonegroup', 'list'): {'zonegroups': ['zg1']},
            ('zonegroup', 'get'): {'master_zone': 'id1',
                                   'zones': [{'id': 'id1', 'name': 'z1'},
                                             {'id': 'id2', 'name': 'z2'}]}})
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisite().delete_zone('z1', 'true', [])
        self.assertEqual(ctx.exception.status, 400)
        self.assertIn('master zone', str(ctx.exception))
        self.assertFalse(any(c[:2] in (['zonegroup', 'remove'], ['zone', 'delete'])
                             for c in self._cmds(mock_send)))

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_non_master_zone_without_zonegroup_is_allowed(self, mock_send):
        mock_send.side_effect = self._fake_admin({
            ('zone', 'get'): {'id': 'id2', 'name': 'z2'},
            ('zonegroup', 'list'): {'zonegroups': ['zg1']},
            ('zonegroup', 'get'): {'master_zone': 'id1',
                                   'zones': [{'id': 'id1', 'name': 'z1'},
                                             {'id': 'id2', 'name': 'z2'}]}})
        RgwMultisite().delete_zone('z2', 'false', [])
        self.assertTrue(any(c[:2] == ['zone', 'delete'] for c in self._cmds(mock_send)))

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_realm_propagates_zonegroup_lookup_failure(self, mock_send):
        def fake(cmd, *_args):
            if cmd[:2] == ['zonegroup', 'get']:
                return (1, '', 'error')
            return (0, {'id': 'realm-id', 'zonegroups': ['zg1']}, '')
        mock_send.side_effect = fake
        with self.assertRaises(DashboardException):
            RgwMultisite().delete_realm('realm1')
        self.assertFalse(any(c[:2] == ['realm', 'rm'] for c in self._cmds(mock_send)))

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_realm_with_zonegroups_is_rejected(self, mock_send):
        mock_send.side_effect = self._fake_admin({
            ('realm', 'get'): {'id': 'realm-id'},
            ('zonegroup', 'list'): {'zonegroups': ['zg1', 'other']},
            ('zonegroup', 'get'): {'realm_id': 'realm-id'}})
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisite().delete_realm('realm1')
        self.assertEqual(ctx.exception.status, 400)
        self.assertIn('zg1', str(ctx.exception))
        self.assertFalse(any(c[:2] == ['realm', 'rm'] for c in self._cmds(mock_send)))

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_realm_ignores_zonegroups_of_other_realms(self, mock_send):
        # 'zonegroup list' is not scoped to the realm
        mock_send.side_effect = self._fake_admin({
            ('realm', 'get'): {'id': 'realm-id'},
            ('zonegroup', 'list'): {'zonegroups': ['other']},
            ('zonegroup', 'get'): {'realm_id': 'another-realm-id'}})
        RgwMultisite().delete_realm('realm1')
        self.assertTrue(any(c[:2] == ['realm', 'rm'] for c in self._cmds(mock_send)))

    @patch('dashboard.services.rgw_client.mgr.rados')
    def test_delete_pools_reports_all_pools_that_cannot_be_deleted(self, mock_rados):
        mock_rados.pool_exists.return_value = True
        mock_rados.delete_pool.side_effect = [rados.Error('denied', errno=errno.EPERM), None,
                                              rados.Error('denied', errno=errno.EPERM)]
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisite().delete_pools(['p1', 'p2', 'p3'])
        # every pool is tried, the failures are named in the message
        self.assertEqual(mock_rados.delete_pool.call_count, 3)
        self.assertIn('p1, p3', str(ctx.exception))
        self.assertIn('mon_allow_pool_delete', str(ctx.exception))
        self.assertNotIn('p2', str(ctx.exception))

    @patch('dashboard.services.rgw_client.mgr.rados')
    def test_delete_pools_ignores_missing_pools(self, mock_rados):
        mock_rados.pool_exists.return_value = False
        RgwMultisite().delete_pools(['p1'])
        mock_rados.delete_pool.assert_not_called()

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_add_or_remove_zone_passes_realm(self, mock_send):
        mock_send.return_value = (0, '', '')
        multisite = RgwMultisite()
        multisite.add_or_remove_zone('zg1', 'z1', 'add', 'realm1')
        multisite.add_or_remove_zone('zg1', 'z1', 'remove', 'realm1')
        cmds = self._cmds(mock_send)
        for sub in ('add', 'remove'):
            cmd = next(c for c in cmds if c[:2] == ['zonegroup', sub])
            self.assertEqual(cmd[cmd.index('--rgw-realm') + 1], 'realm1')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_placement_targets_by_zonegroup_passes_realm(self, mock_send):
        mock_send.return_value = (0, [], '')
        RgwMultisite().get_placement_targets_by_zonegroup('zg1', 'realm1')
        cmd = self._cmds(mock_send)[0]
        self.assertEqual(cmd[cmd.index('--rgw-realm') + 1], 'realm1')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_placement_by_placement_id_targets_given_zonegroup(self, mock_send):
        mock_send.return_value = (0, {}, '')
        multisite = RgwMultisite()
        multisite.get_placement_by_placement_id('p1', 'zg2')
        cmd = self._cmds(mock_send)[0]
        self.assertEqual(cmd[cmd.index('--rgw-zonegroup') + 1], 'zg2')
        mock_send.reset_mock()
        multisite.get_placement_by_placement_id('p1')
        self.assertNotIn('--rgw-zonegroup', self._cmds(mock_send)[0])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_delete_placement_targets_targets_given_zonegroup(self, mock_send):
        mock_send.return_value = (0, {'realms': []}, '')
        with patch.object(RgwMultisite, 'ensure_realm_and_sync_period'):
            RgwMultisite().delete_placement_targets('p1', 'sc', '', 'realm1', 'zg2')
        cmd = next(c for c in self._cmds(mock_send) if c[:3] == ['zonegroup', 'placement', 'rm'])
        self.assertEqual(cmd[cmd.index('--rgw-zonegroup') + 1], 'zg2')
        self.assertEqual(cmd[cmd.index('--rgw-realm') + 1], 'realm1')

    @patch.object(RgwMultisite, 'update_period')
    @patch.object(RgwMultisite, 'list_realms', return_value={'realms': ['realm1']})
    @patch.object(RgwMultisite, 'get_realm_from_zonegroup', return_value='realm1')
    def test_ensure_realm_and_sync_period_resolves_realm_from_zonegroup(
            self, _mock_resolve, _mock_list, mock_update):
        RgwMultisite().ensure_realm_and_sync_period(zonegroup_name='zg1')
        mock_update.assert_called_once_with(realm_name='realm1')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    @patch.object(RgwMultisite, 'get_realm_from_zonegroup', return_value='realm1')
    def test_edit_zonegroup_resolves_realm_when_omitted(
            self, mock_resolve, mock_modify, _mock_pts, mock_send):
        mock_send.return_value = (0, '', '')
        with patch.object(RgwMultisite, 'update_period') as mock_update:
            RgwMultisite().edit_zonegroup(None, 'zg1', 'zg1_renamed')
            mock_resolve.assert_called_once_with('zg1')
            mock_update.assert_called_with(realm_name='realm1')
            mock_modify.assert_called_once_with('realm1', 'zg1_renamed', '', '', '')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['z1']})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'default_info': 'other-id'})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'id': 'zg-id', 'master_zone': 'z-id', 'zones': [{'id': 'z-id', 'name': 'z1'}]})
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    def test_edit_zonegroup_default_sets_master_zone_default(
            self, _mock_modify, _mock_pts, _mock_zg, _mock_zgs, _mock_zones, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().edit_zonegroup('realm1', 'zg1', 'zg1', default='true')
        self.assertEqual(mock_send.call_args[0][0], ['zone', 'default', '--zone-id', 'z-id'])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['z1']})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'default_info': 'zg-id'})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'id': 'zg-id', 'master_zone': 'z-id', 'zones': [{'id': 'z-id', 'name': 'z1'}]})
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    def test_edit_zonegroup_already_default_leaves_default_zone(
            self, _mock_modify, _mock_pts, _mock_zg, _mock_zgs, _mock_zones, mock_send):
        RgwMultisite().edit_zonegroup('realm1', 'zg1', 'zg1', default='true')
        mock_send.assert_not_called()

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['z1']})
    @patch.object(RgwMultisite, 'list_zonegroups')
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'id': 'zg-id', 'master_zone': 'z-id', 'zones': [{'id': 'z-id', 'name': 'z1'}]})
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    def test_edit_zonegroup_scoped_realm_default_leaves_default_zone(
            self, _mock_modify, _mock_pts, _mock_zg, mock_zgs, _mock_zones, mock_send):
        mock_zgs.return_value = {'default_info': 'zg-id'}
        RgwMultisite().edit_zonegroup('realm2', 'zg1', 'zg1', default='true')
        mock_zgs.assert_called_with(realm_name='realm2')
        mock_send.assert_not_called()

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['z1']})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'default_info': 'other-id'})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'id': 'zg-id', 'master_zone': 'remote-id', 'zones': [{'id': 'remote-id', 'name': 'z2'}]})
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    def test_edit_zonegroup_default_rejected_without_local_zone(
            self, mock_modify, _mock_pts, _mock_zg, _mock_zgs, _mock_zones, mock_send):
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisite().edit_zonegroup('realm1', 'zg1', 'zg1', default='true')
        self.assertEqual(ctx.exception.status, 400)
        # nothing may be changed, otherwise the cluster is left half-applied
        mock_modify.assert_not_called()
        mock_send.assert_not_called()

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['z2']})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'default_info': 'other-id'})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'id': 'zg-id', 'master_zone': 'remote-id',
        'zones': [{'id': 'remote-id', 'name': 'z1'}, {'id': 'local-id', 'name': 'z2'}]})
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    def test_edit_zonegroup_default_uses_local_zone_when_master_not_local(
            self, _mock_modify, _mock_pts, _mock_zg, _mock_zgs, _mock_zones, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().edit_zonegroup('realm1', 'zg1', 'zg1', default='true')
        self.assertEqual(mock_send.call_args[0][0], ['zone', 'default', '--zone-id', 'local-id'])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['z1', 'z2']})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'default_info': 'other-id'})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'id': 'zg-id', 'master_zone': 'remote-id',
        'zones': [{'id': 'id-z1', 'name': 'z1'}, {'id': 'id-z2', 'name': 'z2'}]})
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    def test_edit_zonegroup_avoids_selecting_removed_zone(
            self, _mock_modify, _mock_pts, _mock_zg, _mock_zgs, _mock_zones, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().edit_zonegroup('realm1', 'zg1', 'zg1', default='true', remove_zones=['z1'])
        self.assertEqual(
            mock_send.call_args_list[0][0][0], ['zone', 'default', '--zone-id', 'id-z2'])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['z1']})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'default_info': 'other-id'})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'id': 'zg-id', 'master_zone': 'remote-id',
        'zones': [{'id': 'id-z1', 'name': 'z1'}]})
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    def test_edit_zonegroup_all_local_zones_removed_raises(
            self, mock_modify, _mock_pts, _mock_zg, _mock_zgs, _mock_zones, mock_send):
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisite().edit_zonegroup(
                'realm1', 'zg1', 'zg1', default='true', remove_zones=['z1'])
        self.assertEqual(ctx.exception.status, 400)
        mock_modify.assert_not_called()
        mock_send.assert_not_called()

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'list_zones',
                  return_value={'zones': ['z1'], 'default_info': 'prev-id'})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'default_info': 'other-id'})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'id': 'zg-id', 'master_zone': 'z-id', 'zones': [{'id': 'z-id', 'name': 'z1'}]})
    @patch.object(RgwMultisite, 'modify_zonegroup',
                  side_effect=DashboardException(msg='boom', component='rgw'))
    def test_edit_zonegroup_default_failure_restores_previous_default_zone(
            self, _mock_modify, _mock_zg, _mock_zgs, _mock_zones, mock_send):
        mock_send.return_value = (0, '', '')
        with self.assertRaises(DashboardException):
            RgwMultisite().edit_zonegroup('realm1', 'zg1', 'zg1', default='true')
        cmds = self._cmds(mock_send)
        self.assertEqual(cmds[0], ['zone', 'default', '--zone-id', 'z-id'])
        self.assertEqual(cmds[-1], ['zone', 'default', '--zone-id', 'prev-id'])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'update_period')
    def test_add_placement_targets_storage_class_zone_passes_realm(self, _mock_period, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().add_placement_targets_storage_class_zone(
            'z1', 'pt', 'dp', 'ip', 'dep', 'sc', 'dpc', '', 'realm1', 'zg1')
        cmd = self._cmds(mock_send)[0]
        self.assertEqual(cmd[cmd.index('--rgw-realm') + 1], 'realm1')
        self.assertEqual(cmd[cmd.index('--rgw-zonegroup') + 1], 'zg1')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'get_placement_targets_by_zonegroup', return_value=[])
    @patch.object(RgwMultisite, 'modify_zonegroup')
    def test_edit_zonegroup_not_default_leaves_default_zone(
            self, _mock_modify, _mock_pts, mock_send):
        RgwMultisite().edit_zonegroup('realm1', 'zg1', 'zg1', default='false')
        mock_send.assert_not_called()

    @patch.object(RgwMultisite, 'get_zonegroup', return_value={'realm_id': 'r-id'})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'zonegroups': ['zg1']})
    @patch.object(RgwMultisite, 'get_realm', return_value={'id': 'r-id', 'name': 'realm1'})
    @patch.object(RgwMultisite, 'list_realms', return_value={'realms': ['realm1']})
    def test_get_realm_from_zonegroup(self, _realms, _realm, mock_zgs, mock_zg):
        self.assertEqual(RgwMultisite().get_realm_from_zonegroup('zg1'), 'realm1')
        mock_zgs.assert_called_once_with(realm_name='realm1')
        mock_zg.assert_called_once_with('zg1', 'realm1')

    @patch.object(RgwMultisite, 'get_zonegroup', return_value={'realm_id': 'r2-id'})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'zonegroups': ['zg1']})
    @patch.object(RgwMultisite, 'get_realm', side_effect=[
        {'id': 'r1-id', 'name': 'realm1'}, {'id': 'r2-id', 'name': 'realm2'}])
    @patch.object(RgwMultisite, 'list_realms', return_value={'realms': ['realm1', 'realm2']})
    def test_get_realm_from_zonegroup_ignores_zonegroup_of_other_realm(
            self, _realms, _realm, _zgs, _mock_zg):
        # the zonegroup returned for realm1 is owned by realm2, so only realm2 matches
        self.assertEqual(RgwMultisite().get_realm_from_zonegroup('zg1'), 'realm2')

    @patch.object(RgwMultisite, 'get_zonegroup', side_effect=[
        {'realm_id': 'r1-id'}, {'realm_id': 'r2-id'}])
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'zonegroups': ['zg1']})
    @patch.object(RgwMultisite, 'get_realm', side_effect=[
        {'id': 'r1-id', 'name': 'realm1'}, {'id': 'r2-id', 'name': 'realm2'}])
    @patch.object(RgwMultisite, 'list_realms', return_value={'realms': ['realm1', 'realm2']})
    def test_get_realm_from_zonegroup_ambiguous_raises(self, _realms, _realm, _zgs, _mock_zg):
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisite().get_realm_from_zonegroup('zg1')
        self.assertEqual(ctx.exception.status, 400)

    @patch.object(RgwMultisite, 'list_realms', return_value={'realms': []})
    def test_get_realm_from_zonegroup_standalone(self, _realms):
        self.assertIsNone(RgwMultisite().get_realm_from_zonegroup('zg1'))

    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'zonegroups': ['other']})
    @patch.object(RgwMultisite, 'get_realm', return_value={'id': 'r-id', 'name': 'realm1'})
    @patch.object(RgwMultisite, 'list_realms', return_value={'realms': ['realm1']})
    def test_get_realm_from_zonegroup_not_in_any_realm(self, _realms, _realm, _zgs):
        self.assertIsNone(RgwMultisite().get_realm_from_zonegroup('zg1'))

    @patch.object(RgwMultisite, 'get_realm',
                  side_effect=DashboardException(msg='boom', component='rgw'))
    @patch.object(RgwMultisite, 'list_realms', return_value={'realms': ['realm1']})
    def test_get_realm_from_zonegroup_error_is_raised(self, _realms, _realm):
        with self.assertRaises(DashboardException):
            RgwMultisite().get_realm_from_zonegroup('zg1')

    @patch('dashboard.services.rgw_client._get_daemons')
    def test_get_realm_from_zone_via_daemon(self, mock_get_daemons):
        daemon = Mock()
        daemon.zone_name = 'z1'
        daemon.realm_name = 'realm1'
        mock_get_daemons.return_value = {'d': daemon}
        self.assertEqual(RgwMultisite().get_realm_from_zone('z1'), 'realm1')

    @patch.object(RgwMultisite, 'get_realm_period', return_value={
        'period_map': {'zonegroups': [{'zones': [{'name': 'z1', 'id': 'z-id'}]}]}})
    @patch.object(RgwMultisite, 'get_all_realms_info',
                  return_value={'realms': [{'name': 'realm1'}]})
    @patch('dashboard.services.rgw_client._get_daemons', return_value={})
    def test_get_realm_from_zone_via_period(self, _daemons, _realms, _period):
        self.assertEqual(RgwMultisite().get_realm_from_zone('z1'), 'realm1')

    @patch.object(RgwMultisite, 'get_all_realms_info',
                  side_effect=DashboardException(msg='boom', component='rgw'))
    @patch('dashboard.services.rgw_client._get_daemons', return_value={})
    def test_get_realm_from_zone_error_is_raised(self, _daemons, _realms):
        with self.assertRaises(DashboardException):
            RgwMultisite().get_realm_from_zone('z1')

    def test_get_realm_from_zone_without_name(self):
        self.assertIsNone(RgwMultisite().get_realm_from_zone())

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'get_realm', return_value={'id': 'realm-id'})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'zonegroups': ['zg1']})
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['default_zone1']})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'name': 'zg1', 'is_master': True, 'master_zone': 'z-id', 'realm_id': 'realm-id',
        'zones': [{'name': 'default_zone1', 'id': 'z-id'}, {'name': 'zone1', 'id': 'other'}]})
    def test_update_period_pins_local_master_zone(self, _zg, _zones, _zgs, _realm, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().update_period(realm_name='realm1')
        cmd = mock_send.call_args[0][0]
        self.assertEqual(cmd[cmd.index('--rgw-zone') + 1], 'default_zone1')
        self.assertEqual(cmd[cmd.index('--rgw-zonegroup') + 1], 'zg1')
        self.assertEqual(cmd[cmd.index('--rgw-realm') + 1], 'realm1')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'get_realm', return_value={'id': 'realm-id'})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'zonegroups': ['zg1']})
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['zone1']})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'name': 'zg1', 'is_master': True, 'master_zone': 'remote-id', 'realm_id': 'realm-id',
        'zones': [{'name': 'remote_zone', 'id': 'remote-id'}]})
    def test_update_period_master_zone_not_local_keeps_default(
            self, _zg, _zones, _zgs, _realm, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().update_period(realm_name='realm1')
        cmd = mock_send.call_args[0][0]
        self.assertNotIn('--rgw-zone', cmd)
        self.assertNotIn('--rgw-zonegroup', cmd)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'get_realm', return_value={'id': 'realm-id'})
    @patch.object(RgwMultisite, 'list_zonegroups', return_value={'zonegroups': ['zg1']})
    @patch.object(RgwMultisite, 'list_zones', return_value={'zones': ['zone1']})
    @patch.object(RgwMultisite, 'get_zonegroup', return_value={
        'name': 'zg1', 'is_master': True, 'master_zone': 'old-master-id',
        'realm_id': 'realm-id', 'zones': [{'name': 'zone1', 'id': 'other-id'}]})
    def test_update_period_removed_master_zone_not_pinned(
            self, _zg, _zones, _zgs, _realm, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().update_period(realm_name='realm1')
        cmd = mock_send.call_args[0][0]
        self.assertNotIn('--rgw-zone', cmd)
        self.assertNotIn('--rgw-zonegroup', cmd)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch.object(RgwMultisite, 'get_realm', return_value={'id': 'realm-id'})
    @patch.object(RgwMultisite, 'list_zonegroups',
                  return_value={'zonegroups': ['other_zg', 'norealm_zg', 'zg1']})
    @patch.object(RgwMultisite, 'list_zones',
                  return_value={'zones': ['other_zone', 'norealm_zone', 'zone_a']})
    def test_update_period_ignores_zonegroups_of_other_realms(
            self, _zones, _zgs, _realm, mock_send):
        """'zonegroup list' is not realm scoped: a master zonegroup of another realm
        (or of no realm) must never decide which site commits the period."""
        zonegroups = {
            'other_zg': {'name': 'other_zg', 'is_master': True, 'master_zone': 'o-id',
                         'realm_id': 'other-realm-id',
                         'zones': [{'name': 'other_zone', 'id': 'o-id'}]},
            'norealm_zg': {'name': 'norealm_zg', 'is_master': True, 'master_zone': 'n-id',
                           'realm_id': '',
                           'zones': [{'name': 'norealm_zone', 'id': 'n-id'}]},
            'zg1': {'name': 'zg1', 'is_master': True, 'master_zone': 'a-id',
                    'realm_id': 'realm-id', 'zones': [{'name': 'zone_a', 'id': 'a-id'}]},
        }
        mock_send.return_value = (0, '', '')
        with patch.object(RgwMultisite, 'get_zonegroup',
                          side_effect=lambda name, realm=None: zonegroups[name]):
            RgwMultisite().update_period(realm_name='realm1')
        cmd = mock_send.call_args[0][0]
        self.assertEqual(cmd[cmd.index('--rgw-zone') + 1], 'zone_a')
        self.assertEqual(cmd[cmd.index('--rgw-zonegroup') + 1], 'zg1')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_update_period_without_realm_unchanged(self, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().update_period()
        self.assertEqual(mock_send.call_args[0][0], ['period', 'update', '--commit'])


class RgwStorageClassZoneTest(TestCase):
    """zone placement add/modify validate against a zonegroup; it must be the right one."""

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_add_storage_class_zone_targets_given_zonegroup(self, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().add_storage_class_zone('z1', 'default-placement', 'SC', 'pool', '', 'zg2')
        cmd = mock_send.call_args[0][0]
        self.assertEqual(cmd[cmd.index('--rgw-zonegroup') + 1], 'zg2')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_edit_storage_class_zone_targets_given_zonegroup(self, mock_send):
        mock_send.return_value = (0, '', '')
        RgwMultisite().edit_storage_class_zone('z1', 'default-placement', 'SC', 'pool', '', 'zg2')
        cmd = mock_send.call_args[0][0]
        self.assertEqual(cmd[cmd.index('--rgw-zonegroup') + 1], 'zg2')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_storage_class_zone_without_zonegroup_unchanged(self, mock_send):
        mock_send.return_value = (0, '', '')
        multisite = RgwMultisite()
        multisite.add_storage_class_zone('z1', 'default-placement', 'SC', 'pool', '')
        multisite.edit_storage_class_zone('z1', 'default-placement', 'SC', 'pool', '')
        for call in mock_send.call_args_list:
            self.assertNotIn('--rgw-zonegroup', call[0][0])

    @patch.object(RgwMultisite, 'update_period')
    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_edit_zone_placement_targets_given_zonegroup(self, mock_send, _mock_update):
        mock_send.return_value = (0, '', '')
        RgwMultisite().edit_zone('z1', 'z1', 'zg2', placement_target='default-placement',
                                 data_pool='dp', index_pool='ip', data_extra_pool='ep',
                                 storage_class='SC', data_pool_class='dpc')
        cmd = next(c[0][0] for c in mock_send.call_args_list
                   if c[0][0][:3] == ['zone', 'placement', 'add'])
        self.assertEqual(cmd[cmd.index('--rgw-zonegroup') + 1], 'zg2')

    @patch.object(RgwMultisite, 'update_period')
    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_modify_zone_tier_type(self, mock_send, _mock_update):
        mock_send.return_value = (0, '', '')
        multisite = RgwMultisite()

        # None means no change: --tier-type must be omitted
        multisite.modify_zone('z1', 'zg1', '', '', '', None, None, tier_type=None)
        self.assertNotIn('--tier-type', mock_send.call_args[0][0])

        # empty string resets to the default sync module
        multisite.modify_zone('z1', 'zg1', '', '', '', None, None, tier_type='')
        cmd = mock_send.call_args[0][0]
        self.assertEqual(cmd[cmd.index('--tier-type') + 1], '')

        multisite.modify_zone('z1', 'zg1', '', '', '', None, None, tier_type='archive')
        cmd = mock_send.call_args[0][0]
        self.assertEqual(cmd[cmd.index('--tier-type') + 1], 'archive')

    @patch.object(RgwMultisite, 'update_period')
    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_modify_zone_sync_from_empty_string(self, mock_send, _mock_update):
        mock_send.return_value = (0, '', '')
        multisite = RgwMultisite()
        multisite.modify_zone('z1', 'zg1', '', '', '', None, None, sync_from='')
        cmd = mock_send.call_args[0][0]
        self.assertEqual(cmd[cmd.index('--sync-from') + 1], '')

    @patch.object(RgwMultisite, 'update_period')
    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_create_zone_sync_from_empty_string(self, mock_send, _mock_update):
        mock_send.return_value = (0, '', '')
        multisite = RgwMultisite()
        multisite.create_zone('z1', 'zg1', False, False, '', None, None, sync_from='')
        cmd = mock_send.call_args[0][0]
        self.assertEqual(cmd[cmd.index('--sync-from') + 1], '')
