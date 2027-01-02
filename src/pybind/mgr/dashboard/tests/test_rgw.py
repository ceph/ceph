
# pylint: disable=too-many-lines
import json
from unittest.mock import Mock, call, patch

from .. import mgr
from ..controllers.rgw import Rgw, RgwBucket, RgwBucketUi, RgwDaemon, RgwTopic, RgwUser
from ..exceptions import DashboardException, ViewCacheNoDataException
from ..rest_client import RequestException
from ..services.rgw_client import RgwClient, RgwMultisite
from ..tests import ControllerTestCase, RgwStub


@patch('dashboard.services.rgw_client._is_reachable', Mock(return_value=True))
class RgwControllerTestCase(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([Rgw], '/test')

    def setUp(self) -> None:
        RgwStub.get_daemons()
        RgwStub.get_settings()

    @patch.object(RgwClient, '_get_user_id', Mock(return_value='fake-user'))
    @patch.object(RgwClient, 'is_service_online', Mock(return_value=True))
    @patch.object(RgwClient, '_is_system_user', Mock(return_value=True))
    @patch('dashboard.services.ceph_service.CephService.send_command')
    def test_status_available(self, send_command):
        send_command.return_value = ''
        self._get('/test/ui-api/rgw/status')
        self.assertStatus(200)
        self.assertJsonBody({'available': True, 'message': None})

    @patch.object(RgwClient, '_get_user_id', Mock(return_value='fake-user'))
    @patch.object(RgwClient, 'is_service_online', Mock(
        side_effect=RequestException('My test error')))
    @patch('dashboard.services.ceph_service.CephService.send_command')
    def test_status_online_check_error(self, send_command):
        send_command.return_value = ''
        self._get('/test/ui-api/rgw/status')
        self.assertStatus(200)
        self.assertJsonBody({'available': False,
                             'message': 'My test error'})

    @patch.object(RgwClient, '_get_user_id', Mock(return_value='fake-user'))
    @patch.object(RgwClient, 'is_service_online', Mock(return_value=False))
    @patch('dashboard.services.ceph_service.CephService.send_command')
    def test_status_not_online(self, send_command):
        send_command.return_value = ''
        self._get('/test/ui-api/rgw/status')
        self.assertStatus(200)
        self.assertJsonBody({'available': False,
                             'message': "Failed to connect to the Object Gateway's Admin Ops API."})

    @patch.object(RgwClient, '_get_user_id', Mock(return_value='fake-user'))
    @patch.object(RgwClient, 'is_service_online', Mock(return_value=True))
    @patch.object(RgwClient, '_is_system_user', Mock(return_value=False))
    @patch('dashboard.services.ceph_service.CephService.send_command')
    def test_status_not_system_user(self, send_command):
        send_command.return_value = ''
        self._get('/test/ui-api/rgw/status')
        self.assertStatus(200)
        self.assertJsonBody({'available': False,
                             'message': 'The system flag is not set for user "fake-user".'})

    def test_status_no_service(self):
        RgwStub.get_mgr_no_services()
        self._get('/test/ui-api/rgw/status')
        self.assertStatus(200)
        self.assertJsonBody({'available': False, 'message': 'No RGW service is running.'})


@patch('dashboard.services.rgw_client._is_reachable', Mock(return_value=True))
class RgwDaemonControllerTestCase(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([RgwDaemon], '/test')

    def setUp(self) -> None:
        RgwClient.drop_instance()

    @patch('dashboard.services.rgw_client.RgwClient._get_user_id', Mock(
        return_value='dummy_admin'))
    @patch('dashboard.services.ceph_service.CephService.send_command')
    def test_list(self, send_command):
        send_command.return_value = ''
        RgwStub.get_daemons()
        RgwStub.get_settings()
        mgr.list_servers.return_value = [{
            'hostname': 'host1',
            'services': [
                {'id': '4832', 'type': 'rgw'},
                {'id': '5356', 'type': 'rgw'},
                {'id': '5357', 'type': 'rgw'},
                {'id': '5358', 'type': 'rgw'},
                {'id': '5359', 'type': 'rgw'},
                {'id': '5360', 'type': 'rgw'},
                {'id': '5361', 'type': 'rgw'}
            ]
        }]
        mgr.get_metadata.side_effect = [
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon1',
                'realm_name': 'realm1',
                'zonegroup_name': 'zg1',
                'zonegroup_id': 'zg1-id',
                'zone_name': 'zone1',
                'frontend_config#0': 'beast port=80'
            },
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon2',
                'realm_name': 'realm2',
                'zonegroup_name': 'zg2',
                'zonegroup_id': 'zg2-id',
                'zone_name': 'zone2',
                'frontend_config#0': 'beast ssl_port=443 ssl_certificate=config:/config'
            },
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon3',
                'realm_name': 'realm3',
                'zonegroup_name': 'zg3',
                'zonegroup_id': 'zg3-id',
                'zone_name': 'zone3',
                'frontend_config#0':
                    'beast ssl_endpoint=0.0.0.0:8080 ssl_certificate=config:/config'
            },
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon4',
                'realm_name': 'realm4',
                'zonegroup_name': 'zg4',
                'zonegroup_id': 'zg4-id',
                'zone_name': 'zone4',
                'frontend_config#0': 'beast ssl_certificate=config:/config'
            },
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon5',
                'realm_name': 'realm5',
                'zonegroup_name': 'zg5',
                'zonegroup_id': 'zg5-id',
                'zone_name': 'zone5',
                'frontend_config#0':
                    'beast endpoint=0.0.0.0:8445 ssl_certificate=config:/config'
            },
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon6',
                'realm_name': 'realm6',
                'zonegroup_name': 'zg6',
                'zonegroup_id': 'zg6-id',
                'zone_name': 'zone6',
                'frontend_config#0':
                    'beast ssl_port=8443 port=8081 ssl_certificate=config:/config'
            },
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon7',
                'realm_name': 'realm7',
                'zonegroup_name': 'zg7',
                'zonegroup_id': 'zg7-id',
                'zone_name': 'zone7',
                'frontend_config#0':
                    'beast ssl_endpoint=192.168.104.110:443 endpoint=192.168.104.110:8080 '
                    'ssl_certificate=config:/config tcp_nodelay=1 '
                    'port=192.168.104.100:8081 ssl_port=192.168.104.100:444'
            }, ]
        self._get('/test/api/rgw/daemon')
        self.assertStatus(200)
        self.assertJsonBody([{
            'id': 'daemon1',
            'service_map_id': '4832',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm1',
            'zonegroup_name': 'zg1',
            'zonegroup_id': 'zg1-id',
            'zone_name': 'zone1', 'default': True,
            'port': 80,
            'http_port': None

        },
            {
            'id': 'daemon2',
            'service_map_id': '5356',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm2',
            'zonegroup_name': 'zg2',
            'zonegroup_id': 'zg2-id',
            'zone_name': 'zone2',
            'default': False,
            'port': 443,
            'http_port': None,
        },
            {
            'id': 'daemon3',
            'service_map_id': '5357',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm3',
            'zonegroup_name': 'zg3',
            'zonegroup_id': 'zg3-id',
            'zone_name': 'zone3',
            'default': False,
            'port': 8080,
            'http_port': None,
        },
            {
            'id': 'daemon4',
            'service_map_id': '5358',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm4',
            'zonegroup_name': 'zg4',
            'zonegroup_id': 'zg4-id',
            'zone_name': 'zone4',
            'default': False,
            'port': None,
            'http_port': None,
        },
            {
            'id': 'daemon5',
            'service_map_id': '5359',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm5',
            'zonegroup_name': 'zg5',
            'zonegroup_id': 'zg5-id',
            'zone_name': 'zone5',
            'default': False,
            'port': 8445,
            'http_port': None,
        },
            {
            'id': 'daemon6',
            'service_map_id': '5360',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm6',
            'zonegroup_name': 'zg6',
            'zonegroup_id': 'zg6-id',
            'zone_name': 'zone6',
            'default': False,
            'port': 8443,
            'http_port': 8081,
        },
            {
            'id': 'daemon7',
            'service_map_id': '5361',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm7',
            'zonegroup_name': 'zg7',
            'zonegroup_id': 'zg7-id',
            'zone_name': 'zone7',
            'default': False,
            'port': 443,
            'http_port': 8080,
        }])

    def test_list_empty(self):
        RgwStub.get_mgr_no_services()
        self._get('/test/api/rgw/daemon')
        self.assertStatus(200)
        self.assertJsonBody([])

    @patch('dashboard.services.rgw_client.RgwClient._get_user_id', Mock(
        return_value='dummy_admin'))
    @patch('dashboard.services.ceph_service.CephService.send_command')
    def test_list_ignores_options_that_are_not_ports(self, send_command):
        # An option such as "some_port=5" is not a port option: only port,
        # endpoint, ssl_port and ssl_endpoint are. Before, "some_port=5" was
        # reported as the HTTP port.
        # (frontend_config, port, http_port)
        cases = [
            ('beast some_port=5 ssl_port=8443', 8443, None),
            ('beast ssl_port=8443 some_port=5', 8443, None),
            ('beast some_port=5 port=8081', 8081, None),
            ('beast some_port=5', None, None),
            ('beast ssl_port=443 my_endpoint=10.0.0.1:8080', 443, None),
            ('beast ssl_port=443 some_ssl_port=444', 443, None),
        ]
        send_command.return_value = ''
        RgwStub.get_daemons()
        RgwStub.get_settings()
        for frontend_config, port, http_port in cases:
            with self.subTest(frontend_config=frontend_config):
                mgr.list_servers.return_value = [{
                    'hostname': 'host1',
                    'services': [{'id': '4832', 'type': 'rgw'}]
                }]
                mgr.get_metadata.side_effect = [{
                    'ceph_version': 'ceph version master (dev)',
                    'id': 'daemon1',
                    'realm_name': 'realm1',
                    'zonegroup_name': 'zg1',
                    'zonegroup_id': 'zg1-id',
                    'zone_name': 'zone1',
                    'frontend_config#0': frontend_config
                }]
                self._get('/test/api/rgw/daemon')
                self.assertStatus(200)
                daemons = self.json_body()
                self.assertEqual(len(daemons), 1)
                self.assertEqual(daemons[0]['port'], port)
                self.assertEqual(daemons[0]['http_port'], http_port)

    @patch('dashboard.services.rgw_client.RgwClient._get_user_id', Mock(
        return_value='dummy_admin'))
    @patch('dashboard.services.ceph_service.CephService.send_command')
    @patch.object(RgwMultisite, 'get_all_zonegroups_info', Mock(
        return_value={'default_zonegroup': 'zonegroup2-id'}))
    def test_default_zonegroup_when_multiple_daemons(self, send_command):
        send_command.return_value = ''
        RgwStub.get_daemons()
        RgwStub.get_settings()
        metadata_return_values = [
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon1',
                'realm_name': 'realm1',
                'zonegroup_name': 'zg1',
                'zonegroup_id': 'zg1-id',
                'zone_name': 'zone1',
                'frontend_config#0': 'beast port=80'
            },
            {
                'ceph_version': 'ceph version master (dev)',
                'id': 'daemon2',
                'realm_name': 'realm2',
                'zonegroup_name': 'zg2',
                'zonegroup_id': 'zg2-id',
                'zone_name': 'zone2',
                'frontend_config#0': 'beast ssl_port=443'
            }
        ]
        list_servers_return_value = [{
            'hostname': 'host1',
            'services': [
                {'id': '5297', 'type': 'rgw'},
                {'id': '5356', 'type': 'rgw'},
            ]
        }]

        mgr.list_servers.return_value = list_servers_return_value
        mgr.get_metadata.side_effect = metadata_return_values
        self._get('/test/api/rgw/daemon')
        self.assertStatus(200)

        self.assertJsonBody([{
            'id': 'daemon1',
            'service_map_id': '5297',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm1',
            'zonegroup_name': 'zg1',
            'zonegroup_id': 'zg1-id',
            'zone_name': 'zone1',
            'default': False,
            'port': 80,
            'http_port': None
        },
            {
            'id': 'daemon2',
            'service_map_id': '5356',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm2',
            'zonegroup_name': 'zg2',
            'zonegroup_id': 'zg2-id',
            'zone_name': 'zone2',
            'default': True,
            'port': 443,
            'http_port': None
        }])

        # Change the default zonegroup and test if the correct daemon gets picked up
        # once the cached client is dropped
        RgwClient.drop_instance()
        RgwMultisite().get_all_zonegroups_info.return_value = {'default_zonegroup': 'zonegroup1-id'}
        mgr.list_servers.return_value = list_servers_return_value
        mgr.get_metadata.side_effect = metadata_return_values
        self._get('/test/api/rgw/daemon')
        self.assertStatus(200)

        self.assertJsonBody([{
            'id': 'daemon1',
            'service_map_id': '5297',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm1',
            'zonegroup_name': 'zg1',
            'zonegroup_id': 'zg1-id',
            'zone_name': 'zone1',
            'default': True,
            'port': 80,
            'http_port': None
        },
            {
            'id': 'daemon2',
            'service_map_id': '5356',
            'version': 'ceph version master (dev)',
            'server_hostname': 'host1',
            'realm_name': 'realm2',
            'zonegroup_name': 'zg2',
            'zonegroup_id': 'zg2-id',
            'zone_name': 'zone2',
            'default': False,
            'port': 443,
            'http_port': None,
        }])


class RgwUserControllerTestCase(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([RgwUser], '/test')

    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_user_list(self, mock_proxy):
        mock_proxy.side_effect = [{
            'count': 3,
            'keys': ['test1', 'test2', 'test3'],
            'truncated': False
        }]
        self._get('/test/api/rgw/user?daemon_name=dummy-daemon')
        self.assertStatus(200)
        mock_proxy.assert_has_calls([
            call('dummy-daemon', 'GET', 'user?list', {})
        ])
        self.assertJsonBody(['test1', 'test2', 'test3'])

    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_user_list_marker(self, mock_proxy):
        mock_proxy.side_effect = [{
            'count': 3,
            'keys': ['test1', 'test2', 'test3'],
            'marker': 'foo:bar',
            'truncated': True
        }, {
            'count': 1,
            'keys': ['admin'],
            'truncated': False
        }]
        self._get('/test/api/rgw/user')
        self.assertStatus(200)
        mock_proxy.assert_has_calls([
            call(None, 'GET', 'user?list', {}),
            call(None, 'GET', 'user?list', {'marker': 'foo:bar'})
        ])
        self.assertJsonBody(['test1', 'test2', 'test3', 'admin'])

    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    @patch('dashboard.services.ceph_service.CephService.send_command')
    def test_user_list_duplicate_marker(self, mock_proxy, send_command):
        send_command.return_value = ''
        mock_proxy.side_effect = [{
            'count': 3,
            'keys': ['test1', 'test2', 'test3'],
            'marker': 'foo:bar',
            'truncated': True
        }, {
            'count': 3,
            'keys': ['test4', 'test5', 'test6'],
            'marker': 'foo:bar',
            'truncated': True
        }, {
            'count': 1,
            'keys': ['admin'],
            'truncated': False
        }]
        self._get('/test/api/rgw/user')
        self.assertStatus(500)

    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_user_list_invalid_marker(self, mock_proxy):
        mock_proxy.side_effect = [{
            'count': 3,
            'keys': ['test1', 'test2', 'test3'],
            'marker': 'foo:bar',
            'truncated': True
        }, {
            'count': 3,
            'keys': ['test4', 'test5', 'test6'],
            'marker': '',
            'truncated': True
        }, {
            'count': 1,
            'keys': ['admin'],
            'truncated': False
        }]
        self._get('/test/api/rgw/user')
        self.assertStatus(500)

    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    @patch.object(RgwUser, '_keys_allowed')
    def test_user_get_with_keys(self, keys_allowed, mock_proxy):
        keys_allowed.return_value = True
        mock_proxy.return_value = {
            'tenant': '',
            'user_id': 'my_user_id',
            'full_user_id': 'my_user_id',
            'keys': [],
            'swift_keys': []
        }
        self._get('/test/api/rgw/user/testuser')
        self.assertStatus(200)
        self.assertInJsonBody('keys')
        self.assertInJsonBody('swift_keys')

    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    @patch.object(RgwUser, '_keys_allowed')
    def test_user_get_without_keys(self, keys_allowed, mock_proxy):
        keys_allowed.return_value = False
        mock_proxy.return_value = {
            'tenant': '',
            'user_id': 'my_user_id',
            'full_user_id': 'my_user_id',
            'keys': [],
            'swift_keys': []
        }
        self._get('/test/api/rgw/user/testuser')
        self.assertStatus(200)
        self.assertNotIn('keys', self.json_body())
        self.assertNotIn('swift_keys', self.json_body())

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_get_rate_limit(self, mock_proxy, send_rgwadmin_command):
        mock_proxy.side_effect = [{
            'count': 3,
            'keys': ['test1', 'test2', 'test3'],
            'truncated': False
        }]
        send_rgwadmin_command.return_value = (
            0,
            {
                "user_ratelimit": {
                    "max_read_ops": 100,
                    "max_write_ops": 50,
                    "max_list_ops": 30,
                    "max_delete_ops": 20
                }
            },
            ""   # empty error msg
        )

        self._get('/test/api/rgw/user/testuser/ratelimit')
        self.assertStatus(200)
        self.assertInJsonBody('user_ratelimit')
        self.assertEqual(self.json_body()['user_ratelimit']['max_list_ops'], 30)
        self.assertEqual(self.json_body()['user_ratelimit']['max_delete_ops'], 20)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_get_global_rate_limit(self, mock_proxy, send_rgwadmin_command):
        mock_proxy.side_effect = [{
            'count': 3,
            'keys': ['test1', 'test2', 'test3'],
            'truncated': False
        }]
        mock_return_value = {
            "bucket_ratelimit": {
                "max_read_ops": 2024,
                "max_write_ops": 0,
                "max_read_bytes": 0,
                "max_write_bytes": 0,
                "enabled": True
            },
            "user_ratelimit": {
                "max_read_ops": 1024,
                "max_write_ops": 0,
                "max_read_bytes": 0,
                "max_write_bytes": 0,
                "enabled": True
            },
            "anonymous_ratelimit": {
                "max_read_ops": 0,
                "max_write_ops": 0,
                "max_read_bytes": 0,
                "max_write_bytes": 0,
                "enabled": True
            }
        }
        send_rgwadmin_command.return_value = (
            0,
            mock_return_value,
            ""   # empty error msg
        )

        self._get('/test/api/rgw/user/testuser/ratelimit')
        self.assertStatus(200)
        self.assertJsonBody(mock_return_value)

    @patch('dashboard.services.rgw_client.RgwMultisite.get_realm_from_daemon',
           Mock(return_value='my-realm'))
    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_get_rate_limit_with_daemon_name(self, mock_proxy, send_rgwadmin_command):
        """get_rate_limit resolves the realm via daemon_name and passes --rgw-realm."""
        mock_proxy.side_effect = [{
            'count': 3,
            'keys': ['test1', 'test2', 'test3'],
            'truncated': False
        }]
        expected = {
            "user_ratelimit": {
                "max_read_ops": 100,
                "max_write_ops": 50
            }
        }
        send_rgwadmin_command.return_value = (0, expected, "")

        self._get('/test/api/rgw/user/testuser/ratelimit?daemon_name=rgw.0')
        self.assertStatus(200)
        self.assertInJsonBody('user_ratelimit')
        send_rgwadmin_command.assert_called_once_with(
            ['ratelimit', 'get', '--ratelimit-scope', 'user',
             '--rgw-realm', 'my-realm', '--uid', 'testuser']
        )

    @patch('dashboard.services.rgw_client.RgwMultisite.get_realm_from_daemon',
           Mock(return_value='my-realm'))
    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_get_global_rate_limit_with_daemon_name(self, mock_proxy, send_rgwadmin_command):
        """get_global_rate_limit resolves the realm via daemon_name and passes --rgw-realm."""
        mock_proxy.side_effect = [{
            'count': 3,
            'keys': ['test1', 'test2', 'test3'],
            'truncated': False
        }]
        expected = {
            "bucket_ratelimit": {"max_read_ops": 0, "max_write_ops": 0,
                                 "max_read_bytes": 0, "max_write_bytes": 0, "enabled": False},
            "user_ratelimit": {"max_read_ops": 0, "max_write_ops": 0,
                               "max_read_bytes": 0, "max_write_bytes": 0, "enabled": False},
            "anonymous_ratelimit": {"max_read_ops": 0, "max_write_ops": 0,
                                    "max_read_bytes": 0, "max_write_bytes": 0, "enabled": False}
        }
        send_rgwadmin_command.return_value = (0, expected, "")

        self._get('/test/api/rgw/user/ratelimit?daemon_name=rgw.0')
        self.assertStatus(200)
        self.assertJsonBody(expected)
        send_rgwadmin_command.assert_called_once_with(
            ['global', 'ratelimit', 'get', '--rgw-realm', 'my-realm']
        )

    @patch('dashboard.controllers.rgw.RgwAccounts.get_account_user_count')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_create_user_account_limit_reached(self, mock_proxy, mock_count):
        """Creating a user when the account max_users limit is already reached returns 400."""
        mock_proxy.return_value = {'max_users': 2}
        mock_count.return_value = 2
        self._post('/test/api/rgw/user?daemon_name=dummy-daemon', data={
            'uid': 'user3',
            'display_name': 'User Three',
            'account_id': 'RGW123456789',
        })
        self.assertStatus(400)
        mock_count.assert_called_once_with('RGW123456789')

    @patch('dashboard.controllers.rgw.RgwAccounts.get_account_user_count')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_create_user_account_zero_limit(self, mock_proxy, mock_count):
        """max_users=0 means no users allowed; creation is rejected even with 0 existing."""
        mock_proxy.return_value = {'max_users': 0}
        mock_count.return_value = 0
        self._post('/test/api/rgw/user?daemon_name=dummy-daemon', data={
            'uid': 'user1',
            'display_name': 'User One',
            'account_id': 'RGW123456789',
        })
        self.assertStatus(400)
        mock_count.assert_called_once_with('RGW123456789')

    @patch('dashboard.controllers.rgw.RgwAccounts.get_account_user_count')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_create_account_root_user_limit_reached(self, mock_proxy, mock_count):
        """The account root user is subject to the max_users limit as well."""
        mock_proxy.return_value = {'max_users': 1}
        mock_count.return_value = 1
        self._post('/test/api/rgw/user?daemon_name=dummy-daemon', data={
            'uid': 'root_user',
            'display_name': 'Root User',
            'account_id': 'RGW123456789',
            'account_root_user': True,
        })
        self.assertStatus(400)
        mock_count.assert_called_once_with('RGW123456789')

    @patch('dashboard.controllers.rgw.RgwAccounts.get_account_user_count')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_create_user_account_limit_not_reached(self, mock_proxy, mock_count):
        """Creating a user when the account user count is below max_users succeeds."""
        mock_proxy.side_effect = [
            {'max_users': 2},
            {'full_user_id': 'user2', 'uid': 'user2', 'keys': [], 'swift_keys': [],
             'account_id': 'RGW123456789', 'type': 'rgw'},
        ]
        mock_count.return_value = 1
        self._post('/test/api/rgw/user?daemon_name=dummy-daemon', data={
            'uid': 'user2',
            'display_name': 'User Two',
            'account_id': 'RGW123456789',
        })
        self.assertStatus(201)
        mock_count.assert_called_once_with('RGW123456789')

    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_create_user_account_unlimited(self, mock_proxy):
        """max_users < 0 means unlimited; user-list is never called."""
        mock_proxy.side_effect = [
            {'max_users': -1},
            {'full_user_id': 'user1', 'uid': 'user1', 'keys': [], 'swift_keys': [],
             'account_id': 'RGW123456789', 'type': 'rgw'},
        ]
        self._post('/test/api/rgw/user?daemon_name=dummy-daemon', data={
            'uid': 'user1',
            'display_name': 'User One',
            'account_id': 'RGW123456789',
        })
        self.assertStatus(201)

    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_create_user_no_account_skips_limit_check(self, mock_proxy):
        """Creating a user without an account_id skips the limit check entirely."""
        mock_proxy.return_value = {
            'full_user_id': 'standalone_user',
            'uid': 'standalone_user',
            'keys': [],
            'swift_keys': [],
            'account_id': '',
            'type': 'rgw',
        }
        self._post('/test/api/rgw/user?daemon_name=dummy-daemon', data={
            'uid': 'standalone_user',
            'display_name': 'Standalone User',
        })
        self.assertStatus(201)
        self.assertEqual(mock_proxy.call_count, 1)


class TestRgwTopicController(ControllerTestCase):

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([RgwTopic], '/test')

    @patch('dashboard.services.rgw_client._get_daemons')
    @patch('dashboard.services.rgw_client.RgwClient', autospec=True)
    def test_create_topic(self, mock_rgw_client, mock_get_daemons):
        """
        Test creating a topic with mock return values.
        """
        mock_daemon = {
            "name": "dummy_daemon",
            "host": "127.0.0.1",
            "port": 8000,
            "ssl": False,
            "realm_name": "dummy_realm",
            "zonegroup_name": "dummy_zonegroup",
            "zonegroup_id": "dummy_zonegroup_id",
            "zone_name": "dummy_zone"
        }
        mock_daemon_dict = {'dummy_daemon': mock_daemon}

        mock_get_daemons.return_value = mock_daemon_dict
        mock_rgw_client_instance = mock_rgw_client.return_value
        mock_rgw_client_instance._daemons = mock_daemon_dict  # pylint: disable=W0212

        mock_response = {
            "CreateTopicResult": {
                "TopicArn": "arn:aws:sns:zg1-realm1::HttpTest"
            },
            "ResponseMetadata": {
                "RequestId": "b13925ff-a04a-4ff5-9578-7c51aa7932df.4926.3389207753149441947"
            }
        }
        with patch('dashboard.controllers.rgw.RgwTopic.create', return_value=mock_response):
            self._post('/test/api/rgw/topic', {
                'name': 'HttpTest',
                'owner': 'dashboard',
                'opaque_data': 'testopaque',
                'persistent': True,
                'time_to_live': '10',
                'max_retries': '3',
                'retry_sleep_duration': '5',
                'policy': {}
            })
            self.assertStatus(200)

    @patch('dashboard.controllers.rgw.RgwTopic.list')
    def test_list_topic_with_details(self, mock_list_topics):
        mock_return_value = [
            {
                "owner": "dashboard",
                "name": "HttpTest",
                "dest": {
                    "push_endpoint": "https://10.0.66.13:443",
                    "push_endpoint_args": "verify_ssl=true",
                    "push_endpoint_topic": "HttpTest",
                    "stored_secret": False,
                    "persistent": True,
                    "persistent_queue": ":HttpTest",
                    "time_to_live": "5",
                    "max_retries": "2",
                    "retry_sleep_duration": "2"
                },
                "arn": "arn:aws:sns:zg1-realm1::HttpTest",
                "opaqueData": "test123",
                "policy": "{}",
                "key": "RGW22222222222222222:HttpTest",
                "subscribed_buckets": []
            }
        ]
        mock_list_topics.return_value = mock_return_value
        controller = RgwTopic()
        result = controller.list(True, None)
        mock_list_topics.assert_called_with(True, None)
        self.assertEqual(result, mock_return_value)

    @patch('dashboard.controllers.rgw.RgwTopic.get')
    def test_get_topic(self, mock_get_topic):
        mock_return_value = [
            {
                "owner": "dashboard",
                "name": "HttpTest",
                "dest": {
                    "push_endpoint": "https://10.0.66.13:443",
                    "push_endpoint_args": "verify_ssl=true",
                    "push_endpoint_topic": "HttpTest",
                    "stored_secret": False,
                    "persistent": True,
                    "persistent_queue": ":HttpTest",
                    "time_to_live": "5",
                    "max_retries": "2",
                    "retry_sleep_duration": "2"
                },
                "arn": "arn:aws:sns:zg1-realm1::HttpTest",
                "opaqueData": "test123",
                "policy": "{}",
                "key": "RGW22222222222222222:HttpTest",
                "subscribed_buckets": []
            }
        ]
        mock_get_topic.return_value = mock_return_value

        controller = RgwTopic()
        result = controller.get('HttpTest', None)
        mock_get_topic.assert_called_with('HttpTest', None)
        self.assertEqual(result, mock_return_value)

    @patch('dashboard.controllers.rgw.RgwTopic.delete')
    def test_delete_topic(self, mock_delete_topic):
        mock_delete_topic.return_value = None

        controller = RgwTopic()
        result = controller.delete(key='RGW22222222222222222:HttpTest')
        mock_delete_topic.assert_called_with(key='RGW22222222222222222:HttpTest')
        self.assertEqual(result, None)


class RgwBucketControllerTestCase(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([RgwBucket], '/test')

    @patch('dashboard.services.rgw_client.RgwClient.admin_instance')
    def test_get_bucket_not_found(self, mock_admin_instance):
        mock_instance = Mock()
        mock_admin_instance.return_value = mock_instance

        mock_response = Mock()
        mock_response.status_code = 404
        mock_exception = RequestException('RGW REST API failed request')
        mock_exception.response = mock_response
        mock_instance.proxy.side_effect = mock_exception

        self._get('/test/api/rgw/bucket/i-do-not-exist')
        self.assertStatus(404)

    @patch('dashboard.services.rgw_client.RgwClient.admin_instance')
    def test_get_bucket_not_found_with_fallback_attribute(self, mock_admin_instance):

        mock_instance = Mock()
        mock_admin_instance.return_value = mock_instance

        # mock that lacks a .response but has a direct .status_code attribute.
        mock_exception = RequestException('RGW REST API failed request')
        mock_exception.status_code = 404

        mock_instance.proxy.side_effect = mock_exception

        self._get('/test/api/rgw/bucket/i-do-not-exist')
        self.assertStatus(404)

    @patch('dashboard.services.rgw_client.RgwClient.admin_instance')
    def test_get_bucket_server_error(self, mock_admin_instance):
        mock_instance = Mock()
        mock_admin_instance.return_value = mock_instance

        mock_exception = RequestException('Internal Server Error')
        mock_exception.status_code = 500

        mock_instance.proxy.side_effect = mock_exception

        self._get('/test/api/rgw/bucket/i-do-not-exist')
        self.assertStatus(500)

    @patch('dashboard.controllers.rgw.RgwAccounts')
    @patch.object(RgwBucket, '_delete_lifecycle')
    @patch.object(RgwBucket, '_get_encryption', return_value={'Status': 'Disabled'})
    @patch.object(RgwBucket, '_get_locking', return_value={'lock_enabled': False})
    @patch('dashboard.services.rgw_client.RgwClient.admin_instance')
    def test_set_bucket_empty_uid_keeps_tenant(self, mock_admin_instance,
                                               mock_get_locking, _mock_get_encryption,
                                               _mock_delete_lifecycle, mock_accounts):
        # Editing a tenant bucket without changing its owner sends an empty uid.
        # The tenant and the owner must then come from the bucket itself.
        mock_instance = Mock()
        mock_admin_instance.return_value = mock_instance
        # The REST proxy returns the raw JSON text from RGW.
        mock_instance.proxy.return_value = (
            '{"bucket": "test-bucket", "tenant": "kenny", "owner": "testuser"}')
        mock_accounts.return_value.get_accounts.return_value = []

        self._put('/test/api/rgw/bucket/kenny%2Ftest-bucket', {'bucket_id': 'abc123', 'uid': ''})

        self.assertStatus(200)
        mock_get_locking.assert_called_once_with('testuser', None, 'kenny:test-bucket')

    @patch('dashboard.services.rgw_client.RgwClient.admin_instance')
    def test_lifecycle_progress_uses_selected_daemon(self, mock_admin_instance):
        progress = [{'bucket': ':b1:id1', 'status': 'COMPLETE', 'started': 'x'}]
        mock_admin_instance.return_value.get_lifecycle_progress.return_value = progress

        # pylint: disable=protected-access
        result = RgwBucket()._get_lifecycle_progress('realm2.zone2.host.abc')

        mock_admin_instance.assert_called_once_with(daemon_name='realm2.zone2.host.abc')
        self.assertEqual(result, progress)

    @patch('dashboard.services.rgw_client.RgwClient.admin_instance')
    def test_lifecycle_progress_failure_returns_empty_list(self, mock_admin_instance):
        mock_admin_instance.return_value.get_lifecycle_progress.side_effect = \
            DashboardException(msg='boom', component='rgw')

        # pylint: disable=protected-access
        self.assertEqual(RgwBucket()._get_lifecycle_progress('d'), [])

    @patch('dashboard.services.rgw_client.RgwClient.admin_instance')
    def test_lifecycle_progress_non_list_returns_empty_list(self, mock_admin_instance):
        mock_admin_instance.return_value.get_lifecycle_progress.return_value = None

        # pylint: disable=protected-access
        self.assertEqual(RgwBucket()._get_lifecycle_progress('d'), [])


class RgwBucketUiControllerTestCase(ControllerTestCase):
    URL = '/ui-api/rgw/bucket/buckets_and_users_count'

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([RgwBucketUi])

    def setUp(self):
        super().setUp()
        RgwBucketUi._bucket_totals.reset()  # pylint: disable=protected-access

    @patch('dashboard.controllers.rgw.RgwUser.list_users', return_value=['user'])
    @patch('dashboard.controllers.rgw.RgwDaemon.list')
    @patch.object(RgwBucketUi, 'proxy')
    def test_overview_follows_markers_once_per_site(self, proxy, daemons, users):
        daemons.return_value = json.dumps([{'id': 'a'}, {'id': 'b', 'realm_name': ''},
                                           {'id': 'c', 'realm_name': 'other'}])
        bucket = {'usage': {'rgw.main': {'num_objects': 2, 'size_actual': 4}}}
        proxy.side_effect = [
            {'buckets': [bucket], 'count': 1, 'truncated': True, 'marker': 'x/+='},
            {'buckets': [bucket], 'count': 1, 'truncated': False},
            {'buckets': [bucket], 'count': 1, 'truncated': False},
        ]
        self._get(self.URL)
        self.assertStatus(200)
        self.assertJsonBody({'buckets_count': 3, 'users_count': 2,
                             'objects_count': 6, 'objects_size': 12})
        params = {'stats': 'true', 'max-entries': 50}
        self.assertEqual(proxy.call_args_list, [
            call('a', 'GET', 'bucket', params),
            call('a', 'GET', 'bucket', dict(params, marker='x/+=')),
            call('c', 'GET', 'bucket', params)])
        self.assertEqual(users.call_count, 2)

    @patch('dashboard.controllers.rgw.RgwDaemon.list', return_value='[{"id": "a"}]')
    @patch('dashboard.controllers.rgw.RgwRESTController.proxy')
    def test_overview_shares_completed_scan(self, proxy, _daemons):
        proxy.side_effect = [
            {'buckets': [{}], 'count': 1, 'truncated': False},
            {'keys': ['user'], 'truncated': False},
        ]
        for _ in range(2):
            self._get(self.URL)
            self.assertStatus(200)
            self.assertJsonBody({'buckets_count': 1, 'users_count': 1,
                                 'objects_count': 0, 'objects_size': 0})
        self.assertEqual(proxy.call_count, 2)

    @patch('dashboard.controllers.rgw.RgwDaemon.list', return_value='[{"id": "a"}]')
    @patch.object(RgwBucketUi, '_bucket_totals', side_effect=ViewCacheNoDataException)
    def test_overview_pending_is_not_zero(self, _totals, _daemons):
        self._get(self.URL)
        self.assertStatus(503)

    @patch('dashboard.controllers.rgw.RgwDaemon.list', return_value='[{"id": "a"}]')
    @patch.object(RgwBucketUi, 'proxy')
    def test_overview_rejects_incomplete_scan(self, proxy, _daemons):
        page = {'buckets': [{}], 'count': 1, 'truncated': True}
        for markers in ([None], ['a', 'a'], ['a', 'b', 'a']):
            proxy.side_effect = [dict(page, marker=marker) for marker in markers]
            self._get(self.URL)
            self.assertStatus(502)

    @patch('dashboard.controllers.rgw.RgwDaemon.list', return_value='[{"id": "a"}]')
    @patch('dashboard.controllers.rgw.RgwUser.list_users', return_value=[])
    @patch.object(RgwBucketUi, 'proxy')
    def test_legacy_capped_list_is_not_a_total(self, proxy, _users, _daemons):
        proxy.side_effect = [[{}] * 50, [{}] * 53]
        self._get(self.URL)
        self.assertStatus(200)
        self.assertJsonBody({'buckets_count': 53, 'users_count': 0,
                             'objects_count': 0, 'objects_size': 0})
        proxy.assert_called_with('a', 'GET', 'bucket?stats=true')

    @patch('dashboard.controllers.rgw.RgwAccounts.get_accounts', return_value=[])
    @patch.object(RgwBucketUi, 'proxy')
    def test_stats_page(self, proxy, _accounts):
        bucket = {'bucket': 'b', 'tenant': 't', 'owner': 'u'}
        proxy.return_value = {'buckets': [bucket], 'count': 1, 'truncated': True, 'marker': 'end'}
        self._get('/ui-api/rgw/bucket/stats_page?daemon_name=a&limit=10&marker=x%2F%2B%3D')
        self.assertStatus(200)
        self.assertJsonBody({'buckets': [dict(bucket, bid='t/b')], 'marker': 'end'})
        proxy.assert_called_once_with('a', 'GET', 'bucket',
                                      {'stats': 'true', 'max-entries': 10, 'marker': 'x/+='})
        for limit in (0, 51, 'abc'):
            self._get(f'/ui-api/rgw/bucket/stats_page?limit={limit}')
            self.assertStatus(400)
        self.assertEqual(proxy.call_count, 1)

    @patch('dashboard.controllers.rgw.RgwUser.list_users')
    @patch('dashboard.controllers.rgw.RgwDaemon')
    @patch.object(RgwBucketUi, 'proxy')
    def test_buckets_and_users_count_zero_objects_empty_buckets(
            self, mock_proxy, mock_daemon_cls, mock_user_list):
        mock_daemon_cls.return_value.list.return_value = json.dumps([
            {'id': 'daemon1', 'realm_name': ''}
        ])
        mock_proxy.return_value = []
        mock_user_list.return_value = ['user1']

        self._get(self.URL)
        self.assertStatus(200)
        self.assertJsonBody({
            'buckets_count': 0,
            'users_count': 1,
            'objects_count': 0,
            'objects_size': 0,
        })

    @patch('dashboard.controllers.rgw.RgwUser.list_users')
    @patch('dashboard.controllers.rgw.RgwDaemon')
    @patch.object(RgwBucketUi, 'proxy')
    def test_buckets_and_users_count_zero_objects_empty_usage(
            self, mock_proxy, mock_daemon_cls, mock_user_list):
        mock_daemon_cls.return_value.list.return_value = json.dumps([
            {'id': 'daemon1', 'realm_name': ''}
        ])
        mock_proxy.return_value = [
            {'bucket': 'b1'},
            {'bucket': 'b2', 'usage': {}},
            {'bucket': 'b3', 'usage': {'rgw.main': {'num_objects': 0, 'size_actual': 0}}},
        ]
        mock_user_list.return_value = ['user1', 'user2']

        self._get(self.URL)
        self.assertStatus(200)
        self.assertJsonBody({
            'buckets_count': 3,
            'users_count': 2,
            'objects_count': 0,
            'objects_size': 0,
        })

    @patch('dashboard.controllers.rgw.RgwUser.list_users')
    @patch('dashboard.controllers.rgw.RgwDaemon')
    @patch.object(RgwBucketUi, 'proxy')
    def test_buckets_and_users_count_zero_objects_with_realm(
            self, mock_proxy, mock_daemon_cls, mock_user_list):
        mock_daemon_cls.return_value.list.return_value = json.dumps([
            {'id': 'daemon1', 'realm_name': 'realm1'},
            {'id': 'daemon2', 'realm_name': 'realm1'},
        ])
        mock_proxy.return_value = [
            {'bucket': 'b1', 'usage': {'rgw.main': {'num_objects': 0, 'size_actual': 0}}},
        ]
        mock_user_list.return_value = []

        self._get(self.URL)
        self.assertStatus(200)
        self.assertJsonBody({
            'buckets_count': 1,
            'users_count': 0,
            'objects_count': 0,
            'objects_size': 0,
        })
        # Same realm must only be accumulated once.
        mock_proxy.assert_called_once_with('daemon1', 'GET', 'bucket',
                                           {'stats': 'true', 'max-entries': 50})
