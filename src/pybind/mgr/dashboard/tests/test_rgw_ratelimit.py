from unittest.mock import patch

from ..controllers.rgw import RgwBucket, RgwUser
from ..tests import ControllerTestCase


class RgwUserRateLimitControllerTestCase(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([RgwUser], '/test')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_rate_limit_default_fallback(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (1, "", "No such file or directory")

        self._get('/test/api/rgw/user/testuser/ratelimit')
        self.assertStatus(200)
        self.assertEqual(self.json_body()['user_ratelimit']['max_list_ops'], 0)
        self.assertEqual(self.json_body()['user_ratelimit']['max_delete_ops'], 0)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_list_delete_ops(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/user/testuser/ratelimit', data={
            'enabled': True,
            'max_read_ops': 1,
            'max_write_ops': 2,
            'max_read_bytes': 3,
            'max_write_bytes': 4,
            'max_list_ops': 5,
            'max_delete_ops': 6
        })
        self.assertStatus(200)
        set_cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(set_cmd[set_cmd.index('--max-list-ops') + 1], '5')
        self.assertEqual(set_cmd[set_cmd.index('--max-delete-ops') + 1], '6')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_list_delete_ops_omitted(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/user/testuser/ratelimit', data={
            'enabled': True,
            'max_read_ops': 1,
            'max_list_ops': 5
        })
        self.assertStatus(200)
        set_cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(set_cmd[set_cmd.index('--max-read-ops') + 1], '1')
        self.assertEqual(set_cmd[set_cmd.index('--max-list-ops') + 1], '5')
        for flag in ('--max-write-ops', '--max-read-bytes', '--max-write-bytes',
                     '--max-delete-ops'):
            self.assertNotIn(flag, set_cmd)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_partial_does_not_reset_other_limits(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/user/testuser/ratelimit', data={
            'enabled': True,
            'max_list_ops': 5
        })
        self.assertStatus(200)
        set_cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(set_cmd[set_cmd.index('--max-list-ops') + 1], '5')
        for flag in ('--max-read-ops', '--max-write-ops', '--max-read-bytes',
                     '--max-write-bytes', '--max-delete-ops'):
            self.assertNotIn(flag, set_cmd)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_partial_without_enabled(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/user/testuser/ratelimit', data={
            'max_list_ops': 5
        })
        self.assertStatus(200)
        self.assertEqual(send_rgwadmin_command.call_count, 1)
        set_cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(set_cmd[:2], ['ratelimit', 'set'])
        self.assertEqual(set_cmd[set_cmd.index('--max-list-ops') + 1], '5')
        self.assertNotIn('enable', set_cmd)
        self.assertNotIn('disable', set_cmd)
        for flag in ('--max-read-ops', '--max-write-ops', '--max-read-bytes',
                     '--max-write-bytes', '--max-delete-ops'):
            self.assertNotIn(flag, set_cmd)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_explicit_disable_does_not_apply_limits(
            self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/user/testuser/ratelimit', data={
            'enabled': False,
            'max_delete_ops': 6
        })
        self.assertStatus(200)
        self.assertEqual(send_rgwadmin_command.call_count, 1)
        cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(cmd[:2], ['ratelimit', 'disable'])
        self.assertNotIn('--max-delete-ops', cmd)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_list_delete_ops_explicit_zero(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/user/testuser/ratelimit', data={
            'enabled': True,
            'max_list_ops': 0,
            'max_delete_ops': 0
        })
        self.assertStatus(200)
        set_cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(set_cmd[set_cmd.index('--max-list-ops') + 1], '0')
        self.assertEqual(set_cmd[set_cmd.index('--max-delete-ops') + 1], '0')
        for flag in ('--max-read-ops', '--max-write-ops', '--max-read-bytes',
                     '--max-write-bytes'):
            self.assertNotIn(flag, set_cmd)


class RgwBucketRateLimitControllerTestCase(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([RgwBucket], '/test')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_rate_limit_list_delete_ops(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (
            0,
            {"bucket_ratelimit": {"max_list_ops": 7, "max_delete_ops": 8}},
            ""
        )

        self._get('/test/api/rgw/bucket/testbucket/ratelimit')
        self.assertStatus(200)
        self.assertEqual(self.json_body()['bucket_ratelimit']['max_list_ops'], 7)
        self.assertEqual(self.json_body()['bucket_ratelimit']['max_delete_ops'], 8)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_list_delete_ops(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/bucket/testbucket/ratelimit', data={
            'enabled': True,
            'max_read_ops': 1,
            'max_write_ops': 2,
            'max_read_bytes': 3,
            'max_write_bytes': 4,
            'max_list_ops': 5,
            'max_delete_ops': 6
        })
        self.assertStatus(200)
        set_cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(set_cmd[set_cmd.index('--max-list-ops') + 1], '5')
        self.assertEqual(set_cmd[set_cmd.index('--max-delete-ops') + 1], '6')

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_list_delete_ops_omitted(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/bucket/testbucket/ratelimit', data={'enabled': True})
        self.assertStatus(200)
        set_cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(set_cmd[:2], ['ratelimit', 'enable'])
        for flag in ('--max-read-ops', '--max-write-ops', '--max-read-bytes',
                     '--max-write-bytes', '--max-list-ops', '--max-delete-ops'):
            self.assertNotIn(flag, set_cmd)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_set_rate_limit_partial_without_enabled(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (0, "", "")

        self._put('/test/api/rgw/bucket/testbucket/ratelimit', data={
            'max_delete_ops': 6
        })
        self.assertStatus(200)
        self.assertEqual(send_rgwadmin_command.call_count, 1)
        set_cmd = send_rgwadmin_command.call_args_list[0][0][0]
        self.assertEqual(set_cmd[:2], ['ratelimit', 'set'])
        self.assertEqual(set_cmd[set_cmd.index('--max-delete-ops') + 1], '6')
        self.assertNotIn('enable', set_cmd)
        self.assertNotIn('disable', set_cmd)
        for flag in ('--max-read-ops', '--max-write-ops', '--max-read-bytes',
                     '--max-write-bytes', '--max-list-ops'):
            self.assertNotIn(flag, set_cmd)
