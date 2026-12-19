# -*- coding: utf-8 -*-

import subprocess
from unittest import TestCase
from unittest.mock import call, patch

from ..services.rgw_client import RgwTopicmanagement


class RgwTopicSubscribedBucketsTest(TestCase):

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_topic_skips_subscribed_buckets(self, send_rgwadmin_command):
        metadata = {
            'data': {
                'owner': 'user1',
                'name': 'topic1',
                'dest': {'push_endpoint': 'https://user:secret@127.0.0.1:443'},
                'arn': 'arn:aws:sns:shared::topic1',
                'opaqueData': '',
                'policy': '{}',
            }
        }
        send_rgwadmin_command.return_value = (0, metadata, '')

        result = RgwTopicmanagement().get_topic(':topic1')

        self.assertNotIn('subscribed_buckets', result)
        self.assertEqual(result['key'], ':topic1')
        self.assertEqual(result['name'], 'topic1')
        self.assertNotIn('secret', result['dest']['push_endpoint'])
        send_rgwadmin_command.assert_called_once_with(
            ['metadata', 'get', 'topic::topic1'])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_subscribed_buckets(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (
            0,
            {
                'owner': 'user1',
                'name': 'topic1',
                'subscribed_buckets': ['bucket-1'],
            },
            '',
        )

        result = RgwTopicmanagement().get_subscribed_buckets(':topic1')

        self.assertEqual(result, ['bucket-1'])
        send_rgwadmin_command.assert_called_once_with(
            ['topic', 'get', '--topic', 'topic1'])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_subscribed_buckets_passes_tenant(self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (
            0, {'subscribed_buckets': ['bucket-1']}, '')

        result = RgwTopicmanagement().get_subscribed_buckets(
            'RGW22222222222222222:HttpTest')

        self.assertEqual(result, ['bucket-1'])
        send_rgwadmin_command.assert_called_once_with(
            ['topic', 'get', '--topic', 'HttpTest', '--tenant',
             'RGW22222222222222222'])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_subscribed_buckets_v1_has_no_bucket_mapping(
            self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (
            0, {'topic': {'name': 'topic1', 'dest': {}}}, '')

        result = RgwTopicmanagement().get_subscribed_buckets(':topic1')

        self.assertEqual(result, [])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_subscribed_buckets_without_topic_get_command(
            self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (
            1, '', 'Command not found: topic get --topic topic1')

        result = RgwTopicmanagement().get_subscribed_buckets(':topic1')

        self.assertEqual(result, [])

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_subscribed_buckets_unavailable_on_command_failure(
            self, send_rgwadmin_command):
        send_rgwadmin_command.return_value = (
            1, '', 'ERROR: could not get topic: (5) Input/output error')

        result = RgwTopicmanagement().get_subscribed_buckets(':topic1')

        self.assertIsNone(result)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_get_subscribed_buckets_unavailable_on_timeout(
            self, send_rgwadmin_command):
        send_rgwadmin_command.side_effect = subprocess.TimeoutExpired(
            ['topic', 'get'], 10)

        result = RgwTopicmanagement().get_subscribed_buckets(':topic1')

        self.assertIsNone(result)

    @patch('dashboard.services.rgw_client.mgr.send_rgwadmin_command')
    def test_list_topics_skips_subscribed_buckets(self, send_rgwadmin_command):
        send_rgwadmin_command.side_effect = [
            (0, [':topic1'], ''),
            (0, {'data': {'name': 'topic1', 'dest': {}}}, ''),
        ]

        result = RgwTopicmanagement().list_topics()

        self.assertEqual(result[0]['key'], ':topic1')
        self.assertNotIn('subscribed_buckets', result[0])
        send_rgwadmin_command.assert_has_calls([
            call(['metadata', 'list', 'topic']),
            call(['metadata', 'get', 'topic::topic1']),
        ])
        self.assertEqual(send_rgwadmin_command.call_count, 2)
