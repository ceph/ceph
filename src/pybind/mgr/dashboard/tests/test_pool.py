# -*- coding: utf-8 -*-
# pylint: disable=protected-access
import time

try:
    import mock
except ImportError:
    import unittest.mock as mock

from .. import mgr
from ..controllers.pool import Pool
from ..controllers.task import Task
from ..exceptions import DashboardException
from ..tests import ControllerTestCase
from ..tools import NotificationQueue, TaskManager


class MockTask(object):
    percentages = []

    def set_progress(self, percentage):
        self.percentages.append(percentage)


class PoolControllerTest(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([Pool, Task])

    @mock.patch('dashboard.services.progress.get_progress_tasks')
    @mock.patch('dashboard.controllers.pool.Pool._get')
    @mock.patch('dashboard.services.ceph_service.CephService.send_command')
    def test_creation(self, send_command, _get, get_progress_tasks):
        _get.side_effect = [{
            'pool_name': 'test-pool',
            'pg_num': 64,
            'pg_num_target': 63,
            'pg_placement_num': 64,
            'pg_placement_num_target': 63
        }, {
            'pool_name': 'test-pool',
            'pg_num': 64,
            'pg_num_target': 64,
            'pg_placement_num': 64,
            'pg_placement_num_target': 64
        }]
        NotificationQueue.start_queue()
        TaskManager.init()

        def _send_cmd(*args, **kwargs):  # pylint: disable=unused-argument
            time.sleep(3)

        send_command.side_effect = _send_cmd
        get_progress_tasks.return_value = [], []

        self._task_post('/api/pool', {
            'pool': 'test-pool',
            'pool_type': 1,
            'pg_num': 64
        }, 10)
        self.assertStatus(201)
        self.assertEqual(_get.call_count, 2)
        NotificationQueue.stop()

    @mock.patch('dashboard.controllers.pool.RbdConfiguration')
    @mock.patch('dashboard.controllers.pool.Pool._wait_for_pgs')
    @mock.patch('dashboard.controllers.pool.Pool._get')
    @mock.patch('dashboard.services.ceph_service.CephService.send_command')
    def test_create_ec_pool_flags(self, send_command, _get, *_):
        _get.return_value = {'options': {}}
        NotificationQueue.start_queue()
        TaskManager.init()
        self._task_post('/api/pool', {
            'pool': 'ec-pool',
            'pool_type': 'erasure',
            'pg_num': 32,
            'erasure_code_profile': 'ecp',
            'flags': ['ec_overwrites', 'ec_optimizations']
        })
        NotificationQueue.stop()
        self.assertStatus(201)
        send_command.assert_any_call('mon', 'osd pool create', pool='ec-pool', pg_num=32,
                                     pgp_num=32, pool_type='erasure', erasure_code_profile='ecp',
                                     rule=None, enable_ec_optimizations=True)
        send_command.assert_any_call('mon', 'osd pool set', pool='ec-pool',
                                     var='allow_ec_overwrites', val='true')
        self.assertNotIn(
            mock.call('mon', 'osd pool set', pool='ec-pool', var='allow_ec_optimizations',
                      val='true'),
            send_command.call_args_list)

    @mock.patch('dashboard.controllers.pool.Pool._get')
    def test_wait_for_pgs_without_waiting(self, _get):
        _get.side_effect = [{
            'pool_name': 'test-pool',
            'pg_num': 32,
            'pg_num_target': 32,
            'pg_placement_num': 32,
            'pg_placement_num_target': 32
        }]
        Pool._wait_for_pgs('test-pool')
        self.assertEqual(_get.call_count, 1)

    @mock.patch('dashboard.controllers.pool.Pool._get')
    def test_wait_for_pgs_with_waiting(self, _get):
        task = MockTask()
        orig_method = TaskManager.current_task
        TaskManager.current_task = mock.MagicMock()
        TaskManager.current_task.return_value = task
        _get.side_effect = [{
            'pool_name': 'test-pool',
            'pg_num': 64,
            'pg_num_target': 32,
            'pg_placement_num': 64,
            'pg_placement_num_target': 64
        }, {
            'pool_name': 'test-pool',
            'pg_num': 63,
            'pg_num_target': 32,
            'pg_placement_num': 62,
            'pg_placement_num_target': 32
        }, {
            'pool_name': 'test-pool',
            'pg_num': 48,
            'pg_num_target': 32,
            'pg_placement_num': 48,
            'pg_placement_num_target': 32
        }, {
            'pool_name': 'test-pool',
            'pg_num': 48,
            'pg_num_target': 32,
            'pg_placement_num': 33,
            'pg_placement_num_target': 32
        }, {
            'pool_name': 'test-pool',
            'pg_num': 33,
            'pg_num_target': 32,
            'pg_placement_num': 32,
            'pg_placement_num_target': 32
        }, {
            'pool_name': 'test-pool',
            'pg_num': 32,
            'pg_num_target': 32,
            'pg_placement_num': 32,
            'pg_placement_num_target': 32
        }]
        Pool._wait_for_pgs('test-pool')
        self.assertEqual(_get.call_count, 6)
        self.assertEqual(task.percentages, [0, 5, 50, 73, 98])
        TaskManager.current_task = orig_method

    @mock.patch('dashboard.services.progress.get_progress_tasks')
    @mock.patch('dashboard.services.ceph_service.CephService.send_command')
    def test_migrate(self, send_command, get_progress_tasks):
        NotificationQueue.start_queue()
        TaskManager.init()

        def _send_cmd(*args, **kwargs):  # pylint: disable=unused-argument
            pass

        send_command.side_effect = _send_cmd
        get_progress_tasks.return_value = [], []

        self._task_post('/api/pool/test-pool/migrate', {
            'pg_num': '64',
            'pool_type': 'replicated',
            'size': '3',
            'target_size_ratio': '0.5',
            'bulk': 'true',
            'yes_i_really_mean_it': 'true',
            'autoscale_mode': 'on'
        }, 10)
        self.assertStatus(201)
        send_command.assert_called_once_with(
            'mon', 'osd pool migrate', pool='test-pool',
            pg_num=64, pool_type='replicated', size=3,
            target_size_ratio=0.5, bulk=True, yes_i_really_mean_it=True,
            autoscale_mode='on')
        NotificationQueue.stop()

    @mock.patch('dashboard.services.progress.get_progress_tasks')
    @mock.patch('dashboard.services.ceph_service.CephService.send_command')
    def test_migrate_defaults(self, send_command, get_progress_tasks):
        NotificationQueue.start_queue()
        TaskManager.init()

        def _send_cmd(*args, **kwargs):  # pylint: disable=unused-argument
            pass

        send_command.side_effect = _send_cmd
        get_progress_tasks.return_value = [], []

        # An empty body must be accepted: every parameter except the pool name
        # is optional, matching the 'osd pool migrate' CLI.
        self._task_post('/api/pool/test-pool/migrate', {}, 10)
        self.assertStatus(201)
        send_command.assert_called_once_with(
            'mon', 'osd pool migrate', pool='test-pool')
        NotificationQueue.stop()

    @mock.patch('dashboard.controllers.osd.CephService.get_pool_list_with_stats')
    @mock.patch('dashboard.controllers.osd.CephService.get_pool_list')
    def test_pool_list(self, get_pool_list, get_pool_list_with_stats):
        get_pool_list.return_value = [{
            'type': 3,
            'crush_rule': 1,
            'application_metadata': {
                'test_key': 'test_metadata'
            },
            'pool_name': 'test_name'
        }]
        mgr.get.side_effect = lambda key: {
            'osd_map_crush': {
                'rules': [{
                    'rule_id': 1,
                    'rule_name': 'test-rule'
                }]
            }
        }[key]
        Pool._pool_list()
        mgr.get.assert_called_with('osd_map_crush')
        self.assertEqual(get_pool_list.call_count, 1)
        # with stats
        get_pool_list_with_stats.return_value = get_pool_list.return_value
        Pool._pool_list(attrs='type', stats='True')
        self.assertEqual(get_pool_list_with_stats.call_count, 1)

    @mock.patch('dashboard.controllers.pool.Pool._get')
    @mock.patch('dashboard.services.ceph_service.CephService.send_command')
    def test_set_pool_name(self, send_command, _get):
        _get.return_value = {
            'options': {
                'compression_min_blob_size': '1'
            },
            'application_metadata': ['data1', 'data2']
        }

        def _send_cmd(*args, **kwargs):  # pylint: disable=unused-argument
            pass

        send_command.side_effect = _send_cmd
        NotificationQueue.start_queue()
        TaskManager.init()
        self._task_put('/api/pool/test-pool', {
            "flags": "ec_overwrites",
            "application_metadata": ['data3', 'data2'],
            "configuration": "test-conf",
            "compression_mode": 'unset',
            'compression_min_blob_size': '1',
            'compression_max_blob_size': '1',
            'compression_required_ratio': '1',
            'pool': 'test-pool',
            'pg_num': 64
        })
        NotificationQueue.stop()
        self.assertEqual(_get.call_count, 1)
        self.assertEqual(send_command.call_count, 10)

    def test_size_of_pool_over_zones_is_replica(self):
        kwargs = {'size': 6, 'pg_num': 32}
        Pool._size_as_replica({'num_zones': 2, 'size': 4}, kwargs)
        self.assertEqual(kwargs, {'replica': 3, 'pg_num': 32})

    def test_unchanged_size_of_pool_over_zones_is_not_set(self):
        kwargs = {'size': 4}
        Pool._size_as_replica({'num_zones': 2, 'size': 4}, kwargs)
        self.assertEqual(kwargs, {})

    def test_size_of_pool_over_zones_must_divide(self):
        with self.assertRaises(DashboardException):
            Pool._size_as_replica({'num_zones': 2, 'size': 4}, {'size': 5})

    def test_size_of_single_zone_pool_is_size(self):
        kwargs = {'size': 2}
        Pool._size_as_replica({'num_zones': 1, 'size': 3}, kwargs)
        self.assertEqual(kwargs, {'size': 2})
        Pool._size_as_replica({'size': 3}, kwargs)
        self.assertEqual(kwargs, {'size': 2})
