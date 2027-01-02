# -*- coding: utf-8 -*-
import uuid
from contextlib import contextmanager
from typing import Any, Dict, List, Optional
from unittest import mock

from ceph.deployment.drive_group import DeviceSelection, DriveGroupSpec  # type: ignore
from ceph.deployment.service_spec import PlacementSpec

from .. import mgr
from ..controllers._version import APIVersion
from ..controllers.osd import Osd, OsdFlagsController, OsdUi
from ..services.osd import OsdDeploymentOptions
from ..tests import ControllerTestCase
from ..tools import NotificationQueue, TaskManager
from .helper import update_dict  # pylint: disable=import-error


class OsdHelper(object):
    DEFAULT_OSD_IDS = [0, 1, 2]

    @staticmethod
    def _gen_osdmap_tree_node(node_id: int, node_type: str, children: Optional[List[int]] = None,
                              update_data: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        assert node_type in ['root', 'host', 'osd']
        if node_type in ['root', 'host']:
            assert children is not None

        node_types = {
            'root': {
                'id': node_id,
                'name': 'default',
                'type': 'root',
                'type_id': 10,
                'children': children,
            },
            'host': {
                'id': node_id,
                'name': 'ceph-1',
                'type': 'host',
                'type_id': 1,
                'pool_weights': {},
                'children': children,
            },
            'osd': {
                'id': node_id,
                'device_class': 'hdd',
                'type': 'osd',
                'type_id': 0,
                'crush_weight': 0.009796142578125,
                'depth': 2,
                'pool_weights': {},
                'exists': 1,
                'status': 'up',
                'reweight': 1.0,
                'primary_affinity': 1.0,
                'name': 'osd.{}'.format(node_id),
            }
        }
        node = node_types[node_type]

        return update_dict(node, update_data) if update_data else node

    @staticmethod
    def _gen_osd_stats(osd_id: int, update_data: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        stats = {
            'osd': osd_id,
            'up_from': 11,
            'seq': 47244640581,
            'num_pgs': 50,
            'kb': 10551288,
            'kb_used': 1119736,
            'kb_used_data': 5504,
            'kb_used_omap': 0,
            'kb_used_meta': 1048576,
            'kb_avail': 9431552,
            'statfs': {
                'total': 10804518912,
                'available': 9657909248,
                'internally_reserved': 1073741824,
                'allocated': 5636096,
                'data_stored': 102508,
                'data_compressed': 0,
                'data_compressed_allocated': 0,
                'data_compressed_original': 0,
                'omap_allocated': 0,
                'internal_metadata': 1073741824
            },
            'hb_peers': [0, 1],
            'snap_trim_queue_len': 0,
            'num_snap_trimming': 0,
            'op_queue_age_hist': {
                'histogram': [],
                'upper_bound': 1
            },
            'perf_stat': {
                'commit_latency_ms': 0.0,
                'apply_latency_ms': 0.0,
                'commit_latency_ns': 0,
                'apply_latency_ns': 0
            },
            'alerts': [],
        }
        return stats if not update_data else update_dict(stats, update_data)

    @staticmethod
    def _gen_osd_map_osd(osd_id: int) -> Dict[str, Any]:
        return {
            'osd': osd_id,
            'up': 1,
            'in': 1,
            'weight': 1.0,
            'primary_affinity': 1.0,
            'last_clean_begin': 0,
            'last_clean_end': 0,
            'up_from': 5,
            'up_thru': 21,
            'down_at': 0,
            'lost_at': 0,
            'public_addrs': {
                'addrvec': [{
                    'type': 'v2',
                    'nonce': 1302,
                    'addr': '172.23.0.2:6802'
                }, {
                    'type': 'v1',
                    'nonce': 1302,
                    'addr': '172.23.0.2:6803'
                }]
            },
            'cluster_addrs': {
                'addrvec': [{
                    'type': 'v2',
                    'nonce': 1302,
                    'addr': '172.23.0.2:6804'
                }, {
                    'type': 'v1',
                    'nonce': 1302,
                    'addr': '172.23.0.2:6805'
                }]
            },
            'heartbeat_back_addrs': {
                'addrvec': [{
                    'type': 'v2',
                    'nonce': 1302,
                    'addr': '172.23.0.2:6808'
                }, {
                    'type': 'v1',
                    'nonce': 1302,
                    'addr': '172.23.0.2:6809'
                }]
            },
            'heartbeat_front_addrs': {
                'addrvec': [{
                    'type': 'v2',
                    'nonce': 1302,
                    'addr': '172.23.0.2:6806'
                }, {
                    'type': 'v1',
                    'nonce': 1302,
                    'addr': '172.23.0.2:6807'
                }]
            },
            'state': ['exists', 'up'],
            'uuid': str(uuid.uuid4()),
            'public_addr': '172.23.0.2:6803/1302',
            'cluster_addr': '172.23.0.2:6805/1302',
            'heartbeat_back_addr': '172.23.0.2:6809/1302',
            'heartbeat_front_addr': '172.23.0.2:6807/1302',
            'id': osd_id,
        }

    @classmethod
    def gen_osdmap(cls, ids: Optional[List[int]] = None) -> Dict[str, Any]:
        return {str(i): cls._gen_osd_map_osd(i) for i in ids or cls.DEFAULT_OSD_IDS}

    @classmethod
    def gen_osd_stats(cls, ids: Optional[List[int]] = None) -> List[Dict[str, Any]]:
        return [cls._gen_osd_stats(i) for i in ids or cls.DEFAULT_OSD_IDS]

    @classmethod
    def gen_osdmap_tree_nodes(cls, ids: Optional[List[int]] = None) -> List[Dict[str, Any]]:
        return [
            cls._gen_osdmap_tree_node(-1, 'root', [-3]),
            cls._gen_osdmap_tree_node(-3, 'host', ids or cls.DEFAULT_OSD_IDS),
        ] + [cls._gen_osdmap_tree_node(node_id, 'osd') for node_id in ids or cls.DEFAULT_OSD_IDS]

    @classmethod
    def gen_mgr_get_counter(cls) -> List[List[int]]:
        return [[1551973855, 35], [1551973860, 35], [1551973865, 35], [1551973870, 35]]

    @staticmethod
    def mock_inventory_host(orch_client_mock, devices_data: Dict[str, str]) -> None:
        class MockDevice:
            def __init__(self, human_readable_type, path, available=True):
                self.human_readable_type = human_readable_type
                self.available = available
                self.path = path

        def create_inventory_host(host, devices_data):
            inventory_host = mock.Mock()
            inventory_host.devices.devices = []
            for data in devices_data:
                if data['host'] != host:
                    continue
                inventory_host.devices.devices.append(MockDevice(data['type'], data['path']))
            return inventory_host

        hosts = set()
        for device in devices_data:
            hosts.add(device['host'])

        inventory = [create_inventory_host(host, devices_data) for host in hosts]
        orch_client_mock.inventory.list.return_value = inventory


class OsdTest(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([Osd, OsdUi])
        NotificationQueue.start_queue()
        TaskManager.init()

    @classmethod
    def tearDownClass(cls):
        NotificationQueue.stop()

    @contextmanager
    def _mock_osd_list(self, osd_stat_ids, osdmap_tree_node_ids, osdmap_ids):
        def mgr_get_replacement(*args, **kwargs):
            method = args[0] or kwargs['method']
            if method == 'osd_stats':
                return {'osd_stats': OsdHelper.gen_osd_stats(osd_stat_ids)}
            if method == 'osd_map_tree':
                return {'nodes': OsdHelper.gen_osdmap_tree_nodes(osdmap_tree_node_ids)}
            raise NotImplementedError()

        def mgr_get_counter_replacement(svc_type, _, path):
            if svc_type == 'osd':
                return {path: OsdHelper.gen_mgr_get_counter()}
            raise NotImplementedError()

        with mock.patch.object(Osd, 'get_osd_map', return_value=OsdHelper.gen_osdmap(osdmap_ids)):
            with mock.patch.object(mgr, 'get', side_effect=mgr_get_replacement):
                with mock.patch.object(
                    mgr, "get_unlabeled_counter", side_effect=mgr_get_counter_replacement
                ):
                    with mock.patch.object(
                        mgr, "get_unlabeled_counter_latest", return_value=1146609664
                    ):
                        with mock.patch.object(Osd, 'get_removing_osds', return_value=[]):
                            yield

    def _get_drive_group_data(self, service_id='all_hdd', host_pattern_k='host_pattern',
                              host_pattern_v='*'):
        return {
            'method': 'drive_groups',
            'data': [
                {
                    'service_type': 'osd',
                    'service_id': service_id,
                    'data_devices': {
                        'rotational': True
                    },
                    host_pattern_k: host_pattern_v
                }
            ],
            'tracking_id': 'all_hdd, b_ssd'
        }

    def test_osd_list_aggregation(self):
        """
        This test emulates the state of a cluster where an OSD has only been
        removed (with e.g. `ceph osd rm`), but it hasn't been removed from the
        CRUSH map.  Ceph reports a health warning alongside a `1 osds exist in
        the crush map but not in the osdmap` warning in such a case.
        """
        osds_actual = [0, 1]
        osds_leftover = [0, 1, 2]
        with self._mock_osd_list(osd_stat_ids=osds_actual, osdmap_tree_node_ids=osds_leftover,
                                 osdmap_ids=osds_actual):
            self._get('/api/osd', version=APIVersion(1, 1))
            self.assertEqual(len(self.json_body()), 2, 'It should display two OSDs without failure')
            self.assertStatus(200)

    def test_osd_list_host_with_intermediate_crush_bucket(self):
        osd_ids = [0, 1]
        tree_nodes = OsdHelper.gen_osdmap_tree_nodes(osd_ids)

        host = next(node for node in tree_nodes if node['type'] == 'host')
        host['children'] = [-4]

        tree_nodes.insert(2, {
            'id': -4,
            'name': 'ceph-1-dg1',
            'type': 'diskgroup',
            'type_id': 1,
            'pool_weights': {},
            'children': osd_ids
        })

        osd_map = {
            int(osd_id): osd
            for osd_id, osd in OsdHelper.gen_osdmap(osd_ids).items()
        }
        with mock.patch.object(OsdHelper, 'gen_osdmap', return_value=osd_map), \
                mock.patch.object(OsdHelper, 'gen_osdmap_tree_nodes',
                                  return_value=tree_nodes):
            with self._mock_osd_list(osd_stat_ids=osd_ids,
                                     osdmap_tree_node_ids=osd_ids,
                                     osdmap_ids=osd_ids):
                self._get('/api/osd', version=APIVersion(1, 1))
                self.assertStatus(200)
                result = self.json_body()
                self.assertEqual(len(result), len(osd_ids))
                for osd in result:
                    self.assertEqual(osd['host']['id'], -3)
                    self.assertEqual(osd['host']['name'], 'ceph-1')

    def _mock_osd_list_two_hosts(self):
        """
        OSDs 0 and 1 (hdd) on host ceph-1, OSD 2 (ssd) on host ceph-2.
        OSD 1 is the largest; OSD 2 is out and down with the noout flag.
        """
        osd_ids = [0, 1, 2]
        tree_nodes = OsdHelper.gen_osdmap_tree_nodes(osd_ids)
        root = next(node for node in tree_nodes if node['type'] == 'root')
        host = next(node for node in tree_nodes if node['type'] == 'host')
        root['children'] = [-3, -5]
        host['children'] = [0, 1]
        tree_nodes.append(dict(host, id=-5, name='ceph-2', children=[2]))
        next(node for node in tree_nodes if node['id'] == 2)['device_class'] = 'ssd'
        osd_map = {
            int(osd_id): osd
            for osd_id, osd in OsdHelper.gen_osdmap(osd_ids).items()
        }
        # the mgr hands 'state' over as a tuple, not a list
        osd_map[2].update({'up': 0, 'in': 0, 'state': ('exists', 'noout')})
        osd_stats = OsdHelper.gen_osd_stats(osd_ids)
        osd_stats[1]['statfs']['total'] *= 2
        return mock.patch.multiple(OsdHelper, gen_osdmap=mock.Mock(return_value=osd_map),
                                   gen_osdmap_tree_nodes=mock.Mock(return_value=tree_nodes),
                                   gen_osd_stats=mock.Mock(return_value=osd_stats))

    def _osd_list_ids(self, query):
        self._get('/api/osd' + query, version=APIVersion(1, 1))
        self.assertStatus(200)
        return [osd['id'] for osd in self.json_body()]

    def test_osd_list_search_by_column(self):
        osd_ids = [0, 1, 2]
        with self._mock_osd_list_two_hosts():
            with self._mock_osd_list(osd_stat_ids=osd_ids, osdmap_tree_node_ids=osd_ids,
                                     osdmap_ids=osd_ids):
                # host; the total count follows the search (it is what the table pages by)
                self.assertEqual(self._osd_list_ids('?search=ceph-2'), [2])
                self.assertHeader('X-Total-Count', '1')
                # device class
                self.assertEqual(self._osd_list_ids('?search=ssd'), [2])
                self.assertEqual(self._osd_list_ids('?search=hdd'), [0, 1])
                # status (in/out, up/down) and flags
                self.assertEqual(self._osd_list_ids('?search=down'), [2])
                self.assertEqual(self._osd_list_ids('?search=out'), [2])
                self.assertEqual(self._osd_list_ids('?search=noout'), [2])
                # id still works (and "1" also matches host ceph-1)
                self.assertEqual(self._osd_list_ids('?search=1'), [0, 1])
                # an OSD matching several columns is listed once
                self.assertEqual(self._osd_list_ids('?search=ceph'), [0, 1, 2])
                self.assertHeader('X-Total-Count', '3')

    def test_osd_list_collected_states(self):
        osd_ids = [0, 1, 2]
        osd_map = OsdHelper.gen_osdmap(osd_ids)
        osd_map['1'].update({'up': 0, 'state': ('exists', 'destroyed')})
        osd_map['2'].update({'up': 0, 'in': 0, 'state': ('exists',)})
        with mock.patch.object(OsdHelper, 'gen_osdmap', return_value=osd_map):
            with self._mock_osd_list(osd_stat_ids=osd_ids, osdmap_tree_node_ids=osd_ids,
                                     osdmap_ids=osd_ids):
                self._get('/api/osd', version=APIVersion(1, 1))
                self.assertStatus(200)
                self.assertEqual([osd['collectedStates'] for osd in self.json_body()],
                                 [['in', 'up'], ['in', 'destroyed'], ['out', 'down']])

    def test_osd_list_sort(self):
        osd_ids = [0, 1, 2]
        with self._mock_osd_list_two_hosts():
            with self._mock_osd_list(osd_stat_ids=osd_ids, osdmap_tree_node_ids=osd_ids,
                                     osdmap_ids=osd_ids):
                # one OSD per page: the first page must hold the global first item
                self.assertEqual(self._osd_list_ids('?limit=1&sort=-host.name'), [2])
                self.assertEqual(self._osd_list_ids('?limit=1&sort=-tree.device_class'), [2])
                self.assertEqual(self._osd_list_ids('?limit=1&sort=-stats.stat_bytes'), [1])
                self.assertEqual(self._osd_list_ids('?limit=1&sort=%2Bstats.numpg'), [0])
                self.assertEqual(self._osd_list_ids('?limit=1&sort=%2BcollectedStates'), [0])
                self.assertEqual(self._osd_list_ids('?limit=1&offset=2&sort=%2Bhost.name'), [2])
                # several OSDs per page: the page itself is sorted, not in OSD map order
                self.assertEqual(self._osd_list_ids('?limit=3&sort=-id'), [2, 1, 0])
                self.assertEqual(self._osd_list_ids('?limit=3&sort=-host.name'), [2, 0, 1])
                self.assertEqual(self._osd_list_ids('?limit=3&sort=-stats.stat_bytes'), [1, 0, 2])
                self.assertEqual(self._osd_list_ids('?limit=2&sort=-tree.device_class'), [2, 0])
                self.assertEqual(self._osd_list_ids('?limit=-1&sort=-collectedStates'), [2, 0, 1])

    def test_osd_list_sort_with_missing_stats(self):
        osd_ids = [0, 1, 2]
        osd_stats = OsdHelper.gen_osd_stats(osd_ids)
        osd_stats[0].update({'num_pgs': None, 'statfs': None, 'kb': None})
        osd_stats[1].update({'num_pgs': 10, 'statfs': None})  # the size falls back to kb
        osd_stats.pop()  # no stats at all for OSD 2
        with self._mock_osd_list_two_hosts(), \
                mock.patch.object(OsdHelper, 'gen_osd_stats', return_value=osd_stats):
            with self._mock_osd_list(osd_stat_ids=osd_ids, osdmap_tree_node_ids=osd_ids,
                                     osdmap_ids=osd_ids):
                self.assertEqual(self._osd_list_ids('?sort=-stats.stat_bytes'), [1, 0, 2])
                self.assertEqual(self._osd_list_ids('?sort=-stats.numpg'), [1, 0, 2])

    @mock.patch('dashboard.controllers.osd.CephService')
    def test_osd_scrub(self, ceph_service):
        self._task_post('/api/osd/1/scrub', {'deep': True})
        ceph_service.send_command.assert_called_once_with('mon', 'osd deep-scrub', who='1')
        self.assertStatus(200)
        self.assertJsonBody(None)

    @mock.patch('dashboard.controllers.osd.CephService')
    def test_osd_create_bare(self, ceph_service):
        ceph_service.send_command.return_value = '5'
        sample_data = {
            'uuid': 'f860ca2e-757d-48ce-b74a-87052cad563f',
            'svc_id': 5
        }

        data = {
            'method': 'bare',
            'data': sample_data,
            'tracking_id': 'bare-5'
        }
        self._task_post('/api/osd', data)
        self.assertStatus(201)
        ceph_service.send_command.assert_called()

        # unknown method
        data['method'] = 'other'
        self._task_post('/api/osd', data)
        self.assertStatus(400)
        res = self.json_body()
        self.assertIn('Unknown method', res['detail'])

        # svc_id is not int
        data['data']['svc_id'] = "five"
        data['method'] = 'bare'
        self._task_post('/api/osd', data)
        self.assertStatus(400)
        res = self.json_body()
        self.assertIn(data['data']['svc_id'], res['detail'])

    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_osd_create_with_drive_groups(self, instance):
        # without orchestrator service
        fake_client = mock.Mock()
        instance.return_value = fake_client

        # Valid DriveGroup
        data = self._get_drive_group_data()

        # Without orchestrator service
        fake_client.available.return_value = False
        self._task_post('/api/osd', data)
        self.assertStatus(503)

        # With orchestrator service
        fake_client.available.return_value = True
        fake_client.get_missing_features.return_value = []
        self._task_post('/api/osd', data)
        self.assertStatus(201)
        dg_specs = [DriveGroupSpec(placement=PlacementSpec(host_pattern='*'),
                                   service_id='all_hdd',
                                   service_type='osd',
                                   data_devices=DeviceSelection(rotational=True))]
        fake_client.osds.create.assert_called_with(dg_specs)

    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_osd_create_with_invalid_drive_groups(self, instance):
        # without orchestrator service
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []

        # Invalid DriveGroup
        data = self._get_drive_group_data('invalid_dg', 'host_pattern_wrong', 'unknown')
        self._task_post('/api/osd', data)
        self.assertStatus(400)

    @mock.patch('dashboard.controllers.osd.CephService')
    def test_osd_mark_all_actions(self, instance):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        action_list = ['OUT', 'IN', 'DOWN']

        for action in action_list:
            data = {'action': action}
            self._task_put('/api/osd/1/mark', data)
            self.assertStatus(200)

        # invalid mark
        instance.reset_mock()
        with self.assertLogs(level='ERROR') as cm:
            self._task_put('/api/osd/1/mark', {'action': 'OTHER'})
            instance.send_command.assert_not_called()
            self.assertIn('Invalid OSD mark action', cm.output[0])
            self.assertStatus(200)
            self.assertJsonBody(None)

        self._task_post('/api/osd/1/purge', {'svc_id': 1})
        instance.send_command.assert_called_once_with('mon', 'osd purge-actual', id=1,
                                                      yes_i_really_mean_it=True)
        self.assertStatus(200)
        self.assertJsonBody(None)

    @mock.patch('dashboard.controllers.osd.CephService')
    def test_reweight_osd(self, instance):
        instance.send_command.return_value = '5'
        uuid1 = str(uuid.uuid1())
        sample_data = {
            'uuid': uuid1,
            'svc_id': 1
        }
        data = {
            'method': 'bare',
            'data': sample_data,
            'tracking_id': 'bare-1'
        }
        self._task_post('/api/osd', data)
        self._task_put('/api/osd/1/mark', {'action': 'DOWN'})
        self.assertStatus(200)
        self._task_post('/api/osd/1/reweight', {'weight': '1'})
        instance.send_command.assert_called_with('mon', 'osd reweight', id=1, weight=1.0)
        self.assertStatus(200)

    def _get_deployment_options(self, fake_client, devices_data: Dict[str, str]) -> Dict[str, Any]:
        OsdHelper.mock_inventory_host(fake_client, devices_data)
        self._get('/ui-api/osd/deployment_options')
        self.assertStatus(200)
        res = self.json_body()
        return res

    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_deployment_options(self, instance):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []

        devices_data = [
            {'type': 'hdd', 'path': '/dev/sda', 'host': 'host1'},
            {'type': 'hdd', 'path': '/dev/sdc', 'host': 'host1'},
            {'type': 'hdd', 'path': '/dev/sdb', 'host': 'host2'},
            {'type': 'hdd', 'path': '/dev/sde', 'host': 'host1'},
            {'type': 'hdd', 'path': '/dev/sdd', 'host': 'host2'},
        ]

        res = self._get_deployment_options(fake_client, devices_data)
        self.assertTrue(res['options'][OsdDeploymentOptions.COST_CAPACITY]['available'])
        assert res['recommended_option'] == OsdDeploymentOptions.COST_CAPACITY

        # we don't want cost_capacity enabled without hdds
        for data in devices_data:
            data['type'] = 'ssd'

        res = self._get_deployment_options(fake_client, devices_data)
        self.assertFalse(res['options'][OsdDeploymentOptions.COST_CAPACITY]['available'])
        self.assertFalse(res['options'][OsdDeploymentOptions.THROUGHPUT]['available'])
        self.assertEqual(res['recommended_option'], None)

    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_deployment_options_throughput(self, instance):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []

        devices_data = [
            {'type': 'ssd', 'path': '/dev/sda', 'host': 'host1'},
            {'type': 'ssd', 'path': '/dev/sdc', 'host': 'host1'},
            {'type': 'ssd', 'path': '/dev/sdb', 'host': 'host2'},
            {'type': 'hdd', 'path': '/dev/sde', 'host': 'host1'},
            {'type': 'hdd', 'path': '/dev/sdd', 'host': 'host2'},
        ]

        res = self._get_deployment_options(fake_client, devices_data)
        self.assertTrue(res['options'][OsdDeploymentOptions.COST_CAPACITY]['available'])
        self.assertTrue(res['options'][OsdDeploymentOptions.THROUGHPUT]['available'])
        self.assertFalse(res['options'][OsdDeploymentOptions.IOPS]['available'])
        assert res['recommended_option'] == OsdDeploymentOptions.THROUGHPUT

    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_deployment_options_with_hdds_and_nvmes(self, instance):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []

        devices_data = [
            {'type': 'ssd', 'path': '/dev/nvme01', 'host': 'host1'},
            {'type': 'ssd', 'path': '/dev/nvme02', 'host': 'host1'},
            {'type': 'ssd', 'path': '/dev/nvme03', 'host': 'host2'},
            {'type': 'hdd', 'path': '/dev/sde', 'host': 'host1'},
            {'type': 'hdd', 'path': '/dev/sdd', 'host': 'host2'},
        ]

        res = self._get_deployment_options(fake_client, devices_data)
        self.assertTrue(res['options'][OsdDeploymentOptions.COST_CAPACITY]['available'])
        self.assertFalse(res['options'][OsdDeploymentOptions.THROUGHPUT]['available'])
        self.assertTrue(res['options'][OsdDeploymentOptions.IOPS]['available'])
        assert res['recommended_option'] == OsdDeploymentOptions.COST_CAPACITY

    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_deployment_options_iops(self, instance):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []

        devices_data = [
            {'type': 'ssd', 'path': '/dev/nvme01', 'host': 'host1'},
            {'type': 'ssd', 'path': '/dev/nvme02', 'host': 'host1'},
            {'type': 'ssd', 'path': '/dev/nvme03', 'host': 'host2'}
        ]

        res = self._get_deployment_options(fake_client, devices_data)
        self.assertFalse(res['options'][OsdDeploymentOptions.COST_CAPACITY]['available'])
        self.assertFalse(res['options'][OsdDeploymentOptions.THROUGHPUT]['available'])
        self.assertTrue(res['options'][OsdDeploymentOptions.IOPS]['available'])

    @mock.patch('dashboard.controllers.osd.time')
    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_osd_delete_with_dict_status(self, instance, mock_time):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []

        fake_client.osds.removing_status.side_effect = [
            [{'osd_id': 7, 'started': True, 'draining': False}],
            []
        ]

        self._task_delete('/api/osd/7?force=true&preserve_id=true')
        self.assertStatus(204)

        fake_client.osds.remove.assert_called_once_with(['7'], True, zap=False)
        self.assertEqual(fake_client.osds.removing_status.call_count, 2)
        mock_time.sleep.assert_called_once_with(60)

    @mock.patch('dashboard.controllers.osd.time.sleep')
    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_osd_delete_with_zap(self, instance, _mock_sleep):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []
        fake_client.osds.removing_status.return_value = []

        self._task_delete('/api/osd/7?force=true&preserve_id=true&zap=true')
        self.assertStatus(204)

        fake_client.osds.remove.assert_called_once_with(['7'], True, zap=True)

    @mock.patch('dashboard.controllers.osd.time.sleep')
    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_osd_delete_zap_without_replace(self, instance, _mock_sleep):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []
        fake_client.osds.removing_status.return_value = []

        self._task_delete('/api/osd/7?force=true&preserve_id=false&zap=true')
        self.assertStatus(204)

        fake_client.osds.remove.assert_called_once_with(['7'], False, zap=True)

    @mock.patch('dashboard.controllers.osd.time.sleep')
    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_osd_delete_zap_defaults_to_false(self, instance, _mock_sleep):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []
        fake_client.osds.removing_status.return_value = []

        self._task_delete('/api/osd/7?force=true')
        self.assertStatus(204)

        fake_client.osds.remove.assert_called_once_with(['7'], False, zap=False)

    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_osd_delete_invalid_zap(self, instance):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []

        self._task_delete('/api/osd/7?force=true&zap=maybe')
        self.assertStatus(400)

        fake_client.osds.remove.assert_not_called()

    @mock.patch('dashboard.controllers.orchestrator.OrchClient.instance')
    def test_get_removing_osds_with_dict_status(self, instance):
        fake_client = mock.Mock()
        instance.return_value = fake_client
        fake_client.get_missing_features.return_value = []

        fake_client.osds.removing_status.return_value = [
            {'osd_id': 7, 'started': True},
            {'osd_id': 8, 'started': False}
        ]

        osd = Osd()
        removing_osds = osd.get_removing_osds()

        self.assertEqual(removing_osds, [7, 8])


class OsdFlagsTest(ControllerTestCase):
    FLAGS = ['pglog_hardlimit', 'purged_snapdirs', 'recovery_deletes',
             'sortbitwise']

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([OsdFlagsController])

    @mock.patch('dashboard.controllers.osd.CephService')
    def test_stretch_zones_is_not_a_flag(self, ceph_service):
        osd_map = {'flags_set': self.FLAGS + ['stretch_zones']}
        with mock.patch.object(mgr, 'get', return_value=osd_map):
            self._get('/api/osd/flags')
            self.assertStatus(200)
            self.assertJsonBody(self.FLAGS)
            self._put('/api/osd/flags', {'flags': self.FLAGS + ['noout']})
            self.assertStatus(200)
            self.assertJsonBody(sorted(self.FLAGS + ['noout']))
        ceph_service.send_command.assert_called_once_with(
            'mon', 'osd set', '', key='noout')
