# -*- coding: utf-8 -*-
# pylint: disable=too-many-lines
import errno
import json
from copy import deepcopy
from unittest.mock import Mock, patch
from urllib.parse import urlencode

from nfs.export import AppliedExportResults
from object_format import ErrorResponse

from .. import mgr
from ..controllers._version import APIVersion
from ..controllers.nfs import NFSGaneshaCluster, NFSGaneshaExports, NFSGaneshaUi
from ..tests import ControllerTestCase
from ..tools import NotificationQueue, TaskManager


class NFSGaneshaExportsTest(ControllerTestCase):
    _nfs_module_export = {
        "export_id": 1,
        "path": "bk1",
        "cluster_id": "myc",
        "pseudo": "/bk-ps",
        "access_type": "RO",
        "squash": "root_id_squash",
        "security_label": False,
        "protocols": [
            4
        ],
        "transports": [
            "TCP",
            "UDP"
        ],
        "fsal": {
            "name": "RGW",
            "user_id": "dashboard",
            "access_key_id": "UUU5YVVOQ2P5QTOPYNAN",
            "secret_access_key": "7z87tMUUsHr67ZWx12pCbWkp9UyOldxhDuPY8tVN"
        },
        "clients": []
    }

    _applied_export = AppliedExportResults()

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls._expected_export = deepcopy(cls._nfs_module_export)
        del cls._expected_export['fsal']['access_key_id']
        del cls._expected_export['fsal']['secret_access_key']

    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        NotificationQueue.stop()

    @classmethod
    def setup_server(cls):
        NotificationQueue.start_queue()
        TaskManager.init()
        cls.setup_controllers([NFSGaneshaExports])

    def test_list_exports(self):
        mgr.remote = Mock(return_value=[self._nfs_module_export])

        self._get('/api/nfs-ganesha/export')
        self.assertStatus(200)
        self.assertJsonBody([self._expected_export])

    def test_get_export(self):
        mgr.remote = Mock(return_value=self._nfs_module_export)

        self._get('/api/nfs-ganesha/export/myc/1')
        self.assertStatus(200)
        self.assertJsonBody(self._expected_export)

    def test_create_export(self):
        export_create_body = deepcopy(self._expected_export)
        del export_create_body['export_id']
        export_create_body['pseudo'] = 'new-pseudo'

        applied_nfs_export = deepcopy(self._applied_export)
        applied_nfs_export.has_error = False
        mgr.remote.return_value = applied_nfs_export

        self._post('/api/nfs-ganesha/export',
                   export_create_body,
                   version=APIVersion(2, 0))
        self.assertStatus(201)
        self.assertJsonBody(export_create_body)

    def test_create_export_with_existing_pseudo_fails(self):
        export_create_body = deepcopy(self._expected_export)
        del export_create_body['export_id']
        pseudo = export_create_body["pseudo"]

        applied_nfs_export = deepcopy(self._applied_export)
        applied_nfs_export.has_error = True
        expected_error_string = f"Pseudo {pseudo} is already in use for export block at index 1"
        applied_nfs_export.mgr_status_value = Mock(return_value=expected_error_string)
        mgr.remote.return_value = applied_nfs_export

        self._post('/api/nfs-ganesha/export',
                   export_create_body,
                   version=APIVersion(2, 0))
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn(expected_error_string, response['detail'])

    def test_set_export(self):
        existing_export = deepcopy(self._nfs_module_export)
        updated_nfs_export = deepcopy(self._nfs_module_export)
        applied_nfs_export = deepcopy(self._applied_export)

        existing_export['fsal']['user_id'] = 'dashboard'
        existing_export['qos_block'] = {
            'enable_qos': True,
            'enable_bw_control': True,
            'max_export_write_bw': '100MB',
            'max_export_read_bw': '200MB',
        }

        updated_nfs_export['pseudo'] = 'updated-pseudo'
        applied_nfs_export.append(updated_nfs_export)
        applied_nfs_export.has_error = False
        mgr.remote.side_effect = [existing_export, applied_nfs_export]

        self._put('/api/nfs-ganesha/export/myc/2',
                  updated_nfs_export,
                  version=APIVersion(2, 0))
        self.assertStatus(200)
        expected_body = deepcopy(applied_nfs_export.changes[0])
        expected_body['qos_block'] = existing_export['qos_block']
        self.assertJsonBody(expected_body)
        # Existing QoS must be re-sent so export edits do not clear limits.
        apply_call = mgr.remote.call_args_list[-1]
        self.assertEqual(apply_call[0][0], 'nfs')
        self.assertEqual(apply_call[0][1], 'export_apply')
        applied_payload = json.loads(apply_call[0][3])
        self.assertEqual(applied_payload['qos_block'], existing_export['qos_block'])

    def test_delete_export(self):
        mgr.remote = Mock(side_effect=[self._nfs_module_export, None])

        self._delete('/api/nfs-ganesha/export/myc/2',
                     version=APIVersion(2, 0))
        self.assertStatus(204)

    def test_delete_export_not_found(self):
        mgr.remote = Mock(return_value=None)

        self._delete('/api/nfs-ganesha/export/myc/3',
                     version=APIVersion(2, 0))
        self.assertStatus(404)

    def test_get_export_qos(self):
        qos = {'enable_qos': True, 'enable_bw_control': True}
        mgr.remote = Mock(return_value=qos)

        self._get('/api/nfs-ganesha/export/qos?cluster_id=myc&pseudo_path=/foo')
        self.assertStatus(200)
        self.assertJsonBody(qos)
        mgr.remote.assert_called_with('nfs', 'get_export_qos', 'myc', '/foo', True)

    def test_enable_export_qos_bandwidth(self):
        mgr.remote = Mock(return_value=None)

        self._request('/api/nfs-ganesha/export/qos', 'PATCH', {
            'cluster_id': 'myc',
            'pseudo_path': '/foo',
            'combined_rw_bw_control': False,
            'max_export_write_bw': 1024,
            'max_export_read_bw': 2048,
        })
        self.assertStatus(200)
        mgr.remote.assert_called_with(
            'nfs', 'enable_export_qos_bw', 'myc', '/foo', False,
            max_export_write_bw='1024',
            max_export_read_bw='2048',
        )

    def test_enable_export_qos_bandwidth_combined(self):
        mgr.remote = Mock(return_value=None)

        self._request('/api/nfs-ganesha/export/qos', 'PATCH', {
            'cluster_id': 'myc',
            'pseudo_path': '/foo',
            'combined_rw_bw_control': True,
            'max_export_combined_bw': 4096,
            'max_client_combined_bw': 2048,
        })
        self.assertStatus(200)
        mgr.remote.assert_called_with(
            'nfs', 'enable_export_qos_bw', 'myc', '/foo', True,
            max_export_combined_bw='4096',
            max_client_combined_bw='2048',
        )

    def test_disable_export_qos_bandwidth(self):
        mgr.remote = Mock(return_value=None)

        self._request('/api/nfs-ganesha/export/qos', 'PATCH', {
            'cluster_id': 'myc',
            'pseudo_path': '/foo',
            'disable_qos': True,
        })
        self.assertStatus(200)
        mgr.remote.assert_called_once_with(
            'nfs', 'disable_export_qos_bw', 'myc', '/foo')

    def test_export_qos_bandwidth_failure_propagates(self):
        mgr.remote = Mock(side_effect=RuntimeError('qos error'))

        self._request('/api/nfs-ganesha/export/qos', 'PATCH', {
            'cluster_id': 'myc',
            'pseudo_path': '/foo',
            'max_export_write_bw': 1024,
        })
        self.assertStatus(400)

    def test_enable_export_qos_operations(self):
        mgr.remote = Mock(return_value=None)

        self._request('/api/nfs-ganesha/export/qos/ops', 'PATCH', {
            'cluster_id': 'myc',
            'pseudo_path': '/foo',
            'max_export_iops': 100,
            'max_client_iops': 50,
        })
        self.assertStatus(200)
        mgr.remote.assert_called_with(
            'nfs', 'enable_export_qos_ops', 'myc', '/foo',
            max_export_iops=100,
            max_client_iops=50,
        )

    def test_disable_export_qos_operations(self):
        mgr.remote = Mock(return_value=None)

        self._request('/api/nfs-ganesha/export/qos/ops', 'PATCH', {
            'cluster_id': 'myc',
            'pseudo_path': '/foo',
            'disable_ops': True,
        })
        self.assertStatus(200)
        mgr.remote.assert_called_once_with(
            'nfs', 'disable_export_qos_ops', 'myc', '/foo')

    def test_export_qos_operations_failure_propagates(self):
        mgr.remote = Mock(side_effect=RuntimeError('qos error'))

        self._request('/api/nfs-ganesha/export/qos/ops', 'PATCH', {
            'cluster_id': 'myc',
            'pseudo_path': '/foo',
            'max_export_iops': 100,
        })
        self.assertStatus(400)


class NFSGaneshaUiControllerTest(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([NFSGaneshaUi])

    @classmethod
    def _create_ls_dir_url(cls, fs_name, query_params):
        api_url = '/ui-api/nfs-ganesha/lsdir/{}'.format(fs_name)
        if query_params is not None:
            return '{}?{}'.format(api_url, urlencode(query_params))
        return api_url

    @patch('dashboard.controllers.nfs.CephFS')
    def test_lsdir(self, cephfs_class):
        cephfs_class.return_value.ls_dir.return_value = [
            {'path': '/foo'},
            {'path': '/foo/bar'}
        ]
        mocked_ls_dir = cephfs_class.return_value.ls_dir

        reqs = [
            {
                'params': None,
                'cephfs_ls_dir_args': ['/', 1],
                'path0': '/',
                'status': 200
            },
            {
                'params': {'root_dir': '/', 'depth': '1'},
                'cephfs_ls_dir_args': ['/', 1],
                'path0': '/',
                'status': 200
            },
            {
                'params': {'root_dir': '', 'depth': '1'},
                'cephfs_ls_dir_args': ['/', 1],
                'path0': '/',
                'status': 200
            },
            {
                'params': {'root_dir': '/foo', 'depth': '3'},
                'cephfs_ls_dir_args': ['/foo', 3],
                'path0': '/foo',
                'status': 200
            },
            {
                'params': {'root_dir': 'foo', 'depth': '6'},
                'cephfs_ls_dir_args': ['/foo', 5],
                'path0': '/foo',
                'status': 200
            },
            {
                'params': {'root_dir': '/', 'depth': '-1'},
                'status': 400
            },
            {
                'params': {'root_dir': '/', 'depth': 'abc'},
                'status': 400
            }
        ]

        for req in reqs:
            self._get(self._create_ls_dir_url('a', req['params']))
            self.assertStatus(req['status'])

            # Returned paths should contain root_dir as first element
            if req['status'] == 200:
                paths = self.json_body()['paths']
                self.assertEqual(paths[0], req['path0'])
                cephfs_class.assert_called_once_with('a')

            # Check the arguments passed to `CephFS.ls_dir`.
            if req.get('cephfs_ls_dir_args'):
                mocked_ls_dir.assert_called_once_with(*req['cephfs_ls_dir_args'])
            else:
                mocked_ls_dir.assert_not_called()
            mocked_ls_dir.reset_mock()
            cephfs_class.reset_mock()

    @patch('dashboard.controllers.nfs.cephfs')
    @patch('dashboard.controllers.nfs.CephFS')
    def test_lsdir_non_existed_dir(self, cephfs_class, cephfs):
        cephfs.ObjectNotFound = Exception
        cephfs.PermissionError = Exception
        cephfs_class.return_value.ls_dir.side_effect = cephfs.ObjectNotFound()
        self._get(self._create_ls_dir_url('a', {'root_dir': '/foo', 'depth': '3'}))
        cephfs_class.assert_called_once_with('a')
        cephfs_class.return_value.ls_dir.assert_called_once_with('/foo', 3)
        self.assertStatus(200)
        self.assertJsonBody({'paths': []})

    @patch('dashboard.controllers.nfs.mgr.remote')
    def test_status_available(self, mock_remote):
        mock_remote.return_value = ['cluster1', 'cluster2']

        self._get('/ui-api/nfs-ganesha/status')
        self.assertStatus(200)
        self.assertJsonBody({'available': True, 'message': None})

    def test_status_not_available(self):
        mgr.remote = Mock(side_effect=RuntimeError('Test'))
        self._get('/ui-api/nfs-ganesha/status')
        self.assertStatus(200)
        self.assertJsonBody({'available': False, 'message': 'Test'})


class NFSGaneshaClusterTest(ControllerTestCase):
    _cluster_info = {
        'mycluster': {
            'virtual_ip': None,
            'backend': [{'hostname': 'host1', 'ip': '10.0.0.1', 'port': 2049, 'status': 'running'}],
            'placement': {'count': 1},
            'enable_nfsv3': False,
            'enable_rdma': False,
            'deployment_type': 'standalone',
            'ingress_mode': None,
            'port': None,
            'monitor_port': None
        }
    }

    @classmethod
    def setup_server(cls):
        NotificationQueue.start_queue()
        TaskManager.init()
        cls.setup_controllers([NFSGaneshaCluster])

    @classmethod
    def tearDownClass(cls):
        super().tearDownClass()
        NotificationQueue.stop()

    def test_list_clusters(self):
        mgr.remote = Mock(return_value=['myc', 'myc2'])
        self._get('/api/nfs-ganesha/cluster',
                  version=APIVersion.EXPERIMENTAL)
        self.assertStatus(200)
        self.assertJsonBody(['myc', 'myc2'])

    def test_list_clusters_with_info(self):
        cluster_info = {
            'myc': {
                'deployment_type': 'standalone',
                'virtual_ip': None,
                'backend': [],
                'placement': {},
                'enable_rdma': False,
            }
        }
        mgr.remote = Mock(return_value=cluster_info)
        self._get('/api/nfs-ganesha/cluster?info=true',
                  version=APIVersion.EXPERIMENTAL)
        self.assertStatus(200)
        body = self.json_body()
        self.assertEqual(len(body), 1)
        self.assertEqual(body[0]['name'], 'myc')

    def test_create_cluster(self):
        mgr.remote = Mock(return_value=None)
        self._post('/api/nfs-ganesha/cluster',
                   {'cluster_id': 'newc'},
                   version=APIVersion(1, 0))
        self.assertStatus(201)
        mgr.remote.assert_called_once_with(
            'nfs', 'cluster_create',
            cluster_id='newc',
            placement=None,
            ingress=None,
            virtual_ip=None,
            ingress_mode=None,
            port=None,
            enable_rdma=False,
            rdma_port=None,
            enable_nfsv3=False,
            ingress_placement=None,
            bind_addrs=None,
            monitoring_addrs=None,
            monitoring_port=None,
            networks=None,
        )

    def test_create_cluster_with_placement(self):
        """The controller passes the placement dict through unchanged; the nfs
        module is responsible for normalising it to a placement string."""
        placement = {'hosts': ['host1', 'host2'], 'count': 2}
        mgr.remote = Mock(return_value=None)
        self._post('/api/nfs-ganesha/cluster',
                   {'cluster_id': 'newc', 'placement': placement},
                   version=APIVersion(1, 0))
        self.assertStatus(201)
        _, kwargs = mgr.remote.call_args
        self.assertEqual(kwargs['placement'], placement)

    def test_create_cluster_with_networks(self):
        """The controller passes networks through unchanged; the nfs module
        is responsible for stripping whitespace."""
        networks = ['10.0.0.0/24', ' 192.168.1.0/24 ']
        mgr.remote = Mock(return_value=None)
        self._post('/api/nfs-ganesha/cluster',
                   {'cluster_id': 'newc', 'networks': networks},
                   version=APIVersion(1, 0))
        self.assertStatus(201)
        _, kwargs = mgr.remote.call_args
        self.assertEqual(kwargs['networks'], networks)

    def test_create_cluster_empty_networks_passes_through(self):
        """An empty networks list is passed through as-is; the nfs module
        collapses it to None."""
        mgr.remote = Mock(return_value=None)
        self._post('/api/nfs-ganesha/cluster',
                   {'cluster_id': 'newc', 'networks': []},
                   version=APIVersion(1, 0))
        self.assertStatus(201)
        _, kwargs = mgr.remote.call_args
        self.assertEqual(kwargs['networks'], [])

    def test_create_cluster_failure_propagates(self):
        """Remote failure must surface as an HTTP error, not silently succeed."""
        mgr.remote = Mock(side_effect=RuntimeError('orch error'))
        self._post('/api/nfs-ganesha/cluster',
                   {'cluster_id': 'newc'},
                   version=APIVersion(1, 0))
        self.assertStatus(400)

    def test_create_cluster_cli_failure_propagates(self):
        """CLI-style (retval, body, status) failure must raise NFSException."""
        mgr.remote = Mock(return_value=(-1, '', 'Pool creation failed'))
        self._post('/api/nfs-ganesha/cluster',
                   {'cluster_id': 'newc'},
                   version=APIVersion(1, 0))
        self.assertStatus(400)

    def test_create_cluster_with_vip_and_ingress(self):
        """The controller passes the ingress_mode string through unchanged;
        the nfs module resolves it to an IngressType."""
        mgr.remote = Mock(return_value=None)
        self._post('/api/nfs-ganesha/cluster',
                   {'cluster_id': 'newc',
                    'ingress': True,
                    'virtual_ip': '10.0.0.100/24',
                    'ingress_mode': 'haproxy-standard'},
                   version=APIVersion(1, 0))
        self.assertStatus(201)
        _, kwargs = mgr.remote.call_args
        self.assertEqual(kwargs['virtual_ip'], '10.0.0.100/24')
        # raw string is forwarded; the nfs module converts it to IngressType
        self.assertEqual(kwargs['ingress_mode'], 'haproxy-standard')

    def test_delete_cluster(self):
        mgr.remote = Mock(return_value=None)
        self._delete('/api/nfs-ganesha/cluster/myc',
                     version=APIVersion(1, 0))
        self.assertStatus(204)
        mgr.remote.assert_called_once_with(
            'nfs', 'cluster_rm', cluster_id='myc'
        )

    def test_delete_cluster_failure_propagates(self):
        """Remote failure during delete must surface as an HTTP error."""
        mgr.remote = Mock(side_effect=RuntimeError('orch error'))
        self._delete('/api/nfs-ganesha/cluster/myc',
                     version=APIVersion(1, 0))
        self.assertStatus(400)

    def test_delete_cluster_cli_failure_propagates(self):
        """CLI-style (retval, body, status) failure during delete must raise NFSException."""
        mgr.remote = Mock(return_value=(-1, '', 'Cluster not found'))
        self._delete('/api/nfs-ganesha/cluster/myc',
                     version=APIVersion(1, 0))
        self.assertStatus(400)

    def test_get_cluster(self):
        mgr.remote = Mock(return_value=self._cluster_info)

        self._get('/api/nfs-ganesha/cluster/mycluster', version=APIVersion.EXPERIMENTAL)
        self.assertStatus(200)
        self.assertJsonBody({'name': 'mycluster', **self._cluster_info['mycluster']})

    def test_get_cluster_not_found(self):
        mgr.remote = Mock(side_effect=ErrorResponse(
            'cluster does not exist', -errno.ENOENT))

        self._get('/api/nfs-ganesha/cluster/nonexistent', version=APIVersion.EXPERIMENTAL)
        self.assertStatus(200)
        self.assertJsonBody(None)

    def test_get_cluster_qos(self):
        mgr.remote = Mock(return_value={
            'enable_qos': False,
            'enable_bw_control': False,
            'enable_iops_control': False,
            'combined_rw_bw_control': False,
        })

        self._get('/api/nfs-ganesha/cluster/qos?cluster_id=test1',
                  version=APIVersion(1, 0))
        self.assertStatus(200)
        mgr.remote.assert_called_with('nfs', 'get_cluster_qos', 'test1', True)

    def test_apply_cluster_qos(self):
        mgr.remote = Mock(return_value=None)

        self._request('/api/nfs-ganesha/cluster/qos', 'PATCH', {
            'cluster_id': 'test1',
            'qos_type': 'PerShare',
            'enable_bw': True,
            'enable_ops': True,
            'max_export_write_bw': 1024,
            'max_export_read_bw': 2048,
            'max_export_iops': 100,
        })
        self.assertStatus(200)
        mgr.remote.assert_called_with(
            'nfs', 'apply_cluster_qos', 'test1', 'PerShare',
            True, True, False, False, False,
            max_export_write_bw='1024',
            max_export_read_bw='2048',
            max_export_iops=100,
        )
