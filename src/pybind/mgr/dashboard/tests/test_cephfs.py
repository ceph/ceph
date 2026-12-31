# -*- coding: utf-8 -*-
import errno
import json
import unittest
import urllib.parse
from collections import defaultdict

import cephfs
from ceph.deployment.service_spec import PlacementSpec

try:
    from mock import Mock, patch
except ImportError:
    from unittest.mock import Mock, patch

from .. import mgr
from ..controllers.cephfs import CephFS, CephFSClients, CephFSMirror, \
    CephFSMirrorStatus, CephFSSnapshotSchedule, CephFSSubvolume, \
    CephFSSubvolumeGroups, CephFSSubvolumeSnapshots
from ..exceptions import DashboardException
from ..services.ceph_service import SendCommandError
from ..services.cephfs import ensure_mirroring_client_caps, \
    has_mirroring_mds_caps, unmanaged_volume_info
from ..tests import ControllerTestCase

UNMANAGED_VOLUME_ERROR = (-errno.EINVAL, '', 'failed to getxattr on subvolume metadata')
VOL_NAME = 'test_fs'
SUBVOL_NAME = 'sv1'
GROUP_NAME = 'g1'
SNAP_NAME = 'snap1'
SUBVOL_PATH = '/volumes/_nogroup/sv1'
GROUP_PATH = '/volumes/g1'


class MetaDataMock(object):
    def get(self, _x, _y):
        return 'bar'


def get_metadata_mock(key, meta_key):
    return {
        'mds': {
            None: None,  # Unknown key
            'foo': MetaDataMock()
        }[meta_key]
    }[key]


@patch('dashboard.mgr.get_metadata', Mock(side_effect=get_metadata_mock))
class CephFsTest(ControllerTestCase):
    cephFs = CephFS()

    def test_append_of_mds_metadata_if_key_is_not_found(self):
        mds_versions = defaultdict(list)
        # pylint: disable=protected-access
        self.cephFs._append_mds_metadata(mds_versions, None)
        self.assertEqual(len(mds_versions), 0)

    def test_append_of_mds_metadata_with_existing_metadata(self):
        mds_versions = defaultdict(list)
        # pylint: disable=protected-access
        self.cephFs._append_mds_metadata(mds_versions, 'foo')
        self.assertEqual(len(mds_versions), 1)
        self.assertEqual(mds_versions['bar'], ['foo'])


class CephFSCreateTest(ControllerTestCase):
    @classmethod
    def setup_server(cls):
        cls.setup_controllers([CephFS])

    def setUp(self):
        patcher = patch('dashboard.mgr.remote', Mock(return_value=(0, '', '')))
        self.remote = patcher.start()
        self.addCleanup(patcher.stop)

    def _create(self, placement):
        self._post('/api/cephfs', {
            'name': VOL_NAME,
            'service_spec': {'placement': placement, 'unmanaged': False}
        })

    def _mds_placement(self):
        module, cmd, _, args = self.remote.call_args[0]
        self.assertEqual((module, cmd), ('volumes', '_cmd_fs_volume_create'))
        return PlacementSpec.from_string(args['placement'])

    def test_placement(self):
        cases = [
            ({'label': 'mds'}, PlacementSpec(label='mds')),
            ({'hosts': ['host1', 'host2']}, PlacementSpec(hosts=['host1', 'host2'])),
            ({'hosts': ['node-1.example.com']}, PlacementSpec(hosts=['node-1.example.com'])),
            ({'hosts': []}, PlacementSpec(count=1)),
            ({}, PlacementSpec(count=1)),
        ]
        for placement, expected in cases:
            with self.subTest(placement=placement):
                self.remote.reset_mock()
                self._create(placement)
                self.assertStatus(201)
                self.assertEqual(self._mds_placement(), expected)

    def test_invalid_placement_is_rejected(self):
        for placement in ({'label': ['mds']}, {'hosts': 'host1'}, {'label': []},
                          {'hosts': {}}, {'hosts': [1]},
                          {'label': 'mds', 'hosts': ['host1']}):
            with self.subTest(placement=placement):
                self.remote.reset_mock()
                self._create(placement)
                self.assertStatus(400)
                self.remote.assert_not_called()


class CephFsStatusRankTableTest(unittest.TestCase):
    """The rank table of fs_status() for ranks that drain or are drained."""

    @staticmethod
    def _mgr_get(fs_map):
        def get(key):
            return {
                'fs_map': fs_map,
                'df': {'pools': [{'id': 1, 'stats': {'stored': 0, 'max_avail': 0}},
                                 {'id': 2, 'stats': {'stored': 0, 'max_avail': 0}}]},
                'osd_map': {'pools': [{'pool': 1, 'pool_name': 'meta'},
                                      {'pool': 2, 'pool_name': 'data'}]},
            }[key]
        return get

    @staticmethod
    def _fs_map(in_ranks, up, drained, draining):
        info = {}
        for rank, (gid, state) in up.items():
            info[f'gid_{gid}'] = {'gid': gid, 'name': f'mds{rank}', 'rank': rank,
                                  'state': state}
        return {
            'filesystems': [{
                'id': 1,
                'mdsmap': {
                    'fs_name': 'a',
                    'in': in_ranks,
                    'up': {f'mds_{r}': gid for r, (gid, _) in up.items()},
                    'failed': [],
                    'draining': draining,
                    'drained': drained,
                    'info': info,
                    'metadata_pool': 1,
                    'data_pools': [2],
                    'flags_state': {},
                },
            }],
            'standbys': [],
        }

    def _ranks(self, fs_map, rate=5.0):
        with patch.object(mgr, 'get', side_effect=self._mgr_get(fs_map)), \
                patch.object(mgr, 'get_unlabeled_counter_latest', return_value=1), \
                patch.object(mgr, 'get_metadata', return_value=None), \
                patch('dashboard.controllers.cephfs.CephService.get_rate',
                      return_value=rate):
            return CephFS().fs_status(1)['cephfs']['ranks']

    def test_draining_and_drained_ranks(self):
        # rank 0 and rank 1 are up:draining and not drained yet, rank 2 is
        # drained and held, rank 3 has no daemon and is not drained
        fs_map = self._fs_map(in_ranks=[0, 1, 2, 3],
                              up={0: (10, 'up:draining'), 1: (11, 'up:draining')},
                              drained=[2], draining=[0, 1, 2])
        ranks = self._ranks(fs_map)
        self.assertEqual([(r['rank'], r['state']) for r in ranks],
                         [(0, 'draining'), (1, 'draining'), (2, 'drained'), (3, 'failed')])
        self.assertEqual([r['activity'] for r in ranks], [5.0, 5.0, 0.0, 0.0])
        self.assertEqual([r['mds'] for r in ranks], ['mds0', 'mds1', '', ''])

    def test_drained_rank_zero_keeps_its_daemon(self):
        # rank 0 is drained: it keeps its daemon in up:draining and serves
        # clients. Rank 2 is drained and has no daemon.
        fs_map = self._fs_map(in_ranks=[0, 1, 2],
                              up={0: (10, 'up:draining'), 1: (11, 'up:active')},
                              drained=[0, 2], draining=[0, 2])
        ranks = self._ranks(fs_map)
        self.assertEqual([(r['rank'], r['state']) for r in ranks],
                         [(0, 'drained'), (1, 'active'), (2, 'drained')])
        self.assertEqual([r['activity'] for r in ranks], [5.0, 5.0, 0.0])
        self.assertEqual([r['mds'] for r in ranks], ['mds0', 'mds1', ''])

    def test_drained_rank_that_is_not_held(self):
        # the drain of rank 1 is cleared: it is only in the drained set
        fs_map = self._fs_map(in_ranks=[0, 1], up={0: (10, 'up:active')},
                              drained=[1], draining=[])
        ranks = self._ranks(fs_map)
        self.assertEqual([(r['rank'], r['state']) for r in ranks],
                         [(0, 'active'), (1, 'drained')])

    def test_no_drain(self):
        fs_map = self._fs_map(in_ranks=[0, 1], up={0: (10, 'up:active')},
                              drained=[], draining=[])
        ranks = self._ranks(fs_map)
        self.assertEqual([(r['rank'], r['state']) for r in ranks],
                         [(0, 'active'), (1, 'failed')])


class HasMirroringMdsCapsTest(unittest.TestCase):
    def test_allow_rwps_fsname(self):
        self.assertTrue(has_mirroring_mds_caps('allow rwps fsname=myfs', 'myfs'))

    def test_allow_star(self):
        self.assertTrue(has_mirroring_mds_caps('allow *', 'myfs'))

    def test_allow_rwps_unrestricted(self):
        self.assertTrue(has_mirroring_mds_caps('allow rwps', 'myfs'))

    def test_allow_r_fsname(self):
        self.assertFalse(has_mirroring_mds_caps('allow r fsname=myfs', 'myfs'))

    def test_missing_snapshot_flag(self):
        self.assertFalse(has_mirroring_mds_caps('allow rwp fsname=myfs', 'myfs'))

    def test_missing_pin_flag(self):
        self.assertFalse(has_mirroring_mds_caps('allow rws fsname=myfs', 'myfs'))

    def test_wrong_fsname(self):
        self.assertFalse(has_mirroring_mds_caps('allow rwps fsname=otherfs', 'myfs'))

    def test_restricted_path(self):
        self.assertFalse(has_mirroring_mds_caps('allow rwps fsname=myfs path=/foo',
                                                'myfs'))

    def test_root_path(self):
        self.assertTrue(has_mirroring_mds_caps('allow rwps fsname=myfs path=/',
                                               'myfs'))

    def test_empty_caps(self):
        self.assertFalse(has_mirroring_mds_caps('', 'myfs'))
        self.assertFalse(has_mirroring_mds_caps(None, 'myfs'))

    def test_multiple_grants_one_matches(self):
        caps = 'allow r fsname=otherfs, allow rwps fsname=myfs'
        self.assertTrue(has_mirroring_mds_caps(caps, 'myfs'))


class CephFSClientsTest(unittest.TestCase):
    """Clients list must not raise when MDS rank 0 is down (File Systems /tabs)."""

    @patch('dashboard.controllers.cephfs.CephService.send_command')
    def test_get_suppresses_send_command_error(self, send_command):
        send_command.side_effect = SendCommandError(
            'Resource temporarily unavailable', 'session ls', {}, -errno.EAGAIN)
        clients = CephFSClients(Mock(), fscid=1)
        # ViewCache returns (status, value); call underlying getter via fn path.
        status, value = clients.get('True')
        self.assertEqual(value, [])
        self.assertIn(status, (0, 1, 2))  # VALUE_OK / STALE / NONE

    @patch('dashboard.controllers.cephfs.CephService.send_command')
    def test_get_raises_send_command_error_when_not_suppressed(self, send_command):
        send_command.side_effect = SendCommandError(
            'Resource temporarily unavailable', 'session ls', {}, -errno.EAGAIN)
        clients = CephFSClients(Mock(), fscid=1)
        with self.assertRaises(SendCommandError):
            clients.get('False')

    @patch('dashboard.controllers.cephfs.CephService.send_command')
    def test_get_suppresses_cephfs_wouldblock(self, send_command):
        # LibCephFS raises cephfs.WouldBlock (cephfs.Error), not builtin OSError.
        send_command.side_effect = cephfs.WouldBlock(
            -errno.EAGAIN, 'Resource temporarily unavailable')
        clients = CephFSClients(Mock(), fscid=1)
        _status, value = clients.get('True')
        self.assertEqual(value, [])


class EnsureMirroringClientCapsTest(unittest.TestCase):
    @patch('dashboard.services.cephfs.CephService.send_command')
    def test_missing_user_is_allowed(self, send_command):
        send_command.side_effect = SendCommandError(
            'failed to find client.mirror', 'auth get', {}, -errno.ENOENT)
        ensure_mirroring_client_caps('client.mirror', 'myfs')

    @patch('dashboard.services.cephfs.CephService.send_command')
    def test_existing_user_with_valid_caps(self, send_command):
        send_command.return_value = [{
            'entity': 'client.mirror',
            'caps': {'mds': 'allow rwps fsname=myfs'}
        }]
        ensure_mirroring_client_caps('client.mirror', 'myfs')

    @patch('dashboard.services.cephfs.CephService.send_command')
    def test_existing_user_with_invalid_caps(self, send_command):
        send_command.return_value = [{
            'entity': 'client.admin',
            'caps': {'mds': 'allow r fsname=myfs'}
        }]
        with self.assertRaises(DashboardException) as ctx:
            ensure_mirroring_client_caps('client.admin', 'myfs')
        self.assertEqual(str(ctx.exception), 'Invalid capabilities on the MDS')
        self.assertEqual(ctx.exception.code, 'invalid_mds_caps')


class CephFSMirrorTest(ControllerTestCase):  # pylint: disable=too-many-public-methods

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([CephFSMirror])

    def test_list_success(self):
        fs_name = 'test_fs'
        expected_peers = [
            {
                'uuid': {
                    'client_name': 'client.mirror',
                    'site_name': 'remote-site',
                    'fs_name': 'test_fs'
                }
            }
        ]
        mock_output = json.dumps(expected_peers)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._get(f'/api/cephfs/mirror/{fs_name}')
        self.assertStatus(200)
        self.assertJsonBody(expected_peers)
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_peer_list', fs_name)

    def test_list_error(self):
        fs_name = 'test_fs'
        error_message = 'Failed to connect to remote'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._get(f'/api/cephfs/mirror/{fs_name}')
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to get Cephfs mirror peers', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_peer_list', fs_name)

    @patch('dashboard.controllers.cephfs.ensure_mirroring_client_caps')
    def test_token_success(self, _ensure_caps):
        fs_name = 'test_fs'
        client_name = 'client.mirror'
        site_name = 'remote-site'
        expected_token = {'token': 'bootstrap-token-12345'}
        mock_output = json.dumps(expected_token)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._post('/api/cephfs/mirror/token', {
            'fs_name': fs_name,
            'client_name': client_name,
            'site_name': site_name
        })
        self.assertStatus(200)
        self.assertJsonBody(expected_token)
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_peer_bootstrap_create',
                                           fs_name, client_name, site_name)

    @patch('dashboard.controllers.cephfs.ensure_mirroring_client_caps')
    def test_token_error(self, _ensure_caps):
        fs_name = 'test_fs'
        client_name = 'client.mirror'
        site_name = 'remote-site'
        error_message = 'Failed to create bootstrap token'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._post('/api/cephfs/mirror/token', {
            'fs_name': fs_name,
            'client_name': client_name,
            'site_name': site_name
        })
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to create bootstrap token', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_peer_bootstrap_create',
                                           fs_name, client_name, site_name)

    @patch('dashboard.controllers.cephfs.ensure_mirroring_client_caps')
    def test_token_invalid_mds_caps(self, ensure_caps):
        ensure_caps.side_effect = DashboardException(
            msg='Invalid capabilities on the MDS',
            code='invalid_mds_caps',
            component='cephfs.mirror')
        mgr.remote = Mock()

        self._post('/api/cephfs/mirror/token', {
            'fs_name': 'test_fs',
            'client_name': 'client.admin',
            'site_name': 'remote-site'
        })
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Invalid capabilities on the MDS', response.get('detail', ''))
        mgr.remote.assert_not_called()

    def test_enable_success(self):
        fs_name = 'test_fs'
        mgr.remote = Mock(return_value=(0, '{}', ''))

        self._post('/api/cephfs/mirror/enable', {
            'fs_name': fs_name
        })
        self.assertStatus(201)
        self.assertJsonBody({})
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_enable', fs_name)

    def test_enable_error(self):
        fs_name = 'test_fs'
        error_message = 'Failed to enable mirroring'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._post('/api/cephfs/mirror/enable', {
            'fs_name': fs_name
        })
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to enable Cephfs mirroring', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_enable', fs_name)

    def test_disable_success(self):
        fs_name = 'test_fs'
        mgr.remote = Mock(return_value=(0, '{}', ''))

        self._post('/api/cephfs/mirror/disable', {
            'fs_name': fs_name
        })
        self.assertStatus(200)
        self.assertJsonBody({})
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_disable', fs_name)

    def test_disable_error(self):
        fs_name = 'test_fs'
        error_message = 'Failed to disable mirroring'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._post('/api/cephfs/mirror/disable', {
            'fs_name': fs_name
        })
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to disable Cephfs mirroring', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_disable', fs_name)

    def test_create_success(self):
        fs_name = 'test_fs'
        token = 'bootstrap-token-12345'
        expected_result = {'peer_uuid': 'peer-uuid-123'}
        mock_output = json.dumps(expected_result)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._post('/api/cephfs/mirror', {
            'fs_name': fs_name,
            'token': token
        })
        self.assertStatus(201)
        self.assertJsonBody(expected_result)
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_peer_bootstrap_import',
                                           fs_name, token)

    def test_import_token_error(self):
        fs_name = 'test_fs'
        token = 'invalid-token'
        error_message = 'Invalid bootstrap token'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._post('/api/cephfs/mirror', {
            'fs_name': fs_name,
            'token': token
        })
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to import the token to create bootstrap peer',
                      response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_peer_bootstrap_import',
                                           fs_name, token)

    def test_delete_success(self):
        fs_name = 'test_fs'
        peer_uuid = 'peer-uuid-123'
        mgr.remote = Mock(return_value=(0, '', ''))

        self._delete(f'/api/cephfs/mirror/{fs_name}/{peer_uuid}')
        self.assertStatus(204)
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_peer_remove',
                                           fs_name, peer_uuid)

    def test_delete_error(self):
        fs_name = 'test_fs'
        peer_uuid = 'peer-uuid-123'
        error_message = 'Peer not found'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._delete(f'/api/cephfs/mirror/{fs_name}/{peer_uuid}')
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to delete peer', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_peer_remove',
                                           fs_name, peer_uuid)

    def test_daemon_status_success(self):
        expected_status = [
            {
                'daemon_id': 1,
                'filesystems': [
                    {
                        'filesystem_id': 1,
                        'name': 'test_fs',
                        'directory_count': 5,
                        'peers': [
                            {
                                'uuid': 'peer-uuid-123',
                                'remote': {
                                    'client_name': 'client.mirror',
                                    'cluster_name': 'remote-cluster',
                                    'fs_name': 'remote_fs'
                                },
                                'stats': {
                                    'failure_count': 0,
                                    'recovery_count': 1
                                }
                            }
                        ]
                    }
                ]
            }
        ]
        mock_output = json.dumps(expected_status)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._get('/api/cephfs/mirror/daemon/status')
        self.assertStatus(200)
        self.assertJsonBody(expected_status)
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_daemon_status')

    def test_daemon_status_error(self):
        error_message = 'Daemon not available'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._get('/api/cephfs/mirror/daemon/status')
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to get Cephfs mirror daemon status', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_daemon_status')

    def test_add_directory_success(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        expected_result = {'path': path}
        mock_output = json.dumps(expected_result)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._post('/api/cephfs/mirror/directory', {
            'fs_name': fs_name,
            'path': path
        })
        self.assertStatus(200)
        self.assertJsonBody(expected_result)
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_add_dir', fs_name, path)

    def test_add_directory_error(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        error_message = 'path already mirrored'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._post('/api/cephfs/mirror/directory', {
            'fs_name': fs_name,
            'path': path
        })
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to add mirroring path', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_add_dir', fs_name, path)

    def test_remove_directory_success(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        expected_result = {}
        mock_output = json.dumps(expected_result)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._delete(
            f'/api/cephfs/mirror/directory?fs_name={fs_name}&path={urllib.parse.quote(path)}'
        )
        self.assertStatus(200)
        self.assertJsonBody(expected_result)
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_remove_dir', fs_name, path)

    def test_remove_directory_error(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        error_message = 'directory not tracked'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._delete(
            f'/api/cephfs/mirror/directory?fs_name={fs_name}&path={urllib.parse.quote(path)}'
        )
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to remove mirroring path', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_remove_dir', fs_name, path)

    def test_list_directories_success(self):
        fs_name = 'test_fs'
        expected_dirs = ['/volumes/g1/sv1', '/volumes/g2/sv2']
        mock_output = json.dumps(expected_dirs)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._get(f'/api/cephfs/mirror/directory/{fs_name}')
        self.assertStatus(200)
        self.assertJsonBody(expected_dirs)
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_ls', fs_name)

    def test_list_directories_error(self):
        fs_name = 'test_fs'
        error_message = 'filesystem not found'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._get(f'/api/cephfs/mirror/directory/{fs_name}')
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to list mirroring directories', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_ls', fs_name)

    def test_list_checkpoints_success(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        expected_result = {
            'dir_root': path,
            'checkpoints': [{
                'snap_id': 1,
                'snap_name': 'snap1',
                'status': 'created',
                'created_at': '2024-01-01T00:00:00.000000+0000',
                'updated_at': '2024-01-01T00:00:00.000000+0000',
            }]
        }
        mock_output = json.dumps(expected_result)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._get(
            f'/api/cephfs/mirror/{fs_name}/checkpoint?path={urllib.parse.quote(path)}'
        )
        self.assertStatus(200)
        self.assertJsonBody(expected_result)
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_checkpoint_ls', fs_name, path)

    def test_list_checkpoints_error(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        error_message = 'directory not mirrored'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._get(
            f'/api/cephfs/mirror/{fs_name}/checkpoint?path={urllib.parse.quote(path)}'
        )
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to list checkpoints', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_checkpoint_ls', fs_name, path)

    def test_add_checkpoint_success(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        snap_name = 'snap1'
        expected_result = {
            'status': 'success',
            'message': f'checkpoint added for snapshot {snap_name}',
            'dir_root': path,
            'snap_id': 1,
            'snap_name': snap_name,
            'checkpoint_status': 'created',
        }
        mock_output = json.dumps(expected_result)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._post(f'/api/cephfs/mirror/{fs_name}/checkpoint', {
            'path': path,
            'snap_name': snap_name,
        })
        self.assertStatus(200)
        self.assertJsonBody(expected_result)
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_checkpoint_add', fs_name, path, snap_name)

    def test_add_checkpoint_error(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        snap_name = 'snap1'
        error_message = 'checkpoint already exists for snapshot'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._post(f'/api/cephfs/mirror/{fs_name}/checkpoint', {
            'path': path,
            'snap_name': snap_name,
        })
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to add checkpoint', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_checkpoint_add', fs_name, path, snap_name)

    def test_checkpoint_now_success(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        expected_result = {
            'status': 'success',
            'message': 'checkpoint created on latest snapshot',
            'dir_root': path,
            'snap_id': 2,
            'snap_name': 'snap2',
            'checkpoint_status': 'created',
        }
        mock_output = json.dumps(expected_result)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._post(f'/api/cephfs/mirror/{fs_name}/checkpoint/now', {
            'path': path,
        })
        self.assertStatus(200)
        self.assertJsonBody(expected_result)
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_checkpoint_now', fs_name, path)

    def test_checkpoint_now_error(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        error_message = 'no snapshots found under /volumes/g1/sv1'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._post(f'/api/cephfs/mirror/{fs_name}/checkpoint/now', {
            'path': path,
        })
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to create checkpoint on latest snapshot', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_checkpoint_now', fs_name, path)

    def test_remove_checkpoint_success(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        snap_name = 'snap1'
        expected_result = {
            'status': 'success',
            'message': f'checkpoint removed for snapshot {snap_name}',
            'dir_root': path,
            'snap_name': snap_name,
        }
        mock_output = json.dumps(expected_result)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._delete(
            f'/api/cephfs/mirror/{fs_name}/checkpoint?path={urllib.parse.quote(path)}'
            f'&snap_name={snap_name}'
        )
        self.assertStatus(200)
        self.assertJsonBody(expected_result)
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_checkpoint_remove', fs_name, path, snap_name)

    def test_remove_checkpoint_error(self):
        fs_name = 'test_fs'
        path = '/volumes/g1/sv1'
        snap_name = 'snap1'
        error_message = 'checkpoint not found for snapshot'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._delete(
            f'/api/cephfs/mirror/{fs_name}/checkpoint?path={urllib.parse.quote(path)}'
            f'&snap_name={snap_name}'
        )
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to remove checkpoint', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_checkpoint_remove', fs_name, path, snap_name)

    def test_mirror_status_success(self):
        fs_name = 'test_fs'
        peer_uuid = 'peer-uuid-123'
        last_synced_snap = {
            'name': 'snap1',
            'sync_bytes': '1.00 KiB',
            'sync_time_stamp': '1704189600.000000s'
        }
        peer_status = {'state': 'idle', 'last_synced_snap': last_synced_snap}
        expected_status = {
            'metrics': {'/dir1': {'peer': {peer_uuid: peer_status}}}
        }
        mock_output = json.dumps(expected_status)
        mgr.remote = Mock(return_value=(0, mock_output, ''))

        self._get(f'/api/cephfs/mirror/{fs_name}/status?peer_id={peer_uuid}')
        self.assertStatus(200)
        self.assertJsonBody(expected_status)
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_status', fs_name, None, peer_uuid)

    def test_mirror_status_error(self):
        fs_name = 'test_fs'
        error_message = 'no cephfs-mirror daemon available'
        mgr.remote = Mock(return_value=(1, '', error_message))

        self._get(f'/api/cephfs/mirror/{fs_name}/status')
        self.assertStatus(400)
        response = self.json_body()
        self.assertIn('Failed to get Cephfs mirror status', response.get('detail', ''))
        self.assertIn(error_message, response.get('detail', ''))
        mgr.remote.assert_called_once_with(
            'mirroring', 'snapshot_mirror_status', fs_name, None, None)


class CephFSUnmanagedVolumeFallbackTest(ControllerTestCase):

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([
            CephFSSubvolume,
            CephFSSubvolumeGroups,
            CephFSSubvolumeSnapshots,
        ])

    def test_subvolume_list_unmanaged_fallback(self):
        def remote_side_effect(module, cmd, *_args, **_kwargs):
            self.assertEqual(module, 'volumes')
            if cmd == '_cmd_fs_subvolume_ls':
                return (0, json.dumps([{'name': SUBVOL_NAME}]), '')
            if cmd == '_cmd_fs_subvolume_info':
                return UNMANAGED_VOLUME_ERROR
            if cmd == '_cmd_fs_subvolume_getpath':
                return (0, SUBVOL_PATH, '')
            raise AssertionError(f'unexpected volumes command: {cmd}')

        mgr.remote = Mock(side_effect=remote_side_effect)

        self._get(f'/api/cephfs/subvolume/{VOL_NAME}')
        self.assertStatus(200)
        self.assertJsonBody([{
            'name': SUBVOL_NAME,
            'info': {
                **unmanaged_volume_info(),
                'path': SUBVOL_PATH,
            },
        }])

    def test_subvolume_info_unmanaged_fallback(self):
        def remote_side_effect(module, cmd, *_args, **_kwargs):
            self.assertEqual(module, 'volumes')
            if cmd == '_cmd_fs_subvolume_info':
                return UNMANAGED_VOLUME_ERROR
            if cmd == '_cmd_fs_subvolume_getpath':
                return (0, SUBVOL_PATH, '')
            raise AssertionError(f'unexpected volumes command: {cmd}')

        mgr.remote = Mock(side_effect=remote_side_effect)

        self._get(
            f'/api/cephfs/subvolume/{VOL_NAME}/info'
            f'?subvol_name={SUBVOL_NAME}'
        )
        self.assertStatus(200)
        self.assertJsonBody({
            **unmanaged_volume_info(),
            'path': SUBVOL_PATH,
        })

    def test_subvolume_group_list_unmanaged_fallback(self):
        def remote_side_effect(module, cmd, *_args, **_kwargs):
            self.assertEqual(module, 'volumes')
            if cmd == '_cmd_fs_subvolumegroup_ls':
                return (0, json.dumps([{'name': GROUP_NAME}]), '')
            if cmd == '_cmd_fs_subvolumegroup_info':
                return UNMANAGED_VOLUME_ERROR
            if cmd == '_cmd_fs_subvolumegroup_getpath':
                return (0, GROUP_PATH, '')
            raise AssertionError(f'unexpected volumes command: {cmd}')

        mgr.remote = Mock(side_effect=remote_side_effect)

        self._get(f'/api/cephfs/subvolume/group/{VOL_NAME}')
        self.assertStatus(200)
        self.assertJsonBody([{
            'name': GROUP_NAME,
            'info': {
                **unmanaged_volume_info(),
                'path': GROUP_PATH,
            },
        }])

    def test_subvolume_group_info_unmanaged_fallback(self):
        def remote_side_effect(module, cmd, *_args, **_kwargs):
            self.assertEqual(module, 'volumes')
            if cmd == '_cmd_fs_subvolumegroup_info':
                return UNMANAGED_VOLUME_ERROR
            if cmd == '_cmd_fs_subvolumegroup_getpath':
                return (0, GROUP_PATH, '')
            raise AssertionError(f'unexpected volumes command: {cmd}')

        mgr.remote = Mock(side_effect=remote_side_effect)

        self._get(
            f'/api/cephfs/subvolume/group/{VOL_NAME}/info'
            f'?group_name={GROUP_NAME}'
        )
        self.assertStatus(200)
        self.assertJsonBody({
            **unmanaged_volume_info(),
            'path': GROUP_PATH,
        })

    def test_subvolume_snapshot_list_unmanaged_fallback(self):
        def remote_side_effect(module, cmd, *_args, **_kwargs):
            self.assertEqual(module, 'volumes')
            if cmd == '_cmd_fs_subvolume_snapshot_ls':
                return (0, json.dumps([{'name': SNAP_NAME}]), '')
            if cmd == '_cmd_fs_subvolume_snapshot_info':
                return UNMANAGED_VOLUME_ERROR
            raise AssertionError(f'unexpected volumes command: {cmd}')

        mgr.remote = Mock(side_effect=remote_side_effect)

        self._get(f'/api/cephfs/subvolume/snapshot/{VOL_NAME}/{SUBVOL_NAME}')
        self.assertStatus(200)
        self.assertJsonBody([{
            'name': SNAP_NAME,
            'info': unmanaged_volume_info(),
        }])

    def test_subvolume_snapshot_info_unmanaged_fallback(self):
        mgr.remote = Mock(return_value=UNMANAGED_VOLUME_ERROR)

        self._get(
            f'/api/cephfs/subvolume/snapshot/{VOL_NAME}/{SUBVOL_NAME}/info'
            f'?snap_name={SNAP_NAME}'
        )
        self.assertStatus(200)
        self.assertJsonBody(unmanaged_volume_info())
        mgr.remote.assert_called_once_with(
            'volumes', '_cmd_fs_subvolume_snapshot_info', None, {
                'vol_name': VOL_NAME,
                'sub_name': SUBVOL_NAME,
                'snap_name': SNAP_NAME,
            })


class CephFSMirrorStatusTest(ControllerTestCase):

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([CephFSMirrorStatus])

    def test_status_available(self):
        mgr.remote = Mock(return_value=(0, '', ''))

        self._get('/ui-api/cephfs/mirror/status')
        self.assertStatus(200)
        response = self.json_body()
        self.assertTrue(response.get('available'))
        self.assertIsNone(response.get('message'))
        mgr.remote.assert_called_once_with('mirroring', 'snapshot_mirror_daemon_status')

    def test_status_unavailable_import_error(self):
        with patch.object(mgr, 'remote', side_effect=ImportError('Module not found')):
            self._get('/ui-api/cephfs/mirror/status')
            self.assertStatus(200)
            response = self.json_body()
            self.assertFalse(response.get('available'))
            self.assertIn('Cephfs mirror module is not enabled', response.get('message', ''))

    def test_status_unavailable_runtime_error(self):
        with patch.object(mgr, 'remote', side_effect=RuntimeError('Module error')):
            self._get('/ui-api/cephfs/mirror/status')
            self.assertStatus(200)
            response = self.json_body()
            self.assertFalse(response.get('available'))
            self.assertIn('Cephfs mirror module is not enabled', response.get('message', ''))


class CephFSSnapshotScheduleTest(ControllerTestCase):

    @classmethod
    def setup_server(cls):
        cls.setup_controllers([CephFSSnapshotSchedule])

    def tearDown(self):
        # Avoid leaking side_effect onto shared mgr.remote for later test modules.
        mgr.remote = Mock()
        super().tearDown()

    def _delete_snapshot_url(self, fs='test_fs', path='/e2e_data', schedule='1d',
                             start='2024-01-01T00:00:00', retention_policy=None):
        encoded_path = urllib.parse.quote(path, safe='')
        url = (f'/api/cephfs/snapshot/schedule/{fs}/{encoded_path}/delete_snapshot'
               f'?schedule={schedule}&start={urllib.parse.quote(start)}')
        if retention_policy is not None:
            url += f'&retention_policy={urllib.parse.quote(retention_policy)}'
        return url

    def _schedule_list_json(self, schedules=None, path='/e2e_data'):
        schedules = schedules if schedules is not None else ['1d']
        return json.dumps({
            'path': path,
            'schedule': schedules,
            'retention': [{} for _ in schedules],
        })

    def test_delete_snapshot_skips_invalid_retention_spec(self):
        def remote_side_effect(_module, cmd, *_args):
            if cmd == 'snap_schedule_list':
                return 0, self._schedule_list_json(), ''
            if cmd == 'snap_schedule_rm':
                return 0, 'Schedule removed for path /e2e_data', ''
            if cmd == 'snap_schedule_retention_rm':
                self.fail('invalid retention spec should not be sent to snap_schedule')
            return 0, '', ''

        mgr.remote = Mock(side_effect=remote_side_effect)

        self._delete(self._delete_snapshot_url(retention_policy='--'))
        self.assertStatus(200)
        self.assertIn('deleted successfully', self.json_body())
        self.assertTrue(
            any(call.args[1] == 'snap_schedule_rm' for call in mgr.remote.call_args_list)
        )

    def test_delete_snapshot_continues_when_retention_remove_fails(self):
        def remote_side_effect(_module, cmd, *_args):
            if cmd == 'snap_schedule_list':
                return 0, self._schedule_list_json(), ''
            if cmd == 'snap_schedule_retention_rm':
                return 22, '', 'Retention spec is invalid'
            if cmd == 'snap_schedule_rm':
                return 0, 'Schedule removed for path /e2e_data', ''
            return 0, '', ''

        mgr.remote = Mock(side_effect=remote_side_effect)

        self._delete(self._delete_snapshot_url(retention_policy='7-d'))
        self.assertStatus(200)
        self.assertIn('deleted successfully', self.json_body())
        self.assertTrue(
            any(call.args[1] == 'snap_schedule_rm' for call in mgr.remote.call_args_list)
        )

    def test_delete_snapshot_continues_when_schedule_list_fails(self):
        def remote_side_effect(_module, cmd, *_args):
            if cmd == 'snap_schedule_list':
                return 22, '', 'list failed'
            if cmd == 'snap_schedule_rm':
                return 0, 'Schedule removed for path /e2e_data', ''
            if cmd == 'snap_schedule_retention_rm':
                self.fail('retention cleanup should be skipped when list fails')
            return 0, '', ''

        mgr.remote = Mock(side_effect=remote_side_effect)

        self._delete(self._delete_snapshot_url(retention_policy='7-d'))
        self.assertStatus(200)
        self.assertIn('deleted successfully', self.json_body())
        self.assertTrue(
            any(call.args[1] == 'snap_schedule_rm' for call in mgr.remote.call_args_list)
        )
