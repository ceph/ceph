# -*- coding: utf-8 -*-
# pylint: disable=too-many-lines

import json
import threading
import time
import unittest
from unittest.mock import patch

import cherrypy

from .. import mgr
from ..controllers._base_controller import BaseController
from ..controllers._version import APIVersion
from ..controllers.mgr_modules import MgrModules
from ..controllers.multi_cluster import MultiCluster
from ..controllers.rgw import RgwMultisiteStatus
from ..exceptions import DashboardException, UserDoesNotExist
from ..services.access_control import ADMIN_ROLE, CLUSTER_MGR_ROLE, User
from ..services.multicluster_config import ClusterConfig, MultiClusterConfig
from ..services.rgw_client import RgwMultisiteAutomation
from ..tests import KVStoreMockMixin

FSID = '5f5b6f4e-0000-0000-0000-000000000001'
REMOTE_FSID = '5f5b6f4e-0000-0000-0000-000000000002'
HUB_URL = 'https://hub:8443'
REMOTE_URL = 'https://remote:8443'
SECRET_TOKEN = 'header.eyJleHAiOjk5OTk5OTk5OTl9.signature'  # noqa: S105
REMOTE_KEY = f'multicluster/remote/{REMOTE_FSID}/admin'


def _remote(**kwargs):
    values = {
        'name': REMOTE_FSID, 'url': REMOTE_URL, 'user': 'admin', 'cluster_alias': 'remote',
        'token': SECRET_TOKEN, 'prometheus_url': 'https://remote:9095',
        'prometheus_access_info': {'user': 'u', 'password': 'p', 'certificate': 'c'},
    }
    values.update(kwargs)
    return ClusterConfig(**values)


def _legacy_config():
    """What previous releases stored in the MULTICLUSTER_CONFIG module option."""
    return {
        'current_url': REMOTE_URL,
        'current_user': 'admin',
        'hub_url': HUB_URL,
        'config': {
            FSID: [{
                'name': FSID, 'url': HUB_URL, 'cluster_alias': 'local-cluster',
                'user': 'admin', 'token': 'old-local-token',
            }],
            REMOTE_FSID: [{
                'name': REMOTE_FSID, 'url': REMOTE_URL, 'cluster_alias': 'remote',
                'user': 'admin', 'token': SECRET_TOKEN,
                'prometheus_url': 'https://remote:9095',
                'prometheus_access_info': {'user': 'u', 'password': 'p', 'certificate': 'c'},
                'ssl_verify': False, 'ssl_certificate': '',
            }],
        },
    }


class MultiClusterConfigTest(unittest.TestCase, KVStoreMockMixin):
    def setUp(self):
        self.mock_kv_store()
        patcher = patch.object(mgr, 'get', return_value={'fsid': FSID})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_load_empty(self):
        config = MultiClusterConfig.load()
        self.assertEqual(config.clusters, [])
        self.assertEqual(config.hub_url, '')

    def test_each_remote_cluster_has_its_own_key(self):
        config = MultiClusterConfig.load()
        config.save_cluster(_remote())
        config.save_cluster(_remote(name='other-fsid'))
        self.assertEqual(sorted(self.CONFIG_KEY_DICT),
                         sorted([REMOTE_KEY, 'multicluster/remote/other-fsid/admin']))
        self.assertEqual(json.loads(self.CONFIG_KEY_DICT[REMOTE_KEY])['token'], SECRET_TOKEN)

    def test_user_names_cannot_escape_their_key(self):
        config = MultiClusterConfig.load()
        config.save_cluster(_remote(user='../local'))
        self.assertEqual(list(self.CONFIG_KEY_DICT),
                         [f'multicluster/remote/{REMOTE_FSID}/..%2Flocal'])

    def test_save_and_load_round_trip(self):
        MultiClusterConfig.load().save_cluster(_remote())
        loaded = MultiClusterConfig.load().clusters
        self.assertEqual(loaded, [_remote()])

    def test_saving_a_cluster_only_writes_its_key(self):
        config = MultiClusterConfig.load()
        config.save_cluster(_remote())
        mgr.set_store.reset_mock()
        cluster = config.clusters[0]
        cluster.cluster_alias = 'renamed'
        config.save_cluster(cluster)
        mgr.set_store.assert_called_once()
        self.assertEqual(mgr.set_store.call_args[0][0], REMOTE_KEY)

    def test_remove_cluster(self):
        config = MultiClusterConfig.load()
        cluster = _remote()
        config.save_cluster(cluster)
        config.remove_cluster(cluster)
        self.assertEqual(self.CONFIG_KEY_DICT, {})
        self.assertEqual(MultiClusterConfig.load().clusters, [])

    def test_corrupted_entries_are_ignored(self):
        self.set_key(REMOTE_KEY, 'not json')
        self.set_key('multicluster/remote/x/y', json.dumps({'unexpected': 'fields'}))
        self.assertEqual(MultiClusterConfig.load().clusters, [])

    def test_hub_url_is_only_set_once(self):
        config = MultiClusterConfig.load()
        config.set_hub_url(HUB_URL)
        config.set_hub_url('https://attacker')
        self.assertEqual(MultiClusterConfig.load().hub_url, HUB_URL)

    def test_select(self):
        config = MultiClusterConfig.load()
        config.select(REMOTE_FSID, REMOTE_URL, 'admin')
        loaded = MultiClusterConfig.load()
        self.assertEqual((loaded.current_name, loaded.current_url, loaded.current_user),
                         (REMOTE_FSID, REMOTE_URL, 'admin'))


class ClusterConfigValidationTest(unittest.TestCase, KVStoreMockMixin):
    VALID = {'name': REMOTE_FSID, 'url': REMOTE_URL, 'user': 'admin', 'cluster_alias': 'remote'}
    MALFORMED = [
        None, 'text', [], {},
        {'name': REMOTE_FSID},                                    # required fields missing
        dict(VALID, user=123),                                    # wrong type for the key
        dict(VALID, name=['x']),
        dict(VALID, url=None),
        dict(VALID, token=5),
        dict(VALID, ssl_verify='yes'),
        dict(VALID, prometheus_access_info='x'),
    ]

    def setUp(self):
        self.mock_kv_store()

    def test_a_minimal_valid_record_is_accepted(self):
        self.assertEqual(ClusterConfig.from_dict(self.VALID).name, REMOTE_FSID)

    def test_malformed_records_raise_the_error_callers_handle(self):
        for record in self.MALFORMED:
            with self.assertRaises(TypeError, msg=repr(record)):
                ClusterConfig.from_dict(record)

    def test_malformed_stored_records_are_ignored_when_loading(self):
        for index, record in enumerate(self.MALFORMED):
            self.set_key(f'multicluster/remote/bad/{index}', json.dumps(record))
        self.set_key(REMOTE_KEY, json.dumps(self.VALID))
        self.assertEqual([c.name for c in MultiClusterConfig.load().clusters], [REMOTE_FSID])

    def test_a_cluster_name_cannot_alias_the_key_of_another_entry(self):
        key = MultiClusterConfig._remote_key(  # pylint: disable=W0212
            ClusterConfig.from_dict(dict(self.VALID, name='a/b', user='c')))
        other = MultiClusterConfig._remote_key(  # pylint: disable=W0212
            ClusterConfig.from_dict(dict(self.VALID, name='a', user='b/c')))
        self.assertNotEqual(key, other)


class MultiClusterConfigToDictTest(unittest.TestCase, KVStoreMockMixin):
    def setUp(self):
        self.mock_kv_store()
        patcher = patch.object(mgr, 'get', return_value={'fsid': FSID})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.config = MultiClusterConfig.load()
        self.config.set_hub_url(HUB_URL)
        self.config.save_cluster(_remote())

    def test_no_secret_is_returned(self):
        dumped = json.dumps(self.config.to_dict('admin'))
        self.assertNotIn(SECRET_TOKEN, dumped)
        self.assertNotIn('prometheus_access_info', dumped)
        self.assertNotIn('"token"', dumped)

    def test_non_secret_fields_are_returned(self):
        remote = self.config.to_dict('admin')['config'][REMOTE_FSID][0]
        self.assertEqual(remote['url'], REMOTE_URL)
        self.assertEqual(remote['prometheus_url'], 'https://remote:9095')
        self.assertEqual(remote['cluster_alias'], 'remote')

    def test_the_local_cluster_is_the_one_of_the_logged_in_user(self):
        result = self.config.to_dict('whoever')
        local = result['config'][FSID][0]
        self.assertEqual((local['user'], local['url'], local['cluster_alias']),
                         ('whoever', HUB_URL, 'local-cluster'))
        self.assertEqual((result['hub_url'], result['current_url'], result['current_user']),
                         (HUB_URL, HUB_URL, 'whoever'))

    def test_the_local_cluster_is_never_stored(self):
        self.config.to_dict('admin')
        self.assertEqual(list(self.CONFIG_KEY_DICT) and sorted(self.CONFIG_KEY_DICT),
                         sorted([MultiClusterConfig.KEY_LOCAL, REMOTE_KEY]))

    def test_hub_url_falls_back_to_the_request_origin(self):
        config = MultiClusterConfig()
        result = config.to_dict('admin', default_hub_url='https://fallback:8443')
        self.assertEqual(result['hub_url'], 'https://fallback:8443')

    def test_only_the_requested_token_is_revealed(self):
        self.config.save_cluster(_remote(name='other-fsid', token='other-token'))
        result = self.config.to_dict('admin', reveal_token_for=(REMOTE_FSID, REMOTE_URL, 'admin'))
        tokens = [c.get('token') for clusters in result['config'].values() for c in clusters]
        self.assertIn(SECRET_TOKEN, tokens)
        self.assertNotIn('other-token', tokens)
        result = self.config.to_dict('admin', reveal_token_for=(REMOTE_FSID, 'https://x', 'y'))
        self.assertNotIn(SECRET_TOKEN, json.dumps(result))

    def test_clusters_sharing_url_and_user_do_not_reveal_each_others_token(self):
        self.config.save_cluster(_remote(name='other-fsid', token='other-token'))
        result = self.config.to_dict('admin', reveal_token_for=(REMOTE_FSID, REMOTE_URL, 'admin'))
        self.assertNotIn('other-token', json.dumps(result))
        result = self.config.to_dict('admin', reveal_token_for=('other-fsid', REMOTE_URL, 'admin'))
        self.assertNotIn(SECRET_TOKEN, json.dumps(result))
        self.assertIn('other-token', json.dumps(result))

    def test_the_local_cluster_does_not_reveal_a_remote_sharing_its_url_and_user(self):
        self.config.save_cluster(_remote(url=HUB_URL))
        result = self.config.to_dict('admin', reveal_token_for=(FSID, HUB_URL, 'admin'))
        self.assertNotIn(SECRET_TOKEN, json.dumps(result))

    def test_prometheus_credentials_are_never_revealed(self):
        result = self.config.to_dict('admin', reveal_token_for=(REMOTE_FSID, REMOTE_URL, 'admin'))
        self.assertNotIn('prometheus_access_info', json.dumps(result))

    def test_the_current_remote_cluster_is_kept(self):
        self.config.select(REMOTE_FSID, REMOTE_URL, 'admin')
        result = self.config.to_dict('local-user')
        self.assertEqual((result['current_name'], result['current_url'], result['current_user']),
                         (REMOTE_FSID, REMOTE_URL, 'admin'))

    def test_the_current_cluster_is_told_apart_from_another_with_the_same_url_and_user(self):
        self.config.save_cluster(_remote(name='other-fsid'))
        self.config.select('other-fsid', REMOTE_URL, 'admin')
        result = MultiClusterConfig.load().to_dict('local-user')
        self.assertEqual(result['current_name'], 'other-fsid')

    def test_the_local_cluster_is_current_by_default(self):
        result = self.config.to_dict('local-user')
        self.assertEqual(result['current_name'], FSID)


class MultiClusterConfigMigrationTest(unittest.TestCase, KVStoreMockMixin):
    def setUp(self):
        self.mock_kv_store()
        mgr.set_module_option.reset_mock(side_effect=False)
        patcher = patch.object(mgr, 'get', return_value={'fsid': FSID})
        patcher.start()
        self.addCleanup(patcher.stop)

    def _migrate(self, legacy):
        self.set_key(MultiClusterConfig.LEGACY_OPTION, json.dumps(legacy))
        MultiClusterConfig.migrate_legacy()
        return MultiClusterConfig.load()

    def test_nothing_to_migrate(self):
        MultiClusterConfig.migrate_legacy()
        self.assertEqual(self.CONFIG_KEY_DICT, {})

    def test_remote_clusters_are_migrated_with_their_credentials(self):
        config = self._migrate(_legacy_config())
        self.assertEqual(config.hub_url, HUB_URL)
        self.assertEqual((config.current_name, config.current_url, config.current_user),
                         (REMOTE_FSID, REMOTE_URL, 'admin'))
        self.assertEqual(config.clusters, [_remote()])

    def test_the_local_cluster_and_its_stale_token_are_not_migrated(self):
        self._migrate(_legacy_config())
        migrated = {k: v for k, v in self.CONFIG_KEY_DICT.items() if k.startswith('multicluster/')}
        self.assertNotIn('old-local-token', json.dumps(migrated))
        self.assertFalse([k for k in migrated if FSID in k])

    def test_a_remote_with_the_alias_of_the_local_cluster_is_migrated(self):
        # the alias is chosen by the user: only the fsid tells the local cluster
        legacy = _legacy_config()
        legacy['config'][REMOTE_FSID][0]['cluster_alias'] = ClusterConfig.LOCAL_ALIAS
        config = self._migrate(legacy)
        self.assertEqual(config.clusters, [_remote(cluster_alias=ClusterConfig.LOCAL_ALIAS)])

    def test_the_local_cluster_is_not_migrated_whatever_its_alias(self):
        legacy = _legacy_config()
        legacy['config'][FSID][0]['cluster_alias'] = 'renamed'
        self.assertEqual(self._migrate(legacy).clusters, [_remote()])

    def test_the_legacy_option_is_left_untouched_so_downgrades_work(self):
        legacy = _legacy_config()
        self._migrate(legacy)
        self.assertEqual(json.loads(self.get_key(MultiClusterConfig.LEGACY_OPTION)), legacy)
        mgr.set_module_option.assert_not_called()

    def test_an_existing_configuration_is_not_overwritten(self):
        config = MultiClusterConfig.load()
        config.save_cluster(_remote(cluster_alias='changed-after-upgrade'))
        config = self._migrate(_legacy_config())
        self.assertEqual([c.cluster_alias for c in config.clusters], ['changed-after-upgrade'])

    def test_invalid_legacy_values_are_ignored(self):
        for raw in ('not json', '[]', '{"config": {"x": [{"unexpected": 1}]}}',
                    '{"config": []}', '{"config": "text"}', '{"config": {"x": null}}',
                    '{"config": {"x": [null, 1, "text", []]}}'):
            self.CONFIG_KEY_DICT.clear()
            self.set_key(MultiClusterConfig.LEGACY_OPTION, raw)
            MultiClusterConfig.migrate_legacy()
            self.assertEqual(MultiClusterConfig.load().clusters, [])

    def test_legacy_entries_with_wrong_field_types_are_skipped(self):
        legacy = _legacy_config()
        valid = legacy['config'][REMOTE_FSID][0]
        legacy['config']['bad-user'] = [dict(valid, name='bad-user', user=123)]
        legacy['config']['bad-name'] = [dict(valid, name=['x'])]
        legacy['config']['missing'] = [{'name': 'missing'}]
        config = self._migrate(legacy)
        self.assertEqual(config.clusters, [_remote()])

    def test_legacy_entries_with_invalid_prometheus_fields_are_migrated_without_them(self):
        legacy = _legacy_config()
        valid = legacy['config'][REMOTE_FSID][0]
        # Older releases stored error documents when remote had no Prometheus
        legacy['config']['err-doc'] = [dict(
            valid, name='err-doc',
            prometheus_url={'status': 404, 'detail': 'Not Found'},
            prometheus_access_info={'status': 404, 'detail': 'Not Found'})]
        legacy['config']['none-prom'] = [dict(
            valid, name='none-prom',
            prometheus_url=None,
            prometheus_access_info='error')]
        config = self._migrate(legacy)
        err_cluster = config.find_by_name('err-doc', 'admin')
        self.assertIsNotNone(err_cluster)
        self.assertEqual(err_cluster.prometheus_url, '')
        self.assertIsNone(err_cluster.prometheus_access_info)
        none_cluster = config.find_by_name('none-prom', 'admin')
        self.assertIsNotNone(none_cluster)
        self.assertEqual(none_cluster.prometheus_url, '')
        self.assertIsNone(none_cluster.prometheus_access_info)

    def test_malformed_records_do_not_prevent_migrating_the_valid_ones(self):
        legacy = _legacy_config()
        legacy['config']['null-list'] = None
        legacy['config']['bad-entries'] = [None, 'text', 3]
        config = self._migrate(legacy)
        self.assertEqual(config.clusters, [_remote()])

    def test_python_literal_legacy_value_is_migrated(self):
        # previous releases saved dictionaries with str(value)
        self.set_key(MultiClusterConfig.LEGACY_OPTION, str(_legacy_config()))
        MultiClusterConfig.migrate_legacy()
        config = MultiClusterConfig.load()
        self.assertEqual(config.hub_url, HUB_URL)
        self.assertEqual(config.clusters, [_remote()])

    def test_new_kv_records_do_not_accept_python_literals(self):
        self.set_key(MultiClusterConfig.KEY_CURRENT, str({'url': REMOTE_URL, 'user': 'admin'}))
        self.assertEqual(MultiClusterConfig.load().current_url, '')

    def test_a_migrated_configuration_is_not_copied_again(self):
        config = self._migrate(_legacy_config())
        config.remove_cluster(config.clusters[0])
        MultiClusterConfig.migrate_legacy()
        self.assertEqual(MultiClusterConfig.load().clusters, [])

    def test_changes_made_after_the_migration_are_kept(self):
        config = self._migrate(_legacy_config())
        cluster = config.clusters[0]
        cluster.token = 'reconnected-token'
        config.save_cluster(cluster)
        legacy = _legacy_config()
        legacy['config'][REMOTE_FSID][0]['cluster_alias'] = 'changed-by-an-older-dashboard'
        config = self._migrate(legacy)
        self.assertEqual([(c.token, c.cluster_alias) for c in config.clusters],
                         [('reconnected-token', 'remote')])

    def test_the_legacy_value_is_not_copied_when_the_kv_store_has_a_configuration(self):
        MultiClusterConfig.load().set_hub_url(HUB_URL)
        self.assertEqual(self._migrate(_legacy_config()).clusters, [])

    def test_current_cluster_is_not_stored_when_it_is_the_local_one(self):
        legacy = _legacy_config()
        legacy['current_url'] = HUB_URL
        config = self._migrate(legacy)
        self.assertEqual(config.current_url, '')


class MultisiteReplicationPermissionsTest(unittest.TestCase, KVStoreMockMixin):
    SETUP = 'dashboard.controllers.rgw.RgwMultisiteAutomation.setup_multisite_replication'

    def test_every_scoped_endpoint_declares_the_permission_of_its_method(self):
        # the authentication layer answers 403 to a scoped handler without permissions
        expected = {'GET': ['read'], 'PUT': ['update'], 'POST': ['create']}

        # listing the endpoints replaces the methods of the class with request wrappers:
        # do it on a copy to keep the controller usable by the other tests
        class Copy(RgwMultisiteStatus):  # pylint: disable=too-few-public-methods
            pass

        endpoints = Copy.endpoints()
        self.assertTrue(endpoints)
        for endpoint in endpoints:
            self.assertEqual(getattr(endpoint.func, '_security_permissions', None),
                             expected[endpoint.method], endpoint.url)

    def setUp(self):
        self.mock_kv_store()
        patcher = patch.object(mgr, 'get', return_value={'fsid': FSID})
        patcher.start()
        self.addCleanup(patcher.stop)
        config = MultiClusterConfig.load()
        config.save_cluster(_remote())
        self.ctrl = RgwMultisiteStatus()

    def _setup(self, allowed, **kwargs):
        with patch.object(RgwMultisiteStatus, '_has_permissions',
                          return_value=allowed) as perms, \
                patch(self.SETUP, return_value=[]) as setup:
            try:
                self.ctrl.setup_multisite_replication(realm_name='r', **kwargs)
                status = 200
            except cherrypy.HTTPError as e:
                status = e.status
        return status, setup.called, perms

    def test_read_only_callers_cannot_use_stored_credentials_of_the_secondary(self):
        status, called, _ = self._setup(False, cluster_fsid=REMOTE_FSID,
                                        cluster_details=json.dumps([{'name': REMOTE_FSID}]))
        self.assertEqual(status, 403)
        self.assertFalse(called)

    def test_read_only_callers_cannot_use_stored_credentials_of_the_primary(self):
        status, called, _ = self._setup(False, primary_cluster=REMOTE_FSID, primary_user='admin')
        self.assertEqual(status, 403)
        self.assertFalse(called)

    def test_authorized_callers_can_set_up_the_replication(self):
        status, called, perms = self._setup(True, cluster_fsid=REMOTE_FSID)
        self.assertEqual(status, 200)
        self.assertTrue(called)
        self.assertEqual(perms.call_args[0][0], 'update')

    def test_the_shared_ui_selection_does_not_choose_the_primary(self):
        # another administrator selected the remote cluster in the UI
        MultiClusterConfig.load().select(REMOTE_FSID, REMOTE_URL, 'admin')
        with patch.object(RgwMultisiteStatus, '_has_permissions', return_value=False) as perms, \
                patch(self.SETUP, return_value=[]) as setup:
            self.ctrl.setup_multisite_replication(realm_name='r')
        self.assertIsNone(setup.call_args[0][-2])
        perms.assert_not_called()

    def test_the_authorized_primary_is_the_one_used(self):
        with patch.object(RgwMultisiteStatus, '_has_permissions', return_value=True), \
                patch(self.SETUP, return_value=[]) as setup:
            self.ctrl.setup_multisite_replication(realm_name='r', primary_cluster=REMOTE_FSID,
                                                  primary_user='admin')
        self.assertEqual(setup.call_args[0][-2], _remote())

    def test_the_secondary_user_is_passed_on(self):
        with patch.object(RgwMultisiteStatus, '_has_permissions', return_value=True), \
                patch(self.SETUP, return_value=[]) as setup:
            self.ctrl.setup_multisite_replication(realm_name='r', cluster_fsid=REMOTE_FSID,
                                                  cluster_user='other')
        self.assertEqual(setup.call_args[0][-1], 'other')

    def test_an_unknown_primary_is_rejected(self):
        with patch.object(RgwMultisiteStatus, '_has_permissions', return_value=True), \
                patch(self.SETUP, return_value=[]) as setup:
            with self.assertRaises(DashboardException):
                self.ctrl.setup_multisite_replication(realm_name='r', primary_cluster='unknown',
                                                      primary_user='admin')
        setup.assert_not_called()

    def test_a_local_secondary_needs_no_extra_permission(self):
        status, called, perms = self._setup(False, primary_cluster=REMOTE_FSID,
                                            primary_user='admin', cluster_fsid=FSID)
        self.assertEqual(status, 403)  # the remote primary still does
        self.assertFalse(called)
        perms.assert_called_once()

    def test_setup_without_other_clusters_needs_no_extra_permission(self):
        status, called, perms = self._setup(False)
        self.assertEqual(status, 200)
        self.assertTrue(called)
        perms.assert_not_called()


class MultisiteCredentialsResolutionTest(unittest.TestCase, KVStoreMockMixin):
    def setUp(self):
        self.mock_kv_store()
        patcher = patch.object(mgr, 'get', return_value={'fsid': FSID})
        patcher.start()
        self.addCleanup(patcher.stop)
        config = MultiClusterConfig.load()
        config.save_cluster(_remote())

    def test_secondary_credentials_are_resolved_from_the_hub_config(self):
        url, token = RgwMultisiteAutomation()._get_cluster_details(  # pylint: disable=W0212
            REMOTE_FSID, 'admin')
        self.assertEqual((url, token), (REMOTE_URL + '/', SECRET_TOKEN))

    def test_unknown_secondary_is_rejected(self):
        with self.assertRaises(DashboardException):
            RgwMultisiteAutomation()._get_cluster_details('x', 'admin')  # pylint: disable=W0212

    def test_the_secondary_is_resolved_by_cluster_and_user(self):
        MultiClusterConfig.load().save_cluster(
            _remote(user='other', token='other-token', url='https://other:8443'))
        automation = RgwMultisiteAutomation()
        # pylint: disable=W0212
        self.assertEqual(automation._get_cluster_details(REMOTE_FSID, 'other'),
                         ('https://other:8443/', 'other-token'))
        self.assertEqual(automation._get_cluster_details(REMOTE_FSID, 'admin'),
                         (REMOTE_URL + '/', SECRET_TOKEN))
        with self.assertRaises(DashboardException):
            automation._get_cluster_details(REMOTE_FSID, 'unknown')

    def test_an_ambiguous_secondary_is_rejected(self):
        MultiClusterConfig.load().save_cluster(_remote(user='other', token='other-token'))
        with self.assertRaises(DashboardException) as ctx:
            RgwMultisiteAutomation()._get_cluster_details(REMOTE_FSID)  # pylint: disable=W0212
        self.assertEqual(ctx.exception.status, 400)

    def test_the_secondary_user_reaches_the_credentials_lookup(self):
        with patch.object(RgwMultisiteAutomation, '_get_cluster_details',
                          side_effect=DashboardException('stop')) as lookup:
            with self.assertRaises(DashboardException):
                RgwMultisiteAutomation().import_realm_token_to_cluster(
                    REMOTE_FSID, 'r', 'zg', [{'realm': 'r', 'token': 't'}], 'u', 'z2', None,
                    None, 'other')
        lookup.assert_called_once_with(REMOTE_FSID, 'other')

    def test_the_primary_is_resolved_from_the_request(self):
        self.assertIsNone(RgwMultisiteAutomation.resolve_primary())
        self.assertIsNone(RgwMultisiteAutomation.resolve_primary(FSID, 'admin'))
        # the shared selection is ignored
        MultiClusterConfig.load().select(REMOTE_FSID, REMOTE_URL, 'admin')
        self.assertIsNone(RgwMultisiteAutomation.resolve_primary())
        self.assertEqual(RgwMultisiteAutomation.resolve_primary(REMOTE_FSID, 'admin'), _remote())

    def test_a_primary_without_credentials_is_rejected(self):
        MultiClusterConfig.load().save_cluster(_remote(token=''))
        with self.assertRaises(DashboardException):
            RgwMultisiteAutomation.resolve_primary(REMOTE_FSID, 'admin')

    def test_stored_credentials_are_only_needed_for_remote_clusters(self):
        uses = RgwMultisiteAutomation.uses_stored_credentials
        self.assertFalse(uses(None, None))
        self.assertFalse(uses(None, FSID))
        self.assertTrue(uses(None, REMOTE_FSID))
        self.assertTrue(uses(_remote(), FSID))

    def test_remote_primary_setup_runs_the_secondary_side_on_the_hub(self):
        automation = RgwMultisiteAutomation()
        with patch.object(MultiCluster, '_proxy', return_value=[{'realm': 'r', 'token': 't'}]) \
                as proxy, \
                patch.object(RgwMultisiteAutomation, 'import_realm_token_to_cluster') as imp:
            result = automation.setup_multisite_replication(
                'r', 'zg', 'http://a', 'z', 'http://b', 'u', FSID, 'z2',
                json.dumps([{'name': FSID}]), primary=_remote())
        self.assertEqual(result, [{'realm': 'r', 'token': 't'}])
        # an older remote understands the request: it is a plain local setup
        self.assertEqual(set(proxy.call_args[1]['params']),
                         {'realm_name', 'zonegroup_name', 'zonegroup_endpoints', 'zone_name',
                          'zone_endpoints', 'username'})
        self.assertEqual(proxy.call_args[1]['token'], SECRET_TOKEN)
        # the secondary is configured from the hub, which holds its credentials
        imp.assert_called_once()

    def test_existing_realm_needs_a_primary_that_can_tell_its_system_user(self):
        automation = RgwMultisiteAutomation()
        responses = [[{'realm': 'r', 'token': 't'}], {'detail': 'Not Found'}]
        with patch.object(MultiCluster, '_proxy', side_effect=responses), \
                patch.object(RgwMultisiteAutomation, 'import_realm_token_to_cluster') as imp:
            with self.assertRaises(DashboardException):
                automation.setup_multisite_replication(
                    'r', 'zg', 'http://a', 'z', 'http://b', 'u', FSID, 'z2',
                    json.dumps([{'name': FSID}]), 'r', primary=_remote())
        imp.assert_not_called()

    def test_a_remote_cluster_cannot_be_primary_and_secondary(self):
        with patch.object(MultiCluster, '_proxy') as proxy, \
                patch.object(RgwMultisiteAutomation, 'import_realm_token_to_cluster') as imp:
            with self.assertRaises(DashboardException) as ctx:
                RgwMultisiteAutomation().setup_multisite_replication(
                    'r', 'zg', 'http://a', 'z', 'http://b', 'u', REMOTE_FSID, 'z2',
                    json.dumps([{'name': REMOTE_FSID}]), primary=_remote())
        self.assertEqual(ctx.exception.status, 400)
        # rejected before any cluster is touched
        proxy.assert_not_called()
        imp.assert_not_called()

    def test_the_hub_is_configured_through_its_own_api_with_the_token_of_the_caller(self):
        with patch('dashboard.services.rgw_client.cherrypy'), \
                patch('dashboard.services.rgw_client.JwtManager.get_token',
                      return_value='caller-token'), \
                patch.object(mgr, 'get_active_uri', return_value=HUB_URL + '/', create=True):
            details = RgwMultisiteAutomation()._get_cluster_details(  # pylint: disable=W0212
                FSID, 'ignored')
        self.assertEqual(details, (HUB_URL + '/', 'caller-token'))

    def test_the_hub_is_not_configured_without_a_token(self):
        with patch('dashboard.services.rgw_client.cherrypy'), \
                patch('dashboard.services.rgw_client.JwtManager.get_token', return_value=None):
            with self.assertRaises(DashboardException) as ctx:
                RgwMultisiteAutomation()._get_cluster_details(FSID)  # pylint: disable=W0212
        self.assertEqual(ctx.exception.status, 401)

    def test_the_hub_secondary_uses_the_same_flow_as_a_remote_one(self):
        automation = RgwMultisiteAutomation()
        with patch.object(RgwMultisiteAutomation, '_get_cluster_details',
                          return_value=(HUB_URL + '/', 'caller-token')) as details, \
                patch.object(RgwMultisiteAutomation, '_enable_rgw_module') as enable, \
                patch.object(RgwMultisiteAutomation, '_configure_selected_cluster'), \
                patch.object(RgwMultisiteAutomation, '_import_realm_token',
                             return_value='imported'), \
                patch.object(RgwMultisiteAutomation, '_verify_user_and_daemons') as verify:
            result = automation.import_realm_token_to_cluster(
                FSID, 'r', 'zg', [{'realm': 'r', 'token': 't'}], 'u', 'z2', None)
        self.assertEqual(result, 'imported')
        details.assert_called_once_with(FSID, None)
        enable.assert_called_once_with(cluster_url=HUB_URL + '/', cluster_token='caller-token')
        verify.assert_called_once()

    def test_the_hub_cannot_be_primary_and_secondary(self):
        with self.assertRaises(DashboardException):
            RgwMultisiteAutomation().setup_multisite_replication(
                'r', 'zg', 'http://a', 'z', 'http://b', 'u', FSID, 'z2', '[]')


class MultiClusterDeleteTest(unittest.TestCase, KVStoreMockMixin):
    def setUp(self):
        self.mock_kv_store()
        patcher = patch.object(mgr, 'get', return_value={'fsid': FSID})
        patcher.start()
        self.addCleanup(patcher.stop)
        config = MultiClusterConfig.load()
        config.save_cluster(_remote())
        config.save_cluster(_remote(user='other'))
        self.ctrl = MultiCluster()
        patcher = patch('dashboard.controllers.multi_cluster.JwtManager.get_username',
                        return_value='admin')
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = patch('dashboard.controllers.multi_cluster.cherrypy')
        cherrypy_mock = patcher.start()
        cherrypy_mock.request.headers = {}
        cherrypy_mock.request.base = HUB_URL
        self.addCleanup(patcher.stop)

    def _delete(self, user):
        managed_by = {'value': [{'fsid': FSID, 'url': HUB_URL}, {'fsid': 'x', 'url': 'u'}]}
        with patch.object(MultiCluster, '_proxy', return_value=managed_by) as proxy, \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets') as rm:
            self.ctrl.delete_cluster(REMOTE_FSID, user)
        return proxy, rm

    def test_shared_monitoring_is_kept_while_another_connection_remains(self):
        proxy, rm = self._delete('other')
        rm.assert_not_called()
        proxy.assert_not_called()
        self.assertEqual([c.user for c in MultiClusterConfig.load().clusters], ['admin'])

    def test_shared_monitoring_is_removed_with_the_last_connection(self):
        self._delete('other')
        proxy, rm = self._delete('admin')
        rm.assert_called_once_with('https://remote:9095')
        self.assertEqual(proxy.call_args[1]['payload'], {'value': [{'fsid': 'x', 'url': 'u'}]})
        self.assertEqual(MultiClusterConfig.load().clusters, [])

    def test_delete_succeeds_when_the_remote_answers_without_a_value(self):
        # an expired token: the remote answers with an error document
        self._delete('other')
        error = {'detail': 'Token has expired', 'code': 'invalid_token'}
        with patch.object(MultiCluster, '_proxy', return_value=error) as proxy, \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets'):
            self.ctrl.delete_cluster(REMOTE_FSID, 'admin')
        self.assertEqual(proxy.call_count, 1)
        self.assertEqual(MultiClusterConfig.load().clusters, [])

    def test_concurrent_deletions_of_the_last_connections_still_clean_up(self):
        managed_by = {'value': [{'fsid': FSID, 'url': HUB_URL}, {'fsid': 'x', 'url': 'u'}]}
        first_is_removing = threading.Event()
        original_remove = MultiClusterConfig.remove_cluster

        def slow_remove(config, cluster):
            # the first request is still removing its connection when the second one starts
            first_is_removing.set()
            time.sleep(0.3)
            return original_remove(config, cluster)

        errors = []

        def delete(user):
            try:
                self.ctrl.delete_cluster(REMOTE_FSID, user)
            except Exception as e:  # pylint: disable=broad-except
                errors.append(e)

        with patch.object(MultiCluster, '_proxy', return_value=managed_by) as proxy, \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets') as rm, \
                patch.object(MultiClusterConfig, 'remove_cluster', slow_remove):
            first = threading.Thread(target=delete, args=('other',))
            first.start()
            self.assertTrue(first_is_removing.wait(5))
            second = threading.Thread(target=delete, args=('admin',))
            second.start()
            first.join(10)
            second.join(10)
        self.assertEqual(errors, [])
        rm.assert_called_once_with('https://remote:9095')
        self.assertEqual(proxy.call_args[1]['payload'], {'value': [{'fsid': 'x', 'url': 'u'}]})
        self.assertEqual(MultiClusterConfig.load().clusters, [])


class MgrModulesHiddenOptionTest(unittest.TestCase):
    @staticmethod
    def _option(name):
        return {'name': name, 'type': 'str', 'level': 'advanced', 'flags': 0,
                'default_value': '', 'min': '', 'max': '', 'enum_allowed': [],
                'desc': '', 'long_desc': '', 'tags': [], 'see_also': []}

    def setUp(self):
        options = {name: self._option(name)
                   for name in (MultiClusterConfig.LEGACY_OPTION, 'OTHER_OPTION')}
        mgr_map = {'always_on_modules': {}, 'modules': ['dashboard'],
                   'available_modules': [{'name': 'dashboard', 'module_options': options}]}
        for target in (
                patch.object(BaseController, 'get_client_version',
                             return_value=APIVersion(1, 0)),
                patch.object(mgr, 'get', return_value=mgr_map),
                patch.object(mgr, 'release_name', 'squid', create=True),
                patch.object(mgr, 'get_module_option_ex',
                             side_effect=lambda module, name, default: SECRET_TOKEN)):
            target.start()
            self.addCleanup(target.stop)
        self.ctrl = MgrModules()

    @staticmethod
    def _decode(value):
        if isinstance(value, (bytes, str)):
            return json.loads(value)
        return value

    def test_values_do_not_include_the_legacy_multicluster_option(self):
        values = self._decode(self.ctrl.get('dashboard'))
        self.assertEqual(list(values), ['OTHER_OPTION'])
        self.assertNotIn(MultiClusterConfig.LEGACY_OPTION, values)

    def test_options_and_list_do_not_include_the_legacy_multicluster_option(self):
        options = self._decode(self.ctrl.options('dashboard'))
        self.assertEqual(list(options), ['OTHER_OPTION'])
        modules = self._decode(self.ctrl.list())
        self.assertEqual(list(modules[0]['options']), ['OTHER_OPTION'])

    def test_the_legacy_multicluster_option_cannot_be_set(self):
        with patch.object(mgr, 'set_module_option_ex') as set_option:
            self.ctrl.set('dashboard', {MultiClusterConfig.LEGACY_OPTION: 'x',
                                        'OTHER_OPTION': 'y'})
        set_option.assert_called_once_with('dashboard', 'OTHER_OPTION', 'y')


class MultiClusterControllerTest(unittest.TestCase, KVStoreMockMixin):  # pylint: disable=R0904
    def setUp(self):
        self.mock_kv_store()
        patcher = patch.object(mgr, 'get', return_value={'fsid': FSID})
        patcher.start()
        self.addCleanup(patcher.stop)
        config = MultiClusterConfig.load()
        config.set_hub_url(HUB_URL)
        config.save_cluster(_remote())
        self.ctrl = MultiCluster()
        patcher = patch('dashboard.controllers.multi_cluster.JwtManager.get_username',
                        return_value='admin')
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = patch('dashboard.controllers.multi_cluster.cherrypy')
        cherrypy_mock = patcher.start()
        cherrypy_mock.request.headers = {}
        cherrypy_mock.request.base = HUB_URL
        cherrypy_mock.HTTPError = cherrypy.HTTPError
        self.addCleanup(patcher.stop)
        # the API version the client asked for, 2.0 unless a test says otherwise
        patcher = patch.object(MultiCluster, 'get_client_version',
                               return_value=APIVersion(2, 0))
        self.client_version = patcher.start()
        self.addCleanup(patcher.stop)

    def test_get_config_does_not_leak_secrets(self):
        result = self.ctrl.get_config()
        self.assertNotIn(SECRET_TOKEN, json.dumps(result))
        self.assertNotIn('prometheus_access_info', json.dumps(result))

    def _hub_user(self, *roles):
        user = User('admin', None, roles=set(roles))
        patcher = patch('dashboard.controllers.multi_cluster.AuthManager.get_user',
                        return_value=user)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_set_config_returns_only_the_selected_cluster_token(self):
        self._hub_user(ADMIN_ROLE)
        result = self.ctrl.set_config({'name': REMOTE_FSID, 'url': REMOTE_URL, 'user': 'admin'})
        self.assertEqual(result['config'][REMOTE_FSID][0]['token'], SECRET_TOKEN)
        self.assertEqual(result['current_url'], REMOTE_URL)
        self.assertEqual(MultiClusterConfig.load().current_url, REMOTE_URL)

    def test_only_an_administrator_can_select_a_remote_cluster(self):
        # cluster-manager can update the config-opt scope, but the token of a remote
        # cluster is the one of an administrator of that cluster
        self._hub_user(CLUSTER_MGR_ROLE)
        with self.assertRaises(DashboardException) as ctx:
            self.ctrl.set_config({'name': REMOTE_FSID, 'url': REMOTE_URL, 'user': 'admin'})
        self.assertEqual(ctx.exception.status, 403)
        self.assertEqual(MultiClusterConfig.load().current_url, '')

    def test_a_user_that_no_longer_exists_cannot_select_a_remote_cluster(self):
        with patch('dashboard.controllers.multi_cluster.AuthManager.get_user',
                   side_effect=UserDoesNotExist('admin')):
            with self.assertRaises(DashboardException):
                self.ctrl.set_config({'name': REMOTE_FSID, 'url': REMOTE_URL, 'user': 'admin'})

    def test_set_config_to_the_local_cluster_returns_no_token(self):
        self._hub_user(CLUSTER_MGR_ROLE)
        result = self.ctrl.set_config({'name': FSID, 'url': HUB_URL, 'user': 'admin'})
        self.assertNotIn(SECRET_TOKEN, json.dumps(result))

    def test_edit_cluster_only_changes_that_cluster(self):
        result = self.ctrl.edit_cluster(REMOTE_FSID, 'https://new:8443', 'alias', 'admin')
        self.assertNotIn(SECRET_TOKEN, json.dumps(result))
        stored = MultiClusterConfig.load().clusters[0]
        self.assertEqual((stored.url, stored.cluster_alias), ('https://new:8443', 'alias'))
        self.assertEqual(stored.token, '')

    def test_edit_cluster_keeps_the_token_when_the_url_is_unchanged(self):
        self.ctrl.edit_cluster(REMOTE_FSID, REMOTE_URL, 'alias', 'admin')
        self.assertEqual(MultiClusterConfig.load().clusters[0].token, SECRET_TOKEN)

    def test_reconnect_without_password_fails_after_the_url_changed(self):
        self.ctrl.edit_cluster(REMOTE_FSID, 'https://new:8443', 'alias', 'admin')
        with self.assertRaises(DashboardException):
            self.ctrl.reconnect_cluster('https://new:8443', 'admin', name=REMOTE_FSID)

    def test_set_config_rejects_unknown_identities_and_urls(self):
        self._hub_user(ADMIN_ROLE)
        for config in ({'name': REMOTE_FSID, 'url': 'https://evil:8443', 'user': 'admin'},
                       {'name': 'unknown', 'url': REMOTE_URL, 'user': 'admin'},
                       {'name': REMOTE_FSID, 'url': REMOTE_URL, 'user': 'other'},
                       {'name': FSID, 'url': 'https://evil:8443', 'user': 'admin'}):
            with self.assertRaises(DashboardException):
                self.ctrl.set_config(config)
        self.assertEqual(MultiClusterConfig.load().current_url, '')

    def test_a_remote_sharing_the_hub_url_is_not_the_hub(self):
        self._hub_user(ADMIN_ROLE)
        config = MultiClusterConfig.load()
        config.save_cluster(_remote(name='shared', url=HUB_URL))
        result = self.ctrl.set_config({'name': 'shared', 'url': HUB_URL, 'user': 'admin'})
        self.assertEqual(result['current_name'], 'shared')

    def test_set_multi_cluster_config_adds_a_cluster_once(self):
        for _ in range(2):
            self.ctrl.set_multi_cluster_config('new-fsid', 'admin', 'https://new:8443',
                                               'new', 'tok', hub_url=HUB_URL)
        names = [c.name for c in MultiClusterConfig.load().clusters]
        self.assertEqual(sorted(names), sorted([REMOTE_FSID, 'new-fsid']))

    def test_a_remote_answering_with_errors_is_still_stored(self):
        # a remote without Prometheus answers with error documents, not with strings/mappings
        error = {'status': '500 Internal Server Error', 'detail': 'unavailable'}
        self.ctrl.set_multi_cluster_config('new-fsid', 'admin', 'https://new:8443', 'new', 'tok',
                                           prometheus_url=error, prometheus_access_info=error,
                                           hub_url=HUB_URL)
        stored = MultiClusterConfig.load().find_by_name('new-fsid', 'admin')
        self.assertIsNotNone(stored)
        self.assertEqual(stored.prometheus_url, '')
        self.assertIsNone(stored.prometheus_access_info)

    def test_check_token_status(self):
        config = MultiClusterConfig.load()
        cluster = config.clusters[0]
        cluster.token = 'h.eyJleHAiOjF9.s'  # exp=1 -> expired
        config.save_cluster(cluster)
        status = self.ctrl.check_token_status_array()
        self.assertEqual(
            status, {f'{REMOTE_FSID}-admin': {'status': 1, 'user': 'admin', 'time_left': 0}})

    def test_check_token_status_with_a_malformed_token(self):
        config = MultiClusterConfig.load()
        cluster = config.clusters[0]
        cluster.token = 'malformed'
        config.save_cluster(cluster)
        self.assertEqual(
            self.ctrl.check_token_status_array()[f'{REMOTE_FSID}-admin']['status'], 1)

    def test_check_token_status_keeps_users_of_the_same_cluster_apart(self):
        config = MultiClusterConfig.load()
        config.save_cluster(_remote(user='other', token='h.eyJleHAiOjF9.s'))  # expired
        status = self.ctrl.check_token_status_array()
        self.assertEqual(status[f'{REMOTE_FSID}-admin']['status'], 0)
        self.assertEqual(status[f'{REMOTE_FSID}-other']['status'], 1)
        self.assertEqual(len(status), 2)

    def test_check_token_status_v2_is_keyed_by_cluster_and_user(self):
        config = MultiClusterConfig.load()
        config.save_cluster(_remote(user='other'))
        self.assertEqual(sorted(self.ctrl.check_token_status()),
                         [f'{REMOTE_FSID}-admin', f'{REMOTE_FSID}-other'])

    def test_check_token_status_v1_is_keyed_by_cluster(self):
        self.client_version.return_value = APIVersion(1, 0)
        config = MultiClusterConfig.load()
        config.save_cluster(_remote(user='other'))
        status = self.ctrl.check_token_status()
        self.assertEqual(list(status), [REMOTE_FSID])
        self.assertEqual(set(status[REMOTE_FSID]), {'status', 'user', 'time_left'})

    def test_get_config_v1_has_no_current_name(self):
        self.client_version.return_value = APIVersion(1, 0)
        result = self.ctrl.get_config()
        self.assertNotIn('current_name', result)
        self.assertEqual(result['current_url'], HUB_URL)
        self.assertIn(REMOTE_FSID, result['config'])

    def test_get_config_v2_has_current_name(self):
        self.assertEqual(self.ctrl.get_config()['current_name'], FSID)

    def test_set_config_v1_identifies_the_cluster_by_url_and_user(self):
        self.client_version.return_value = APIVersion(1, 0)
        self._hub_user(ADMIN_ROLE)
        result = self.ctrl.set_config({'url': REMOTE_URL, 'user': 'admin'})
        self.assertNotIn('current_name', result)
        self.assertEqual(result['config'][REMOTE_FSID][0]['token'], SECRET_TOKEN)
        self.assertEqual(MultiClusterConfig.load().current_name, REMOTE_FSID)

    def test_set_config_v1_to_the_local_cluster(self):
        self.client_version.return_value = APIVersion(1, 0)
        self._hub_user(CLUSTER_MGR_ROLE)
        result = self.ctrl.set_config({'url': HUB_URL, 'user': 'admin'})
        self.assertNotIn(SECRET_TOKEN, json.dumps(result))
        self.assertEqual(result['current_url'], HUB_URL)

    def test_set_config_v1_rejects_an_unknown_url(self):
        self.client_version.return_value = APIVersion(1, 0)
        self._hub_user(ADMIN_ROLE)
        with self.assertRaises(DashboardException):
            self.ctrl.set_config({'url': 'https://evil:8443', 'user': 'admin'})
        self.assertEqual(MultiClusterConfig.load().current_url, '')

    def test_set_config_v2_requires_the_name(self):
        self._hub_user(ADMIN_ROLE)
        with self.assertRaises(DashboardException):
            self.ctrl.set_config({'url': REMOTE_URL, 'user': 'admin'})

    def test_an_unsupported_api_version_is_rejected(self):
        self.client_version.return_value = APIVersion(3, 0)
        with self.assertRaises(cherrypy.HTTPError):
            self.ctrl.get_config()

    ACCESS_INFO = {'user': 'u', 'password': 'p', 'certificate': 'c'}

    @classmethod
    def _remote_answers(cls, _method, _url, path, **_kwargs):
        if path.endswith('get_prometheus_api_url'):
            return 'https://remote:9095'
        return cls.ACCESS_INFO

    def test_reconnect_without_password_uses_the_stored_token(self):
        with patch.object(MultiCluster, 'check_connection_errors') as check, \
                patch.object(MultiCluster, '_proxy', side_effect=self._remote_answers), \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster._set_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster.time.sleep'):
            self.assertTrue(self.ctrl.reconnect_cluster(REMOTE_URL, 'admin'))
        self.assertEqual(check.call_args[0][1], SECRET_TOKEN)

    def test_reconnect_without_password_only_talks_to_the_stored_url(self):
        # the stored token must not be sent to an URL chosen by the caller
        with patch.object(MultiCluster, 'check_connection_errors') as check, \
                patch.object(MultiCluster, '_proxy', side_effect=self._remote_answers) as proxy, \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster._set_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster.time.sleep'):
            self.ctrl.reconnect_cluster('https://attacker:8443', 'admin', name=REMOTE_FSID,
                                        ssl_verify=True, ssl_certificate='attacker-cert')
        self.assertEqual(check.call_args[0], (REMOTE_URL, SECRET_TOKEN, False, '', 'reconnect'))
        self.assertTrue(proxy.call_args_list)
        for call in proxy.call_args_list:
            self.assertEqual(call[0][1], REMOTE_URL)
            self.assertEqual(call[1]['verify'], False)
            self.assertEqual(call[1]['cert'], '')
        stored = MultiClusterConfig.load().clusters[0]
        self.assertEqual((stored.url, stored.ssl_certificate), (REMOTE_URL, ''))

    def test_reconnect_without_password_nor_stored_token_fails(self):
        with self.assertRaises(DashboardException):
            self.ctrl.reconnect_cluster('https://unknown:8443', 'admin')

    def test_reconnect_does_not_store_a_malformed_answer_of_the_remote(self):
        with patch.object(MultiCluster, 'check_cluster_connection', return_value='new-token'), \
                patch.object(MultiCluster, '_proxy', return_value='not-a-mapping'), \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets') as remove, \
                patch('dashboard.controllers.multi_cluster._set_prometheus_targets') as targets, \
                patch('dashboard.controllers.multi_cluster.time.sleep'):
            self.ctrl.reconnect_cluster(REMOTE_URL, 'admin', 'pass')
        stored = MultiClusterConfig.load().clusters[0]
        self.assertEqual(stored.token, 'new-token')
        self.assertEqual(stored.prometheus_url, '')
        self.assertIsNone(stored.prometheus_access_info)
        remove.assert_called_once_with('https://remote:9095')
        targets.assert_not_called()

    def test_reconnect_with_password_stores_the_new_token(self):
        with patch.object(MultiCluster, 'check_cluster_connection',
                          return_value='new-token') as connect, \
                patch.object(MultiCluster, '_proxy', side_effect=self._remote_answers), \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster._set_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster.time.sleep'):
            self.ctrl.reconnect_cluster(REMOTE_URL, 'admin', 'pass')
        self.assertNotIn('ttl', connect.call_args[0][1])
        self.assertEqual(MultiClusterConfig.load().clusters[0].token, 'new-token')

    def test_reconnect_identifies_the_cluster_by_name_and_user(self):
        # two clusters share the URL and user: the name tells which one to reconnect
        MultiClusterConfig.load().save_cluster(_remote(name='other-fsid', token='other-token'))
        with patch.object(MultiCluster, 'check_cluster_connection', return_value='new-token'), \
                patch.object(MultiCluster, '_proxy', side_effect=self._remote_answers), \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster._set_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster.time.sleep'):
            self.ctrl.reconnect_cluster(REMOTE_URL, 'admin', 'pass', name='other-fsid')
        tokens = {c.name: c.token for c in MultiClusterConfig.load().clusters}
        self.assertEqual(tokens, {REMOTE_FSID: SECRET_TOKEN, 'other-fsid': 'new-token'})

    def test_reconnect_rejects_an_ambiguous_url_and_user(self):
        MultiClusterConfig.load().save_cluster(_remote(name='other-fsid', token='other-token'))
        with patch.object(MultiCluster, 'check_cluster_connection') as connect:
            with self.assertRaises(DashboardException) as ctx:
                self.ctrl.reconnect_cluster(REMOTE_URL, 'admin', 'pass')
        self.assertEqual(ctx.exception.status, 400)
        connect.assert_not_called()

    def test_reconnect_with_password_rejects_a_url_not_matching_the_stored_one(self):
        with patch.object(MultiCluster, 'check_cluster_connection') as connect:
            with self.assertRaises(DashboardException) as ctx:
                self.ctrl.reconnect_cluster('https://other:8443', 'admin', 'pass',
                                            name=REMOTE_FSID)
        self.assertEqual(ctx.exception.status, 400)
        connect.assert_not_called()
        self.assertEqual(MultiClusterConfig.load().clusters[0].token, SECRET_TOKEN)

    def test_reconnect_does_not_restore_a_cluster_deleted_meanwhile(self):
        def delete_during_the_slow_calls(*_args):
            # a concurrent deletion, while the remote calls of the reconnection are running
            self.ctrl.delete_cluster(REMOTE_FSID, 'admin')

        def answers(method, url, path, **kwargs):
            if path == 'api/settings/MANAGED_BY_CLUSTERS':
                return {'value': []}
            return self._remote_answers(method, url, path, **kwargs)

        with patch.object(MultiCluster, 'check_cluster_connection', return_value='new-token'), \
                patch.object(MultiCluster, '_proxy', side_effect=answers), \
                patch('dashboard.controllers.multi_cluster._remove_prometheus_targets'), \
                patch('dashboard.controllers.multi_cluster._set_prometheus_targets') as targets, \
                patch('dashboard.controllers.multi_cluster.time.sleep',
                      side_effect=delete_during_the_slow_calls):
            with self.assertRaises(DashboardException) as ctx:
                self.ctrl.reconnect_cluster(REMOTE_URL, 'admin', 'pass', name=REMOTE_FSID)
        self.assertEqual(ctx.exception.status, 404)
        self.assertEqual(MultiClusterConfig.load().clusters, [])
        targets.assert_not_called()

    def test_prometheus_credentials_are_found_by_target(self):
        credentials = self.ctrl.get_cluster_credentials(['remote:9095', 'unknown:1'])
        self.assertEqual(list(credentials), ['remote:9095'])
        self.assertEqual(credentials['remote:9095']['password'], 'p')
        self.assertEqual(credentials['remote:9095']['cert_file_name'], '')
        # the stored credentials are not modified
        self.assertNotIn('cert_file_name',
                         MultiClusterConfig.load().clusters[0].prometheus_access_info)
