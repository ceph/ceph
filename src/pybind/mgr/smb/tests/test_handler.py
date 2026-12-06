import dataclasses
import errno
import logging
import time

import pytest

import smb
from smb.handler import _FakeEarmarkResolver


class _FakeToolExecer:
    """Mock tool executor for testing."""

    def tool_exec(self, cmd: list[str]) -> tuple[int, str, str]:
        """Mock tool_exec that returns success."""
        return (0, '{}', '')


def _cluster(**kwargs):
    if 'clustering' not in kwargs:
        kwargs['clustering'] = smb.enums.SMBClustering.NEVER
    return smb.resources.Cluster(**kwargs)


def _cephfs(**kwargs):
    if 'provider' not in kwargs:
        kwargs['provider'] = smb.enums.CephFSStorageProvider.SAMBA_VFS_NEW
    return smb.resources.CephFSStorage(**kwargs)


@pytest.fixture
def thandler():
    ext_store = smb.config_store.MemConfigStore()
    return smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        # it's completely valid to put the public and priv contents
        # into a single store. Do that to simplify testing a bit.
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )


def test_clusters_empty(thandler):
    clusters = thandler.cluster_ids()
    assert clusters == []


def test_shares_empty(thandler):
    clusters = thandler.share_ids()
    assert clusters == []


def test_internal_apply_cluster(thandler):
    cluster = _cluster(
        cluster_id='foo',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    rg = thandler.apply([cluster])
    assert rg.success, rg.to_simplified()
    assert ('clusters', 'foo') in thandler.internal_store.data


def test_cluster_add(thandler):
    cluster = _cluster(
        cluster_id='foo',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    rg = thandler.apply([cluster])
    assert rg.success, rg.to_simplified()

    clusters = thandler.cluster_ids()
    assert len(clusters) == 1
    assert 'foo' in clusters


def test_internal_apply_cluster_and_share(thandler):
    cluster = _cluster(
        cluster_id='foo',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='foo',
        share_id='s1',
        name='Ess One',
        comment='This is a test share',
        max_connections=5,
        cephfs=_cephfs(
            volume='cephfs',
            path='/',
        ),
    )
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()
    assert ('clusters', 'foo') in thandler.internal_store.data
    assert ('shares', 'foo.s1') in thandler.internal_store.data

    shares = thandler.share_ids()
    assert len(shares) == 1
    assert ('foo', 's1') in shares

    share_dict = thandler.internal_store.data[('shares', 'foo.s1')]
    assert share_dict['comment'] == 'This is a test share'
    assert share_dict['max_connections'] == 5


def test_internal_apply_remove_cluster(thandler):
    thandler.internal_store.overwrite(
        {
            "clusters.foo": {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'user',
                'intent': 'present',
                'clustering': 'never',
                'user_group_settings': [
                    {
                        'source_type': 'empty',
                    }
                ],
            }
        }
    )

    clusters = thandler.cluster_ids()
    assert len(clusters) == 1
    assert 'foo' in clusters

    rmcluster = smb.resources.RemovedCluster(
        cluster_id='foo',
    )
    rg = thandler.apply([rmcluster])
    assert rg.success, rg.to_simplified()

    clusters = thandler.cluster_ids()
    assert len(clusters) == 0


def test_internal_apply_remove_shares(thandler):
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'user',
                'intent': 'present',
                'clustering': 'never',
                'user_group_settings': [
                    {
                        'source_type': 'empty',
                    }
                ],
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'Ess One',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
            },
            'shares.foo.stwo': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 'stwo',
                'intent': 'present',
                'name': 'Ess Two',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/two',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    shares = thandler.share_ids()
    assert len(shares) == 2
    assert ('foo', 's1') in shares
    assert ('foo', 'stwo') in shares

    rmshare1 = smb.resources.RemovedShare(
        cluster_id='foo',
        share_id='s1',
    )
    rg = thandler.apply([rmshare1])
    assert rg.success, rg.to_simplified()

    shares = thandler.share_ids()
    assert len(shares) == 1

    rmshare2 = smb.resources.RemovedShare(
        cluster_id='foo',
        share_id='stwo',
    )
    rg = thandler.apply([rmshare1, rmshare2])
    assert rg.success, rg.to_simplified()

    shares = thandler.share_ids()
    assert len(shares) == 0

    # check the results
    rgs = rg.to_simplified()
    assert rgs['success']
    assert len(rgs['results']) == 2
    assert rgs['results'][0]['success']
    assert rgs['results'][0]['state'] == 'not present'
    assert rgs['results'][1]['success']
    assert rgs['results'][1]['state'] == 'removed'


def test_internal_apply_add_joinauth(thandler):
    thandler.internal_store.overwrite(
        {
            "clusters.foo": {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'user',
                'intent': 'present',
                'clustering': 'never',
                'user_group_settings': [
                    {
                        'source_type': 'empty',
                    }
                ],
            }
        }
    )

    assert len(thandler.join_auth_ids()) == 0
    ja = smb.resources.JoinAuth(
        auth_id='join1',
        auth=smb.resources.JoinAuthValues(
            username='testadmin',
            password='Passw0rd',
        ),
    )
    rg = thandler.apply([ja])
    assert rg.success, rg.to_simplified()

    assert len(thandler.join_auth_ids()) == 1


def test_internal_apply_add_usergroups(thandler):
    thandler.internal_store.overwrite(
        {
            "clusters.foo": {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'user',
                'intent': 'present',
                'clustering': 'never',
                'user_group_settings': [
                    {
                        'source_type': 'empty',
                    }
                ],
            }
        }
    )

    assert len(thandler.user_and_group_ids()) == 0
    ja = smb.resources.UsersAndGroups(
        users_groups_id='ug1',
        values=smb.resources.UserGroupSettings(
            users=[{"username": "foo"}],
            groups=[],
        ),
    )
    rg = thandler.apply([ja])
    assert rg.success, rg.to_simplified()

    assert len(thandler.user_and_group_ids()) == 1


def test_generate_config_basic(thandler):
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'user',
                'intent': 'present',
                'user_group_settings': [
                    {
                        'source_type': 'empty',
                    }
                ],
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'Ess One',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
            },
            'shares.foo.stwo': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 'stwo',
                'intent': 'present',
                'name': 'Ess Two',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/two',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    thandler._sync_clusters(['foo'])


def test_generate_config_ad(thandler):
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'active-directory',
                'intent': 'present',
                'domain_settings': {
                    'realm': 'dom1.example.com',
                    'join_sources': [
                        {
                            'source_type': 'resource',
                            'ref': 'foo1',
                        }
                    ],
                },
            },
            'join_auths.foo1': {
                'resource_type': 'ceph.smb.join.auth',
                'auth_id': 'foo1',
                'intent': 'present',
                'auth': {
                    'username': 'testadmin',
                    'password': 'Passw0rd',
                },
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'Ess One',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
            },
            'shares.foo.stwo': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 'stwo',
                'intent': 'present',
                'name': 'Ess Two',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/two',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    thandler._sync_clusters(['foo'])
    cfg = thandler.public_store['foo', 'config.smb'].get()
    assert cfg
    assert cfg['globals']['foo']['options']['realm'] == 'dom1.example.com'


def test_generate_config_with_login_control(thandler):
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'active-directory',
                'intent': 'present',
                'domain_settings': {
                    'realm': 'dom1.example.com',
                    'join_sources': [
                        {
                            'source_type': 'resource',
                            'ref': 'foo1',
                        }
                    ],
                },
            },
            'join_auths.foo1': {
                'resource_type': 'ceph.smb.join.auth',
                'auth_id': 'foo1',
                'intent': 'present',
                'auth': {
                    'username': 'testadmin',
                    'password': 'Passw0rd',
                },
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'Ess One',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
                'login_control': [
                    {
                        'name': 'dom1\\alan',
                        'category': 'user',
                        'access': 'read',
                    },
                    {
                        'name': 'dom1\\betsy',
                        'category': 'user',
                        'access': 'read-write',
                    },
                    {
                        'name': 'dom1\\chuck',
                        'category': 'user',
                        'access': 'admin',
                    },
                    {
                        'name': 'dom1\\ducky',
                        'category': 'user',
                        'access': 'none',
                    },
                    {
                        'name': 'dom1\\eggbert',
                        'category': 'user',
                        'access': 'read',
                    },
                    {
                        'name': 'dom1\\guards',
                        'category': 'group',
                        'access': 'read-write',
                    },
                ],
            },
        }
    )

    thandler._sync_clusters(['foo'])
    cfg = thandler.public_store['foo', 'config.smb'].get()
    assert cfg
    assert cfg['shares']['Ess One']['options']
    shopts = cfg['shares']['Ess One']['options']
    assert shopts['invalid users'] == 'dom1\\ducky'
    assert shopts['read list'] == 'dom1\\alan dom1\\eggbert'
    assert shopts['write list'] == 'dom1\\betsy @dom1\\guards'
    assert shopts['admin users'] == 'dom1\\chuck'


def test_generate_config_with_login_control_restricted(thandler):
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'active-directory',
                'intent': 'present',
                'domain_settings': {
                    'realm': 'dom1.example.com',
                    'join_sources': [
                        {
                            'source_type': 'resource',
                            'ref': 'foo1',
                        }
                    ],
                },
            },
            'join_auths.foo1': {
                'resource_type': 'ceph.smb.join.auth',
                'auth_id': 'foo1',
                'intent': 'present',
                'auth': {
                    'username': 'testadmin',
                    'password': 'Passw0rd',
                },
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'Ess One',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
                'restrict_access': True,
                'login_control': [
                    {
                        'name': 'dom1\\alan',
                        'category': 'user',
                        'access': 'read',
                    },
                    {
                        'name': 'dom1\\betsy',
                        'category': 'user',
                        'access': 'read-write',
                    },
                    {
                        'name': 'dom1\\chuck',
                        'category': 'user',
                        'access': 'none',
                    },
                ],
            },
        }
    )

    thandler._sync_clusters(['foo'])
    cfg = thandler.public_store['foo', 'config.smb'].get()
    assert cfg
    assert cfg['shares']['Ess One']['options']
    shopts = cfg['shares']['Ess One']['options']
    assert shopts['invalid users'] == 'dom1\\chuck'
    assert shopts['valid users'] == 'dom1\\alan dom1\\betsy'
    assert shopts['read list'] == 'dom1\\alan'
    assert shopts['write list'] == 'dom1\\betsy'


def test_error_result():
    share = smb.resources.Share(
        cluster_id='foo',
        share_id='s1',
        name='Ess One',
        cephfs=_cephfs(
            volume='cephfs',
            path='/',
        ),
    )
    err = smb.handler.ErrorResult(share, msg='test error')
    assert isinstance(err, smb.handler.ResourceResult)
    assert isinstance(err, Exception)

    data = err.to_simplified()
    assert data['resource']['cluster_id'] == 'foo'
    assert data['msg'] == 'test error'


def test_apply_type_error(thandler):
    # a resource component, not valid on its own
    r = _cephfs(
        volume='cephfs',
        path='/',
    )
    rg = thandler.apply([r])
    assert not rg.success
    assert rg.one().msg == 'not a valid smb resource'


def test_apply_no_matching_cluster_error(thandler):
    share = smb.resources.Share(
        cluster_id='woops',
        share_id='s1',
        name='Ess One',
        cephfs=_cephfs(
            volume='cephfs',
            path='/',
        ),
    )
    rg = thandler.apply([share])
    assert not rg.success


def test_apply_full_cluster_create(thandler):
    to_apply = [
        smb.resources.JoinAuth(
            auth_id='join1',
            auth=smb.resources.JoinAuthValues(
                username='testadmin',
                password='Passw0rd',
            ),
        ),
        _cluster(
            cluster_id='mycluster1',
            auth_mode=smb.enums.AuthMode.ACTIVE_DIRECTORY,
            domain_settings=smb.resources.DomainSettings(
                realm='MYDOMAIN.EXAMPLE.ORG',
                join_sources=[
                    smb.resources.JoinSource(
                        source_type=smb.enums.JoinSourceType.RESOURCE,
                        ref='join1',
                    ),
                ],
            ),
            custom_dns=['192.168.76.204'],
        ),
        smb.resources.Share(
            cluster_id='mycluster1',
            share_id='homedirs',
            name='Home Directries',
            cephfs=_cephfs(
                volume='cephfs',
                subvolume='homedirs',
                path='/',
            ),
        ),
        smb.resources.Share(
            cluster_id='mycluster1',
            share_id='archive',
            cephfs=_cephfs(
                volume='cephfs',
                path='/archive',
            ),
        ),
    ]
    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert len(list(results)) == 4

    assert 'mycluster1' in thandler.public_store.namespaces()
    ekeys = list(thandler.public_store.contents('mycluster1'))
    assert len(ekeys) == 4
    assert 'cluster-info' in ekeys
    assert 'config.smb' in ekeys
    assert 'spec.smb' in ekeys
    assert 'join.0.json' in ekeys

    jdata = thandler.public_store['mycluster1', 'join.0.json'].get()
    assert jdata == {'username': 'testadmin', 'password': 'Passw0rd'}
    cidata = thandler.public_store['mycluster1', 'cluster-info'].get()
    assert cidata['cluster_id'] == 'mycluster1'
    cfdata = thandler.public_store['mycluster1', 'config.smb'].get()
    assert 'mycluster1' in cfdata['configs']
    assert 'mycluster1' in cfdata['globals']
    assert len(cfdata['shares']) == 2
    assert 'Home Directries' in cfdata['shares']
    assert 'archive' in cfdata['shares']
    ssdata = thandler.public_store['mycluster1', 'spec.smb'].get()
    assert 'spec' in ssdata
    assert ssdata['spec']['cluster_id'] == 'mycluster1'
    assert ssdata['spec']['config_uri'] == 'mem:mycluster1/config.smb'
    assert ssdata['spec']['features'] == ['domain']
    assert ssdata['spec']['join_sources'] == ['mem:mycluster1/join.0.json']
    assert ssdata['spec']['custom_dns'] == ['192.168.76.204']


def test_apply_remove_share(thandler):
    test_apply_full_cluster_create(thandler)
    to_apply = [
        smb.resources.RemovedShare(
            cluster_id='mycluster1', share_id='archive'
        )
    ]

    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert len(list(results)) == 1

    assert 'mycluster1' in thandler.public_store.namespaces()
    ekeys = list(thandler.public_store.contents('mycluster1'))
    assert len(ekeys) == 4
    assert 'cluster-info' in ekeys
    assert 'config.smb' in ekeys
    assert 'spec.smb' in ekeys
    assert 'join.0.json' in ekeys

    # we deleted the archive share, so we can assert that only the homedirs
    # share is present in the config
    cfdata = thandler.public_store['mycluster1', 'config.smb'].get()
    assert 'mycluster1' in cfdata['configs']
    assert 'mycluster1' in cfdata['globals']
    assert len(cfdata['shares']) == 1
    assert 'Home Directries' in cfdata['shares']


def test_apply_update_password(thandler):
    test_apply_full_cluster_create(thandler)
    to_apply = [
        smb.resources.JoinAuth(
            auth_id='join1',
            auth=smb.resources.JoinAuthValues(
                username='testadmin',
                password='Zm9vYmFyCg',
            ),
        ),
    ]

    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert len(list(results)) == 1

    assert 'mycluster1' in thandler.public_store.namespaces()
    ekeys = list(thandler.public_store.contents('mycluster1'))
    assert len(ekeys) == 4
    assert 'cluster-info' in ekeys
    assert 'config.smb' in ekeys
    assert 'spec.smb' in ekeys
    assert 'join.0.json' in ekeys

    # we changed the password value. the store should reflect that
    jdata = thandler.public_store['mycluster1', 'join.0.json'].get()
    assert jdata == {'username': 'testadmin', 'password': 'Zm9vYmFyCg'}


def test_apply_add_second_cluster(thandler):
    test_apply_full_cluster_create(thandler)
    to_apply = [
        _cluster(
            cluster_id='coolcluster',
            auth_mode=smb.enums.AuthMode.ACTIVE_DIRECTORY,
            domain_settings=smb.resources.DomainSettings(
                realm='YOURDOMAIN.EXAMPLE.ORG',
                join_sources=[
                    smb.resources.JoinSource(
                        source_type=smb.enums.JoinSourceType.RESOURCE,
                        ref='coolcluster',
                    ),
                ],
            ),
        ),
        smb.resources.JoinAuth(
            auth_id='coolcluster',
            auth=smb.resources.JoinAuthValues(
                username='Jimmy',
                password='j4mb0ree!',
            ),
            linked_to_cluster='coolcluster',
        ),
        smb.resources.Share(
            cluster_id='coolcluster',
            share_id='images',
            cephfs=_cephfs(
                volume='imgvol',
                path='/',
            ),
        ),
    ]

    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert len(list(results)) == 3

    assert 'mycluster1' in thandler.public_store.namespaces()
    ekeys = list(thandler.public_store.contents('mycluster1'))
    assert len(ekeys) == 4
    assert 'cluster-info' in ekeys
    assert 'config.smb' in ekeys
    assert 'spec.smb' in ekeys
    assert 'join.0.json' in ekeys

    assert 'coolcluster' in thandler.public_store.namespaces()
    ekeys = list(thandler.public_store.contents('coolcluster'))
    assert len(ekeys) == 4
    assert 'cluster-info' in ekeys
    assert 'config.smb' in ekeys
    assert 'spec.smb' in ekeys
    assert 'join.0.json' in ekeys

    jdata = thandler.public_store['coolcluster', 'join.0.json'].get()
    assert jdata == {'username': 'Jimmy', 'password': 'j4mb0ree!'}
    cidata = thandler.public_store['coolcluster', 'cluster-info'].get()
    assert cidata['cluster_id'] == 'coolcluster'
    cfdata = thandler.public_store['coolcluster', 'config.smb'].get()
    assert 'coolcluster' in cfdata['configs']
    assert 'coolcluster' in cfdata['globals']
    assert len(cfdata['shares']) == 1
    assert 'images' in cfdata['shares']
    ssdata = thandler.public_store['coolcluster', 'spec.smb'].get()
    assert 'spec' in ssdata
    assert ssdata['spec']['cluster_id'] == 'coolcluster'
    assert ssdata['spec']['config_uri'] == 'mem:coolcluster/config.smb'
    assert ssdata['spec']['features'] == ['domain']
    assert ssdata['spec']['join_sources'] == ['mem:coolcluster/join.0.json']


def test_modify_cluster_only_touches_changed_cluster(thandler):
    test_apply_add_second_cluster(thandler)

    thandler.public_store.remove(('mycluster1', 'cluster-info'))
    ekeys = list(thandler.public_store.contents('mycluster1'))
    assert len(ekeys) == 3
    thandler.public_store.remove(('coolcluster', 'cluster-info'))
    ekeys = list(thandler.public_store.contents('coolcluster'))
    assert len(ekeys) == 3

    to_apply = [
        smb.resources.Share(
            cluster_id='coolcluster',
            share_id='photos',
            cephfs=_cephfs(
                volume='imgvol',
                path='/photos',
            ),
        ),
    ]
    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert len(list(results)) == 1

    # we didn't make any changes to mycluster1 or it's shares. so
    # we had no reason to update it... cluster-info should be missing
    assert 'mycluster1' in thandler.public_store.namespaces()
    ekeys = list(thandler.public_store.contents('mycluster1'))
    assert len(ekeys) == 3
    assert 'cluster-info' not in ekeys
    assert 'config.smb' in ekeys
    assert 'spec.smb' in ekeys
    assert 'join.0.json' in ekeys

    # we changed a share in coolcluster so we should have regenerated
    # the cluster-info object
    assert 'coolcluster' in thandler.public_store.namespaces()
    ekeys = list(thandler.public_store.contents('coolcluster'))
    assert len(ekeys) == 4
    assert 'cluster-info' in ekeys
    assert 'config.smb' in ekeys
    assert 'spec.smb' in ekeys
    assert 'join.0.json' in ekeys


def test_modify_joinauth_only_touches_referencing_clusters(thandler):
    # clustera and clusterb both reference the shared (unlinked) join auth
    # "shared1". clusterc uses its own, separate join auth. A change to
    # shared1 must regenerate clustera and clusterb but must not touch
    # clusterc.
    to_apply = [
        smb.resources.JoinAuth(
            auth_id='shared1',
            auth=smb.resources.JoinAuthValues(
                username='testadmin',
                password='Passw0rd',
            ),
        ),
        smb.resources.JoinAuth(
            auth_id='join2',
            auth=smb.resources.JoinAuthValues(
                username='otheradmin',
                password='Passw0rd2',
            ),
        ),
    ]
    for cluster_id, ref in (
        ('clustera', 'shared1'),
        ('clusterb', 'shared1'),
        ('clusterc', 'join2'),
    ):
        to_apply.append(
            _cluster(
                cluster_id=cluster_id,
                auth_mode=smb.enums.AuthMode.ACTIVE_DIRECTORY,
                domain_settings=smb.resources.DomainSettings(
                    realm='MYDOMAIN.EXAMPLE.ORG',
                    join_sources=[
                        smb.resources.JoinSource(
                            source_type=smb.enums.JoinSourceType.RESOURCE,
                            ref=ref,
                        ),
                    ],
                ),
            )
        )

    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()

    for cluster_id in ('clustera', 'clusterb', 'clusterc'):
        assert 'cluster-info' in list(
            thandler.public_store.contents(cluster_id)
        )
        thandler.public_store.remove((cluster_id, 'cluster-info'))

    # only modify the join auth shared by clustera and clusterb
    results = thandler.apply(
        [
            smb.resources.JoinAuth(
                auth_id='shared1',
                auth=smb.resources.JoinAuthValues(
                    username='testadmin',
                    password='NewPassw0rd!',
                ),
            ),
        ]
    )
    assert results.success, results.to_simplified()

    assert 'cluster-info' in list(thandler.public_store.contents('clustera'))
    assert 'cluster-info' in list(thandler.public_store.contents('clusterb'))
    # clusterc doesn't reference shared1, so it must be untouched
    assert 'cluster-info' not in list(
        thandler.public_store.contents('clusterc')
    )


def test_modify_joinauth_large_cluster_set_performance(thandler):
    # Ensure the resync loop over 20 clusters completes quickly when a shared
    # join auth is modified (each cluster is deserialized to check references).
    total_clusters = 20
    shared_auth_id = 'shared1'
    own_auth_id = 'own1'

    # first 15 clusters share an auth; last 5 use their own
    shared_ids = [f'cluster{i:02d}' for i in range(15)]
    own_ids = [f'cluster{i:02d}' for i in range(15, total_clusters)]

    def _ad_cluster(cluster_id, ref):
        return _cluster(
            cluster_id=cluster_id,
            auth_mode=smb.enums.AuthMode.ACTIVE_DIRECTORY,
            domain_settings=smb.resources.DomainSettings(
                realm='MYDOMAIN.EXAMPLE.ORG',
                join_sources=[
                    smb.resources.JoinSource(
                        source_type=smb.enums.JoinSourceType.RESOURCE,
                        ref=ref,
                    ),
                ],
            ),
        )

    to_apply = [
        smb.resources.JoinAuth(
            auth_id=shared_auth_id,
            auth=smb.resources.JoinAuthValues(
                username='testadmin',
                password='Passw0rd',
            ),
        ),
        smb.resources.JoinAuth(
            auth_id=own_auth_id,
            auth=smb.resources.JoinAuthValues(
                username='otheradmin',
                password='Passw0rd2',
            ),
        ),
    ]
    to_apply += [_ad_cluster(cid, shared_auth_id) for cid in shared_ids]
    to_apply += [_ad_cluster(cid, own_auth_id) for cid in own_ids]

    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()

    # clear cluster-info to detect which clusters get regenerated
    for cid in shared_ids + own_ids:
        thandler.public_store.remove((cid, 'cluster-info'))

    # modify the shared join auth and measure how long the apply takes
    t0 = time.monotonic()
    results = thandler.apply(
        [
            smb.resources.JoinAuth(
                auth_id=shared_auth_id,
                auth=smb.resources.JoinAuthValues(
                    username='testadmin',
                    password='NewPassw0rd!',
                ),
            ),
        ]
    )
    elapsed = time.monotonic() - t0

    assert results.success, results.to_simplified()
    # must complete quickly even when all 20 clusters are to be deserialized
    assert (
        elapsed < 1.0
    ), f'apply took {elapsed:.3f}s with {total_clusters} clusters'

    # only clusters referencing shared_auth_id must be regenerated
    for cid in shared_ids:
        assert 'cluster-info' in list(
            thandler.public_store.contents(cid)
        ), f'{cid} should have been regenerated'
    # clusters using own_auth_id must not be touched
    for cid in own_ids:
        assert 'cluster-info' not in list(
            thandler.public_store.contents(cid)
        ), f'{cid} should not have been touched'


def test_apply_remove_cluster(thandler):
    test_apply_full_cluster_create(thandler)
    assert ('clusters', 'mycluster1') in thandler.internal_store.data
    assert ('shares', 'mycluster1.archive') in thandler.internal_store.data
    assert ('shares', 'mycluster1.homedirs') in thandler.internal_store.data

    to_apply = [
        smb.resources.RemovedCluster(
            cluster_id='mycluster1',
        ),
        smb.resources.RemovedShare(
            cluster_id='mycluster1', share_id='archive'
        ),
        smb.resources.RemovedShare(
            cluster_id='mycluster1', share_id='homedirs'
        ),
    ]

    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert len(list(results)) == 3

    assert ('clusters', 'mycluster1') not in thandler.internal_store.data
    assert (
        'shares',
        'mycluster1.archive',
    ) not in thandler.internal_store.data
    assert (
        'shares',
        'mycluster1.homedirs',
    ) not in thandler.internal_store.data

    # verify that mycluster1 is gone from the public store
    assert 'mycluster1' not in thandler.public_store.namespaces()


def test_apply_remove_all_clusters(thandler):
    class FakeOrch:
        def __init__(self):
            self.deployed = set()

        def submit_smb_spec(self, spec):
            self.deployed.add(f'smb.{spec.service_id}')

        def remove_smb_service(self, service_name):
            assert service_name.startswith('smb.')
            self.deployed.remove(service_name)

    thandler._orch = FakeOrch()
    thandler._earmark_resolver = _FakeEarmarkResolver()
    test_apply_full_cluster_create(thandler)

    to_apply = [
        smb.resources.UsersAndGroups(
            users_groups_id='ug1',
            values=smb.resources.UserGroupSettings(
                users=[{"username": "foo"}],
                groups=[],
            ),
        ),
        _cluster(
            cluster_id='mycluster2',
            auth_mode=smb.enums.AuthMode.USER,
            user_group_settings=[
                smb.resources.UserGroupSource(
                    source_type=smb.resources.UserGroupSourceType.RESOURCE,
                    ref='ug1',
                ),
            ],
        ),
        _cluster(
            cluster_id='mycluster3',
            auth_mode=smb.enums.AuthMode.USER,
            user_group_settings=[
                smb.resources.UserGroupSource(
                    source_type=smb.resources.UserGroupSourceType.RESOURCE,
                    ref='ug1',
                ),
            ],
        ),
        smb.resources.Share(
            cluster_id='mycluster2',
            share_id='m2',
            cephfs=_cephfs(
                volume='imgvol',
                path='/',
            ),
        ),
        smb.resources.Share(
            cluster_id='mycluster3',
            share_id='m3',
            cephfs=_cephfs(
                volume='imgvol',
                path='/',
            ),
        ),
    ]

    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert ('clusters', 'mycluster1') in thandler.internal_store.data
    assert ('clusters', 'mycluster2') in thandler.internal_store.data
    assert ('clusters', 'mycluster3') in thandler.internal_store.data
    assert thandler._orch.deployed == {
        'smb.mycluster1',
        'smb.mycluster2',
        'smb.mycluster3',
    }

    to_apply = [
        smb.resources.RemovedCluster(
            cluster_id='mycluster1',
        ),
        smb.resources.RemovedShare(
            cluster_id='mycluster1', share_id='archive'
        ),
        smb.resources.RemovedShare(
            cluster_id='mycluster1', share_id='homedirs'
        ),
        smb.resources.RemovedCluster(
            cluster_id='mycluster2',
        ),
        smb.resources.RemovedShare(cluster_id='mycluster2', share_id='m2'),
        smb.resources.RemovedCluster(
            cluster_id='mycluster3',
        ),
        smb.resources.RemovedShare(cluster_id='mycluster3', share_id='m3'),
        smb.resources.UsersAndGroups(
            users_groups_id='ug1',
            intent=smb.enums.Intent.REMOVED,
        ),
    ]

    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    all_ns = thandler.public_store.namespaces()
    assert list(all_ns) == []
    assert thandler._orch.deployed == set()


def test_orchestration_continues_without_shares(thandler):
    class FakeOrch:
        def __init__(self):
            self.submitted = []

        def submit_smb_spec(self, spec):
            self.submitted.append(spec)

    thandler._orch = FakeOrch()
    thandler._earmark_resolver = _FakeEarmarkResolver()
    cluster = _cluster(
        cluster_id='foo',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='foo',
        share_id='s1',
        cephfs=_cephfs(volume='cephfs', path='/'),
    )
    results = thandler.apply([cluster, share])
    assert results.success, results.to_simplified()
    assert len(thandler._orch.submitted) == 1
    info = thandler.public_store['foo', 'cluster-info'].get()
    assert info['orch_submitted'] is True

    results = thandler.apply(
        [smb.resources.RemovedShare(cluster_id='foo', share_id='s1')]
    )
    assert results.success, results.to_simplified()
    assert len(thandler._orch.submitted) == 2

    # The service is still deployed; updates must reach it.
    updated = dataclasses.replace(cluster, custom_dns=['192.168.76.204'])
    results = thandler.apply([updated])
    assert results.success, results.to_simplified()
    assert len(thandler._orch.submitted) == 3
    assert thandler._orch.submitted[-1].custom_dns == ['192.168.76.204']
    info = thandler.public_store['foo', 'cluster-info'].get()
    assert info['orch_submitted'] is True


def test_all_resources(thandler):
    test_apply_add_second_cluster(thandler)
    rall = thandler.all_resources()
    assert len(rall) == 7
    assert rall[0].resource_type == 'ceph.smb.cluster'
    assert rall[1].resource_type == 'ceph.smb.share'
    assert rall[2].resource_type == 'ceph.smb.share'
    assert rall[3].resource_type == 'ceph.smb.cluster'
    assert rall[4].resource_type == 'ceph.smb.share'
    assert rall[5].resource_type == 'ceph.smb.join.auth'
    assert rall[6].resource_type == 'ceph.smb.join.auth'


@pytest.mark.parametrize(
    "params",
    [
        # by single type
        dict(
            requests=['ceph.smb.cluster'],
            check=[
                {
                    'resource_type': 'ceph.smb.cluster',
                    'cluster_id': 'mycluster1',
                },
                {
                    'resource_type': 'ceph.smb.cluster',
                    'cluster_id': 'coolcluster',
                },
            ],
        ),
        dict(
            requests=['ceph.smb.share'],
            check=[
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'homedirs',
                },
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'archive',
                },
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'coolcluster',
                    'share_id': 'images',
                },
            ],
        ),
        # by mixed type
        dict(
            requests=['ceph.smb.cluster', 'ceph.smb.share'],
            check=[
                {
                    'resource_type': 'ceph.smb.cluster',
                    'cluster_id': 'mycluster1',
                },
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'homedirs',
                },
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'archive',
                },
                {
                    'resource_type': 'ceph.smb.cluster',
                    'cluster_id': 'coolcluster',
                },
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'coolcluster',
                    'share_id': 'images',
                },
            ],
        ),
        dict(
            requests=['ceph.smb.join.auth', 'ceph.smb.share'],
            check=[
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'homedirs',
                },
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'archive',
                },
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'coolcluster',
                    'share_id': 'images',
                },
                {
                    'resource_type': 'ceph.smb.join.auth',
                    'auth_id': 'join1',
                },
                {
                    'resource_type': 'ceph.smb.join.auth',
                    'auth_id': 'coolcluster',
                },
            ],
        ),
        # cluster with id
        dict(
            requests=['ceph.smb.cluster.coolcluster'],
            check=[
                {
                    'resource_type': 'ceph.smb.cluster',
                    'cluster_id': 'coolcluster',
                },
            ],
        ),
        # share with cluster id
        dict(
            requests=['ceph.smb.share.mycluster1'],
            check=[
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'homedirs',
                },
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'archive',
                },
            ],
        ),
        # share with cluster id, share id
        dict(
            requests=['ceph.smb.share.mycluster1.archive'],
            check=[
                {
                    'resource_type': 'ceph.smb.share',
                    'cluster_id': 'mycluster1',
                    'share_id': 'archive',
                },
            ],
        ),
        # miss
        dict(requests=['ceph.smb.usersgroups'], check=[]),
        # (for coverage sake)
        dict(
            requests=['ceph.smb.usersgroups'],
            insert_ug=True,
            check=[
                {
                    'resource_type': 'ceph.smb.usersgroups',
                    'users_groups_id': 'ug1',
                },
            ],
        ),
    ],
)
def test_matching_resources(thandler, params):
    test_apply_add_second_cluster(thandler)
    if params.get('insert_ug'):
        ja = smb.resources.UsersAndGroups(
            users_groups_id='ug1',
            values=smb.resources.UserGroupSettings(
                users=[{"username": "foo"}],
                groups=[],
            ),
        )
        rg = thandler.apply([ja])
        assert rg.success

    rall = thandler.matching_resources(params['requests'])
    check = params['check']
    assert len(rall) == len(check)
    for idx, (resource, chk) in enumerate(zip(rall, check)):
        for k, v in chk.items():
            assert (
                getattr(resource, k) == v
            ), f"resource.{k} != {v}, result #{idx}"


@pytest.mark.parametrize(
    'txt',
    [
        'foo.bar.baz',
        'tic/tac/toe',
        '',
        'ceph.smb.cluster.funky.town.band',
    ],
)
def test_invalid_resource_match_strs(thandler, txt):
    with pytest.raises(ValueError):
        thandler.matching_resources([txt])


def test_apply_cluster_linked_auth(thandler):
    to_apply = [
        smb.resources.JoinAuth(
            auth_id='join1',
            auth=smb.resources.JoinAuthValues(
                username='testadmin',
                password='Passw0rd',
            ),
            linked_to_cluster='mycluster1',
        ),
        _cluster(
            cluster_id='mycluster1',
            auth_mode=smb.enums.AuthMode.ACTIVE_DIRECTORY,
            domain_settings=smb.resources.DomainSettings(
                realm='MYDOMAIN.EXAMPLE.ORG',
                join_sources=[
                    smb.resources.JoinSource(
                        source_type=smb.enums.JoinSourceType.RESOURCE,
                        ref='join1',
                    ),
                ],
            ),
            custom_dns=['192.168.76.204'],
        ),
        smb.resources.Share(
            cluster_id='mycluster1',
            share_id='homedirs',
            name='Home Directries',
            cephfs=_cephfs(
                volume='cephfs',
                subvolume='homedirs',
                path='/',
            ),
        ),
    ]
    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert len(list(results)) == 3
    assert ('clusters', 'mycluster1') in thandler.internal_store.data
    assert ('shares', 'mycluster1.homedirs') in thandler.internal_store.data
    assert ('join_auths', 'join1') in thandler.internal_store.data

    to_apply = [
        smb.resources.RemovedCluster(
            cluster_id='mycluster1',
        ),
        smb.resources.RemovedShare(
            cluster_id='mycluster1',
            share_id='homedirs',
        ),
    ]
    results = thandler.apply(to_apply)
    assert results.success, results.to_simplified()
    assert len(list(results)) == 2
    assert ('clusters', 'mycluster1') not in thandler.internal_store.data
    assert (
        'shares',
        'mycluster1.homedirs',
    ) not in thandler.internal_store.data
    assert ('join_auths', 'join1') not in thandler.internal_store.data


def test_apply_cluster_bad_linked_auth(thandler):
    to_apply = [
        smb.resources.JoinAuth(
            auth_id='join1',
            auth=smb.resources.JoinAuthValues(
                username='testadmin',
                password='Passw0rd',
            ),
            linked_to_cluster='mycluster2',
        ),
        _cluster(
            cluster_id='mycluster1',
            auth_mode=smb.enums.AuthMode.ACTIVE_DIRECTORY,
            domain_settings=smb.resources.DomainSettings(
                realm='MYDOMAIN.EXAMPLE.ORG',
                join_sources=[
                    smb.resources.JoinSource(
                        source_type=smb.enums.JoinSourceType.RESOURCE,
                        ref='join1',
                    ),
                ],
            ),
            custom_dns=['192.168.76.204'],
        ),
    ]
    results = thandler.apply(to_apply)
    assert not results.success
    rs = results.to_simplified()
    assert len(rs['results']) == 2
    assert rs['results'][0]['msg'] == 'linked_to_cluster id not valid'
    assert rs['results'][1]['msg'] == 'join auth linked to different cluster'


def test_apply_cluster_bad_linked_ug(thandler):
    to_apply = [
        smb.resources.UsersAndGroups(
            users_groups_id='ug1',
            values=smb.resources.UserGroupSettings(
                users=[{"username": "foo"}],
                groups=[],
            ),
            linked_to_cluster='mycluster2',
        ),
        _cluster(
            cluster_id='mycluster1',
            auth_mode=smb.enums.AuthMode.USER,
            user_group_settings=[
                smb.resources.UserGroupSource(
                    source_type=smb.resources.UserGroupSourceType.RESOURCE,
                    ref='ug1',
                ),
            ],
        ),
    ]
    results = thandler.apply(to_apply)
    assert not results.success
    rs = results.to_simplified()
    assert len(rs['results']) == 2
    assert rs['results'][0]['msg'] == 'linked_to_cluster id not valid'
    assert (
        rs['results'][1]['msg']
        == 'users and groups linked to different cluster'
    )


def test_apply_with_create_only(thandler):
    test_apply_full_cluster_create(thandler)

    to_apply = [
        _cluster(
            cluster_id='mycluster1',
            auth_mode=smb.enums.AuthMode.ACTIVE_DIRECTORY,
            domain_settings=smb.resources.DomainSettings(
                realm='MYDOMAIN.EXAMPLE.ORG',
                join_sources=[
                    smb.resources.JoinSource(
                        source_type=smb.enums.JoinSourceType.RESOURCE,
                        ref='join1',
                    ),
                ],
            ),
            custom_dns=['192.168.76.204'],
        ),
        smb.resources.Share(
            cluster_id='mycluster1',
            share_id='homedirs',
            name='Altered Home Directries',
            cephfs=_cephfs(
                volume='cephfs',
                subvolume='homedirs',
                path='/',
            ),
        ),
        smb.resources.Share(
            cluster_id='mycluster1',
            share_id='foodirs',
            name='Foo Directries',
            cephfs=_cephfs(
                volume='cephfs',
                subvolume='homedirs',
                path='/foo',
            ),
        ),
    ]
    results = thandler.apply(to_apply, create_only=True)
    assert not results.success
    rs = results.to_simplified()
    assert len(rs['results']) == 3
    assert (
        rs['results'][0]['msg']
        == 'a resource with the same ID already exists'
    )
    assert (
        rs['results'][1]['msg']
        == 'a resource with the same ID already exists'
    )

    # no changes to the store
    assert (
        'shares',
        'mycluster1.foodirs',
    ) not in thandler.internal_store.data
    assert ('shares', 'mycluster1.homedirs') in thandler.internal_store.data
    assert (
        thandler.internal_store.data[('shares', 'mycluster1.homedirs')][
            'name'
        ]
        == 'Home Directries'
    )

    # foodirs share is new, it can be applied separately
    to_apply = [
        smb.resources.Share(
            cluster_id='mycluster1',
            share_id='foodirs',
            name='Foo Directries',
            cephfs=_cephfs(
                volume='cephfs',
                subvolume='homedirs',
                path='/foo',
            ),
        ),
    ]
    results = thandler.apply(to_apply, create_only=True)
    assert results.success
    rs = results.to_simplified()
    assert len(rs['results']) == 1
    assert (
        'shares',
        'mycluster1.foodirs',
    ) in thandler.internal_store.data


def test_remove_in_use_cluster(thandler):
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'active-directory',
                'intent': 'present',
                'domain_settings': {
                    'realm': 'dom1.example.com',
                    'join_sources': [
                        {
                            'source_type': 'resource',
                            'ref': 'foo1',
                        }
                    ],
                },
            },
            'join_auths.foo1': {
                'resource_type': 'ceph.smb.join.auth',
                'auth_id': 'foo1',
                'intent': 'present',
                'auth': {
                    'username': 'testadmin',
                    'password': 'Passw0rd',
                },
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'Ess One',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    to_apply = [
        smb.resources.RemovedCluster(
            cluster_id='foo',
        ),
    ]
    results = thandler.apply(to_apply)
    rs = results.to_simplified()
    assert not results.success
    assert 'cluster in use' in rs['results'][0]['msg']


def test_remove_in_use_join_auth(thandler):
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'active-directory',
                'intent': 'present',
                'domain_settings': {
                    'realm': 'dom1.example.com',
                    'join_sources': [
                        {
                            'source_type': 'resource',
                            'ref': 'foo1',
                        }
                    ],
                },
            },
            'join_auths.foo1': {
                'resource_type': 'ceph.smb.join.auth',
                'auth_id': 'foo1',
                'intent': 'present',
                'auth': {
                    'username': 'testadmin',
                    'password': 'Passw0rd',
                },
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'Ess One',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    to_apply = [
        smb.resources.JoinAuth(
            auth_id='foo1',
            intent=smb.enums.Intent.REMOVED,
        ),
    ]
    results = thandler.apply(to_apply)
    rs = results.to_simplified()
    assert not results.success
    assert 'resource in use' in rs['results'][0]['msg']


def test_remove_in_use_ug(thandler):
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'user',
                'intent': 'present',
                'user_group_settings': [
                    {
                        'source_type': 'resource',
                        'ref': 'foo1',
                    }
                ],
            },
            'users_and_groups.foo1': {
                'resource_type': 'ceph.smb.usersgroups',
                'users_groups_id': 'foo1',
                'intent': 'present',
                'values': {
                    'users': [{"username": "foo"}],
                    'groups': [],
                },
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'Ess One',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    to_apply = [
        smb.resources.UsersAndGroups(
            users_groups_id='foo1',
            intent=smb.enums.Intent.REMOVED,
        ),
    ]
    results = thandler.apply(to_apply)
    rs = results.to_simplified()
    assert not results.success
    assert 'resource in use' in rs['results'][0]['msg']


@pytest.mark.parametrize(
    "params",
    [
        # no conflict
        {
            'to_apply': [
                smb.resources.Share(
                    cluster_id='c1',
                    share_id='zeta',
                    name='Zeta Zoom',
                    cephfs=_cephfs(
                        volume='cephfs',
                        path='/zeta',
                    ),
                ),
            ],
        },
        # no conflict, name used only in c1 not c2
        {
            'to_apply': [
                smb.resources.Share(
                    cluster_id='c2',
                    share_id='max',
                    name='Beta Max',
                    cephfs=_cephfs(
                        volume='cephfs',
                        path='/max',
                    ),
                ),
            ],
        },
        # conflict with share in store
        {
            'to_apply': [
                smb.resources.Share(
                    cluster_id='c1',
                    share_id='zalpha',
                    name='Alphabet Soup',
                    cephfs=_cephfs(
                        volume='cephfs',
                        path='/zalpha',
                    ),
                ),
            ],
            'error_msg': 'share name already in use',
            'conflicts': {'alpha'},
        },
        # conflict with new share
        {
            'to_apply': [
                smb.resources.Share(
                    cluster_id='c1',
                    share_id='epsilon',
                    name='Epsilon Eggs',
                    cephfs=_cephfs(
                        volume='cephfs',
                        path='/eggs',
                    ),
                ),
                smb.resources.Share(
                    cluster_id='c1',
                    share_id='eggs',
                    name='Epsilon Eggs',
                    cephfs=_cephfs(
                        volume='cephfs',
                        path='/eggs',
                    ),
                ),
            ],
            'error_msg': 'share name already in use',
            'conflicts': {'eggs'},
        },
        # remove share, resue old name
        {
            'to_apply': [
                smb.resources.RemovedShare(
                    cluster_id='c1',
                    share_id='beta',
                ),
                smb.resources.Share(
                    cluster_id='c1',
                    share_id='macks',
                    name='Beta Max',
                    cephfs=_cephfs(
                        volume='cephfs',
                        path='/macks',
                    ),
                ),
            ],
        },
    ],
)
def test_share_name_in_use(thandler, params):
    thandler.internal_store.overwrite(
        {
            'clusters.c1': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'c1',
                'auth_mode': 'user',
                'intent': 'present',
                'clustering': 'never',
                'user_group_settings': [
                    {
                        'source_type': 'resource',
                        'ref': 'foo1',
                    }
                ],
            },
            'clusters.c2': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'c2',
                'auth_mode': 'user',
                'intent': 'present',
                'clustering': 'never',
                'user_group_settings': [
                    {
                        'source_type': 'resource',
                        'ref': 'foo1',
                    }
                ],
            },
            'users_and_groups.foo1': {
                'resource_type': 'ceph.smb.usersgroups',
                'users_groups_id': 'foo1',
                'intent': 'present',
                'values': {
                    'users': [{"username": "foo"}],
                    'groups': [],
                },
            },
            'shares.c1.alpha': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'c1',
                'share_id': 'alpha',
                'intent': 'present',
                'name': 'Alphabet Soup',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/alpha',
                    'provider': 'samba-vfs',
                },
            },
            'shares.c1.beta': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'c1',
                'share_id': 'beta',
                'intent': 'present',
                'name': 'Beta Max',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/beta',
                    'provider': 'samba-vfs',
                },
            },
            'shares.c1.gamma': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'c1',
                'share_id': 'gamma',
                'intent': 'present',
                'name': 'Gamma Raise',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/gamma',
                    'provider': 'samba-vfs',
                },
            },
            'shares.c2.soup': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'c2',
                'share_id': 'soup',
                'intent': 'present',
                'name': 'Alphabet Soup',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/soup',
                    'provider': 'samba-vfs',
                },
            },
            'shares.c2.salad': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'c2',
                'share_id': 'salad',
                'intent': 'present',
                'name': 'Word Salad',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/salad',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    results = thandler.apply(params['to_apply'])
    rs = results.to_simplified()
    if not params.get('error_msg'):
        assert results.success
        return
    assert not results.success
    assert params['error_msg'] in rs['results'][0]['msg']
    assert rs['results'][0]['conflicting_share_id'] in params['conflicts']


def test_apply_share_with_qos(thandler):
    cluster = _cluster(
        cluster_id='qoscluster',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='qoscluster',
        share_id='qostest',
        name='QoS Test Share',
        cephfs=_cephfs(
            volume='cephfs',
            path='/',
            qos=smb.resources.QoSConfig(
                read_iops_limit=100,
                write_iops_limit=200,
                read_bw_limit="1048576",
                write_bw_limit="2097152",
                read_burst_mult=20,
                write_burst_mult=15,
            ),
        ),
    )
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify QoS settings were stored
    share_dict = thandler.internal_store.data[
        ('shares', 'qoscluster.qostest')
    ]
    assert share_dict['cephfs']['qos']['read_iops_limit'] == 100
    assert share_dict['cephfs']['qos']['write_iops_limit'] == 200
    assert share_dict['cephfs']['qos']['read_bw_limit'] == "1048576"
    assert share_dict['cephfs']['qos']['write_bw_limit'] == "2097152"
    assert share_dict['cephfs']['qos']['read_burst_mult'] == 20
    assert share_dict['cephfs']['qos']['write_burst_mult'] == 15


def test_generate_config_macos_compat(thandler):
    """Test that macOS compatibility adds fruit:nfs_aces = no to global config."""
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'user',
                'intent': 'present',
                'client_compat': 'macos',
                'user_group_settings': [
                    {
                        'source_type': 'empty',
                    }
                ],
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'MacShare',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    thandler._sync_clusters(['foo'])
    cfg = thandler.public_store['foo', 'config.smb'].get()
    assert cfg
    # Verify fruit:nfs_aces is set to 'no' in global options
    assert cfg['globals']['foo']['options']['fruit:nfs_aces'] == 'no'
    # Verify VFS modules include fruit and streams_xattr
    share_vfs = cfg['shares']['MacShare']['options']['vfs objects']
    assert 'fruit' in share_vfs
    assert 'streams_xattr' in share_vfs


def test_generate_config_default_compat(thandler):
    """Test that default compatibility does not add fruit:nfs_aces."""
    thandler.internal_store.overwrite(
        {
            'clusters.foo': {
                'resource_type': 'ceph.smb.cluster',
                'cluster_id': 'foo',
                'auth_mode': 'user',
                'intent': 'present',
                'client_compat': 'default',
                'user_group_settings': [
                    {
                        'source_type': 'empty',
                    }
                ],
            },
            'shares.foo.s1': {
                'resource_type': 'ceph.smb.share',
                'cluster_id': 'foo',
                'share_id': 's1',
                'intent': 'present',
                'name': 'DefaultShare',
                'readonly': False,
                'browseable': True,
                'cephfs': {
                    'volume': 'cephfs',
                    'path': '/',
                    'provider': 'samba-vfs',
                },
            },
        }
    )

    thandler._sync_clusters(['foo'])
    cfg = thandler.public_store['foo', 'config.smb'].get()
    assert cfg
    # Verify fruit:nfs_aces is NOT in global options
    assert 'fruit:nfs_aces' not in cfg['globals']['foo']['options']
    # Verify VFS modules do NOT include fruit and streams_xattr
    share_vfs = cfg['shares']['DefaultShare']['options']['vfs objects']
    assert 'fruit' not in share_vfs
    assert 'streams_xattr' not in share_vfs


@pytest.mark.parametrize(
    "params",
    [
        ({}, True),
        ({'shares.foo.s1': 'default'}, True),
        ({'clusters.foo': 'default'}, True),
        ({'shares.foo.s1': 'disabled'}, False),
        ({'clusters.foo': 'disabled'}, False),
        ({'clusters.foo': 'disabled', 'shares.foo.s1': 'default'}, True),
        ({'clusters.foo': 'disabled', 'shares.foo.s1': 'disabled'}, False),
        ({'clusters.foo': 'default', 'shares.foo.s1': 'default'}, True),
        ({'clusters.foo': 'default', 'shares.foo.s1': 'disabled'}, False),
    ],
)
def test_generate_config_acl_support(thandler, params):
    """Test combinations of the acl_support option for cluster and share."""
    customize, expect_xattr = params
    internal_config = {
        'clusters.foo': {
            'resource_type': 'ceph.smb.cluster',
            'cluster_id': 'foo',
            'auth_mode': 'user',
            'intent': 'present',
            'user_group_settings': [
                {
                    'source_type': 'empty',
                }
            ],
        },
        'shares.foo.s1': {
            'resource_type': 'ceph.smb.share',
            'cluster_id': 'foo',
            'share_id': 's1',
            'intent': 'present',
            'readonly': False,
            'browseable': True,
            'cephfs': {
                'volume': 'cephfs',
                'path': '/',
                'provider': 'samba-vfs',
            },
        },
    }
    for key, value in customize.items():
        sub = internal_config[key]
        if key.startswith('clusters.'):
            sd = sub.setdefault('share_defaults', {})
            sd['acl_support'] = value
        elif key.startswith('shares.'):
            sub['acl_support'] = value
        else:
            raise KeyError(key)

    thandler.internal_store.overwrite(internal_config)

    thandler._sync_clusters(['foo'])
    cfg = thandler.public_store['foo', 'config.smb'].get()
    assert cfg
    share_opts = cfg['shares']['s1']['options']
    if expect_xattr:
        assert 'acl_xattr' in share_opts['vfs objects']
        assert 'acl_xattr:security_acl_name' in share_opts
        assert share_opts['acl_xattr:security_acl_name'] == 'user.NTACL'
    else:
        assert 'acl_xattr' not in share_opts['vfs objects']
        assert 'acl_xattr:security_acl_name' not in share_opts


def test_acl_support_no_modify(thandler):
    internal_config = {
        'clusters.foo': {
            'resource_type': 'ceph.smb.cluster',
            'cluster_id': 'foo',
            'auth_mode': 'user',
            'intent': 'present',
            'user_group_settings': [
                {
                    'source_type': 'empty',
                }
            ],
        },
        'shares.foo.s1': {
            'resource_type': 'ceph.smb.share',
            'cluster_id': 'foo',
            'share_id': 's1',
            'intent': 'present',
            'readonly': False,
            'browseable': True,
            'cephfs': {
                'volume': 'cephfs',
                'path': '/',
                'provider': 'samba-vfs',
            },
        },
    }

    thandler.internal_store.overwrite(internal_config)
    share2 = smb.resources.Share(
        cluster_id='foo',
        share_id='s1',
        readonly=False,
        browseable=True,
        acl_support=smb.enums.ACLSupportPolicy.DISABLED,  # changed
        cephfs=_cephfs(
            volume='cephfs',
            provider=smb.enums.CephFSStorageProvider.SAMBA_VFS,
        ),
    )
    rg = thandler.apply([share2])
    assert not rg.success, rg.to_simplified()
    rs = rg.to_simplified()
    assert 'acl_support value may not be changed' in rs['results'][0]['msg']


def test_acl_support_no_modify_cluster(thandler):
    internal_config = {
        'clusters.foo': {
            'resource_type': 'ceph.smb.cluster',
            'cluster_id': 'foo',
            'auth_mode': 'user',
            'intent': 'present',
            'user_group_settings': [
                {
                    'source_type': 'empty',
                }
            ],
        },
        'shares.foo.s1': {
            'resource_type': 'ceph.smb.share',
            'cluster_id': 'foo',
            'share_id': 's1',
            'intent': 'present',
            'readonly': False,
            'browseable': True,
            'cephfs': {
                'volume': 'cephfs',
                'path': '/',
                'provider': 'samba-vfs',
            },
        },
    }

    thandler.internal_store.overwrite(internal_config)
    share2 = smb.resources.Cluster(
        cluster_id='foo',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
        share_defaults=smb.resources.ShareDefaults(
            acl_support=smb.enums.ACLSupportPolicy.DISABLED,  # changed
        ),
    )
    rg = thandler.apply([share2])
    assert not rg.success, rg.to_simplified()
    rs = rg.to_simplified()
    assert 'acl_support value may not be changed' in rs['results'][0]['msg']


def test_apply_does_not_log_secrets(thandler, caplog):
    from smb.tests.test_resources import _SECRET, _secret_samples

    r = smb.resources
    secret_types = (
        r.JoinAuth,
        r.UsersAndGroups,
        r.TLSCredential,
        r.RGWCredential,
        r.ExternalCephCluster,
    )
    samples = [v for k, v in _secret_samples().items() if k in secret_types]
    with caplog.at_level(logging.DEBUG, logger='smb'):
        rg = thandler.apply(samples)
    assert rg.success, rg.to_simplified()

    assert 'staging resource' in caplog.text
    assert 'saved resource' in caplog.text
    assert _SECRET not in caplog.text


def test_apply_keeps_secrets_out_of_sqlite():
    from smb.tests.test_resources import _SECRET, _secret_samples
    from smb.tests.test_sqlite_store import _mirroring_store

    r = smb.resources
    secret_types = (
        r.JoinAuth,
        r.UsersAndGroups,
        r.TLSCredential,
        r.RGWCredential,
        r.ExternalCephCluster,
    )
    samples = [v for k, v in _secret_samples().items() if k in secret_types]
    db_store, _ = _mirroring_store()
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=db_store,
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )
    rg = handler.apply(samples)
    assert rg.success, rg.to_simplified()

    keys = list(db_store)
    assert len(keys) == len(samples)
    for key in keys:
        raw = smb.sqlite_store.SqliteStore.get_object(db_store, key)
        assert _SECRET not in repr(raw), key


class _SubvolResolver(smb.handler._FakePathResolver):
    """Fake resolver where subvolumes can be 'deleted' after creation,
    like `ceph fs subvolume rm`.
    """

    def __init__(self):
        self.deleted = set()

    def resolve(self, volume, subvolumegroup, subvolume, path):
        if subvolume in self.deleted:
            raise smb.fs.CephFSSubvolumeResolutionError(
                f'subvolume {subvolume} does not exist',
                retcode=-errno.ENOENT,
            )
        return super().resolve(volume, subvolumegroup, subvolume, path)

    resolve_exists = resolve


@pytest.fixture
def stale_handler():
    resolver = _SubvolResolver()
    ext_store = smb.config_store.MemConfigStore()
    h = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        path_resolver=resolver,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )
    h.resolver = resolver  # test convenience
    return h


def _stale_setup(h):
    cluster = _cluster(
        cluster_id='smb2',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    rg = h.apply([cluster])
    assert rg.success, rg.to_simplified()
    share10 = smb.resources.Share(
        cluster_id='smb2',
        share_id='share10',
        cephfs=_cephfs(volume='mycephfs', subvolume='sv10', path='/'),
    )
    rg = h.apply([share10], create_only=True)
    assert rg.success, rg.to_simplified()
    h.resolver.deleted.add('sv10')  # subvolume removed behind our back
    return share10


def _public_shares(h):
    return h.public_store['smb2', 'config.smb'].get()['shares']


def _share11():
    return smb.resources.Share(
        cluster_id='smb2',
        share_id='share11',
        cephfs=_cephfs(volume='mycephfs', path='/'),
    )


def test_share_create_with_stale_share_publishes_new_share(stale_handler):
    h = stale_handler
    _stale_setup(h)
    share11 = _share11()
    rg = h.apply([share11], create_only=True)

    assert rg.success, rg.to_simplified()
    assert rg.one().src == share11
    # the new share is published, the stale one is left out
    assert 'share11' in _public_shares(h)
    assert 'share10' not in _public_shares(h)
    # the stale share is still known to the internal store
    assert ('shares', 'smb2.share10') in h.internal_store.data
    # the user is told about the stale share
    extra = rg.one().status['additional_results']
    assert len(extra) == 1
    assert extra[0]['success'] is False
    assert extra[0]['share_id'] == 'share10'
    assert extra[0]['cluster_id'] == 'smb2'
    assert extra[0]['subvolume_id'] == 'sv10'
    assert "Subvolume issue for cluster 'smb2' with share 'share10'" in (
        extra[0]['msg']
    )
    # reported as additional info only: the target itself succeeded
    assert rg.one().success
    assert not rg.one().warnings


def test_share_rm_with_stale_share_unpublishes_share(stale_handler):
    h = stale_handler
    _stale_setup(h)
    h.apply([_share11()], create_only=True)
    assert 'share11' in _public_shares(h)

    rm = smb.resources.RemovedShare(cluster_id='smb2', share_id='share11')
    rg = h.apply([rm])

    assert rg.success, rg.to_simplified()
    assert rg.one().src == rm
    assert ('shares', 'smb2.share11') not in h.internal_store.data
    assert 'share11' not in _public_shares(h)
    extra = rg.one().status['additional_results']
    assert [e['share_id'] for e in extra] == ['share10']


def test_stale_share_does_not_block_other_shares(stale_handler):
    h = stale_handler
    _stale_setup(h)
    h.apply([_share11()], create_only=True)
    # a later unrelated change still republishes the healthy shares
    share12 = smb.resources.Share(
        cluster_id='smb2',
        share_id='share12',
        cephfs=_cephfs(volume='mycephfs', path='/'),
    )
    rg = h.apply([share12], create_only=True)
    assert rg.success, rg.to_simplified()
    assert set(_public_shares(h)) == {'share11', 'share12'}


def test_apply_without_stale_share_has_no_additional_results(stale_handler):
    h = stale_handler
    _stale_setup(h)
    h.resolver.deleted.clear()
    rg = h.apply([_share11()], create_only=True)
    assert rg.success
    assert 'additional_results' not in (rg.one().status or {})
    assert set(_public_shares(h)) == {'share10', 'share11'}


def test_transient_resolution_error_does_not_unpublish_share(stale_handler):
    h = stale_handler
    _stale_setup(h)
    h.resolver.deleted.clear()
    h.apply([_share11()], create_only=True)
    assert set(_public_shares(h)) == {'share10', 'share11'}
    before = h.public_store['smb2', 'config.smb'].get()

    orig = h.resolver.resolve

    def _flaky(volume, subvolumegroup, subvolume, path):
        if subvolume == 'sv10':
            # e.g. mon timeout / EAGAIN: not proof that the subvolume is gone
            raise smb.fs.CephFSSubvolumeResolutionError(
                'mon busy', retcode=-errno.EAGAIN
            )
        return orig(volume, subvolumegroup, subvolume, path)

    h.resolver.resolve = _flaky
    share12 = smb.resources.Share(
        cluster_id='smb2',
        share_id='share12',
        cephfs=_cephfs(volume='mycephfs', path='/'),
    )
    # the sync aborts with a clean error instead of treating the share as
    # gone or raising a raw (quoted) KeyError
    rg = h.apply([share12], create_only=True)
    assert not rg.success
    res = rg.one()
    assert res.msg == (
        "share 'share10': unable to resolve subvolume: mon busy"
    )
    assert not res.msg.startswith("'")
    assert res.src == share12
    assert res.status['hint']['note']
    # live shares must not have been dropped from the public config
    assert h.public_store['smb2', 'config.smb'].get() == before
    # nothing external was written by the failed sync
    assert h.public_store['smb2', 'config.smb'].get() == before
    # the change itself was saved and is published by the next good sync
    assert ('shares', 'smb2.share12') in h.internal_store.data
    h.resolver.resolve = orig
    rg = h.apply([share12])
    assert rg.success, rg.to_simplified()
    assert set(_public_shares(h)) == {'share10', 'share11', 'share12'}


def test_stale_warning_reaches_user_for_non_cluster_result(stale_handler):
    h = stale_handler
    _stale_setup(h)
    ug = smb.resources.UsersAndGroups(
        users_groups_id='ug1',
        values=smb.resources.UserGroupSettings(
            users=[{'name': 'u1', 'password': 'pw'}],
            groups=[],
        ),
        linked_to_cluster='smb2',
    )
    rg = h.apply([ug])
    assert rg.success, rg.to_simplified()
    extra = rg.one().status['additional_results']
    assert [e['share_id'] for e in extra] == ['share10']


def test_share_create_with_missing_subvolume_is_clean_error(stale_handler):
    h = stale_handler
    _stale_setup(h)
    share13 = smb.resources.Share(
        cluster_id='smb2',
        share_id='share13',
        cephfs=_cephfs(volume='mycephfs', subvolume='sv10', path='/'),
    )
    rg = h.apply([share13], create_only=True)
    assert not rg.success
    msg = rg.one().msg
    assert 'unable to resolve subvolume' in msg
    assert 'sv10' in msg
    assert not msg.startswith("'")
    assert ('shares', 'smb2.share13') not in h.internal_store.data


def test_stale_report_not_attached_to_unrelated_cluster(stale_handler):
    h = stale_handler
    ug = smb.resources.UsersAndGroups(
        users_groups_id='ug1',
        values=smb.resources.UserGroupSettings(
            users=[{'name': 'u1', 'password': 'pw'}],
            groups=[],
        ),
        linked_to_cluster='smb2',
    )
    # smb2 references ug1, so changing ug1 re-syncs smb2
    smb2 = _cluster(
        cluster_id='smb2',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.RESOURCE,
                ref='ug1',
            ),
        ],
    )
    share10 = smb.resources.Share(
        cluster_id='smb2',
        share_id='share10',
        cephfs=_cephfs(volume='mycephfs', subvolume='sv10', path='/'),
    )
    rg = h.apply([smb2, ug, share10])
    assert rg.success, rg.to_simplified()
    h.resolver.deleted.add('sv10')

    other = _cluster(
        cluster_id='other1',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    ug2 = smb.resources.UsersAndGroups(
        users_groups_id='ug1',
        values=smb.resources.UserGroupSettings(
            users=[{'name': 'u2', 'password': 'pw'}],
            groups=[],
        ),
        linked_to_cluster='smb2',
    )
    # the unrelated cluster result comes first in the batch
    rg = h.apply([other, ug2])
    assert rg.success, rg.to_simplified()
    by_type = {type(r.src).__name__: r for r in rg.resources()}
    # the stale share belongs to smb2: report it on smb2's linked result
    # and never on the unrelated cluster's result
    assert 'additional_results' not in (by_type['Cluster'].status or {})
    extra = by_type['UsersAndGroups'].status['additional_results']
    assert [e['share_id'] for e in extra] == ['share10']
    assert extra[0]['cluster_id'] == 'smb2'


def test_missing_subvolume_during_case_sensitivity_check(stale_handler):
    h = stale_handler
    _stale_setup(h)

    # the subvolume vanishes between resolve_exists and the case
    # sensitivity lookup
    def _gone(volume, subvolumegroup, subvolume, path):
        raise smb.fs.CephFSSubvolumeResolutionError(
            'subvolume sv20 does not exist', retcode=-errno.ENOENT
        )

    h.resolver.resolve_case_sensitivity = _gone
    share20 = smb.resources.Share(
        cluster_id='smb2',
        share_id='share20',
        cephfs=_cephfs(volume='mycephfs', subvolume='sv20', path='/'),
    )
    rg = h.apply([share20], create_only=True)
    assert not rg.success
    msg = rg.one().msg
    assert msg == 'unable to resolve subvolume: subvolume sv20 does not exist'
    assert ('shares', 'smb2.share20') not in h.internal_store.data


def test_empty_resolution_reason_has_fallback():
    err = smb.fs.CephFSSubvolumeResolutionError('', retcode=-errno.ENOENT)
    assert err.reason == 'subvolume not found'
    err = smb.fs.CephFSSubvolumeResolutionError()
    assert err.reason == 'subvolume not found'
    assert not err.is_missing


def test_resolution_error_is_missing_only_for_enoent():
    cls = smb.fs.CephFSSubvolumeResolutionError
    assert cls('x', retcode=-errno.ENOENT).is_missing
    assert cls('x', retcode=errno.ENOENT).is_missing
    assert not cls('x', retcode=-errno.EAGAIN).is_missing
    assert not cls('x', retcode=-errno.EINVAL).is_missing
    assert not cls('x').is_missing


def test_stale_share_without_subvolume_omits_subvolume_id(stale_handler):
    h = stale_handler
    _stale_setup(h)
    share_nosv = smb.resources.Share(
        cluster_id='smb2',
        share_id='share30',
        cephfs=_cephfs(volume='mycephfs', path='/dir'),
    )
    h.apply([share_nosv], create_only=True)
    orig = h.resolver.resolve

    def _vol_gone(volume, subvolumegroup, subvolume, path):
        if not subvolume and path == '/dir':
            raise smb.fs.CephFSSubvolumeResolutionError(
                'volume mycephfs does not exist', retcode=-errno.ENOENT
            )
        return orig(volume, subvolumegroup, subvolume, path)

    h.resolver.resolve = _vol_gone
    rm = smb.resources.RemovedShare(cluster_id='smb2', share_id='share11')
    rg = h.apply([rm])
    assert rg.success, rg.to_simplified()
    extra = {e['share_id']: e for e in rg.one().status['additional_results']}
    assert set(extra) == {'share10', 'share30'}
    assert extra['share10']['subvolume_id'] == 'sv10'
    assert 'subvolume_id' not in extra['share30']


def test_stale_share_still_counts_for_persistent_handles(stale_handler):
    h = stale_handler
    cluster = _cluster(
        cluster_id='smb2',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share10 = smb.resources.Share(
        cluster_id='smb2',
        share_id='share10',
        cephfs=_cephfs(volume='mycephfs', subvolume='sv10', path='/'),
        availability=smb.resources.ShareAvailability(persistent_handles=True),
    )
    rg = h.apply([cluster, share10])
    assert rg.success, rg.to_simplified()
    h.resolver.deleted.add('sv10')

    share41 = smb.resources.Share(
        cluster_id='smb2',
        share_id='share41',
        cephfs=_cephfs(volume='mycephfs', path='/'),
    )
    rg = h.apply([share41], create_only=True)
    assert rg.success, rg.to_simplified()
    cfg = h.public_store['smb2', 'config.smb'].get()
    assert 'share10' not in cfg['shares']
    # a temporarily stale share must not flip the cluster-wide setting
    opts = cfg['globals']['smb2']['options']
    assert opts['persistent handles'] == 'yes'


def test_apply_unchanged_stale_share_succeeds(stale_handler):
    h = stale_handler
    share10 = _stale_setup(h)
    # re-apply the full spec: the stale share is unchanged, so it must not
    # fail the batch. A new share in the same batch is still created.
    rg = h.apply([share10, _share11()])
    assert rg.success, rg.to_simplified()
    assert 'share11' in _public_shares(h)
    assert 'share10' not in _public_shares(h)
    extra = [
        e
        for r in rg.resources()
        for e in (r.status or {}).get('additional_results', [])
    ]
    assert [e['share_id'] for e in extra] == ['share10']


def test_apply_changed_stale_share_is_rejected(stale_handler):
    h = stale_handler
    share10 = _stale_setup(h)
    changed = dataclasses.replace(share10, comment='changed')
    rg = h.apply([changed])
    assert not rg.success
    assert rg.one().msg.startswith('unable to resolve subvolume')


def test_apply_new_share_with_missing_subvolume_is_rejected(stale_handler):
    h = stale_handler
    share10 = _stale_setup(h)
    # same definition as the stale share but under a new id
    clone = dataclasses.replace(share10, share_id='share99', name='share99')
    rg = h.apply([clone])
    assert not rg.success
    assert rg.one().msg.startswith('unable to resolve subvolume')
    assert ('shares', 'smb2.share99') not in h.internal_store.data


def test_failed_config_generation_writes_nothing_external(stale_handler):
    h = stale_handler
    _stale_setup(h)
    h.resolver.deleted.clear()
    ug = smb.resources.UsersAndGroups(
        users_groups_id='ug1',
        values=smb.resources.UserGroupSettings(
            users=[{'name': 'u1', 'password': 'pw'}],
            groups=[],
        ),
        linked_to_cluster='smb2',
    )
    smb2 = _cluster(
        cluster_id='smb2',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.RESOURCE,
                ref='ug1',
            ),
        ],
    )
    assert h.apply([smb2, ug]).success
    keys_before = set(h.public_store)
    cfg_before = h.public_store['smb2', 'config.smb'].get()

    orig = h.resolver.resolve

    def _flaky(volume, subvolumegroup, subvolume, path):
        if subvolume == 'sv10':
            raise smb.fs.CephFSSubvolumeResolutionError(
                'mon busy', retcode=-errno.EAGAIN
            )
        return orig(volume, subvolumegroup, subvolume, path)

    h.resolver.resolve = _flaky
    ug2 = dataclasses.replace(
        ug,
        values=smb.resources.UserGroupSettings(
            users=[{'name': 'u2', 'password': 'pw'}], groups=[]
        ),
    )
    rg = h.apply([ug2])
    assert not rg.success
    # neither the public config nor any other external object was touched
    assert set(h.public_store) == keys_before
    assert h.public_store['smb2', 'config.smb'].get() == cfg_before


def test_apply_only_unchanged_stale_share_still_reports(stale_handler):
    h = stale_handler
    share10 = _stale_setup(h)
    rg = h.apply([share10])
    assert rg.success, rg.to_simplified()
    res = rg.one()
    assert res.status['state'] == smb.enums.State.PRESENT
    extra = res.status['additional_results']
    assert [e['share_id'] for e in extra] == ['share10']


def test_resolution_error_survives_copy_and_pickle():
    import copy
    import pickle

    err = smb.fs.CephFSSubvolumeResolutionError('gone', retcode=-errno.ENOENT)
    for dup in (copy.copy(err), pickle.loads(pickle.dumps(err))):
        assert dup.retcode == -errno.ENOENT
        assert dup.is_missing
        assert dup.reason == 'gone'
