"""Tests for reporting stale shares (shares whose subvolume no longer exists)
in the results of share create/rm and apply operations.

Every test keeps one stale CephFS share in the cluster. Operations on other
shares must still succeed and must report the stale share as an additional
result.
"""

import json

import pytest

import smb
import smb.handler

from .test_rgw_shares import _FakeToolExecer

CLUSTER_ID = 'stale1'


def _cluster(**kwargs):
    if 'clustering' not in kwargs:
        kwargs['clustering'] = smb.enums.SMBClustering.NEVER
    return smb.resources.Cluster(**kwargs)


def _cephfs_share(share_id, subvolume=''):
    return smb.resources.Share(
        cluster_id=CLUSTER_ID,
        share_id=share_id,
        cephfs=smb.resources.CephFSStorage(
            volume='cephfs', path='/', subvolume=subvolume
        ),
    )


def _rgw_share(share_id, bucket):
    return smb.resources.Share(
        cluster_id=CLUSTER_ID,
        share_id=share_id,
        rgw=smb.resources.RGWStorage(bucket=bucket, user_id='testuser'),
    )


@pytest.fixture
def tmodule():
    internal_store = smb.config_store.MemConfigStore()
    public_store = smb.config_store.MemConfigStore()
    priv_store = smb.config_store.MemConfigStore()
    mod = smb.module.Module(
        'smb',
        '',
        '',
        internal_store=internal_store,
        public_store=public_store,
        priv_store=priv_store,
        path_resolver=smb.handler._FakePathResolver(),
        authorizer=smb.handler._FakeAuthorizer(),
        update_orchestration=False,
        earmark_resolver=smb.handler._FakeEarmarkResolver(),
    )
    # the module is the tool execer used for RGW lookups
    mod.tool_exec = _FakeToolExecer().tool_exec
    return mod


@pytest.fixture
def stale_cluster(tmodule, monkeypatch):
    """A cluster holding a regular share, a share to be removed and a stale
    share. The stale share's subvolume is reported as missing from the point
    this fixture returns.
    """
    cluster = _cluster(
        cluster_id=CLUSTER_ID,
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    rg = tmodule._handler.apply(
        [
            cluster,
            _cephfs_share('keep'),
            _cephfs_share('victim'),
            _cephfs_share('stale', subvolume='gone'),
        ]
    )
    assert rg.success, rg.to_simplified()

    # the subvolume is confirmed missing when the config is generated.
    # only `resolve` is replaced, `resolve_exists` (used when checking
    # a share request) is left alone.
    resolver = tmodule._handler._path_resolver
    orig = resolver.resolve

    def resolve(vol, group, subvol, path):
        if subvol == 'gone':
            raise smb.fs.MissingSubvolumeError('no such subvolume')
        return orig(vol, group, subvol, path)

    monkeypatch.setattr(resolver, 'resolve', resolve)
    return tmodule


STALE_MSG = (
    f"Subvolume 'gone' does not exist for share 'stale' in cluster "
    f"'{CLUSTER_ID}'. This share references a subvolume that no longer "
    "exists. Please verify the share configuration and remove or update "
    "the share."
)


def _stale_entries(additional):
    """Return the stale share entries found in an additional_results list."""
    return [
        a
        for a in additional
        if a['resource'].get('share_id') == 'stale'
        and a.get('missing_subvolume') is True
        and a['success'] is False
        and a['msg'] == STALE_MSG
    ]


def _published_shares(tmodule):
    cfg = tmodule._public_store[CLUSTER_ID, 'config.smb'].get()
    return cfg['configs'][CLUSTER_ID]['shares']


def test_cephfs_share_create_and_rm_report_stale_share(stale_cluster):
    tmodule = stale_cluster

    # create a cephfs share
    res, body, _ = tmodule.share_create.command(
        cluster_id=CLUSTER_ID,
        share_id='fresh',
        cephfs_volume='cephfs',
        path='/fresh',
    )
    assert res == 0, body
    bdata = json.loads(body)
    assert bdata['success']
    assert bdata['state'] == 'created'
    assert bdata['resource']['share_id'] == 'fresh'
    assert len(_stale_entries(bdata['additional_results'])) == 1
    assert 'fresh' in _published_shares(tmodule)
    assert 'stale' not in _published_shares(tmodule)

    # remove a cephfs share
    res, body, _ = tmodule.share_rm.command(CLUSTER_ID, 'victim')
    assert res == 0, body
    bdata = json.loads(body)
    assert bdata['success']
    assert bdata['state'] == 'removed'
    assert bdata['resource']['share_id'] == 'victim'
    assert len(_stale_entries(bdata['additional_results'])) == 1
    assert 'victim' not in _published_shares(tmodule)

    # removing a share that is already absent changes nothing, but still
    # reports the stale share
    res, body, _ = tmodule.share_rm.command(CLUSTER_ID, 'victim')
    assert res == 0, body
    bdata = json.loads(body)
    assert bdata['success']
    assert bdata['state'] == 'not present'
    assert len(_stale_entries(bdata['additional_results'])) == 1


def test_rgw_share_create_and_rm_report_stale_share(stale_cluster):
    tmodule = stale_cluster

    # create an rgw share
    res, body, _ = tmodule.share_create_rgw.command(
        cluster_id=CLUSTER_ID,
        share_id='rgwshare',
        bucket='bucket1',
    )
    assert res == 0, body
    bdata = json.loads(body)
    assert bdata['success']
    assert bdata['state'] == 'created'
    assert bdata['resource']['share_id'] == 'rgwshare'
    assert len(_stale_entries(bdata['additional_results'])) == 1
    assert 'rgwshare' in _published_shares(tmodule)

    # remove the rgw share
    res, body, _ = tmodule.share_rm.command(CLUSTER_ID, 'rgwshare')
    assert res == 0, body
    bdata = json.loads(body)
    assert bdata['success']
    assert bdata['state'] == 'removed'
    assert bdata['resource']['share_id'] == 'rgwshare'
    assert len(_stale_entries(bdata['additional_results'])) == 1
    assert 'rgwshare' not in _published_shares(tmodule)

    # removing an rgw share that is already absent changes nothing, but
    # still reports the stale cephfs share
    res, body, _ = tmodule.share_rm.command(CLUSTER_ID, 'rgwshare')
    assert res == 0, body
    bdata = json.loads(body)
    assert bdata['success']
    assert bdata['state'] == 'not present'
    assert len(_stale_entries(bdata['additional_results'])) == 1


def test_apply_cephfs_shares_create_and_remove_report_stale_share(
    stale_cluster,
):
    tmodule = stale_cluster

    # one apply: create a new cephfs share and remove an existing one
    inbuf = json.dumps(
        [
            {
                'resource_type': 'ceph.smb.share',
                'cluster_id': CLUSTER_ID,
                'share_id': 'fresh',
                'intent': 'present',
                'cephfs': {'volume': 'cephfs', 'path': '/fresh'},
            },
            {
                'resource_type': 'ceph.smb.share',
                'cluster_id': CLUSTER_ID,
                'share_id': 'victim',
                'intent': 'removed',
            },
        ]
    )
    res, body, _ = tmodule.apply_resources.command(inbuf=inbuf)
    assert res == 0, body
    bdata = json.loads(body)
    assert bdata['success']

    # both requested shares are present in the output
    by_id = {r['resource']['share_id']: r for r in bdata['results']}
    assert set(by_id) == {'fresh', 'victim'}
    assert by_id['fresh']['state'] == 'created'
    assert by_id['fresh']['success']
    assert by_id['victim']['state'] == 'removed'
    assert by_id['victim']['success']

    # and so is the stale share, outside of the requested results
    assert len(_stale_entries(bdata['additional_results'])) == 1

    published = _published_shares(tmodule)
    assert 'fresh' in published
    assert 'victim' not in published
    assert 'stale' not in published


def test_apply_rgw_shares_create_and_remove_report_stale_share(
    stale_cluster,
):
    tmodule = stale_cluster

    # seed an rgw share that the apply below will remove
    res, body, _ = tmodule.share_create_rgw.command(
        cluster_id=CLUSTER_ID,
        share_id='rgwold',
        bucket='bucket-old',
    )
    assert res == 0, body
    assert 'rgwold' in _published_shares(tmodule)

    # one apply: create a new rgw share and remove the existing one
    inbuf = json.dumps(
        [
            {
                'resource_type': 'ceph.smb.share',
                'cluster_id': CLUSTER_ID,
                'share_id': 'rgwnew',
                'intent': 'present',
                'rgw': {'bucket': 'bucket-new', 'user_id': 'testuser'},
            },
            {
                'resource_type': 'ceph.smb.share',
                'cluster_id': CLUSTER_ID,
                'share_id': 'rgwold',
                'intent': 'removed',
            },
        ]
    )
    res, body, _ = tmodule.apply_resources.command(inbuf=inbuf)
    assert res == 0, body
    bdata = json.loads(body)
    assert bdata['success']

    # both requested shares are present in the output
    by_id = {r['resource']['share_id']: r for r in bdata['results']}
    assert set(by_id) == {'rgwnew', 'rgwold'}
    assert by_id['rgwnew']['state'] == 'created'
    assert by_id['rgwnew']['success']
    assert by_id['rgwold']['state'] == 'removed'
    assert by_id['rgwold']['success']

    # and so is the stale cephfs share, outside of the requested results
    assert len(_stale_entries(bdata['additional_results'])) == 1

    published = _published_shares(tmodule)
    assert 'rgwnew' in published
    assert 'rgwold' not in published
    assert 'stale' not in published
