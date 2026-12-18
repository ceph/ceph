from typing import Optional

import json

import pytest

import smb
import smb.external


class _FakeToolExecer:
    """Mock tool executor for testing RGW operations.

    Buckets are owned by 'testuser' unless overridden via the ``owners``
    mapping of bucket name to owner user id (or account id).  The
    ``accounts`` mapping of user id to account id makes ``user info``
    report an ``account_id`` for that user.
    """

    def __init__(self, owners: Optional[dict[str, str]] = None) -> None:
        self.owners: dict[str, str] = dict(owners or {})
        self.accounts: dict[str, str] = {}

    def tool_exec(self, cmd: list[str]) -> tuple[int, str, str]:
        """Mock tool_exec that returns success for RGW commands."""
        # Check if this is a radosgw-admin bucket stats command
        if 'radosgw-admin' in cmd and 'bucket' in cmd and 'stats' in cmd:
            # Return mock bucket stats with owner field
            bucket = cmd[cmd.index('--bucket') + 1]
            bucket_stats = json.dumps(
                {
                    'owner': self.owners.get(bucket, 'testuser'),
                    'bucket': bucket,
                    'usage': {},
                }
            )
            return (0, bucket_stats, '')
        # Check if this is a radosgw-admin user info command
        if 'radosgw-admin' in cmd and 'user' in cmd and 'info' in cmd:
            # Return mock user info with credentials
            info: dict = {
                'user_id': 'testuser',
                'keys': [
                    {
                        'access_key': 'AUTO_FETCHED_ACCESS_KEY',
                        'secret_key': 'AUTO_FETCHED_SECRET_KEY',
                    }
                ],
            }
            uid = cmd[cmd.index('--uid') + 1]
            if uid in self.accounts:
                info['account_id'] = self.accounts[uid]
            return (0, json.dumps(info), '')
        # Default response for other commands
        return (0, '{}', '')


class _InvalidUserFakeToolExecer:
    """Mock tool executor that simulates an invalid/non-existent user."""

    def tool_exec(self, cmd: list[str]) -> tuple[int, str, str]:
        """Mock tool_exec that returns failure for non-existent user."""
        # Check if this is a radosgw-admin bucket stats command
        if 'radosgw-admin' in cmd and 'bucket' in cmd and 'stats' in cmd:
            bucket_stats = json.dumps(
                {
                    'owner': 'nonexistent_user',
                    'bucket': 'my-bucket',
                    'usage': {},
                }
            )
            return (0, bucket_stats, '')
        # User info fails for invalid user
        if 'radosgw-admin' in cmd and 'user' in cmd and 'info' in cmd:
            return (1, '', 'ERROR: failed to get user info')
        return (0, '{}', '')


class _InvalidAccessKeyFakeToolExecer:
    """Mock tool executor that has mismatched credentials (invalid access key)."""

    def tool_exec(self, cmd: list[str]) -> tuple[int, str, str]:
        """Mock tool_exec with wrong access key."""
        if 'radosgw-admin' in cmd and 'bucket' in cmd and 'stats' in cmd:
            bucket_stats = json.dumps(
                {'owner': 'testuser', 'bucket': 'my-bucket', 'usage': {}}
            )
            return (0, bucket_stats, '')
        if 'radosgw-admin' in cmd and 'user' in cmd and 'info' in cmd:
            # Return user info but with different access key
            user_info = json.dumps(
                {
                    'user_id': 'testuser',
                    'keys': [
                        {
                            'access_key': 'DIFFERENT_ACCESS_KEY',
                            'secret_key': 'AUTO_FETCHED_SECRET_KEY',
                        }
                    ],
                }
            )
            return (0, user_info, '')
        return (0, '{}', '')


class _SuspendedUserFakeToolExecer:
    """Mock tool executor that returns a suspended user."""

    def tool_exec(self, cmd: list[str]) -> tuple[int, str, str]:
        """Mock tool_exec returning suspended user."""
        if 'radosgw-admin' in cmd and 'bucket' in cmd and 'stats' in cmd:
            bucket_stats = json.dumps(
                {
                    'owner': 'suspended_user',
                    'bucket': 'my-bucket',
                    'usage': {},
                }
            )
            return (0, bucket_stats, '')
        if 'radosgw-admin' in cmd and 'user' in cmd and 'info' in cmd:
            # Return user info with suspended flag set
            user_info = json.dumps(
                {
                    'user_id': 'suspended_user',
                    'suspended': 1,
                    'keys': [
                        {
                            'access_key': 'SUSPENDED_USER_ACCESS_KEY',
                            'secret_key': 'SUSPENDED_USER_SECRET_KEY',
                        }
                    ],
                }
            )
            return (0, user_info, '')
        return (0, '{}', '')


class _InactiveKeyFakeToolExecer:
    """Mock tool executor that returns user with inactive key."""

    def tool_exec(self, cmd: list[str]) -> tuple[int, str, str]:
        """Mock tool_exec returning user with inactive key."""
        if 'radosgw-admin' in cmd and 'bucket' in cmd and 'stats' in cmd:
            bucket_stats = json.dumps(
                {'owner': 'testuser', 'bucket': 'my-bucket', 'usage': {}}
            )
            return (0, bucket_stats, '')
        if 'radosgw-admin' in cmd and 'user' in cmd and 'info' in cmd:
            # Return user info with inactive key
            user_info = json.dumps(
                {
                    'user_id': 'testuser',
                    'keys': [
                        {
                            'access_key': 'INACTIVE_ACCESS_KEY',
                            'secret_key': 'INACTIVE_SECRET_KEY',
                            'active': False,
                        }
                    ],
                }
            )
            return (0, user_info, '')
        return (0, '{}', '')


def _cluster(**kwargs):
    """Helper to create cluster with default clustering setting."""
    if 'clustering' not in kwargs:
        kwargs['clustering'] = smb.enums.SMBClustering.NEVER
    return smb.resources.Cluster(**kwargs)


@pytest.fixture
def thandler():
    """Fixture for RGW tests with RGW-aware tool executor."""
    ext_store = smb.config_store.MemConfigStore()
    return smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )


def test_internal_apply_cluster_and_rgw_share(thandler):
    """Test creating a cluster with an RGW share."""
    cluster = _cluster(
        cluster_id='rgwtest',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
        share_defaults=smb.resources.ShareDefaults(
            availability=smb.resources.ShareAvailability(
                persistent_handles=True
            )
        ),
    )
    share = smb.resources.Share(
        cluster_id='rgwtest',
        share_id='rgwshare1',
        name='RGW Share One',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            user_id='testuser',
        ),
    )
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()
    assert ('clusters', 'rgwtest') in thandler.internal_store.data
    assert ('shares', 'rgwtest.rgwshare1') in thandler.internal_store.data
    # Check that credential was auto-created
    creds = [
        key
        for key in thandler.internal_store.data.keys()
        if key[0] == 'rgw_creds'
    ]
    assert len(creds) == 1

    shares = thandler.share_ids()
    assert len(shares) == 1
    assert ('rgwtest', 'rgwshare1') in shares

    # Verify share uses credential_ref pointing to the auto-created credential
    share_data = thandler.internal_store.data[('shares', 'rgwtest.rgwshare1')]
    assert 'availability' not in share_data
    cfg = thandler.public_store['rgwtest', 'config.smb'].get()
    assert (
        'continuous availability' not in cfg['shares'][share.name]['options']
    )
    assert cfg['globals']['rgwtest']['options']['persistent handles'] == 'yes'
    cred_ref = share_data['rgw']['credential_ref']
    assert ('rgw_creds', cred_ref) in thandler.internal_store.data
    assert (
        thandler.internal_store.data[('rgw_creds', cred_ref)]['user_id']
        == 'testuser'
    )


def test_apply_rgw_share_with_credentials(thandler):
    """Test applying an RGW share with full credentials."""
    cluster = _cluster(
        cluster_id='rgwcluster',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='rgwcluster',
        share_id='s3share',
        name='S3 Share',
        rgw=smb.resources.RGWStorage(
            bucket='test-bucket',
            user_id='rgwuser',
        ),
    )
    thandler._tool_execer.owners['test-bucket'] = 'rgwuser'
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify credential was auto-created with fetched credentials
    creds = {
        key[1]: val
        for key, val in thandler.internal_store.data.items()
        if key[0] == 'rgw_creds'
    }
    assert len(creds) == 1
    cred_dict = list(creds.values())[0]
    assert cred_dict['user_id'] == 'rgwuser'
    assert cred_dict['access_key_id'] == 'AUTO_FETCHED_ACCESS_KEY'
    assert cred_dict['secret_access_key'] == 'AUTO_FETCHED_SECRET_KEY'

    # Verify share uses credential_ref
    share_dict = thandler.internal_store.data[
        ('shares', 'rgwcluster.s3share')
    ]
    assert share_dict['rgw']['bucket'] == 'test-bucket'
    cred_ref = share_dict['rgw']['credential_ref']
    assert cred_ref in creds


def test_rgw_share_auto_fetch_credentials(thandler):
    """Test RGW share with auto-fetched credentials (bucket only provided)."""
    cluster = _cluster(
        cluster_id='autofetch',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='autofetch',
        share_id='autoshare',
        name='Auto Fetch Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
        ),
    )
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify credential was auto-created with fetched credentials
    creds = {
        key[1]: val
        for key, val in thandler.internal_store.data.items()
        if key[0] == 'rgw_creds'
    }
    assert len(creds) == 1
    cred_dict = list(creds.values())[0]
    assert cred_dict['user_id'] == 'testuser'
    assert cred_dict['access_key_id'] == 'AUTO_FETCHED_ACCESS_KEY'
    assert cred_dict['secret_access_key'] == 'AUTO_FETCHED_SECRET_KEY'

    # Verify share uses credential_ref
    share_dict = thandler.internal_store.data[
        ('shares', 'autofetch.autoshare')
    ]
    assert share_dict['rgw']['bucket'] == 'my-bucket'
    cred_ref = share_dict['rgw']['credential_ref']
    assert cred_ref in creds


def test_rgw_share_remove(thandler):
    """Test removing an RGW share."""
    # First create a cluster and RGW share
    cluster = _cluster(
        cluster_id='rgwtest',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='rgwtest',
        share_id='rgwshare1',
        name='RGW Share One',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            user_id='testuser',
        ),
    )
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Now remove the share
    rmshare = smb.resources.RemovedShare(
        cluster_id='rgwtest',
        share_id='rgwshare1',
    )
    rg = thandler.apply([rmshare])
    assert rg.success, rg.to_simplified()

    shares = thandler.share_ids()
    assert len(shares) == 0
    assert ('shares', 'rgwtest.rgwshare1') not in thandler.internal_store.data


def test_rgw_share_minimal_config(thandler):
    """Test RGW share with minimal configuration (bucket only)."""
    cluster = _cluster(
        cluster_id='minimalrgw',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='minimalrgw',
        share_id='minimal',
        name='Minimal RGW Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
        ),
    )
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify credential was auto-created with fetched credentials
    # Find the auto-created credential
    creds = [
        (key, val)
        for key, val in thandler.internal_store.data.items()
        if key[0] == 'rgw_creds'
    ]
    assert len(creds) == 1, f"Expected 1 credential, found {len(creds)}"
    cred_key, cred_dict = creds[0]
    assert cred_dict['user_id'] == 'testuser'
    assert cred_dict['access_key_id'] == 'AUTO_FETCHED_ACCESS_KEY'
    assert cred_dict['secret_access_key'] == 'AUTO_FETCHED_SECRET_KEY'

    # Verify share uses credential_ref (should match the auto-created credential)
    share_dict = thandler.internal_store.data[
        ('shares', 'minimalrgw.minimal')
    ]
    assert share_dict['rgw']['bucket'] == 'my-bucket'
    assert share_dict['rgw']['credential_ref'] == cred_key[1]


@pytest.mark.parametrize('readonly', [False, True])
def test_rgw_share_write_limitation_warning(thandler, readonly):
    """Test read-write RGW shares warn about write limitations."""
    cluster = _cluster(
        cluster_id='rgwwarn',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='rgwwarn',
        share_id='s1',
        name='RGW Warn Share',
        readonly=readonly,
        rgw=smb.resources.RGWStorage(bucket='my-bucket'),
    )
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()
    warnings = [
        w
        for result in rg.to_simplified()['results']
        for w in result.get('warnings', [])
        if 'RGW' in w and 'writing' in w
    ]
    if readonly:
        assert not warnings
    else:
        assert len(warnings) == 1
        assert 'Consider using read-only shares' in warnings[0]


def test_rgw_share_readonly_default_and_override():
    """RGW shares are read-only unless explicitly set otherwise."""
    rgw = smb.resources.RGWStorage(bucket='my-bucket')
    cephfs = smb.resources.CephFSStorage(volume='cephfs', path='/')

    share = smb.resources.Share(cluster_id='c', share_id='s', rgw=rgw)
    assert share.readonly is True

    share = smb.resources.Share(
        cluster_id='c', share_id='s', rgw=rgw, readonly=False
    )
    assert share.readonly is False

    share = smb.resources.Share(
        cluster_id='c', share_id='s', rgw=rgw, readonly=True
    )
    assert share.readonly is True

    # CephFS shares remain writable by default
    share = smb.resources.Share(cluster_id='c', share_id='s', cephfs=cephfs)
    assert share.readonly is False


def test_rgw_share_readonly_declarative():
    """Declarative (resource spec) RGW shares default to read-only."""
    base = {
        'resource_type': 'ceph.smb.share',
        'cluster_id': 'c',
        'share_id': 's',
        'rgw': {'bucket': 'my-bucket'},
    }
    (share,) = smb.resources.load([dict(base)])
    assert share.readonly is True

    (share,) = smb.resources.load([dict(base, readonly=False)])
    assert share.readonly is False

    (share,) = smb.resources.load([dict(base, readonly=True)])
    assert share.readonly is True


def test_multiple_rgw_shares_same_cluster(thandler):
    """Test creating multiple RGW shares in the same cluster."""
    cluster = _cluster(
        cluster_id='multirgw',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share1 = smb.resources.Share(
        cluster_id='multirgw',
        share_id='share1',
        name='RGW Share 1',
        rgw=smb.resources.RGWStorage(
            bucket='bucket1',
            user_id='user1',
        ),
    )
    share2 = smb.resources.Share(
        cluster_id='multirgw',
        share_id='share2',
        name='RGW Share 2',
        rgw=smb.resources.RGWStorage(
            bucket='bucket2',
            user_id='user2',
        ),
    )
    thandler._tool_execer.owners.update(bucket1='user1', bucket2='user2')
    rg = thandler.apply([cluster, share1, share2])
    assert rg.success, rg.to_simplified()

    shares = thandler.share_ids()
    assert len(shares) == 2
    assert ('multirgw', 'share1') in shares
    assert ('multirgw', 'share2') in shares

    # Verify credentials were auto-created for both users
    creds = {
        key[1]: val
        for key, val in thandler.internal_store.data.items()
        if key[0] == 'rgw_creds'
    }
    assert len(creds) == 2
    cred_user_ids = {cred['user_id'] for cred in creds.values()}
    assert 'user1' in cred_user_ids
    assert 'user2' in cred_user_ids

    # Verify both shares use credential_ref pointing to valid credentials
    share1_dict = thandler.internal_store.data[('shares', 'multirgw.share1')]
    share2_dict = thandler.internal_store.data[('shares', 'multirgw.share2')]
    assert share1_dict['rgw']['bucket'] == 'bucket1'
    assert share1_dict['rgw']['credential_ref'] in creds
    assert share2_dict['rgw']['bucket'] == 'bucket2'
    assert share2_dict['rgw']['credential_ref'] in creds


def test_rgw_credential_reuse_same_user(thandler):
    """Test that shares with same user_id reuse the same credential."""
    cluster = _cluster(
        cluster_id='reusetest',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share1 = smb.resources.Share(
        cluster_id='reusetest',
        share_id='share1',
        name='RGW Share 1',
        rgw=smb.resources.RGWStorage(
            bucket='bucket1',
            user_id='shareduser',
        ),
    )
    share2 = smb.resources.Share(
        cluster_id='reusetest',
        share_id='share2',
        name='RGW Share 2',
        rgw=smb.resources.RGWStorage(
            bucket='bucket2',
            user_id='shareduser',
        ),
    )
    thandler._tool_execer.owners.update(
        bucket1='shareduser', bucket2='shareduser'
    )
    rg = thandler.apply([cluster, share1, share2])
    assert rg.success, rg.to_simplified()

    # Verify ONE credential was created and reused by both shares
    # Hash-based credential IDs ensure same user gets same credential
    rgw_creds = [
        k for k in thandler.internal_store.data.keys() if k[0] == 'rgw_creds'
    ]
    assert len(rgw_creds) == 1

    # Verify both shares reference the same credential
    share1_dict = thandler.internal_store.data[('shares', 'reusetest.share1')]
    share2_dict = thandler.internal_store.data[('shares', 'reusetest.share2')]
    cred1_ref = share1_dict['rgw']['credential_ref']
    cred2_ref = share2_dict['rgw']['credential_ref']

    # Both shares should reference the same credential ID
    assert cred1_ref == cred2_ref
    assert ('rgw_creds', cred1_ref) in thandler.internal_store.data
    assert (
        thandler.internal_store.data[('rgw_creds', cred1_ref)]['user_id']
        == 'shareduser'
    )


def test_rgw_bucket_owned_by_different_user(thandler):
    """Test that a share fails when the bucket is owned by a different valid user."""
    from smb.rgw import validate_rgw_bucket

    # user1 and user2 are both valid RGW users, but bucket1 belongs to user1
    thandler._tool_execer.owners['bucket1'] = 'user1'

    # Direct validation: passes for the owner, raises for any other user
    validate_rgw_bucket(thandler._tool_execer, 'bucket1', 'user1')
    with pytest.raises(ValueError):
        validate_rgw_bucket(thandler._tool_execer, 'bucket1', 'user2')

    cluster = _cluster(
        cluster_id='ownermismatch',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    # Negative: user2 is not the owner of bucket1, so the share is rejected
    bad_share = smb.resources.Share(
        cluster_id='ownermismatch',
        share_id='badshare',
        name='RGW Bad Share',
        rgw=smb.resources.RGWStorage(bucket='bucket1', user_id='user2'),
    )
    rg = thandler.apply([cluster, bad_share])
    assert rg.success is False
    assert (
        'shares',
        'ownermismatch.badshare',
    ) not in thandler.internal_store.data

    # Positive control: same bucket with its real owner is accepted
    good_share = smb.resources.Share(
        cluster_id='ownermismatch',
        share_id='goodshare',
        name='RGW Good Share',
        rgw=smb.resources.RGWStorage(bucket='bucket1', user_id='user1'),
    )
    rg = thandler.apply([cluster, good_share])
    assert rg.success is True
    assert (
        'shares',
        'ownermismatch.goodshare',
    ) in thandler.internal_store.data


def test_rgw_bucket_owned_by_account(thandler):
    """Buckets created by account users are owned by the account id."""
    from smb.rgw import validate_rgw_bucket

    account = 'RGW33567154695143645'
    thandler._tool_execer.owners['acctbucket'] = account
    thandler._tool_execer.accounts.update(
        acctuser=account, otheruser='RGW00000000000000001'
    )

    # Member of the owning account is accepted; others are rejected
    validate_rgw_bucket(thandler._tool_execer, 'acctbucket', 'acctuser')
    with pytest.raises(ValueError):
        validate_rgw_bucket(thandler._tool_execer, 'acctbucket', 'otheruser')
    with pytest.raises(ValueError):
        validate_rgw_bucket(thandler._tool_execer, 'acctbucket', 'plainuser')

    cluster = _cluster(
        cluster_id='acctcluster',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    # Auto-created credential path
    share = smb.resources.Share(
        cluster_id='acctcluster',
        share_id='acctshare',
        name='RGW Account Share',
        rgw=smb.resources.RGWStorage(bucket='acctbucket', user_id='acctuser'),
    )
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Without user_id the owner is an account id, which is not a user
    nouser = smb.resources.Share(
        cluster_id='acctcluster',
        share_id='acctnouser',
        name='RGW Account No User',
        rgw=smb.resources.RGWStorage(bucket='acctbucket'),
    )
    rg = thandler.apply([cluster, nouser])
    assert rg.success is False
    assert 'provide a member user_id' in str(rg.to_simplified())

    # Explicit credential_ref path
    cred = smb.resources.RGWCredential(
        rgw_credential_id='acctcred',
        user_id='acctuser',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
    )
    share2 = smb.resources.Share(
        cluster_id='acctcluster',
        share_id='acctshare2',
        name='RGW Account Share 2',
        rgw=smb.resources.RGWStorage(
            bucket='acctbucket', credential_ref='acctcred'
        ),
    )
    rg = thandler.apply([cluster, cred, share2])
    assert rg.success, rg.to_simplified()


def test_rgw_bucket_owner_check_user_lookup_failure():
    """A failed user lookup is reported as such, not as an owner mismatch."""
    from smb.rgw import validate_rgw_bucket

    class _UserInfoFailsToolExecer(_FakeToolExecer):
        def tool_exec(self, cmd):
            if 'user' in cmd and 'info' in cmd:
                return (1, '', 'ERROR: could not fetch user info')
            return super().tool_exec(cmd)

    executor = _UserInfoFailsToolExecer()
    executor.owners['bucket1'] = 'user1'

    # Owner matches directly: no user lookup is needed, so it still passes
    validate_rgw_bucket(executor, 'bucket1', 'user1')

    # Owner differs: the account lookup fails and the error says so
    with pytest.raises(ValueError, match='could not be looked up') as exc:
        validate_rgw_bucket(executor, 'bucket1', 'user2')
    assert 'not by user' not in str(exc.value)


# ---- priv-store credential isolation tests ----
# These tests use SEPARATE public and private stores so each can be
# independently inspected.  The real credential values must
# only ever appear in the private store (via a config:merge stub), never in
# the public RADOS config.


@pytest.fixture
def split_handler():
    """Handler with separate public and private stores."""
    pub = smb.config_store.MemConfigStore()
    priv = smb.config_store.MemConfigStore()
    h = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=pub,
        priv_store=priv,
        tool_execer=_FakeToolExecer(),
    )
    return h, pub, priv


def _rgw_stubs(priv, cluster_id):
    """Return the contents of all the RGW credential stubs of a cluster."""
    return [
        priv[key].get()
        for key in smb.config_store.chunk_keys(
            priv, cluster_id, smb.external.RGW_CHUNKED_NAME
        )
    ]


def _rgw_cluster_and_share(cluster_id, share_id, share_name, **rgw_kwargs):
    cluster = _cluster(
        cluster_id=cluster_id,
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id=cluster_id,
        share_id=share_id,
        name=share_name,
        rgw=smb.resources.RGWStorage(**rgw_kwargs),
    )
    return cluster, share


def test_rgw_credentials_absent_from_public_config(split_handler):
    """Credential values must be empty strings in the public RADOS config."""
    h, pub, priv = split_handler
    cluster, share = _rgw_cluster_and_share(
        'c1',
        's1',
        'mybucket',
        bucket='mybucket',
        user_id='testuser',
    )
    rg = h.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify credential was auto-created
    creds = [
        key for key in h.internal_store.data.keys() if key[0] == 'rgw_creds'
    ]
    assert len(creds) == 1

    pub_cfg = pub['c1', 'config.smb'].get()
    opts = pub_cfg['shares']['mybucket']['options']
    assert opts['ceph_rgw:access_key'] == ''
    assert opts['ceph_rgw:secret_access_key'] == ''


def test_rgw_credential_stub_written_to_priv_store(split_handler):
    """Private store must hold config:merge stub with real credential values."""
    h, pub, priv = split_handler
    cluster, share = _rgw_cluster_and_share(
        'c1',
        's1',
        'mybucket',
        bucket='mybucket',
        user_id='testuser',
    )
    rg = h.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify credential was auto-created with fetched credentials
    creds = {
        key[1]: val
        for key, val in h.internal_store.data.items()
        if key[0] == 'rgw_creds'
    }
    assert len(creds) == 1
    cred_dict = list(creds.values())[0]
    assert cred_dict['access_key_id'] == 'AUTO_FETCHED_ACCESS_KEY'
    assert cred_dict['secret_access_key'] == 'AUTO_FETCHED_SECRET_KEY'

    # one credential, so one stub
    stubs = _rgw_stubs(priv, 'c1')
    assert len(stubs) == 1
    stub = stubs[0]
    assert stub['samba-container-config'] == 'v0'
    assert 'config:merge' in stub
    opts = stub['config:merge']['shares']['mybucket']['options']
    assert opts['ceph_rgw:access_key'] == 'AUTO_FETCHED_ACCESS_KEY'
    assert opts['ceph_rgw:secret_access_key'] == 'AUTO_FETCHED_SECRET_KEY'


def test_rgw_credential_stub_survives_last_share_removal(split_handler):
    """Deleting the last RGW share in a cluster must not prune the
    credential stubs from the private store. Their uris are part of the
    deployed daemons' configuration so they must not change, but the stubs
    must no longer hold the credentials of the removed share.
    """
    h, pub, priv = split_handler
    cluster, share = _rgw_cluster_and_share(
        'c1',
        's1',
        'mybucket',
        bucket='mybucket',
        user_id='testuser',
    )
    rg = h.apply([cluster, share])
    assert rg.success, rg.to_simplified()
    # Get all RGW chunk entries via Store protocol
    keys_before = []
    # Legacy entry (if present)
    try:
        if priv[smb.external.rgw_config_key('c1')].exists():
            keys_before.append(smb.external.rgw_config_key('c1'))
    except KeyError:
        pass
    keys_before.extend(
        smb.config_store.chunk_keys(priv, 'c1', smb.external.RGW_CHUNKED_NAME)
    )
    assert keys_before

    rmshare = smb.resources.RemovedShare(cluster_id='c1', share_id='s1')
    rg = h.apply([rmshare])
    assert rg.success, rg.to_simplified()

    # Verify same entries still exist
    keys_after = []
    try:
        if priv[smb.external.rgw_config_key('c1')].exists():
            keys_after.append(smb.external.rgw_config_key('c1'))
    except KeyError:
        pass
    keys_after.extend(
        smb.config_store.chunk_keys(priv, 'c1', smb.external.RGW_CHUNKED_NAME)
    )
    assert keys_after == keys_before
    for key in keys_before:
        stub = priv[key].get()
        assert stub['config:merge']['shares'] == {}
        assert 'AUTO_FETCHED' not in json.dumps(stub)


def test_rgw_legacy_stub_kept_and_emptied_without_rgw_shares(split_handler):
    """A legacy single-entry stub that may still be in use by deployed
    daemons is kept, emptied of credentials, once no RGW shares remain.
    """
    h, pub, priv = split_handler
    cluster, share = _rgw_cluster_and_share(
        'c1',
        's1',
        'mybucket',
        bucket='mybucket',
        user_id='testuser',
    )
    rg = h.apply([cluster, share])
    assert rg.success, rg.to_simplified()
    legacy = priv[smb.external.rgw_config_key('c1')]
    legacy.set(
        smb.external.rgw_stub(
            {'mybucket': {'options': {'ceph_rgw:access_key': 'OLD'}}}
        )
    )

    rmshare = smb.resources.RemovedShare(cluster_id='c1', share_id='s1')
    rg = h.apply([rmshare])
    assert rg.success, rg.to_simplified()

    assert legacy.exists()
    assert legacy.get()['config:merge']['shares'] == {}


def test_rgw_legacy_stub_kept_and_emptied_when_replaced_by_chunks(
    split_handler,
):
    """Deployed daemons may still list the legacy single-entry stub when
    the credentials move to numbered entries, so the legacy entry stays
    loadable, but with its stale credentials removed.
    """
    h, pub, priv = split_handler
    cluster, share = _rgw_cluster_and_share(
        'c1',
        's1',
        'mybucket',
        bucket='mybucket',
        user_id='testuser',
    )
    legacy = priv[smb.external.rgw_config_key('c1')]
    legacy.set(
        smb.external.rgw_stub(
            {'mybucket': {'options': {'ceph_rgw:access_key': 'OLD'}}}
        )
    )

    rg = h.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    assert legacy.exists()
    assert legacy.get()['config:merge']['shares'] == {}
    # the credentials are in the numbered entry, and both are handed out
    chunk = priv[
        smb.config_store.chunk_key('c1', smb.external.RGW_CHUNKED_NAME, 0)
    ].get()
    assert 'mybucket' in chunk['config:merge']['shares']
    # Verify entries via Store protocol
    keys = [smb.external.rgw_config_key('c1')] + smb.config_store.chunk_keys(
        priv, 'c1', smb.external.RGW_CHUNKED_NAME
    )
    assert keys == [
        smb.external.rgw_config_key('c1'),
        smb.config_store.chunk_key('c1', smb.external.RGW_CHUNKED_NAME, 0),
    ]


def test_rgw_unreadable_stub_is_replaced_not_fatal(
    split_handler, monkeypatch
):
    """A stub that can not be read, for example one edited by hand into
    invalid json, must not fail the update. It is replaced by an empty stub.
    """
    h, pub, priv = split_handler
    cluster, share = _rgw_cluster_and_share(
        'c1',
        's1',
        'mybucket',
        bucket='mybucket',
        user_id='testuser',
    )
    rg = h.apply([cluster, share])
    assert rg.success, rg.to_simplified()
    stray = smb.config_store.chunk_key('c1', smb.external.RGW_CHUNKED_NAME, 5)
    priv[stray].set(
        smb.external.rgw_stub(
            {'gone': {'options': {'ceph_rgw:access_key': 'STALE'}}}
        )
    )

    real_get = smb.config_store.MemConfigEntry.get

    def _get(self):
        if self.full_key == stray:
            raise ValueError('not json')
        return real_get(self)

    rmshare = smb.resources.RemovedShare(cluster_id='c1', share_id='s1')
    with monkeypatch.context() as mp:
        mp.setattr(smb.config_store.MemConfigEntry, 'get', _get)
        rg = h.apply([rmshare])
    assert rg.success, rg.to_simplified()

    assert priv[stray].get() == smb.external.rgw_stub({})


def test_no_priv_store_entry_for_non_rgw_cluster(split_handler):
    """A cluster with no RGW shares must not write a credential stub."""
    h, pub, priv = split_handler
    cluster = _cluster(
        cluster_id='cephfs1',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='cephfs1',
        share_id='fsshare',
        name='FS Share',
        cephfs=smb.resources.CephFSStorage(
            volume='cephfs',
            path='/',
        ),
    )
    rg = h.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify no RGW entries exist for non-RGW cluster
    assert not smb.config_store.chunk_keys(
        priv, 'cephfs1', smb.external.RGW_CHUNKED_NAME
    )
    try:
        assert not priv[smb.external.rgw_config_key('cephfs1')].exists()
    except KeyError:
        pass  # Expected if legacy entry doesn't exist


def test_multi_share_stub_covers_all_rgw_shares(split_handler):
    """Credential stub must contain entries for every RGW share."""
    h, pub, priv = split_handler
    cluster = _cluster(
        cluster_id='multi',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share1 = smb.resources.Share(
        cluster_id='multi',
        share_id='s1',
        name='bucket1',
        rgw=smb.resources.RGWStorage(
            bucket='bucket1',
            user_id='u1',
        ),
    )
    share2 = smb.resources.Share(
        cluster_id='multi',
        share_id='s2',
        name='bucket2',
        rgw=smb.resources.RGWStorage(
            bucket='bucket2',
            user_id='u2',
        ),
    )
    h._tool_execer.owners.update(bucket1='u1', bucket2='u2')
    rg = h.apply([cluster, share1, share2])
    assert rg.success, rg.to_simplified()

    # Verify credentials were auto-created for both users
    creds = {
        key[1]: val
        for key, val in h.internal_store.data.items()
        if key[0] == 'rgw_creds'
    }
    assert len(creds) == 2
    user_ids = {cred['user_id'] for cred in creds.values()}
    assert 'u1' in user_ids
    assert 'u2' in user_ids
    for cred in creds.values():
        assert cred['access_key_id'] == 'AUTO_FETCHED_ACCESS_KEY'
        assert cred['secret_access_key'] == 'AUTO_FETCHED_SECRET_KEY'

    # the shares use different credentials but fit one stub, so they share it
    stubs = _rgw_stubs(priv, 'multi')
    assert len(stubs) == 1
    merge_shares = stubs[0]['config:merge']['shares']
    assert set(merge_shares) == {'bucket1', 'bucket2'}
    b1opts = merge_shares['bucket1']['options']
    b2opts = merge_shares['bucket2']['options']
    assert b1opts['ceph_rgw:access_key'] == 'AUTO_FETCHED_ACCESS_KEY'
    assert b1opts['ceph_rgw:secret_access_key'] == 'AUTO_FETCHED_SECRET_KEY'
    assert b2opts['ceph_rgw:access_key'] == 'AUTO_FETCHED_ACCESS_KEY'
    assert b2opts['ceph_rgw:secret_access_key'] == 'AUTO_FETCHED_SECRET_KEY'


# ---- External Cluster RGW Share Tests ----


def test_external_cluster_rgw_only(thandler):
    """Test external cluster with RGW user only (no CephFS user)."""
    ext_cluster = smb.resources.ExternalCephCluster(
        external_ceph_cluster_id='exo-rgw',
        cluster=smb.resources.ExternalCephClusterValues(
            fsid='12345678-1234-1234-1234-123456789abc',
            mon_host='10.0.1.10:6789',
            rgw_user=smb.resources.CephUserKey(
                name='client.rgw.exo',
                key='AQExternalRGWKey==',
            ),
        ),
    )
    cluster = _cluster(
        cluster_id='exo-rgw',
        auth_mode=smb.enums.AuthMode.USER,
        external_ceph_cluster=smb.resources.ExternalCephClusterSource(
            ref='exo-rgw',
        ),
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    # Add RGW credential (required for external clusters)
    credential = smb.resources.RGWCredential(
        rgw_credential_id='exo-user',
        user_id='exo-user',
        access_key_id='EXTERNAL_ACCESS_KEY',
        secret_access_key='EXTERNAL_SECRET_KEY',
    )
    share = smb.resources.Share(
        cluster_id='exo-rgw',
        share_id='exo-bucket',
        name='External Bucket',
        rgw=smb.resources.RGWStorage(
            bucket='external-bucket',
            user_id='exo-user',
            credential_ref='exo-user',
        ),
    )

    rg = thandler.apply([ext_cluster, cluster, credential, share])
    assert rg.success, rg.to_simplified()

    # Verify external cluster was stored
    assert ('ext_ceph_clusters', 'exo-rgw') in thandler.internal_store.data
    ext_data = thandler.internal_store.data[('ext_ceph_clusters', 'exo-rgw')]
    assert (
        ext_data['cluster']['fsid'] == '12345678-1234-1234-1234-123456789abc'
    )
    assert ext_data['cluster']['rgw_user']['name'] == 'client.rgw.exo'
    assert 'cephfs_user' not in ext_data['cluster']

    # Verify share was created
    assert ('shares', 'exo-rgw.exo-bucket') in thandler.internal_store.data

    # Verify RGW credential was auto-created
    creds = [
        key
        for key in thandler.internal_store.data.keys()
        if key[0] == 'rgw_creds'
    ]
    assert len(creds) == 1
    cred_ref = creds[0][1]
    assert (
        thandler.internal_store.data[('rgw_creds', cred_ref)]['user_id']
        == 'exo-user'
    )


def test_external_cluster_mixed_users(thandler):
    """Test external cluster with both CephFS and RGW users."""
    ext_cluster = smb.resources.ExternalCephCluster(
        external_ceph_cluster_id='exo-mixed',
        cluster=smb.resources.ExternalCephClusterValues(
            fsid='12345678-1234-1234-1234-123456789abc',
            mon_host='10.0.1.10:6789',
            cephfs_user=smb.resources.CephUserKey(
                name='client.fs.exo',
                key='AQExternalFSKey==',
            ),
            rgw_user=smb.resources.CephUserKey(
                name='client.rgw.exo',
                key='AQExternalRGWKey==',
            ),
        ),
    )
    cluster = _cluster(
        cluster_id='exo-mixed',
        auth_mode=smb.enums.AuthMode.USER,
        external_ceph_cluster=smb.resources.ExternalCephClusterSource(
            ref='exo-mixed',
        ),
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    cephfs_share = smb.resources.Share(
        cluster_id='exo-mixed',
        share_id='fs-share',
        name='FS Share',
        cephfs=smb.resources.CephFSStorage(
            volume='cephfs',
            path='/data',
        ),
    )
    # Add RGW credential (required for external clusters)
    credential = smb.resources.RGWCredential(
        rgw_credential_id='mixed-user',
        user_id='mixed-user',
        access_key_id='EXTERNAL_ACCESS_KEY',
        secret_access_key='EXTERNAL_SECRET_KEY',
    )
    rgw_share = smb.resources.Share(
        cluster_id='exo-mixed',
        share_id='rgw-share',
        name='RGW Share',
        rgw=smb.resources.RGWStorage(
            bucket='mixed-bucket',
            user_id='mixed-user',
            credential_ref='mixed-user',
        ),
    )

    rg = thandler.apply(
        [ext_cluster, cluster, cephfs_share, credential, rgw_share]
    )
    assert rg.success, rg.to_simplified()

    # spec backup in the public store must not contain the keys
    backup = json.dumps(thandler.public_store['exo-mixed', 'spec.smb'].get())
    assert 'AQExternal' not in backup

    # Verify external cluster has both users
    ext_data = thandler.internal_store.data[
        ('ext_ceph_clusters', 'exo-mixed')
    ]
    assert ext_data['cluster']['cephfs_user']['name'] == 'client.fs.exo'
    assert ext_data['cluster']['rgw_user']['name'] == 'client.rgw.exo'

    # Verify both shares were created
    assert ('shares', 'exo-mixed.fs-share') in thandler.internal_store.data
    assert ('shares', 'exo-mixed.rgw-share') in thandler.internal_store.data

    # Verify RGW credential was auto-created
    creds = [
        key
        for key in thandler.internal_store.data.keys()
        if key[0] == 'rgw_creds'
    ]
    assert len(creds) == 1
    cred_ref = creds[0][1]
    assert (
        thandler.internal_store.data[('rgw_creds', cred_ref)]['user_id']
        == 'mixed-user'
    )


def test_external_cluster_multiple_rgw_shares(thandler):
    """Test multiple RGW shares on external cluster."""
    ext_cluster = smb.resources.ExternalCephCluster(
        external_ceph_cluster_id='exo-multi',
        cluster=smb.resources.ExternalCephClusterValues(
            fsid='12345678-1234-1234-1234-123456789abc',
            mon_host='10.0.1.10:6789',
            rgw_user=smb.resources.CephUserKey(
                name='client.rgw.exo',
                key='AQExternalRGWKey==',
            ),
        ),
    )
    cluster = _cluster(
        cluster_id='exo-multi',
        auth_mode=smb.enums.AuthMode.USER,
        external_ceph_cluster=smb.resources.ExternalCephClusterSource(
            ref='exo-multi',
        ),
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    # Add RGW credentials (required for external clusters)
    credential1 = smb.resources.RGWCredential(
        rgw_credential_id='exo-user-1',
        user_id='exo-user-1',
        access_key_id='EXTERNAL_ACCESS_KEY_1',
        secret_access_key='EXTERNAL_SECRET_KEY_1',
    )
    credential2 = smb.resources.RGWCredential(
        rgw_credential_id='exo-user-2',
        user_id='exo-user-2',
        access_key_id='EXTERNAL_ACCESS_KEY_2',
        secret_access_key='EXTERNAL_SECRET_KEY_2',
    )
    share1 = smb.resources.Share(
        cluster_id='exo-multi',
        share_id='bucket1',
        name='Bucket 1',
        rgw=smb.resources.RGWStorage(
            bucket='exo-bucket-1',
            user_id='exo-user-1',
            credential_ref='exo-user-1',
        ),
    )
    share2 = smb.resources.Share(
        cluster_id='exo-multi',
        share_id='bucket2',
        name='Bucket 2',
        rgw=smb.resources.RGWStorage(
            bucket='exo-bucket-2',
            user_id='exo-user-2',
            credential_ref='exo-user-2',
        ),
    )

    rg = thandler.apply(
        [ext_cluster, cluster, credential1, credential2, share1, share2]
    )
    assert rg.success, rg.to_simplified()

    # Verify both shares were created
    shares = thandler.share_ids()
    assert len(shares) == 2
    assert ('exo-multi', 'bucket1') in shares
    assert ('exo-multi', 'bucket2') in shares

    # Verify credentials were created for both users
    creds = {
        key[1]: val
        for key, val in thandler.internal_store.data.items()
        if key[0] == 'rgw_creds'
    }
    assert len(creds) == 2
    user_ids = {cred['user_id'] for cred in creds.values()}
    assert 'exo-user-1' in user_ids
    assert 'exo-user-2' in user_ids


def test_external_cluster_rgw_credential_isolation(split_handler):
    """Test RGW credentials on external cluster are properly isolated."""
    h, pub, priv = split_handler

    ext_cluster = smb.resources.ExternalCephCluster(
        external_ceph_cluster_id='exo-iso',
        cluster=smb.resources.ExternalCephClusterValues(
            fsid='12345678-1234-1234-1234-123456789abc',
            mon_host='10.0.1.10:6789',
            rgw_user=smb.resources.CephUserKey(
                name='client.rgw.exo',
                key='AQExternalRGWKey==',
            ),
        ),
    )
    cluster = _cluster(
        cluster_id='exo-iso',
        auth_mode=smb.enums.AuthMode.USER,
        external_ceph_cluster=smb.resources.ExternalCephClusterSource(
            ref='exo-iso',
        ),
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    # Add RGW credential (required for external clusters)
    credential = smb.resources.RGWCredential(
        rgw_credential_id='iso-user',
        user_id='iso-user',
        access_key_id='EXTERNAL_ACCESS_KEY',
        secret_access_key='EXTERNAL_SECRET_KEY',
    )
    share = smb.resources.Share(
        cluster_id='exo-iso',
        share_id='iso-bucket',
        name='Isolated Bucket',
        rgw=smb.resources.RGWStorage(
            bucket='iso-bucket',
            user_id='iso-user',
            credential_ref='iso-user',
        ),
    )

    rg = h.apply([ext_cluster, cluster, credential, share])
    assert rg.success, rg.to_simplified()

    # Verify credential was auto-created
    assert ('rgw_creds', 'iso-user') in h.internal_store.data

    # Verify public config has empty credential values
    pub_cfg = pub['exo-iso', 'config.smb'].get()
    opts = pub_cfg['shares']['Isolated Bucket']['options']
    assert opts['ceph_rgw:access_key'] == ''
    assert opts['ceph_rgw:secret_access_key'] == ''

    # Verify private store has real credential values
    stub = priv[
        smb.config_store.chunk_key(
            'exo-iso', smb.external.RGW_CHUNKED_NAME, 0
        )
    ].get()
    merge_opts = stub['config:merge']['shares']['Isolated Bucket']['options']
    assert merge_opts['ceph_rgw:access_key'] == 'EXTERNAL_ACCESS_KEY'
    assert merge_opts['ceph_rgw:secret_access_key'] == 'EXTERNAL_SECRET_KEY'


def test_external_cluster_rgw_share_removal(thandler):
    """Test removing RGW share from external cluster."""
    ext_cluster = smb.resources.ExternalCephCluster(
        external_ceph_cluster_id='exo-rm',
        cluster=smb.resources.ExternalCephClusterValues(
            fsid='12345678-1234-1234-1234-123456789abc',
            mon_host='10.0.1.10:6789',
            rgw_user=smb.resources.CephUserKey(
                name='client.rgw.exo',
                key='AQExternalRGWKey==',
            ),
        ),
    )
    cluster = _cluster(
        cluster_id='exo-rm',
        auth_mode=smb.enums.AuthMode.USER,
        external_ceph_cluster=smb.resources.ExternalCephClusterSource(
            ref='exo-rm',
        ),
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    # Add RGW credential (required for external clusters)
    credential = smb.resources.RGWCredential(
        rgw_credential_id='rm-user',
        user_id='rm-user',
        access_key_id='EXTERNAL_ACCESS_KEY',
        secret_access_key='EXTERNAL_SECRET_KEY',
    )
    share = smb.resources.Share(
        cluster_id='exo-rm',
        share_id='rm-bucket',
        name='Remove Bucket',
        rgw=smb.resources.RGWStorage(
            bucket='rm-bucket',
            user_id='rm-user',
            credential_ref='rm-user',
        ),
    )

    # Create the share
    rg = thandler.apply([ext_cluster, cluster, credential, share])
    assert rg.success, rg.to_simplified()

    # Verify external cluster and share were created
    assert ('ext_ceph_clusters', 'exo-rm') in thandler.internal_store.data
    assert ('shares', 'exo-rm.rm-bucket') in thandler.internal_store.data

    # Remove the share
    rmshare = smb.resources.RemovedShare(
        cluster_id='exo-rm',
        share_id='rm-bucket',
    )
    rg = thandler.apply([rmshare])
    assert rg.success, rg.to_simplified()

    # Verify share was removed
    shares = thandler.share_ids()
    assert ('exo-rm', 'rm-bucket') not in shares
    assert ('shares', 'exo-rm.rm-bucket') not in thandler.internal_store.data


def test_external_cluster_no_user_validation(thandler):
    """Test that external cluster requires at least one user."""
    # Try to create external cluster values without any users (should fail during validation)
    with pytest.raises(
        ValueError, match='At least one of cephfs_user or rgw_user'
    ):
        smb.resources.ExternalCephClusterValues(
            fsid='12345678-1234-1234-1234-123456789abc',
            mon_host='10.0.1.10:6789',
        )


def test_rgw_share_acl_configuration(thandler):
    """Test that RGW shares include proper ACL configuration."""
    cluster = _cluster(
        cluster_id='rgwacl',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    share = smb.resources.Share(
        cluster_id='rgwacl',
        share_id='aclshare',
        name='ACL Test Share',
        rgw=smb.resources.RGWStorage(
            bucket='acl-bucket',
            user_id='acluser',
        ),
    )
    thandler._tool_execer.owners['acl-bucket'] = 'acluser'
    rg = thandler.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify the share was created
    assert ('shares', 'rgwacl.aclshare') in thandler.internal_store.data

    # Sync to generate the configuration
    thandler._sync_clusters(['rgwacl'])

    # Verify ACL configuration in public store
    cfg = thandler.public_store['rgwacl', 'config.smb'].get()
    assert cfg
    assert 'shares' in cfg
    assert 'ACL Test Share' in cfg['shares']

    share_opts = cfg['shares']['ACL Test Share']['options']

    # Verify ACL-related VFS objects are present
    assert 'vfs objects' in share_opts
    assert share_opts['vfs objects'] == 'acl_xattr ceph_rgw'

    # Verify ACL xattr security name is configured
    assert 'acl_xattr:security_acl_name' in share_opts
    assert share_opts['acl_xattr:security_acl_name'] == 'user.NTACL'


# Tests for tenant-aware RGW operations
class _TenantAwareFakeToolExecer:
    """Mock tool executor that handles tenant-aware RGW operations."""

    def tool_exec(self, cmd: list[str]) -> tuple[int, str, str]:
        """Mock tool_exec supporting tenant-aware bucket and user operations."""
        # Check for bucket stats command
        if 'radosgw-admin' in cmd and 'bucket' in cmd and 'stats' in cmd:
            # Extract bucket name from command
            bucket_idx = (
                cmd.index('--bucket') + 1 if '--bucket' in cmd else -1
            )
            bucket_name = cmd[bucket_idx] if bucket_idx > 0 else 'my-bucket'

            # Handle tenant-aware bucket names (format: "tenant/bucket")
            if '/' in bucket_name:
                tenant, bucket = bucket_name.split('/', 1)
                owner = f"{tenant}$tenantuser"
            else:
                tenant = None
                bucket = bucket_name
                owner = 'testuser'

            bucket_stats = json.dumps(
                {'owner': owner, 'bucket': bucket, 'usage': {}}
            )
            return (0, bucket_stats, '')

        # Check for user info command
        if 'radosgw-admin' in cmd and 'user' in cmd and 'info' in cmd:
            # Extract user_id from command
            uid_idx = cmd.index('--uid') + 1 if '--uid' in cmd else -1
            user_id = cmd[uid_idx] if uid_idx > 0 else 'testuser'

            # For tenant-aware users, return credentials
            user_info = json.dumps(
                {
                    'user_id': user_id,
                    'keys': [
                        {
                            'access_key': f'TENANT_ACCESS_KEY_{user_id}',
                            'secret_key': f'TENANT_SECRET_KEY_{user_id}',
                        }
                    ],
                }
            )
            return (0, user_info, '')

        # Default response for other commands
        return (0, '{}', '')


def test_tenant_aware_rgw_share_creation(thandler):
    """Test creating RGW share with tenant-aware user_id (format: tenant$user)."""
    cluster = _cluster(
        cluster_id='tenantcluster',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    # Create share with tenant-aware user_id format
    share = smb.resources.Share(
        cluster_id='tenantcluster',
        share_id='tenantshare',
        name='Tenant Share',
        rgw=smb.resources.RGWStorage(
            bucket='tenant-bucket',
            user_id='mytenant$tenantuser',
        ),
    )

    # Use tenant-aware mock executor
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_TenantAwareFakeToolExecer(),
    )

    rg = handler.apply([cluster, share])
    assert rg.success, rg.to_simplified()

    # Verify share was created
    assert (
        'shares',
        'tenantcluster.tenantshare',
    ) in handler.internal_store.data
    share_dict = handler.internal_store.data[
        ('shares', 'tenantcluster.tenantshare')
    ]
    cred_ref = share_dict['rgw']['credential_ref']
    assert share_dict['rgw']['bucket'] == 'tenant-bucket'

    # Verify credential was created with tenant-aware user_id
    assert ('rgw_creds', cred_ref) in handler.internal_store.data
    cred_dict = handler.internal_store.data[('rgw_creds', cred_ref)]
    assert cred_dict['user_id'] == 'mytenant$tenantuser'


def test_tenant_user_extraction():
    """Test that tenant is properly extracted from user_id format."""
    from smb.rgw import _split_tenant_user_id

    # Test tenant$user format
    tenant, user = _split_tenant_user_id('mytenant$myuser')
    assert tenant == 'mytenant'
    assert user == 'myuser'

    # Test plain user format (no tenant)
    tenant, user = _split_tenant_user_id('plainuser')
    assert tenant is None
    assert user == 'plainuser'

    # Test empty string
    tenant, user = _split_tenant_user_id('')
    assert tenant is None
    assert user == ''


def test_tenant_aware_bucket_validation():
    """Test bucket validation with tenant-aware user_id."""
    from smb.rgw import validate_rgw_bucket

    executor = _TenantAwareFakeToolExecer()

    # Validate bucket with tenant-aware user_id (raises on failure)
    validate_rgw_bucket(
        executor, 'tenant-bucket', user_id='mytenant$tenantuser'
    )

    # Validate bucket with plain user_id
    validate_rgw_bucket(executor, 'my-bucket', user_id='testuser')

    # Validate bucket with an empty tenant prefix ("$user"): the owner is
    # reported without the "$", so it must still match
    validate_rgw_bucket(executor, 'my-bucket', user_id='$testuser')


def test_fetch_rgw_credentials_with_tenant():
    """Test fetching credentials for tenant-aware user."""
    from smb.rgw import fetch_rgw_credentials

    executor = _TenantAwareFakeToolExecer()

    # Fetch credentials with tenant-aware user_id
    user_id, access_key, secret_key = fetch_rgw_credentials(
        executor, 'tenant-bucket', user_id='mytenant$tenantuser'
    )

    # Verify user_id is returned in same format as input (with tenant prefix)
    assert user_id == 'mytenant$tenantuser'
    assert access_key == 'TENANT_ACCESS_KEY_tenantuser'
    assert secret_key == 'TENANT_SECRET_KEY_tenantuser'

    # Fetch credentials with plain user_id
    user_id, access_key, secret_key = fetch_rgw_credentials(
        executor, 'my-bucket', user_id='testuser'
    )

    # Verify user_id is returned in same format as input (without tenant)
    assert user_id == 'testuser'
    assert access_key == 'TENANT_ACCESS_KEY_testuser'
    assert secret_key == 'TENANT_SECRET_KEY_testuser'


def test_reject_bucket_with_slash_in_name():
    """Test that bucket names containing "/" are rejected as invalid."""
    from smb.rgw import fetch_rgw_credentials

    executor = _TenantAwareFakeToolExecer()

    # Test fetch_rgw_credentials rejects bucket with "/"
    with pytest.raises(ValueError) as exc_info:
        fetch_rgw_credentials(executor, 'tenantA/bkt1', user_id='testuser')
    error_msg = str(exc_info.value)
    assert 'tenantA/bkt1' in error_msg
    assert 'should not contain' in error_msg


def test_tenant_aware_bucket_with_slash_error():
    """Test error when bucket name includes tenant prefix (e.g., tenantA/bucket)."""
    # Create RGWStorage with invalid bucket name containing "/"
    rgw_storage = smb.resources.RGWStorage(
        bucket='tenantA/bucket',  # Invalid: tenant should not be in bucket name
        user_id='testuser',
    )

    # Validation should fail due to "/" in bucket name
    with pytest.raises(ValueError) as exc_info:
        rgw_storage.validate()
    error_msg = str(exc_info.value)
    assert 'tenantA/bucket' in error_msg
    assert 'should not contain' in error_msg


def test_tenant_option_with_user_id():
    """Test tenant-aware setup with proper tenant$user format in user_id."""
    from smb.rgw import fetch_rgw_credentials

    executor = _TenantAwareFakeToolExecer()

    # Test with tenant in user_id (correct format)
    user_id, access_key, secret_key = fetch_rgw_credentials(
        executor, 'my-bucket', user_id='prodtenant$produser'
    )

    # Should return user_id in same format as input
    assert user_id == 'prodtenant$produser'
    assert access_key == 'TENANT_ACCESS_KEY_produser'
    assert secret_key == 'TENANT_SECRET_KEY_produser'


def test_tenant_aware_share_creation_with_proper_format():
    """Test RGW share creation with correct tenant$user format (not in bucket name)."""
    # Correct: tenant in user_id, not in bucket name
    share = smb.resources.Share(
        cluster_id='tenantshare',
        share_id='s1',
        name='Tenant Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',  # Plain bucket name
            user_id='mytenant$myuser',  # Tenant in user_id
        ),
    )

    # This should validate successfully
    share.rgw.validate()

    # Verify the structure is correct
    assert share.rgw.bucket == 'my-bucket'
    assert share.rgw.user_id == 'mytenant$myuser'


def test_wrong_tenant_format_in_bucket_name():
    """Test various wrong bucket name formats with "/" character."""
    executor = _TenantAwareFakeToolExecer()

    # Test various invalid bucket formats
    invalid_buckets = [
        'tenantA/bkt1',
        'tenant/bucket',
        'prod/photos-bucket',
        'dev/my_bucket_name',
    ]

    # fetch_rgw_credentials should raise ValueError for buckets with "/"
    from smb.rgw import fetch_rgw_credentials

    for invalid_bucket in invalid_buckets:
        with pytest.raises(ValueError) as exc_info:
            fetch_rgw_credentials(
                executor, invalid_bucket, user_id='testuser'
            )
        error_msg = str(exc_info.value)
        assert invalid_bucket in error_msg
        assert 'should not contain' in error_msg


def test_rgw_credential_id_validation():
    """Test that RGW credential IDs now use standard ID format (no tenant$user)."""
    import smb.validation as validation

    # Test cases that should PASS (standard ID format)
    valid_cases = [
        "testuser",
        "tenant123user456",
        "ab",
        "tenant-name-user",
    ]

    for test_id in valid_cases:
        # Should not raise ValueError
        validation.check_id(test_id)

    # Test cases that should FAIL (including $ which is no longer allowed)
    invalid_cases = [
        "",
        "tenant$user",
        "tenant-name$user-name",
        "$tenant",
        "a" * 20,
    ]

    for test_id in invalid_cases:
        with pytest.raises(ValueError):
            validation.check_id(test_id)


def test_regular_id_still_rejects_dollar_sign():
    """Verify that regular IDs still reject $ character."""
    import smb.validation as validation

    # Regular IDs should NOT accept $
    with pytest.raises(ValueError):
        validation.check_id("tenant$user")

    # Regular IDs should accept normal format
    validation.check_id("testuser")  # Should not raise


class _TenantOnlyFakeToolExecer:
    """Mock executor where the bucket only exists under a tenant prefix.

    A plain (no-tenant) bucket stats lookup returns an error, simulating
    a real RGW deployment where the bucket belongs exclusively to a tenant.
    """

    def tool_exec(self, cmd: list[str]) -> tuple[int, str, str]:
        if 'radosgw-admin' in cmd and 'bucket' in cmd and 'stats' in cmd:
            bucket_idx = (
                cmd.index('--bucket') + 1 if '--bucket' in cmd else -1
            )
            bucket_name = cmd[bucket_idx] if bucket_idx > 0 else ''
            # Only succeed when bucket is looked up with tenant prefix
            if '/' in bucket_name:
                tenant, bucket = bucket_name.split('/', 1)
                owner = f"{tenant}$tenantuser"
                return (0, json.dumps({'owner': owner, 'bucket': bucket}), '')
            # Plain lookup fails — bucket does not exist without tenant
            return (1, '', f'bucket {bucket_name} not found')
        raise AssertionError(f"Unexpected command in mock: {cmd}")


def test_tenant_bucket_without_user_id_fails():
    """Test that omitting user_id for a tenant-only bucket raises ValueError."""
    from smb.rgw import fetch_rgw_credentials

    executor = _TenantOnlyFakeToolExecer()

    with pytest.raises(ValueError):
        fetch_rgw_credentials(executor, 'tenant-bucket', user_id='')


def test_rgw_share_with_invalid_user():
    """Test that RGW share creation fails when provided user does not exist."""
    # Use a custom handler with the invalid user executor
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_InvalidUserFakeToolExecer(),
    )

    cluster = _cluster(
        cluster_id='invaliduser',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )

    # Create credential with invalid user
    cred = smb.resources.RGWCredential(
        rgw_credential_id='invalid_cred_1',
        user_id='nonexistent_user',
        access_key_id='SOME_ACCESS_KEY',
        secret_access_key='SOME_SECRET_KEY',
        linked_to_cluster='invaliduser',
    )

    share = smb.resources.Share(
        cluster_id='invaliduser',
        share_id='invalidshare',
        name='Invalid User Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref='invalid_cred_1',
        ),
    )

    # Apply should fail because user does not exist
    rg = handler.apply([cluster, cred, share])
    assert not rg.success, 'Expected share creation to fail with invalid user'
    # Verify share was not created
    assert (
        'shares',
        'invaliduser.invalidshare',
    ) not in handler.internal_store.data


def test_rgw_share_with_invalid_access_key():
    """Test that RGW share creation fails when provided access key does not match."""
    # Use a custom handler with the mismatched key executor
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_InvalidAccessKeyFakeToolExecer(),
    )

    cluster = _cluster(
        cluster_id='invalidkey',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )

    # Create credential with wrong access key
    cred = smb.resources.RGWCredential(
        rgw_credential_id='mismatch_cred_1',
        user_id='testuser',
        access_key_id='WRONG_ACCESS_KEY',  # This doesn't match what the mock returns
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='invalidkey',
    )

    share = smb.resources.Share(
        cluster_id='invalidkey',
        share_id='mismatchshare',
        name='Mismatched Key Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref='mismatch_cred_1',
        ),
    )

    # Apply should fail because access key does not match
    rg = handler.apply([cluster, cred, share])
    assert (
        not rg.success
    ), 'Expected share creation to fail with mismatched access key'
    # Verify share was not created
    assert (
        'shares',
        'invalidkey.mismatchshare',
    ) not in handler.internal_store.data


def test_rgw_share_with_suspended_user():
    """Test that RGW share creation fails when user is suspended."""
    # Use a custom handler with the suspended user executor
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_SuspendedUserFakeToolExecer(),
    )

    cluster = _cluster(
        cluster_id='suspendeduser',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )

    # Create credential with suspended user
    cred = smb.resources.RGWCredential(
        rgw_credential_id='suspended_cred_1',
        user_id='suspended_user',
        access_key_id='SUSPENDED_USER_ACCESS_KEY',
        secret_access_key='SUSPENDED_USER_SECRET_KEY',
        linked_to_cluster='suspendeduser',
    )

    share = smb.resources.Share(
        cluster_id='suspendeduser',
        share_id='suspendedshare',
        name='Suspended User Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref='suspended_cred_1',
        ),
    )

    # Apply should fail because user is suspended
    rg = handler.apply([cluster, cred, share])
    assert (
        not rg.success
    ), 'Expected share creation to fail with suspended user'
    # Verify share was not created
    assert (
        'shares',
        'suspendeduser.suspendedshare',
    ) not in handler.internal_store.data


def test_rgw_share_with_inactive_key():
    """Test that RGW share creation fails when key is inactive."""
    # Use a custom handler with the inactive key executor
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_InactiveKeyFakeToolExecer(),
    )

    cluster = _cluster(
        cluster_id='inactivekey',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )

    # Create credential with inactive key
    cred = smb.resources.RGWCredential(
        rgw_credential_id='inactive_cred_1',
        user_id='testuser',
        access_key_id='INACTIVE_ACCESS_KEY',
        secret_access_key='INACTIVE_SECRET_KEY',
        linked_to_cluster='inactivekey',
    )

    share = smb.resources.Share(
        cluster_id='inactivekey',
        share_id='inactiveshare',
        name='Inactive Key Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref='inactive_cred_1',
        ),
    )

    # Apply should fail because key is inactive
    rg = handler.apply([cluster, cred, share])
    assert not rg.success, 'Expected share creation to fail with inactive key'
    # Verify share was not created
    assert (
        'shares',
        'inactivekey.inactiveshare',
    ) not in handler.internal_store.data


def test_credential_only_update_with_invalid_creds():
    """Test that updating just credentials (without share) still validates them.

    This tests the fix for the reviewer comment: "Updating an RGWCredential
    without reapplying its share bypasses this check, allowing invalid keys
    to be saved and potentially breaking existing shares."
    """
    # First phase: Create valid cluster, share, and credentials
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )

    cluster = _cluster(
        cluster_id='credupdate',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )

    # Create valid credential and share
    cred = smb.resources.RGWCredential(
        rgw_credential_id='valid-cred-1',
        user_id='testuser',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='credupdate',
    )

    share = smb.resources.Share(
        cluster_id='credupdate',
        share_id='credshare',
        name='Credential Update Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref='valid-cred-1',
        ),
    )

    # Apply initial resources - should succeed
    rg = handler.apply([cluster, cred, share])
    assert rg.success, 'Expected initial setup to succeed'
    assert ('shares', 'credupdate.credshare') in handler.internal_store.data

    # Second phase: Try to update credential to have suspended user
    # WITHOUT reapplying the share
    ext_store2 = smb.config_store.MemConfigStore()
    handler2 = smb.handler.ClusterConfigHandler(
        internal_store=handler.internal_store,  # Keep same internal store
        public_store=ext_store2,
        priv_store=ext_store2,
        mon_cmd_issuer=None,
        tool_execer=_SuspendedUserFakeToolExecer(),
    )

    # Update credential to use suspended user, but don't update the share
    updated_cred = smb.resources.RGWCredential(
        rgw_credential_id='valid-cred-1',
        user_id='suspended_user',
        access_key_id='SUSPENDED_USER_ACCESS_KEY',
        secret_access_key='SUSPENDED_USER_SECRET_KEY',
        linked_to_cluster='credupdate',
    )

    # Apply should fail - credential validation should catch suspended user
    # even though we're not touching the share
    rg2 = handler2.apply([updated_cred])
    assert (
        not rg2.success
    ), 'Expected credential-only update to fail with suspended user'


def test_credential_only_update_with_inactive_key():
    """Test that updating just credentials with inactive key is rejected.

    Similar to test_credential_only_update_with_invalid_creds but for
    inactive keys to ensure credential-only updates are fully validated.
    """
    # First phase: Create valid cluster, share, and credentials
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )

    cluster = _cluster(
        cluster_id='credupdate2',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )

    cred = smb.resources.RGWCredential(
        rgw_credential_id='valid-cred-2',
        user_id='testuser',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='credupdate2',
    )

    share = smb.resources.Share(
        cluster_id='credupdate2',
        share_id='credshare2',
        name='Credential Update Share 2',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref='valid-cred-2',
        ),
    )

    # Apply initial resources - should succeed
    rg = handler.apply([cluster, cred, share])
    assert rg.success, 'Expected initial setup to succeed'
    assert ('shares', 'credupdate2.credshare2') in handler.internal_store.data

    # Second phase: Try to update credential to have inactive key
    ext_store2 = smb.config_store.MemConfigStore()
    handler2 = smb.handler.ClusterConfigHandler(
        internal_store=handler.internal_store,
        public_store=ext_store2,
        priv_store=ext_store2,
        mon_cmd_issuer=None,
        tool_execer=_InactiveKeyFakeToolExecer(),
    )

    # Update credential to use inactive key
    updated_cred = smb.resources.RGWCredential(
        rgw_credential_id='valid-cred-2',
        user_id='testuser',
        access_key_id='INACTIVE_ACCESS_KEY',
        secret_access_key='INACTIVE_SECRET_KEY',
        linked_to_cluster='credupdate2',
    )

    # Apply should fail - credential validation should catch inactive key
    rg2 = handler2.apply([updated_cred])
    assert (
        not rg2.success
    ), 'Expected credential-only update to fail with inactive key'


def test_credential_only_update_with_valid_creds():
    """Test that updating credentials with valid credentials succeeds.

    Positive counterpart to the invalid-credential update tests — confirms
    that _check_rgw_credential_present does not block a legitimate update.
    """
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )

    cluster = _cluster(
        cluster_id='credupdate3',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )

    cred = smb.resources.RGWCredential(
        rgw_credential_id='valid-cred-3',
        user_id='testuser',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='credupdate3',
    )

    share = smb.resources.Share(
        cluster_id='credupdate3',
        share_id='credshare3',
        name='Credential Update Share 3',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref='valid-cred-3',
        ),
    )

    # Apply initial resources - should succeed
    rg = handler.apply([cluster, cred, share])
    assert rg.success, 'Expected initial setup to succeed'
    assert ('shares', 'credupdate3.credshare3') in handler.internal_store.data

    # Second phase: update credential with still-valid credentials
    ext_store2 = smb.config_store.MemConfigStore()
    handler2 = smb.handler.ClusterConfigHandler(
        internal_store=handler.internal_store,
        public_store=ext_store2,
        priv_store=ext_store2,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )

    updated_cred = smb.resources.RGWCredential(
        rgw_credential_id='valid-cred-3',
        user_id='testuser',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='credupdate3',
    )

    # Apply should succeed - credentials are still valid
    rg2 = handler2.apply([updated_cred])
    assert (
        rg2.success
    ), 'Expected credential-only update with valid creds to succeed'


def test_credential_update_to_non_owner_user_rejected(thandler):
    """Changing the user on a credential must re-check bucket ownership.

    The share was created while 'user1' owned the bucket.  Updating the
    credential (without re-staging the share) to 'user2' passes the key
    check, but user2 does not own the bucket, so it must be rejected.
    """
    thandler._tool_execer.owners['ownedbucket'] = 'user1'

    cluster = _cluster(
        cluster_id='credowner',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    cred = smb.resources.RGWCredential(
        rgw_credential_id='owner-cred',
        user_id='user1',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='credowner',
    )
    share = smb.resources.Share(
        cluster_id='credowner',
        share_id='ownershare',
        name='Credential Owner Share',
        rgw=smb.resources.RGWStorage(
            bucket='ownedbucket',
            credential_ref='owner-cred',
        ),
    )
    rg = thandler.apply([cluster, cred, share])
    assert rg.success, rg.to_simplified()

    # Credential switched to a user that does not own the bucket
    bad_cred = smb.resources.RGWCredential(
        rgw_credential_id='owner-cred',
        user_id='user2',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='credowner',
    )
    rg = thandler.apply([bad_cred])
    assert rg.success is False
    assert 'ownedbucket' in str(rg.to_simplified())

    # Same for a credential that is not linked to a cluster
    unlinked = smb.resources.RGWCredential(
        rgw_credential_id='owner-cred',
        user_id='user2',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
    )
    rg = thandler.apply([unlinked])
    assert rg.success is False

    # Switching to the account that owns the bucket is accepted
    thandler._tool_execer.accounts['user2'] = 'RGW33567154695143645'
    thandler._tool_execer.owners['ownedbucket'] = 'RGW33567154695143645'
    rg = thandler.apply([bad_cred])
    assert rg.success, rg.to_simplified()


def test_credential_update_same_user_skips_bucket_owner_check(thandler):
    """Re-applying a credential for the same user must not be blocked by a
    share whose bucket has since changed owner (e.g. during key rotation).
    """
    thandler._tool_execer.owners['rotbucket'] = 'user1'

    cluster = _cluster(
        cluster_id='credrotate',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    cred = smb.resources.RGWCredential(
        rgw_credential_id='rotate-cred',
        user_id='user1',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='credrotate',
    )
    share = smb.resources.Share(
        cluster_id='credrotate',
        share_id='rotshare',
        name='Credential Rotate Share',
        rgw=smb.resources.RGWStorage(
            bucket='rotbucket',
            credential_ref='rotate-cred',
        ),
    )
    rg = thandler.apply([cluster, cred, share])
    assert rg.success, rg.to_simplified()

    # The bucket is re-linked to another owner behind SMB's back
    thandler._tool_execer.owners['rotbucket'] = 'user2'

    # Same user, linked and unlinked: no ownership re-check
    rg = thandler.apply([cred])
    assert rg.success, rg.to_simplified()
    unlinked = smb.resources.RGWCredential(
        rgw_credential_id='rotate-cred',
        user_id='user1',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
    )
    rg = thandler.apply([unlinked])
    assert rg.success, rg.to_simplified()

    # Changing the user does trigger the check
    changed = smb.resources.RGWCredential(
        rgw_credential_id='rotate-cred',
        user_id='user3',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='credrotate',
    )
    rg = thandler.apply([changed])
    assert rg.success is False
    assert 'rotbucket' in str(rg.to_simplified())


def test_share_staged_with_stale_credential():
    """Test that a share staged against a pre-existing invalid credential is rejected.

    Covers the gap where a credential was stored in a previous transaction and
    has since become invalid (user suspended, key deactivated, etc.).
    Staging only the share — without re-staging the credential — must still
    validate the referenced credential against RGW.
    """
    # Phase 1: Create cluster and a valid credential (without a share)
    ext_store = smb.config_store.MemConfigStore()
    handler = smb.handler.ClusterConfigHandler(
        internal_store=smb.config_store.MemConfigStore(),
        public_store=ext_store,
        priv_store=ext_store,
        mon_cmd_issuer=None,
        tool_execer=_FakeToolExecer(),
    )

    cluster = _cluster(
        cluster_id='stalecred',
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )

    cred = smb.resources.RGWCredential(
        rgw_credential_id='stale-cred-1',
        user_id='testuser',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster='stalecred',
    )

    # Store cluster and credential — no share yet
    rg = handler.apply([cluster, cred])
    assert rg.success, 'Expected initial cluster+credential setup to succeed'
    assert ('clusters', 'stalecred') in handler.internal_store.data
    assert ('rgw_creds', 'stale-cred-1') in handler.internal_store.data

    # Phase 2: Credential has become invalid (user suspended) between transactions.
    # Stage only the share — the credential is NOT re-staged.
    # The share check must still validate the existing stored credential.
    ext_store2 = smb.config_store.MemConfigStore()
    handler2 = smb.handler.ClusterConfigHandler(
        internal_store=handler.internal_store,
        public_store=ext_store2,
        priv_store=ext_store2,
        mon_cmd_issuer=None,
        tool_execer=_SuspendedUserFakeToolExecer(),
    )

    share = smb.resources.Share(
        cluster_id='stalecred',
        share_id='staleshare',
        name='Stale Credential Share',
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref='stale-cred-1',
        ),
    )

    # Apply only the share — credential is pre-existing but now invalid
    rg2 = handler2.apply([share])
    assert (
        not rg2.success
    ), 'Expected share creation to fail when referenced credential is invalid'
    assert (
        'shares',
        'stalecred.staleshare',
    ) not in handler2.internal_store.data


# ---- multi-chunk credential stub tests ----


def test_chunk_rgw_shares_splits_by_size():
    """Every chunk fits the limit, no share is lost, and chunks are full."""
    shares = {
        f'share{i:03d}': {'options': {'k': 'v' * 20}} for i in range(50)
    }
    limit = 600
    # Test via module function (the generic interface)
    chunks = smb.config_store._split_data_by_serialized_size(
        shares, smb.external.rgw_stub, max_bytes=limit
    )

    assert len(chunks) > 1
    # every share exactly once, in the order given
    assert [name for chunk in chunks for name in chunk] == list(shares)
    # the size computed while packing matches a real serialization
    for chunk in chunks:
        stub = smb.external.rgw_stub(chunk)
        assert len(json.dumps(stub)) <= limit
    # no chunk is left short: the next share would not have fit
    for prev, nxt in zip(chunks, chunks[1:]):
        first = next(iter(nxt))
        grown = dict(prev, **{first: shares[first]})
        assert len(json.dumps(smb.external.rgw_stub(grown))) > limit


def test_chunk_rgw_shares_single_chunk_and_empty():
    assert (
        smb.config_store._split_data_by_serialized_size(
            {}, smb.external.rgw_stub, 64 * 1024
        )
        == []
    )
    shares = {'a': {'options': {}}, 'b': {'options': {}}}
    assert smb.config_store._split_data_by_serialized_size(
        shares, smb.external.rgw_stub, 64 * 1024
    ) == [shares]


def test_chunk_rgw_shares_oversized_share_gets_its_own_chunk():
    shares = {
        'a': {'options': {'k': 'v'}},
        'b': {'options': {'k': 'v' * 1000}},
        'c': {'options': {'k': 'v'}},
    }
    chunks = smb.config_store._split_data_by_serialized_size(
        shares, smb.external.rgw_stub, max_bytes=300
    )
    assert [list(chunk) for chunk in chunks] == [['a'], ['b'], ['c']]


def _chunked_rgw_resources(cluster_id, cred_id, count):
    """A cluster plus count shares that all use one RGW credential."""
    cluster = _cluster(
        cluster_id=cluster_id,
        auth_mode=smb.enums.AuthMode.USER,
        user_group_settings=[
            smb.resources.UserGroupSource(
                source_type=smb.resources.UserGroupSourceType.EMPTY,
            ),
        ],
    )
    cred = smb.resources.RGWCredential(
        rgw_credential_id=cred_id,
        user_id='testuser',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster=cluster_id,
    )
    shares = [
        smb.resources.Share(
            cluster_id=cluster_id,
            share_id=f'share{i:04d}',
            rgw=smb.resources.RGWStorage(
                bucket='my-bucket',
                credential_ref=cred_id,
            ),
        )
        for i in range(count)
    ]
    return cluster, cred, shares


def _stored_chunks(priv, cluster_id):
    """Return {key name: stub} for all stored RGW credential chunks."""
    return {
        key[1]: priv[key].get()
        for key in smb.config_store.chunk_keys(
            priv, cluster_id, smb.external.RGW_CHUNKED_NAME
        )
    }


def test_rgw_credential_stub_is_chunked_under_64kb(thandler):
    """Enough RGW shares to exceed the config-key entry limit are written
    as several entries that each fit the limit.
    """
    cluster, cred, shares = _chunked_rgw_resources('chunked', 'cred1', 1000)
    rg = thandler.apply([cluster, cred] + shares)
    assert rg.success, rg.to_simplified()

    chunks = _stored_chunks(thandler.priv_store, 'chunked')
    # numbered consecutively and more than one
    assert len(chunks) > 1
    assert set(chunks) == {f'rgw.{i}.json' for i in range(len(chunks))}

    seen = []
    for name, stub in chunks.items():
        assert (
            len(json.dumps(stub)) <= smb.config_store.MON_MAX_ENTRY_SIZE
        ), name
        assert stub['samba-container-config'] == 'v0'
        for share, conf in stub['config:merge']['shares'].items():
            seen.append(share)
            assert conf['options'] == {
                'ceph_rgw:access_key': 'AUTO_FETCHED_ACCESS_KEY',
                'ceph_rgw:secret_access_key': 'AUTO_FETCHED_SECRET_KEY',
            }
    # each share is in exactly one chunk, none are missing
    assert len(seen) == len(set(seen)) == 1000
    assert set(seen) == {s.name for s in shares}
    # all chunks are handed to the daemons
    keys = set(
        smb.config_store.chunk_keys(
            thandler.priv_store, 'chunked', smb.external.RGW_CHUNKED_NAME
        )
    )
    expected = {('chunked', name) for name in chunks}
    assert keys == expected


def test_rgw_credential_chunks_shrink_and_are_emptied(thandler):
    """Removing shares empties the surplus chunks but does not remove them,
    as deployed daemons keep listing their uris until they are redeployed.
    Removing the last share empties the remaining chunk too, so no stale
    credentials are left behind.
    """
    cluster, cred, shares = _chunked_rgw_resources('shrink', 'cred1', 1000)
    rg = thandler.apply([cluster, cred] + shares)
    assert rg.success, rg.to_simplified()
    before = _stored_chunks(thandler.priv_store, 'shrink')
    assert len(before) > 1

    # keep only a few shares so that a single chunk is enough
    removed = [
        smb.resources.RemovedShare(cluster_id='shrink', share_id=s.share_id)
        for s in shares[10:]
    ]
    rg = thandler.apply(removed)
    assert rg.success, rg.to_simplified()
    after = _stored_chunks(thandler.priv_store, 'shrink')
    # no entry that was listed before has gone away
    assert set(after) == set(before)
    assert set(after['rgw.0.json']['config:merge']['shares']) == {
        s.name for s in shares[:10]
    }
    for name, stub in after.items():
        if name != 'rgw.0.json':
            assert stub['config:merge']['shares'] == {}, name
            assert 'AUTO_FETCHED' not in json.dumps(stub), name

    # remove the rest
    removed = [
        smb.resources.RemovedShare(cluster_id='shrink', share_id=s.share_id)
        for s in shares[:10]
    ]
    rg = thandler.apply(removed)
    assert rg.success, rg.to_simplified()
    last = _stored_chunks(thandler.priv_store, 'shrink')
    assert set(last) == set(after)
    assert last['rgw.0.json']['config:merge']['shares'] == {}
    assert 'AUTO_FETCHED' not in json.dumps(last)


def test_rgw_chunks_shrink_then_grow_again_reuses_emptied_entries(thandler):
    """Entries emptied by a shrink are filled again when the shares come
    back, so the set of entries only ever grows, and a larger cluster than
    before adds new entries after the existing ones.
    """
    cluster, cred, allshares = _chunked_rgw_resources('regrow', 'cred1', 2000)
    shares, extra = allshares[:1000], allshares[1000:]
    rg = thandler.apply([cluster, cred] + shares)
    assert rg.success, rg.to_simplified()
    full = _stored_chunks(thandler.priv_store, 'regrow')
    assert len(full) > 1

    # shrink to a single entry: the others are kept but empty
    rg = thandler.apply(
        [
            smb.resources.RemovedShare(
                cluster_id='regrow', share_id=s.share_id
            )
            for s in shares[10:]
        ]
    )
    assert rg.success, rg.to_simplified()
    shrunk = _stored_chunks(thandler.priv_store, 'regrow')
    assert set(shrunk) == set(full)
    emptied = [n for n in shrunk if n != 'rgw.0.json']
    assert emptied
    assert all(shrunk[n]['config:merge']['shares'] == {} for n in emptied)

    # the same shares come back: same entries, same contents as before
    rg = thandler.apply(shares[10:])
    assert rg.success, rg.to_simplified()
    assert _stored_chunks(thandler.priv_store, 'regrow') == full

    # applying again changes nothing
    rg = thandler.apply(shares[10:])
    assert rg.success, rg.to_simplified()
    assert _stored_chunks(thandler.priv_store, 'regrow') == full

    # more shares than ever before add entries and keep the existing ones
    rg = thandler.apply(extra)
    assert rg.success, rg.to_simplified()
    grown = _stored_chunks(thandler.priv_store, 'regrow')
    assert set(full) < set(grown)
    assert set(grown) == {f'rgw.{i}.json' for i in range(len(grown))}
    seen = [
        s for stub in grown.values() for s in stub['config:merge']['shares']
    ]
    assert len(seen) == len(set(seen)) == 2000
    for name, stub in grown.items():
        assert (
            len(json.dumps(stub)) <= smb.config_store.MON_MAX_ENTRY_SIZE
        ), name


def test_rgw_all_chunks_kept_and_emptied_without_rgw_shares(thandler):
    """Removing every share of a multi-chunk credential in one step keeps
    the identical set of stub entries, all empty.
    """
    cluster, cred, shares = _chunked_rgw_resources('emptied', 'cred1', 1000)
    rg = thandler.apply([cluster, cred] + shares)
    assert rg.success, rg.to_simplified()
    before = set(
        smb.config_store.chunk_keys(
            thandler.priv_store, 'emptied', smb.external.RGW_CHUNKED_NAME
        )
    )
    assert len(before) > 1

    removed = [
        smb.resources.RemovedShare(cluster_id='emptied', share_id=s.share_id)
        for s in shares
    ]
    rg = thandler.apply(removed)
    assert rg.success, rg.to_simplified()
    after = set(
        smb.config_store.chunk_keys(
            thandler.priv_store, 'emptied', smb.external.RGW_CHUNKED_NAME
        )
    )
    assert after == before
    for key in after:
        stub = thandler.priv_store[key].get()
        assert stub['config:merge']['shares'] == {}
        assert 'AUTO_FETCHED' not in json.dumps(stub)


def _second_credential_share(cluster_id, cred_id, share_id):
    cred = smb.resources.RGWCredential(
        rgw_credential_id=cred_id,
        user_id='testuser',
        access_key_id='AUTO_FETCHED_ACCESS_KEY',
        secret_access_key='AUTO_FETCHED_SECRET_KEY',
        linked_to_cluster=cluster_id,
    )
    share = smb.resources.Share(
        cluster_id=cluster_id,
        share_id=share_id,
        rgw=smb.resources.RGWStorage(
            bucket='my-bucket',
            credential_ref=cred_id,
        ),
    )
    return cred, share


def test_rgw_shares_with_different_credentials_share_one_entry(thandler):
    """Shares using different credentials are packed into the same entry
    while there is room, and removing one credential's shares leaves the
    shares of the other.
    """
    cluster, cred1, shares1 = _chunked_rgw_resources('twocred', 'cred1', 3)
    cred2, other = _second_credential_share('twocred', 'cred2', 'other')
    rg = thandler.apply([cluster, cred1, cred2] + shares1 + [other])
    assert rg.success, rg.to_simplified()

    chunks = _stored_chunks(thandler.priv_store, 'twocred')
    assert set(chunks) == {'rgw.0.json'}
    assert set(chunks['rgw.0.json']['config:merge']['shares']) == {
        s.name for s in shares1
    } | {'other'}

    removed = [
        smb.resources.RemovedShare(cluster_id='twocred', share_id=s.share_id)
        for s in shares1
    ]
    rg = thandler.apply(removed)
    assert rg.success, rg.to_simplified()
    chunks = _stored_chunks(thandler.priv_store, 'twocred')
    assert set(chunks) == {'rgw.0.json'}
    assert set(chunks['rgw.0.json']['config:merge']['shares']) == {'other'}


def test_rgw_chunks_are_packed_across_credentials(thandler):
    """Many shares with alternating credentials still fill every entry but
    the last, rather than using at least one entry per credential.
    """
    cluster, cred1, shares1 = _chunked_rgw_resources('packed', 'cred1', 600)
    cred2, _ = _second_credential_share('packed', 'cred2', 'unused')
    shares2 = [
        smb.resources.Share(
            cluster_id='packed',
            share_id=f'zshare{i:04d}',
            rgw=smb.resources.RGWStorage(
                bucket='my-bucket',
                credential_ref='cred2',
            ),
        )
        for i in range(600)
    ]
    rg = thandler.apply([cluster, cred1, cred2] + shares1 + shares2)
    assert rg.success, rg.to_simplified()

    chunks = _stored_chunks(thandler.priv_store, 'packed')
    assert len(chunks) > 1
    limit = smb.config_store.MON_MAX_ENTRY_SIZE
    names = [f'rgw.{i}.json' for i in range(len(chunks))]
    assert list(chunks) == names
    sizes = [len(json.dumps(chunks[n])) for n in names]
    assert all(size <= limit for size in sizes)
    # every entry but the last is within one share's size of the limit
    assert all(size > limit - 200 for size in sizes[:-1])
    seen = [s for n in names for s in chunks[n]['config:merge']['shares']]
    assert len(seen) == len(set(seen)) == 1200


def test_rgw_shares_ordered_by_name_across_credentials(thandler):
    """Shares are packed in name order whatever credential they use, so the
    same shares always end up in the same entries.
    """
    cluster, cred_b, shares_b = _chunked_rgw_resources('ordered', 'credb', 2)
    cred_a, _ = _second_credential_share('ordered', 'creda', 'unused')
    shares_a = [
        smb.resources.Share(
            cluster_id='ordered',
            share_id=f'zshare{i}',
            rgw=smb.resources.RGWStorage(
                bucket='my-bucket',
                credential_ref='creda',
            ),
        )
        for i in range(2)
    ]
    rg = thandler.apply([cluster, cred_a, cred_b] + shares_b + shares_a)
    assert rg.success, rg.to_simplified()

    chunks = _stored_chunks(thandler.priv_store, 'ordered')
    assert list(chunks['rgw.0.json']['config:merge']['shares']) == [
        'share0000',
        'share0001',
        'zshare0',
        'zshare1',
    ]
