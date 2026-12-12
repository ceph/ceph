import base64
import errno
import json
import threading
import uuid
from types import SimpleNamespace

import pytest

from tests import mock  # noqa: F401 -- sets up ceph module mocks

from mirroring.fs import snapshot_mirror
from mirroring.fs.snapshot_mirror import FSSnapshotMirror
from mirroring.fs.utils import AuthMode
from mirroring.tests.fakes import FakeIoctx

LOCAL_FSID = '11111111-1111-1111-1111-111111111111'
REMOTE_FSID = '22222222-2222-2222-2222-222222222222'
OTHER_FSID = '33333333-3333-3333-3333-333333333333'
MON_HOST = 'v2:10.0.0.1:3300'
KEY = 'AQBfakeKeyForUnitTestsOnly=='
SITE = 'site-remote'
BAD_NAME_UUID = '0f6d5e0a-6a1c-4c55-9a43-3c1c9d0b3a11'


class FakeMgr:
    """mon commands and config-key store of one cluster"""
    def __init__(self, fsid, entities=None):
        self.rados = mock.MagicMock()
        self.rados.get_fsid.return_value = fsid
        self.rados.conf_get.return_value = MON_HOST
        self.entities = dict(entities or {})  # entity name -> caps
        self.config_key = {}
        self.commands = []

    def mon_command(self, cmd):
        self.commands.append(cmd)
        prefix = cmd['prefix']
        if prefix == 'config-key set':
            self.config_key[cmd['key']] = cmd['val']
        elif prefix == 'config-key rm':
            self.config_key.pop(cmd['key'], None)
        elif prefix == 'config-key get':
            if cmd['key'] not in self.config_key:
                return -errno.ENOENT, '', 'no such key'
            return 0, self.config_key[cmd['key']], ''
        elif prefix == 'fs authorize':
            self.entities[cmd['entity']] = {'mds': 'allow rwps fsname=c', 'mon': 'allow r fsname=c',
                                            'osd': 'allow rw tag cephfs data=c'}
        elif prefix == 'auth get':
            if cmd['entity'] not in self.entities:
                return -errno.ENOENT, '', 'entity does not exist'
            return 0, json.dumps([{'entity': cmd['entity'], 'key': KEY,
                                   'caps': self.entities[cmd['entity']]}]), ''
        return 0, '', ''

    def prefixes(self):
        return [cmd['prefix'] for cmd in self.commands]


class FakeRemote:
    """rados handle connected to the remote cluster with the super-key"""
    def __init__(self, fsid=REMOTE_FSID, filesystems=(('c', 7),)):
        self.fsid = fsid
        self.filesystems = filesystems

    def get_fsid(self):
        return self.fsid

    def mon_command(self, cmd, inbuf):
        assert json.loads(cmd)['prefix'] == 'fs dump'
        fs_map = {'filesystems': [{'id': fscid, 'mdsmap': {'fs_name': name}}
                                  for name, fscid in self.filesystems]}
        return 0, json.dumps(fs_map).encode(), ''


def make_mirror(mgr, fsmap_peers=None, mirrored=('a',)):
    # bypass __init__, which starts the policy threads and a CephfsClient
    m = object.__new__(FSSnapshotMirror)
    m.mgr = mgr
    m.rados = mgr.rados
    m.lock = threading.Lock()
    m.fs_map = {'filesystems': [{'id': 1, 'mdsmap': {'fs_name': 'a'},
                                 'mirror_info': {'peers': fsmap_peers or {}}}]}
    m.pool_policy = {fs: SimpleNamespace(ioctx=FakeIoctx(), lock=threading.Lock(), dir_to_peer={})
                     for fs in mirrored}
    return m


def new_super_key():
    peer_uuid = str(uuid.uuid4())
    return f'client.mirror_peer.{peer_uuid}', peer_uuid


SUPER_KEY_CAPS = {'mon': 'allow r, allow command "auth get" with entity prefix "client.mirror."'}


def create_token(name, caps=SUPER_KEY_CAPS, auth_mode=AuthMode.per_share):
    """run peer_bootstrap_create on a secondary that has the entity; caps=None
    when peer_bootstrap_create makes it"""
    secondary = FakeMgr(REMOTE_FSID, {name: caps} if caps is not None else {})
    m = make_mirror(secondary, mirrored=())
    r, out, err = m.peer_bootstrap_create('c', name, SITE, auth_mode)
    token = json.loads(out)['token'] if r == 0 else None
    return r, token, err, secondary


def fs_key_token(user='client.mirror_remote'):
    """a per-share token holding the fs key (rwps on '/'), as legacy peers do"""
    return create_token(user, caps=None)[1]


def encode(token_dct):
    return base64.b64encode(json.dumps(token_dct).encode('utf-8')).decode('utf-8')


def decode(token):
    return json.loads(base64.b64decode(token).decode('utf-8'))


def import_fs_key(m, token, created=True, filesystem='a'):
    """import with the claim on the remote mocked; created: whether the claim
    is new. Returns the import's result and the claim mock."""
    with mock.patch.object(FSSnapshotMirror, 'verify_and_set_mirror_info',
                           return_value=created) as claim:
        return m.peer_bootstrap_import(filesystem, token), claim


def import_super_key(m, token, remote=None, super_key_import=True):
    """import a super-key token with the remote cluster mocked; the dormant
    super-key import is switched on unless super_key_import is False"""
    with mock.patch.object(snapshot_mirror, 'connect_to_cluster',
                           return_value=remote or FakeRemote()), \
         mock.patch.object(snapshot_mirror, 'disconnect_from_cluster'), \
         mock.patch.object(FSSnapshotMirror, 'SUPER_KEY_IMPORT', super_key_import):
        return m.peer_bootstrap_import('a', token)


def ioctx(m):
    return m.pool_policy['a'].ioctx


def only_peer_uuid(m):
    [key] = ioctx(m).omap
    return key[len('peer_'):]


# peer_bootstrap_create (secondary)

def test_create_per_share_token():
    name, peer_uuid = new_super_key()
    r, token, err, secondary = create_token(name)
    assert r == 0, err
    assert decode(token) == {'fsid': REMOTE_FSID, 'filesystem': 'c', 'user': name,
                             'site_name': SITE, 'key': KEY, 'mon_host': MON_HOST,
                             'peer_uuid': peer_uuid, 'auth_mode': 'per_share',
                             'credential': 'super_key'}
    # the super-key is provisioned by the orchestrator or the administrator
    assert 'fs authorize' not in secondary.prefixes()


def test_create_per_share_token_with_fs_key():
    # any other entity gets the same key a legacy peer gets
    r, token, err, secondary = create_token('client.mirror_remote', caps=None)
    assert r == 0, err
    authorize = [c for c in secondary.commands if c['prefix'] == 'fs authorize']
    assert authorize and authorize[0]['caps'] == ['/', 'rwps']
    assert decode(token) == {'fsid': REMOTE_FSID, 'filesystem': 'c', 'user': 'client.mirror_remote',
                             'site_name': SITE, 'key': KEY, 'mon_host': MON_HOST,
                             'auth_mode': 'per_share', 'credential': 'fs_key'}


@pytest.mark.parametrize('name', [
    'client.mirror_peer.',
    'client.mirror_peer.not-a-uuid',
    # pytest-xdist workers must collect the same test ids
    'client.mirror_peer.' + BAD_NAME_UUID.upper(),
    'client.mirror_peer.{' + BAD_NAME_UUID + '}',
    'client.mirror_peer.' + BAD_NAME_UUID.replace('-', ''),
])
def test_create_rejects_bad_super_key_name(name):
    r, _, _, secondary = create_token(name)
    assert r == -errno.EINVAL
    assert 'auth get' not in secondary.prefixes()


def test_create_super_key_missing():
    name, _ = new_super_key()
    r, _, err, _ = create_token(name, caps=None)
    assert r == -errno.ENOENT
    assert 'does not exist' in err


@pytest.mark.parametrize('extra', [{'mds': 'allow rw'}, {'osd': 'allow rw'}])
def test_create_rejects_super_key_with_mds_or_osd_caps(extra):
    name, _ = new_super_key()
    r, _, _, _ = create_token(name, caps=dict(SUPER_KEY_CAPS, **extra))
    assert r == -errno.EINVAL


def test_create_legacy_token_unchanged():
    r, token, err, secondary = create_token('client.mirror_remote', caps=None,
                                            auth_mode=AuthMode.legacy)
    assert r == 0, err
    authorize = [c for c in secondary.commands if c['prefix'] == 'fs authorize']
    assert authorize and authorize[0]['caps'] == ['/', 'rwps']
    assert 'peer_uuid' not in decode(token) and 'auth_mode' not in decode(token)


# peer_bootstrap_import (primary): per-share peers holding the fs key

def test_import_writes_peer_record_and_secret():
    primary = FakeMgr(LOCAL_FSID)
    m = make_mirror(primary)
    (r, _, err), claim = import_fs_key(m, fs_key_token())
    assert r == 0, err
    # the key reaches the whole remote file system, so the import claims it
    claim.assert_called_once_with('a', f'client.mirror_remote@{SITE}', 'c',
                                  {'fsid': REMOTE_FSID, 'mon_host': MON_HOST, 'key': KEY})
    # the mgr makes the peer's uuid
    peer_uuid = only_peer_uuid(m)
    assert str(uuid.UUID(peer_uuid)) == peer_uuid
    record = ioctx(m).omap[f'peer_{peer_uuid}']
    assert json.loads(record) == {'version': 1, 'client_name': 'client.mirror_remote',
                                  'site_name': SITE, 'remote_fsid': REMOTE_FSID,
                                  'remote_fs_name': 'c', 'auth_mode': 'per_share',
                                  'credential': 'fs_key'}
    # the secret goes to config-key only, never to the mirror object
    assert KEY not in record.decode('utf-8')
    secret = json.loads(primary.config_key[f'cephfs/mirror/peer/a/{peer_uuid}'])
    assert secret == {'fsid': REMOTE_FSID, 'mon_host': MON_HOST, 'key': KEY}
    assert ioctx(m).notifies == [('cephfs_mirror', {'type': 'peers_changed'})]
    # per-share peers stay out of the fs map
    assert 'fs mirror peer_add' not in primary.prefixes()


def test_reimport_is_noop():
    m = make_mirror(FakeMgr(LOCAL_FSID))
    token = fs_key_token()
    assert import_fs_key(m, token)[0][0] == 0
    omap, config_key = dict(ioctx(m).omap), dict(m.mgr.config_key)
    (r, _, err), claim = import_fs_key(m, token)
    assert r == 0, err
    claim.assert_not_called()
    assert ioctx(m).omap == omap and m.mgr.config_key == config_key
    assert len(ioctx(m).notifies) == 1


@pytest.mark.parametrize('fsid, fs_name, expected', [
    (REMOTE_FSID, 'c', -errno.EEXIST),     # same remote fs
    (REMOTE_FSID, 'd', 0),                 # same cluster, other fs
    (OTHER_FSID, 'c', 0),                  # other cluster, same fs name
])
def test_import_one_per_share_peer_per_remote_fs(fsid, fs_name, expected):
    m = make_mirror(FakeMgr(LOCAL_FSID))
    assert import_fs_key(m, fs_key_token())[0][0] == 0
    token2 = dict(decode(fs_key_token('client.mirror_other')), fsid=fsid, filesystem=fs_name)
    (r, _, err), claim = import_fs_key(m, encode(token2))
    assert r == expected, err
    # a refused peer neither claims the remote nor is stored
    assert claim.called == (expected == 0)
    assert len(ioctx(m).omap) == (2 if expected == 0 else 1)


def test_import_next_to_legacy_peer():
    legacy = {'u1': {'remote': {'client_name': 'client.mirror_remote',
                                'cluster_name': SITE, 'fs_name': 'c'}}}
    m = make_mirror(FakeMgr(LOCAL_FSID), fsmap_peers=legacy)
    (r, _, err), _ = import_fs_key(m, fs_key_token())
    assert r == 0, err
    assert len(ioctx(m).omap) == 1


def test_import_same_cluster_other_fs():
    m = make_mirror(FakeMgr(LOCAL_FSID))
    token = dict(decode(fs_key_token()), fsid=LOCAL_FSID, filesystem='b')
    (r, _, err), claim = import_fs_key(m, encode(token))
    assert r == 0, err
    assert claim.call_args.args[2] == 'b'
    assert len(ioctx(m).omap) == 1


@pytest.mark.parametrize('desc, change, filesystem', [
    ('not mirrored', None, 'b'),
    ('invalid auth_mode', {'auth_mode': 'foo'}, 'a'),
    ('invalid credential', {'credential': 'foo'}, 'a'),
    ('missing credential', {'credential': None}, 'a'),
    ('missing key', {'key': None}, 'a'),
    ('missing user', {'user': None}, 'a'),
    ('missing fsid', {'fsid': None}, 'a'),
    ('missing mon_host', {'mon_host': None}, 'a'),
    ('missing site_name', {'site_name': None}, 'a'),
    ('missing filesystem', {'filesystem': None}, 'a'),
])
def test_import_rejects(desc, change, filesystem):
    dct = decode(fs_key_token())
    if change:
        dct.update(change)
        dct = {k: v for k, v in dct.items() if v is not None}
    m = make_mirror(FakeMgr(LOCAL_FSID))
    (r, _, err), claim = import_fs_key(m, encode(dct), filesystem=filesystem)
    assert r == -errno.EINVAL, (desc, err)
    claim.assert_not_called()
    assert not ioctx(m).omap and not m.mgr.config_key and not ioctx(m).notifies


def test_import_refused_claim_stores_nothing():
    # verify_and_set_mirror_info refuses a remote mirrored from another file
    # system (EEXIST), and mirroring back to the source (EINVAL)
    m = make_mirror(FakeMgr(LOCAL_FSID))
    refusal = snapshot_mirror.MirrorException(-errno.EEXIST, 'already an active peer')
    with mock.patch.object(FSSnapshotMirror, 'verify_and_set_mirror_info', side_effect=refusal):
        r, _, err = m.peer_bootstrap_import('a', fs_key_token())
    assert r == -errno.EEXIST, err
    assert not ioctx(m).omap and not m.mgr.config_key and not ioctx(m).notifies


def test_import_rejects_garbage_token():
    m = make_mirror(FakeMgr(LOCAL_FSID))
    r, _, err = m.peer_bootstrap_import('a', 'not-a-token')
    assert r == -errno.EINVAL
    assert 'failed to parse token' in err


@pytest.mark.parametrize('created', [True, False])
def test_import_failure_releases_only_its_own_claim(created):
    m = make_mirror(FakeMgr(LOCAL_FSID))
    ioctx(m).fail_write = True
    with mock.patch.object(FSSnapshotMirror, 'remove_mirror_info') as release:
        (r, _, _), _ = import_fs_key(m, fs_key_token(), created=created)
    assert r == -errno.EIO
    # the secret goes too
    assert not ioctx(m).omap and not m.mgr.config_key and not ioctx(m).notifies
    assert release.called == created


def test_import_legacy_token_goes_to_peer_add():
    _, token, _, _ = create_token('client.mirror_remote', caps=None, auth_mode=AuthMode.legacy)
    m = make_mirror(FakeMgr(LOCAL_FSID))
    with mock.patch.object(FSSnapshotMirror, 'peer_add', return_value=(0, '{}', '')) as peer_add:
        m.peer_bootstrap_import('a', token)
    peer_add.assert_called_once_with('a', f'client.mirror_remote@{SITE}', 'c',
                                     {'fsid': REMOTE_FSID, 'key': KEY, 'mon_host': MON_HOST})


# peer_remove: per-share peers holding the fs key

def test_remove_refused_while_directories_map_to_peer():
    m = make_mirror(FakeMgr(LOCAL_FSID))
    assert import_fs_key(m, fs_key_token())[0][0] == 0
    peer_uuid = only_peer_uuid(m)
    m.pool_policy['a'].dir_to_peer['/d0'] = peer_uuid
    with mock.patch.object(FSSnapshotMirror, 'remove_mirror_info') as release:
        r, _, _ = m.peer_remove('a', peer_uuid)
    assert r == -errno.EBUSY
    # nothing is touched, the claim included
    release.assert_not_called()
    assert f'peer_{peer_uuid}' in ioctx(m).omap
    assert f'cephfs/mirror/peer/a/{peer_uuid}' in m.mgr.config_key
    # once the directory is gone, the peer can be removed
    m.pool_policy['a'].dir_to_peer.clear()
    with mock.patch.object(FSSnapshotMirror, 'remove_mirror_info'):
        r, _, err = m.peer_remove('a', peer_uuid)
    assert r == 0, err
    assert ioctx(m).omap == {} and m.mgr.config_key == {}


def test_remove_releases_claim_before_secret():
    m = make_mirror(FakeMgr(LOCAL_FSID))
    assert import_fs_key(m, fs_key_token())[0][0] == 0
    peer_uuid = only_peer_uuid(m)
    secret_key = f'cephfs/mirror/peer/a/{peer_uuid}'
    secret_at_release = []
    with mock.patch.object(FSSnapshotMirror, 'remove_mirror_info',
                           side_effect=lambda *a: secret_at_release.append(
                               secret_key in m.mgr.config_key)) as release:
        r, _, err = m.peer_remove('a', peer_uuid)
    assert r == 0, err
    release.assert_called_once_with('client.mirror_remote', SITE, 'c',
                                    {'fsid': REMOTE_FSID, 'mon_host': MON_HOST, 'key': KEY})
    assert secret_at_release == [True]
    assert not ioctx(m).omap and secret_key not in m.mgr.config_key


# super-key peers: dormant until mirror daemons fetch per-share keys

def test_import_super_key_not_supported_yet():
    name, _ = new_super_key()
    m = make_mirror(FakeMgr(LOCAL_FSID))
    r, _, err = import_super_key(m, create_token(name)[1], super_key_import=False)
    assert r == -errno.EOPNOTSUPP, err
    assert not ioctx(m).omap and not m.mgr.config_key and not ioctx(m).notifies


def test_import_super_key_record():
    name, peer_uuid = new_super_key()
    m = make_mirror(FakeMgr(LOCAL_FSID))
    with mock.patch.object(FSSnapshotMirror, 'verify_and_set_mirror_info') as claim:
        r, _, err = import_super_key(m, create_token(name)[1])
    assert r == 0, err
    # a super-key cannot mount the remote, so it does not claim it
    claim.assert_not_called()
    # the uuid comes from the super-key's name
    assert json.loads(ioctx(m).omap[f'peer_{peer_uuid}']) == {
        'version': 1, 'client_name': name, 'site_name': SITE, 'remote_fsid': REMOTE_FSID,
        'remote_fs_name': 'c', 'auth_mode': 'per_share', 'credential': 'super_key'}
    assert f'cephfs/mirror/peer/a/{peer_uuid}' in m.mgr.config_key


def test_reimport_super_key_is_noop():
    name, _ = new_super_key()
    _, token, _, _ = create_token(name)
    m = make_mirror(FakeMgr(LOCAL_FSID))
    assert import_super_key(m, token)[0] == 0
    omap, config_key = dict(ioctx(m).omap), dict(m.mgr.config_key)
    r, _, err = import_super_key(m, token)
    assert r == 0, err
    assert ioctx(m).omap == omap and m.mgr.config_key == config_key
    assert len(ioctx(m).notifies) == 1


def _bad_name(dct):
    dct['user'] = 'client.mirror_remote'


def _uuid_mismatch(dct):
    dct['peer_uuid'] = str(uuid.uuid4())


@pytest.mark.parametrize('desc, change, remote, expected', [
    ('not a super-key name', _bad_name, None, -errno.EINVAL),
    ('peer_uuid does not match the name', _uuid_mismatch, None, -errno.EINVAL),
    ('fsid mismatch', None, FakeRemote(fsid=OTHER_FSID), -errno.EINVAL),
    ('remote fs missing', None, FakeRemote(filesystems=(('z', 9),)), -errno.ENOENT),
    ('mirroring into itself', {'fsid': LOCAL_FSID, 'filesystem': 'a'},
     FakeRemote(LOCAL_FSID, (('a', 1),)), -errno.EINVAL),
])
def test_import_super_key_rejects(desc, change, remote, expected):
    name, _ = new_super_key()
    dct = decode(create_token(name)[1])
    if callable(change):
        change(dct)
    elif change:
        dct.update(change)
    m = make_mirror(FakeMgr(LOCAL_FSID))
    r, _, err = import_super_key(m, encode(dct), remote=remote)
    assert r == expected, (desc, err)
    assert not ioctx(m).omap and not m.mgr.config_key and not ioctx(m).notifies


def test_remove_super_key_peer_releases_no_claim():
    name, peer_uuid = new_super_key()
    m = make_mirror(FakeMgr(LOCAL_FSID))
    assert import_super_key(m, create_token(name)[1])[0] == 0
    with mock.patch.object(FSSnapshotMirror, 'remove_mirror_info') as release:
        r, _, err = m.peer_remove('a', peer_uuid)
    assert r == 0, err
    release.assert_not_called()
    assert ioctx(m).omap == {} and m.mgr.config_key == {}
