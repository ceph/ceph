import errno
import json
import logging

from teuthology.exceptions import CommandFailedError

from .mgr_test_case import MgrTestCase


log = logging.getLogger(__name__)

NAMESPACE = 'qa-secrets'


class TestCephSecrets(MgrTestCase):
    """
    Exercise the `ceph secret` commands of the ceph_secrets module against a
    live cluster. The unit tests cover the module with a mocked store; these
    check the CLI end to end, including that the secrets live in the mon
    store and not in the mgr process.
    """

    def setUp(self):
        super(TestCephSecrets, self).setUp()
        self.setup_mgrs()
        self._load_module('ceph_secrets')

    def tearDown(self):
        for path in self._ls():
            self._secret('rm', path)
        super(TestCephSecrets, self).tearDown()

    def _secret(self, *args, **kwargs):
        return self.mgr_cluster.mon_manager.raw_cluster_cmd(
            'secret', *args, **kwargs)

    def _set(self, path, data):
        return json.loads(self._secret('set', path, '-i', '-', stdin=data))

    def _get(self, path, reveal=False):
        args = ['get', path]
        if reveal:
            args.append('--reveal')
        return json.loads(self._secret(*args))

    def _get_value(self, path):
        # the ceph CLI ends its output with a newline
        out = self._secret('get-value', path)
        return out[:-1] if out.endswith('\n') else out

    def _ls(self, *args):
        return json.loads(self._secret('ls', '--namespace', NAMESPACE, *args))

    def _assert_fails(self, expected_errno, *args, **kwargs):
        with self.assertRaises(CommandFailedError) as cm:
            self._secret(*args, **kwargs)
        self.assertEqual(cm.exception.exitstatus, expected_errno)

    def test_set_get_rm(self):
        path = f'{NAMESPACE}/global/password'

        out = self._set(path, 's3cr3t')
        self.assertEqual(out['metadata']['version'], 1)

        # the value is only shown on request
        self.assertNotIn('data', self._get(path))
        self.assertEqual(self._get(path, reveal=True)['data'], 's3cr3t')
        # get-value prints the bare value, for use in scripts
        self.assertEqual(self._get_value(path), 's3cr3t')

        # overwriting bumps the version and keeps the creation time
        before = self._get(path)['metadata']
        after = self._set(path, 'n3w')['metadata']
        self.assertEqual(after['version'], 2)
        self.assertEqual(after['created'], before['created'])
        self.assertEqual(self._get_value(path), 'n3w')

        self.assertEqual(
            json.loads(self._secret('rm', path)), {'status': 'removed'})
        self._assert_fails(errno.ENOENT, 'get', path)
        self._assert_fails(errno.ENOENT, 'get-value', path)
        # removing a missing secret is not an error
        self.assertEqual(
            json.loads(self._secret('rm', path)), {'status': 'not_found'})

    def test_ls_scopes(self):
        self._set(f'{NAMESPACE}/global/token', 'a')
        self._set(f'{NAMESPACE}/service/rgw.foo/key', 'b')
        self._set(f'{NAMESPACE}/host/node1/key', 'c')
        self._set(f'{NAMESPACE}/custom/some/nested/path', 'd')

        self.assertEqual(sorted(self._ls()), [
            f'{NAMESPACE}/custom/some/nested/path',
            f'{NAMESPACE}/global/token',
            f'{NAMESPACE}/host/node1/key',
            f'{NAMESPACE}/service/rgw.foo/key',
        ])

        hosts = self._ls('--scope', 'host')
        self.assertEqual(list(hosts), [f'{NAMESPACE}/host/node1/key'])
        self.assertEqual(hosts[f'{NAMESPACE}/host/node1/key']['ref'], {
            'namespace': NAMESPACE,
            'scope': 'host',
            'target': 'node1',
            'name': 'key',
        })

        # values stay hidden unless --reveal is given
        listing = self._ls()
        self.assertFalse(any('data' in v for v in listing.values()))
        revealed = self._ls('--reveal')
        self.assertEqual(
            revealed[f'{NAMESPACE}/service/rgw.foo/key']['data'], 'b')

        # a namespace only lists its own secrets
        other = json.loads(self._secret('ls', '--namespace', 'qa-other'))
        self.assertEqual(other, {})

    def test_survives_mgr_failover(self):
        path = f'{NAMESPACE}/global/persistent'
        self._set(path, 'kept')

        # the secrets live in the mon KV store, so the mgr that takes over
        # must see them without anything being written again
        old_gid = self.mgr_cluster.get_active_gid()
        self.mgr_cluster.mgr_fail(self.mgr_cluster.get_active_id())

        def module_ready():
            mgr_map = self.mgr_cluster.get_mgr_map()
            if mgr_map['active_gid'] == old_gid or not mgr_map['available']:
                return False
            try:
                self._ls()
            except CommandFailedError:
                # the module may still be loading on the new active mgr
                return False
            return True
        self.wait_until_true(module_ready, timeout=60)

        self.assertEqual(self._get_value(path), 'kept')
        self.assertEqual(self._get(path)['metadata']['version'], 1)

    def test_invalid_input(self):
        # the CLI also answers EINVAL for a command it does not know, so make
        # sure the module is serving before checking its own EINVAL errors
        self.assertEqual(self._ls(), {})

        # no -i
        self._assert_fails(errno.EINVAL, 'set', f'{NAMESPACE}/global/x')
        # empty data
        self._assert_fails(errno.EINVAL, 'set', f'{NAMESPACE}/global/x',
                           '-i', '-', stdin='')
        # malformed paths
        self._assert_fails(errno.EINVAL, 'get', f'{NAMESPACE}/global')
        self._assert_fails(errno.EINVAL, 'get', f'{NAMESPACE}/bogus/x')
        self._assert_fails(errno.EINVAL, 'get',
                           f'{NAMESPACE}/host/node1/a/b')
        # nothing was stored by the rejected calls
        self.assertEqual(self._ls(), {})
