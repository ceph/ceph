# type: ignore
# flake8: noqa: F811
"""Tests for authorizing and revoking ssh keys for the cephadm ssh user."""

import collections
import os
import tempfile

import mock
import pytest

from .fixtures import cephadm_fs  # noqa: F401  # type: ignore[unused-import]

from cephadmlib import ssh
from cephadmlib.exceptions import Error


SSH_USER = 'cephadm-user'
SSH_DIR = '/home/cephadm-user/.ssh'
AUTH_KEYS = os.path.join(SSH_DIR, 'authorized_keys')
KEY_A = 'ssh-rsa AAAAkeyA ceph-a'
KEY_B = 'ssh-rsa AAAAkeyB ceph-b'

_pwent = collections.namedtuple('_pwent', ['pw_uid', 'pw_gid', 'pw_dir'])


@pytest.fixture()
def ssh_user():
    entry = _pwent(os.getuid(), os.getgid(), os.path.dirname(SSH_DIR))
    with mock.patch('cephadmlib.ssh.pwd.getpwnam', return_value=entry):
        yield


def _read(path):
    with open(path) as f:
        return f.read()


def _tmp_files():
    tmpdir = tempfile.gettempdir()
    if not os.path.isdir(tmpdir):
        return set()
    return set(os.listdir(tmpdir))


class TestGetSshVars:
    def test_unknown_user(self):
        with mock.patch('cephadmlib.ssh.pwd.getpwnam', side_effect=KeyError):
            with pytest.raises(Error, match='ssh-user: nobody-here'):
                ssh.get_ssh_vars('nobody-here')


class TestAuthorizeSshKey:
    def test_creates_ssh_dir_and_adds_key(self, cephadm_fs, ssh_user):
        assert ssh.authorize_ssh_key(KEY_A + '\n', SSH_USER)
        assert os.path.isdir(SSH_DIR)
        assert _read(AUTH_KEYS) == KEY_A + '\n'

    def test_appends_to_existing_keys(self, cephadm_fs, ssh_user):
        cephadm_fs.create_file(AUTH_KEYS, contents=KEY_A + '\n')
        assert ssh.authorize_ssh_key(KEY_B, SSH_USER)
        assert _read(AUTH_KEYS) == KEY_A + '\n' + KEY_B + '\n'

    def test_adds_missing_newline_before_key(self, cephadm_fs, ssh_user):
        # an authorized_keys file edited by hand may lack the trailing
        # newline; the new key must not be glued onto the last line
        cephadm_fs.create_file(AUTH_KEYS, contents=KEY_A)
        assert ssh.authorize_ssh_key(KEY_B, SSH_USER)
        assert _read(AUTH_KEYS).splitlines() == [KEY_A, KEY_B]

    def test_key_already_present(self, cephadm_fs, ssh_user):
        cephadm_fs.create_file(AUTH_KEYS, contents=KEY_A + '\n')
        assert not ssh.authorize_ssh_key('  ' + KEY_A + '  \n', SSH_USER)
        assert _read(AUTH_KEYS) == KEY_A + '\n'

    @pytest.mark.parametrize('key', ['', '   ', '\n'])
    def test_empty_key(self, cephadm_fs, ssh_user, key):
        with pytest.raises(Error, match='empty ssh key'):
            ssh.authorize_ssh_key(key, SSH_USER)
        assert not os.path.exists(AUTH_KEYS)


class TestRevokeSshKey:
    def test_removes_only_matching_key(self, cephadm_fs, ssh_user):
        cephadm_fs.create_file(
            AUTH_KEYS, contents=f'{KEY_A}\n{KEY_B}\n# comment\n'
        )
        ssh.revoke_ssh_key(KEY_B + '\n', SSH_USER)
        assert _read(AUTH_KEYS) == f'{KEY_A}\n# comment\n'

    def test_unknown_key_leaves_file_untouched(self, cephadm_fs, ssh_user):
        cephadm_fs.create_file(AUTH_KEYS, contents=KEY_A + '\n')
        before = _tmp_files()
        ssh.revoke_ssh_key(KEY_B, SSH_USER)
        assert _read(AUTH_KEYS) == KEY_A + '\n'
        # no temporary copy of the keys file is left behind
        assert _tmp_files() == before

    def test_no_authorized_keys_file(self, cephadm_fs, ssh_user):
        before = _tmp_files()
        ssh.revoke_ssh_key(KEY_A, SSH_USER)
        assert not os.path.exists(AUTH_KEYS)
        assert _tmp_files() == before

    def test_authorize_then_revoke_round_trip(self, cephadm_fs, ssh_user):
        cephadm_fs.create_file(AUTH_KEYS, contents=KEY_A + '\n')
        assert ssh.authorize_ssh_key(KEY_B, SSH_USER)
        ssh.revoke_ssh_key(KEY_B, SSH_USER)
        assert _read(AUTH_KEYS) == KEY_A + '\n'
