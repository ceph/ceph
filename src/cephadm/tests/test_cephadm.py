# type: ignore

import contextlib
import copy
import errno
import json
from unittest import mock
import os
import pytest
import socket
import subprocess
import unittest
from textwrap import dedent

from .fixtures import (
    cephadm_fs,
    mock_docker,
    mock_podman,
    with_cephadm_ctx,
    mock_bad_firewalld,
    import_cephadm,
    funkypatch,
)

from pyfakefs import fake_filesystem
from pyfakefs import fake_filesystem_unittest

from cephadmlib.constants import DEFAULT_REGISTRY

_cephadm = import_cephadm()


def get_ceph_conf(
        fsid='00000000-0000-0000-0000-0000deadbeef',
        mon_host='[v2:192.168.1.1:3300/0,v1:192.168.1.1:6789/0]'):
    return f'''
# minimal ceph.conf for {fsid}
[global]
        fsid = {fsid}
        mon_host = {mon_host}
'''

def _container_info(*args, **kwargs):
    """Wrapper function for creating container info instances."""
    import cephadmlib.container_engines

    return cephadmlib.container_engines.ContainerInfo(*args, **kwargs)


@contextlib.contextmanager
def bootstrap_test_ctx(*args, **kwargs):
    with with_cephadm_ctx(*args, **kwargs) as ctx:
        ctx.no_cleanup_on_failure = True
        with mock.patch('cephadm.CephContainer.run', return_value='[]'):
            yield ctx


class TestCephAdm(object):

    @mock.patch('cephadm.logger')
    def test_attempt_bind(self, _logger):
        from cephadmlib.net_utils import PortOccupiedError, attempt_bind

        ctx = None
        address = None
        port = 0

        def os_error(errno):
            _os_error = OSError()
            _os_error.errno = errno
            return _os_error

        for side_effect, expected_exception in (
            (os_error(errno.EADDRINUSE), PortOccupiedError),
            (os_error(errno.EAFNOSUPPORT), OSError),
            (os_error(errno.EADDRNOTAVAIL), OSError),
            (None, None),
        ):
            _socket = mock.Mock()
            _socket.bind.side_effect = side_effect
            try:
                attempt_bind(ctx, _socket, address, port)
            except Exception as e:
                assert isinstance(e, expected_exception)
            else:
                if expected_exception is not None:
                    assert False

    @mock.patch('cephadmlib.net_utils.attempt_bind')
    @mock.patch('cephadm.logger')
    def test_port_in_use(self, _logger, _attempt_bind):
        from cephadmlib.net_utils import PortOccupiedError, port_in_use

        empty_ctx = None

        assert port_in_use(empty_ctx, _cephadm.EndPoint('0.0.0.0', 9100)) == False

        _attempt_bind.side_effect = PortOccupiedError('msg')
        assert port_in_use(empty_ctx, _cephadm.EndPoint('0.0.0.0', 9100)) == True

        os_error = OSError()
        os_error.errno = errno.EADDRNOTAVAIL
        _attempt_bind.side_effect = os_error
        assert port_in_use(empty_ctx, _cephadm.EndPoint('0.0.0.0', 9100)) == False

        os_error = OSError()
        os_error.errno = errno.EAFNOSUPPORT
        _attempt_bind.side_effect = os_error
        assert port_in_use(empty_ctx, _cephadm.EndPoint('0.0.0.0', 9100)) == False

    def test_command_remove_file(self, cephadm_fs):
        rm_path = '/tmp/cephadm-remove-file-test'
        cephadm_fs.create_file(rm_path, contents='x')
        with with_cephadm_ctx(
            ['remove-file', '--fsid', '00000000-0000-0000-0000-0000deadbeef', '--path', rm_path]
        ) as ctx:
            assert _cephadm.command_remove_file(ctx) == 0
        assert not cephadm_fs.exists(rm_path)

    def test_command_remove_file_missing_ok(self, cephadm_fs):
        missing = '/tmp/cephadm-remove-file-missing'
        with with_cephadm_ctx(
            ['remove-file', '--fsid', '00000000-0000-0000-0000-0000deadbeef', '--path', missing]
        ) as ctx:
            assert _cephadm.command_remove_file(ctx) == 0

    def test_command_remove_file_refuses_directory(self, cephadm_fs):
        dpath = '/tmp/cephadm-remove-file-isdir'
        cephadm_fs.create_dir(dpath)
        with with_cephadm_ctx(
            ['remove-file', '--fsid', '00000000-0000-0000-0000-0000deadbeef', '--path', dpath]
        ) as ctx:
            with pytest.raises(_cephadm.Error, match='Can not remove non-regular file'):
                _cephadm.command_remove_file(ctx)
        assert cephadm_fs.exists(dpath)

    def test_command_remove_file_refuses_symlink(self, cephadm_fs):
        target = '/tmp/cephadm-remove-file-symtarget'
        link = '/tmp/cephadm-remove-file-symlink'
        cephadm_fs.create_file(target, contents='x')
        cephadm_fs.create_symlink(link, target)
        with with_cephadm_ctx(
            ['remove-file', '--fsid', '00000000-0000-0000-0000-0000deadbeef', '--path', link]
        ) as ctx:
            with pytest.raises(_cephadm.Error, match='Can not remove non-regular file'):
                _cephadm.command_remove_file(ctx)
        assert cephadm_fs.exists(link)

    def test_command_deploy_file(self, cephadm_fs):
        import io
        fsid = '00000000-0000-0000-0000-0000deadbeef'
        dest = '/etc/ceph/kube.conf'
        cephadm_fs.create_dir('/etc/ceph')
        content = b'hello\xff'
        stdin_mock = mock.Mock()
        stdin_mock.buffer = io.BytesIO(content)
        with mock.patch('sys.stdin', stdin_mock):
            with with_cephadm_ctx(
                ['deploy-file', '--fsid', fsid, '--path', dest, '--mode', '600']
            ) as ctx:
                assert _cephadm.command_deploy_file(ctx) == 0
        assert cephadm_fs.exists(dest)
        with open(dest, 'rb') as f:
            assert f.read() == content

    def test_command_deploy_file_rejects_relative_path(self, cephadm_fs):
        import io
        stdin_mock = mock.Mock()
        stdin_mock.buffer = io.BytesIO(b'x')
        with mock.patch('sys.stdin', stdin_mock):
            with with_cephadm_ctx(
                ['deploy-file', '--fsid', '00000000-0000-0000-0000-0000deadbeef',
                 '--path', 'relative/path.conf']
            ) as ctx:
                with pytest.raises(_cephadm.Error, match='absolute path'):
                    _cephadm.command_deploy_file(ctx)

    def test_command_deploy_file_uid_gid_together(self, cephadm_fs):
        import io
        stdin_mock = mock.Mock()
        stdin_mock.buffer = io.BytesIO(b'x')
        with mock.patch('sys.stdin', stdin_mock):
            with with_cephadm_ctx(
                ['deploy-file', '--fsid', '00000000-0000-0000-0000-0000deadbeef',
                 '--path', '/etc/ceph/a', '--uid', '0']
            ) as ctx:
                with pytest.raises(_cephadm.Error, match='together'):
                    _cephadm.command_deploy_file(ctx)

    def test_command_sysctl_dir_list(self, cephadm_fs, capsys):
        from cephadmlib.constants import SYSCTL_DIR
        cephadm_fs.create_dir(SYSCTL_DIR)
        cephadm_fs.create_file(os.path.join(SYSCTL_DIR, 'c.conf'))
        cephadm_fs.create_file(os.path.join(SYSCTL_DIR, 'a.conf'))
        with with_cephadm_ctx(
            ['_orch', 'sysctl-dir', '--fsid', '00000000-0000-0000-0000-0000deadbeef', '--list']
        ) as ctx:
            assert _cephadm.command_sysctl_dir(ctx) == 0
        assert capsys.readouterr().out.splitlines() == ['a.conf', 'c.conf']

    def test_command_sysctl_dir_list_missing_dir(self, cephadm_fs):
        import shutil
        from cephadmlib.constants import SYSCTL_DIR
        # cephadm_fs already has /etc (e.g. from UNIT_DIR). Only sysctl.d must be absent.
        if cephadm_fs.exists(SYSCTL_DIR):
            shutil.rmtree(SYSCTL_DIR)
        assert not cephadm_fs.exists(SYSCTL_DIR)
        with with_cephadm_ctx(
            ['_orch', 'sysctl-dir', '--fsid', '00000000-0000-0000-0000-0000deadbeef', '--list']
        ) as ctx:
            with pytest.raises(_cephadm.Error, match='Not a directory'):
                _cephadm.command_sysctl_dir(ctx)

    def test_command_sysctl_dir_apply_system(self, cephadm_fs):
        with with_cephadm_ctx(
            ['_orch', 'sysctl-dir', '--fsid', '00000000-0000-0000-0000-0000deadbeef', '--apply-system']
        ) as ctx:
            assert _cephadm.command_sysctl_dir(ctx) == 0

    def test_command_sysctl_dir_apply_system_failure(self, cephadm_fs):
        # Do not let with_cephadm_ctx re-patch cephadm.call back to success (exit 0).
        with mock.patch('cephadm.call', return_value=('out', 'sysctl failed', 1)):
            with with_cephadm_ctx(
                ['_orch', 'sysctl-dir', '--fsid', '00000000-0000-0000-0000-0000deadbeef', '--apply-system'],
                mock_cephadm_call_fn=False,
            ) as ctx:
                with pytest.raises(_cephadm.Error, match='sysctl --system failed'):
                    _cephadm.command_sysctl_dir(ctx)

    @mock.patch('cephadm.socket.socket.bind')
    @mock.patch('cephadm.logger')
    def test_port_in_use_special_cases(self, _logger, _bind):
        from cephadmlib.net_utils import PortOccupiedError, port_in_use
        # port_in_use has special handling for
        # EAFNOSUPPORT and EADDRNOTAVAIL errno OSErrors.
        # If we get those specific errors when attempting
        # to bind to the ip:port we should not say the
        # port is in use

        def os_error(errno):
            _os_error = OSError()
            _os_error.errno = errno
            return _os_error

        _bind.side_effect = os_error(errno.EADDRNOTAVAIL)
        in_use = port_in_use(None, _cephadm.EndPoint('1.2.3.4', 10000))
        assert in_use == False

        _bind.side_effect = os_error(errno.EAFNOSUPPORT)
        in_use = port_in_use(None, _cephadm.EndPoint('1.2.3.4', 10000))
        assert in_use == False

        # this time, have it raise the actual port taken error
        # so it should report the port is in use
        _bind.side_effect = os_error(errno.EADDRINUSE)
        in_use = port_in_use(None, _cephadm.EndPoint('1.2.3.4', 10000))
        assert in_use == True

    @mock.patch('cephadmlib.net_utils.attempt_bind')
    @mock.patch('cephadm.logger')
    def test_port_in_use_with_specific_ips(self, _logger, _attempt_bind):
        from cephadmlib.net_utils import PortOccupiedError, port_in_use

        empty_ctx = None

        def _fake_attempt_bind(ctx, s: socket.socket, addr: str, port: int) -> None:
            occupied_error = PortOccupiedError('msg')
            if addr.startswith('200'):
                raise occupied_error
            if addr.startswith('100'):
                if port == 4567:
                    raise occupied_error

        _attempt_bind.side_effect = _fake_attempt_bind

        assert port_in_use(empty_ctx, _cephadm.EndPoint('200.0.0.0', 9100)) == True
        assert port_in_use(empty_ctx, _cephadm.EndPoint('100.0.0.0', 9100)) == False
        assert port_in_use(empty_ctx, _cephadm.EndPoint('100.0.0.0', 4567)) == True
        assert port_in_use(empty_ctx, _cephadm.EndPoint('155.0.0.0', 4567)) == False

    @mock.patch('socket.socket')
    @mock.patch('cephadm.logger')
    def test_check_ip_port_success(self, _logger, _socket):
        ctx = _cephadm.CephadmContext()
        ctx.skip_ping_check = False  # enables executing port check with `check_ip_port`

        for address, address_family in (
            ('0.0.0.0', socket.AF_INET),
            ('::', socket.AF_INET6),
        ):
            try:
                _cephadm.check_ip_port(ctx, _cephadm.EndPoint(address, 9100))
            except:
                assert False
            else:
                assert _socket.call_args == mock.call(address_family, socket.SOCK_STREAM)

    @mock.patch('socket.socket')
    @mock.patch('cephadm.logger')
    def test_check_ip_port_failure(self, _logger, _socket):
        from cephadmlib.net_utils import PortOccupiedError

        ctx = _cephadm.CephadmContext()
        ctx.skip_ping_check = False  # enables executing port check with `check_ip_port`

        def os_error(errno):
            _os_error = OSError()
            _os_error.errno = errno
            return _os_error

        for address, address_family in (
            ('0.0.0.0', socket.AF_INET),
            ('::', socket.AF_INET6),
        ):
            for side_effect, expected_exception in (
                (os_error(errno.EADDRINUSE), PortOccupiedError),
                (os_error(errno.EADDRNOTAVAIL), OSError),
                (os_error(errno.EAFNOSUPPORT), OSError),
                (None, None),
            ):
                mock_socket_obj = mock.Mock()
                mock_socket_obj.bind.side_effect = side_effect
                _socket.return_value = mock_socket_obj
                try:
                    _cephadm.check_ip_port(ctx, _cephadm.EndPoint(address, 9100))
                except Exception as e:
                    assert isinstance(e, expected_exception)
                else:
                    if side_effect is not None:
                        assert False


    def test_is_not_fsid(self):
        assert not _cephadm.is_fsid('no-uuid')

    def test_is_fsid(self):
        assert _cephadm.is_fsid('e863154d-33c7-4350-bca5-921e0467e55b')

    def test__get_parser_image(self):
        args = _cephadm._parse_args(['--image', 'foo', 'version'])
        assert args.image == 'foo'

    def test_check_required_global_args(self):
        ctx = _cephadm.CephadmContext()
        mock_fn = mock.Mock()
        mock_fn.return_value = 0
        require_image = _cephadm.require_image(mock_fn)

        with pytest.raises(_cephadm.Error, match='This command requires the global --image option to be set'):
            require_image(ctx)

        ctx.image = 'sample-image'
        require_image(ctx)

    @mock.patch('cephadm.logger')
    def test_parse_mem_usage(self, _logger):
        from cephadmlib.container_engines import _parse_mem_usage

        len, summary = _parse_mem_usage(0, 'c6290e3f1489,-- / --')
        assert summary == {}

    def test_CustomValidation(self):
        assert _cephadm._parse_args(['deploy', '--name', 'mon.a', '--fsid', 'fsid'])

        with pytest.raises(SystemExit):
            _cephadm._parse_args(['deploy', '--name', 'wrong', '--fsid', 'fsid'])

    @pytest.mark.parametrize("test_input, expected", [
        ("1.6.2", (1,6,2)),
        ("1.6.2-stable2", (1,6,2)),
    ])
    def test_parse_podman_version(self, test_input, expected):
        from cephadmlib.container_engines import _parse_podman_version

        assert _parse_podman_version(test_input) == expected

    def test_parse_podman_version_invalid(self):
        from cephadmlib.container_engines import _parse_podman_version

        with pytest.raises(ValueError) as res:
            _parse_podman_version('inval.id')
        assert 'inval' in str(res.value)

    @mock.patch('cephadm.logger')
    def test_is_ipv6(self, _logger):
        for good in ("[::1]", "::1",
                     "fff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"):
            assert _cephadm.is_ipv6(good)
        for bad in ("127.0.0.1",
                    "ffff:ffff:ffff:ffff:ffff:ffff:ffff:fffg",
                    "1:2:3:4:5:6:7:8:9", "fd00::1::1", "[fg::1]"):
            assert not _cephadm.is_ipv6(bad)

    def test_unwrap_ipv6(self):
        def unwrap_test(address, expected):
            assert _cephadm.unwrap_ipv6(address) == expected

        tests = [
            ('::1', '::1'), ('[::1]', '::1'),
            ('[fde4:8dba:82e1:0:5054:ff:fe6a:357]', 'fde4:8dba:82e1:0:5054:ff:fe6a:357'),
            ('can actually be any string', 'can actually be any string'),
            ('[but needs to be stripped] ', '[but needs to be stripped] ')]
        for address, expected in tests:
            unwrap_test(address, expected)

    def test_wrap_ipv6(self):
        def wrap_test(address, expected):
            assert _cephadm.wrap_ipv6(address) == expected

        tests = [
            ('::1', '[::1]'), ('[::1]', '[::1]'),
            ('fde4:8dba:82e1:0:5054:ff:fe6a:357',
             '[fde4:8dba:82e1:0:5054:ff:fe6a:357]'),
            ('myhost.example.com', 'myhost.example.com'),
            ('192.168.0.1', '192.168.0.1'),
            ('', ''), ('fd00::1::1', 'fd00::1::1')]
        for address, expected in tests:
            wrap_test(address, expected)

    @mock.patch('cephadmlib.firewalld.Firewalld', mock_bad_firewalld)
    @mock.patch('cephadm.Firewalld', mock_bad_firewalld)
    @mock.patch('cephadm.logger')
    @mock.patch('cephadm.json_loads_retry', return_value=None)
    def test_skip_firewalld(self, _logger, _jlr, cephadm_fs):
        """
        test --skip-firewalld actually skips changing firewall
        """

        ctx = _cephadm.CephadmContext()
        mon = _cephadm.Ceph.create(ctx, _cephadm.DaemonIdentity(
            fsid='9b9d7609-f4d5-4aba-94c8-effa764d96c9',
            daemon_type='mon',
            daemon_id='a',
        ))
        with pytest.raises(Exception):
            _cephadm.update_firewalld(ctx, mon)

        ctx.skip_firewalld = True
        _cephadm.update_firewalld(ctx, mon)

        ctx.skip_firewalld = False
        with pytest.raises(Exception):
            _cephadm.update_firewalld(ctx, mon)

        ctx = _cephadm.CephadmContext()
        ctx.ssl_dashboard_port = 8888
        ctx.dashboard_key = None
        ctx.dashboard_password_noupdate = True
        ctx.initial_dashboard_password = 'password'
        ctx.initial_dashboard_user = 'User'
        with pytest.raises(Exception):
            _cephadm.prepare_dashboard(
                ctx, 0, 0,
                lambda _, extra_mounts=None, ___=None: '5',
                lambda module_names=None: None)

        ctx.skip_firewalld = True
        _cephadm.prepare_dashboard(
            ctx, 0, 0,
            lambda _, extra_mounts=None, ___=None: '5',
            lambda module_names=None: None)

        ctx.skip_firewalld = False
        with pytest.raises(Exception):
            _cephadm.prepare_dashboard(
                ctx, 0, 0,
                lambda _, extra_mounts=None, ___=None: '5',
                lambda module_names=None: None)

    def test_to_deployment_container(self, funkypatch):
        """
        test to_deployment_container properly makes use of extra container args and custom conf files
        """
        from cephadmlib.deployment_utils import to_deployment_container

        funkypatch.patch('cephadm.logger')
        _get_config = funkypatch.patch(
            'cephadmlib.deployment_utils.fetch_custom_config_files'
        )
        _get_container = funkypatch.patch('cephadm.get_container')

        ctx = _cephadm.CephadmContext()
        ctx.config_json = '-'
        ctx.extra_container_args = [
            '--pids-limit=12345',
            '--something',
        ]
        ctx.data_dir = 'data'
        _get_config.return_value = [
            {
                'mount_path': '/etc/testing.str',
                'content': 'this\nis\na\nstring',
            }
        ]
        ident = _cephadm.DaemonIdentity(
            fsid='9b9d7609-f4d5-4aba-94c8-effa764d96c9',
            daemon_type='grafana',
            daemon_id='host1',
        )
        _get_container.return_value = _cephadm.CephContainer.for_daemon(
            ctx,
            ident=ident,
            entrypoint='',
            args=[],
            container_args=[],
            volume_mounts={},
            bind_mounts=[],
            envs=[],
            privileged=False,
            ptrace=False,
            host_network=True,
        )
        c = _cephadm.get_container(ctx, ident)
        c = to_deployment_container(ctx, c)

        assert '--pids-limit=12345' in c.container_args
        assert '--something' in c.container_args
        assert os.path.join('data', '9b9d7609-f4d5-4aba-94c8-effa764d96c9', 'custom_config_files', 'grafana.host1', 'testing.str') in c.volume_mounts
        assert c.volume_mounts[os.path.join('data', '9b9d7609-f4d5-4aba-94c8-effa764d96c9', 'custom_config_files', 'grafana.host1', 'testing.str')] == '/etc/testing.str'

    def test_mon_crush_location(self, funkypatch):
        """
        test that crush location for mon is set if it is included in config_json
        """
        funkypatch.patch('cephadm.logger')
        funkypatch.patch('cephadm.FileLock')
        _deploy_daemon = funkypatch.patch('cephadm.deploy_daemon')
        funkypatch.patch('cephadm.make_var_run')
        funkypatch.patch('cephadmlib.file_utils.make_run_dir')
        funkypatch.patch('os.mkdir')
        _migrate_sysctl = funkypatch.patch('cephadm.migrate_sysctl_dir')
        funkypatch.patch(
            'cephadm.check_unit',
            dest=lambda *args, **kwargs: (None, 'running', None),
        )
        funkypatch.patch(
            'cephadm.extract_uid_gid', dest=lambda *args, **kwargs: (0, 0)
        )
        _get_container = funkypatch.patch('cephadm.get_container')
        funkypatch.patch(
            'cephadm.apply_deploy_config_to_ctx', dest=lambda d, c: None
        )
        _fetch_configs = funkypatch.patch(
            'cephadmlib.context_getters.fetch_configs'
        )
        funkypatch.patch(
            'cephadm.read_configuration_source', dest=lambda c: {}
        )
        funkypatch.patch('cephadm.fetch_custom_config_files')

        ctx = _cephadm.CephadmContext()
        ctx.name = 'mon.test'
        ctx.fsid = '9b9d7609-f4d5-4aba-94c8-effa764d96c9'
        ctx.reconfig = False
        ctx.container_engine = mock_docker()
        ctx.allow_ptrace = True
        ctx.config_json = '-'
        ctx.osd_fsid = '0'
        ctx.tcp_ports = '3300 6789'
        _fetch_configs.return_value = {
            'crush_location': 'database=a'
        }

        _get_container.return_value = _cephadm.CephContainer.for_daemon(
            ctx,
            ident=_cephadm.DaemonIdentity(
                fsid='9b9d7609-f4d5-4aba-94c8-effa764d96c9',
                daemon_type='mon',
                daemon_id='test',
            ),
            entrypoint='',
            args=[],
            container_args=[],
            volume_mounts={},
            bind_mounts=[],
            envs=[],
            privileged=False,
            ptrace=False,
            host_network=True,
        )

        def _crush_location_checker(ctx, ident, container, uid, gid, **kwargs):
            argval = ' '.join(container.args)
            assert '--set-crush-location database=a' in argval

        _deploy_daemon.side_effect = _crush_location_checker
        _cephadm.command_deploy_from(ctx)
        _deploy_daemon.assert_called()

    def test_rgw_exit_timeout(self, funkypatch):
        """
        test that rgw exit timeout secs is set properly
        """
        funkypatch.patch('cephadm.logger')
        funkypatch.patch('cephadm.FileLock')
        _deploy_daemon = funkypatch.patch('cephadm.deploy_daemon')
        funkypatch.patch('cephadm.make_var_run')
        funkypatch.patch('cephadmlib.file_utils.make_run_dir')
        funkypatch.patch('os.mkdir')
        _migrate_sysctl = funkypatch.patch('cephadm.migrate_sysctl_dir')
        funkypatch.patch(
            'cephadm.check_unit',
            dest=lambda *args, **kwargs: (None, 'running', None),
        )
        funkypatch.patch(
            'cephadm.extract_uid_gid', dest=lambda *args, **kwargs: (0, 0)
        )
        _get_container = funkypatch.patch('cephadm.get_container')
        funkypatch.patch(
            'cephadm.apply_deploy_config_to_ctx', dest=lambda d, c: None
        )
        _fetch_configs = funkypatch.patch(
            'cephadmlib.context_getters.fetch_configs'
        )
        funkypatch.patch(
            'cephadm.read_configuration_source', dest=lambda c: {}
        )
        funkypatch.patch('cephadm.fetch_custom_config_files')

        ctx = _cephadm.CephadmContext()
        ctx.name = 'rgw.foo.test.abcdef'
        ctx.fsid = 'b66e5288-d8ea-11ef-b953-525400f9646d'
        ctx.reconfig = False
        ctx.container_engine = mock_docker()
        ctx.allow_ptrace = True
        ctx.config_json = '-'
        ctx.osd_fsid = '0'
        ctx.tcp_ports = '3300 6789'
        _fetch_configs.return_value = {
            'rgw_exit_timeout_secs': 200
        }

        _get_container.return_value = _cephadm.CephContainer.for_daemon(
            ctx,
            ident=_cephadm.DaemonIdentity(
                fsid='b66e5288-d8ea-11ef-b953-525400f9646d',
                daemon_type='rgw',
                daemon_id='foo.test.abcdef',
            ),
            entrypoint='',
            args=[],
            container_args=[],
            volume_mounts={},
            bind_mounts=[],
            envs=[],
            privileged=False,
            ptrace=False,
            host_network=True,
        )

        def _exit_timeout_secs_checker(ctx, ident, container, uid, gid, **kwargs):
            argval = ' '.join(container.args)
            assert '--stop-timeout=200' in argval

        _deploy_daemon.side_effect = _exit_timeout_secs_checker
        _cephadm.command_deploy_from(ctx)
        _deploy_daemon.assert_called()

    @mock.patch('cephadm.logger')
    @mock.patch('cephadm.fetch_custom_config_files')
    def test_write_custom_conf_files(self, _get_config, _logger, cephadm_fs):
        """
        test _write_custom_conf_files writes the conf files correctly
        """

        ctx = _cephadm.CephadmContext()
        ctx.config_json = '-'
        ctx.data_dir = _cephadm.DATA_DIR
        _get_config.return_value = [
            {
                'mount_path': '/etc/testing.str',
                'content': 'this\nis\na\nstring',
            },
            {
                'mount_path': '/etc/testing.conf',
                'content': 'very_cool_conf_setting: very_cool_conf_value\nx: y',
            },
            {
                'mount_path': '/etc/no-content.conf',
            },
        ]
        _cephadm._write_custom_conf_files(
            ctx, _cephadm.DaemonIdentity('fsid', 'mon', 'host1'), 0, 0
        )
        with open(os.path.join(_cephadm.DATA_DIR, 'fsid', 'custom_config_files', 'mon.host1', 'testing.str'), 'r') as f:
            assert 'this\nis\na\nstring' == f.read()
        with open(os.path.join(_cephadm.DATA_DIR, 'fsid', 'custom_config_files', 'mon.host1', 'testing.conf'), 'r') as f:
            assert 'very_cool_conf_setting: very_cool_conf_value\nx: y' == f.read()
        with pytest.raises(FileNotFoundError):
            open(os.path.join(_cephadm.DATA_DIR, 'fsid', 'custom_config_files', 'mon.host1', 'no-content.conf'), 'r')

    @mock.patch('cephadmlib.container_engines.call_throws')
    @mock.patch('cephadm.get_parm')
    @mock.patch('cephadm.logger')
    def test_registry_login(self, _logger, _get_parm, _call_throws):
        # test normal valid login with url, username and password specified
        _call_throws.return_value = '', '', 0
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['registry-login', '--registry-url', 'sample-url',
            '--registry-username', 'sample-user', '--registry-password',
            'sample-pass'])
        ctx.container_engine = mock_docker()
        retval = _cephadm.command_registry_login(ctx)
        assert retval == 0

        # test bad login attempt with invalid arguments given
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['registry-login', '--registry-url', 'bad-args-url'])
        with pytest.raises(Exception) as e:
            assert _cephadm.command_registry_login(ctx)
        assert str(e.value) == ('Invalid custom registry arguments received. To login to a custom registry include '
                                '--registry-url, --registry-username and --registry-password options or --registry-json option')

        # test normal valid login with json file
        _get_parm.return_value = {"url": "sample-url", "username": "sample-username", "password": "sample-password"}
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['registry-login', '--registry-json', 'sample-json'])
        ctx.container_engine = mock_docker()
        retval = _cephadm.command_registry_login(ctx)
        assert retval == 0

        # test bad login attempt with bad json file
        _get_parm.return_value = {"bad-json": "bad-json"}
        ctx: _cephadm.CephadmContext =  _cephadm.cephadm_init_ctx(
            ['registry-login', '--registry-json', 'sample-json'])
        with pytest.raises(Exception) as e:
            assert _cephadm.command_registry_login(ctx)
        assert str(e.value).startswith("json provided for custom registry login did not include all necessary fields. "
                        "Please setup json file as\n"
                        "{\n"
                          " \"url\": \"REGISTRY_URL\",\n"
                          " \"username\": \"REGISTRY_USERNAME\",\n"
                          " \"password\": \"REGISTRY_PASSWORD\"\n"
                        "}\n")

        # test login attempt with valid arguments where login command fails
        _call_throws.side_effect = Exception
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['registry-login', '--registry-url', 'sample-url',
            '--registry-username', 'sample-user', '--registry-password',
            'sample-pass'])
        with pytest.raises(Exception) as e:
            _cephadm.command_registry_login(ctx)
        assert str(e.value) == "Failed to login to custom registry @ sample-url as sample-user with given password"

    def test_get_image_info_from_inspect(self):
        # podman
        out = """204a01f9b0b6710dd0c0af7f37ce7139c47ff0f0105d778d7104c69282dfbbf1,[quay.io/ceph/ceph@sha256:1cc9b824e1b076cdff52a9aa3f0cc8557d879fb2fbbba0cafed970aca59a3992]"""
        r = _cephadm.get_image_info_from_inspect(out, 'registry/ceph/ceph:latest')
        print(r)
        assert r == {
            'image_id': '204a01f9b0b6710dd0c0af7f37ce7139c47ff0f0105d778d7104c69282dfbbf1',
            'repo_digests': ['quay.io/ceph/ceph@sha256:1cc9b824e1b076cdff52a9aa3f0cc8557d879fb2fbbba0cafed970aca59a3992']
        }

        # docker
        out = """sha256:16f4549cf7a8f112bbebf7946749e961fbbd1b0838627fe619aab16bc17ce552,[quay.ceph.io/ceph-ci/ceph@sha256:4e13da36c1bd6780b312a985410ae678984c37e6a9493a74c87e4a50b9bda41f]"""
        r = _cephadm.get_image_info_from_inspect(out, 'registry/ceph/ceph:latest')
        assert r == {
            'image_id': '16f4549cf7a8f112bbebf7946749e961fbbd1b0838627fe619aab16bc17ce552',
            'repo_digests': ['quay.ceph.io/ceph-ci/ceph@sha256:4e13da36c1bd6780b312a985410ae678984c37e6a9493a74c87e4a50b9bda41f']
        }

        # multiple digests (podman)
        out = """e935122ab143a64d92ed1fbb27d030cf6e2f0258207be1baf1b509c466aeeb42,[quay.io/prom/prometheus@sha256:e4ca62c0d62f3e886e684806dfe9d4e0cda60d54986898173c1083856cfda0f4 quay.io/prom/prometheus@sha256:efd99a6be65885c07c559679a0df4ec709604bcdd8cd83f0d00a1a683b28fb6a]"""
        r = _cephadm.get_image_info_from_inspect(out, 'registry/prom/prometheus:latest')
        assert r == {
            'image_id': 'e935122ab143a64d92ed1fbb27d030cf6e2f0258207be1baf1b509c466aeeb42',
            'repo_digests': [
                'quay.io/prom/prometheus@sha256:e4ca62c0d62f3e886e684806dfe9d4e0cda60d54986898173c1083856cfda0f4',
                'quay.io/prom/prometheus@sha256:efd99a6be65885c07c559679a0df4ec709604bcdd8cd83f0d00a1a683b28fb6a',
            ]
        }


    def test_dict_get(self):
        from cephadmlib.data_utils import dict_get

        result = dict_get({'a': 1}, 'a', require=True)
        assert result == 1
        result = dict_get({'a': 1}, 'b')
        assert result is None
        result = dict_get({'a': 1}, 'b', default=2)
        assert result == 2

    def test_dict_get_error(self):
        from cephadmlib.data_utils import dict_get

        with pytest.raises(_cephadm.Error):
            dict_get({'a': 1}, 'b', require=True)

    def test_dict_get_join(self):
        from cephadmlib.data_utils import dict_get_join

        result = dict_get_join({'foo': ['a', 'b']}, 'foo')
        assert result == 'a\nb'
        result = dict_get_join({'foo': [1, 2]}, 'foo')
        assert result == '1\n2'
        result = dict_get_join({'bar': 'a'}, 'bar')
        assert result == 'a'
        result = dict_get_join({'a': 1}, 'a')
        assert result == 1

    @pytest.mark.parametrize(
        'params',
        [
            # make sure the right image is selected when container is found
            {
                'container_info': _container_info(
                    '935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972',
                    'registry.hub.docker.com/rkachach/ceph:custom-v0.5',
                    '514e6a882f6e74806a5856468489eeff8d7106095557578da96935e4d0ba4d9d',
                    '2022-04-19 13:45:20.97146228 +0000 UTC',
                    '',
                ),
                'images_output': (
                    '''quay.ceph.io/ceph-ci/ceph@sha256:87f200536bb887b36b959e887d5984dd7a3f008a23aa1f283ab55d48b22c6185|dad864ee21e9|main|2022-03-23 16:29:19 +0000 UTC
        quay.ceph.io/ceph-ci/ceph@sha256:b50b130fcda2a19f8507ddde3435bb4722266956e1858ac395c838bc1dcf1c0e|514e6a882f6e|pacific|2022-03-23 15:58:34 +0000 UTC
        quay.io/ceph/ceph@sha256:939a46c06b334e094901560c8346de33c00309e3e3968a2db240eb4897c6a508|666bbfa87e8d|v15.2.5|2020-09-16 14:15:15 +0000 UTC'''
                ),
                'expected': 'quay.ceph.io/ceph-ci/ceph@sha256:b50b130fcda2a19f8507ddde3435bb4722266956e1858ac395c838bc1dcf1c0e',
            },
            # make sure first valid image is used when no container_info is found
            {
                'images_output': (
                    '''quay.ceph.io/ceph-ci/ceph@sha256:87f200536bb887b36b959e887d5984dd7a3f008a23aa1f283ab55d48b22c6185|dad864ee21e9|main|2022-03-23 16:29:19 +0000 UTC
        quay.ceph.io/ceph-ci/ceph@sha256:b50b130fcda2a19f8507ddde3435bb4722266956e1858ac395c838bc1dcf1c0e|514e6a882f6e|pacific|2022-03-23 15:58:34 +0000 UTC
        quay.io/ceph/ceph@sha256:939a46c06b334e094901560c8346de33c00309e3e3968a2db240eb4897c6a508|666bbfa87e8d|v15.2.5|2020-09-16 14:15:15 +0000 UTC'''
                ),
                'expected': 'quay.ceph.io/ceph-ci/ceph@sha256:87f200536bb887b36b959e887d5984dd7a3f008a23aa1f283ab55d48b22c6185',
            },
            # make sure images without digest are discarded (no container_info is found)
            {
                'images_output': (
                    '''quay.ceph.io/ceph-ci/ceph@|||
        quay.io/ceph/ceph@|||
        quay.io/ceph/ceph@sha256:939a46c06b334e094901560c8346de33c00309e3e3968a2db240eb4897c6a508|666bbfa87e8d|v15.2.5|2020-09-16 14:15:15 +0000 UTC'''
                ),
                'expected': 'quay.io/ceph/ceph@sha256:939a46c06b334e094901560c8346de33c00309e3e3968a2db240eb4897c6a508',
            },
            # ceph images in local store do not match running instance
            # return a valid ceph image
            {
                'container_info': _container_info(
                    'a1bb549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972',
                    'quay.io/customceph/ceph:foobar',
                    'b2cc6a882f6e74806a5856468489eeff8d7106095557578da96935e4d0ba4d9d',
                    '2024-04-19 11:54:23.97146228 +0000 UTC',
                    '',
                ),
                'images_output': (
                    '''quay.ceph.io/ceph-ci/ceph@sha256:87f200536bb887b36b959e887d5984dd7a3f008a23aa1f283ab55d48b22c6185|dad864ee21e9|main|2024-05-08 12:09:33 +0000 UTC
quay.ceph.io/ceph-ci/ceph@sha256:eeddcc536bb887b36b959e887d5984dd7a3f008a23aa1f283ab55d48b22c6185|dad864ee21e9|pacific|2022-03-23 16:29:19 +0000 UTC
                    '''
                ),
                'expected': 'quay.ceph.io/ceph-ci/ceph@sha256:87f200536bb887b36b959e887d5984dd7a3f008a23aa1f283ab55d48b22c6185',
            },
            # ceph image in store have been pulled (new image) since daemon started
            {
                'container_info': _container_info(
                    '7487e763ce4a103a60292a33269bb39d0abfaf688c7793a78251ce6489a9c52d',
                    'quay.ceph.io/ceph-ci/ceph@sha256:863ae69e531b26a9cb609ecea17a477ef8f77aa11b2d398091d54c73a2464d29',
                    '1b58ca4f6dfd7553d99b923e6b7e8fd0ab4f8ca4db802b81c68de9b6c362ee7a',
                    '2025-01-17 11:00:44.361121326 -0500 EST',
                    '',
                ),
                'images_output': (
                    '''quay.ceph.io/ceph-ci/ceph@sha256:d6d1f4ab7148145467d9b632efc89d75710196434cba00aec5571b01e15b8a99|1e6f059b33d7|main|2025-01-21 16:54:41 +0000 UTC
<none>@sha256:863ae69e531b26a9cb609ecea17a477ef8f77aa11b2d398091d54c73a2464d29|1b58ca4f6dfd|<none>|2025-01-16 22:53:46 +0000 UTC
                    '''
                ),
                'expected': '1b58ca4f6dfd',  # YIKES!
            },
            # multiple ceph deamons
            {
                'containers': [
                    {
                        'name': 'osd.8',
                        '_container_info': _container_info(
                            '7487e763ce4a103a60292a33269bb39d0abfaf688c7793a78251ce6489a9c52d',
                            'quay.ceph.io/ceph-ci/ceph@sha256:863ae69e531b26a9cb609ecea17a477ef8f77aa11b2d398091d54c73a2464d29',
                            '1b58ca4f6dfd7553d99b923e6b7e8fd0ab4f8ca4db802b81c68de9b6c362ee7a',
                            '2025-01-17 11:00:44.361121326 -0500 EST',
                            '',
                        ),
                    },
                    {
                        'name': 'mgr.cep0.aofdsasdi',
                        '_container_info': _container_info(
                            '44ec17226ffd4824cdfebf0f8d628be9acb942ecbad47ae1699cfea38fb17f48',
                            'quay.ceph.io/ceph-ci/ceph@sha256:863ae69e531b26a9cb609ecea17a477ef8f77aa11b2d398091d54c73a2464d29',
                            'c17226ffd4824c0f7dfebf0f8d628be9acb942ecbad47ae1699cfea38fb17f48',
                            '2025-01-17 11:00:44.361121326 -0500 EST',
                            '',
                        ),
                    },
                ],
                'images_output': (
                    '''quay.ceph.io/ceph-ci/ceph@sha256:d6d1f4ab7148145467d9b632efc89d75710196434cba00aec5571b01e15b8a99|1e6f059b33d7|main|2025-01-21 16:54:41 +0000 UTC
quay.ceph.io/ceph-ci/ceph@sha256:8eb43767c40d3e2d8cdb7577904f5f0b94373afe2dde29672c2b0001bd098789|c17226ffd482|test|2025-01-21 16:54:41 +0000 UTC
                    '''
                ),
                'expected': 'quay.ceph.io/ceph-ci/ceph@sha256:8eb43767c40d3e2d8cdb7577904f5f0b94373afe2dde29672c2b0001bd098789',
            },
            # named ceph deamon
            {
                'name': 'osd.8',
                'containers': [
                    {
                        'name': 'osd.8',
                        '_container_info': _container_info(
                            '7487e763ce4a103a60292a33269bb39d0abfaf688c7793a78251ce6489a9c52d',
                            'quay.ceph.io/ceph-ci/ceph@sha256:863ae69e531b26a9cb609ecea17a477ef8f77aa11b2d398091d54c73a2464d29',
                            '1b58ca4f6dfd7553d99b923e6b7e8fd0ab4f8ca4db802b81c68de9b6c362ee7a',
                            '2025-01-17 11:00:44.361121326 -0500 EST',
                            '',
                        ),
                    },
                    {
                        'name': 'mgr.cep0.aofdsasdi',
                        '_container_info': _container_info(
                            '44ec17226ffd4824cdfebf0f8d628be9acb942ecbad47ae1699cfea38fb17f48',
                            'quay.ceph.io/ceph-ci/ceph@sha256:863ae69e531b26a9cb609ecea17a477ef8f77aa11b2d398091d54c73a2464d29',
                            'c17226ffd4824c0f7dfebf0f8d628be9acb942ecbad47ae1699cfea38fb17f48',
                            '2025-01-17 11:00:44.361121326 -0500 EST',
                            '',
                        ),
                    },
                ],
                'images_output': (
                    '''quay.ceph.io/ceph-ci/ceph@sha256:d6d1f4ab7148145467d9b632efc89d75710196434cba00aec5571b01e15b8a99|1b58ca4f6df|main|2025-01-21 16:54:41 +0000 UTC
quay.ceph.io/ceph-ci/ceph@sha256:8eb43767c40d3e2d8cdb7577904f5f0b94373afe2dde29672c2b0001bd098789|c17226ffd482|test|2025-01-21 16:54:41 +0000 UTC
                    '''
                ),
                'expected': 'quay.ceph.io/ceph-ci/ceph@sha256:d6d1f4ab7148145467d9b632efc89d75710196434cba00aec5571b01e15b8a99',
            },
            # named ceph deamon image unavailable
            {
                'name': 'osd.8',
                'containers': [
                    {
                        'name': 'osd.8',
                        '_container_info': _container_info(
                            '7487e763ce4a103a60292a33269bb39d0abfaf688c7793a78251ce6489a9c52d',
                            'quay.ceph.io/ceph-ci/ceph@sha256:863ae69e531b26a9cb609ecea17a477ef8f77aa11b2d398091d54c73a2464d29',
                            'ccdb1b58cdfd7553d99b923e6b7e8fd0ab4f8ca4db802b81c68de9b6c362ee7a',
                            '2025-01-17 11:00:44.361121326 -0500 EST',
                            '',
                        ),
                    },
                    {
                        'name': 'mgr.cep0.aofdsasdi',
                        '_container_info': _container_info(
                            '44ec17226ffd4824cdfebf0f8d628be9acb942ecbad47ae1699cfea38fb17f48',
                            'quay.ceph.io/ceph-ci/ceph@sha256:863ae69e531b26a9cb609ecea17a477ef8f77aa11b2d398091d54c73a2464d29',
                            'c17226ffd4824c0f7dfebf0f8d628be9acb942ecbad47ae1699cfea38fb17f48',
                            '2025-01-17 11:00:44.361121326 -0500 EST',
                            '',
                        ),
                    },
                ],
                'images_output': (
                    '''quay.ceph.io/ceph-ci/ceph@sha256:d6d1f4ab7148145467d9b632efc89d75710196434cba00aec5571b01e15b8a99|1b58ca4f6df|main|2025-01-21 16:54:41 +0000 UTC
quay.ceph.io/ceph-ci/ceph@sha256:8eb43767c40d3e2d8cdb7577904f5f0b94373afe2dde29672c2b0001bd098789|c17226ffd482|test|2025-01-21 16:54:41 +0000 UTC
                    '''
                ),
                'expected': 'quay.ceph.io/ceph-ci/ceph@sha256:8eb43767c40d3e2d8cdb7577904f5f0b94373afe2dde29672c2b0001bd098789',
            },
        ],
    )
    def test_infer_local_ceph_image(self, params, funkypatch):
        ctx = _cephadm.CephadmContext()
        ctx.fsid = '00000000-0000-0000-0000-0000deadbeez'
        ctx.container_engine = mock_podman()

        cinfo = params.get('container_info', None)
        containers = params.get('containers', [])
        assert not (
            cinfo and containers
        ), "test params must only have either cinfo OR containers"
        if not containers and cinfo:
            containers = [{'_container_info': cinfo, 'name': 'mon.foo'}]
        if params.get('name', None):
            ctx.name = params['name']

        out = params.get('images_output', '')
        expected = params.get('expected', None)
        funkypatch.patch('cephadmlib.call_wrappers.call').return_value = (
            out,
            '',
            0,
        )
        funkypatch.patch(
            'cephadmlib.listing_updaters.CoreStatusUpdater'
        )().expand.side_effect = lambda ctx, v: v
        funkypatch.patch(
            'cephadmlib.listing.daemons_matching'
        ).return_value = containers
        image = _cephadm.infer_local_ceph_image(ctx, ctx.container_engine)
        assert image == expected

    def test_infer_local_ceph_image_no_cinfo(self, funkypatch):
        ctx = _cephadm.CephadmContext()
        ctx.fsid = '00000000-0000-0000-0000-0000deadbeez'
        ctx.container_engine = mock_podman()

        out = """quay.ceph.io/ceph-ci/ceph@sha256:d6d1f4ab7148145467d9b632efc89d75710196434cba00aec5571b01e15b8a99|1b58ca4f6df|test|2025-01-21 16:54:41 +0000 UTC
quay.ceph.io/ceph-ci/ceph@sha256:8eb43767c40d3e2d8cdb7577904f5f0b94373afe2dde29672c2b0001bd098789|c17226ffd482|test|2025-01-22 16:54:41 +0000 UTC"""
        funkypatch.patch('cephadmlib.call_wrappers.call').return_value = (
            out,
            '',
            0,
        )
        funkypatch.patch(
            'cephadmlib.listing_updaters.CoreStatusUpdater'
        )().expand.side_effect = lambda ctx, v: v
        funkypatch.patch(
            'cephadmlib.listing.daemons_matching'
        ).return_value = [
            {'_container_info': None, 'name': 'mon.vm-00'},
            {'_container_info': None, 'name': 'mgr.vm-00.cdjeee'}
        ]
        image = _cephadm.infer_local_ceph_image(ctx, ctx.container_engine)
        assert image == 'quay.ceph.io/ceph-ci/ceph@sha256:8eb43767c40d3e2d8cdb7577904f5f0b94373afe2dde29672c2b0001bd098789'

    @pytest.mark.parametrize('daemon_filter, by_name, daemon_list, container_stats, output',
        [
            # get container info by type ('mon')
            (
                'mon',
                False,
                [
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                    {'name': 'mgr.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                ("935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972", "registry.hub.docker.com/rkachach/ceph:custom-v0.5", "666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4", "2022-04-19 13:45:20.97146228 +0000 UTC", ""
                 ),
                _container_info('935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972',
                                 'registry.hub.docker.com/rkachach/ceph:custom-v0.5',
                                 '666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4',
                                 '2022-04-19 13:45:20.97146228 +0000 UTC',
                                 '')
            ),
            # get container info by name ('mon.ceph-node-0')
            (
                'mon.ceph-node-0',
                True,
                [
                    {'name': 'mgr.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                ("935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972", "registry.hub.docker.com/rkachach/ceph:custom-v0.5", "666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4", "2022-04-19 13:45:20.97146228 +0000 UTC", ""
                 ),
                _container_info('935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972',
                                 'registry.hub.docker.com/rkachach/ceph:custom-v0.5',
                                 '666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4',
                                 '2022-04-19 13:45:20.97146228 +0000 UTC',
                                 '')
            ),
            # get container info by name (same daemon but two different fsids)
            (
                'mon.ceph-node-0',
                True,
                [
                    {'name': 'mon.ceph-node-0', 'fsid': '10000000-0000-0000-0000-0000deadbeef'},
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                ("935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972", "registry.hub.docker.com/rkachach/ceph:custom-v0.5", "666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4", "2022-04-19 13:45:20.97146228 +0000 UTC", ""
                 ),
                _container_info('935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972',
                                 'registry.hub.docker.com/rkachach/ceph:custom-v0.5',
                                 '666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4',
                                 '2022-04-19 13:45:20.97146228 +0000 UTC',
                                 '')
            ),
            # get container info by type (bad container stats: 127 code)
            (
                'mon',
                False,
                [
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-FFFF-0000-0000-0000deadbeef'},
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                None,
                None
            ),
            # get container info by name (bad container stats: 127 code)
            (
                'mon.ceph-node-0',
                True,
                [
                    {'name': 'mgr.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                None,
                None
            ),
            # get container info by invalid name (doens't contain '.')
            (
                'mon-ceph-node-0',
                True,
                [
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                ("935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972", "registry.hub.docker.com/rkachach/ceph:custom-v0.5", "666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4", "2022-04-19 13:45:20.97146228 +0000 UTC", ""
                 ),
                None
            ),
            # get container info by invalid name (empty)
            (
                '',
                True,
                [
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                ("935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972", "registry.hub.docker.com/rkachach/ceph:custom-v0.5", "666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4", "2022-04-19 13:45:20.97146228 +0000 UTC", ""
                 ),
                None
            ),
            # get container info by invalid type (empty)
            (
                '',
                False,
                [
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                ("935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972", "registry.hub.docker.com/rkachach/ceph:custom-v0.5", "666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4", "2022-04-19 13:45:20.97146228 +0000 UTC", ""
                 ),
                None
            ),
            # get container info by name: no match (invalid fsid)
            (
                'mon',
                False,
                [
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-1111-0000-0000-0000deadbeef'},
                    {'name': 'mon.ceph-node-0', 'fsid': '00000000-2222-0000-0000-0000deadbeef'},
                ],
                ("935b549714b8f007c6a4e29c758689cf9e8e69f2e0f51180506492974b90a972", "registry.hub.docker.com/rkachach/ceph:custom-v0.5", "666bbfa87e8df05702d6172cae11dd7bc48efb1d94f1b9e492952f19647199a4", "2022-04-19 13:45:20.97146228 +0000 UTC", ""
                ),
                None
            ),
            # get container info by name: no match
            (
                'mon.ceph-node-0',
                True,
                [],
                None,
                None
            ),
            # get container info by type: no match
            (
                'mgr',
                False,
                [],
                None,
                None
            ),
        ])
    def test_get_container_info(
        self,
        daemon_filter,
        by_name,
        daemon_list,
        container_stats,
        output,
        funkypatch,
    ):
        import cephadmlib.listing
        import cephadmlib.daemon_identity
        from cephadmlib.container_lookup import get_container_info

        ctx = _cephadm.CephadmContext()
        ctx.fsid = '00000000-0000-0000-0000-0000deadbeef'
        ctx.container_engine = mock_podman()

        def _dms(*args, **kwargs):
            for val in daemon_list:
                yield cephadmlib.listing.DaemonEntry(
                    cephadmlib.daemon_identity.DaemonIdentity.from_name(
                        val['fsid'], val['name']
                    ),
                    val,
                    '',
                )

        funkypatch.patch('cephadmlib.listing.daemons').side_effect = _dms
        funkypatch.patch('cephadmlib.systemd.check_unit').return_value = (
            True,
            'running' if container_stats else 'stopped',
            '',
        )
        funkypatch.patch('cephadmlib.call_wrappers.call').side_effect = (
            ValueError
        )
        cinfo = (
            _container_info(*container_stats)
            if container_stats
            else None
        )
        funkypatch.patch(
            'cephadmlib.container_types.get_container_stats'
        ).return_value = cinfo
        assert (
            get_container_info(ctx, daemon_filter, by_name) == output
        )

    def test_get_container_info_daemon_down(self, funkypatch):
        import cephadmlib.listing
        import cephadmlib.daemon_identity
        from cephadmlib.container_lookup import get_container_info

        funkypatch.patch('cephadmlib.systemd.check_unit').return_value = (True, 'stopped', '')
        funkypatch.patch('cephadmlib.call_wrappers.call').side_effect = ValueError
        _get_stats_by_name = funkypatch.patch('cephadmlib.container_engines.parsed_container_image_stats')
        _get_stats = funkypatch.patch('cephadmlib.container_types.get_container_stats')
        _daemons = funkypatch.patch('cephadmlib.listing.daemons')

        class FakeUpdater(cephadmlib.listing.NoOpDaemonStatusUpdater):
            def __init__(self, *args, **kwargs):
                pass
        funkypatch.patch('cephadmlib.listing_updaters.CoreStatusUpdater', dest=FakeUpdater)

        ctx = _cephadm.CephadmContext()
        ctx.fsid = '5e39c134-dfc5-11ee-a344-5254000ee071'
        ctx.container_engine = mock_podman()

        # list_daemons output taken from cephadm ls of an
        # OSD that was stopped, with subsititutions
        # true -> True
        # null -> None
        down_osd_json = {
                "style": "cephadm:v1",
                "name": "osd.2",
                "fsid": "5e39c134-dfc5-11ee-a344-5254000ee071",
                "systemd_unit": "ceph-5e39c134-dfc5-11ee-a344-5254000ee071@osd.2",
                "enabled": True,
                "state": "stopped",
                "service_name": "osd.foo",
                "ports": [],
                "ip": None,
                "deployed_by": [
                    "quay.io/adk3798/ceph@sha256:7da0af22ce45aac97dff00125af590506d8e36ab97d78e5175149643562bfb0b"
                ],
                "rank": None,
                "rank_generation": None,
                "extra_container_args": None,
                "extra_entrypoint_args": None,
                "memory_request": None,
                "memory_limit": None,
                "container_id": None,
                "container_image_name": "quay.io/adk3798/ceph@sha256:7da0af22ce45aac97dff00125af590506d8e36ab97d78e5175149643562bfb0b",
                "container_image_id": None,
                "container_image_digests": None,
                "version": None,
                "started": None,
                "created": "2024-03-11T17:17:49.533757Z",
                "deployed": "2024-03-11T17:37:23.520061Z",
                "configured": "2024-03-11T17:37:28.494075Z"
        }

        _current_daemons = []
        def _dms(*args, **kwargs):
            for d in _current_daemons:
                ident = cephadmlib.daemon_identity.DaemonIdentity.from_name(d['fsid'], d['name'])
                yield cephadmlib.listing.DaemonEntry(ident, d, '')
        _daemons.side_effect = _dms
        _current_daemons[:] = [down_osd_json]

        expected_container_info = _container_info(
            container_id='',
            image_name='quay.io/adk3798/ceph@sha256:7da0af22ce45aac97dff00125af590506d8e36ab97d78e5175149643562bfb0b',
            image_id='a03c201ff4080204949932f367545cd381c4acee0d48dbc15f2eac1e35f22318',
            start='2023-11-28 21:34:38.045413692 +0000 UTC',
            version='')
        # refactoring get_container_stats_by_image_name into
        # parsed_container_image_stats has made this part of the test somewhat
        # redundant
        _get_stats_by_name.return_value = expected_container_info

        assert get_container_info(ctx, 'osd.2', by_name=True) == expected_container_info
        assert not _get_stats.called, 'only get_container_stats_by_image_name should have been called'

        # If there is one down and one up daemon of the same name, it should use the up one
        # In this case, we would be using the running container to get the image, so
        # all the info will come from the return value of get_container_stats, rather
        # than it partially being taken from the list_daemons output
        up_osd_json = copy.deepcopy(down_osd_json)
        up_osd_json['state'] = 'running'
        _get_stats.return_value = _container_info('container_id', 'image_name','image_id','the_past','')
        _current_daemons[:] = [down_osd_json, up_osd_json]

        expected_container_info = _container_info(
            container_id='container_id',
            image_name='image_name',
            image_id='image_id',
            start='the_past',
            version='')

        assert get_container_info(ctx, 'osd.2', by_name=True) == expected_container_info

    def test_should_log_to_journald(self):
        from cephadmlib import context_getters

        ctx = _cephadm.CephadmContext()
        # explicit
        ctx.log_to_journald = True
        assert context_getters.should_log_to_journald(ctx)

        ctx.log_to_journald = None
        # enable if podman support --cgroup=split
        ctx.container_engine = mock_podman()
        ctx.container_engine.version = (2, 1, 0)
        assert context_getters.should_log_to_journald(ctx)

        # disable on old podman
        ctx.container_engine.version = (2, 0, 0)
        assert not context_getters.should_log_to_journald(ctx)

        # disable on docker
        ctx.container_engine = mock_docker()
        assert not context_getters.should_log_to_journald(ctx)

    def test_normalize_image_digest(self):
        s = 'myhostname:5000/ceph/ceph@sha256:753886ad9049004395ae990fbb9b096923b5a518b819283141ee8716ddf55ad1'
        assert _cephadm.normalize_image_digest(s) == s

        s = 'ceph/ceph:latest'
        assert _cephadm.normalize_image_digest(s) == f'{DEFAULT_REGISTRY}/{s}'

    @pytest.mark.parametrize('fsid, ceph_conf, list_daemons, result, err, ',
        [
            (
                None,
                None,
                [],
                None,
                None,
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                [],
                '00000000-0000-0000-0000-0000deadbeef',
                None,
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                [
                    {'fsid': '10000000-0000-0000-0000-0000deadbeef'},
                    {'fsid': '20000000-0000-0000-0000-0000deadbeef'},
                ],
                '00000000-0000-0000-0000-0000deadbeef',
                None,
            ),
            (
                None,
                None,
                [
                    {'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                '00000000-0000-0000-0000-0000deadbeef',
                None,
            ),
            (
                None,
                None,
                [
                    {'fsid': '10000000-0000-0000-0000-0000deadbeef'},
                    {'fsid': '20000000-0000-0000-0000-0000deadbeef'},
                ],
                None,
                r'Cannot infer an fsid',
            ),
            (
                None,
                get_ceph_conf(fsid='00000000-0000-0000-0000-0000deadbeef'),
                [],
                '00000000-0000-0000-0000-0000deadbeef',
                None,
            ),
            (
                None,
                get_ceph_conf(fsid='00000000-0000-0000-0000-0000deadbeef'),
                [
                    {'fsid': '00000000-0000-0000-0000-0000deadbeef'},
                ],
                '00000000-0000-0000-0000-0000deadbeef',
                None,
            ),
            (
                None,
                get_ceph_conf(fsid='00000000-0000-0000-0000-0000deadbeef'),
                [
                    {'fsid': '10000000-0000-0000-0000-0000deadbeef'},
                    {'fsid': '20000000-0000-0000-0000-0000deadbeef'},
                ],
                None,
                r'Cannot infer an fsid',
            ),
        ])
    def test_infer_fsid(self, fsid, ceph_conf, list_daemons, result, err, cephadm_fs, funkypatch):
        funkypatch.patch('cephadm.logger')
        funkypatch.patch('cephadm.call')
        # build the context
        ctx = _cephadm.CephadmContext()
        ctx.fsid = fsid

        # mock the decorator
        mock_fn = mock.Mock()
        mock_fn.return_value = 0
        infer_fsid = _cephadm.infer_fsid(mock_fn)

        # mock the ceph.conf file content
        if ceph_conf:
            f = cephadm_fs.create_file('ceph.conf', contents=ceph_conf)
            ctx.config = f.path

        # test
        funkypatch.patch(
            'cephadmlib.listing.daemons_summary'
        ).return_value = list_daemons
        with mock.patch('cephadm.list_daemons', return_value=list_daemons):
            if err:
                with pytest.raises(_cephadm.Error, match=err):
                    infer_fsid(ctx)
            else:
                infer_fsid(ctx)
            assert ctx.fsid == result

    @pytest.mark.parametrize('fsid, other_conf_files, config, name, list_daemons, result, ',
        [
            # per cluster conf has more precedence than default conf
            (
                '00000000-0000-0000-0000-0000deadbeef',
                [_cephadm.CEPH_DEFAULT_CONF],
                None,
                None,
                [],
                '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/config/ceph.conf',
            ),
            # mon daemon conf has more precedence than cluster conf and default conf
            (
                '00000000-0000-0000-0000-0000deadbeef',
                ['/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/config/ceph.conf',
                 _cephadm.CEPH_DEFAULT_CONF],
                None,
                None,
                [{'name': 'mon.a', 'fsid': '00000000-0000-0000-0000-0000deadbeef', 'style': 'cephadm:v1'}],
                '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/mon.a/config',
            ),
            # daemon conf (--name option) has more precedence than cluster, default and mon conf
            (
                '00000000-0000-0000-0000-0000deadbeef',
                ['/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/config/ceph.conf',
                 '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/mon.a/config',
                 _cephadm.CEPH_DEFAULT_CONF],
                None,
                'osd.0',
                [{'name': 'mon.a', 'fsid': '00000000-0000-0000-0000-0000deadbeef', 'style': 'cephadm:v1'},
                 {'name': 'osd.0', 'fsid': '00000000-0000-0000-0000-0000deadbeef'}],
                '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/osd.0/config',
            ),
            # user provided conf ('/foo/ceph.conf') more precedence than any other conf
            (
                '00000000-0000-0000-0000-0000deadbeef',
                ['/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/config/ceph.conf',
                 _cephadm.CEPH_DEFAULT_CONF,
                 '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/mon.a/config'],
                '/foo/ceph.conf',
                None,
                [{'name': 'mon.a', 'fsid': '00000000-0000-0000-0000-0000deadbeef', 'style': 'cephadm:v1'}],
                '/foo/ceph.conf',
            ),
        ])
    @mock.patch('cephadm.call')
    @mock.patch('cephadm.logger')
    def test_infer_config_precedence(self, _logger, _call, other_conf_files, fsid, config, name, list_daemons, result, cephadm_fs):
        # build the context
        ctx = _cephadm.CephadmContext()
        ctx.fsid = fsid
        ctx.config = config
        ctx.name = name

        # mock the decorator
        mock_fn = mock.Mock()
        mock_fn.return_value = 0
        infer_config = _cephadm.infer_config(mock_fn)

        # mock the config file
        cephadm_fs.create_file(result)

        # mock other potential config files
        for f in other_conf_files:
            cephadm_fs.create_file(f)

        # test
        with mock.patch('cephadm.list_daemons', return_value=list_daemons):
            infer_config(ctx)
            assert ctx.config == result

    @pytest.mark.parametrize('fsid, config, name, list_daemons, result, ',
        [
            (
                None,
                '/foo/bar.conf',
                None,
                [],
                '/foo/bar.conf',
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                None,
                [],
                _cephadm.CEPH_DEFAULT_CONF,
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                None,
                [],
                '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/config/ceph.conf',
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                None,
                [{'name': 'mon.a', 'fsid': '00000000-0000-0000-0000-0000deadbeef', 'style': 'cephadm:v1'}],
                '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/mon.a/config',
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                None,
                [{'name': 'mon.a', 'fsid': 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'style': 'cephadm:v1'}],
                _cephadm.CEPH_DEFAULT_CONF,
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                None,
                [{'name': 'mon.a', 'fsid': '00000000-0000-0000-0000-0000deadbeef', 'style': 'legacy'}],
                _cephadm.CEPH_DEFAULT_CONF,
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                None,
                [{'name': 'osd.0'}],
                _cephadm.CEPH_DEFAULT_CONF,
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                '/foo/bar.conf',
                'mon.a',
                [{'name': 'mon.a', 'style': 'cephadm:v1'}],
                '/foo/bar.conf',
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                'mon.a',
                [],
                '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/mon.a/config',
            ),
            (
                '00000000-0000-0000-0000-0000deadbeef',
                None,
                'osd.0',
                [],
                '/var/lib/ceph/00000000-0000-0000-0000-0000deadbeef/osd.0/config',
            ),
            (
                None,
                None,
                None,
                [],
                _cephadm.CEPH_DEFAULT_CONF,
            ),
        ])
    @mock.patch('cephadm.call')
    @mock.patch('cephadm.logger')
    def test_infer_config(self, _logger, _call, fsid, config, name, list_daemons, result, cephadm_fs):
        # build the context
        ctx = _cephadm.CephadmContext()
        ctx.fsid = fsid
        ctx.config = config
        ctx.name = name

        # mock the decorator
        mock_fn = mock.Mock()
        mock_fn.return_value = 0
        infer_config = _cephadm.infer_config(mock_fn)

        # mock the config file
        cephadm_fs.create_file(result)

        # test
        with mock.patch('cephadm.list_daemons', return_value=list_daemons):
            infer_config(ctx)
            assert ctx.config == result

    @mock.patch('cephadmlib.call_wrappers.call')
    def test_extract_uid_gid_fail(self, _call):
        err = """Error: container_linux.go:370: starting container process caused: process_linux.go:459: container init caused: process_linux.go:422: setting cgroup config for procHooks process caused: Unit libpod-056038e1126191fba41d8a037275136f2d7aeec9710b9ee
ff792c06d8544b983.scope not found.: OCI runtime error"""
        _call.return_value = ('', err, 127)
        ctx = _cephadm.CephadmContext()
        ctx.container_engine = mock_podman()
        with pytest.raises(_cephadm.Error, match='OCI'):
            _cephadm.extract_uid_gid(ctx)

    @pytest.mark.parametrize('test_input, expected', [
        ([_cephadm.make_fsid(), _cephadm.make_fsid(), _cephadm.make_fsid()], 3),
        ([_cephadm.make_fsid(), 'invalid-fsid', _cephadm.make_fsid(), '0b87e50c-8e77-11ec-b890-'], 2),
        (['f6860ec2-8e76-11ec-', '0b87e50c-8e77-11ec-b890-', ''], 0),
        ([], 0),
    ])
    def test_get_ceph_cluster_count(self, test_input, expected):
        ctx = _cephadm.CephadmContext()
        with mock.patch('os.path.isdir', return_value=True):
            with mock.patch('os.listdir', return_value=test_input):
                assert _cephadm.get_ceph_cluster_count(ctx) == expected

    def test_get_ceph_cluster_count_missing_datadir(self):
        ctx = _cephadm.CephadmContext()
        with mock.patch('os.path.isdir', return_value=False):
            assert _cephadm.get_ceph_cluster_count(ctx) == 0

    def test_set_image_minimize_config(self):
        def throw_cmd(cmd):
            raise _cephadm.Error(' '.join(cmd))
        ctx = _cephadm.CephadmContext()
        ctx.image = 'test_image'
        ctx.no_minimize_config = True
        fake_cli = lambda cmd, __=None, ___=None: throw_cmd(cmd)
        with pytest.raises(_cephadm.Error, match='config set global container_image test_image'):
            _cephadm.finish_bootstrap_config(
                ctx=ctx,
                fsid=_cephadm.make_fsid(),
                config='',
                mon_id='a', mon_dir='mon_dir',
                mon_network=None, ipv6=False,
                cli=fake_cli,
                cluster_network=None,
                ipv6_cluster_network=False
            )


class TestMaintenance:
    systemd_target = "ceph.00000000-0000-0000-0000-000000c0ffee.target"
    fsid = '0ea8cdd0-1bbf-11ec-a9c7-5254002763fa'

    def test_systemd_target_OK(self, tmp_path):
        base = tmp_path
        wants = base / "ceph.target.wants"
        wants.mkdir()
        target = wants / TestMaintenance.systemd_target
        target.touch()
        ctx = _cephadm.CephadmContext()
        ctx.unit_dir = str(base)

        assert _cephadm.systemd_target_state(ctx, target.name)

    def test_systemd_target_NOTOK(self, tmp_path):
        base = tmp_path
        ctx = _cephadm.CephadmContext()
        ctx.unit_dir = str(base)
        assert not _cephadm.systemd_target_state(ctx, TestMaintenance.systemd_target)

    def test_parser_OK(self):
        args = _cephadm._parse_args(['host-maintenance', 'enter'])
        assert args.maintenance_action == 'enter'

    def test_parser_BAD(self):
        with pytest.raises(SystemExit):
            _cephadm._parse_args(['host-maintenance', 'wah'])

    @mock.patch('os.listdir', return_value=[])
    @mock.patch('cephadm.call')
    @mock.patch('cephadm.logger')
    @mock.patch('cephadm.systemd_target_state')
    def test_enter_failure_1(self, _target_state, _logger, _call, _listdir):
        _call.return_value = '', '', 999
        _target_state.return_value = True
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['host-maintenance', 'enter', '--fsid', TestMaintenance.fsid])
        ctx.container_engine = mock_podman()
        retval = _cephadm.change_maintenance_mode(ctx)
        assert retval.startswith('failed')

    @mock.patch('os.listdir', return_value=[])
    @mock.patch('cephadm.call')
    @mock.patch('cephadm.logger')
    @mock.patch('cephadm.systemd_target_state')
    def test_enter_failure_2(self, _target_state, _logger, _call, _listdir):
        _call.side_effect = [('', '', 0), ('', '', 999), ('', '', 0), ('', '', 999)]
        _target_state.return_value = True
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['host-maintenance', 'enter', '--fsid', TestMaintenance.fsid])
        ctx.container_engine = mock_podman()
        retval = _cephadm.change_maintenance_mode(ctx)
        assert retval.startswith('failed')

    @mock.patch('os.listdir', return_value=[])
    @mock.patch('cephadm.call')
    @mock.patch('cephadm.logger')
    @mock.patch('cephadm.systemd_target_state')
    @mock.patch('cephadm.target_exists')
    def test_exit_failure_1(self, _target_exists, _target_state, _logger, _call, _listdir):
        _call.return_value = '', '', 999
        _target_state.return_value = False
        _target_exists.return_value = True
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['host-maintenance', 'exit', '--fsid', TestMaintenance.fsid])
        ctx.container_engine = mock_podman()
        retval = _cephadm.change_maintenance_mode(ctx)
        assert retval.startswith('failed')

    @mock.patch('os.listdir', return_value=[])
    @mock.patch('cephadm.call')
    @mock.patch('cephadm.logger')
    @mock.patch('cephadm.systemd_target_state')
    @mock.patch('cephadm.target_exists')
    def test_exit_failure_2(self, _target_exists, _target_state, _logger, _call, _listdir):
        _call.side_effect = [('', '', 0), ('', '', 999), ('', '', 0), ('', '', 999)]
        _target_state.return_value = False
        _target_exists.return_value = True
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['host-maintenance', 'exit', '--fsid', TestMaintenance.fsid])
        ctx.container_engine = mock_podman()
        retval = _cephadm.change_maintenance_mode(ctx)
        assert retval.startswith('failed')


class TestMaintenanceExitDisabledServices(object):
    fsid = '00000000-0000-0000-0000-000000000001'

    @staticmethod
    def _nfs_daemon_entry(fsid: str):
        from cephadmlib.daemon_identity import DaemonIdentity
        from cephadmlib.listing import DaemonEntry

        identity = DaemonIdentity.from_name(fsid, 'nfs.foo.host1')
        return DaemonEntry(
            identity=identity,
            status={
                'style': 'cephadm:v1',
                'name': 'nfs.foo.host1',
                'fsid': fsid,
                'systemd_unit': identity.unit_name,
            },
            data_dir='/var/lib/ceph',
        )

    @mock.patch('cephadmlib.systemd.call')
    def test_start_disabled_services_after_maintenance_exit(self, _call):
        from cephadmlib.systemd import start_disabled_services_after_maintenance_exit

        ctx = _cephadm.CephadmContext()
        ctx.fsid = self.fsid
        entry = self._nfs_daemon_entry(self.fsid)
        nfs_unit = entry.identity.unit_name
        with mock.patch('cephadmlib.systemd.daemons_matching', return_value=[entry]):
            _call.return_value = '', '', 0
            start_disabled_services_after_maintenance_exit(ctx)
        _call.assert_any_call(
            ctx, ['systemctl', 'start', nfs_unit],
            verbosity=_cephadm.CallVerbosity.DEBUG)

    @mock.patch('os.listdir', return_value=[])
    @mock.patch('cephadmlib.systemd.daemons_matching')
    @mock.patch('cephadmlib.systemd.call')
    @mock.patch('cephadm.call')
    @mock.patch('cephadm.logger')
    @mock.patch('cephadm.systemd_target_state')
    @mock.patch('cephadm.target_exists')
    def test_exit_starts_disabled_services(
            self, _target_exists, _target_state, _logger, _cephadm_call,
            _systemd_call, _daemons_matching, _listdir):
        entry = self._nfs_daemon_entry(TestMaintenance.fsid)
        nfs_unit = entry.identity.unit_name

        def _matching(ctx, fsid=None, daemon_type=None):
            if daemon_type == 'nfs':
                return [entry]
            return []

        _daemons_matching.side_effect = _matching
        _cephadm_call.side_effect = [('', '', 0), ('', '', 0)]
        _systemd_call.return_value = '', '', 0
        _target_state.return_value = False
        _target_exists.return_value = True
        ctx: _cephadm.CephadmContext = _cephadm.cephadm_init_ctx(
            ['host-maintenance', 'exit', '--fsid', TestMaintenance.fsid])
        ctx.container_engine = mock_podman()
        retval = _cephadm.change_maintenance_mode(ctx)
        assert retval.startswith('success')
        _systemd_call.assert_any_call(
            ctx, ['systemctl', 'start', nfs_unit],
            verbosity=_cephadm.CallVerbosity.DEBUG)


class TestMonitoring(object):
    @mock.patch('cephadmlib.daemons.monitoring.call')
    def test_get_version_alertmanager(self, _call):
        from cephadmlib.daemons import monitoring

        ctx = _cephadm.CephadmContext()
        ctx.container_engine = mock_podman()
        daemon_type = 'alertmanager'

        # binary `prometheus`
        _call.return_value = '', '{}, version 0.16.1'.format(daemon_type), 0
        version = monitoring.Monitoring.get_version(ctx, 'container_id', daemon_type)
        assert version == '0.16.1'

        # binary `prometheus-alertmanager`
        _call.side_effect = (
            ('', '', 1),
            ('', '{}, version 0.16.1'.format(daemon_type), 0),
        )
        version = _cephadm.Monitoring.get_version(ctx, 'container_id', daemon_type)
        assert version == '0.16.1'

    @mock.patch('cephadmlib.daemons.monitoring.call')
    def test_get_version_prometheus(self, _call):
        from cephadmlib.daemons import monitoring

        ctx = _cephadm.CephadmContext()
        ctx.container_engine = mock_podman()
        daemon_type = 'prometheus'
        _call.return_value = '', '{}, version 0.16.1'.format(daemon_type), 0
        version = monitoring.Monitoring.get_version(ctx, 'container_id', daemon_type)
        assert version == '0.16.1'

    def test_prometheus_external_url(self):
        ctx = _cephadm.CephadmContext()
        ctx.config_json = json.dumps({'files': {}, 'retention_time': '15d'})
        daemon_type = 'prometheus'
        daemon_id = 'home'
        fsid = 'aaf5a720-13fe-4a3b-82b9-2d99b7fd9704'
        args = _cephadm.Monitoring.create(
            ctx, _cephadm.DaemonIdentity(fsid, daemon_type, daemon_id)
        ).get_daemon_args()
        assert any([x.startswith('--web.external-url=http://') for x in args])

    @mock.patch('cephadmlib.daemons.monitoring.call')
    def test_get_version_node_exporter(self, _call):
        from cephadmlib.daemons import monitoring

        ctx = _cephadm.CephadmContext()
        ctx.container_engine = mock_podman()
        daemon_type = 'node-exporter'
        _call.return_value = '', '{}, version 0.16.1'.format(daemon_type.replace('-', '_')), 0
        version = monitoring.Monitoring.get_version(ctx, 'container_id', daemon_type)
        assert version == '0.16.1'

    def test_create_daemon_dirs_prometheus(self, cephadm_fs):
        """
        Ensures the required and optional files given in the configuration are
        created and mapped correctly inside the container. Tests absolute and
        relative file paths given in the configuration.
        """

        fsid = 'aaf5a720-13fe-4a3b-82b9-2d99b7fd9704'
        daemon_type = 'prometheus'
        uid, gid = 50, 50
        daemon_id = 'home'
        ctx = _cephadm.CephadmContext()
        ctx.data_dir = '/somedir'
        ctx.config_json = json.dumps({
            'files': {
                'prometheus.yml': 'foo',
                '/etc/prometheus/alerting/ceph_alerts.yml': 'bar'
            }
        })

        _cephadm.create_daemon_dirs(
            ctx,
            _cephadm.DaemonIdentity(fsid, daemon_type, daemon_id),
            uid,
            gid,
            config=None,
            keyring=None,
        )

        prefix = '{data_dir}/{fsid}/{daemon_type}.{daemon_id}'.format(
            data_dir=ctx.data_dir,
            fsid=fsid,
            daemon_type=daemon_type,
            daemon_id=daemon_id
        )

        expected = {
            'etc/prometheus/prometheus.yml': 'foo',
            'etc/prometheus/alerting/ceph_alerts.yml': 'bar',
        }

        for file,content in expected.items():
            file = os.path.join(prefix, file)
            assert os.path.exists(file)
            with open(file) as f:
                assert f.read() == content

        # assert uid/gid after redeploy
        new_uid = uid+1
        new_gid = gid+1
        _cephadm.create_daemon_dirs(
            ctx,
            _cephadm.DaemonIdentity(fsid, daemon_type, daemon_id),
            new_uid,
            new_gid,
            config=None,
            keyring=None,
        )
        for file,content in expected.items():
            file = os.path.join(prefix, file)
            assert os.stat(file).st_uid == new_uid
            assert os.stat(file).st_gid == new_gid


class TestBootstrap(object):

    @staticmethod
    def _get_cmd(*args):
        return [
            'bootstrap',
            '--allow-mismatched-release',
            '--skip-prepare-host',
            '--skip-dashboard',
            *args,
        ]


###############################################3

    def test_config(self, cephadm_fs, funkypatch):
        funkypatch.patch('cephadmlib.systemd.call')

        conf_file = 'foo'
        cmd = self._get_cmd(
            '--mon-ip', '192.168.1.1',
            '--skip-mon-network',
            '--config', conf_file,
        )

        with bootstrap_test_ctx(cmd) as ctx:
            msg = r'No such file or directory'
            with pytest.raises(_cephadm.Error, match=msg):
                _cephadm.command_bootstrap(ctx)

        cephadm_fs.create_file(conf_file)
        with bootstrap_test_ctx(cmd) as ctx:
            retval = _cephadm.command_bootstrap(ctx)
            assert retval == 0

    def test_no_mon_addr(self, cephadm_fs, funkypatch):
        funkypatch.patch('cephadmlib.systemd.call')

        cmd = self._get_cmd()
        with pytest.raises(SystemExit) as exc_info:
            with bootstrap_test_ctx(cmd):
                pass
        assert exc_info.value.code == 2

    def test_skip_mon_network(self, cephadm_fs, funkypatch):
        funkypatch.patch('cephadmlib.systemd.call')
        cmd = self._get_cmd('--mon-ip', '192.168.1.1')

        with bootstrap_test_ctx(cmd, list_networks={}) as ctx:
            msg = r'--skip-mon-network'
            with pytest.raises(_cephadm.Error, match=msg):
                _cephadm.command_bootstrap(ctx)

        cmd += ['--skip-mon-network']
        with bootstrap_test_ctx(cmd, list_networks={}) as ctx:
            retval = _cephadm.command_bootstrap(ctx)
            assert retval == 0

    @pytest.mark.parametrize('mon_ip, list_networks, result',
        [
            # IPv4
            (
                'eth0',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                False,
            ),
            (
                '0.0.0.0',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                False,
            ),
            (
                '192.168.1.0',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                False,
            ),
            (
                '192.168.1.1',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                True,
            ),
            (
                '192.168.1.1:1234',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                True,
            ),
            (
                '192.168.1.1:0123',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                True,
            ),
            # IPv6
            (
                '::',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                False,
            ),
            (
                '::ffff:192.168.1.0',
                {"ffff::/64": {"eth0": ["::ffff:c0a8:101"]}},
                False,
            ),
            (
                '::ffff:192.168.1.1',
                {"ffff::/64": {"eth0": ["::ffff:c0a8:101"]}},
                True,
            ),
            (
                '::ffff:c0a8:101',
                {"ffff::/64": {"eth0": ["::ffff:c0a8:101"]}},
                True,
            ),
            (
                '[::ffff:c0a8:101]:1234',
                {"ffff::/64": {"eth0": ["::ffff:c0a8:101"]}},
                True,
            ),
            (
                '[::ffff:c0a8:101]:0123',
                {"ffff::/64": {"eth0": ["::ffff:c0a8:101"]}},
                True,
            ),
            (
                '0000:0000:0000:0000:0000:FFFF:C0A8:0101',
                {"ffff::/64": {"eth0": ["::ffff:c0a8:101"]}},
                True,
            ),
        ])
    def test_mon_ip(self, mon_ip, list_networks, result, cephadm_fs, funkypatch):
        funkypatch.patch('cephadmlib.systemd.call')

        cmd = self._get_cmd('--mon-ip', mon_ip)
        if not result:
            with bootstrap_test_ctx(cmd, list_networks=list_networks) as ctx:
                msg = r'--skip-mon-network'
                with pytest.raises(_cephadm.Error, match=msg):
                    _cephadm.command_bootstrap(ctx)
        else:
            with bootstrap_test_ctx(cmd, list_networks=list_networks) as ctx:
                retval = _cephadm.command_bootstrap(ctx)
                assert retval == 0

    @pytest.mark.parametrize('mon_addrv, list_networks, err',
        [
            # IPv4
            (
                '192.168.1.1',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                r'must use square brackets',
            ),
            (
                '[192.168.1.1]',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                r'must include port number',
            ),
            (
                '[192.168.1.1:1234]',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                None,
            ),
            (
                '[192.168.1.1:0123]',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                None,
            ),
            (
                '[v2:192.168.1.1:3300,v1:192.168.1.1:6789]',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                None,
            ),
            # IPv6
            (
                '[::ffff:192.168.1.1:1234]',
                {'ffff::/64': {'eth0': ['::ffff:c0a8:101']}},
                None,
            ),
            (
                '[::ffff:192.168.1.1:0123]',
                {'ffff::/64': {'eth0': ['::ffff:c0a8:101']}},
                None,
            ),
            (
                '[0000:0000:0000:0000:0000:FFFF:C0A8:0101:1234]',
                {'ffff::/64': {'eth0': ['::ffff:c0a8:101']}},
                None,
            ),
            (
                '[v2:0000:0000:0000:0000:0000:FFFF:C0A8:0101:3300,v1:0000:0000:0000:0000:0000:FFFF:C0A8:0101:6789]',
                {'ffff::/64': {'eth0': ['::ffff:c0a8:101']}},
                None,
            ),
        ])
    def test_mon_addrv(self, mon_addrv, list_networks, err, cephadm_fs, funkypatch):
        funkypatch.patch('cephadmlib.systemd.call')

        cmd = self._get_cmd('--mon-addrv', mon_addrv)
        if err:
            with bootstrap_test_ctx(cmd, list_networks=list_networks) as ctx:
                with pytest.raises(_cephadm.Error, match=err):
                    _cephadm.command_bootstrap(ctx)
        else:
            with bootstrap_test_ctx(cmd, list_networks=list_networks) as ctx:
                retval = _cephadm.command_bootstrap(ctx)
                assert retval == 0

    def test_allow_fqdn_hostname(self, cephadm_fs, funkypatch):
        funkypatch.patch('cephadmlib.systemd.call')

        hostname = 'foo.bar'
        cmd = self._get_cmd(
            '--mon-ip', '192.168.1.1',
            '--skip-mon-network',
        )

        with bootstrap_test_ctx(cmd, hostname=hostname) as ctx:
            msg = r'--allow-fqdn-hostname'
            with pytest.raises(_cephadm.Error, match=msg):
                _cephadm.command_bootstrap(ctx)

        cmd += ['--allow-fqdn-hostname']
        with bootstrap_test_ctx(cmd, hostname=hostname) as ctx:
            retval = _cephadm.command_bootstrap(ctx)
            assert retval == 0

    @pytest.mark.parametrize('mon_net, list_networks, result',
        [
            # IPv4 - valid CIDR networks
            (
                '192.168.1.0/24',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                True,
            ),
            (
                '192.168.1.0/25',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                True,
            ),
            (
                '192.168.0.0/16',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                True,
            ),
            # IPv4 - invalid or no-match cases
            (
                '10.0.0.0/8',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                False,
            ),
            (
                '192.168.2.0/24',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                False,
            ),
            # IPv6 - valid CIDR networks
            (
                'fd00::/64',
                {'fd00::/64': {'eth0': ['fd00::1']}},
                True,
            ),
            (
                'fd00::/63',
                {'fd00::/64': {'eth0': ['fd00::1']}},
                True,
            ),
            (
                'fd00::/48',
                {'fd00::/64': {'eth0': ['fd00::1']}},
                True,
            ),
            (
                'fe80::/10',
                {'fe80::/10': {'eth0': ['fe80::1']}},
                True,
            ),
            # IPv6 - invalid or no-match cases
            (
                'fd01::/64',
                {'fd00::/64': {'eth0': ['fd00::1']}},
                False,
            ),
            (
                '::ffff:0:0/96',
                {'192.168.1.0/24': {'eth0': ['192.168.1.1']}},
                False,
            ),
        ])
    def test_mon_net(self, mon_net, list_networks, result, cephadm_fs, funkypatch):
        funkypatch.patch('cephadmlib.systemd.call')

        cmd = self._get_cmd('--mon-net', mon_net)
        if not result:
            with bootstrap_test_ctx(cmd, list_networks=list_networks) as ctx:
                msg = r'No local IP found in network'
                with pytest.raises(_cephadm.Error, match=msg):
                    _cephadm.command_bootstrap(ctx)
        else:
            with bootstrap_test_ctx(cmd, list_networks=list_networks) as ctx:
                retval = _cephadm.command_bootstrap(ctx)
                assert retval == 0

    @pytest.mark.parametrize('invalid_cidr',
        [
            'invalid-cidr',           # No slashes, random text
            '192.168.1.0/33',         # Invalid prefix length (> 32 for IPv4)
            '192.168.1.0/256',        # Completely invalid prefix
            '192.168.1.0/-1',         # Negative prefix
            '256.256.256.256/24',     # Invalid IPv4 octets
            '192.168.1/24',           # Incomplete IPv4
            'fd00::/129',             # Invalid prefix length (> 128 for IPv6)
            'gggg::/64',              # Invalid hex in IPv6
            '192.168.1.0/',           # Missing prefix length
            '/24',                    # Missing IP address
            'not.a.network/24',       # Invalid format entirely
            '192.168.1.0/24/32',      # Too many slashes
        ])
    def test_mon_net_invalid_cidr(self, invalid_cidr, cephadm_fs, funkypatch):
        """Test --mon-net with various invalid CIDR formats"""
        funkypatch.patch('cephadmlib.systemd.call')

        cmd = self._get_cmd('--mon-net', invalid_cidr)
        with bootstrap_test_ctx(cmd) as ctx:
            msg = r'Invalid network CIDR'
            with pytest.raises(_cephadm.Error, match=msg):
                _cephadm.command_bootstrap(ctx)

    def test_mon_net_mutually_exclusive_with_mon_ip(self, cephadm_fs, funkypatch):
        """Test that --mon-net and --mon-ip are mutually exclusive"""
        funkypatch.patch('cephadmlib.systemd.call')

        cmd = self._get_cmd('--mon-net', '192.168.1.0/24', '--mon-ip', '192.168.1.1')
        with pytest.raises(SystemExit):
            with bootstrap_test_ctx(cmd) as ctx:
                _cephadm.command_bootstrap(ctx)

    def test_mon_net_mutually_exclusive_with_mon_addrv(self, cephadm_fs, funkypatch):
        """Test that --mon-net and --mon-addrv are mutually exclusive"""
        funkypatch.patch('cephadmlib.systemd.call')

        cmd = self._get_cmd('--mon-net', '192.168.1.0/24', '--mon-addrv', '[192.168.1.1:1234]')
        with pytest.raises(SystemExit):
            with bootstrap_test_ctx(cmd) as ctx:
                _cephadm.command_bootstrap(ctx)

    def test_mon_net_with_public_network_overlap(self, cephadm_fs, funkypatch):
        """Test --mon-net validation with overlapping public_network config"""
        funkypatch.patch('cephadmlib.systemd.call')
        
        # Create a config file with public_network
        conf_content = """[global]
public_network = 192.168.1.0/24
"""
        cephadm_fs.create_file('ceph.conf', contents=conf_content)
        
        cmd = self._get_cmd(
            '--mon-net', '192.168.1.0/24',
            '--config', 'ceph.conf'
        )
        # Should succeed because --mon-net overlaps with public_network
        with bootstrap_test_ctx(cmd, list_networks={'192.168.1.0/24': {'eth0': ['192.168.1.1']}}) as ctx:
            retval = _cephadm.command_bootstrap(ctx)
            assert retval == 0

    def test_mon_net_with_public_network_no_overlap(self, cephadm_fs, funkypatch):
        """Test --mon-net validation fails when not overlapping with public_network"""
        funkypatch.patch('cephadmlib.systemd.call')
        
        # Create a config file with public_network in different subnet
        conf_content = """[global]
public_network = 10.0.0.0/24
"""
        cephadm_fs.create_file('ceph.conf', contents=conf_content)
        
        cmd = self._get_cmd(
            '--mon-net', '192.168.1.0/24',
            '--config', 'ceph.conf'
        )
        # Should fail because the IP selected from --mon-net does not belong to public_network
        # Note: list_networks must include the public_network from config, or validation fails earlier
        with bootstrap_test_ctx(cmd, list_networks={'10.0.0.0/24': {'eth1': ['10.0.0.1']}, '192.168.1.0/24': {'eth0': ['192.168.1.1']}}) as ctx:
            msg = r'does not belong to any public_network'
            with pytest.raises(_cephadm.Error, match=msg):
                _cephadm.command_bootstrap(ctx)

    def test_mon_net_with_public_network_partial_overlap(self, cephadm_fs, funkypatch):
        """Test --mon-net validation succeeds with partial overlap of public_network"""
        funkypatch.patch('cephadmlib.systemd.call')
        
        # Create a config with public_network, user uses --mon-net that overlaps part of it
        conf_content = """[global]
public_network = 192.168.0.0/16
"""
        cephadm_fs.create_file('ceph.conf', contents=conf_content)
        
        cmd = self._get_cmd(
            '--mon-net', '192.168.1.0/24',
            '--config', 'ceph.conf'
        )
        # Should succeed because 192.168.1.0/24 overlaps with 192.168.0.0/16
        # Note: list_networks must include the public_network from config for local validation
        with bootstrap_test_ctx(cmd, list_networks={'192.168.0.0/16': {'eth0': ['192.168.1.1']}, '192.168.1.0/24': {'eth0': ['192.168.1.1']}}) as ctx:
            retval = _cephadm.command_bootstrap(ctx)
            assert retval == 0

    def test_mon_net_with_multiple_public_networks(self, cephadm_fs, funkypatch):
        """Test --mon-net with multiple public_network entries"""
        funkypatch.patch('cephadmlib.systemd.call')
        
        # Create config with multiple public networks
        conf_content = """[global]
public_network = 10.0.0.0/24, 192.168.1.0/24, 172.16.0.0/16
"""
        cephadm_fs.create_file('ceph.conf', contents=conf_content)
        
        cmd = self._get_cmd(
            '--mon-net', '192.168.1.0/25',
            '--config', 'ceph.conf'
        )
        # Should succeed because --mon-net overlaps with one of the public networks
        with bootstrap_test_ctx(cmd, list_networks={'192.168.1.0/24': {'eth0': ['192.168.1.1']}}) as ctx:
            retval = _cephadm.command_bootstrap(ctx)
            assert retval == 0

    def test_mon_net_ipv6_with_ipv4_public_network(self, cephadm_fs, funkypatch):
        """Test --mon-net with IPv6 CIDR fails when public_network is IPv4 only"""
        funkypatch.patch('cephadmlib.systemd.call')

        conf_content = """[global]
public_network = 192.168.1.0/24
"""
        cephadm_fs.create_file('ceph.conf', contents=conf_content)

        cmd = self._get_cmd(
            '--mon-net', 'fd00::/64',
            '--config', 'ceph.conf'
        )
        # IPv6 and IPv4 networks never overlap; the selected IP won't belong to the IPv4 public_network
        local_networks = {
            'fd00::/64': {'eth0': ['fd00::1']},
            '192.168.1.0/24': {'eth1': ['192.168.1.1']},
        }
        with bootstrap_test_ctx(cmd, list_networks=local_networks) as ctx:
            with pytest.raises(_cephadm.Error, match=r'does not belong to any public_network'):
                _cephadm.command_bootstrap(ctx)

    def test_mon_net_ipv4_with_ipv6_public_network(self, cephadm_fs, funkypatch):
        """Test --mon-net with IPv4 CIDR fails when public_network is IPv6 only"""
        funkypatch.patch('cephadmlib.systemd.call')

        conf_content = """[global]
public_network = fd00::/64
"""
        cephadm_fs.create_file('ceph.conf', contents=conf_content)

        cmd = self._get_cmd(
            '--mon-net', '192.168.1.0/24',
            '--config', 'ceph.conf'
        )
        # IPv4 and IPv6 networks never overlap; the selected IP won't belong to the IPv6 public_network
        local_networks = {
            '192.168.1.0/24': {'eth0': ['192.168.1.1']},
            'fd00::/64': {'eth1': ['fd00::1']},
        }
        with bootstrap_test_ctx(cmd, list_networks=local_networks) as ctx:
            with pytest.raises(_cephadm.Error, match=r'does not belong to any public_network'):
                _cephadm.command_bootstrap(ctx)

    @pytest.mark.parametrize('fsid, err',
        [
            ('', None),
            ('00000000-0000-0000-0000-0000deadbeef', None),
            ('00000000-0000-0000-0000-0000deadbeez', 'not an fsid'),
        ])
    def test_fsid(self, fsid, err, cephadm_fs, funkypatch):
        funkypatch.patch('cephadmlib.systemd.call')

        cmd = self._get_cmd(
            '--mon-ip', '192.168.1.1',
            '--skip-mon-network',
            '--fsid', fsid,
        )

        with bootstrap_test_ctx(cmd) as ctx:
            if err:
                with pytest.raises(_cephadm.Error, match=err):
                    _cephadm.command_bootstrap(ctx)
            else:
                retval = _cephadm.command_bootstrap(ctx)
                assert retval == 0

    def _persisted_registry_credentials(self, tmp_path, registry_json=None, extra_args=()):
        args = list(extra_args)
        if registry_json is not None:
            path = tmp_path / 'registry.json'
            path.write_text(json.dumps(registry_json))
            args = ['--registry-json', str(path)] + args
        ctx = _cephadm.cephadm_init_ctx(self._get_cmd(
            '--mon-ip', '192.168.1.1',
            '--skip-mon-network',
            *args,
        ))
        stored = []

        def cli(cmd, extra_mounts=None, **kwargs):
            if list(cmd[:5]) != [
                'config-key', 'set', 'mgr/cephadm/registry_credentials',
                '-i', '/tmp/registry_credentials.json',
            ]:
                return
            for host_path, dest in (extra_mounts or {}).items():
                if dest.startswith('/tmp/registry_credentials.json'):
                    with open(host_path) as f:
                        stored.append(json.loads(f.read()))

        with mock.patch('cephadm.registry_login'):
            assert _cephadm.command_registry_login(ctx) == 0
            _cephadm._store_bootstrap_registry_credentials(ctx, cli)
        assert len(stored) == 1
        return stored[0]

    def test_bootstrap_persists_two_registry_credentials(self, tmp_path):
        expected = [
            {'url': 'cp.icr.io', 'username': 'user-a', 'password': 'pass-a'},
            {'url': 'preprod.icr.io', 'username': 'user-b', 'password': 'pass-b'},
        ]
        assert self._persisted_registry_credentials(
            tmp_path, {'registry_credentials': expected}
        ) == {'registry_credentials': expected}

    def test_bootstrap_persists_legacy_single_registry_json(self, tmp_path):
        expected = [{
            'url': 'cp.icr.io',
            'username': 'legacy-user',
            'password': 'legacy-pass',
        }]
        assert self._persisted_registry_credentials(tmp_path, expected[0]) == {
            'registry_credentials': expected
        }

    def test_bootstrap_persists_registry_url_options(self, tmp_path):
        expected = [{
            'url': 'cp.icr.io',
            'username': 'flag-user',
            'password': 'flag-pass',
        }]
        assert self._persisted_registry_credentials(
            tmp_path,
            extra_args=(
                '--registry-url', 'cp.icr.io',
                '--registry-username', 'flag-user',
                '--registry-password', 'flag-pass',
            ),
        ) == {'registry_credentials': expected}


class TestShell(object):

    def test_fsid(self, cephadm_fs, funkypatch):
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)
        fsid = '00000000-0000-0000-0000-0000deadbeef'

        cmd = ['shell', '--fsid', fsid]
        with bootstrap_test_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert ctx.fsid == fsid

        cmd = ['shell', '--fsid', '00000000-0000-0000-0000-0000deadbeez']
        with with_cephadm_ctx(cmd) as ctx:
            err = 'not an fsid'
            with pytest.raises(_cephadm.Error, match=err):
                retval = _cephadm.command_shell(ctx)
                assert retval == 1
                assert ctx.fsid == None

        s = get_ceph_conf(fsid=fsid)
        f = cephadm_fs.create_file('ceph.conf', contents=s)

        cmd = ['shell', '--fsid', fsid, '--config', f.path]
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert ctx.fsid == fsid

        cmd = ['shell', '--fsid', '10000000-0000-0000-0000-0000deadbeef', '--config', f.path]
        with with_cephadm_ctx(cmd) as ctx:
            err = 'fsid does not match ceph.conf'
            with pytest.raises(_cephadm.Error, match=err):
                retval = _cephadm.command_shell(ctx)
                assert retval == 1
                assert ctx.fsid == None

    def test_name(self, cephadm_fs, funkypatch):
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = ['shell', '--name', 'foo']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0

        cmd = ['shell', '--name', 'mgr.bar']
        with with_cephadm_ctx(cmd) as ctx:
            err = r'must pass --fsid'
            with pytest.raises(_cephadm.Error, match=err):
                retval = _cephadm.command_shell(ctx)
                assert retval == 1

        fsid = '00000000-0000-0000-0000-0000deadbeef'
        cmd = ['shell', '--name', 'mgr.bar', '--fsid', fsid]
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0

    def test_config(self, cephadm_fs, funkypatch):
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = ['shell']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert ctx.config == None

        cephadm_fs.create_file(_cephadm.CEPH_DEFAULT_CONF)
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert ctx.config == _cephadm.CEPH_DEFAULT_CONF

        cmd = ['shell', '--config', 'foo']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert ctx.config == 'foo'

    def test_keyring(self, cephadm_fs, funkypatch):
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = ['shell']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert ctx.keyring == None

        cephadm_fs.create_file(_cephadm.CEPH_DEFAULT_KEYRING)
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert ctx.keyring == _cephadm.CEPH_DEFAULT_KEYRING

        cmd = ['shell', '--keyring', 'foo']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert ctx.keyring == 'foo'

    def test_mount_no_dst(self, cephadm_fs, funkypatch):
        _ceph_container = funkypatch.patch('cephadm.CephContainer')
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = ['shell', '--mount', '/etc/foo']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert _ceph_container.call_args.kwargs['volume_mounts']['/etc/foo'] == '/mnt/foo'

    def test_mount_with_dst_no_opt(self, cephadm_fs, funkypatch):
        _ceph_container = funkypatch.patch('cephadm.CephContainer')
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = ['shell', '--mount', '/etc/foo:/opt/foo/bar']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert _ceph_container.call_args.kwargs['volume_mounts']['/etc/foo'] == '/opt/foo/bar'

    def test_mount_with_dst_and_opt(self, cephadm_fs, funkypatch):
        _ceph_container = funkypatch.patch('cephadm.CephContainer')
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = ['shell', '--mount', '/etc/foo:/opt/foo/bar:Z']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_shell(ctx)
            assert retval == 0
            assert _ceph_container.call_args.kwargs['volume_mounts']['/etc/foo'] == '/opt/foo/bar:Z'

class TestCephVolume(object):

    @staticmethod
    def _get_cmd(*args):
        return [
            'ceph-volume',
            *args,
            '--', 'inventory', '--format', 'json'
        ]

    def test_noop(self, cephadm_fs, funkypatch):
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = self._get_cmd()
        with with_cephadm_ctx(cmd) as ctx:
            _cephadm.command_ceph_volume(ctx)
            assert ctx.fsid == None
            assert ctx.config == None
            assert ctx.keyring == None
            assert ctx.config_json == None

    def test_fsid(self, cephadm_fs, funkypatch):
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        fsid = '00000000-0000-0000-0000-0000deadbeef'

        cmd = self._get_cmd('--fsid', fsid)
        with with_cephadm_ctx(cmd) as ctx:
            _cephadm.command_ceph_volume(ctx)
            assert ctx.fsid == fsid

        cmd = self._get_cmd('--fsid', '00000000-0000-0000-0000-0000deadbeez')
        with with_cephadm_ctx(cmd) as ctx:
            err = 'not an fsid'
            with pytest.raises(_cephadm.Error, match=err):
                retval = _cephadm.command_shell(ctx)
                assert retval == 1
                assert ctx.fsid == None

        s = get_ceph_conf(fsid=fsid)
        f = cephadm_fs.create_file('ceph.conf', contents=s)

        cmd = self._get_cmd('--fsid', fsid, '--config', f.path)
        with with_cephadm_ctx(cmd) as ctx:
            _cephadm.command_ceph_volume(ctx)
            assert ctx.fsid == fsid

        cmd = self._get_cmd('--fsid', '10000000-0000-0000-0000-0000deadbeef', '--config', f.path)
        with with_cephadm_ctx(cmd) as ctx:
            err = 'fsid does not match ceph.conf'
            with pytest.raises(_cephadm.Error, match=err):
                _cephadm.command_ceph_volume(ctx)
                assert ctx.fsid == None

    def test_config(self, cephadm_fs, funkypatch):
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = self._get_cmd('--config', 'foo')
        with with_cephadm_ctx(cmd) as ctx:
            err = r'No such file or directory'
            with pytest.raises(_cephadm.Error, match=err):
                _cephadm.command_ceph_volume(ctx)

        cephadm_fs.create_file('bar')
        cmd = self._get_cmd('--config', 'bar')
        with with_cephadm_ctx(cmd) as ctx:
            _cephadm.command_ceph_volume(ctx)
            assert ctx.config == 'bar'

    def test_keyring(self, cephadm_fs, funkypatch):
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        _call.side_effect = lambda *args, **kwargs: ('', '', 0)

        cmd = self._get_cmd('--keyring', 'foo')
        with with_cephadm_ctx(cmd) as ctx:
            err = r'No such file or directory'
            with pytest.raises(_cephadm.Error, match=err):
                _cephadm.command_ceph_volume(ctx)

        cephadm_fs.create_file('bar')
        cmd = self._get_cmd('--keyring', 'bar')
        with with_cephadm_ctx(cmd) as ctx:
            _cephadm.command_ceph_volume(ctx)
            assert ctx.keyring == 'bar'


class TestIscsi:
    def test_unit_run(self, cephadm_fs, funkypatch):
        # Same uid/gid as cephadm_fs fixture's cephadm.extract_uid_gid so
        # 0o700 daemon dirs remain writable under pyfakefs.
        funkypatch.patch(
            'cephadmlib.daemons.iscsi.extract_uid_gid'
        ).return_value = (os.getuid(), os.getgid())
        funkypatch.patch(
            'cephadmlib.exe_utils.find_program'
        ).return_value = '/usr/bin/python3'

        fsid = '9b9d7609-f4d5-4aba-94c8-effa764d96c9'
        config_json = {
                'files': {'iscsi-gateway.cfg': ''}
            }
        with with_cephadm_ctx(['--image=ceph/ceph'], list_networks={}) as ctx:
            import json
            ctx.container_engine = mock_docker()
            ctx.config_json = json.dumps(config_json)
            ctx.fsid = fsid
            _cephadm.get_parm.return_value = config_json

            ident = _cephadm.DaemonIdentity(fsid, 'iscsi', 'daemon_id')

            _cephadm._deploy_daemon_container(
                ctx, ident, [], _cephadm.DeploymentType.DEFAULT
            )

            with open('/var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/unit.run') as f:
                contents = f.read()
                assert contents == """set -e
if ! [ -d /sys/module/target_core_user ]; then modprobe target_core_user; fi
if ! grep -qs /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/configfs /proc/mounts; then mount -t configfs none /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/configfs; fi
# iscsi.daemon_id
! /usr/bin/docker rm -f ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi.daemon_id 2> /dev/null
! /usr/bin/docker rm -f ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi-daemon_id 2> /dev/null
/usr/bin/docker run --rm --ipc=host --stop-signal=SIGTERM --ulimit nofile=1048576 --net=host --entrypoint /usr/bin/rbd-target-api --privileged --group-add=disk --init --name ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi-daemon_id --pids-limit=0 -d -e CONTAINER_IMAGE=ceph/ceph -e NODE_NAME=host1 -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/config:/etc/ceph/ceph.conf:z -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/keyring:/etc/ceph/keyring:z -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/iscsi-gateway.cfg:/etc/ceph/iscsi-gateway.cfg:z -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/configfs:/sys/kernel/config -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/tcmu-runner-entrypoint.sh:/usr/local/scripts/tcmu-runner-entrypoint.sh -v /var/log/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9:/var/log:z -v /dev:/dev --mount type=bind,source=/lib/modules,destination=/lib/modules,ro=true ceph/ceph
if [[ $1 ]] ; then
  ps -o ppid= -p $(/usr/bin/docker inspect --format '{{ .State.Pid }}' ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi-daemon_id)> $1
fi
"""
            with open('/var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/sidecar-tcmu.run') as f:
                contents = f.read()
            assert contents == """#!/bin/sh
# sidecar: tcmu

set -e
if [ "$1" = stop ] || [ "$1" = poststop ]; then
    ! /usr/bin/docker stop ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi-daemon_id-tcmu
    ! /usr/bin/docker inspect ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi-daemon_id-tcmu &>/dev/null
    exit $?
fi
if ! [ -d /sys/module/target_core_user ]; then modprobe target_core_user; fi
if ! grep -qs /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/configfs /proc/mounts; then mount -t configfs none /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/configfs; fi


! /usr/bin/docker rm -f ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi-daemon_id-tcmu 2> /dev/null

exec /usr/bin/docker run --rm --ipc=host --stop-signal=SIGTERM --ulimit nofile=1048576 --net=host --entrypoint /usr/local/scripts/tcmu-runner-entrypoint.sh --privileged --group-add=disk --init --name ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi-daemon_id-tcmu --pids-limit=0 -d -e CONTAINER_IMAGE=ceph/ceph -e NODE_NAME=host1 -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/config:/etc/ceph/ceph.conf:z -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/keyring:/etc/ceph/keyring:z -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/iscsi-gateway.cfg:/etc/ceph/iscsi-gateway.cfg:z -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/configfs:/sys/kernel/config -v /var/lib/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9/iscsi.daemon_id/tcmu-runner-entrypoint.sh:/usr/local/scripts/tcmu-runner-entrypoint.sh -v /var/log/ceph/9b9d7609-f4d5-4aba-94c8-effa764d96c9:/var/log:z -v /dev:/dev --mount type=bind,source=/lib/modules,destination=/lib/modules,ro=true ceph/ceph
"""

    def test_get_container(self):
        """
        Due to a combination of socket.getfqdn() and podman's behavior to
        add the container name into the /etc/hosts file, we cannot use periods
        in container names. But we need to be able to detect old existing containers.
        Assert this behaviour. I think we can remove this in Ceph R
        """
        fsid = '9b9d7609-f4d5-4aba-94c8-effa764d96c9'
        with with_cephadm_ctx(['--image=ceph/ceph'], list_networks={}) as ctx:
            ctx.config_blobs = {
                'files': {
                    'iscsi-gateway.cfg': 'portal',
                },
            }
            ctx.fsid = fsid
            c = _cephadm.get_container(
                ctx, _cephadm.DaemonIdentity(fsid, 'iscsi', 'something')
            )
            assert c.cname == 'ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi-something'
            assert c.old_cname == 'ceph-9b9d7609-f4d5-4aba-94c8-effa764d96c9-iscsi.something'


class TestCheckHost:

    @mock.patch('cephadm.find_program', return_value='foo')
    @mock.patch('cephadm.find_executable', return_value='foo')
    @mock.patch('cephadm.check_time_sync', return_value=True)
    @mock.patch('cephadm.logger')
    def test_container_engine(self, _logger, _find_executable, _check_time_sync, _find_program):
        ctx = _cephadm.CephadmContext()

        ctx.container_engine = None
        err = r'No container engine binary found'
        with pytest.raises(_cephadm.Error, match=err):
            _cephadm.command_check_host(ctx)

        ctx.container_engine = mock_podman()
        _cephadm.command_check_host(ctx)

        ctx.container_engine = mock_docker()
        _cephadm.command_check_host(ctx)


class TestRmRepo:

    @pytest.mark.parametrize('os_release',
        [
            # Apt
            dedent("""
            NAME="Ubuntu"
            VERSION="20.04 LTS (Focal Fossa)"
            ID=ubuntu
            ID_LIKE=debian
            PRETTY_NAME="Ubuntu 20.04 LTS"
            VERSION_ID="20.04"
            HOME_URL="https://www.ubuntu.com/"
            SUPPORT_URL="https://help.ubuntu.com/"
            BUG_REPORT_URL="https://bugs.launchpad.net/ubuntu/"
            PRIVACY_POLICY_URL="https://www.ubuntu.com/legal/terms-and-policies/privacy-policy"
            VERSION_CODENAME=focal
            UBUNTU_CODENAME=focal
            """),

            # YumDnf
            dedent("""
            NAME="CentOS Linux"
            VERSION="8 (Core)"
            ID="centos"
            ID_LIKE="rhel fedora"
            VERSION_ID="8"
            PLATFORM_ID="platform:el8"
            PRETTY_NAME="CentOS Linux 8 (Core)"
            ANSI_COLOR="0;31"
            CPE_NAME="cpe:/o:centos:centos:8"
            HOME_URL="https://www.centos.org/"
            BUG_REPORT_URL="https://bugs.centos.org/"

            CENTOS_MANTISBT_PROJECT="CentOS-8"
            CENTOS_MANTISBT_PROJECT_VERSION="8"
            REDHAT_SUPPORT_PRODUCT="centos"
            REDHAT_SUPPORT_PRODUCT_VERSION="8"
            """),

            # Zypper
            dedent("""
            NAME="openSUSE Tumbleweed"
            # VERSION="20210810"
            ID="opensuse-tumbleweed"
            ID_LIKE="opensuse suse"
            VERSION_ID="20210810"
            PRETTY_NAME="openSUSE Tumbleweed"
            ANSI_COLOR="0;32"
            CPE_NAME="cpe:/o:opensuse:tumbleweed:20210810"
            BUG_REPORT_URL="https://bugs.opensuse.org"
            HOME_URL="https://www.opensuse.org/"
            DOCUMENTATION_URL="https://en.opensuse.org/Portal:Tumbleweed"
            LOGO="distributor-logo"
            """),
        ])
    @mock.patch('cephadm.find_executable', return_value='foo')
    def test_container_engine(self, _find_executable, os_release, cephadm_fs):
        cephadm_fs.create_file('/etc/os-release', contents=os_release)
        ctx = _cephadm.CephadmContext()

        ctx.container_engine = None
        _cephadm.command_rm_repo(ctx)

        ctx.container_engine = mock_podman()
        _cephadm.command_rm_repo(ctx)

        ctx.container_engine = mock_docker()
        _cephadm.command_rm_repo(ctx)


class TestValidateRepo:

    @pytest.mark.parametrize('values',
        [
            # Apt - no checks
            dict(
            version="",
            release="pacific",
            err_text="",
            os_release=dedent("""
            NAME="Ubuntu"
            VERSION="20.04 LTS (Focal Fossa)"
            ID=ubuntu
            ID_LIKE=debian
            PRETTY_NAME="Ubuntu 20.04 LTS"
            VERSION_ID="20.04"
            HOME_URL="https://www.ubuntu.com/"
            SUPPORT_URL="https://help.ubuntu.com/"
            BUG_REPORT_URL="https://bugs.launchpad.net/ubuntu/"
            PRIVACY_POLICY_URL="https://www.ubuntu.com/legal/terms-and-policies/privacy-policy"
            VERSION_CODENAME=focal
            UBUNTU_CODENAME=focal
            """)),

            # YumDnf on Centos8 - OK
            dict(
            version="",
            release="pacific",
            err_text="",
            os_release=dedent("""
            NAME="CentOS Linux"
            VERSION="8 (Core)"
            ID="centos"
            ID_LIKE="rhel fedora"
            VERSION_ID="8"
            PLATFORM_ID="platform:el8"
            PRETTY_NAME="CentOS Linux 8 (Core)"
            ANSI_COLOR="0;31"
            CPE_NAME="cpe:/o:centos:centos:8"
            HOME_URL="https://www.centos.org/"
            BUG_REPORT_URL="https://bugs.centos.org/"

            CENTOS_MANTISBT_PROJECT="CentOS-8"
            CENTOS_MANTISBT_PROJECT_VERSION="8"
            REDHAT_SUPPORT_PRODUCT="centos"
            REDHAT_SUPPORT_PRODUCT_VERSION="8"
            """)),

            # YumDnf on Fedora - Fedora not supported
            dict(
            version="",
            release="pacific",
            err_text="does not build Fedora",
            os_release=dedent("""
            NAME="Fedora Linux"
            VERSION="35 (Cloud Edition)"
            ID=fedora
            VERSION_ID=35
            VERSION_CODENAME=""
            PLATFORM_ID="platform:f35"
            PRETTY_NAME="Fedora Linux 35 (Cloud Edition)"
            ANSI_COLOR="0;38;2;60;110;180"
            LOGO=fedora-logo-icon
            CPE_NAME="cpe:/o:fedoraproject:fedora:35"
            HOME_URL="https://fedoraproject.org/"
            DOCUMENTATION_URL="https://docs.fedoraproject.org/en-US/fedora/f35/system-administrators-guide/"
            SUPPORT_URL="https://ask.fedoraproject.org/"
            BUG_REPORT_URL="https://bugzilla.redhat.com/"
            REDHAT_BUGZILLA_PRODUCT="Fedora"
            REDHAT_BUGZILLA_PRODUCT_VERSION=35
            REDHAT_SUPPORT_PRODUCT="Fedora"
            REDHAT_SUPPORT_PRODUCT_VERSION=35
            PRIVACY_POLICY_URL="https://fedoraproject.org/wiki/Legal:PrivacyPolicy"
            VARIANT="Cloud Edition"
            VARIANT_ID=cloud
            """)),

            # YumDnf on Centos 7 - no pacific
            dict(
            version="",
            release="pacific",
            err_text="does not support pacific",
            os_release=dedent("""
            NAME="CentOS Linux"
            VERSION="7 (Core)"
            ID="centos"
            ID_LIKE="rhel fedora"
            VERSION_ID="7"
            PRETTY_NAME="CentOS Linux 7 (Core)"
            ANSI_COLOR="0;31"
            CPE_NAME="cpe:/o:centos:centos:7"
            HOME_URL="https://www.centos.org/"
            BUG_REPORT_URL="https://bugs.centos.org/"

            CENTOS_MANTISBT_PROJECT="CentOS-7"
            CENTOS_MANTISBT_PROJECT_VERSION="7"
            REDHAT_SUPPORT_PRODUCT="centos"
            REDHAT_SUPPORT_PRODUCT_VERSION="7"
            """)),

            # YumDnf on Centos 7 - nothing after pacific
            dict(
            version="",
            release="zillions",
            err_text="does not support pacific",
            os_release=dedent("""
            NAME="CentOS Linux"
            VERSION="7 (Core)"
            ID="centos"
            ID_LIKE="rhel fedora"
            VERSION_ID="7"
            PRETTY_NAME="CentOS Linux 7 (Core)"
            ANSI_COLOR="0;31"
            CPE_NAME="cpe:/o:centos:centos:7"
            HOME_URL="https://www.centos.org/"
            BUG_REPORT_URL="https://bugs.centos.org/"

            CENTOS_MANTISBT_PROJECT="CentOS-7"
            CENTOS_MANTISBT_PROJECT_VERSION="7"
            REDHAT_SUPPORT_PRODUCT="centos"
            REDHAT_SUPPORT_PRODUCT_VERSION="7"
            """)),

            # YumDnf on Centos 7 - nothing v16 or higher
            dict(
            version="v16.1.3",
            release="",
            err_text="does not support",
            os_release=dedent("""
            NAME="CentOS Linux"
            VERSION="7 (Core)"
            ID="centos"
            ID_LIKE="rhel fedora"
            VERSION_ID="7"
            PRETTY_NAME="CentOS Linux 7 (Core)"
            ANSI_COLOR="0;31"
            CPE_NAME="cpe:/o:centos:centos:7"
            HOME_URL="https://www.centos.org/"
            BUG_REPORT_URL="https://bugs.centos.org/"

            CENTOS_MANTISBT_PROJECT="CentOS-7"
            CENTOS_MANTISBT_PROJECT_VERSION="7"
            REDHAT_SUPPORT_PRODUCT="centos"
            REDHAT_SUPPORT_PRODUCT_VERSION="7"
            """)),
        ])
    @mock.patch('cephadm.find_executable', return_value='foo')
    def test_distro_validation(self, _find_executable, values, cephadm_fs):
        os_release = values['os_release']
        release = values['release']
        version = values['version']
        err_text = values['err_text']

        cephadm_fs.create_file('/etc/os-release', contents=os_release)
        ctx = _cephadm.CephadmContext()
        ctx.repo_url = 'http://localhost'
        pkg = _cephadm.create_packager(ctx, stable=release, version=version)

        if err_text:
            with pytest.raises(_cephadm.Error, match=err_text):
                pkg.validate()
        else:
            with mock.patch('cephadmlib.packagers.urlopen', return_value=None):
                pkg.validate()

    @pytest.mark.parametrize('values',
        [
            # Apt - not checked
            dict(
            version="",
            release="pacific",
            err_text="",
            os_release=dedent("""
            NAME="Ubuntu"
            VERSION="20.04 LTS (Focal Fossa)"
            ID=ubuntu
            ID_LIKE=debian
            PRETTY_NAME="Ubuntu 20.04 LTS"
            VERSION_ID="20.04"
            HOME_URL="https://www.ubuntu.com/"
            SUPPORT_URL="https://help.ubuntu.com/"
            BUG_REPORT_URL="https://bugs.launchpad.net/ubuntu/"
            PRIVACY_POLICY_URL="https://www.ubuntu.com/legal/terms-and-policies/privacy-policy"
            VERSION_CODENAME=focal
            UBUNTU_CODENAME=focal
            """)),

            # YumDnf on Centos8 - force failure
            dict(
            version="",
            release="foobar",
            err_text="failed to fetch repository metadata",
            os_release=dedent("""
            NAME="CentOS Linux"
            VERSION="8 (Core)"
            ID="centos"
            ID_LIKE="rhel fedora"
            VERSION_ID="8"
            PLATFORM_ID="platform:el8"
            PRETTY_NAME="CentOS Linux 8 (Core)"
            ANSI_COLOR="0;31"
            CPE_NAME="cpe:/o:centos:centos:8"
            HOME_URL="https://www.centos.org/"
            BUG_REPORT_URL="https://bugs.centos.org/"

            CENTOS_MANTISBT_PROJECT="CentOS-8"
            CENTOS_MANTISBT_PROJECT_VERSION="8"
            REDHAT_SUPPORT_PRODUCT="centos"
            REDHAT_SUPPORT_PRODUCT_VERSION="8"
            """)),
        ])
    @mock.patch('cephadm.find_executable', return_value='foo')
    @mock.patch('cephadm.logger')
    def test_http_validation(self, _logger, _find_executable, values, cephadm_fs):
        from urllib.error import HTTPError

        os_release = values['os_release']
        release = values['release']
        version = values['version']
        err_text = values['err_text']

        cephadm_fs.create_file('/etc/os-release', contents=os_release)
        ctx = _cephadm.CephadmContext()
        ctx.repo_url = 'http://localhost'
        pkg = _cephadm.create_packager(ctx, stable=release, version=version)

        with mock.patch('cephadmlib.packagers.urlopen') as _urlopen:
            _urlopen.side_effect = HTTPError(ctx.repo_url, 404, "not found", None, fp=None)
            if err_text:
                with pytest.raises(_cephadm.Error, match=err_text):
                    pkg.validate()
            else:
                pkg.validate()


class TestPull:
    def test_error(self, funkypatch):
        funkypatch.patch('time.sleep')
        funkypatch.patch('cephadm.logger')
        _giifi = funkypatch.patch('cephadm.get_image_info_from_inspect')
        _giifi.return_value = {}
        _call = funkypatch.patch('cephadmlib.call_wrappers.call', force=True)
        ctx = _cephadm.CephadmContext()
        ctx.container_engine = mock_podman()
        ctx.insecure = False

        _call.return_value = ('', '', 0)
        retval = _cephadm.command_pull(ctx)
        assert retval == 0

        err = 'maximum retries reached'

        _call.return_value = ('', 'foobar', 1)
        with pytest.raises(_cephadm.Error) as e:
            _cephadm.command_pull(ctx)
        assert err not in str(e.value)

        _call.return_value = ('', 'net/http: TLS handshake timeout', 1)
        with pytest.raises(_cephadm.Error) as e:
            _cephadm.command_pull(ctx)
        assert err in str(e.value)

        _call.return_value = (
            '',
            'failed to copy: httpReadSeeker: failed open: failed to do request: '
            'Get "https://cdn01.quay.io/quayio-production-s3/sha256/f8/f8a4970c": EOF',
            1,
        )
        with pytest.raises(_cephadm.Error) as e:
            _cephadm.command_pull(ctx)
        assert err in str(e.value)

    @mock.patch('cephadm.get_image_info_from_inspect', return_value={})
    @mock.patch('cephadm.infer_local_ceph_image', return_value='last_local_ceph_image')
    def test_image(self, _infer_local_ceph_image, _get_image_info_from_inspect):
        cmd = ['pull']
        with with_cephadm_ctx(cmd) as ctx:
            retval = _cephadm.command_pull(ctx)
            assert retval == 0
            assert ctx.image == _cephadm.DEFAULT_IMAGE

        with mock.patch.dict(os.environ, {"CEPHADM_IMAGE": 'cephadm_image_environ'}):
            cmd = ['pull']
            with with_cephadm_ctx(cmd) as ctx:
                retval = _cephadm.command_pull(ctx)
                assert retval == 0
                assert ctx.image == 'cephadm_image_environ'

            cmd = ['--image',  'cephadm_image_param', 'pull']
            with with_cephadm_ctx(cmd) as ctx:
                retval = _cephadm.command_pull(ctx)
                assert retval == 0
                assert ctx.image == 'cephadm_image_param'


class TestApplySpec:

    def test_extract_host_info_from_applied_spec(self, cephadm_fs):
        yaml = '''---
service_type: host
hostname: vm-00
addr: 192.168.122.44
labels:
 - example1
 - example2
---
service_type: host
hostname: vm-01
addr: 192.168.122.247
labels:
 - grafana
---      
service_type: host
hostname: vm-02
---
---      
service_type: rgw
service_id: myrgw
spec:
  rgw_frontend_ssl_certificate: |
    -----BEGIN PRIVATE KEY-----
    V2VyIGRhcyBsaWVzdCBpc3QgZG9vZi4gTG9yZW0gaXBzdW0gZG9sb3Igc2l0IGFt
    ZXQsIGNvbnNldGV0dXIgc2FkaXBzY2luZyBlbGl0ciwgc2VkIGRpYW0gbm9udW15
    IGVpcm1vZCB0ZW1wb3IgaW52aWR1bnQgdXQgbGFib3JlIGV0IGRvbG9yZSBtYWdu
    YSBhbGlxdXlhbSBlcmF0LCBzZWQgZGlhbSB2b2x1cHR1YS4gQXQgdmVybyBlb3Mg
    ZXQgYWNjdXNhbSBldCBqdXN0byBkdW8=
    -----END PRIVATE KEY-----
    -----BEGIN CERTIFICATE-----
    V2VyIGRhcyBsaWVzdCBpc3QgZG9vZi4gTG9yZW0gaXBzdW0gZG9sb3Igc2l0IGFt
    ZXQsIGNvbnNldGV0dXIgc2FkaXBzY2luZyBlbGl0ciwgc2VkIGRpYW0gbm9udW15
    IGVpcm1vZCB0ZW1wb3IgaW52aWR1bnQgdXQgbGFib3JlIGV0IGRvbG9yZSBtYWdu
    YSBhbGlxdXlhbSBlcmF0LCBzZWQgZGlhbSB2b2x1cHR1YS4gQXQgdmVybyBlb3Mg
    ZXQgYWNjdXNhbSBldCBqdXN0byBkdW8=
    -----END CERTIFICATE-----
  ssl: true
---  
'''

        cephadm_fs.create_file('spec.yml', contents=yaml)
        retdic = [{'hostname': 'vm-00', 'addr': '192.168.122.44'},
                  {'hostname': 'vm-01', 'addr': '192.168.122.247'},
                  {'hostname': 'vm-02',}]

        with open('spec.yml') as f:
            dic = _cephadm._extract_host_info_from_applied_spec(f)
            assert dic == retdic

    @mock.patch('cephadm.call', return_value=('', '', 0))
    @mock.patch('cephadm.logger')
    def test_distribute_ssh_keys(self, _logger, _call):
        ctx = _cephadm.CephadmContext()
        ctx.ssh_public_key = None
        ctx.ssh_user = 'root'

        host_spec = {'service_type': 'host', 'hostname': 'vm-02', 'addr': '192.168.122.165'}

        retval = _cephadm._distribute_ssh_keys(ctx, host_spec, 'bootstrap_hostname')

        assert retval == 0

        _call.return_value = ('', '', 1)

        retval = _cephadm._distribute_ssh_keys(ctx, host_spec, 'bootstrap_hostname')

        assert retval == 1


class TestSNMPGateway:
    V2c_config = {
        'snmp_community': 'public',
        'destination': '192.168.1.10:162',
        'snmp_version': 'V2c',
    }
    V3_no_priv_config = {
        'destination': '192.168.1.10:162',
        'snmp_version': 'V3',
        'snmp_v3_auth_username': 'myuser',
        'snmp_v3_auth_password': 'mypassword',
        'snmp_v3_auth_protocol': 'SHA',
        'snmp_v3_engine_id': '8000C53F00000000',
    }
    V3_priv_config = {
        'destination': '192.168.1.10:162',
        'snmp_version': 'V3',
        'snmp_v3_auth_username': 'myuser',
        'snmp_v3_auth_password': 'mypassword',
        'snmp_v3_auth_protocol': 'SHA',
        'snmp_v3_priv_protocol': 'DES',
        'snmp_v3_priv_password': 'mysecret',
        'snmp_v3_engine_id': '8000C53F00000000',
    }
    no_destination_config = {
        'snmp_version': 'V3',
        'snmp_v3_auth_username': 'myuser',
        'snmp_v3_auth_password': 'mypassword',
        'snmp_v3_auth_protocol': 'SHA',
        'snmp_v3_priv_protocol': 'DES',
        'snmp_v3_priv_password': 'mysecret',
        'snmp_v3_engine_id': '8000C53F00000000',
    }
    bad_version_config = {
        'snmp_community': 'public',
        'destination': '192.168.1.10:162',
        'snmp_version': 'V1',
    }

    def test_unit_run_V2c(self, cephadm_fs):
        fsid = 'ca734440-3dc6-11ec-9b98-5254002537a6'
        with with_cephadm_ctx(['--image=quay.io/ceph/snmp-notifier:v1.2.1'], list_networks={}) as ctx:
            import json
            ctx.config_json = json.dumps(self.V2c_config)
            ctx.fsid = fsid
            ctx.tcp_ports = '9464'
            _cephadm.get_parm.return_value = self.V2c_config

            ident = _cephadm.DaemonIdentity(fsid, 'snmp-gateway', 'daemon_id')
            c = _cephadm.get_container(ctx, ident)
            _cephadm.make_data_dir(ctx, ident)

            _cephadm.create_daemon_dirs(ctx, ident, 0, 0)
            with open(f'/var/lib/ceph/{fsid}/snmp-gateway.daemon_id/snmp-gateway.conf', 'r') as f:
                conf = f.read().rstrip()
                assert conf == 'SNMP_NOTIFIER_COMMUNITY=public'

            _cephadm.deploy_daemon_units(
                ctx,
                ident,
                0, 0,
                c,
                True, True
            )
            with open(f'/var/lib/ceph/{fsid}/snmp-gateway.daemon_id/unit.run', 'r') as f:
                run_cmd = f.readlines()[-1].rstrip()
                assert run_cmd.endswith('quay.io/ceph/snmp-notifier:v1.2.1 --web.listen-address=:9464 --snmp.destination=192.168.1.10:162 --snmp.version=V2c --log.level=info --snmp.trap-description-template=/etc/snmp_notifier/description-template.tpl')

    def test_unit_run_V3_noPriv(self, cephadm_fs):
        fsid = 'ca734440-3dc6-11ec-9b98-5254002537a6'
        with with_cephadm_ctx(['--image=quay.io/ceph/snmp-notifier:v1.2.1'], list_networks={}) as ctx:
            import json
            ctx.config_json = json.dumps(self.V3_no_priv_config)
            ctx.fsid = fsid
            ctx.tcp_ports = '9465'
            _cephadm.get_parm.return_value = self.V3_no_priv_config

            ident = _cephadm.DaemonIdentity(fsid, 'snmp-gateway', 'daemon_id')
            c = _cephadm.get_container(ctx, ident)
            _cephadm.make_data_dir(ctx, ident)

            _cephadm.create_daemon_dirs(ctx, ident, 0, 0)
            with open(f'/var/lib/ceph/{fsid}/snmp-gateway.daemon_id/snmp-gateway.conf', 'r') as f:
                conf = f.read()
                assert conf == 'SNMP_NOTIFIER_AUTH_USERNAME=myuser\nSNMP_NOTIFIER_AUTH_PASSWORD=mypassword\n'

            _cephadm.deploy_daemon_units(
                ctx,
                ident,
                0, 0,
                c,
                True, True
            )
            with open(f'/var/lib/ceph/{fsid}/snmp-gateway.daemon_id/unit.run', 'r') as f:
                run_cmd = f.readlines()[-1].rstrip()
                assert run_cmd.endswith('quay.io/ceph/snmp-notifier:v1.2.1 --web.listen-address=:9465 --snmp.destination=192.168.1.10:162 --snmp.version=V3 --log.level=info --snmp.trap-description-template=/etc/snmp_notifier/description-template.tpl --snmp.authentication-enabled --snmp.authentication-protocol=SHA --snmp.security-engine-id=8000C53F00000000')

    def test_unit_run_V3_Priv(self, cephadm_fs):
        fsid = 'ca734440-3dc6-11ec-9b98-5254002537a6'
        with with_cephadm_ctx(['--image=quay.io/ceph/snmp-notifier:v1.2.1'], list_networks={}) as ctx:
            import json
            ctx.config_json = json.dumps(self.V3_priv_config)
            ctx.fsid = fsid
            ctx.tcp_ports = '9464'
            _cephadm.get_parm.return_value = self.V3_priv_config

            ident = _cephadm.DaemonIdentity(fsid, 'snmp-gateway', 'daemon_id')
            c = _cephadm.get_container(ctx, ident)
            _cephadm.make_data_dir(ctx, ident)

            _cephadm.create_daemon_dirs(ctx, ident, 0, 0)
            with open(f'/var/lib/ceph/{fsid}/snmp-gateway.daemon_id/snmp-gateway.conf', 'r') as f:
                conf = f.read()
                assert conf == 'SNMP_NOTIFIER_AUTH_USERNAME=myuser\nSNMP_NOTIFIER_AUTH_PASSWORD=mypassword\nSNMP_NOTIFIER_PRIV_PASSWORD=mysecret\n'

            _cephadm.deploy_daemon_units(
                ctx,
                ident,
                0, 0,
                c,
                True, True
            )
            with open(f'/var/lib/ceph/{fsid}/snmp-gateway.daemon_id/unit.run', 'r') as f:
                run_cmd = f.readlines()[-1].rstrip()
                assert run_cmd.endswith('quay.io/ceph/snmp-notifier:v1.2.1 --web.listen-address=:9464 --snmp.destination=192.168.1.10:162 --snmp.version=V3 --log.level=info --snmp.trap-description-template=/etc/snmp_notifier/description-template.tpl --snmp.authentication-enabled --snmp.authentication-protocol=SHA --snmp.security-engine-id=8000C53F00000000 --snmp.private-enabled --snmp.private-protocol=DES')

    def test_unit_run_no_dest(self, cephadm_fs):
        fsid = 'ca734440-3dc6-11ec-9b98-5254002537a6'
        with with_cephadm_ctx(['--image=quay.io/ceph/snmp-notifier:v1.2.1'], list_networks={}) as ctx:
            import json
            ctx.config_json = json.dumps(self.no_destination_config)
            ctx.fsid = fsid
            ctx.tcp_ports = '9464'
            _cephadm.get_parm.return_value = self.no_destination_config

            with pytest.raises(Exception) as e:
                c = _cephadm.get_container(
                    ctx,
                    _cephadm.DaemonIdentity(fsid, 'snmp-gateway', 'daemon_id'),
                )
            assert str(e.value) == "config is missing destination attribute(<ip>:<port>) of the target SNMP listener"

    def test_unit_run_bad_version(self, cephadm_fs):
        fsid = 'ca734440-3dc6-11ec-9b98-5254002537a6'
        with with_cephadm_ctx(['--image=quay.io/ceph/snmp-notifier:v1.2.1'], list_networks={}) as ctx:
            import json
            ctx.config_json = json.dumps(self.bad_version_config)
            ctx.fsid = fsid
            ctx.tcp_ports = '9464'
            _cephadm.get_parm.return_value = self.bad_version_config

            with pytest.raises(Exception) as e:
                c = _cephadm.get_container(
                    ctx,
                    _cephadm.DaemonIdentity(fsid, 'snmp-gateway', 'daemon_id'),
                )
            assert str(e.value) == 'not a valid snmp version: V1'

class TestNetworkValidation:

    def test_ipv4_subnet(self):
        rc, v, msg = _cephadm.check_subnet('192.168.1.0/24')
        assert rc == 0 and v[0] == 4

    def test_ipv4_subnet_list(self):
        rc, v, msg = _cephadm.check_subnet('192.168.1.0/24,10.90.90.0/24')
        assert rc == 0 and not msg

    def test_ipv4_subnet_list_with_spaces(self):
        rc, v, msg = _cephadm.check_subnet('192.168.1.0/24, 10.90.90.0/24 ')
        assert rc == 0 and not msg

    def test_ipv4_subnet_badlist(self):
        rc, v, msg = _cephadm.check_subnet('192.168.1.0/24,192.168.1.1')
        assert rc == 1 and msg

    def test_ipv4_subnet_mixed(self):
        rc, v, msg = _cephadm.check_subnet('192.168.100.0/24,fe80::/64')
        assert rc == 0 and v == [4,6]

    def test_ipv6_subnet(self):
        rc, v, msg = _cephadm.check_subnet('fe80::/64')
        assert rc == 0 and v[0] == 6

    def test_subnet_mask_missing(self):
        rc, v, msg = _cephadm.check_subnet('192.168.1.58')
        assert rc == 1 and msg

    def test_subnet_mask_junk(self):
        rc, v, msg = _cephadm.check_subnet('wah')
        assert rc == 1 and msg

    def test_ip_in_subnet(self):
        # valid ip and only one valid subnet
        rc = _cephadm.ip_in_subnets('192.168.100.1', '192.168.100.0/24')
        assert rc is True

        # valid ip and valid subnets list without spaces
        rc = _cephadm.ip_in_subnets('192.168.100.1', '192.168.100.0/24,10.90.90.0/24')
        assert rc is True

        # valid ip and valid subnets list with spaces
        rc = _cephadm.ip_in_subnets('10.90.90.2', '192.168.1.0/24, 192.168.100.0/24, 10.90.90.0/24')
        assert rc is True

        # valid ip that doesn't belong to any subnet
        rc = _cephadm.ip_in_subnets('192.168.100.2', '192.168.50.0/24, 10.90.90.0/24')
        assert rc is False

        # valid ip that doesn't belong to the subnet (only 14 hosts)
        rc = _cephadm.ip_in_subnets('192.168.100.20', '192.168.100.0/28')
        assert rc is False

        # valid ip and valid IPV6 network
        rc = _cephadm.ip_in_subnets('fe80::5054:ff:fef4:873a', 'fe80::/64')
        assert rc is True

        # valid wrapped ip and valid IPV6 network
        rc = _cephadm.ip_in_subnets('[fe80::5054:ff:fef4:873a]', 'fe80::/64')
        assert rc is True

        # valid ip and that doesn't belong to IPV6 network
        rc = _cephadm.ip_in_subnets('fe80::5054:ff:fef4:873a', '2001:db8:85a3::/64')
        assert rc is False

        # invalid IPv4 and valid subnets list
        with pytest.raises(Exception):
            rc = _cephadm.ip_in_sublets('10.90.200.', '192.168.1.0/24, 192.168.100.0/24, 10.90.90.0/24')

        # invalid IPv6 and valid subnets list
        with pytest.raises(Exception):
            rc = _cephadm.ip_in_sublets('fe80:2030:31:24', 'fe80::/64')

    @pytest.mark.parametrize("conf", [
    """[global]
public_network='1.1.1.0/24,2.2.2.0/24'
cluster_network="3.3.3.0/24, 4.4.4.0/24"
""",
    """[global]
public_network=" 1.1.1.0/24,2.2.2.0/24 "
cluster_network=3.3.3.0/24, 4.4.4.0/24
""",
    """[global]
    public_network= 1.1.1.0/24,  2.2.2.0/24 
    cluster_network='3.3.3.0/24,4.4.4.0/24'
"""])
    @mock.patch('cephadm.list_networks')
    @mock.patch('cephadm.logger')
    def test_get_networks_from_conf(self, _logger, _list_networks, conf, cephadm_fs):
        cephadm_fs.create_file('ceph.conf', contents=conf)
        _list_networks.return_value = {'1.1.1.0/24': {'eth0': ['1.1.1.1']},
                                       '2.2.2.0/24': {'eth1': ['2.2.2.2']},
                                       '3.3.3.0/24': {'eth2': ['3.3.3.3']},
                                       '4.4.4.0/24': {'eth3': ['4.4.4.4']}}
        ctx = _cephadm.CephadmContext()
        ctx.config = 'ceph.conf'
        ctx.mon_ip = '1.1.1.1'
        ctx.cluster_network = None
        # what the cephadm module does with the public network string is
        # [x.strip() for x in out.split(',')]
        # so we must make sure our output, through that alteration,
        # generates correctly formatted networks
        def _str_to_networks(s):
            return [x.strip() for x in s.split(',')]
        public_network = _cephadm.get_public_net_from_cfg(ctx)
        assert _str_to_networks(public_network) == ['1.1.1.0/24', '2.2.2.0/24']
        cluster_network, ipv6 = _cephadm.prepare_cluster_network(ctx)
        assert not ipv6
        assert _str_to_networks(cluster_network) == ['3.3.3.0/24', '4.4.4.0/24']

class TestGetRouteInterface:

    CALL_MOCK = 'cephadmlib.net_utils.call'

    def test_ipv4_returns_dev(self):
        from cephadmlib.net_utils import get_route_interface
        route = json.dumps([{'dst': '192.168.1.5', 'dev': 'eth0', 'prefsrc': '192.168.1.1'}])
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=(route, '', 0)) as _call:
            assert get_route_interface(ctx, '192.168.1.5', False) == ('eth0', None)
        cmd = _call.call_args.args[1]
        assert cmd == ['ip', '-j', 'route', 'get', '192.168.1.5']

    def test_ipv6_uses_dash_6_and_returns_dev(self):
        from cephadmlib.net_utils import get_route_interface
        route = json.dumps([{'dst': '2001:db8::5', 'dev': 'eth1', 'prefsrc': '2001:db8::1'}])
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=(route, '', 0)) as _call:
            assert get_route_interface(ctx, '2001:db8::5', True) == ('eth1', None)
        cmd = _call.call_args.args[1]
        assert cmd == ['ip', '-6', '-j', 'route', 'get', '2001:db8::5']

    def test_route_mtu_is_returned(self):
        from cephadmlib.net_utils import get_route_interface
        route = json.dumps([{'dst': '192.168.1.5', 'dev': 'eth0', 'mtu': 1450}])
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=(route, '', 0)):
            assert get_route_interface(ctx, '192.168.1.5', False) == ('eth0', 1450)

    def test_local_route_type_returns_lo(self):
        from cephadmlib.net_utils import get_route_interface
        route = json.dumps([{'dst': '192.168.1.1', 'dev': 'eth0', 'type': 'local'}])
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=(route, '', 0)):
            assert get_route_interface(ctx, '192.168.1.1', False) == ('lo', None)

    def test_dev_lo_returns_lo(self):
        from cephadmlib.net_utils import get_route_interface
        route = json.dumps([{'dst': '127.0.0.1', 'dev': 'lo'}])
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=(route, '', 0)):
            assert get_route_interface(ctx, '127.0.0.1', False) == ('lo', None)

    def test_ip_command_failure_raises(self):
        from cephadmlib.net_utils import get_route_interface
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=('', 'network is unreachable', 1)):
            with pytest.raises(_cephadm.Error, match='ip route command failed'):
                get_route_interface(ctx, '192.168.1.5', False)

    def test_invalid_json_raises(self):
        from cephadmlib.net_utils import get_route_interface
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=('not json', '', 0)):
            with pytest.raises(_cephadm.Error, match='invalid JSON'):
                get_route_interface(ctx, '192.168.1.5', False)

    def test_empty_route_list_raises(self):
        from cephadmlib.net_utils import get_route_interface
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=('[]', '', 0)):
            with pytest.raises(_cephadm.Error, match='no route was returned'):
                get_route_interface(ctx, '192.168.1.5', False)

    def test_non_dict_route_entry_raises(self):
        from cephadmlib.net_utils import get_route_interface
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=(json.dumps(['oops']), '', 0)):
            with pytest.raises(_cephadm.Error, match='unexpected route data'):
                get_route_interface(ctx, '192.168.1.5', False)

    def test_route_without_dev_raises(self):
        from cephadmlib.net_utils import get_route_interface
        route = json.dumps([{'dst': '192.168.1.5', 'prefsrc': '192.168.1.1'}])
        ctx = _cephadm.CephadmContext()
        with mock.patch(self.CALL_MOCK, return_value=(route, '', 0)):
            with pytest.raises(_cephadm.Error, match='does not contain a network interface'):
                get_route_interface(ctx, '192.168.1.5', False)


class TestGetInterfaceMtu:

    def test_valid_mtu(self):
        from cephadmlib.host_facts import get_interface_mtu
        with mock.patch('cephadmlib.host_facts.read_file', return_value='9000'):
            assert get_interface_mtu('eth0') == 9000

    def test_unknown_mtu_raises(self):
        from cephadmlib.host_facts import get_interface_mtu
        with mock.patch('cephadmlib.host_facts.read_file', return_value='Unknown'):
            with pytest.raises(ValueError, match='Unable to determine MTU'):
                get_interface_mtu('eth0')


class TestCheckMtuPing:

    def test_ipv4_payload_size_for_mtu_9000(self):
        """MTU 9000 IPv4 → payload = 9000 - 28 = 8972, so -s 8972."""
        ctx = _cephadm.CephadmContext()
        with mock.patch('cephadm.find_program', return_value='/usr/bin/ping'), \
             mock.patch('cephadm.call', return_value=('', '', 0)) as _call:
            _cephadm.check_mtu_ping(ctx, '10.0.0.1', 8972, False)
        # The path-MTU probe is the second call (first is baseline)
        mtu_call = _call.call_args_list[1]
        cmd = mtu_call.args[1]
        assert '-s' in cmd
        assert cmd[cmd.index('-s') + 1] == '8972'

    def test_ipv6_payload_size_for_mtu_9000(self):
        """MTU 9000 IPv6 → payload = 9000 - 48 = 8952, so -s 8952."""
        ctx = _cephadm.CephadmContext()
        with mock.patch('cephadm.find_program', return_value='/usr/bin/ping'), \
             mock.patch('cephadm.call', return_value=('', '', 0)) as _call:
            _cephadm.check_mtu_ping(ctx, '2001:db8::1', 8952, True)
        mtu_call = _call.call_args_list[1]
        cmd = mtu_call.args[1]
        assert '-s' in cmd
        assert cmd[cmd.index('-s') + 1] == '8952'
        assert '-6' in cmd


class TestSysctl:
    @mock.patch('cephadmlib.sysctl.sysctl_get')
    def test_filter_sysctl_settings(self, _sysctl_get):
        from cephadmlib.sysctl import filter_sysctl_settings

        ctx = _cephadm.CephadmContext()
        input = [
            # comment-only lines should be ignored
            "# just a comment",
            # As should whitespace-only lines",
            "   \t ",
            "   =  \t  ",
            # inline comments are stripped when querying
            "something = value # inline comment",
            "fs.aio-max-nr = 1048576",
            "kernel.pid_max = 4194304",
            "vm.lowmem_reserve_ratio = 256\t256\t32\t0\t0",
            "  vm.max_map_count       =            65530    ",
            "  vm.max_map_count       =            65530    ",
        ]
        _sysctl_get.side_effect = [
            "value",
            "1",
            "4194304",
            "256\t256\t32\t0\t0",
            "65530",
            "something else",
        ]
        result = filter_sysctl_settings(ctx, input)
        assert len(_sysctl_get.call_args_list) == 6
        assert _sysctl_get.call_args_list[0].args[1] == "something"
        assert _sysctl_get.call_args_list[1].args[1] == "fs.aio-max-nr"
        assert _sysctl_get.call_args_list[2].args[1] == "kernel.pid_max"
        assert _sysctl_get.call_args_list[3].args[1] == "vm.lowmem_reserve_ratio"
        assert _sysctl_get.call_args_list[4].args[1] == "vm.max_map_count"
        assert _sysctl_get.call_args_list[5].args[1] == "vm.max_map_count"
        assert result == [
            "fs.aio-max-nr = 1048576",
            "  vm.max_map_count       =            65530    ",
        ]

class TestJaeger:
    @staticmethod
    def _make_config_blobs(es_urls: str, port: str = '4317') -> dict:
        config_yaml = (
            'service:\n'
            '  extensions: [jaeger_storage, jaeger_query]\n'
            '  pipelines:\n'
            '    traces:\n'
            '      receivers: [otlp]\n'
            '      exporters: [jaeger_storage_exporter]\n'
            'extensions:\n'
            '  jaeger_storage:\n'
            '    backends:\n'
            '      some_storage:\n'
            '        elasticsearch:\n'
            f'          server_urls: [{es_urls}]\n'
            '  jaeger_query:\n'
            '    storage:\n'
            '      traces: some_storage\n'
            'receivers:\n'
            '  otlp:\n'
            '    protocols:\n'
            '      grpc:\n'
            f'        endpoint: "0.0.0.0:{port}"\n'
            'exporters:\n'
            '  jaeger_storage_exporter:\n'
            '    trace_storage: some_storage\n'
        )
        return {'files': {'config.yaml': config_yaml}}

    def test_single_es(self, cephadm_fs):
        fsid = 'ca734440-3dc6-11ec-9b98-5254002537a6'
        with with_cephadm_ctx(['--image=quay.io/jaegertracing/jaeger:2.17.0'], list_networks={}) as ctx:
            ctx.config_blobs = self._make_config_blobs('http://192.168.0.1:9200')
            ctx.fsid = fsid
            ident = _cephadm.DaemonIdentity(fsid, 'jaeger', 'daemon_id')
            c = _cephadm.get_container(ctx, ident)
            _cephadm.create_daemon_dirs(ctx, ident, 0, 0)
            _cephadm.deploy_daemon_units(ctx, ident, 0, 0, c, True, True)
            config_path = f'/var/lib/ceph/{fsid}/jaeger.daemon_id/etc/jaeger/config.yaml'
            with open(config_path, 'r') as f:
                content = f.read()
            assert 'server_urls: [http://192.168.0.1:9200]' in content
            assert 'endpoint: "0.0.0.0:4317"' in content

    def test_multiple_es(self, cephadm_fs):
        fsid = 'ca734440-3dc6-11ec-9b98-5254002537a6'
        with with_cephadm_ctx(['--image=quay.io/jaegertracing/jaeger:2.17.0'], list_networks={}) as ctx:
            ctx.config_blobs = self._make_config_blobs(
                'http://192.168.0.1:9200,http://192.168.0.2:9300'
            )
            ctx.fsid = fsid
            ident = _cephadm.DaemonIdentity(fsid, 'jaeger', 'daemon_id')
            c = _cephadm.get_container(ctx, ident)
            _cephadm.create_daemon_dirs(ctx, ident, 0, 0)
            _cephadm.deploy_daemon_units(ctx, ident, 0, 0, c, True, True)
            config_path = f'/var/lib/ceph/{fsid}/jaeger.daemon_id/etc/jaeger/config.yaml'
            with open(config_path, 'r') as f:
                content = f.read()
            assert 'server_urls: [http://192.168.0.1:9200,http://192.168.0.2:9300]' in content
            assert 'endpoint: "0.0.0.0:4317"' in content

    def test_custom_port(self, cephadm_fs):
        fsid = 'ca734440-3dc6-11ec-9b98-5254002537a6'
        with with_cephadm_ctx(['--image=quay.io/jaegertracing/jaeger:2.17.0'], list_networks={}) as ctx:
            ctx.config_blobs = self._make_config_blobs(
                'http://192.168.0.1:9200', port='9999'
            )
            ctx.fsid = fsid
            ident = _cephadm.DaemonIdentity(fsid, 'jaeger', 'daemon_id')
            c = _cephadm.get_container(ctx, ident)
            _cephadm.create_daemon_dirs(ctx, ident, 0, 0)
            _cephadm.deploy_daemon_units(ctx, ident, 0, 0, c, True, True)
            config_path = f'/var/lib/ceph/{fsid}/jaeger.daemon_id/etc/jaeger/config.yaml'
            with open(config_path, 'r') as f:
                content = f.read()
            assert 'server_urls: [http://192.168.0.1:9200]' in content
            assert 'endpoint: "0.0.0.0:9999"' in content

class TestRescan(fake_filesystem_unittest.TestCase):

    def setUp(self):
        self.setUpPyfakefs()
        if not fake_filesystem.is_root():
            fake_filesystem.set_uid(0)

        self.fs.create_dir('/sys/class')
        self.ctx = _cephadm.CephadmContext()
        self.ctx.func = _cephadm.command_rescan_disks

    @mock.patch('cephadm.logger')
    def test_no_hbas(self, _logger):
        out = _cephadm.command_rescan_disks(self.ctx)
        assert out == 'Ok. No compatible HBAs found'

    @mock.patch('cephadm.logger')
    def test_success(self, _logger):
        self.fs.create_file('/sys/class/scsi_host/host0/scan')
        self.fs.create_file('/sys/class/scsi_host/host1/scan')
        out = _cephadm.command_rescan_disks(self.ctx)
        assert out.startswith('Ok. 2 adapters detected: 2 rescanned, 0 skipped, 0 failed')

    @mock.patch('cephadm.logger')
    def test_skip_usb_adapter(self, _logger):
        self.fs.create_file('/sys/class/scsi_host/host0/scan')
        self.fs.create_file('/sys/class/scsi_host/host1/scan')
        self.fs.create_file('/sys/class/scsi_host/host1/proc_name', contents='usb-storage')
        out = _cephadm.command_rescan_disks(self.ctx)
        assert out.startswith('Ok. 2 adapters detected: 1 rescanned, 1 skipped, 0 failed')

    @mock.patch('cephadm.logger')
    def test_skip_unknown_adapter(self, _logger):
        self.fs.create_file('/sys/class/scsi_host/host0/scan')
        self.fs.create_file('/sys/class/scsi_host/host1/scan')
        self.fs.create_file('/sys/class/scsi_host/host1/proc_name', contents='unknown')
        out = _cephadm.command_rescan_disks(self.ctx)
        assert out.startswith('Ok. 2 adapters detected: 1 rescanned, 1 skipped, 0 failed')


class TestRmClusterConfigCleanup(fake_filesystem_unittest.TestCase):
    """Tests for config cleanup logic in _rm_cluster()."""

    TEST_FSID = '00000000-0000-0000-0000-0000deadbeef'

    def setUp(self):
        self.setUpPyfakefs()
        if not fake_filesystem.is_root():
            fake_filesystem.set_uid(0)

        # Create directories that _rm_cluster expects
        self.fs.create_dir('/var/lib/ceph')
        self.fs.create_dir('/var/log/ceph')
        self.fs.create_dir('/run/cephadm')
        self.fs.create_dir('/etc/logrotate.d')
        self.fs.create_dir('/etc/systemd/system')
        self.fs.create_dir('/etc/sysctl.d')
        self.fs.create_dir('/etc/ceph')

    def _make_ctx(self):
        ctx = _cephadm.CephadmContext()
        ctx.fsid = self.TEST_FSID
        ctx.data_dir = '/var/lib/ceph'
        ctx.log_dir = '/var/log/ceph'
        ctx.unit_dir = '/etc/systemd/system'
        ctx.logrotate_dir = '/etc/logrotate.d'
        ctx.sysctl_dir = '/etc/sysctl.d'
        return ctx

    @mock.patch('cephadm.get_ceph_cluster_count', return_value=1)
    @mock.patch('cephadm.daemons_summary', return_value=[])
    @mock.patch('cephadmlib.systemd.terminate_service')
    @mock.patch('cephadm.terminate_service')
    @mock.patch('cephadmlib.call_wrappers.call', return_value=('', '', 0))
    @mock.patch('cephadm.call', return_value=('', '', 0))
    @mock.patch('cephadm.logger')
    def test_config_file_matching_fsid(
        self, _logger, _call, _call2, _term, _term2, _daemons, _count
    ):
        """ceph.conf with matching fsid - all config files should be removed."""
        conf_content = get_ceph_conf(fsid=self.TEST_FSID)
        self.fs.create_file('/etc/ceph/ceph.conf', contents=conf_content)
        self.fs.create_file('/etc/ceph/ceph.pub', contents='pubkey')
        self.fs.create_file('/etc/ceph/ceph.client.admin.keyring', contents='keyring')

        ctx = self._make_ctx()
        _cephadm._rm_cluster(ctx, keep_logs=True, zap_osds=False)

        assert not os.path.exists('/etc/ceph/ceph.conf')
        assert not os.path.exists('/etc/ceph/ceph.pub')
        assert not os.path.exists('/etc/ceph/ceph.client.admin.keyring')

    @mock.patch('cephadm.get_ceph_cluster_count', return_value=1)
    @mock.patch('cephadm.daemons_summary', return_value=[])
    @mock.patch('cephadmlib.systemd.terminate_service')
    @mock.patch('cephadm.terminate_service')
    @mock.patch('cephadmlib.call_wrappers.call', return_value=('', '', 0))
    @mock.patch('cephadm.call', return_value=('', '', 0))
    @mock.patch('cephadm.logger')
    def test_config_file_wrong_fsid(
        self, _logger, _call, _call2, _term, _term2, _daemons, _count
    ):
        """ceph.conf with non-matching fsid - files should be preserved and warning logged."""
        conf_content = get_ceph_conf(fsid='aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee')
        self.fs.create_file('/etc/ceph/ceph.conf', contents=conf_content)
        self.fs.create_file('/etc/ceph/ceph.pub', contents='pubkey')
        self.fs.create_file('/etc/ceph/ceph.client.admin.keyring', contents='keyring')

        ctx = self._make_ctx()
        _cephadm._rm_cluster(ctx, keep_logs=True, zap_osds=False)

        assert os.path.exists('/etc/ceph/ceph.conf')
        assert os.path.exists('/etc/ceph/ceph.pub')
        assert os.path.exists('/etc/ceph/ceph.client.admin.keyring')
        _logger.warning.assert_called_once()

    @mock.patch('cephadm.get_ceph_cluster_count', return_value=1)
    @mock.patch('cephadm.daemons_summary', return_value=[])
    @mock.patch('cephadmlib.systemd.terminate_service')
    @mock.patch('cephadm.terminate_service')
    @mock.patch('cephadmlib.call_wrappers.call', return_value=('', '', 0))
    @mock.patch('cephadm.call', return_value=('', '', 0))
    @mock.patch('cephadm.logger')
    def test_config_not_exists(
        self, _logger, _call, _call2, _term, _term2, _daemons, _count
    ):
        """ceph.conf doesn't exist - should not raise any error."""
        ctx = self._make_ctx()
        _cephadm._rm_cluster(ctx, keep_logs=True, zap_osds=False)

    @mock.patch('cephadm.get_ceph_cluster_count', return_value=1)
    @mock.patch('cephadm.daemons_summary', return_value=[])
    @mock.patch('cephadmlib.systemd.terminate_service')
    @mock.patch('cephadm.terminate_service')
    @mock.patch('cephadmlib.call_wrappers.call', return_value=('', '', 0))
    @mock.patch('cephadm.call', return_value=('', '', 0))
    @mock.patch('cephadm.logger')
    def test_config_empty_directory(
        self, _logger, _call, _call2, _term, _term2, _daemons, _count
    ):
        """ceph.conf is an empty directory (bind mount leftover) - should be removed."""
        self.fs.create_dir('/etc/ceph/ceph.conf')

        ctx = self._make_ctx()
        _cephadm._rm_cluster(ctx, keep_logs=True, zap_osds=False)

        assert not os.path.exists('/etc/ceph/ceph.conf')

    @mock.patch('cephadm.get_ceph_cluster_count', return_value=1)
    @mock.patch('cephadm.daemons_summary', return_value=[])
    @mock.patch('cephadmlib.systemd.terminate_service')
    @mock.patch('cephadm.terminate_service')
    @mock.patch('cephadmlib.call_wrappers.call', return_value=('', '', 0))
    @mock.patch('cephadm.call', return_value=('', '', 0))
    @mock.patch('cephadm.logger')
    def test_config_nonempty_directory(
        self, _logger, _call, _call2, _term, _term2, _daemons, _count
    ):
        """ceph.conf is a non-empty directory - should be left alone."""
        self.fs.create_dir('/etc/ceph/ceph.conf')
        self.fs.create_file('/etc/ceph/ceph.conf/somefile', contents='data')

        ctx = self._make_ctx()
        _cephadm._rm_cluster(ctx, keep_logs=True, zap_osds=False)

        assert os.path.exists('/etc/ceph/ceph.conf')
        assert os.path.isdir('/etc/ceph/ceph.conf')

    @mock.patch('cephadm.get_ceph_cluster_count', return_value=1)
    @mock.patch('cephadm.daemons_summary', return_value=[])
    @mock.patch('cephadmlib.systemd.terminate_service')
    @mock.patch('cephadm.terminate_service')
    @mock.patch('cephadmlib.call_wrappers.call', return_value=('', '', 0))
    @mock.patch('cephadm.call', return_value=('', '', 0))
    @mock.patch('cephadm.logger')
    def test_metrics_push_dropin_directory_removed(
        self, _logger, _call, _call2, _term, _term2, _daemons, _count
    ):
        """A systemctl edit drop-in must not abort cluster removal."""
        unit_dir = '/etc/systemd/system'
        prefix = f'ceph-{self.TEST_FSID}-metrics-push@rgw.foo'
        self.fs.create_file(f'{unit_dir}/{prefix}.service', contents='[Service]\n')
        self.fs.create_file(f'{unit_dir}/{prefix}.timer', contents='[Timer]\n')
        dropin = f'{unit_dir}/{prefix}.service.d'
        self.fs.create_file(f'{dropin}/override.conf', contents='[Service]\n')
        # Symlink to a directory: remove the link, leave the target alone.
        self.fs.create_dir('/var/lib/keep-me')
        self.fs.create_file('/var/lib/keep-me/data', contents='x')
        self.fs.create_symlink(f'{unit_dir}/{prefix}.linked.service', '/var/lib/keep-me')
        other_fsid = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
        other = f'{unit_dir}/ceph-{other_fsid}-metrics-push@rgw.foo.service'
        self.fs.create_file(other, contents='[Service]\n')

        ctx = self._make_ctx()
        _cephadm._rm_cluster(ctx, keep_logs=True, zap_osds=False)

        assert not os.path.exists(f'{unit_dir}/{prefix}.service')
        assert not os.path.exists(f'{unit_dir}/{prefix}.timer')
        assert not os.path.exists(dropin)
        assert not os.path.lexists(f'{unit_dir}/{prefix}.linked.service')
        assert os.path.exists('/var/lib/keep-me/data')
        assert os.path.exists(other)

    @mock.patch('cephadm.get_ceph_cluster_count', return_value=1)
    @mock.patch('cephadm.daemons_summary', return_value=[])
    @mock.patch('cephadmlib.systemd.terminate_service')
    @mock.patch('cephadm.terminate_service')
    @mock.patch('cephadmlib.call_wrappers.call', return_value=('', '', 0))
    @mock.patch('cephadm.call', return_value=('', '', 0))
    @mock.patch('cephadm.logger')
    def test_gap_list_units_removed(
        self, _logger, _call, _call2, _term, _term2, _daemons, _count
    ):
        """gap-list timer/service units and drop-in dirs must be removed."""
        unit_dir = '/etc/systemd/system'
        prefix = f'ceph-{self.TEST_FSID}-gap-list@rgw-gap-list.foo'
        self.fs.create_file(f'{unit_dir}/{prefix}.service', contents='[Service]\n')
        self.fs.create_file(f'{unit_dir}/{prefix}.timer', contents='[Timer]\n')
        dropin = f'{unit_dir}/{prefix}.service.d'
        self.fs.create_file(f'{dropin}/override.conf', contents='[Service]\n')
        other_fsid = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
        other = f'{unit_dir}/ceph-{other_fsid}-gap-list@rgw-gap-list.foo.service'
        self.fs.create_file(other, contents='[Service]\n')

        ctx = self._make_ctx()
        _cephadm._rm_cluster(ctx, keep_logs=True, zap_osds=False)

        assert not os.path.exists(f'{unit_dir}/{prefix}.service')
        assert not os.path.exists(f'{unit_dir}/{prefix}.timer')
        assert not os.path.exists(dropin)
        assert os.path.exists(other)


def _metrics_endpoint_record(endpoint, url, zone):
    return (
        f'endpoint={endpoint}\n'
        f'pushgateway_url={url}\n'
        f'zone_name={zone}\n'
    )


def test_metrics_push_timer_repeats_after_the_run_finishes():
    from cephadmlib.templating import Templates
    unit = _cephadm.templating.render(
        _cephadm.CephadmContext(),
        Templates.ceph_timer,
        fsid='fsid',
        job_description='RGW metrics push',
        interval_sec=60,
        randomized_delay_sec=6,
    )
    assert 'OnActiveSec=60s' in unit
    assert 'OnUnitInactiveSec=60s' in unit
    assert 'OnUnitActiveSec=' not in unit


def test_timer_initial_trigger_separate_from_interval():
    from cephadmlib.templating import Templates
    unit = _cephadm.templating.render(
        _cephadm.CephadmContext(),
        Templates.ceph_timer,
        fsid='fsid',
        job_description='rgw-gap-list scan',
        interval_sec=1296000,
        randomized_delay_sec=300,
        on_active_sec=600,
    )
    # first run soon after activation, recurrence on the long interval
    assert 'OnActiveSec=600s' in unit
    assert 'OnUnitInactiveSec=1296000s' in unit


def test_read_metrics_push_endpoint_roundtrip(tmp_path):
    path = tmp_path / 'metrics-push.endpoint'
    endpoint = 'http://h:9091/metrics/job/rgw-bucket-usage/zone/abc=1'
    path.write_text(_metrics_endpoint_record(endpoint, 'http://h:9091', 'zone a'))
    saved = _cephadm._read_metrics_push_endpoint(str(path))
    assert saved['endpoint'] == endpoint
    assert saved['pushgateway_url'] == 'http://h:9091'
    assert saved['zone_name'] == 'zone a'
    assert _cephadm._read_metrics_push_endpoint(str(tmp_path / 'missing')) == {}


def test_metrics_push_target_changed_ignores_empty_record():
    saved = {
        'endpoint': 'http://h:9091/metrics/job/rgw-bucket-usage/zone/abc',
        'pushgateway_url': 'http://h:9091',
        'zone_name': 'z1',
    }
    assert not _cephadm._metrics_push_target_changed(saved, 'http://h:9091', 'z1')
    assert _cephadm._metrics_push_target_changed(saved, 'http://h:9091', 'z2')
    assert _cephadm._metrics_push_target_changed(saved, 'http://other:9091', 'z1')
    assert not _cephadm._metrics_push_target_changed({}, 'http://h:9091', 'z1')


def _metrics_push_ident(tmp_path):
    from cephadmlib.daemon_identity import DaemonIdentity
    ident = DaemonIdentity('fsid', 'rgw', 'zone.host.a')
    ctx = _cephadm.CephadmContext()
    ctx.data_dir = str(tmp_path)
    data = os.path.join(ident.data_dir(ctx.data_dir))
    os.makedirs(data)
    return ctx, ident, data


def test_retire_handoff_keeps_pushgateway_group(tmp_path, monkeypatch):
    ctx, ident, data = _metrics_push_ident(tmp_path)
    path = os.path.join(data, 'metrics-push.endpoint')
    endpoint = 'http://h:9091/metrics/job/rgw-bucket-usage/zone/abc'
    with open(path, 'w') as f:
        f.write(_metrics_endpoint_record(endpoint, 'http://h:9091', 'z1'))
    deleted = []
    monkeypatch.setattr(
        _cephadm.systemd_unit, 'remove_timer_unit', lambda *a, **k: None)
    monkeypatch.setattr(
        _cephadm, '_delete_pushgateway_group',
        lambda *a, **k: deleted.append(a[2]) or True)

    _cephadm._retire_metrics_push_timer(
        ctx, ident,
        desired={'pushgateway_url': 'http://h:9091', 'zone_name': 'z1'},
        force_delete=False,
    )
    assert deleted == []
    assert os.path.exists(path)


def test_retire_disable_deletes_pushgateway_group(tmp_path, monkeypatch):
    ctx, ident, data = _metrics_push_ident(tmp_path)
    path = os.path.join(data, 'metrics-push.endpoint')
    endpoint = 'http://h:9091/metrics/job/rgw-bucket-usage/zone/abc'
    with open(path, 'w') as f:
        f.write(_metrics_endpoint_record(endpoint, 'http://h:9091', 'z1'))
    deleted = []
    monkeypatch.setattr(
        _cephadm.systemd_unit, 'remove_timer_unit', lambda *a, **k: None)
    monkeypatch.setattr(
        _cephadm, '_delete_pushgateway_group',
        lambda *a, **k: deleted.append(a[2]) or True)

    _cephadm._retire_metrics_push_timer(
        ctx, ident, desired=None, force_delete=True)
    assert deleted == [endpoint]
    assert not os.path.exists(path)


def test_retire_retarget_deletes_previous_group(tmp_path, monkeypatch):
    ctx, ident, data = _metrics_push_ident(tmp_path)
    path = os.path.join(data, 'metrics-push.endpoint')
    endpoint = 'http://h:9091/metrics/job/rgw-bucket-usage/zone/old'
    with open(path, 'w') as f:
        f.write(_metrics_endpoint_record(endpoint, 'http://h:9091', 'oldzone'))
    deleted = []
    monkeypatch.setattr(
        _cephadm.systemd_unit, 'remove_timer_unit', lambda *a, **k: None)
    monkeypatch.setattr(
        _cephadm, '_delete_pushgateway_group',
        lambda *a, **k: deleted.append(a[2]) or True)

    _cephadm._retire_metrics_push_timer(
        ctx, ident,
        desired={'pushgateway_url': 'http://h:9091', 'zone_name': 'newzone'},
        force_delete=False,
    )
    assert deleted == [endpoint]
    assert not os.path.exists(path)


def test_retire_keeps_record_when_delete_fails(tmp_path, monkeypatch):
    ctx, ident, data = _metrics_push_ident(tmp_path)
    path = os.path.join(data, 'metrics-push.endpoint')
    with open(path, 'w') as f:
        f.write(_metrics_endpoint_record(
            'http://h:9091/metrics/job/rgw-bucket-usage/zone/abc',
            'http://h:9091', 'z1'))
    monkeypatch.setattr(
        _cephadm.systemd_unit, 'remove_timer_unit', lambda *a, **k: None)
    monkeypatch.setattr(
        _cephadm, '_delete_pushgateway_group', lambda *a, **k: False)

    _cephadm._retire_metrics_push_timer(
        ctx, ident, desired=None, force_delete=True)
    assert os.path.exists(path)


def test_deploy_deletes_group_when_zone_changes(tmp_path, monkeypatch):
    ctx, ident, data = _metrics_push_ident(tmp_path)
    ctx.container_engine = mock.Mock()
    ctx.container_engine.path = '/usr/bin/podman'
    path = os.path.join(data, 'metrics-push.endpoint')
    endpoint = 'http://h:9091/metrics/job/rgw-bucket-usage/zone/old'
    with open(path, 'w') as f:
        f.write(_metrics_endpoint_record(endpoint, 'http://h:9091', 'oldzone'))
    events = []
    monkeypatch.setattr(
        _cephadm.systemd_unit, 'remove_timer_unit',
        lambda *a, **k: events.append('remove'))
    monkeypatch.setattr(
        _cephadm.systemd_unit, 'install_timer_unit',
        lambda *a, **k: events.append('install'))
    monkeypatch.setattr(
        _cephadm, '_delete_pushgateway_group',
        lambda *a, **k: events.append(('delete', a[2])) or True)

    _cephadm._deploy_metrics_push_timer(ctx, ident, {
        'pushgateway_url': 'http://h:9091',
        'zone_name': 'newzone',
        'interval': 3600,
        'timeout': 300,
    })
    assert events[0] == 'remove'
    assert events[1] == ('delete', endpoint)
    assert events[-1] == 'install'
    assert not os.path.exists(path)
    script = open(os.path.join(data, 'metrics-push.run')).read()
    assert 'ENDPOINT_FILE=' in script
    assert '-X DELETE' in script
    assert "printf 'zone_name=%s\\n' newzone" in script
    subprocess.check_call(['bash', '-n', os.path.join(data, 'metrics-push.run')])


def test_deploy_keeps_group_when_target_is_unchanged(tmp_path, monkeypatch):
    ctx, ident, data = _metrics_push_ident(tmp_path)
    ctx.container_engine = mock.Mock()
    ctx.container_engine.path = '/usr/bin/podman'
    path = os.path.join(data, 'metrics-push.endpoint')
    with open(path, 'w') as f:
        f.write(_metrics_endpoint_record(
            'http://h:9091/metrics/job/rgw-bucket-usage/zone/abc',
            'http://h:9091', 'z1'))
    deleted = []
    monkeypatch.setattr(
        _cephadm.systemd_unit, 'install_timer_unit', lambda *a, **k: None)
    monkeypatch.setattr(
        _cephadm, '_delete_pushgateway_group',
        lambda *a, **k: deleted.append(a[2]) or True)

    _cephadm._deploy_metrics_push_timer(ctx, ident, {
        'pushgateway_url': 'http://h:9091',
        'zone_name': 'z1',
        'interval': 1800,
        'timeout': 120,
    })
    assert deleted == []
    assert os.path.exists(path)


def test_pushgateway_delete_accepts_already_gone(monkeypatch):
    ctx = _cephadm.CephadmContext()
    ctx.container_engine = mock.Mock()
    ctx.container_engine.path = '/usr/bin/podman'
    from cephadmlib.daemon_identity import DaemonIdentity
    ident = DaemonIdentity('fsid', 'rgw', 'zone.host.a')
    ctx.data_dir = '/var/lib/ceph'
    seen = {}

    def fake_call(ctx, cmd, **kwargs):
        seen['cmd'] = cmd
        if cmd[1:2] == ['ps']:
            return 'cid\n', '', 0
        return '404', '', 0

    monkeypatch.setattr(_cephadm, 'call', fake_call)
    assert _cephadm._delete_pushgateway_group(
        ctx, ident, 'http://h:9091/metrics/job/rgw-bucket-usage/zone/abc')
    assert seen['cmd'][:3] == ['/usr/bin/podman', 'exec', 'cid']
    assert 'DELETE' in seen['cmd']
    assert seen['cmd'][-1].endswith('/zone/abc')


class TestZapOsds(object):
    FSID = '50e242f4-59a8-11f1-b582-fa163efd19cc'
    OTHER_FSID = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'

    def _ctx(self):
        ctx = _cephadm.CephadmContext()
        ctx.fsid = self.FSID
        ctx.image = 'quay.io/ceph/ceph:test'
        return ctx

    def _run(self, inventory, raw_list, lvm_list=None):
        zapped = []

        def fake_container(ctx, args=None, **kwargs):
            m = mock.Mock()
            m.run_cmd.return_value = list(args or [])
            return m

        def fake_call_throws(ctx, cmd, **kwargs):
            if cmd and cmd[0] == 'raw':
                return json.dumps(raw_list), '', 0
            if cmd and len(cmd) >= 2 and cmd[0] == 'lvm' and cmd[1] == 'list':
                return json.dumps({} if lvm_list is None else lvm_list), '', 0
            return json.dumps(inventory), '', 0

        with mock.patch('cephadm.get_container_mounts_for_type', return_value={}), \
                mock.patch('cephadm.get_ceph_volume_container', side_effect=fake_container), \
                mock.patch('cephadm.call_throws', side_effect=fake_call_throws), \
                mock.patch('cephadm._zap', side_effect=lambda ctx, path: zapped.append(path)):
            _cephadm._zap_osds(self._ctx())
        return zapped

    def test_zaps_raw_devices_matching_fsid(self):
        zapped = self._run(
            inventory=[],
            raw_list={
                'osd-1': {
                    'ceph_fsid': self.FSID,
                    'device': '/dev/vdb',
                    'osd_id': 0,
                },
                'osd-2': {
                    'ceph_fsid': self.FSID,
                    'device': '/dev/vdc',
                    'osd_id': 1,
                },
                'osd-other': {
                    'ceph_fsid': self.OTHER_FSID,
                    'device': '/dev/vdd',
                    'osd_id': 2,
                },
            },
        )
        assert zapped == ['/dev/vdb', '/dev/vdc']

    def test_zaps_raw_db_and_wal_devices(self):
        zapped = self._run(
            inventory=[],
            raw_list={
                'osd-1': {
                    'ceph_fsid': self.FSID,
                    'device': '/dev/sda',
                    'device_db': '/dev/nvme0n1',
                    'device_wal': '/dev/nvme1n1',
                    'osd_id': 0,
                },
            },
        )
        assert zapped == ['/dev/sda', '/dev/nvme0n1', '/dev/nvme1n1']

    def test_zaps_lvm_and_raw_devices(self):
        zapped = self._run(
            inventory=[
                {
                    'path': '/dev/vdb',
                    'ceph_device_lvm': True,
                    'lvs': [{'name': 'osd-block-1', 'cluster_fsid': self.FSID}],
                },
                {
                    'path': '/dev/vdc',
                    'ceph_device_lvm': False,
                    'lvs': [],
                },
            ],
            raw_list={
                'osd-raw': {
                    'ceph_fsid': self.FSID,
                    'device': '/dev/vdc',
                    'osd_id': 1,
                },
            },
        )
        assert zapped == ['/dev/vdb', '/dev/vdc']

    def test_skips_lvm_only_when_no_raw_osds(self):
        zapped = self._run(
            inventory=[
                {
                    'path': '/dev/vdb',
                    'ceph_device_lvm': True,
                    'lvs': [{'name': 'osd-block-1', 'cluster_fsid': self.FSID}],
                },
            ],
            raw_list={},
        )
        assert zapped == ['/dev/vdb']

    def test_does_not_zap_when_no_matching_osds(self):
        zapped = self._run(
            inventory=[
                {
                    'path': '/dev/vdb',
                    'ceph_device_lvm': False,
                    'lvs': [],
                },
            ],
            raw_list={
                'osd-other': {
                    'ceph_fsid': self.OTHER_FSID,
                    'device': '/dev/vdb',
                    'osd_id': 0,
                },
            },
        )
        assert zapped == []

    def test_zaps_lvm_with_legacy_ceph_device_field(self):
        # Squid 19.2.3 cephadm required ceph_device_lvm while ceph-volume
        # still emitted ceph_device, so a matching LV was ignored.
        zapped = self._run(
            inventory=[
                {
                    'path': '/dev/vdb',
                    'ceph_device': True,
                    'lvs': [{'name': 'osd-block-1', 'cluster_fsid': self.FSID}],
                },
            ],
            raw_list={},
        )
        assert zapped == ['/dev/vdb']

    def test_zaps_lvm_when_device_flag_is_false(self):
        zapped = self._run(
            inventory=[
                {
                    'path': '/dev/vdb',
                    'ceph_device_lvm': False,
                    'lvs': [{'name': 'osd-block-1', 'cluster_fsid': self.FSID}],
                },
            ],
            raw_list={},
        )
        assert zapped == ['/dev/vdb']

    def test_does_not_zap_lvm_from_another_cluster(self):
        zapped = self._run(
            inventory=[
                {
                    'path': '/dev/vdb',
                    'ceph_device_lvm': True,
                    'lvs': [{
                        'name': 'osd-block-1',
                        'cluster_fsid': self.OTHER_FSID,
                    }],
                },
            ],
            raw_list={},
        )
        assert zapped == []

    def test_does_not_zap_disk_shared_with_non_ceph_lv(self):
        zapped = self._run(
            inventory=[
                {
                    'path': '/dev/vdb',
                    'ceph_device_lvm': True,
                    'lvs': [
                        {'name': 'osd-block-1', 'cluster_fsid': self.FSID},
                        {'name': 'data', 'comment': 'not used by ceph'},
                    ],
                },
            ],
            raw_list={},
        )
        assert zapped == []

    def test_zaps_lv_path_when_inventory_has_no_lvs(self):
        zapped = self._run(
            inventory=[{'path': '/dev/vdb', 'lvs': []}],
            raw_list={},
            lvm_list={
                '0': [{
                    'path': '/dev/ceph-vg/osd-block-1',
                    'type': 'block',
                    'tags': {'ceph.cluster_fsid': self.FSID},
                    'devices': ['/dev/vdb'],
                }],
            },
        )
        assert zapped == ['/dev/ceph-vg/osd-block-1']

    def test_lvm_list_does_not_zap_lv_on_disk_already_wiped(self):
        zapped = self._run(
            inventory=[{
                'path': '/dev/vdb',
                'lvs': [{'name': 'osd-block-1', 'cluster_fsid': self.FSID}],
            }],
            raw_list={},
            lvm_list={
                '0': [{
                    'path': '/dev/ceph-vg/osd-block-1',
                    'tags': {'ceph.cluster_fsid': self.FSID},
                    'devices': ['/dev/vdb'],
                }],
            },
        )
        assert zapped == ['/dev/vdb']

    def test_lvm_list_zaps_only_the_ceph_lv_on_a_shared_disk(self):
        zapped = self._run(
            inventory=[{
                'path': '/dev/vdb',
                'ceph_device_lvm': True,
                'lvs': [
                    {'name': 'osd-block-1', 'cluster_fsid': self.FSID},
                    {'name': 'data', 'comment': 'not used by ceph'},
                ],
            }],
            raw_list={},
            lvm_list={
                '0': [{
                    'path': '/dev/ceph-vg/osd-block-1',
                    'tags': {'ceph.cluster_fsid': self.FSID},
                    'devices': ['/dev/vdb'],
                }],
            },
        )
        assert zapped == ['/dev/ceph-vg/osd-block-1']

    def test_lvm_list_skips_other_cluster(self):
        zapped = self._run(
            inventory=[],
            raw_list={},
            lvm_list={
                '0': [{
                    'path': '/dev/ceph-vg/osd-block-1',
                    'tags': {'ceph.cluster_fsid': self.OTHER_FSID},
                    'devices': ['/dev/vdb'],
                }],
            },
        )
        assert zapped == []

    def test_lvm_list_zaps_db_device_with_the_block_lv(self):
        zapped = self._run(
            inventory=[],
            raw_list={},
            lvm_list={
                '0': [
                    {
                        'path': '/dev/ceph-vg/osd-block-1',
                        'tags': {'ceph.cluster_fsid': self.FSID},
                        'devices': ['/dev/vdb'],
                    },
                    {
                        'path': '/dev/nvme0n1',
                        'type': 'db',
                        'tags': {'PARTUUID': 'abc'},
                    },
                ],
            },
        )
        assert zapped == ['/dev/ceph-vg/osd-block-1', '/dev/nvme0n1']


class TestGapListTimer:
    def _deploy(self, tmp_path, gap_list):
        ctx = _cephadm.CephadmContext()
        ctx.data_dir = str(tmp_path)
        ctx.container_engine = mock.Mock(path='/usr/bin/podman')
        ident = _cephadm.DaemonIdentity('fsid', 'rgw-gap-list', 'host.abc')
        (tmp_path / 'fsid' / 'rgw-gap-list.host.abc').mkdir(parents=True)
        gap_list = {'pool': 'data', 'sync_pool': 'index', **gap_list}
        with mock.patch('cephadmlib.systemd_unit.install_timer_unit') as timer:
            _cephadm._deploy_gap_list_timer(ctx, ident, gap_list)
        script = (
            tmp_path / 'fsid' / 'rgw-gap-list.host.abc' / 'gap-list.run'
        ).read_text()
        return script, timer

    def test_script_uses_daemon_identity_not_admin(self, tmp_path):
        script, _ = self._deploy(
            tmp_path, {'scan_interval': 900, 'scan_timeout': 200}
        )
        client = 'client.rgw-gap-list.host.abc'
        keyring = '/var/lib/ceph/rgw-gap-list/ceph-host.abc/keyring'
        # the script's own rados connection
        assert f'--ceph_client_name {client}' in script
        assert f'--ceph_client_keyring {keyring}' in script
        # radosgw-admin subprocesses only understand CEPH_ARGS
        assert f'CEPH_ARGS="-n {client} -k {keyring}"' in script
        assert 'client.admin' not in script

    def test_timeout_runs_inside_container_and_filter_is_anchored(
        self, tmp_path
    ):
        script, timer = self._deploy(
            tmp_path, {'scan_interval': 900, 'scan_timeout': 200}
        )
        # in-container timeout escalates to SIGKILL after a grace period
        assert 'timeout --kill-after=30s 200s /usr/bin/rgw-gap-list' in script
        assert '--filter "name=^' in script
        assert timer.call_args.kwargs['interval_sec'] == 900
        # host deadline outlasts in-container timeout (200) + grace (30) + 60
        assert timer.call_args.kwargs['timeout_sec'] == 290
        # First run fires soon after (re)activation, not a full interval
        # later, so reboots cannot indefinitely postpone the initial scan.
        assert timer.call_args.kwargs['on_active_sec'] == 600

    def test_initial_trigger_capped_by_short_interval(self, tmp_path):
        _, timer = self._deploy(
            tmp_path, {'scan_interval': 400, 'scan_timeout': 200}
        )
        assert timer.call_args.kwargs['on_active_sec'] == 400

    def test_host_deadline_outlasts_in_container_timeout(self, tmp_path):
        # Large timeout: grace caps at 300, host deadline = timeout+300+60,
        # and must be strictly greater than the in-container timeout so the
        # wrapper always records a result before systemd force-stops it.
        script, timer = self._deploy(
            tmp_path, {'scan_interval': 1296000, 'scan_timeout': 86400}
        )
        assert 'timeout --kill-after=300s 86400s' in script
        assert timer.call_args.kwargs['timeout_sec'] == 86760
        assert timer.call_args.kwargs['timeout_sec'] > 86400

    def test_options_are_quoted(self, tmp_path):
        script, _ = self._deploy(
            tmp_path,
            {
                'pool': 'a b',
                'bucket_list': 'x; y',
                'exclude_list': 'z',
                'extra_opts': '-vv',
            },
        )
        assert "-p 'a b'" in script
        assert "-b 'x; y'" in script
        assert '-e z' in script
        assert script.rstrip().count('-vv') == 1

    def test_missing_pools_are_rejected(self, tmp_path):
        ctx = _cephadm.CephadmContext()
        ctx.data_dir = str(tmp_path)
        ctx.container_engine = mock.Mock(path='/usr/bin/podman')
        ident = _cephadm.DaemonIdentity('fsid', 'rgw-gap-list', 'host.abc')
        with pytest.raises(_cephadm.Error, match='pool and sync_pool'):
            _cephadm._deploy_gap_list_timer(ctx, ident, {})

    def test_script_missing_is_skipped_not_failed(self, tmp_path):
        script, _ = self._deploy(tmp_path, {})
        assert 'command -v /usr/bin/rgw-gap-list' in script
        assert 'rgw-gap-list.py' not in script
        assert '"reason\\": \\"script_missing' in script

    def test_extra_opts_with_hash_produces_valid_bash(self, tmp_path):
        # A stray '#' in extra_opts must not comment out the rest of the
        # generated command line; each token is shell-quoted.
        script, _ = self._deploy(tmp_path, {'extra_opts': '-vv #'})
        assert "-vv '#'" in script
        import shutil
        bash = shutil.which('bash')
        if bash:
            p = tmp_path / 'fsid' / 'rgw-gap-list.host.abc' / 'gap-list.run'
            rc = subprocess.run([bash, '-n', str(p)])
            assert rc.returncode == 0
