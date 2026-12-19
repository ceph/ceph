import os
import stat
import pytest
from textwrap import dedent
import json
from ceph_volume.util import prepare
from ceph_volume.util.prepare import system
from ceph_volume import conf
from ceph_volume.tests.conftest import Factory
from ceph_volume.objectstore.baseobjectstore import BaseObjectStore
from unittest.mock import patch


class TestOSDIDAvailable(object):

    def test_false_if_id_is_none(self):
        assert not prepare.osd_id_available(None)

    def test_returncode_is_not_zero(self, monkeypatch):
        monkeypatch.setattr('ceph_volume.process.call', lambda *a, **kw: ('', '', 1))
        with pytest.raises(RuntimeError):
            prepare.osd_id_available(1)

    def test_id_does_exist_but_not_available(self, monkeypatch):
        stdout = dict(nodes=[
            dict(id=0, status="up"),
        ])
        stdout = ['', json.dumps(stdout)]
        monkeypatch.setattr('ceph_volume.process.call', lambda *a, **kw: (stdout, '', 0))
        result = prepare.osd_id_available(0)
        assert not result

    def test_id_does_not_exist(self, monkeypatch):
        stdout = dict(nodes=[
            dict(id=0),
        ])
        stdout = ['', json.dumps(stdout)]
        monkeypatch.setattr('ceph_volume.process.call', lambda *a, **kw: (stdout, '', 0))
        result = prepare.osd_id_available(1)
        assert result

    def test_returns_true_when_id_is_destroyed(self, monkeypatch):
        stdout = dict(nodes=[
            dict(id=0, status="destroyed"),
        ])
        stdout = ['', json.dumps(stdout)]
        monkeypatch.setattr('ceph_volume.process.call', lambda *a, **kw: (stdout, '', 0))
        result = prepare.osd_id_available(0)
        assert result


class TestWriteKeyring(object):

    # base64 of a well-formed key: type 1, 16 bytes of secret
    KEY = 'AQAAAAAAAAAAABAAc3ludGhldGljLWtleS0wMQ=='

    @pytest.fixture
    def written(self, monkeypatch, tmp_path):
        monkeypatch.setattr(conf, 'cluster', 'ceph')
        commands = []
        chowned = []

        def call(command, **kw):
            commands.append(command)
            return [], [], 0

        monkeypatch.setattr('ceph_volume.process.call', call)
        monkeypatch.setattr(system, 'chown', lambda path, **kw: chowned.append(path))
        real_open = prepare.os.open

        def os_open(path, flags, mode=0o777, **kw):
            # the OSD directory is replaced by tmp_path
            if path.startswith('/var/lib/ceph/osd/ceph-1/'):
                path = str(tmp_path / os.path.basename(path))
            return real_open(path, flags, mode, **kw)

        monkeypatch.setattr(prepare.os, 'open', os_open)
        return commands, chowned, tmp_path

    @pytest.mark.parametrize('kwargs, keyring_name, name', [
        ({}, 'keyring', 'osd.1'),
        ({'keyring_name': 'lockbox.keyring', 'name': 'client.osd-lockbox.fsid'},
         'lockbox.keyring', 'client.osd-lockbox.fsid'),
    ])
    def test_key_is_not_on_a_command_line(self, written, kwargs, keyring_name, name):
        commands, chowned, tmp_path = written
        prepare.write_keyring('1', self.KEY, **kwargs)
        assert [c for c in commands if any(self.KEY in arg for arg in c)] == []
        keyring = tmp_path / keyring_name
        assert keyring.read_text() == '[%s]\n\tkey = %s\n' % (name, self.KEY)
        assert stat.S_IMODE(keyring.stat().st_mode) == 0o600
        assert chowned == ['/var/lib/ceph/osd/ceph-1/%s' % keyring_name]

    def test_replaces_the_contents_of_an_existing_keyring(self, written):
        commands, chowned, tmp_path = written
        (tmp_path / 'keyring').write_text('[osd.1]\n\tkey = an older, longer key\n')
        prepare.write_keyring('1', self.KEY)
        assert (tmp_path / 'keyring').read_text() == '[osd.1]\n\tkey = %s\n' % self.KEY

    @pytest.mark.parametrize('secret', [
        '', 'not a key', KEY + '\n\tcaps mon = "allow *"', KEY[:-1]])
    def test_refuses_key_that_does_not_decode(self, written, secret):
        commands, chowned, tmp_path = written
        with pytest.raises(RuntimeError):
            prepare.write_keyring('1', secret)
        assert commands == []
        assert chowned == []
        assert os.listdir(str(tmp_path)) == []


class TestFormatDevice(object):

    def test_include_force(self, fake_run, monkeypatch):
        monkeypatch.setattr(conf, 'ceph', Factory(get_list=lambda *a, **kw: []))
        prepare.format_device('/dev/sxx')
        flags = fake_run.calls[0]['args'][0]
        assert '-f' in flags

    def test_device_is_always_appended(self, fake_run, conf_ceph):
        conf_ceph(get_list=lambda *a, **kw: [])
        prepare.format_device('/dev/sxx')
        flags = fake_run.calls[0]['args'][0]
        assert flags[-1] == '/dev/sxx'

    def test_extra_flags_are_added(self, fake_run, conf_ceph):
        conf_ceph(get_list=lambda *a, **kw: ['--why-yes'])
        prepare.format_device('/dev/sxx')
        flags = fake_run.calls[0]['args'][0]
        assert '--why-yes' in flags

    def test_default_options(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234"""))
        conf.cluster = 'ceph'
        prepare.format_device('/dev/sda1')
        expected = [
            'mkfs', '-t', 'xfs',
            '-f', '-i', 'size=2048',  # default flags
            '/dev/sda1']
        assert expected == fake_run.calls[0]['args'][0]

    def test_multiple_options_are_used(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234
        [osd]
        osd mkfs options xfs = -f -i size=1024"""))
        conf.cluster = 'ceph'
        prepare.format_device('/dev/sda1')
        expected = [
            'mkfs', '-t', 'xfs',
            '-f', '-i', 'size=1024',
            '/dev/sda1']
        assert expected == fake_run.calls[0]['args'][0]

    def test_multiple_options_will_get_the_force_flag(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234
        [osd]
        osd mkfs options xfs = -i size=1024"""))
        conf.cluster = 'ceph'
        prepare.format_device('/dev/sda1')
        expected = [
            'mkfs', '-t', 'xfs',
            '-f', '-i', 'size=1024',
            '/dev/sda1']
        assert expected == fake_run.calls[0]['args'][0]

    def test_underscore_options_are_used(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234
        [osd]
        osd_mkfs_options_xfs = -i size=128"""))
        conf.cluster = 'ceph'
        prepare.format_device('/dev/sda1')
        expected = [
            'mkfs', '-t', 'xfs',
            '-f', '-i', 'size=128',
            '/dev/sda1']
        assert expected == fake_run.calls[0]['args'][0]


class TestOsdMkfs(object):
    def setup_method(self):
        conf.cluster = 'ceph'

    def test_keyring_is_added(self, fake_call, monkeypatch, factory):
        args = factory(dmcrypt=False)
        monkeypatch.setattr(system, 'chown', lambda path: True)
        o = BaseObjectStore(args)
        o.osd_id = '1'
        o.osd_fsid = 'asdf'
        o.osd_mkfs()
        assert '--keyfile' in fake_call.calls[2]['args'][0]

    def test_keyring_is_not_added(self, fake_call, monkeypatch, factory):
        args = factory(dmcrypt=False)
        monkeypatch.setattr(system, 'chown', lambda path: True)
        o = BaseObjectStore(args)
        o.osd_id = '1'
        o.osd_fsid = 'asdf'
        o.osd_mkfs()
        assert '--keyfile' not in fake_call.calls[0]['args'][0]

    def test_wal_is_added(self, fake_call, monkeypatch, objectstore, factory):
        args = factory(objecstore='bluestore',
                       osd_id='1',
                       osd_fid='asdf',
                       wal_device_path='/dev/smm1',
                       cephx_secret='foo',
                       dmcrypt=False)
        monkeypatch.setattr(system, 'chown', lambda path: True)
        o = BaseObjectStore(args)
        o.wal_device_path = '/dev/smm1'
        o.osd_mkfs()
        assert '--bluestore-block-wal-path' in fake_call.calls[2]['args'][0]
        assert '/dev/smm1' in fake_call.calls[2]['args'][0]

    def test_db_is_added(self, fake_call, monkeypatch, factory):
        args = factory(dmcrypt=False)
        monkeypatch.setattr(system, 'chown', lambda path: True)
        o = BaseObjectStore(args)
        o.args = args
        o.db_device_path = '/dev/smm2'
        o.osd_mkfs()
        assert '--bluestore-block-db-path' in fake_call.calls[2]['args'][0]
        assert '/dev/smm2' in fake_call.calls[2]['args'][0]


class TestMountOSD(object):

    def test_default_options(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234"""))
        conf.cluster = 'ceph'
        prepare.mount_osd('/dev/sda1', 1)
        expected = [
            'mount', '-t', 'xfs', '-o',
            'rw,noatime,inode64', # default flags
            '/dev/sda1', '/var/lib/ceph/osd/ceph-1']
        assert expected == fake_run.calls[0]['args'][0]

    def test_mount_options_are_used(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234
        [osd]
        osd mount options xfs = rw"""))
        conf.cluster = 'ceph'
        prepare.mount_osd('/dev/sda1', 1)
        expected = [
            'mount', '-t', 'xfs', '-o',
            'rw',
            '/dev/sda1', '/var/lib/ceph/osd/ceph-1']
        assert expected == fake_run.calls[0]['args'][0]

    def test_multiple_whitespace_options_are_used(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234
        [osd]
        osd mount options xfs = rw auto exec"""))
        conf.cluster = 'ceph'
        prepare.mount_osd('/dev/sda1', 1)
        expected = [
            'mount', '-t', 'xfs', '-o',
            'rw,auto,exec',
            '/dev/sda1', '/var/lib/ceph/osd/ceph-1']
        assert expected == fake_run.calls[0]['args'][0]

    def test_multiple_comma_whitespace_options_are_used(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234
        [osd]
        osd mount options xfs = rw, auto, exec"""))
        conf.cluster = 'ceph'
        prepare.mount_osd('/dev/sda1', 1)
        expected = [
            'mount', '-t', 'xfs', '-o',
            'rw,auto,exec',
            '/dev/sda1', '/var/lib/ceph/osd/ceph-1']
        assert expected == fake_run.calls[0]['args'][0]

    def test_underscore_mount_options_are_used(self, conf_ceph_stub, fake_run):
        conf_ceph_stub(dedent("""[global]
        fsid = 1234lkjh1234
        [osd]
        osd mount options xfs = rw"""))
        conf.cluster = 'ceph'
        prepare.mount_osd('/dev/sda1', 1)
        expected = [
            'mount', '-t', 'xfs', '-o',
            'rw',
            '/dev/sda1', '/var/lib/ceph/osd/ceph-1']
        assert expected == fake_run.calls[0]['args'][0]


ceph_conf_mount_values = [
    ['rw,', 'auto,' 'exec'],
    ['rw', 'auto', 'exec'],
    [' rw ', ' auto ', ' exec '],
    ['rw,', 'auto,', 'exec,'],
    [',rw ', ',auto ', ',exec,'],
    [',rw,', ',auto,', ',exec,'],
]

string_mount_values = [
    'rw, auto exec ',
    'rw  auto exec',
    ',rw, auto, exec,',
    ' rw  auto exec ',
    ' rw,auto,exec ',
    'rw,auto,exec',
    ',rw,auto,exec,',
    'rw,auto,exec ',
    'rw, auto, exec ',
]


class TestNormalizeFlags(object):
    # a bit overkill since most of this is already tested in prepare.mount_osd
    # tests

    @pytest.mark.parametrize("flags", ceph_conf_mount_values)
    def test_normalize_lists(self, flags):
        result = sorted(prepare._normalize_mount_flags(flags).split(','))
        assert ','.join(result) == 'auto,exec,rw'

    @pytest.mark.parametrize("flags", string_mount_values)
    def test_normalize_strings(self, flags):
        result = sorted(prepare._normalize_mount_flags(flags).split(','))
        assert ','.join(result) == 'auto,exec,rw'

    @pytest.mark.parametrize("flags", ceph_conf_mount_values)
    def test_normalize_extra_flags(self, flags):
        result = prepare._normalize_mount_flags(flags, extras=['discard'])
        assert sorted(result.split(',')) == ['auto', 'discard', 'exec', 'rw']

    @pytest.mark.parametrize("flags", ceph_conf_mount_values)
    def test_normalize_duplicate_extra_flags(self, flags):
        result = prepare._normalize_mount_flags(flags, extras=['rw', 'discard'])
        assert sorted(result.split(',')) == ['auto', 'discard', 'exec', 'rw']

    @pytest.mark.parametrize("flags", string_mount_values)
    def test_normalize_strings_flags(self, flags):
        result = sorted(prepare._normalize_mount_flags(flags, extras=['discard']).split(','))
        assert ','.join(result) == 'auto,discard,exec,rw'

    @pytest.mark.parametrize("flags", string_mount_values)
    def test_normalize_strings_duplicate_flags(self, flags):
        result = sorted(prepare._normalize_mount_flags(flags, extras=['discard','rw']).split(','))
        assert ','.join(result) == 'auto,discard,exec,rw'

@patch('ceph_volume.util.prepare.create_key', return_value='fake-secret')
class TestMkfs(object):

    def test_non_zero_exit_status(self, m_create_key, stub_call, monkeypatch, objectstore):
        conf.cluster = 'ceph'
        monkeypatch.setattr('ceph_volume.util.prepare.system.chown', lambda x: True)
        stub_call(([], [], 1))
        o = objectstore(osd_id='1',
                         osd_fsid='asdf-1234',
                         cephx_secret='keyring',
                         osd_type='classic')
        with pytest.raises(RuntimeError) as error:
            o.osd_mkfs()
        assert "Command failed with exit code 1" in str(error.value)

    def test_non_zero_exit_formats_command_correctly(self, m_create_key, stub_call, monkeypatch, objectstore):
        conf.cluster = 'ceph'
        monkeypatch.setattr('ceph_volume.util.prepare.system.chown', lambda x: True)
        stub_call(([], [], 1))
        o = objectstore(osd_id='1',
                        objectstore='bluestore',
                        osd_fsid='asdf-1234',
                        cephx_secret='keyring',
                        osd_type='classic')
        with pytest.raises(RuntimeError) as error:
            o.osd_mkfs()
        expected = ' '.join([
            'ceph-osd',
            '--cluster',
            'ceph',
            '--osd-objectstore', 'bluestore', '--mkfs',
            '-i', '1', '--monmap', '/var/lib/ceph/osd/ceph-1/activate.monmap',
            '--keyfile', '-', '--osd-data', '/var/lib/ceph/osd/ceph-1/',
            '--osd-uuid', 'asdf-1234',
            '--setuser', 'ceph', '--setgroup', 'ceph'])
        assert expected in str(error.value)
