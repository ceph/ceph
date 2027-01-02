import pytest
from unittest.mock import patch, Mock, call, MagicMock
from ceph_volume.objectstore.baseobjectstore import BaseObjectStore
from ceph_volume.util import system


@patch('ceph_volume.objectstore.baseobjectstore.prepare_utils.create_key', Mock(return_value=['AQCee6ZkzhOrJRAAZWSvNC3KdXOpC2w8ly4AZQ==']))
class TestBaseObjectStore:
    def test_init_dmcrypt(self, factory):
        args = factory(dmcrypt=True)
        bo = BaseObjectStore(args)
        assert bo.encrypted == 1
        assert bo.cephx_lockbox_secret == ['AQCee6ZkzhOrJRAAZWSvNC3KdXOpC2w8ly4AZQ==']
        assert bo.secrets['cephx_lockbox_secret'] == ['AQCee6ZkzhOrJRAAZWSvNC3KdXOpC2w8ly4AZQ==']

    @patch('ceph_volume.process.call', Mock(return_value=(['c6798f59-01'], '', 0)))
    def test_get_ptuuid_ok(self):
        """
        Test that the ptuuid is returned
        """
        assert BaseObjectStore([]).get_ptuuid('/dev/sda') == 'c6798f59-01'

    @patch('ceph_volume.process.call', Mock(return_value=('', '', 0)))
    def test_get_ptuuid_raises_runtime_error(self, capsys):
        """
        Test that the ptuuid is returned
        """
        with pytest.raises(RuntimeError) as error:
            bo = BaseObjectStore([])
            bo.get_ptuuid('/dev/sda')
        stdout, stderr = capsys.readouterr()
        assert 'blkid could not detect a PARTUUID for device: /dev/sda' in stderr
        assert str(error.value) == 'unable to use device'

    @patch.dict('os.environ', {'CEPH_VOLUME_OSDSPEC_AFFINITY': 'foo'})
    def test_get_osdspec_affinity(self):
        assert BaseObjectStore([]).get_osdspec_affinity() == 'foo'

    def test_pre_prepare(self):
        with pytest.raises(NotImplementedError):
            BaseObjectStore([]).pre_prepare()

    def test_prepare_data_device(self):
        with pytest.raises(NotImplementedError):
            BaseObjectStore([]).prepare_data_device('foo', 'bar')

    def test_safe_prepare(self):
        with pytest.raises(NotImplementedError):
            BaseObjectStore([]).safe_prepare(args=None)

    @patch('ceph_volume.util.prepare.create_osd_path')
    @patch('ceph_volume.util.prepare.link_block')
    @patch('ceph_volume.util.prepare.get_monmap')
    @patch('ceph_volume.util.prepare.write_keyring')
    def test_prepare_osd_req(self, m_write_keyring, m_get_monmap, m_link_block, m_create_osd_path):
        bo = BaseObjectStore([])
        bo.osd_id = '123'
        bo.block_device_path = '/dev/foo'
        bo.prepare_osd_req()
        assert m_create_osd_path.mock_calls == [call('123', tmpfs=True)]
        assert m_link_block.mock_calls == [call('/dev/foo', '123')]
        assert m_get_monmap.mock_calls == [call('123')]
        assert m_write_keyring.mock_calls == [call('123', ['AQCee6ZkzhOrJRAAZWSvNC3KdXOpC2w8ly4AZQ=='])]

    def test_prepare(self):
        with pytest.raises(NotImplementedError):
            BaseObjectStore([]).prepare()

    def test_prepare_dmcrypt(self):
        with pytest.raises(NotImplementedError):
            BaseObjectStore([]).prepare_dmcrypt()

    def test_cluster_fsid_from_args(self, factory):
        args = factory(cluster_fsid='abcd')
        bo = BaseObjectStore(args)
        assert bo.get_cluster_fsid() == 'abcd'

    def test_cluster_fsid_from_conf(self, conf_ceph_stub, factory):
        args = factory(cluster_fsid=None)
        conf_ceph_stub('[global]\nfsid = abcd-123')
        bo = BaseObjectStore([])
        bo.args = args
        assert bo.get_cluster_fsid() == 'abcd-123'

    @patch('ceph_volume.conf.cluster', 'ceph')
    def test_get_osd_path(self):
        bo = BaseObjectStore([])
        bo.osd_id = '123'
        assert bo.get_osd_path() == '/var/lib/ceph/osd/ceph-123/'

    def test_get_default_entrypoint_cmd_classic(self):
        bo = BaseObjectStore([])
        bo.osd_type = 'classic'
        assert bo.get_default_entrypoint_cmd() == 'ceph-osd'

    def test_get_default_entrypoint_cmd_crimson(self):
        bo = BaseObjectStore([])
        bo.osd_type = 'crimson'
        assert bo.get_default_entrypoint_cmd() == 'ceph-osd-crimson'

    @patch('ceph_volume.conf.cluster', 'ceph')
    def test_build_osd_mkfs_cmd_base(self):
        bo = BaseObjectStore([])
        bo.osd_path = '/var/lib/ceph/osd/ceph-123/'
        bo.osd_fsid = 'abcd-1234'
        bo.objectstore = 'my-fake-objectstore'
        bo.osd_id = '123'
        bo.monmap = '/etc/ceph/ceph.monmap'
        bo.osd_type = 'classic'
        result = bo.build_osd_mkfs_cmd()

        assert result == ['ceph-osd',
                          '--cluster',
                          'ceph',
                          '--osd-objectstore',
                          'my-fake-objectstore',
                          '--mkfs', '-i', '123',
                          '--monmap',
                          '/etc/ceph/ceph.monmap',
                          '--keyfile', '-',
                          '--osd-data',
                          '/var/lib/ceph/osd/ceph-123/',
                          '--osd-uuid', 'abcd-1234',
                          '--setuser', 'ceph',
                          '--setgroup', 'ceph']

    @patch('ceph_volume.conf.cluster', 'ceph')
    def test_build_osd_mkfs_cmd_crimson(self):
        bo = BaseObjectStore([])
        bo.osd_path = '/var/lib/ceph/osd/ceph-123/'
        bo.osd_fsid = 'abcd-1234'
        bo.objectstore = 'my-fake-objectstore'
        bo.osd_id = '123'
        bo.monmap = '/etc/ceph/ceph.monmap'
        bo.osd_type = 'crimson'
        result = bo.build_osd_mkfs_cmd()

        assert result == ['ceph-osd-crimson',
                          '--cluster',
                          'ceph',
                          '--osd-objectstore',
                          'my-fake-objectstore',
                          '--mkfs', '-i', '123',
                          '--monmap',
                          '/etc/ceph/ceph.monmap',
                          '--keyfile', '-',
                          '--osd-data',
                          '/var/lib/ceph/osd/ceph-123/',
                          '--osd-uuid', 'abcd-1234',
                          '--setuser', 'ceph',
                          '--setgroup', 'ceph']

    @patch('ceph_volume.conf.cluster', 'ceph')
    def test_build_osd_mkfs_cmd_disables_discard(self):
        bo = BaseObjectStore([])
        bo.osd_path = '/var/lib/ceph/osd/ceph-123/'
        bo.osd_fsid = 'abcd-1234'
        bo.objectstore = 'bluestore'
        bo.osd_id = '123'
        bo.monmap = '/etc/ceph/ceph.monmap'
        bo.skip_mkfs_discard = True
        result = bo.build_osd_mkfs_cmd()

        assert result == ['ceph-osd',
                          '--cluster',
                          'ceph',
                          '--osd-objectstore',
                          'bluestore',
                          '--mkfs', '-i', '123',
                          '--monmap',
                          '/etc/ceph/ceph.monmap',
                          '--bdev-enable-discard', 'false',
                          '--keyfile', '-',
                          '--osd-data',
                          '/var/lib/ceph/osd/ceph-123/',
                          '--osd-uuid', 'abcd-1234',
                          '--setuser', 'ceph',
                          '--setgroup', 'ceph']

    @patch('ceph_volume.conf.cluster', 'ceph')
    def test_build_osd_mkfs_cmd_fcm_crush_device_class_sets_keepcaps(self, factory):
        bo = BaseObjectStore(factory(crush_device_class='fcm'))
        bo.osd_path = '/var/lib/ceph/osd/ceph-123/'
        bo.osd_fsid = 'abcd-1234'
        bo.objectstore = 'bluestore'
        bo.osd_id = '123'
        bo.monmap = '/etc/ceph/ceph.monmap'
        bo.osd_type = 'classic'
        result = bo.build_osd_mkfs_cmd()

        assert result == ['ceph-osd',
                          '--cluster',
                          'ceph',
                          '--osd-objectstore',
                          'bluestore',
                          '--mkfs', '-i', '123',
                          '--monmap',
                          '/etc/ceph/ceph.monmap',
                          '--set-keepcaps', 'true',
                          '--keyfile', '-',
                          '--osd-data',
                          '/var/lib/ceph/osd/ceph-123/',
                          '--osd-uuid', 'abcd-1234',
                          '--setuser', 'ceph',
                          '--setgroup', 'ceph']

    def test_osd_mkfs_ok(self, monkeypatch, fake_call, objectstore):
        args = objectstore(dmcrypt=False)
        bo = BaseObjectStore(args)
        bo.get_osd_path = lambda: '/var/lib/ceph/osd/ceph-123/'
        bo.build_osd_mkfs_cmd = lambda: ['ceph-osd', '--mkfs', 'some', 'fake', 'args']
        monkeypatch.setattr(system, 'chown', lambda path: 0)
        bo.osd_mkfs()
        assert fake_call.calls == [
            {
                'args': (['ceph-osd',
                          '--mkfs',
                          'some',
                          'fake',
                          'args'],),
                'kwargs': {
                    'stdin': ['AQCee6ZkzhOrJRAAZWSvNC3KdXOpC2w8ly4AZQ=='],
                    'terminal_verbose': True,
                    'show_command': True}
                }
            ]

    def test_osd_mkfs_disables_discard_via_bdev_flag(self, monkeypatch, objectstore):
        args = objectstore(dmcrypt=False)
        bo = BaseObjectStore(args)
        bo.objectstore = 'bluestore'
        bo.skip_mkfs_discard = True
        bo.osd_id = '123'
        bo.osd_fsid = 'abcd-1234'
        bo.get_osd_path = lambda: '/var/lib/ceph/osd/ceph-123/'
        monkeypatch.setattr(system, 'chown', lambda path: 0)
        captured = {}

        def fake_call(cmd, **kwargs):
            captured['cmd'] = cmd
            captured['env'] = kwargs.get('env')
            return ([], [], 0)

        monkeypatch.setattr('ceph_volume.objectstore.baseobjectstore.process.call', fake_call)

        bo.osd_mkfs()

        assert captured.get('env') is None
        cmd = captured.get('cmd', [])
        assert '--bdev-enable-discard' in cmd
        i = cmd.index('--bdev-enable-discard')
        assert cmd[i + 1] == 'false'

    @patch('ceph_volume.process.call', Mock(return_value=([], [], 999)))
    def test_osd_mkfs_fails(self, monkeypatch):
        bo = BaseObjectStore([])
        bo.get_osd_path = lambda: '/var/lib/ceph/osd/ceph-123/'
        bo.build_osd_mkfs_cmd = lambda: ['ceph-osd', '--mkfs', 'some', 'fake', 'args']
        monkeypatch.setattr(system, 'chown', lambda path: 0)
        with pytest.raises(RuntimeError) as error:
            bo.osd_mkfs()
        assert str(error.value) == 'Command failed with exit code 999: ceph-osd --mkfs some fake args'

    @patch('time.sleep', Mock())
    @patch('ceph_volume.process.call', return_value=([], [], 11))
    def test_osd_mkfs_fails_EWOULDBLOCK(self, m_call, monkeypatch, objectstore):
        args = objectstore(dmcrypt=False)
        bo = BaseObjectStore(args)
        bo.get_osd_path = lambda: '/var/lib/ceph/osd/ceph-123/'
        bo.build_osd_mkfs_cmd = lambda: ['ceph-osd', '--mkfs', 'some', 'fake', 'args']
        monkeypatch.setattr(system, 'chown', lambda path: 0)
        bo.osd_mkfs()
        assert m_call.call_count == 5

    def test_activate(self):
        with pytest.raises(NotImplementedError):
            BaseObjectStore([]).activate()

    def test_enroll_tpm2_default_pcrs(self, monkeypatch, factory):
        captured: dict = {}

        def fake_call(cmd, **kwargs):
            captured['cmd'] = cmd
            return ([], '', 0)

        monkeypatch.setattr(
            'ceph_volume.objectstore.baseobjectstore.process.call', fake_call)
        args = factory(with_tpm=True)
        bo = BaseObjectStore(args)
        bo.dmcrypt_key = 'sekrit'
        bo.enroll_tpm2('/dev/sdz')
        assert '--tpm2-pcrs' in captured['cmd']
        i = captured['cmd'].index('--tpm2-pcrs')
        assert captured['cmd'][i + 1] == '7'

    def test_enroll_tpm2_custom_pcrs(self, monkeypatch, factory):
        captured: dict = {}

        def fake_call(cmd, **kwargs):
            captured['cmd'] = cmd
            return ([], '', 0)

        monkeypatch.setattr(
            'ceph_volume.objectstore.baseobjectstore.process.call', fake_call)
        args = factory(with_tpm=True, tpm2_pcrs='9+12')
        bo = BaseObjectStore(args)
        bo.dmcrypt_key = 'sekrit'
        bo.enroll_tpm2('/dev/sdz')
        i = captured['cmd'].index('--tpm2-pcrs')
        assert captured['cmd'][i + 1] == '9+12'

    def test_enroll_tpm2_keyfile_in_host_tmp(self, monkeypatch, factory, fake_filesystem):
        captured: dict = {}
        key_file = MagicMock()
        key_file.__enter__.return_value = key_file
        key_file.name = '/rootfs/tmp/tmpfakekey'

        def fake_named_temp_file(**kw):
            captured['dir'] = kw.get('dir')
            return key_file

        def fake_call(cmd, **kwargs):
            captured['cmd'] = cmd
            return ([], '', 0)

        monkeypatch.setattr(
            'ceph_volume.objectstore.baseobjectstore.tempfile.NamedTemporaryFile',
            fake_named_temp_file)
        monkeypatch.setattr(
            'ceph_volume.objectstore.baseobjectstore.process.call', fake_call)
        fake_filesystem.create_dir('/rootfs')
        args = factory(with_tpm=True)
        bo = BaseObjectStore(args)
        bo.dmcrypt_key = 'sekrit'
        bo.enroll_tpm2('/dev/sdz')
        assert captured['dir'] == '/rootfs/tmp'
        key_file.write.assert_called_once_with('sekrit')
        i = captured['cmd'].index('--unlock-key-file')
        assert captured['cmd'][i + 1] == '/tmp/tmpfakekey'

    def test_enroll_tpm2_fails(self, monkeypatch, factory):
        key_file = MagicMock()
        key_file.__enter__.return_value = key_file
        key_file.name = '/tmp/tmpfakekey'
        monkeypatch.setattr(
            'ceph_volume.objectstore.baseobjectstore.tempfile.NamedTemporaryFile',
            lambda **kw: key_file)
        monkeypatch.setattr(
            'ceph_volume.objectstore.baseobjectstore.process.call',
            lambda cmd, **kwargs: ([], ['Reading keyfile failed'], 1))
        args = factory(with_tpm=True)
        bo = BaseObjectStore(args)
        bo.dmcrypt_key = 'sekrit'
        with pytest.raises(RuntimeError) as error:
            bo.enroll_tpm2('/dev/sdz')
        assert 'Failed to enroll TPM2 token on device /dev/sdz' in str(error.value)

    @patch('ceph_volume.objectstore.baseobjectstore.prepare_utils.create_key', Mock(return_value=['AQCee6ZkzhOrJRAAZWSvNC3KdXOpC2w8ly4AZQ==']))
    def setup_method(self, m_create_key):
        self.b = BaseObjectStore([])
        self.b.osd_mkfs_cmd = ['binary', 'arg1']

    def test_add_objectstore_opts_wal_device_path(self, monkeypatch):
        monkeypatch.setattr('ceph_volume.util.system.chown', lambda path: 0)
        self.b.wal_device_path = '/dev/nvme0n1'
        self.b.add_objectstore_opts()
        assert self.b.osd_mkfs_cmd == ['binary', 'arg1', '--bluestore-block-wal-path', '/dev/nvme0n1']

    def test_add_objectstore_opts_db_device_path(self, monkeypatch):
        monkeypatch.setattr('ceph_volume.util.system.chown', lambda path: 0)
        self.b.db_device_path = '/dev/ssd1'
        self.b.add_objectstore_opts()
        assert self.b.osd_mkfs_cmd == ['binary', 'arg1', '--bluestore-block-db-path', '/dev/ssd1']

    def test_add_objectstore_opts_osdspec_affinity(self, monkeypatch):
        monkeypatch.setattr('ceph_volume.util.system.chown', lambda path: 0)
        self.b.get_osdspec_affinity = lambda: 'foo'
        self.b.add_objectstore_opts()
        assert self.b.osd_mkfs_cmd == ['binary', 'arg1', '--osdspec-affinity', 'foo']