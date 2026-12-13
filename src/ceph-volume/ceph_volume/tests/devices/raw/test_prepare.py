import json
import pytest
from ceph_volume.devices import raw
from unittest.mock import patch, Mock, MagicMock
from ceph_volume.objectstore.raw import Raw
from ceph_volume.util import disk

class TestRaw(object):

    def test_main_spits_help_with_no_arguments(self, capsys):
        raw.main.Raw([]).main()
        stdout, stderr = capsys.readouterr()
        assert 'Manage a single-device OSD on a raw block device.' in stdout

    def test_main_shows_activate_subcommands(self, capsys):
        raw.main.Raw([]).main()
        stdout, stderr = capsys.readouterr()
        assert 'activate ' in stdout
        assert 'Discover and prepare' in stdout

    def test_main_shows_prepare_subcommands(self, capsys):
        raw.main.Raw([]).main()
        stdout, stderr = capsys.readouterr()
        assert 'prepare ' in stdout
        assert 'Format a raw device' in stdout

@patch('ceph_volume.util.prepare.create_key', return_value='fake-secret')
class TestPrepare(object):
    def _setup(self, **kw):
        args = kw.get('args', [])
        self.p = raw.prepare.Prepare([])
        self.p.objectstore = Raw(args=args)
        for k, v in kw.items():
            setattr(self.p.objectstore, k, v)

    def test_main_spits_help_with_no_arguments(self, m_create_key, capsys):
        raw.prepare.Prepare([]).main()
        stdout, stderr = capsys.readouterr()
        assert 'Prepare an OSD by assigning an ID and FSID' in stdout

    def test_main_shows_full_help(self, m_create_key, capsys):
        with pytest.raises(SystemExit):
            raw.prepare.Prepare(argv=['--help']).main()
        stdout, stderr = capsys.readouterr()
        assert 'a raw device to use for the OSD' in stdout
        assert 'Crush device class to assign this OSD to' in stdout
        assert 'Use BlueStore backend' in stdout
        assert 'Path to bluestore block.db block device' in stdout
        assert 'Path to bluestore block.wal block device' in stdout
        assert 'Enable device encryption via dm-crypt' in stdout
        assert 'Reuse an existing OSD fsid' in stdout
        assert 'Only report on the OSD that would be created and exit' in stdout

    @patch('ceph_volume.util.arg_validators.set_dmcrypt_no_workqueue', return_value=MagicMock())
    @patch('ceph_volume.util.arg_validators.ValidRawDevice.__call__')
    def test_prepare_dmcrypt_no_secret_passed(self,
                                              m_valid_device,
                                              m_set_dmcrypt_no_workqueue,
                                              m_create_key,
                                              capsys):
        m_valid_device.return_value = '/dev/foo'
        with pytest.raises(SystemExit):
            raw.prepare.Prepare(argv=['--bluestore', '--data', '/dev/foo', '--dmcrypt']).main()
        stdout, stderr = capsys.readouterr()
        assert 'CEPH_VOLUME_DMCRYPT_SECRET is not set, you must set' in stderr

    @pytest.mark.parametrize('extra_args', [[], ['--dmcrypt', '--with-tpm']])
    @patch('ceph_volume.util.arg_validators.set_dmcrypt_no_workqueue', return_value=MagicMock())
    @patch('ceph_volume.objectstore.raw.Raw.safe_prepare')
    @patch('ceph_volume.util.arg_validators.ValidRawDevice.__call__')
    def test_prepare_no_mon_dmcrypt_key_invalid_args(self,
                                                     m_valid_device,
                                                     m_prepare,
                                                     m_set_dmcrypt_no_workqueue,
                                                     m_create_key,
                                                     extra_args,
                                                     capsys):
        m_valid_device.return_value = '/dev/foo'
        argv = ['--bluestore', '--data', '/dev/foo', '--no-mon-dmcrypt-key']
        with pytest.raises(SystemExit):
            raw.prepare.Prepare(argv=argv + extra_args).main()
        m_prepare.assert_not_called()
        stdout, stderr = capsys.readouterr()
        assert '--no-mon-dmcrypt-key requires --dmcrypt' in stderr

    @patch.dict('os.environ', {'CEPH_VOLUME_DMCRYPT_SECRET': 'ab\udcffcd'})
    @patch('ceph_volume.util.arg_validators.set_dmcrypt_no_workqueue', Mock())
    @patch('ceph_volume.util.arg_validators.ValidRawDevice.__call__', Mock(return_value='/dev/foo'))
    @patch('ceph_volume.objectstore.raw.Raw.safe_prepare')
    def test_prepare_rejects_secret_that_is_not_utf8(self, m_prepare, m_create_key, capsys):
        with pytest.raises(SystemExit):
            raw.prepare.Prepare(argv=['--data', '/dev/foo', '--dmcrypt']).main()
        m_prepare.assert_not_called()
        assert 'must be valid UTF-8' in capsys.readouterr().err

    @patch.dict('os.environ', {'CEPH_VOLUME_DMCRYPT_SECRET': 'dmcrypt-key'})
    @patch('ceph_volume.util.arg_validators.set_dmcrypt_no_workqueue', Mock())
    @patch('ceph_volume.util.arg_validators.ValidRawDevice.__call__', Mock(return_value='/dev/foo'))
    @patch('ceph_volume.objectstore.raw.Raw.precondition_block_device', Mock(return_value=False))
    @patch('ceph_volume.objectstore.raw.Raw.prepare_dmcrypt', Mock())
    @patch('ceph_volume.objectstore.raw.Raw.prepare_osd_req', Mock())
    @patch('ceph_volume.objectstore.raw.Raw.osd_mkfs', Mock())
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_id')
    def test_prepare_no_mon_dmcrypt_key_from_cli(self, m_create_id, m_create_key, is_root):
        m_create_id.return_value = '0'
        raw.prepare.Prepare(argv=['--bluestore', '--data', '/dev/foo',
                                  '--dmcrypt', '--no-mon-dmcrypt-key']).main()
        assert set(json.loads(m_create_id.call_args.args[1])) == {'cephx_secret'}

    @patch('ceph_volume.util.encryption.luks_open')
    @patch('ceph_volume.util.encryption.luks_format')
    @patch('ceph_volume.util.disk.lsblk')
    def test_prepare_dmcrypt_block(self, m_lsblk, m_luks_format, m_luks_open, m_create_key, factory):
        m_lsblk.return_value = {'KNAME': 'foo'}
        m_luks_format.return_value = True
        m_luks_open.return_value = True
        self._setup(block_device_path='/dev/foo',
                    osd_fsid='123',
                    secrets=dict(dmcrypt_key='foo'))
        self.p.objectstore.prepare_dmcrypt()
        m_luks_open.assert_called_with(self.p.objectstore.dmcrypt_key, '/dev/foo', 'ceph-123-foo-block-dmcrypt', 0)
        m_luks_format.assert_called_with(self.p.objectstore.dmcrypt_key, '/dev/foo')
        assert self.p.objectstore.__dict__['block_device_path'] == '/dev/mapper/ceph-123-foo-block-dmcrypt'

    @patch('ceph_volume.util.encryption.luks_open')
    @patch('ceph_volume.util.encryption.luks_format')
    @patch('ceph_volume.util.disk.lsblk')
    def test_prepare_dmcrypt_db(self, m_lsblk, m_luks_format, m_luks_open, m_create_key):
        m_lsblk.return_value = {'KNAME': 'foo'}
        m_luks_format.return_value = True
        m_luks_open.return_value = True
        self._setup(db_device_path='/dev/db-foo',
                    osd_fsid='456',
                    secrets=dict(dmcrypt_key='foo'))
        self.p.objectstore.prepare_dmcrypt()
        m_luks_open.assert_called_with(self.p.objectstore.dmcrypt_key, '/dev/db-foo', 'ceph-456-foo-db-dmcrypt', 0)
        m_luks_format.assert_called_with(self.p.objectstore.dmcrypt_key, '/dev/db-foo')
        assert self.p.objectstore.__dict__['db_device_path'] == '/dev/mapper/ceph-456-foo-db-dmcrypt'

    @patch('ceph_volume.util.encryption.luks_open')
    @patch('ceph_volume.util.encryption.luks_format')
    @patch('ceph_volume.util.disk.lsblk')
    def test_prepare_dmcrypt_wal(self, m_lsblk, m_luks_format, m_luks_open, m_create_key):
        m_lsblk.return_value = {'KNAME': 'foo'}
        m_luks_format.return_value = True
        m_luks_open.return_value = True
        self._setup(wal_device_path='/dev/wal-foo',
                    osd_fsid='789',
                    secrets=dict(dmcrypt_key='foo'))
        self.p.objectstore.prepare_dmcrypt()
        m_luks_open.assert_called_with(self.p.objectstore.dmcrypt_key, '/dev/wal-foo', 'ceph-789-foo-wal-dmcrypt', 0)
        m_luks_format.assert_called_with(self.p.objectstore.dmcrypt_key, '/dev/wal-foo')
        assert self.p.objectstore.__dict__['wal_device_path'] == '/dev/mapper/ceph-789-foo-wal-dmcrypt'

    @patch('ceph_volume.objectstore.raw.rollback_osd')
    @patch('ceph_volume.objectstore.raw.Raw.prepare')
    @patch('ceph_volume.util.arg_validators.ValidRawDevice.__call__')
    def test_safe_prepare_exception_raised(self, m_valid_device, m_prepare, m_rollback_osd, m_create_key):
        m_valid_device.return_value = '/dev/foo'
        m_prepare.side_effect=Exception('foo')
        m_rollback_osd.return_value = 'foobar'
        with pytest.raises(Exception):
            raw.prepare.Prepare(argv=['--bluestore', '--data', '/dev/foo']).main()
        m_rollback_osd.assert_called()

    def _fake_device(self, path):
        sizes = {
            '/dev/data': 100 * 1024 ** 3,
            '/dev/db': 10 * 1024 ** 3,
            '/dev/wal': 1024 ** 3,
            '/dev/foo': 50 * 1024 ** 3,
        }
        dev = MagicMock()
        dev.size = sizes[path]
        return dev

    @patch('ceph_volume.objectstore.raw.Raw.safe_prepare')
    @patch('ceph_volume.devices.raw.prepare.Device')
    @patch('ceph_volume.util.arg_validators.ValidRawDevice.__call__')
    def test_report_json_does_not_prepare(self, m_valid_device, m_device, m_prepare, m_create_key, capsys):
        m_valid_device.side_effect = lambda dev: dev
        m_device.side_effect = self._fake_device
        raw.prepare.Prepare(argv=[
            '--bluestore', '--data', '/dev/foo', '--report', '--format', 'json',
        ]).main()
        m_prepare.assert_not_called()
        stdout, _ = capsys.readouterr()
        assert json.loads(stdout) == [{
            'data': '/dev/foo',
            'data_size': str(disk.Size(b=50 * 1024 ** 3)),
            'encryption': 'None',
        }]

    @patch('ceph_volume.objectstore.raw.Raw.safe_prepare')
    @patch('ceph_volume.devices.raw.prepare.Device')
    @patch('ceph_volume.util.arg_validators.ValidRawDevice.__call__')
    def test_report_json_includes_db_wal_and_osd_id(self, m_valid_device, m_device, m_prepare, m_create_key, capsys):
        m_valid_device.side_effect = lambda dev: dev
        m_device.side_effect = self._fake_device
        raw.prepare.Prepare(argv=[
            '--bluestore', '--data', '/dev/data',
            '--block.db', '/dev/db', '--block.wal', '/dev/wal',
            '--osd-id', '7', '--report', '--format', 'json',
        ]).main()
        m_prepare.assert_not_called()
        stdout, _ = capsys.readouterr()
        assert json.loads(stdout) == [{
            'data': '/dev/data',
            'data_size': str(disk.Size(b=100 * 1024 ** 3)),
            'encryption': 'None',
            'block_db': '/dev/db',
            'block_db_size': str(disk.Size(b=10 * 1024 ** 3)),
            'block_wal': '/dev/wal',
            'block_wal_size': str(disk.Size(b=1024 ** 3)),
            'osd_id': '7',
        }]

    @patch('ceph_volume.util.arg_validators.set_dmcrypt_no_workqueue', return_value=MagicMock())
    @patch('ceph_volume.objectstore.raw.Raw.safe_prepare')
    @patch('ceph_volume.devices.raw.prepare.Device')
    @patch('ceph_volume.util.arg_validators.ValidRawDevice.__call__')
    def test_report_dmcrypt_does_not_require_secret(self,
                                                    m_valid_device,
                                                    m_device,
                                                    m_prepare,
                                                    m_set_dmcrypt_no_workqueue,
                                                    m_create_key,
                                                    capsys):
        m_valid_device.side_effect = lambda dev: dev
        m_device.side_effect = self._fake_device
        raw.prepare.Prepare(argv=[
            '--bluestore', '--data', '/dev/foo', '--dmcrypt',
            '--report', '--format', 'json',
        ]).main()
        m_prepare.assert_not_called()
        stdout, _ = capsys.readouterr()
        assert json.loads(stdout)[0]['encryption'] == 'dmcrypt'
