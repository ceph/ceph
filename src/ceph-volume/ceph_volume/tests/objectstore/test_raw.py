import json
import pytest
from unittest.mock import patch, Mock, MagicMock, call
from ceph_volume.exceptions import SuperUserError
from ceph_volume.objectstore.raw import Raw
from ceph_volume.util import system


class TestRaw:
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_key', Mock(return_value=['AQCee6ZkzhOrJRAAZWSvNC3KdXOpC2w8ly4AZQ==']))
    def setup_method(self, m_create_key):
        self.raw_bs = Raw([])

    def test_prepare_dmcrypt(self,
                             device_info,
                             fake_call,
                             key_size):
        self.raw_bs.secrets = {'dmcrypt_key': 'foo'}
        self.raw_bs.block_device_path = '/dev/foo0'
        self.raw_bs.db_device_path = '/dev/foo1'
        self.raw_bs.wal_device_path = '/dev/foo2'
        lsblk = {"TYPE": "disk",
                 "NAME": "foo0",
                 'KNAME': 'foo0'}
        device_info(lsblk=lsblk)
        self.raw_bs.prepare_dmcrypt()
        assert self.raw_bs.block_device_path == "/dev/mapper/ceph--foo0-block-dmcrypt"
        assert self.raw_bs.db_device_path == "/dev/mapper/ceph--foo0-db-dmcrypt"
        assert self.raw_bs.wal_device_path == "/dev/mapper/ceph--foo0-wal-dmcrypt"

    @patch('ceph_volume.objectstore.raw.Raw.enroll_tpm2', Mock(return_value=MagicMock()))
    def test_prepare_dmcrypt_with_tpm(self,
                                      device_info,
                                      fake_call,
                                      key_size):
        self.raw_bs.block_device_path = '/dev/foo0'
        self.raw_bs.db_device_path = '/dev/foo1'
        self.raw_bs.wal_device_path = '/dev/foo2'
        self.raw_bs.with_tpm = 1
        lsblk = {"TYPE": "disk",
                 "NAME": "foo0",
                 'KNAME': 'foo0'}
        device_info(lsblk=lsblk)
        self.raw_bs.prepare_dmcrypt()
        assert 'dmcrypt_key' not in self.raw_bs.secrets.keys()
        assert self.raw_bs.block_device_path == "/dev/mapper/ceph--foo0-block-dmcrypt"
        assert self.raw_bs.db_device_path == "/dev/mapper/ceph--foo0-db-dmcrypt"
        assert self.raw_bs.wal_device_path == "/dev/mapper/ceph--foo0-wal-dmcrypt"
        assert self.raw_bs.enroll_tpm2.mock_calls == [call('/dev/foo0'), call('/dev/foo1'), call('/dev/foo2')]

    @patch('ceph_volume.objectstore.raw.rollback_osd')
    @patch('ceph_volume.objectstore.raw.Raw.prepare')
    def test_safe_prepare_raises_exception(self,
                                           m_prepare,
                                           m_rollback_osd,
                                           factory,
                                           capsys):
        m_prepare.side_effect = Exception
        m_rollback_osd.return_value = MagicMock()
        args = factory(osd_id='1')
        self.raw_bs.args = args
        self.raw_bs.osd_id = self.raw_bs.args.osd_id
        with pytest.raises(Exception):
            self.raw_bs.safe_prepare()
        assert m_rollback_osd.mock_calls == [call('1')]

    @pytest.mark.parametrize('create_id_fails', [True, False])
    @patch('ceph_volume.devices.lvm.common.Zap')
    @patch('ceph_volume.devices.lvm.common.process.run')
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_id')
    @patch('ceph_volume.util.prepare.create_key', Mock(return_value='fake-secret'))
    def test_safe_prepare_only_rolls_back_a_registered_osd(
            self, m_create_id, m_run, m_zap, is_root, factory, create_id_fails):
        m_create_id.return_value = '3'
        if create_id_fails:
            m_create_id.side_effect = RuntimeError('The osd ID 3 is already in use')
        raw_bs = Raw(factory(osd_id='3',
                             data='/dev/foo',
                             crush_device_class='',
                             no_tmpfs=False))
        raw_bs.precondition_block_device = MagicMock(side_effect=RuntimeError('boom'))
        with pytest.raises(RuntimeError):
            raw_bs.safe_prepare()
        assert m_create_id.call_args.args[2] == '3'
        assert m_run.called is not create_id_fails
        assert m_zap.called is not create_id_fails

    @patch('ceph_volume.objectstore.raw.rollback_osd')
    @patch('ceph_volume.objectstore.raw.Raw.prepare', MagicMock(side_effect=SuperUserError))
    def test_safe_prepare_without_root_rolls_back_nothing(self, m_rollback_osd, factory):
        with pytest.raises(SuperUserError):
            self.raw_bs.safe_prepare(factory(data='/dev/foo'))
        m_rollback_osd.assert_not_called()

    @patch('ceph_volume.objectstore.raw.Raw.prepare', MagicMock())
    def test_safe_prepare(self,
                          factory,
                          capsys):
        args = factory(dmcrypt=True,
                       data='/dev/foo')
        self.raw_bs.safe_prepare(args)
        _, stderr = capsys.readouterr()
        assert "prepare successful for: /dev/foo" in stderr

    @patch.dict('os.environ', {'CEPH_VOLUME_DMCRYPT_SECRET': 'dmcrypt-key'})
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_id')
    @patch('ceph_volume.objectstore.raw.system.generate_uuid')
    def test_prepare(self, m_generate_uuid, m_create_id, is_root, factory):
        m_generate_uuid.return_value = 'fake-uuid'
        m_create_id.return_value = MagicMock()
        self.raw_bs.prepare_dmcrypt = MagicMock()
        self.raw_bs.prepare_osd_req = MagicMock()
        self.raw_bs.osd_mkfs = MagicMock()
        args = factory(crush_device_class='foo',
                       no_tmpfs=False,
                       block_wal='/dev/foo1',
                       block_db='/dev/foo2',)
        self.raw_bs.args = args
        self.raw_bs.secrets = dict()
        self.raw_bs.encrypted = True
        self.raw_bs.prepare()
        assert self.raw_bs.prepare_osd_req.mock_calls == [call(tmpfs=True)]
        assert self.raw_bs.osd_mkfs.called
        assert self.raw_bs.prepare_dmcrypt.called
        m_generate_uuid.assert_called_once()

    @pytest.mark.parametrize('no_mon_dmcrypt_key,expected', [
        (False, {'cephx_secret', 'cephx_lockbox_secret', 'dmcrypt_key'}),
        (True, {'cephx_secret'}),
    ])
    @patch.dict('os.environ', {'CEPH_VOLUME_DMCRYPT_SECRET': 'dmcrypt-key'})
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_id')
    @patch('ceph_volume.util.prepare.create_key', Mock(return_value='fake-secret'))
    def test_prepare_secrets_sent_to_mon(self, m_create_id, is_root, factory,
                                         no_mon_dmcrypt_key, expected):
        raw_bs = Raw(factory(dmcrypt=True,
                             data='/dev/foo',
                             crush_device_class='',
                             no_tmpfs=False,
                             no_mon_dmcrypt_key=no_mon_dmcrypt_key))
        raw_bs.precondition_block_device = MagicMock(return_value=False)
        raw_bs.prepare_dmcrypt = MagicMock()
        raw_bs.prepare_osd_req = MagicMock()
        raw_bs.osd_mkfs = MagicMock()
        raw_bs.prepare()
        sent = json.loads(m_create_id.call_args.args[1])
        assert set(sent) == expected
        if not no_mon_dmcrypt_key:
            assert sent['dmcrypt_key'] == 'dmcrypt-key'
        assert raw_bs.dmcrypt_key == 'dmcrypt-key'

    def _activate_encrypted(self, m_mappers, block='/dev/sda'):
        self.raw_bs.args = Mock(no_tmpfs=False)
        self.raw_bs.osd_id = '1'
        self.raw_bs.block_device_path = block
        m_mappers.return_value.applies.return_value = True
        m_mappers.return_value.mapper_paths.return_value = ('/dev/mapper/block', '', '')
        self.raw_bs._activate()

    @patch('os.path.exists', Mock(return_value=False))
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_osd_path')
    @patch('ceph_volume.objectstore.raw.RawOsdCryptMappers')
    def test__activate_fails_if_mapper_is_missing(self, m_mappers, m_create_osd_path):
        with pytest.raises(RuntimeError) as error:
            self._activate_encrypted(m_mappers)
        assert '/dev/mapper/block' in str(error.value)
        assert 'CEPH_VOLUME_DMCRYPT_SECRET' in str(error.value)
        m_create_osd_path.assert_not_called()

    @patch.dict('os.environ', {'CEPH_VOLUME_DMCRYPT_SECRET': 'dmcrypt-key'})
    @patch('os.path.exists', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.path_is_mounted', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.chown', Mock())
    @patch('ceph_volume.objectstore.raw.prepare_utils.link_block')
    @patch('ceph_volume.objectstore.raw.process.run')
    @patch('ceph_volume.objectstore.raw.RawOsdCryptMappers')
    def test__activate_keeps_open_mappers_if_refresh_fails(self, m_mappers, m_run, m_link_block):
        m_mappers.return_value.refresh.side_effect = RuntimeError('busy')
        self._activate_encrypted(m_mappers)
        m_mappers.return_value.refresh.assert_called_once_with()
        m_link_block.assert_called_once_with('/dev/mapper/block', '1')

    @patch.dict('os.environ', {}, clear=True)
    @patch('os.path.exists', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.path_is_mounted', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.chown', Mock())
    @patch('ceph_volume.objectstore.raw.prepare_utils.link_block', Mock())
    @patch('ceph_volume.objectstore.raw.process.run', Mock())
    @patch('ceph_volume.objectstore.raw.RawOsdCryptMappers')
    def test__activate_refreshes_tpm_mappers_without_secret(self, m_mappers):
        self.raw_bs.with_tpm = 1
        self._activate_encrypted(m_mappers)
        m_mappers.return_value.refresh.assert_called_once_with()

    @patch('os.path.exists', lambda path: path == '/dev/mapper/pvc-block-dmcrypt')
    @patch('ceph_volume.objectstore.raw.system.path_is_mounted', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.chown', Mock())
    @patch('ceph_volume.objectstore.raw.prepare_utils.link_block')
    @patch('ceph_volume.objectstore.raw.process.run')
    @patch('ceph_volume.objectstore.raw.RawOsdCryptMappers')
    def test__activate_keeps_a_mapper_with_another_name(self, m_mappers, m_run, m_link_block):
        self._activate_encrypted(m_mappers, '/dev/mapper/pvc-block-dmcrypt')
        m_link_block.assert_called_once_with('/dev/mapper/pvc-block-dmcrypt', '1')

    @patch.dict('os.environ', {}, clear=True)
    @patch('os.path.exists', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.path_is_mounted', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.chown', Mock())
    @patch('ceph_volume.objectstore.raw.prepare_utils.link_block')
    @patch('ceph_volume.objectstore.raw.process.run')
    @patch('ceph_volume.objectstore.raw.RawOsdCryptMappers')
    def test__activate_without_secret_or_mon_key_uses_open_mappers(self, m_mappers, m_run, m_link_block):
        m_mappers.return_value.refresh.side_effect = RuntimeError('Unable to retrieve dmcrypt secret')
        self._activate_encrypted(m_mappers)
        m_mappers.return_value.refresh.assert_called_once_with()
        m_link_block.assert_called_once_with('/dev/mapper/block', '1')

    @pytest.mark.parametrize('missing', ['db', 'wal'])
    def test_check_mappers_open_covers_db_and_wal(self, missing):
        self.raw_bs.block_device_path = '/dev/mapper/block'
        self.raw_bs.db_device_path = '/dev/mapper/db'
        self.raw_bs.wal_device_path = '/dev/mapper/wal'
        with patch('os.path.exists', lambda path: path != f'/dev/mapper/{missing}'):
            with pytest.raises(RuntimeError, match=f'/dev/mapper/{missing} is not open'):
                self.raw_bs._check_mappers_open()

    @patch.dict('os.environ', {}, clear=True)
    @patch('os.path.exists', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.path_is_mounted', Mock(return_value=True))
    @patch('ceph_volume.objectstore.raw.system.chown', Mock())
    @patch('ceph_volume.objectstore.raw.prepare_utils.link_block')
    @patch('ceph_volume.objectstore.raw.process.run', Mock())
    @patch('ceph_volume.objectstore.raw.RawOsdCryptMappers')
    def test__activate_prefers_the_ceph_mapper_name(self, m_mappers, m_link_block):
        self._activate_encrypted(m_mappers, '/dev/mapper/other')
        m_link_block.assert_called_once_with('/dev/mapper/block', '1')

    @patch('ceph_volume.objectstore.raw.nvme_utils.preformat', return_value=False)
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_id')
    @patch('ceph_volume.objectstore.raw.system.generate_uuid')
    def test_prepare_uses_external_osd_fsid(self,
                                            m_generate_uuid,
                                            m_create_id,
                                            m_nvme_preformat,
                                            is_root,
                                            factory):
        external = '824f7edf-371f-4b75-9231-4ab62a32d5c0'
        m_create_id.return_value = MagicMock()
        args = factory(crush_device_class=None, no_tmpfs=True, osd_fsid=external)
        args.data = '/dev/sdx'
        self.raw_bs.args = args
        self.raw_bs.osd_fsid = getattr(args, 'osd_fsid', '')
        self.raw_bs.block_device_path = args.data
        self.raw_bs.prepare_dmcrypt = MagicMock()
        self.raw_bs.prepare_osd_req = MagicMock()
        self.raw_bs.osd_mkfs = MagicMock()
        self.raw_bs.secrets = {}
        self.raw_bs.encrypted = False
        self.raw_bs.prepare()
        m_generate_uuid.assert_not_called()
        m_create_id.assert_called_once()
        assert m_create_id.call_args[0][0] == external
        assert self.raw_bs.osd_fsid == external

    @patch('ceph_volume.objectstore.raw.nvme_utils.preformat', return_value=True)
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_id')
    @patch('ceph_volume.objectstore.raw.system.generate_uuid')
    def test_prepare_sets_discard_flag_after_nvme_format(self,
                                                         m_generate_uuid,
                                                         m_create_id,
                                                         m_nvme,
                                                         is_root,
                                                         factory):
        m_generate_uuid.return_value = 'fake-uuid'
        m_create_id.return_value = MagicMock()
        self.raw_bs.prepare_dmcrypt = MagicMock()
        self.raw_bs.prepare_osd_req = MagicMock()
        self.raw_bs.osd_mkfs = MagicMock()
        args = factory(no_tmpfs=True, crush_device_class=None)
        args.data = '/dev/nvme0n1'
        self.raw_bs.args = args
        self.raw_bs.block_device_path = args.data
        self.raw_bs.secrets = dict()
        self.raw_bs.encrypted = False
        self.raw_bs.prepare()
        assert self.raw_bs.skip_mkfs_discard is True
        m_nvme.assert_called_once_with(args.data)

    @patch('ceph_volume.objectstore.raw.nvme_utils.preformat', return_value=False)
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_id')
    @patch('ceph_volume.objectstore.raw.system.generate_uuid')
    def test_prepare_keeps_discard_when_no_nvme_format(self,
                                                       m_generate_uuid,
                                                       m_create_id,
                                                       m_nvme,
                                                       is_root,
                                                       factory):
        m_generate_uuid.return_value = 'fake-uuid'
        m_create_id.return_value = MagicMock()
        self.raw_bs.prepare_dmcrypt = MagicMock()
        self.raw_bs.prepare_osd_req = MagicMock()
        self.raw_bs.osd_mkfs = MagicMock()
        args = factory(no_tmpfs=True, crush_device_class=None)
        args.data = '/dev/nvme0n1'
        self.raw_bs.args = args
        self.raw_bs.block_device_path = args.data
        self.raw_bs.secrets = dict()
        self.raw_bs.encrypted = False
        self.raw_bs.prepare()
        assert self.raw_bs.skip_mkfs_discard is False
        m_nvme.assert_called_once_with(args.data)

    @patch('ceph_volume.conf.cluster', 'ceph')
    @patch(
        'ceph_volume.objectstore.raw.RawOsdCryptMappers.backing_device_path',
        return_value='',
    )
    @patch('ceph_volume.objectstore.raw.prepare_utils.link_wal')
    @patch('ceph_volume.objectstore.raw.prepare_utils.link_db')
    @patch('ceph_volume.objectstore.raw.prepare_utils.link_block')
    @patch('os.path.lexists')
    @patch('os.unlink')
    @patch('ceph_volume.objectstore.raw.prepare_utils.create_osd_path')
    @patch('ceph_volume.objectstore.raw.process.run')
    def test__activate(self,
                       m_run,
                       m_create_osd_path,
                       m_unlink,
                       m_exists,
                       m_link_block,
                       m_link_db,
                       m_link_wal,
                       m_backing_device_path,
                       monkeypatch,
                       factory):
        args = factory(no_tmpfs=False)
        self.raw_bs.args = args
        self.raw_bs.block_device_path = '/dev/sda'
        self.raw_bs.db_device_path = '/dev/sdb'
        self.raw_bs.wal_device_path = '/dev/sdc'
        m_run.return_value = MagicMock()
        m_exists.side_effect = lambda path: True
        m_create_osd_path.return_value = MagicMock()
        m_unlink.return_value = MagicMock()
        monkeypatch.setattr(system, 'chown', lambda path: 0)
        monkeypatch.setattr(system, 'path_is_mounted', lambda path: 0)
        self.raw_bs.osd_id = '1'
        self.raw_bs.osd_fsid = 'test-fsid'
        self.raw_bs._activate()
        calls = [call('/var/lib/ceph/osd/ceph-1/block'),
                 call('/var/lib/ceph/osd/ceph-1/block.db'),
                 call('/var/lib/ceph/osd/ceph-1/block.wal')]
        assert m_run.mock_calls == [call(['ceph-bluestore-tool',
                                         'prime-osd-dir',
                                         '--path', '/var/lib/ceph/osd/ceph-1',
                                         '--no-mon-config', '--dev', '/dev/sda'])]
        assert m_unlink.mock_calls == calls
        assert m_exists.mock_calls == calls
        assert m_create_osd_path.mock_calls == [call('1', tmpfs=True)]

    def test_activate_raises_exception(self,
                                       is_root,
                                       mock_raw_direct_report):
        with pytest.raises(RuntimeError) as error:
            self.raw_bs.osd_id = '1'
            self.raw_bs.activate()
        assert str(error.value) == 'did not find any matching OSD to activate'

    def test_activate_osd_id_and_fsid(self,
                                      is_root,
                                      mock_raw_direct_report):
        self.raw_bs._activate = MagicMock()
        self.raw_bs.osd_id = '8'
        self.raw_bs.osd_fsid = '824f7edf-371f-4b75-9231-4ab62a32d5c0'
        self.raw_bs.activate()
        self.raw_bs._activate.mock_calls == [call({'ceph_fsid': '7dccab18-14cf-11ee-837b-5254008f8ca5',
                                                   'device': '/dev/mapper/ceph--40bc7bd7--4aee--483e--ba95--89a64bc8a4fd-osd--block--824f7edf--371f--4b75--9231--4ab62a32d5c0',
                                                   'device_db': '/dev/mapper/ceph--73d6d4db--6528--48f2--a4e2--1c82bc87a9ac-osd--db--b82d920d--be3c--4e4d--ba64--18f7e8445892',
                                                   'osd_id': 8,
                                                   'osd_uuid': '824f7edf-371f-4b75-9231-4ab62a32d5c0',
                                                   'type': 'bluestore'},
                                                   tmpfs=True)]

    @patch('ceph_volume.objectstore.raw.encryption_utils.rename_mapper', Mock(return_value=MagicMock()))
    @patch('ceph_volume.util.disk.get_bluestore_header')
    @patch('ceph_volume.objectstore.raw.encryption_utils.luks_close', Mock(return_value=MagicMock()))
    @patch('ceph_volume.objectstore.raw.encryption_utils.luks_open', Mock(return_value=MagicMock()))
    @patch('ceph_volume.objectstore.raw.disk.has_holders', Mock(return_value=True))
    def test_activate_dmcrypt_tpm(self, m_bs_header, rawbluestore, fake_lsblk_all, mock_raw_direct_report, is_root) -> None:
        m_bs_header.return_value = {
            "/dev/mapper/activating-sdb": {
            "osd_uuid": "db32a338-b640-4cbc-af17-f63808b1c36e",
            "size": 20000572178432,
            "btime": "2024-06-13T12:16:57.607442+0000",
            "description": "main",
            "bfm_blocks": "4882952192",
            "bfm_blocks_per_key": "128",
            "bfm_bytes_per_block": "4096",
            "bfm_size": "20000572178432",
            "bluefs": "1",
            "ceph_fsid": "c301d0aa-288d-11ef-b535-c84bd6975560",
            "ceph_version_when_created": "ceph version 19.0.0-4242-gf2f7cc60 (f2f7cc609cdbae767486cf2fe6872a4789adffb2) squid (dev)",
            "created_at": "2024-06-13T12:17:20.122565Z",
            "elastic_shared_blobs": "1",
            "kv_backend": "rocksdb",
            "magic": "ceph osd volume v026",
            "mkfs_done": "yes",
            "osd_key": "AQAk42pmt7tqFxAAHlaETFm33yFtEuoQAh/cpQ==",
            "ready": "ready",
            "whoami": "0"}
        }
        mock_luks2_1 = Mock()
        mock_luks2_1.is_ceph_encrypted = True
        mock_luks2_1.is_tpm2_enrolled = True
        mock_luks2_1.osd_fsid = 'db32a338-b640-4cbc-af17-f63808b1c36e'

        mock_luks2_2 = Mock()
        mock_luks2_2.is_ceph_encrypted = True
        mock_luks2_2.is_tpm2_enrolled = False
        mock_luks2_2.osd_fsid = 'db32a338-b640-4cbc-af17-f63808b1c36e'

        mock_luks2_3 = Mock()
        mock_luks2_3.is_ceph_encrypted = False
        mock_luks2_3.is_tpm2_enrolled = False
        mock_luks2_3.osd_fsid = ''

        mock_luks2_4 = Mock()
        mock_luks2_4.is_ceph_encrypted = True
        mock_luks2_4.is_tpm2_enrolled = True
        mock_luks2_4.osd_fsid = 'abcd'
        with patch('ceph_volume.objectstore.raw.encryption_utils.CephLuks2', side_effect=[mock_luks2_1,
                                                                                                   mock_luks2_2,
                                                                                                   mock_luks2_3,
                                                                                                   mock_luks2_4]):
            fake_lsblk_all([{'NAME': '/dev/sdb', 'FSTYPE': 'crypto_LUKS'},
                            {'NAME': '/dev/sdc', 'FSTYPE': 'crypto_LUKS'},
                            {'NAME': '/dev/sdd', 'FSTYPE': ''}])
            rawbluestore.osd_fsid = 'db32a338-b640-4cbc-af17-f63808b1c36e'
            rawbluestore.osd_id = '0'
            rawbluestore._activate = MagicMock()
            rawbluestore.activate()
            rawbluestore._activate.assert_called_once_with()
            assert rawbluestore.block_device_path == '/dev/mapper/ceph-db32a338-b640-4cbc-af17-f63808b1c36e-sdb-block-dmcrypt'
            assert rawbluestore.db_device_path == '/dev/mapper/ceph-db32a338-b640-4cbc-af17-f63808b1c36e-sdc-db-dmcrypt'

    def _activate_report(self, monkeypatch, found, devices=(), osd_fsid='fsid-a'):
        monkeypatch.setattr('ceph_volume.objectstore.raw.direct_report', lambda x: found)
        monkeypatch.setattr('ceph_volume.objectstore.raw.disk.lsblk_all',
                            lambda abspath=True: [{'NAME': d} for d in devices])
        monkeypatch.setattr('ceph_volume.objectstore.raw.lvm_api.ceph_volume_lvm_prepare_lv_paths',
                            lambda: set())
        self.raw_bs.devices = []
        self.raw_bs.osd_id = None
        self.raw_bs.osd_fsid = osd_fsid
        self.raw_bs.devices = list(devices)
        self.raw_bs._activate = MagicMock()
        self.raw_bs.activate()

    @patch('ceph_volume.objectstore.raw.disk.has_holders', Mock(return_value=False))
    @patch('ceph_volume.objectstore.raw.encryption_utils.CephLuks2',
           Mock(return_value=Mock(is_ceph_encrypted=True, is_tpm2_enrolled=False,
                                  osd_fsid='fsid-a')))
    def test_activate_fails_if_a_luks_device_is_closed(self, monkeypatch, is_root):
        found = {'fsid-a': {'osd_id': 1, 'device': '/dev/mapper/block', 'ceph_fsid': 'c'}}
        with pytest.raises(RuntimeError, match='/dev/db belongs to osd.1 but is not open'):
            self._activate_report(monkeypatch, found, devices=['/dev/db'])
        self.raw_bs._activate.assert_not_called()

    @patch('ceph_volume.objectstore.raw.disk.has_holders', Mock(return_value=False))
    @patch('ceph_volume.objectstore.raw.encryption_utils.CephLuks2',
           Mock(return_value=Mock(is_ceph_encrypted=True, is_tpm2_enrolled=False,
                                  osd_fsid='fsid-a')))
    def test_activate_closed_luks_device_does_not_stop_other_osds(self, monkeypatch, is_root):
        found = {'fsid-a': {'osd_id': 1, 'device': '/dev/mapper/a', 'ceph_fsid': 'c'},
                 'fsid-b': {'osd_id': 2, 'device': '/dev/sdb', 'ceph_fsid': 'c'}}
        with pytest.raises(RuntimeError, match='/dev/db belongs to osd.1'):
            self._activate_report(monkeypatch, found, devices=['/dev/db'], osd_fsid=None)
        self.raw_bs._activate.assert_called_once_with()

    def test_activate_one_luks_device_with_two_nodes_is_open(self, monkeypatch, is_root):
        luks = Mock(is_ceph_encrypted=True, is_tpm2_enrolled=False, osd_fsid='fsid-a')
        luks.get_uuid.return_value = 'luks-uuid'
        monkeypatch.setattr('ceph_volume.objectstore.raw.encryption_utils.CephLuks2',
                            Mock(return_value=luks))
        monkeypatch.setattr('ceph_volume.objectstore.raw.disk.has_holders',
                            lambda device: device == '/dev/sda')
        found = {'fsid-a': {'osd_id': 1, 'device': '/dev/mapper/a', 'ceph_fsid': 'c'}}
        self._activate_report(monkeypatch, found, devices=['/dev/sda', '/dev/sdb'])
        self.raw_bs._activate.assert_called_once_with()

    def test_activate_skips_osd_without_block_device(self, monkeypatch, is_root):
        found = {'fsid-b': {'device_db': '/dev/mapper/db'},
                 'fsid-a': {'osd_id': 1, 'device': '/dev/sda', 'ceph_fsid': 'c'}}
        self._activate_report(monkeypatch, found)
        self.raw_bs._activate.assert_called_once_with()
