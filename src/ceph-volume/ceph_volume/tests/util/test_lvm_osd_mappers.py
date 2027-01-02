from unittest.mock import patch

from ceph_volume.api.lvm import Volume
from ceph_volume.util.lvm_osd_mappers import OsdLvmMappers


def _lv(name, kind, encrypted=None, db=True, wal=True):
    tags = [
        'ceph.osd_id=1',
        'ceph.osd_fsid=fsid',
        'ceph.cluster_name=ceph',
        'ceph.type=%s' % kind,
        'ceph.block_uuid=block-uuid',
        'ceph.cephx_lockbox_secret=lockbox',
    ]
    if db:
        tags.append('ceph.db_uuid=db-uuid')
    if wal:
        tags.append('ceph.wal_uuid=wal-uuid')
    if encrypted is not None:
        tags.append('ceph.encrypted=%s' % encrypted)
    return Volume(
        lv_name=name,
        lv_path='/dev/vg/%s' % name,
        lv_uuid='%s-lv-uuid' % name,
        lv_tags=','.join(tags),
    )


def _mappers(lvs):
    with patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.apply_cluster_context'
    ):
        return OsdLvmMappers('1', 'fsid', lvs=lvs)


class TestMixedEncryption:
    @patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.apply_cluster_context'
    )
    @patch('ceph_volume.util.lvm_osd_mappers.process.call')
    @patch('ceph_volume.util.lvm_osd_mappers.get_lvs')
    @patch('ceph_volume.util.lvm_osd_mappers.encryption_utils.luks_open')
    @patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.resolve_secret',
        return_value='secret',
    )
    def test_open_skips_cleartext_db_and_wal(
        self, _secret, m_luks_open, m_get_lvs, _call, _cluster,
    ):
        lvs = [
            _lv('block', 'block', '1'),
            _lv('db', 'db', '0'),
            _lv('wal', 'wal', '0'),
        ]
        m_get_lvs.return_value = lvs
        _mappers(lvs).open()
        assert [call.args[1] for call in m_luks_open.call_args_list] == [
            '/dev/vg/block',
        ]

    @patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.apply_cluster_context'
    )
    @patch('ceph_volume.util.lvm_osd_mappers.process.call')
    @patch('ceph_volume.util.lvm_osd_mappers.get_lvs')
    @patch('ceph_volume.util.lvm_osd_mappers.encryption_utils.luks_open')
    @patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.resolve_secret',
        return_value='secret',
    )
    def test_open_missing_db_tag_follows_block(
        self, _secret, m_luks_open, m_get_lvs, _call, _cluster,
    ):
        lvs = [
            _lv('block', 'block', '1', wal=False),
            _lv('db', 'db', wal=False),
        ]
        m_get_lvs.return_value = lvs
        _mappers(lvs).open()
        assert [call.args[1] for call in m_luks_open.call_args_list] == [
            '/dev/vg/block',
            '/dev/vg/db',
        ]

    @patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.apply_cluster_context'
    )
    @patch('ceph_volume.util.lvm_osd_mappers.disk.get_device_from_partuuid',
           return_value='/dev/sda1')
    @patch('ceph_volume.util.lvm_osd_mappers.process.call')
    @patch('ceph_volume.util.lvm_osd_mappers.get_lvs')
    @patch('ceph_volume.util.lvm_osd_mappers.encryption_utils.luks_open')
    @patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.resolve_secret',
        return_value='secret',
    )
    def test_open_partition_db_and_wal_follow_block(
        self, _secret, m_luks_open, m_get_lvs, _call, _partuuid, _cluster,
    ):
        lvs = [_lv('block', 'block', '1')]
        m_get_lvs.return_value = lvs
        _mappers(lvs).open()
        assert [call.args[1] for call in m_luks_open.call_args_list] == [
            '/dev/vg/block',
            '/dev/sda1',
            '/dev/sda1',
        ]

    @patch('ceph_volume.util.lvm_osd_mappers.process.call')
    @patch('ceph_volume.util.lvm_osd_mappers.encryption_utils.dmcrypt_close')
    def test_close_skips_cleartext_db_and_wal(self, m_close, _call):
        mappers = _mappers([
            _lv('block', 'block', '1'),
            _lv('db', 'db', '0'),
            _lv('wal', 'wal', '0'),
        ])
        mappers.close()
        assert [call.args[0] for call in m_close.call_args_list] == [
            '/dev/mapper/block-uuid',
        ]

    @patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.apply_cluster_context'
    )
    @patch('ceph_volume.util.lvm_osd_mappers.process.call')
    @patch('ceph_volume.util.lvm_osd_mappers.get_lvs')
    @patch('ceph_volume.util.lvm_osd_mappers.encryption_utils.luks_open')
    @patch(
        'ceph_volume.util.osd_luks_credentials.OsdLuksCredentials.resolve_secret',
        return_value='secret',
    )
    def test_open_encrypted_db_with_cleartext_block(
        self, _secret, m_luks_open, m_get_lvs, _call, _cluster,
    ):
        lvs = [
            _lv('block', 'block', '0'),
            _lv('db', 'db', '1'),
            _lv('wal', 'wal', '0'),
        ]
        m_get_lvs.return_value = lvs
        _mappers(lvs).open()
        assert [call.args[1] for call in m_luks_open.call_args_list] == [
            '/dev/vg/db',
        ]
