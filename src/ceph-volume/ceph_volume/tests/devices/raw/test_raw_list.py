import os
import uuid

from ceph_volume.devices.raw import list as raw_list
from ceph_volume.util import disk


def test_bluestore_device_realpaths_collects_known_keys(monkeypatch):
    monkeypatch.setattr(os.path, 'realpath', lambda p: p)
    report = {
        'u1': {
            'device': '/dev/sda',
            'device_db': '/dev/sdb',
            'type': 'bluestore',
        }
    }
    paths = raw_list.bluestore_device_realpaths(report)
    assert paths == {'/dev/sda', '/dev/sdb'}


def test_get_seastore_info_skips_bluestore_paths(monkeypatch):
    monkeypatch.setattr(
        raw_list.disk,
        'seastore_raw_device_report',
        lambda dev: {
            'type': 'seastore',
            'device': dev,
            'osd_uuid': '11111111-1111-1111-1111-111111111111',
        },
    )
    monkeypatch.setattr(os.path, 'realpath', lambda p: '/same')
    bluestore_paths = {'/same'}
    out = raw_list.get_seastore_info(['/dev/vdc'], bluestore_paths)
    assert out == {}


def denc_struct(version, payload, compat=1):
    # Widths below are the C++ layout, not the reader constants.
    return bytes([version, compat]) + len(payload).to_bytes(4, 'little') + payload


def seastore_superblock_image(osd_fsid, cluster_fsid=None, osd_id=None,
                              meta_version=None, spec_extra=b'', meta_extra=b'',
                              super_compat=1):
    """DENC image. Length fields follow the bytes actually written."""
    if cluster_fsid is None and osd_id is None and meta_version is None:
        meta_version = 1
        meta_payload = uuid.UUID(osd_fsid).bytes
    else:
        if meta_version is None:
            meta_version = 2
        meta_payload = uuid.UUID(osd_fsid).bytes
        if cluster_fsid is None:
            meta_payload += bytes(16)
        else:
            meta_payload += uuid.UUID(cluster_fsid).bytes
        if osd_id is None:
            osd_id = -1
        meta_payload += int(osd_id).to_bytes(8, 'little', signed=True)
    meta_payload += meta_extra
    spec_payload = (1).to_bytes(8, 'little') + bytes([1, 1, 1]) + spec_extra
    spec = denc_struct(1, spec_payload)
    meta = denc_struct(meta_version, meta_payload)
    empty_set = (0).to_bytes(4, 'little')
    config_payload = bytes([1]) + spec + meta + empty_set + empty_set
    config = denc_struct(1, config_payload)
    # u16 version, u16 shard_num, u64 segment_size, u64 block_size, then config.
    super_prefix = (1).to_bytes(2, 'little') + (1).to_bytes(2, 'little')
    super_prefix += (4096).to_bytes(8, 'little') + (4096).to_bytes(8, 'little')
    blob = denc_struct(1, super_prefix + config, super_compat)
    raw = bytearray(60 + len(blob))
    raw[0:23] = b'CRIMSON_DEVICE' + b'\x00' * 9
    raw[60:] = blob
    return bytes(raw)


def test_read_seastore_osd_fsid_from_v1_superblock(tmp_path):
    fsid = '824f7edf-371f-4b75-9231-4ab62a32d5c0'
    path = tmp_path / 'dev'
    path.write_bytes(seastore_superblock_image(fsid))
    assert disk.has_seastore_label(str(path)) is True
    assert disk.read_seastore_osd_fsid(str(path)) == fsid
    row = disk.seastore_raw_device_report(str(path))
    assert row == {
        'type': 'seastore',
        'device': str(path),
        'osd_uuid': fsid,
    }


def test_read_seastore_identity_from_v2_superblock(tmp_path):
    fsid = '824f7edf-371f-4b75-9231-4ab62a32d5c0'
    cluster = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
    path = tmp_path / 'dev'
    path.write_bytes(seastore_superblock_image(fsid, cluster, 7))
    row = disk.seastore_raw_device_report(str(path))
    assert row == {
        'type': 'seastore',
        'device': str(path),
        'osd_uuid': fsid,
        'ceph_fsid': cluster,
        'osd_id': 7,
    }


def test_read_seastore_identity_follows_spec_length(tmp_path):
    fsid = '824f7edf-371f-4b75-9231-4ab62a32d5c0'
    path = tmp_path / 'dev'
    path.write_bytes(seastore_superblock_image(fsid, spec_extra=b'\xab' * 4))
    assert disk.read_seastore_osd_fsid(str(path)) == fsid


def test_read_seastore_identity_keeps_appended_meta_fields(tmp_path):
    fsid = '824f7edf-371f-4b75-9231-4ab62a32d5c0'
    cluster = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
    path = tmp_path / 'dev'
    path.write_bytes(seastore_superblock_image(
        fsid, cluster, 7, meta_version=9, meta_extra=b'\xcd' * 4))
    row = disk.seastore_raw_device_report(str(path))
    assert row['osd_uuid'] == fsid
    assert row['ceph_fsid'] == cluster
    assert row['osd_id'] == 7


def test_read_seastore_identity_does_not_need_the_superblock_tail(tmp_path):
    fsid = '824f7edf-371f-4b75-9231-4ab62a32d5c0'
    cluster = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
    raw = bytearray(seastore_superblock_image(fsid, cluster, 7))
    # Parent length covers shard data that is not in this buffer.
    # The identity structs are still complete at the front.
    raw[62:66] = (100000).to_bytes(4, 'little')
    path = tmp_path / 'dev'
    path.write_bytes(raw)
    row = disk.seastore_raw_device_report(str(path))
    assert row['osd_uuid'] == fsid
    assert row['ceph_fsid'] == cluster
    assert row['osd_id'] == 7


def test_read_seastore_osd_fsid_rejects_unknown_compat(tmp_path):
    path = tmp_path / 'dev'
    path.write_bytes(seastore_superblock_image(
        '824f7edf-371f-4b75-9231-4ab62a32d5c0', super_compat=2))
    assert disk.has_seastore_label(str(path)) is True
    assert disk.read_seastore_osd_fsid(str(path)) is None
    assert disk.seastore_raw_device_report(str(path)) is None


def test_get_seastore_info_merges_when_not_bluestore(monkeypatch):
    monkeypatch.setattr(
        raw_list.disk,
        'seastore_raw_device_report',
        lambda dev: {
            'type': 'seastore',
            'device': dev,
            'osd_uuid': '22222222-2222-2222-2222-222222222222',
        },
    )
    monkeypatch.setattr(os.path, 'realpath', lambda p: p)
    out = raw_list.get_seastore_info(['/dev/vdd'], set())
    u = '22222222-2222-2222-2222-222222222222'
    assert u in out
    assert out[u]['type'] == 'seastore'
    assert out[u]['osd_uuid'] == u
