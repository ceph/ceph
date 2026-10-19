"""Tests for OSD.rotate_osd_lv_keyring picking the right device when a stray
LV/raw device carries the same osd_id as the OSD being rotated.
See https://tracker.ceph.com/issues/81909
"""

import json
from unittest import mock

import pytest

from .fixtures import cephadm_fs  # noqa: F401
from .fixtures import import_cephadm, with_cephadm_ctx


_cephadm = import_cephadm()

FSID = 'b01dbeef-701d-9abe-0000-e1e5a47004a7'
OSD_ID = '4'
GOOD_OSD_FSID = '11111111-1111-1111-1111-111111111111'
STRAY_OSD_FSID = '22222222-2222-2222-2222-222222222222'
GOOD_LV = '/dev/ceph-good/osd-block-good'
STRAY_LV = '/dev/ceph-stray/osd-block-stray'
NEW_KEY = 'AQAf9J9q/JuvFhAAts2n0E559zSx9hu2K8v9Fg=='
KEYRING = f'[osd.{OSD_ID}]\n\tkey = {NEW_KEY}\n'
KEYRING_PATH = f'/var/lib/ceph/{FSID}/osd.{OSD_ID}/keyring'


def _block_lv(lv_path, osd_fsid, encrypted=False):
    return {
        'type': 'block',
        'lv_path': lv_path,
        'tags': {
            'ceph.osd_id': OSD_ID,
            'ceph.osd_fsid': osd_fsid,
            'ceph.encrypted': '1' if encrypted else '0',
        },
    }


def _raw_list(*devs):
    # ceph-volume raw list output is keyed by osd_uuid
    return {
        osd_uuid: {
            'osd_id': int(OSD_ID),
            'osd_uuid': osd_uuid,
            'device': device,
            'type': 'bluestore',
        }
        for device, osd_uuid in devs
    }


class _FakeCall:
    """Answers the ceph-volume listings and records every other command."""

    def __init__(self, lvm_list, raw_list):
        self.lvm_list = lvm_list
        self.raw_list = raw_list
        self.cmds = []

    def __call__(self, ctx, cmd, **kwargs):
        self.cmds.append(cmd)
        if 'ceph-volume' in cmd and 'lvm' in cmd:
            return json.dumps(self.lvm_list), '', 0
        if 'ceph-volume' in cmd and 'raw' in cmd:
            return json.dumps(self.raw_list), '', 0
        return '', '', 0

    def _with_entrypoint(self, entrypoint):
        return [
            c
            for c in self.cmds
            if '--entrypoint' in c
            and c[c.index('--entrypoint') + 1] == entrypoint
        ]

    @property
    def bluestore_dev(self):
        (cmd,) = self._with_entrypoint('ceph-bluestore-tool')
        return cmd[cmd.index('--dev') + 1]

    @property
    def touched_osd(self):
        """True if the OSD was stopped or any label/crypt command ran."""
        return any(
            'stop' in c or c[:2] == ['systemctl', 'start'] for c in self.cmds
        ) or bool(self._with_entrypoint('ceph-bluestore-tool'))

    @property
    def cryptsetup_cmds(self):
        return self._with_entrypoint(
            '/tmp/cryptsetup_action.sh'
        ) + self._with_entrypoint('cryptsetup')


def _rotate(osd_fsid, lvm_list=None, raw_list=None):
    import cephadmlib.daemons.ceph as ceph_mod

    fake_call = _FakeCall(lvm_list or {}, raw_list or {})
    err = None
    with with_cephadm_ctx([]) as ctx, mock.patch.object(
        ceph_mod, 'call', side_effect=fake_call
    ), mock.patch.object(
        ceph_mod, 'read_file', return_value=KEYRING
    ), mock.patch.object(
        ceph_mod.time, 'sleep'
    ):
        ctx.fsid = FSID
        ctx.image = 'quay.io/ceph/ceph:latest'
        ident = _cephadm.DaemonIdentity(FSID, 'osd', OSD_ID)
        osd = ceph_mod.OSD(ctx, ident, osd_fsid, None)
        try:
            osd.rotate_osd_lv_keyring(ctx, KEYRING_PATH)
        except _cephadm.Error as e:
            err = e
    return fake_call, err


@pytest.mark.parametrize('stray_first', [True, False])
def test_lvm_stray_lv_key_written_to_matching_fsid(cephadm_fs, stray_first):
    good = _block_lv(GOOD_LV, GOOD_OSD_FSID)
    stray = _block_lv(STRAY_LV, STRAY_OSD_FSID)
    devs = [stray, good] if stray_first else [good, stray]
    fc, err = _rotate(GOOD_OSD_FSID, lvm_list={OSD_ID: devs})
    assert err is None
    assert fc.bluestore_dev == GOOD_LV


def test_lvm_only_stray_lv_fails_without_touching_osd(cephadm_fs):
    devs = [_block_lv(STRAY_LV, STRAY_OSD_FSID)]
    fc, err = _rotate(GOOD_OSD_FSID, lvm_list={OSD_ID: devs})
    assert err is not None and 'Failed to find lv path' in str(err)
    assert not fc.touched_osd


def test_lvm_no_osd_fsid_single_lv_still_rotated(cephadm_fs):
    fc, err = _rotate(None, lvm_list={OSD_ID: [_block_lv(GOOD_LV, GOOD_OSD_FSID)]})
    assert err is None
    assert fc.bluestore_dev == GOOD_LV


def test_lvm_no_osd_fsid_multiple_lvs_fails_without_touching_osd(cephadm_fs):
    """Without an osd fsid we cannot tell the LVs apart, so we must not pick
    one (the old code used the last LV listed)."""
    devs = [
        _block_lv(GOOD_LV, GOOD_OSD_FSID),
        _block_lv(STRAY_LV, STRAY_OSD_FSID),
    ]
    fc, err = _rotate(None, lvm_list={OSD_ID: devs})
    assert err is not None and 'Found multiple lvm devices' in str(err)
    assert not fc.touched_osd


def test_lvm_encrypted_flag_taken_from_matching_lv(cephadm_fs):
    devs = [
        _block_lv(GOOD_LV, GOOD_OSD_FSID, encrypted=False),
        _block_lv(STRAY_LV, STRAY_OSD_FSID, encrypted=True),
    ]
    fc, err = _rotate(GOOD_OSD_FSID, lvm_list={OSD_ID: devs})
    assert err is None
    assert fc.bluestore_dev == GOOD_LV
    assert fc.cryptsetup_cmds == []


@pytest.mark.parametrize('stray_first', [True, False])
def test_raw_stray_device_key_written_to_matching_uuid(
    cephadm_fs, stray_first
):
    good = ('/dev/sdb', GOOD_OSD_FSID)
    stray = ('/dev/sdc', STRAY_OSD_FSID)
    devs = [stray, good] if stray_first else [good, stray]
    fc, err = _rotate(GOOD_OSD_FSID, raw_list=_raw_list(*devs))
    assert err is None
    assert fc.bluestore_dev == '/dev/sdb'


def test_raw_only_stray_device_fails_without_touching_osd(cephadm_fs):
    raw = _raw_list(('/dev/sdc', STRAY_OSD_FSID))
    fc, err = _rotate(GOOD_OSD_FSID, raw_list=raw)
    assert err is not None and 'Failed to find lv path' in str(err)
    assert not fc.touched_osd


def test_raw_no_osd_fsid_multiple_devices_fails_without_touching_osd(
    cephadm_fs,
):
    raw = _raw_list(('/dev/sdb', GOOD_OSD_FSID), ('/dev/sdc', STRAY_OSD_FSID))
    fc, err = _rotate(None, raw_list=raw)
    assert err is not None and 'Found multiple raw devices' in str(err)
    assert not fc.touched_osd
