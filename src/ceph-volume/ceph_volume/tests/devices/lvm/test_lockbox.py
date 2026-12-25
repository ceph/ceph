import io
import json
import os
import stat
import sys

import pytest
from unittest.mock import patch

from ceph_volume.api import lvm
from ceph_volume.devices.lvm import lockbox
from ceph_volume.util import system
from ceph_volume.util.constants import cephx_lockbox_secret_tag


SECRET = 'synthetic-lockbox-secret'
FSID = '00000000-0000-0000-0000-000000000012'


def keyring_text(secret=SECRET):
    return '[client.osd-lockbox.%s]\n\tkey = %s\n' % (FSID, secret)


def file_id(path):
    st = os.stat(str(path))
    return st.st_dev, st.st_ino


@pytest.fixture
def ceph_ids(monkeypatch):
    # the user running the tests stands in for the ceph user, so that an
    # owner change needs no privilege
    ids = (os.getuid(), os.getgid())
    monkeypatch.setattr(system, 'get_ceph_user_ids', lambda: ids)
    return ids


@pytest.fixture
def mode_and_owner_changes(monkeypatch):
    """
    Record, as (st_dev, st_ino), the file that each chmod or chown lands on.
    """
    changed = []

    def record(name, follows):
        real = getattr(os, name)

        def recorded(target, *args, **kwargs):
            if isinstance(target, int):
                st = os.fstat(target)
            else:
                st = os.stat(target,
                             follow_symlinks=kwargs.get('follow_symlinks', follows))
            changed.append((st.st_dev, st.st_ino))
            return real(target, *args, **kwargs)
        monkeypatch.setattr(os, name, recorded)

    for name, follows in (('chmod', True), ('chown', True), ('lchown', False),
                          ('fchmod', True), ('fchown', True)):
        record(name, follows)
    return changed


@pytest.fixture
def osd_dir(tmp_path):
    path = tmp_path / 'ceph-12'
    path.mkdir()
    return path


@pytest.fixture
def outside(tmp_path):
    # a file outside the OSD directory, holding the text the keyring gets
    path = tmp_path / 'outside'
    path.write_text(keyring_text())
    path.chmod(0o644)
    return path


def volume(path, secret='old-secret', cluster='ceph', osd_id='12', fsid=FSID, with_lockbox=True):
    tags = ','.join([
        'ceph.osd_id=%s' % osd_id,
        'ceph.osd_fsid=%s' % fsid,
        'ceph.cluster_name=%s' % cluster,
        'ceph.type=block',
    ])
    if with_lockbox:
        tags += ',%s=%s' % (cephx_lockbox_secret_tag, secret)
    return lvm.Volume(lv_name=path.rsplit('/', 1)[-1], lv_path=path, lv_tags=tags)


class TestSetLockboxSecret(object):

    def test_rejects_empty_secret(self):
        with pytest.raises(RuntimeError):
            lockbox.set_lockbox_secret('12', FSID, '')

    def test_rejects_secret_with_comma(self):
        with pytest.raises(RuntimeError):
            lockbox.set_lockbox_secret('12', FSID, 'abc,def')

    @patch('ceph_volume.devices.lvm.lockbox.get_lvs', return_value=[])
    def test_missing_lv(self, _get_lvs):
        with pytest.raises(RuntimeError):
            lockbox.set_lockbox_secret('12', FSID, SECRET)

    @patch('ceph_volume.devices.lvm.lockbox.get_lvs')
    def test_ignores_lv_without_lockbox_tag(self, get_lvs):
        get_lvs.return_value = [volume('/dev/vg/block', with_lockbox=False)]
        with pytest.raises(RuntimeError):
            lockbox.set_lockbox_secret('12', FSID, SECRET)

    @patch('ceph_volume.devices.lvm.lockbox.get_lvs')
    def test_inconsistent_cluster_name(self, get_lvs):
        get_lvs.return_value = [
            volume('/dev/vg/block', cluster='ceph'),
            volume('/dev/vg/db', cluster='other'),
        ]
        with pytest.raises(RuntimeError):
            lockbox.set_lockbox_secret('12', FSID, SECRET)

    @patch('ceph_volume.devices.lvm.lockbox.process.call', return_value=([], [], 0))
    @patch('ceph_volume.devices.lvm.lockbox.get_lvs')
    def test_updates_each_tagged_lv_once(self, get_lvs, call, osd_dir):
        current = volume('/dev/vg/block')
        already = volume('/dev/vg/wal', secret=SECRET)
        plain = volume('/dev/vg/db', with_lockbox=False)
        get_lvs.return_value = [current, already, plain]
        absent = str(osd_dir / 'lockbox.keyring')
        with patch.object(lockbox, 'lockbox_keyring_path', return_value=absent):
            report = lockbox.set_lockbox_secret('12', FSID, SECRET)

        call.assert_called_once_with(
            [
                'lvchange',
                '--deltag', '%s=old-secret' % cephx_lockbox_secret_tag,
                '--addtag', '%s=%s' % (cephx_lockbox_secret_tag, SECRET),
                '/dev/vg/block',
            ],
            run_on_host=True,
            obfuscate=['--deltag', '--addtag'],
            terminal_verbose=False,
            logfile_verbose=False,
            verbose_on_failure=False,
            logfile_verbose_on_failure=False,
        )
        assert report['lvs'] == ['/dev/vg/block', '/dev/vg/wal']
        assert report['lockbox_keyring'] is None
        assert current.tags[cephx_lockbox_secret_tag] == SECRET

    @patch('ceph_volume.devices.lvm.lockbox.process.call', return_value=([], [], 1))
    @patch('ceph_volume.devices.lvm.lockbox.get_lvs')
    def test_lvchange_failure_does_not_touch_keyring(self, get_lvs, _call, tmp_path):
        get_lvs.return_value = [volume('/dev/vg/block')]
        keyring = tmp_path / 'lockbox.keyring'
        keyring.write_text('old\n')
        with patch.object(lockbox, 'lockbox_keyring_path', return_value=str(keyring)):
            with pytest.raises(RuntimeError):
                lockbox.set_lockbox_secret('12', FSID, SECRET)
        assert keyring.read_text() == 'old\n'

    @patch('ceph_volume.devices.lvm.lockbox.process.call', return_value=([], [], 0))
    @patch('ceph_volume.devices.lvm.lockbox.get_lvs')
    def test_rewrites_existing_keyring(self, get_lvs, _call, osd_dir, ceph_ids,
                                       mode_and_owner_changes, fake_run):
        get_lvs.return_value = [volume('/dev/vg/block')]
        keyring = osd_dir / 'lockbox.keyring'
        keyring.write_text('old\n')
        with patch.object(lockbox, 'lockbox_keyring_path', return_value=str(keyring)):
            report = lockbox.set_lockbox_secret('12', FSID, SECRET)
        assert keyring.read_text() == keyring_text()
        assert report['lockbox_keyring'] == str(keyring)
        assert stat.S_IMODE(keyring.lstat().st_mode) == 0o600
        assert stat.S_ISREG(keyring.lstat().st_mode)
        assert set(mode_and_owner_changes) == {file_id(keyring)}
        assert os.listdir(str(osd_dir)) == ['lockbox.keyring']
        assert fake_run.calls == []

    @patch('ceph_volume.devices.lvm.lockbox.process.call', return_value=([], [], 0))
    @patch('ceph_volume.devices.lvm.lockbox.get_lvs')
    def test_keyring_already_current(self, get_lvs, call, osd_dir, ceph_ids,
                                     mode_and_owner_changes, fake_run):
        get_lvs.return_value = [volume('/dev/vg/block', secret=SECRET)]
        keyring = osd_dir / 'lockbox.keyring'
        keyring.write_text(keyring_text())
        keyring.chmod(0o644)
        del mode_and_owner_changes[:]
        with patch.object(lockbox, 'lockbox_keyring_path', return_value=str(keyring)):
            report = lockbox.set_lockbox_secret('12', FSID, SECRET)
        assert keyring.read_text() == keyring_text()
        assert report['lockbox_keyring'] == str(keyring)
        assert stat.S_IMODE(keyring.lstat().st_mode) == 0o600
        assert set(mode_and_owner_changes) == {file_id(keyring)}
        call.assert_not_called()


class TestSyncLockboxKeyring(object):

    def test_missing_keyring_is_left_absent(self, osd_dir, ceph_ids):
        keyring = osd_dir / 'lockbox.keyring'
        assert lockbox.sync_lockbox_keyring(str(keyring), FSID, SECRET) is None
        assert os.listdir(str(osd_dir)) == []

    def test_link_at_keyring_is_replaced_not_followed(self, osd_dir, outside, ceph_ids,
                                                      mode_and_owner_changes, fake_run):
        # the link's target already holds the text the keyring gets
        keyring = osd_dir / 'lockbox.keyring'
        keyring.symlink_to(outside)
        outside_id = file_id(outside)
        assert lockbox.sync_lockbox_keyring(str(keyring), FSID, SECRET) == str(keyring)
        assert stat.S_IMODE(outside.stat().st_mode) == 0o644
        assert outside_id not in mode_and_owner_changes
        assert fake_run.calls == []
        assert not keyring.is_symlink()
        assert keyring.read_text() == keyring_text()

    def test_link_renamed_over_new_file_is_not_followed(self, monkeypatch, osd_dir,
                                                        outside, ceph_ids,
                                                        mode_and_owner_changes,
                                                        fake_run):
        keyring = osd_dir / 'lockbox.keyring'
        keyring.write_text('old\n')
        real_fsync = os.fsync
        swapped = []

        def fsync(fd):
            # whoever owns the OSD directory renames a link over the name of
            # the file being written, while it is still open
            for entry in os.listdir(str(osd_dir)):
                path = osd_dir / entry
                if entry == 'lockbox.keyring' or path.is_symlink() or not path.is_file():
                    continue
                link = osd_dir / 'link'
                link.symlink_to(outside)
                os.rename(str(link), str(path))
                swapped.append(entry)
            real_fsync(fd)

        monkeypatch.setattr(os, 'fsync', fsync)
        outside_id = file_id(outside)
        lockbox.sync_lockbox_keyring(str(keyring), FSID, 'new-secret')
        assert len(swapped) == 1
        assert stat.S_IMODE(outside.stat().st_mode) == 0o644
        assert outside_id not in mode_and_owner_changes
        assert fake_run.calls == []
        assert outside.read_text() == keyring_text()

    def test_refuses_linked_osd_directory(self, tmp_path, ceph_ids, fake_run):
        elsewhere = tmp_path / 'elsewhere'
        elsewhere.mkdir()
        (elsewhere / 'lockbox.keyring').write_text('old\n')
        osd_link = tmp_path / 'ceph-12'
        osd_link.symlink_to(elsewhere)
        with pytest.raises(OSError):
            lockbox.sync_lockbox_keyring(str(osd_link / 'lockbox.keyring'), FSID, SECRET)
        assert os.listdir(str(elsewhere)) == ['lockbox.keyring']
        assert (elsewhere / 'lockbox.keyring').read_text() == 'old\n'


class TestSetLockboxSecretCli(object):

    @patch.dict('os.environ', {'CEPH_VOLUME_SKIP_NEEDS_ROOT': '1'})
    @patch('ceph_volume.devices.lvm.lockbox.set_lockbox_secret')
    def test_reads_stdin_and_prints_json(self, set_secret, capsys, monkeypatch):
        set_secret.return_value = {
            'osd_id': '12',
            'osd_fsid': FSID,
            'lvs': ['/dev/vg/block'],
            'lockbox_keyring': None,
        }
        monkeypatch.setattr(sys, 'stdin', io.StringIO(SECRET + '\n'))
        lockbox.SetLockboxSecret(['--osd-id', '12', '--osd-fsid', FSID]).main()
        set_secret.assert_called_once_with('12', FSID, SECRET)
        report = json.loads(capsys.readouterr().out)
        assert report['lvs'] == ['/dev/vg/block']
        assert report['lockbox_keyring'] is None
