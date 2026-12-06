import os
import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from cephadmlib import logging, logrotate
from tests import fixtures

cephadm_fs = fixtures.cephadm_fs
_cephadm = fixtures.import_cephadm()


def test_cluster_logrotate_config(cephadm_fs):
    ctx = _cephadm.CephadmContext()
    ctx.logrotate_dir = '/my/log/dir'
    fsid = '5dcc9af0-7cd3-11ee-9e84-525400babd0a'

    cephadm_fs.create_dir(ctx.logrotate_dir)

    expected_cluster_logrotate_file = """# created by cephadm
/var/log/ceph/5dcc9af0-7cd3-11ee-9e84-525400babd0a/*.log
/var/log/ceph/5dcc9af0-7cd3-11ee-9e84-525400babd0a/*/*.log {
    rotate 7
    daily
    compress
    sharedscripts
    postrotate
        killall -q -1 ceph-exporter ceph-mon ceph-mgr ceph-mds ceph-osd ceph-fuse radosgw rbd-mirror cephfs-mirror tcmu-runner || pkill -1 -x 'ceph-exporter|ceph-mon|ceph-mgr|ceph-mds|ceph-osd|ceph-fuse|radosgw|rbd-mirror|cephfs-mirror|tcmu-runner' || true
    endscript
    missingok
    notifempty
    su root root
}"""

    logging.write_cluster_logrotate_config(ctx, fsid)

    with open(ctx.logrotate_dir + f'/ceph-{fsid}', 'r') as f:
        assert f.read() == expected_cluster_logrotate_file


DEFAULT = b"""# created by cephadm
/var/log/ceph/cephadm.log {
    rotate 7
    daily
    compress
    missingok
    notifempty
    su root root
}"""
REPO = Path(__file__).resolve().parents[3]
WILDCARD = (REPO / 'src/logrotate.conf').read_bytes()


@pytest.fixture
def ctx(tmp_path):
    ctx = _cephadm.CephadmContext()
    ctx.logrotate_dir = str(tmp_path)
    return ctx


def run_package(directory, action='package', check=True):
    # This file is also run directly by the owner package without cephadm installed.
    return subprocess.run(
        [sys.executable, '-I', str(REPO / 'src/cephadm/cephadmlib/logrotate.py'),
         action, str(directory), str(directory / 'cephadm.log')],
        check=check, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )


def test_cephadm_only(ctx, tmp_path):
    rule = tmp_path / 'cephadm'
    logging.write_cephadm_logrotate_config(ctx)
    assert rule.read_bytes() == DEFAULT
    before = rule.stat()
    logging.write_cephadm_logrotate_config(ctx)
    assert (rule.stat().st_ino, rule.stat().st_mtime_ns) == (before.st_ino, before.st_mtime_ns)


@pytest.mark.parametrize('name', ['ceph-common', 'ceph'])
@pytest.mark.parametrize('cephadm_first', [False, True])
def test_install_order(ctx, tmp_path, name, cephadm_first):
    rule = tmp_path / 'cephadm'
    if cephadm_first:
        logging.write_cephadm_logrotate_config(ctx)
        assert rule.read_bytes() == DEFAULT
    (tmp_path / name).write_bytes(WILDCARD)
    run_package(tmp_path)
    assert rule.read_bytes() == logrotate.PACKAGE_MARKER

    before = rule.stat()
    logging.write_cephadm_logrotate_config(ctx)
    run_package(tmp_path)
    assert rule.read_bytes() == logrotate.PACKAGE_MARKER
    assert (rule.stat().st_ino, rule.stat().st_mtime_ns) == (before.st_ino, before.st_mtime_ns)
    assert (tmp_path / name).read_bytes() == WILDCARD


@pytest.mark.parametrize('generated', [
    DEFAULT,
    DEFAULT + b'\n',
    DEFAULT.replace(b'    su root root\n', b'') + b'\n',
])
def test_upgrade_existing_conflict(ctx, tmp_path, generated):
    (tmp_path / 'ceph-common').write_bytes(WILDCARD)
    rule = tmp_path / 'cephadm'
    rule.write_bytes(generated)
    run_package(tmp_path)
    assert rule.read_bytes() == logrotate.PACKAGE_MARKER
    logging.write_cephadm_logrotate_config(ctx, cleanup=True)
    assert rule.read_bytes() == logrotate.PACKAGE_MARKER


@pytest.mark.parametrize('custom', [
    DEFAULT + b'\n\n',
    DEFAULT.replace(b'rotate 7', b'rotate 2'),
    DEFAULT.replace(b'    su root root\n', b''),
    DEFAULT.replace(b'\n', b'\r\n'),
    DEFAULT + b'\x00',
])
def test_preserve_local_content(ctx, tmp_path, caplog, custom):
    rule = tmp_path / 'cephadm'
    rule.write_bytes(custom)
    before = rule.stat()
    logging.write_cephadm_logrotate_config(ctx)
    assert not caplog.records
    assert rule.read_bytes() == custom

    (tmp_path / 'ceph-common').write_bytes(WILDCARD)
    result = run_package(tmp_path)
    assert b'ensure exactly one rule' in result.stderr
    logging.write_cephadm_logrotate_config(ctx)
    assert 'Preserving locally configured' in caplog.text
    (tmp_path / 'ceph-common').unlink()
    caplog.clear()
    logging.write_cephadm_logrotate_config(ctx, cleanup=True)
    assert 'Preserving locally configured' in caplog.text
    assert rule.read_bytes() == custom
    assert rule.stat().st_ino == before.st_ino
    assert rule.stat().st_mtime_ns == before.st_mtime_ns


def test_commented_local_rule_remains_with_owner(ctx, tmp_path, caplog):
    rule = tmp_path / 'cephadm'
    custom = logrotate.PACKAGE_MARKER + b'  # site decision\n\n'
    rule.write_bytes(custom)
    (tmp_path / 'ceph').write_bytes(WILDCARD)
    run_package(tmp_path)
    logging.write_cephadm_logrotate_config(ctx)
    assert rule.read_bytes() == custom
    assert not caplog.records


def test_admin_symlink(ctx, tmp_path, caplog):
    target = tmp_path / 'local-rule'
    rule = tmp_path / 'cephadm'
    rule.symlink_to(target)
    logging.write_cephadm_logrotate_config(ctx)
    assert rule.is_symlink() and not target.exists()
    assert 'symlink target' in caplog.text
    target.write_bytes(DEFAULT)
    caplog.clear()
    logging.write_cephadm_logrotate_config(ctx)
    assert not caplog.records
    (tmp_path / 'ceph').write_bytes(WILDCARD)
    logging.write_cephadm_logrotate_config(ctx)
    assert 'Preserving locally configured' in caplog.text
    assert rule.is_symlink() and target.read_bytes() == DEFAULT


@pytest.mark.parametrize('existing', [None, DEFAULT, b'# local\n'])
def test_unknown_package_conffile(ctx, tmp_path, caplog, existing):
    owner = tmp_path / 'ceph-common'
    rule = tmp_path / 'cephadm'
    owner.write_bytes(b'include /etc/logrotate.ceph\n')
    if existing is not None:
        rule.write_bytes(existing)
    result = run_package(tmp_path)
    assert b'Cannot determine whether' in result.stderr
    assert (b'is absent' if existing is None else b'was preserved') in result.stderr
    logging.write_cephadm_logrotate_config(ctx)
    assert 'Verify exactly one rule' in caplog.text
    assert str(owner) in caplog.text and str(rule) in caplog.text
    assert rule.read_bytes() == existing if existing is not None else not rule.exists()


def test_unambiguous_package_conffiles(ctx, tmp_path):
    owner = tmp_path / 'ceph-common'
    owner.write_bytes(b'# disabled by the administrator\n')
    logging.write_cephadm_logrotate_config(ctx)
    rule = tmp_path / 'cephadm'
    assert rule.read_bytes() == DEFAULT
    owner.write_bytes(b'# custom retention\n' + WILDCARD.replace(b'rotate 7', b'rotate 30'))
    logging.write_cephadm_logrotate_config(ctx)
    assert rule.read_bytes() == logrotate.PACKAGE_MARKER


@pytest.mark.parametrize('action', ['remove-owner', 'remove-cephadm'])
@pytest.mark.parametrize('retained_log', [False, True])
def test_final_package_removal(ctx, tmp_path, action, retained_log):
    owner = tmp_path / 'ceph'
    rule = tmp_path / 'cephadm'
    if action == 'remove-owner':
        owner.write_bytes(WILDCARD)
    logging.write_cephadm_logrotate_config(ctx)
    if owner.exists():
        owner.unlink()
    if retained_log:
        (tmp_path / 'cephadm.log').write_bytes(b'retained log\n')
    run_package(tmp_path, action)
    if retained_log:
        assert rule.read_bytes() == DEFAULT
    else:
        assert not rule.exists()
    logging.write_cephadm_logrotate_config(ctx)
    assert rule.read_bytes() == DEFAULT


@pytest.mark.parametrize('cleanup', [False, True])
def test_io_error_only_fails_package(ctx, tmp_path, caplog, cleanup):
    directory = tmp_path / 'not-a-directory'
    directory.write_bytes(b'local')
    ctx.logrotate_dir = str(directory)
    logging.write_cephadm_logrotate_config(ctx, cleanup=cleanup)
    assert 'Unable to configure log rotation' in caplog.text
    assert str(directory) in caplog.text
    for action in ('package', 'cephadm'):
        result = run_package(directory, action, check=False)
        assert result.returncode == 1 and str(directory).encode() in result.stderr
    assert directory.read_bytes() == b'local'


def test_unknown_action_has_no_side_effects(tmp_path):
    result = run_package(tmp_path, 'typo', check=False)
    assert result.returncode == 2 and b'invalid choice' in result.stderr
    assert not (tmp_path / 'cephadm').exists()


@pytest.mark.parametrize('action', ['package', 'cephadm', 'remove-owner', 'remove-cephadm'])
@pytest.mark.parametrize('double', [False, True])
def test_ambiguous_package_ownership_preserved(tmp_path, action, double):
    owner = tmp_path / 'ceph'
    owner.write_bytes(WILDCARD if double else b'include /etc/logrotate.ceph\n')
    if double:
        (tmp_path / 'ceph-common').write_bytes(WILDCARD)
    rule = tmp_path / 'cephadm'
    rule.write_bytes(DEFAULT)
    before = {p: p.read_bytes() for p in tmp_path.iterdir()}
    result = run_package(tmp_path, action)
    assert (b'Both ' if double else b'Cannot determine whether') in result.stderr
    assert b'logrotate --debug' in result.stderr
    assert {p: p.read_bytes() for p in tmp_path.iterdir()} == before


@pytest.mark.parametrize('action', ['remove-owner', 'remove-cephadm'])
def test_removal_io_error_warns_and_continues(tmp_path, action):
    invalid_dir = tmp_path / 'local-file'
    invalid_dir.write_bytes(b'local')
    result = run_package(invalid_dir, action)
    assert b'after removal' in result.stderr and str(invalid_dir).encode() in result.stderr
    assert invalid_dir.read_bytes() == b'local'


def test_sync_rule_changes(ctx, tmp_path, monkeypatch):
    rule = tmp_path / 'cephadm'
    fsync = os.fsync
    events = []

    def sync(fd):
        directory = stat.S_ISDIR(os.fstat(fd).st_mode)
        events.append((directory, rule.read_bytes() if rule.exists() else None))
        fsync(fd)

    monkeypatch.setattr(logrotate.os, 'fsync', sync)
    logging.write_cephadm_logrotate_config(ctx)
    assert events == [(False, None), (True, DEFAULT)]
    events.clear()
    owner = tmp_path / 'ceph-common'
    owner.write_bytes(WILDCARD)
    logging.write_cephadm_logrotate_config(ctx)
    assert events == [(False, DEFAULT), (True, logrotate.PACKAGE_MARKER)]
    events.clear()
    logging.write_cephadm_logrotate_config(ctx)
    assert not events
    owner.unlink()
    logging.write_cephadm_logrotate_config(ctx, cleanup=True)
    assert events == [(True, None)]


def test_failed_sync_preserves_published_rule(ctx, tmp_path, monkeypatch, caplog):
    rule = tmp_path / 'cephadm'
    rule.write_bytes(DEFAULT)
    owner = tmp_path / 'ceph'
    owner.write_bytes(WILDCARD)

    def fail_sync(fd):
        raise OSError('injected file sync failure')

    monkeypatch.setattr(logrotate.os, 'fsync', fail_sync)
    logging.write_cephadm_logrotate_config(ctx)
    assert 'injected file sync failure' in caplog.text
    assert rule.read_bytes() == DEFAULT and set(tmp_path.iterdir()) == {owner, rule}


@pytest.mark.parametrize('packaged', [False, True])
@pytest.mark.parametrize('custom', [False, True])
def test_concurrent_rule_creation(ctx, tmp_path, monkeypatch, caplog, packaged, custom):
    rule = tmp_path / 'cephadm'
    if packaged:
        (tmp_path / 'ceph').write_bytes(WILDCARD)
    winner = DEFAULT + b'\n# site configuration\n' if custom else DEFAULT
    link = os.link

    def competing_create(src, dst):
        rule.write_bytes(winner)
        link(src, dst)

    monkeypatch.setattr(logrotate.os, 'link', competing_create)
    logging.write_cephadm_logrotate_config(ctx)
    if custom:
        assert rule.read_bytes() == winner
        assert 'Preserving locally configured' in caplog.text
    else:
        assert rule.read_bytes() == (logrotate.PACKAGE_MARKER if packaged else DEFAULT)
        assert not caplog.records


def test_concurrent_rule_creation_retries_once(ctx, tmp_path, monkeypatch, caplog):
    rule = tmp_path / 'cephadm'
    link = os.link
    attempts = []

    def competing_create(src, dst):
        attempts.append(dst)
        rule.write_bytes(DEFAULT)
        try:
            link(src, dst)
        finally:
            if len(attempts) == 1:
                rule.unlink()

    monkeypatch.setattr(logrotate.os, 'link', competing_create)
    logging.write_cephadm_logrotate_config(ctx)
    assert attempts == [rule, rule]
    assert rule.read_bytes() == DEFAULT
    assert 'created again during reconciliation' in caplog.text


@pytest.mark.parametrize('state', ['standalone', 'package', 'custom', 'ambiguous'])
@pytest.mark.parametrize('keep_logs', [False, True])
def test_last_cluster_log_rotation(cephadm_fs, monkeypatch, caplog, state, keep_logs):
    ctx = _cephadm.CephadmContext()
    ctx.fsid = '00000000-0000-0000-0000-0000deadbeef'
    monkeypatch.setattr(_cephadm, 'daemons_summary', lambda ctx: [])
    monkeypatch.setattr(_cephadm, 'call', lambda *args, **kwargs: ('', '', 0))
    monkeypatch.setattr(_cephadm, 'terminate_service', lambda *args: None)
    # pyfakefs directory descriptors cannot be passed to the kernel's flock.
    monkeypatch.setattr(logrotate.fcntl, 'flock', lambda fd, flags: None)
    contents = {
        'standalone': DEFAULT, 'package': logrotate.PACKAGE_MARKER,
        'custom': DEFAULT + b'\n# site\n', 'ambiguous': DEFAULT,
    }[state]
    directory = Path(ctx.logrotate_dir)
    rule = directory / 'cephadm'
    log = Path(ctx.log_dir) / 'cephadm.log'
    cephadm_fs.create_file(rule, contents=contents)
    cephadm_fs.create_file(log, contents=b'log')
    cephadm_fs.create_dir(Path(ctx.data_dir) / ctx.fsid)
    if state in ('package', 'ambiguous'):
        cephadm_fs.create_file(directory / 'ceph', contents=(
            WILDCARD if state == 'package' else b'include /etc/local-ceph\n'))
    _cephadm._rm_cluster(ctx, keep_logs=keep_logs, zap_osds=False)
    assert not (Path(ctx.data_dir) / ctx.fsid).exists()
    assert log.exists() == keep_logs
    if state == 'standalone' and not keep_logs:
        assert not rule.exists()
    else:
        assert rule.read_bytes() == contents
    assert bool(caplog.records) == (not keep_logs and state in ('custom', 'ambiguous'))


def test_packaging_marker_and_service_order():
    postrm = (REPO / 'debian/ceph-common.postrm').read_bytes()
    marker = re.search(rb"printf '%s\\n' '([^']*)' \| cmp -s - ", postrm)
    assert marker and marker.group(1) + b'\n' == logrotate.PACKAGE_MARKER
    spec = (REPO / 'ceph.spec.in').read_text()
    post = spec.split('\n%post base\n', 1)[1].split('\n%preun base\n', 1)[0].strip()
    assert 'systemctl start ceph.target' in post
    assert 'logrotate.py package ' in post.splitlines()[-1]
