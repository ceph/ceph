import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(__file__))
import check_qa_upgrade_suites as chk  # noqa: E402

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')

ENUM = """enum class ceph_release_t : std::uint8_t {
  unknown = 0,
  squid,
  tentacle,
  umbrella,
  vampire,
  whiplash,
  max,
};"""


# the real tree must always pass
def test_repo_is_consistent():
    assert chk.check(ROOT) == []


def test_release_names_from_repo():
    r = chk.release_names(ROOT)
    assert r['squid'] == 19
    assert r['tentacle'] == 20
    assert r['umbrella'] == 21
    assert r['vampire'] == 22
    assert 'unknown' not in r and 'max' not in r


def make_tree(tmp_path, version, suites, extra=None):
    """Create a minimal source tree."""
    (tmp_path / 'VERSION').write_text(version + '\n')
    (tmp_path / 'src').mkdir()
    h = tmp_path / 'src' / 'common'
    h.mkdir(parents=True)
    # Use the real numbering by padding the enum to put squid at 19.
    pad = ''.join(f'  r{i},\n' for i in range(1, 19))
    (h / 'ceph_releases.h').write_text(
        ENUM.replace('  unknown = 0,\n', '  unknown = 0,\n' + pad))
    rel = tmp_path / 'qa' / 'releases'
    rel.mkdir(parents=True)
    for n in ('squid', 'tentacle', 'umbrella', 'vampire', 'whiplash'):
        (rel / f'{n}.yaml').write_text('tasks: []\n')
    for s in suites:
        d = tmp_path / 'qa' / 'suites' / s
        d.mkdir(parents=True)
        (d / '1-tasks.yaml').write_text('tasks: []\n')
    for path, text in (extra or {}).items():
        p = tmp_path / path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
    return str(tmp_path)


SUITES = ['upgrade/tentacle-x', 'upgrade/umbrella-x',
          'upgrade/telemetry-upgrade/tentacle-x']


def test_current_main_ok(tmp_path):
    assert chk.check(make_tree(tmp_path, '22.0.0-dev', SUITES)) == []


def test_main_is_one_release_ahead(tmp_path):
    # Tentacle (20) is still within N-2 of 22. The next bump drops it.
    assert chk.check(make_tree(tmp_path, '22.1.0', SUITES)) == []


def test_version_bump_flags_stale_suites(tmp_path):
    errors = chk.check(make_tree(tmp_path, '23.0.0-dev', SUITES))
    assert len(errors) == 2
    assert all('tentacle-x' in e and 'remove it' in e for e in errors)


def test_three_releases_ahead(tmp_path):
    # main at 23 and the oldest stable at 20: tentacle cannot upgrade to main
    errors = chk.check(make_tree(tmp_path, '23.0.0-rc.1', ['upgrade/tentacle-x']))
    assert len(errors) == 1


def test_source_release_not_older(tmp_path):
    errors = chk.check(make_tree(tmp_path, '21.0.0-dev', ['upgrade/umbrella-x']))
    assert len(errors) == 1 and 'not older' in errors[0]


def test_unknown_release(tmp_path):
    errors = chk.check(make_tree(tmp_path, '22.0.0-dev', ['upgrade/zzz-x']))
    assert len(errors) == 1 and 'unknown release' in errors[0]


def test_require_osd_release_of_main_is_ok(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', ['upgrade/umbrella-x'], {
        'qa/suites/upgrade/umbrella-x/2-up.yaml':
            'tasks:\n- exec:\n    mon.a:\n    - ceph osd require-osd-release vampire\n',
        'qa/suites/fs/upgrade/x/1.yaml':
            '- ceph osd require-osd-release vampire # after the upgrade\n',
        'qa/suites/rados/upgrade/y/1.yaml':
            '- ceph osd require-osd-release vampire --yes-i-really-mean-it\n',
    })
    assert chk.check(tree) == []


@pytest.mark.parametrize('suite_file', [
    'qa/suites/upgrade/umbrella-x/2-up.yaml',
    'qa/suites/upgrade/telemetry-upgrade/umbrella-x/1-tasks.yaml',
    'qa/suites/fs/upgrade/x/1.yaml',
    'qa/suites/orch/cephadm/upgrade/3-upgrade/1.yaml',
    'qa/suites/rados/upgrade/y/1.yaml',
])
def test_stale_require_osd_release(tmp_path, suite_file):
    # After the release bump, main is whiplash (23). A suite that still says
    # vampire is stale.
    tree = make_tree(tmp_path, '23.0.0-dev', ['upgrade/umbrella-x'], {
        suite_file: '- ceph osd require-osd-release vampire\n',
    })
    errors = chk.check(tree)
    assert len(errors) == 1
    assert errors[0].startswith(f'{suite_file}:1:')
    assert '"vampire"' in errors[0] and '"whiplash"' in errors[0]


def test_stale_require_osd_release_reports_each_line(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', ['upgrade/umbrella-x'], {
        'qa/suites/upgrade/umbrella-x/2-up.yaml':
            '- ceph osd require-osd-release umbrella\n'
            '- ceph osd require-osd-release vampire\n'
            '- ceph osd require-osd-release tentacle\n',
    })
    errors = chk.check(tree)
    assert len(errors) == 2
    assert '2-up.yaml:1' in errors[0] and 'umbrella' in errors[0]
    assert '2-up.yaml:3' in errors[1] and 'tentacle' in errors[1]


@pytest.mark.parametrize('text', [
    '# - ceph osd require-osd-release vampire\n',
    '    # - ceph osd require-osd-release vampire\n',
    '\t#- ceph osd require-osd-release vampire\n',
    '- echo done # ceph osd require-osd-release vampire\n',
])
def test_stale_require_osd_release_in_comment_is_ignored(tmp_path, text):
    # A command in a YAML comment does not run.
    tree = make_tree(tmp_path, '23.0.0-dev', ['upgrade/umbrella-x'], {
        'qa/suites/upgrade/umbrella-x/2-up.yaml': text,
    })
    assert chk.check(tree) == []


@pytest.mark.parametrize('text', [
    '- ceph osd require-osd-release vampire # after the upgrade\n',
    '- ceph osd require-osd-release vampire\t# after the upgrade\n',
    '- ceph osd require-osd-release vampire #\n',
])
def test_stale_require_osd_release_with_trailing_comment(tmp_path, text):
    # A trailing comment does not stop the command.
    tree = make_tree(tmp_path, '23.0.0-dev', ['upgrade/umbrella-x'], {
        'qa/suites/upgrade/umbrella-x/2-up.yaml': text,
    })
    errors = chk.check(tree)
    assert len(errors) == 1
    assert errors[0].startswith('qa/suites/upgrade/umbrella-x/2-up.yaml:1:')
    assert '"vampire"' in errors[0]


def test_stale_require_osd_release_errors_are_sorted(tmp_path, monkeypatch):
    # The order of the errors must not depend on the order of the directory
    # entries. The order of os.listdir() depends on the file system, so
    # give the entries to the script in reverse order.
    real_walk = os.walk

    def reverse_walk(top, *args, **kwargs):
        for dirpath, dirnames, files in real_walk(top, *args, **kwargs):
            dirnames.sort(reverse=True)
            files.sort(reverse=True)
            yield dirpath, dirnames, files

    names = [f'd{i:02}' for i in range(20)]
    tree = make_tree(tmp_path, '23.0.0-dev', ['upgrade/umbrella-x'])
    for name in names:
        p = tmp_path / 'qa' / 'suites' / 'upgrade' / 'umbrella-x' / name / '1.yaml'
        p.parent.mkdir()
        p.write_text('- ceph osd require-osd-release vampire\n')
    monkeypatch.setattr(chk.os, 'walk', reverse_walk)
    errors = chk.check(tree)
    assert errors == sorted(errors)
    assert [e.split('/')[4] for e in errors] == names


def test_require_osd_release_outside_upgrade_suites_is_ignored(tmp_path):
    # Standalone tests and other suites do not run an upgrade.
    tree = make_tree(tmp_path, '22.0.0-dev', ['upgrade/umbrella-x'], {
        'qa/suites/rados/basic/1.yaml': '- ceph osd require-osd-release tentacle\n',
        'qa/standalone/x.sh': 'ceph osd require-osd-release tentacle\n',
    })
    assert chk.check(tree) == []


def test_require_osd_release_text_that_is_not_a_command(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', ['upgrade/umbrella-x'], {
        # a release name in a comment or in a print line
        'qa/suites/upgrade/umbrella-x/1.yaml':
            '- print: "set require-osd-release tentacle"\n'
            '- ceph tell osd.3 version | grep -w umbrella\n'
            '- ceph osd require-osd-release $(some command)\n'
            '- ceph osd require-osd-release not-a-release\n',
        # files that are not YAML
        'qa/suites/upgrade/umbrella-x/notes.txt':
            'ceph osd require-osd-release tentacle\n',
    })
    assert chk.check(tree) == []


def test_missing_release_fragment(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', ['upgrade/umbrella-x'])
    os.remove(os.path.join(tree, 'qa', 'releases', 'vampire.yaml'))
    errors = chk.check(tree)
    assert errors == ['qa/releases/vampire.yaml is missing']


def test_main_exit_status(tmp_path):
    assert chk.main(['--root', ROOT]) == 0
    tree = make_tree(tmp_path, '23.0.0-dev', ['upgrade/tentacle-x'])
    assert chk.main(['--root', tree]) == 1


def test_floor_release_boundary(tmp_path):
    # VERSION 23: the N-2 floor is 21 (umbrella). Umbrella stays. Tentacle goes.
    tree = make_tree(tmp_path, '23.0.0-dev', ['upgrade/umbrella-x'])
    assert chk.check(tree) == []
    os.remove(os.path.join(tree, 'qa', 'releases', 'whiplash.yaml'))
    assert chk.check(tree) == ['qa/releases/whiplash.yaml is missing']
    os.makedirs(os.path.join(tree, 'qa', 'suites', 'upgrade', 'tentacle-x'))
    errors = [e for e in chk.check(tree) if 'tentacle-x' in e]
    assert len(errors) == 1 and 'remove it' in errors[0]
    assert not any('umbrella-x' in e for e in chk.check(tree))


def test_telemetry_upgrade_suite_is_checked(tmp_path):
    tree = make_tree(tmp_path, '23.0.0-dev',
                     ['upgrade/umbrella-x', 'upgrade/telemetry-upgrade/tentacle-x'])
    errors = [e for e in chk.check(tree) if 'tentacle-x' in e]
    assert len(errors) == 1
    assert errors[0].startswith('qa/suites/upgrade/telemetry-upgrade/tentacle-x')


def test_other_directories_are_not_release_suites(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', ['upgrade/umbrella-x'])
    for name in ('upgrade/telemetry-upgrade', 'upgrade/Tentacle-x', 'upgrade/zzz',
                 'upgrade/tentacle-x-extra', 'rados/tentacle-x'):
        os.makedirs(os.path.join(tree, 'qa', 'suites', name))
    assert chk.check(tree) == []


def test_no_upgrade_suites_dir(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', [])
    assert chk.check(tree) == []


@pytest.mark.parametrize('version', ['', 'bogus', '22.0', 'v22.0.0'])
def test_invalid_version_file(tmp_path, version):
    tree = make_tree(tmp_path, version, [])
    with pytest.raises(ValueError):
        chk.check(tree)


def test_missing_release_header(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', [])
    os.remove(os.path.join(tree, 'src', 'common', 'ceph_releases.h'))
    with pytest.raises((OSError, ValueError)):
        chk.check(tree)


def test_release_header_without_enum(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', [])
    with open(os.path.join(tree, 'src', 'common', 'ceph_releases.h'), 'w') as f:
        f.write('// no enum here\n')
    with pytest.raises(ValueError, match='ceph_release_t'):
        chk.check(tree)


def test_errors_go_to_stderr(tmp_path, capsys):
    tree = make_tree(tmp_path, '23.0.0-dev', ['upgrade/tentacle-x'])
    assert chk.main(['--root', tree]) == 1
    captured = capsys.readouterr()
    assert captured.out == ''
    assert captured.err.startswith('error: qa/suites/upgrade/tentacle-x')


@pytest.mark.parametrize('version', ['24.0.0-dev', '24.1.0', '30.0.0'])
def test_version_without_release_name(tmp_path, version):
    # A version bump needs a new name in ceph_release_t.
    tree = make_tree(tmp_path, version, [])
    errors = [e for e in chk.check(tree) if 'ceph_release_t' in e]
    assert len(errors) == 1
    assert f'no release {version.split(".")[0]}' in errors[0]


def test_stale_name_is_not_reported_without_release_name(tmp_path):
    # Without a name for VERSION, report the missing name once and nothing else.
    tree = make_tree(tmp_path, '24.0.0-dev', [], {
        'qa/suites/upgrade/x/1.yaml': '- ceph osd require-osd-release vampire\n',
    })
    assert len([e for e in chk.check(tree) if 'require-osd-release' in e]) == 0


# 2. qa/releases: each release from the N-2 floor up to VERSION

@pytest.mark.parametrize('version, name', [
    ('22.0.0-dev', 'tentacle'),   # the N-2 floor: a suite can start there
    ('22.0.0-dev', 'umbrella'),
    ('22.0.0-dev', 'vampire'),    # VERSION: a suite ends there
    ('23.0.0-dev', 'umbrella'),
    ('23.0.0-dev', 'whiplash'),
])
def test_release_fragment_is_needed(tmp_path, version, name):
    tree = make_tree(tmp_path, version, [])
    os.remove(os.path.join(tree, 'qa', 'releases', f'{name}.yaml'))
    assert chk.check(tree) == [f'qa/releases/{name}.yaml is missing']


@pytest.mark.parametrize('version, name', [
    ('22.0.0-dev', 'squid'),      # older than the N-2 floor
    ('22.0.0-dev', 'whiplash'),   # newer than VERSION
    ('23.0.0-dev', 'tentacle'),
])
def test_release_fragment_outside_span_is_not_needed(tmp_path, version, name):
    tree = make_tree(tmp_path, version, [])
    os.remove(os.path.join(tree, 'qa', 'releases', f'{name}.yaml'))
    assert chk.check(tree) == []


# 5. start points of the fs, orch/cephadm and rados upgrade suites

FS_FROM = 'qa/suites/fs/upgrade/nofs/tasks/0-from'
FS_DEEP_FROM = 'qa/suites/fs/upgrade/featureful_client/old_client/tasks/0-from'
ORCH_FROM = 'qa/suites/orch/cephadm/upgrade/1-from'
RADOS_FROM = 'qa/suites/rados/upgrade/cephx/release-X/tasks/00-from'
TASKS = 'tasks: []\n'


def start_points(names):
    return {path: TASKS for path in names}


def test_start_points_in_span(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', [], start_points([
        f'{FS_FROM}/tentacle.yaml', f'{FS_FROM}/umbrella.yaml',
        f'{FS_DEEP_FROM}/tentacle.yaml', f'{FS_DEEP_FROM}/umbrella.yaml',
        f'{ORCH_FROM}/tentacle.yaml', f'{ORCH_FROM}/umbrella.yaml',
        f'{RADOS_FROM}/v20.2.0.yaml', f'{RADOS_FROM}/v21.2.3.yaml',
    ]))
    assert chk.check(tree) == []


@pytest.mark.parametrize('path, message', [
    (f'{FS_FROM}/squid.yaml', 'older than the N-2 floor'),
    (f'{FS_DEEP_FROM}/squid.yaml', 'older than the N-2 floor'),
    (f'{ORCH_FROM}/squid.yaml', 'older than the N-2 floor'),
    (f'{RADOS_FROM}/v19.2.3.yaml', 'older than the N-2 floor'),
    (f'{FS_FROM}/vampire.yaml', 'not older than VERSION'),
    (f'{ORCH_FROM}/whiplash.yaml', 'not older than VERSION'),
    (f'{RADOS_FROM}/v22.0.0.yaml', 'not older than VERSION'),
    (f'{RADOS_FROM}/v20.2.0.yml', 'not a release'),
    (f'{FS_FROM}/zzz.yaml', 'unknown release'),
    (f'{ORCH_FROM}/zzz.yaml', 'unknown release'),
    (f'{FS_FROM}/tentacle-v20.2.0.yaml', 'not a release'),
    (f'{RADOS_FROM}/tentacle.yaml', 'not a release'),
    (f'{RADOS_FROM}/v20.2.yaml', 'not a release'),
])
def test_stale_start_point(tmp_path, path, message):
    tree = make_tree(tmp_path, '22.0.0-dev', [], start_points([path]))
    errors = chk.check(tree)
    assert len(errors) == 1
    assert errors[0].startswith(f'{path}: ')
    assert message in errors[0]
    assert chk.main(['--root', tree]) == 1


def test_version_bump_flags_stale_start_points(tmp_path):
    # VERSION 23: the N-2 floor is 21 (umbrella). The tentacle start points
    # are stale.
    paths = [f'{FS_FROM}/tentacle.yaml', f'{FS_FROM}/umbrella.yaml',
             f'{ORCH_FROM}/tentacle.yaml', f'{ORCH_FROM}/umbrella.yaml',
             f'{RADOS_FROM}/v20.2.0.yaml', f'{RADOS_FROM}/v21.2.0.yaml']
    tree = make_tree(tmp_path, '23.0.0-dev', [], start_points(paths))
    errors = chk.check(tree)
    assert len(errors) == 3
    for path in (f'{FS_FROM}/tentacle.yaml', f'{ORCH_FROM}/tentacle.yaml',
                 f'{RADOS_FROM}/v20.2.0.yaml'):
        assert any(e.startswith(f'{path}: ') and 'remove it' in e for e in errors)


def test_start_points_elsewhere_are_ignored(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', [], {
        # not a start point directory
        'qa/suites/fs/upgrade/nofs/tasks/1-upgrade/squid.yaml': TASKS,
        'qa/suites/orch/cephadm/upgrade/3-upgrade/squid.yaml': TASKS,
        'qa/suites/rados/upgrade/cephx/release-X/tasks/01-to/v19.2.3.yaml': TASKS,
        # a start point directory in a suite that the script does not check
        'qa/suites/rgw-multisite-upgrade/pacific-x/0-from/pacific.yaml': TASKS,
        'qa/suites/orch/cephadm/other/1-from/squid.yaml': TASKS,
        'qa/suites/fs/bugs/x/0-from/squid.yaml': TASKS,
        # a file that is not YAML
        f'{FS_FROM}/README': 'squid\n',
    })
    assert chk.check(tree) == []


def test_start_point_symlink_dirs_are_not_followed(tmp_path):
    tree = make_tree(tmp_path, '22.0.0-dev', [], start_points([f'{FS_FROM}/tentacle.yaml']))
    # the .qa links of the QA tree point to parent directories
    os.symlink('..', os.path.join(tree, FS_FROM, '.qa'))
    assert chk.check(tree) == []
