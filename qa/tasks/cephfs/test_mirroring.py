import os
import re
import json
import pickle
import base64
import errno
import logging
import random
import signal
import time
import uuid
import functools

from io import BytesIO, StringIO
from collections import deque
from datetime import datetime

from tasks.cephfs.cephfs_test_case import CephFSTestCase
from teuthology.exceptions import CommandFailedError, MaxWhileTries
from teuthology.contextutil import safe_while
from teuthology.orchestra import run

log = logging.getLogger(__name__)

# ISO-8601 local time with offset, as dumped by peer_status / mgr status
# (e.g. 2026-07-15T12:00:00.558797+0530)
SYNC_TIME_STAMP_RE = re.compile(
    r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}[+-]\d{4}$')


def parse_sync_time_stamp(ts):
    """Parse sync_time_stamp / metrics_updated_at ISO-8601 display strings."""
    return datetime.strptime(ts, '%Y-%m-%dT%H:%M:%S.%f%z')


# Exceptions to retry in test assertions
RETRY_EXCEPTIONS = (AssertionError, KeyError, IndexError, CommandFailedError)
# retry decorator
def retry_assert(timeout=60, interval=1):
    """
    Retry a test helper until assertions inside it pass or timeout expires.
    Prints retry count on each failure.
    """
    tries = int(timeout/interval)

    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_exc = None
            attempt = 1

            try:
                with safe_while(sleep=interval, tries=tries,
                                action=f"retry {func.__name__}") as proceed:
                    while proceed():
                        try:
                            return func(*args, **kwargs)
                        except RETRY_EXCEPTIONS as e:
                            last_exc = e
                            log.debug(
                                f"[retry_assert] {func.__name__}: "
                                f"attempt {attempt} failed ({type(e).__name__}), retrying..."
                            )
                            attempt += 1
            except MaxWhileTries:
                pass

            # Final failure — log last peer status if the helper attached it
            if last_exc is not None and hasattr(last_exc, "res"):
                log.error("\n--- Last peer status (res) ---")
                log.error("%s", last_exc.res)

            raise AssertionError(
                f"{func.__name__} did not succeed within {timeout}s "
                f"after {attempt - 1} attempts"
            ) from last_exc

        return wrapper
    return decorator


class TestMirroring(CephFSTestCase):
    MDSS_REQUIRED = 5
    CLIENTS_REQUIRED = 2
    REQUIRE_BACKUP_FILESYSTEM = True

    MODULE_NAME = "mirroring"

    PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR = "cephfs_mirror"
    PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS = "cephfs_mirror_mirrored_filesystems"
    PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER = "cephfs_mirror_peers"
    PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_DIRECTORY = "cephfs_mirror_directory"
    MGR_METRICS_CACHE_TTL = 3
    MIRROR_TICK_INTERVAL = 1

    def setUp(self):
        super(TestMirroring, self).setUp()
        self.primary_fs_name = self.fs.name
        self.primary_fs_id = self.fs.id
        self.secondary_fs_name = self.backup_fs.name
        self.secondary_fs_id = self.backup_fs.id
        self.enable_mirroring_module()
        self.config_set('client.mirror', 'cephfs_mirror_directory_scan_interval', 1)
        self.config_set('client.mirror', 'cephfs_mirror_tick_interval',
                          self.MIRROR_TICK_INTERVAL)
        self.config_set('mgr', 'mgr/mirroring/snapshot_mirror_metrics_cache_ttl',
                          self.MGR_METRICS_CACHE_TTL)
        self.enable_mgr_metrics_cache()

    def disable_mgr_metrics_cache(self):
        self.config_set('mgr', 'mgr/mirroring/snapshot_mirror_metrics_cache_enabled',
                        False)

    def enable_mgr_metrics_cache(self):
        self.config_set('mgr', 'mgr/mirroring/snapshot_mirror_metrics_cache_enabled',
                        True)

    def assert_mgr_mirror_status_scopes(self, fs_name, dir_path, peer_uuid,
                                        expected_dirs, asok_res):
        full_res = self.mgr_mirror_status(fs_name)
        self.assertEqual(set(full_res['metrics'].keys()), set(expected_dirs))

        peer_res = self.mgr_mirror_status(fs_name, peer_uuid=peer_uuid)
        self.assertEqual(set(peer_res['metrics'].keys()), set(expected_dirs))
        for path in expected_dirs:
            self.assertEqual(
                set(peer_res['metrics'][path]['peer'].keys()), {peer_uuid})

        dir_res = self.mgr_mirror_status(fs_name, dir_path)
        self.assertEqual(set(dir_res['metrics'].keys()), {dir_path})

        dir_peer_res = self.mgr_mirror_status(fs_name, dir_path, peer_uuid)
        self.assertEqual(set(dir_peer_res['metrics'].keys()), {dir_path})
        self.assertEqual(
            set(dir_peer_res['metrics'][dir_path]['peer'].keys()), {peer_uuid})

        for path in expected_dirs:
            for res in (full_res, peer_res):
                mgr_stat = self.peer_dir_status(res, path, peer_uuid)
                asok_stat = self.peer_dir_status(asok_res, path, peer_uuid)
                self.assert_mgr_dir_stat_matches_asok(mgr_stat, asok_stat)

        for res in (dir_res, dir_peer_res):
            mgr_stat = self.peer_dir_status(res, dir_path, peer_uuid)
            asok_stat = self.peer_dir_status(asok_res, dir_path, peer_uuid)
            self.assert_mgr_dir_stat_matches_asok(mgr_stat, asok_stat)

    @retry_assert(timeout=120, interval=1)
    def check_mgr_snapshot_mirror_status_scopes_match_asok(
            self, fs_name, fs_id, dir_path, peer_uuid, expected_dirs,
            expected_state=None):
        asok_res = self.peer_status(fs_name, fs_id, peer_uuid)
        asok_stat = self.peer_dir_status(asok_res, dir_path, peer_uuid)
        if expected_state is not None:
            self.assertEqual(asok_stat['state'], expected_state)
        self.assert_mgr_mirror_status_scopes(
            fs_name, dir_path, peer_uuid, expected_dirs, asok_res)

    def tearDown(self):
        self.disable_mirroring_module()
        super(TestMirroring, self).tearDown()

    def enable_mirroring_module(self):
        self.run_ceph_cmd("mgr", "module", "enable", TestMirroring.MODULE_NAME)

    def disable_mirroring_module(self):
        self.run_ceph_cmd("mgr", "module", "disable", TestMirroring.MODULE_NAME)

    def is_mirroring_module_enabled(self):
        modules = json.loads(
            self.get_ceph_cmd_stdout('mgr', 'module', 'ls', '--format', 'json'))
        return self.MODULE_NAME in modules.get('enabled_modules', [])

    def wait_mirroring_module_disabled(self):
        with safe_while(sleep=1, tries=30,
                        action='wait for mirroring module disable') as proceed:
            while proceed():
                if not self.is_mirroring_module_enabled():
                    return

    def wait_mirroring_module_reload(self, fs_name, dir_name):
        """Wait for mirroring module enable and directory re-acquire after reload."""
        with safe_while(sleep=2, tries=60,
                        action='wait for mirroring module reload') as proceed:
            while proceed():
                if not self.is_mirroring_module_enabled():
                    continue
                dirmap = self.mirror_dirmap(fs_name, dir_name)
                if dirmap.get('state') == 'mapped':
                    return

    def wait_directory_mapped(self, fs_name, dir_name):
        with safe_while(sleep=2, tries=30,
                        action='wait for directory to be mapped') as proceed:
            while proceed():
                dirmap = self.mirror_dirmap(fs_name, dir_name)
                if dirmap.get('state') == 'mapped':
                    return

    def enable_mirroring(self, fs_name, fs_id):
        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
        vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR][0]

        self.run_ceph_cmd("fs", "snapshot", "mirror", "enable", fs_name)
        time.sleep(10)
        # verify via asok
        res = self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                         'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
        self.assertTrue(res['peers'] == {})
        self.assertTrue(res['snap_dirs']['dir_count'] == 0)

        # verify labelled perf counter
        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
        self.assertEqual(res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]["labels"]["filesystem"],
                         fs_name)
        vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR][0]

        self.assertGreater(vafter["counters"]["mirrored_filesystems"],
                           vbefore["counters"]["mirrored_filesystems"])

    def disable_mirroring(self, fs_name, fs_id):
        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
        vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR][0]

        self.run_ceph_cmd("fs", "snapshot", "mirror", "disable", fs_name)
        time.sleep(10)
        # verify via asok
        try:
            self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                       'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
        except CommandFailedError:
            pass
        else:
            raise RuntimeError('expected admin socket to be unavailable')

        # verify labelled perf counter
        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
        vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR][0]

        self.assertLess(vafter["counters"]["mirrored_filesystems"],
                        vbefore["counters"]["mirrored_filesystems"])

    def verify_peer_added(self, fs_name, fs_id, peer_spec, remote_fs_name=None):
        # verify via asok
        res = self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                         'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
        peer_uuid = self.get_peer_uuid(peer_spec)
        self.assertTrue(peer_uuid in res['peers'])
        client_name = res['peers'][peer_uuid]['remote']['client_name']
        cluster_name = res['peers'][peer_uuid]['remote']['cluster_name']
        self.assertTrue(peer_spec == f'{client_name}@{cluster_name}')
        if remote_fs_name:
            self.assertTrue(self.secondary_fs_name == res['peers'][peer_uuid]['remote']['fs_name'])
        else:
            self.assertTrue(self.fs_name == res['peers'][peer_uuid]['remote']['fs_name'])

    def peer_add(self, fs_name, fs_id, peer_spec, remote_fs_name=None, check_perf_counter=True):
        if check_perf_counter:
            res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
            vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]

        if remote_fs_name:
            self.run_ceph_cmd("fs", "snapshot", "mirror", "peer_add", fs_name, peer_spec, remote_fs_name)
        else:
            self.run_ceph_cmd("fs", "snapshot", "mirror", "peer_add", fs_name, peer_spec)
        time.sleep(10)
        self.verify_peer_added(fs_name, fs_id, peer_spec, remote_fs_name)

        if check_perf_counter:
            res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
            vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]
            self.assertGreater(vafter["counters"]["mirroring_peers"], vbefore["counters"]["mirroring_peers"])

    def peer_remove(self, fs_name, fs_id, peer_spec, verify_dircount=True):
        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
        vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]

        peer_uuid = self.get_peer_uuid(peer_spec)
        self.run_ceph_cmd("fs", "snapshot", "mirror", "peer_remove", fs_name, peer_uuid)
        time.sleep(10)
        # verify via asok
        if verify_dircount:
            res = self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                             'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
            self.assertTrue(res['peers'] == {} and res['snap_dirs']['dir_count'] == 0)

        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
        vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]

        self.assertLess(vafter["counters"]["mirroring_peers"], vbefore["counters"]["mirroring_peers"])

    def bootstrap_peer(self, fs_name, client_name, site_name):
        outj = json.loads(self.get_ceph_cmd_stdout(
            "fs", "snapshot", "mirror", "peer_bootstrap", "create", fs_name,
            client_name, site_name))
        return outj['token']

    def import_peer(self, fs_name, token):
        self.run_ceph_cmd("fs", "snapshot", "mirror", "peer_bootstrap",
                          "import", fs_name, token)

    def create_super_key(self, peer_uuid, caps=None):
        """create a super-key; per-share peers cannot hold one until mirror
        daemons fetch per-share keys"""
        client_name = f'client.mirror_peer.{peer_uuid}'
        if caps is None:
            caps = ['mon', f'allow r, allow command "auth get" with entity prefix '
                           f'"client.mirror.{peer_uuid}."']
        self.run_ceph_cmd('auth', 'get-or-create', client_name, *caps)
        return client_name

    def bootstrap_per_share_peer(self, fs_name, client_name, site_name):
        outj = json.loads(self.get_ceph_cmd_stdout(
            "fs", "snapshot", "mirror", "peer_bootstrap", "create", fs_name,
            client_name, site_name, "per_share"))
        return outj['token']

    def mirror_omap_keys(self, prefix):
        out = self.fs.radosmo(['listomapkeys', 'cephfs_mirror'], stdout=BytesIO())
        return sorted(k for k in out.decode('utf-8').splitlines() if k.startswith(prefix))

    def mirror_omap_value(self, key):
        return json.loads(self.fs.radosmo(['getomapval', 'cephfs_mirror', key, '-'],
                                          stdout=BytesIO()))

    def omap_peer_uuids(self):
        """uuids of the per-share peers of the primary file system"""
        return [k[len('peer_'):] for k in self.mirror_omap_keys('peer_')]

    def remote_mirror_info(self):
        """the claim (ceph.mirror.info) on the secondary file system's root,
        read through mount_b, which setup_mount_b() mounted there"""
        return self.mount_b.getfattr('.', 'ceph.mirror.info')

    def primary_mirror_info(self):
        """the claim value the primary file system writes"""
        fsid = self.get_ceph_cmd_stdout('fsid').strip()
        return f'cluster_id={fsid} fs_id={self.primary_fs_id}'

    def config_key_exists(self, key):
        try:
            self.run_ceph_cmd('config-key', 'exists', key)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.ENOENT:
                raise
            return False
        return True

    def assert_ceph_cmd_errno(self, expected_errno, *args):
        try:
            self.run_ceph_cmd(*args)
        except CommandFailedError as ce:
            self.assertEqual(ce.exitstatus, expected_errno)
        else:
            raise RuntimeError(f'expected {args} to fail with errno {expected_errno}')

    def add_directory(self, fs_name, fs_id, dir_name, check_perf_counter=True):
        if check_perf_counter:
            res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
            vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]

        # get initial dir count
        res = self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                         'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
        dir_count = res['snap_dirs']['dir_count']
        log.debug(f'initial dir_count={dir_count}')

        self.run_ceph_cmd("fs", "snapshot", "mirror", "add", fs_name, dir_name)

        time.sleep(10)
        # verify via asok
        res = self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                         'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
        new_dir_count = res['snap_dirs']['dir_count']
        log.debug(f'new dir_count={new_dir_count}')
        self.assertTrue(new_dir_count > dir_count)

        if check_perf_counter:
            res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
            vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]
            self.assertGreater(vafter["counters"]["directory_count"], vbefore["counters"]["directory_count"])

    def remove_directory(self, fs_name, fs_id, dir_name):
        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
        vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]
        # get initial dir count
        res = self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                         'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
        dir_count = res['snap_dirs']['dir_count']
        log.debug(f'initial dir_count={dir_count}')

        self.run_ceph_cmd("fs", "snapshot", "mirror", "remove", fs_name, dir_name)

        time.sleep(10)
        # verify via asok
        res = self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                         'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
        new_dir_count = res['snap_dirs']['dir_count']
        log.debug(f'new dir_count={new_dir_count}')
        self.assertTrue(new_dir_count < dir_count)

        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}', 'counter', 'dump')
        vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS][0]

        self.assertLess(vafter["counters"]["directory_count"], vbefore["counters"]["directory_count"])

    @retry_assert(timeout=140, interval=2)
    def check_mirror_status_after_failure(self):
        status = self.get_mirror_daemon_status()
        fs = status['filesystems'][0]
        peer = fs['peers'][0]

        self.assertEqual(fs['directory_count'], 1)
        self.assertEqual(peer['stats']['failure_count'], 1)
        self.assertEqual(peer['stats']['recovery_count'], 0)

    @retry_assert(timeout=140, interval=2)
    def check_mirror_status_after_failure_recovery(self):
        status = self.get_mirror_daemon_status()
        fs = status['filesystems'][0]
        peer = fs['peers'][0]

        self.assertEqual(fs['directory_count'], 1)
        self.assertEqual(peer['stats']['failure_count'], 1)
        self.assertEqual(peer['stats']['recovery_count'], 1)

    def peer_dir_status(self, res, dir_name, peer_uuid):
        self.assertIn('metrics', res)
        return res['metrics'][dir_name]['peer'][peer_uuid]

    def directory_perf_entry(self, res, dir_path, peer_uuid):
        for entry in res.get(self.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_DIRECTORY, []):
            labels = entry.get('labels', {})
            if labels.get('directory') == dir_path and labels.get('peer_uuid') == peer_uuid:
                return entry
        return None

    def get_directory_perf_counters(self, dir_path, peer_uuid):
        res = self.mirror_daemon_command(
            f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        entry = self.directory_perf_entry(res, dir_path, peer_uuid)
        self.assertIsNotNone(entry,
                             msg=f'missing {self.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_DIRECTORY} '
                                 f'for {dir_path}')
        return entry['counters']

    def get_peer_perf_counters(self):
        res = self.mirror_daemon_command(
            f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        self.assertIn(self.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER, res)
        self.assertGreater(len(res[self.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER]), 0)
        return res[self.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]['counters']

    @retry_assert(timeout=60, interval=1)
    def wait_peer_add_directory_counter(self, expected):
        counters = self.get_peer_perf_counters()
        self.assertIn('add_directory', counters)
        actual = counters['add_directory']
        if actual != expected:
            raise AssertionError(
                f'expected add_directory={expected}, got {actual}')

    def assert_directory_perf_labels(self, labels, dir_path, peer_uuid):
        self.assertEqual(labels['source_fscid'], str(self.primary_fs_id))
        self.assertEqual(labels['source_filesystem'], self.primary_fs_name)
        self.assertEqual(labels['peer_uuid'], peer_uuid)
        self.assertEqual(labels['directory'], dir_path)
        self.assertEqual(labels['peer_cluster_name'], 'ceph')
        self.assertEqual(labels['peer_cluster_filesystem'], self.secondary_fs_name)

    def assert_idle_directory_last_sync_perf(self, counters):
        self.assertEqual(counters['dir_state'], 0)
        self.assertEqual(counters['current_snap_id'], 0)
        self.assertGreater(counters['last_snap_id'], 0)
        self.assertGreater(counters['last_sync_bytes'], 0)
        self.assertGreater(counters['last_sync_files'], 0)
        self.assertGreaterEqual(counters['last_sync_duration_seconds'], 0)
        self.assertGreaterEqual(counters['snaps_synced'], 1)

    def assert_last_synced_snap_metrics(self, last_synced_snap):
        for key in ('crawl_duration', 'datasync_queue_wait_duration', 'sync_duration',
                    'sync_time_stamp', 'sync_bytes', 'sync_files'):
            self.assertIn(key, last_synced_snap, msg=f'missing last_synced_snap.{key}')
        self.assertRegex(
            last_synced_snap['sync_bytes'],
            r'^\d+(\.\d+)?\s+(B|KiB|MiB|GiB|TiB|PiB)$')
        self.assertRegex(last_synced_snap['sync_time_stamp'], SYNC_TIME_STAMP_RE)
        self.assertIsInstance(last_synced_snap['sync_files'], int)
        self.assertGreaterEqual(last_synced_snap['sync_files'], 0)

    def assert_syncing_snap_metrics(self, snap, sync_mode=None):
        for key in ('sync-mode', 'avg_read_throughput_bytes', 'avg_write_throughput_bytes',
                    'crawl', 'bytes', 'files', 'eta'):
            self.assertIn(key, snap, msg=f'missing current_syncing_snap.{key}')
        if sync_mode is not None:
            self.assertEqual(snap['sync-mode'], sync_mode)
        self.assertTrue(snap['avg_read_throughput_bytes'].endswith('/s'))
        self.assertTrue(snap['avg_write_throughput_bytes'].endswith('/s'))
        self.assertIn(snap['crawl']['state'], ('in-progress', 'completed'))
        self.assertTrue(snap['crawl']['duration'])
        bytes_obj = snap['bytes']
        self.assertIn('sync_bytes', bytes_obj)
        self.assertIn('total_bytes', bytes_obj)
        if bytes_obj.get('total_bytes') and bytes_obj['total_bytes'] != '0.00 B':
            self.assertIn('sync_percent', bytes_obj)
        files_obj = snap['files']
        self.assertIn('sync_files', files_obj)
        self.assertIn('total_files', files_obj)
        if files_obj.get('total_files', 0) > 0:
            self.assertIn('sync_percent', files_obj)
        self.assertTrue(
            snap['eta'] == 'calculating...' or bool(re.search(r'\d', snap['eta'])))

    def mgr_mirror_status(self, fs_name, mirrored_dir_path=None, peer_uuid=None):
        args = ["fs", "snapshot", "mirror", "status", fs_name]
        if mirrored_dir_path is not None:
            args.append(mirrored_dir_path)
        if peer_uuid is not None:
            args.append(f'--peer_uuid={peer_uuid}')
        return json.loads(self.get_ceph_cmd_stdout(*args))

    def peer_status(self, fs_name, fs_id, peer_uuid):
        return self.mirror_daemon_command(
            f'peer status for fs: {fs_name}',
            'fs', 'mirror', 'peer', 'status',
            f'{fs_name}@{fs_id}', peer_uuid)

    def dir_status_from_mgr(self, fs_name, dir_name, peer_uuid,
                            mirrored_dir_path=None):
        res = self.mgr_mirror_status(
            fs_name, mirrored_dir_path or dir_name, peer_uuid)
        return self.peer_dir_status(res, dir_name, peer_uuid)

    def dir_status_from_asok(self, fs_name, fs_id, dir_name, peer_uuid):
        res = self.peer_status(fs_name, fs_id, peer_uuid)
        return self.peer_dir_status(res, dir_name, peer_uuid)

    def assert_default_idle_dir_stat(self, dir_stat):
        self.assertEqual(dir_stat['state'], 'idle')
        self.assertEqual(dir_stat['snaps_synced'], 0)
        self.assertEqual(dir_stat['snaps_deleted'], 0)
        self.assertEqual(dir_stat['snaps_renamed'], 0)
        self.assertNotIn('last_synced_snap', dir_stat)

    def assert_mgr_dir_stat_matches_asok(self, mgr_stat, asok_stat):
        self.assertEqual(mgr_stat['state'], asok_stat['state'])
        for key in ('snaps_synced', 'snaps_deleted', 'snaps_renamed'):
            self.assertEqual(mgr_stat.get(key), asok_stat.get(key))
        if 'failure_reason' in asok_stat:
            self.assertEqual(mgr_stat.get('failure_reason'), asok_stat['failure_reason'])
        if 'last_synced_snap' in asok_stat:
            self.assertIn('last_synced_snap', mgr_stat)
            self.assertEqual(mgr_stat['last_synced_snap']['name'],
                             asok_stat['last_synced_snap']['name'])
            self.assert_last_synced_snap_metrics(mgr_stat['last_synced_snap'])
        if 'current_syncing_snap' in asok_stat:
            self.assertIn('current_syncing_snap', mgr_stat)
            mgr_snap = mgr_stat['current_syncing_snap']
            asok_snap = asok_stat['current_syncing_snap']
            self.assertEqual(mgr_snap['name'], asok_snap['name'])
            self.assert_syncing_snap_metrics(
                mgr_snap, sync_mode=asok_snap.get('sync-mode'))

    @retry_assert(timeout=120, interval=1)
    def check_mgr_dir_stat_matches_asok(self, fs_name, fs_id, dir_name, peer_uuid,
                                      mirrored_dir_path=None):
        mgr_stat = self.dir_status_from_mgr(
            fs_name, dir_name, peer_uuid, mirrored_dir_path)
        asok_stat = self.dir_status_from_asok(fs_name, fs_id, dir_name, peer_uuid)
        try:
            self.assert_mgr_dir_stat_matches_asok(mgr_stat, asok_stat)
        except RETRY_EXCEPTIONS as e:
            e.mgr_stat = mgr_stat
            e.asok_stat = asok_stat
            raise

    def wait_for_mirror_daemon_stop(self, pid):
        with safe_while(sleep=1, tries=60,
                        action='wait for mirror daemon stop') as proceed:
            while proceed():
                try:
                    cur_pid = self.get_mirror_daemon_pid()
                except CommandFailedError:
                    return
                if cur_pid != pid:
                    return
                p = self.mount_a.run_shell(['kill', '-0', cur_pid],
                                           check_status=False)
                if p.returncode != 0:
                    return

    def restart_mirror_daemon(self, sig=signal.SIGTERM):
        # daemon.start() always calls restart(), which skips stop() once proc
        # is cleared.  Stop the real cephfs-mirror via its pid file first so
        # the new instance can take the pidfile lock.
        daemons = list(self.ctx.daemons.iter_daemons_of_role('cephfs-mirror'))
        self.assertEqual(len(daemons), 1,
                         'expected a single cephfs-mirror daemon')
        daemon = daemons[0]
        rados_inst_before = self.get_mirror_rados_addr(
            self.primary_fs_name, self.primary_fs_id)
        pid = self.get_mirror_daemon_pid()

        if sig == signal.SIGKILL:
            sig_arg = '-KILL'
            sig_name = 'SIGKILL'
        elif sig == signal.SIGTERM:
            sig_arg = '-TERM'
            sig_name = 'SIGTERM'
        else:
            sig_arg = f'-{sig}'
            sig_name = str(sig)

        log.debug(f'{sig_name} to cephfs-mirror pid {pid}')
        if daemon.running():
            try:
                daemon.signal(sig, silent=True)
            except Exception as e:
                log.debug(f'failed to signal cephfs-mirror via teuthology: {e}')
        self.mount_a.run_shell(['kill', sig_arg, pid], check_status=False)
        self.wait_for_mirror_daemon_stop(pid)

        if daemon.running():
            try:
                run.wait([daemon.proc], timeout=10)
            except CommandFailedError:
                pass
        daemon.reset()

        log.debug('starting cephfs-mirror')
        daemon.start()

        time.sleep(60)
        with safe_while(sleep=2, tries=30,
                        action='wait for mirror daemon restart') as proceed:
            while proceed():
                try:
                    rados_inst = self.get_mirror_rados_addr(
                        self.primary_fs_name, self.primary_fs_id)
                    if rados_inst and rados_inst != rados_inst_before:
                        break
                except CommandFailedError:
                    pass

    def get_mirror_daemon_log_path(self):
        pid = self.get_mirror_daemon_pid()
        cluster = self.mount_a.cluster_name
        candidates = [
            f'/var/log/ceph/{cluster}-client.mirror.{pid}.log',
            f'/var/log/ceph/ceph-client.mirror.{pid}.log',
        ]
        for path in candidates:
            p = self.mount_a.run_shell(['test', '-f', path], check_status=False)
            if p.returncode == 0:
                return path
        self.fail(f'cephfs-mirror log for pid {pid} not found')

    def assert_mirror_log_lacks_pattern(self, pattern):
        log_path = self.get_mirror_daemon_log_path()
        p = self.mount_a.run_shell(
            ['grep', '-qE', pattern, log_path], check_status=False)
        if p.returncode == 0:
            self.fail(f'found unexpected pattern {pattern!r} in cephfs-mirror log')
        # grep exits 1 when the pattern is not found, which is what we want.
        self.assertEqual(
            p.returncode, 1,
            f'failed to search cephfs-mirror log {log_path}')

    def wait_for_mirror_daemon_recovery(self, fs_name, fs_id, dir_name, peer_uuid):
        # A new rados_inst alone does not mean mirroring is ready: wait until the
        # peer is configured, the snap dir is registered, and asok reports it.
        with safe_while(sleep=2, tries=60,
                        action='wait for mirror daemon recovery') as proceed:
            while proceed():
                if not self.get_mirror_rados_addr(fs_name, fs_id):
                    continue
                try:
                    mirror_res = self.mirror_daemon_command(
                        f'mirror status for fs: {fs_name}',
                        'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
                except CommandFailedError:
                    continue
                if peer_uuid not in mirror_res.get('peers', {}):
                    continue
                if mirror_res.get('snap_dirs', {}).get('dir_count', 0) < 1:
                    continue
                try:
                    peer_res = self.peer_status(fs_name, fs_id, peer_uuid)
                    self.peer_dir_status(peer_res, dir_name, peer_uuid)
                except RETRY_EXCEPTIONS:
                    continue
                return

    @retry_assert(timeout=120, interval=1)
    def check_mgr_and_asok_session_counters_zero(self, fs_name, fs_id, dir_name,
                                                 peer_uuid):
        mgr_stat = self.dir_status_from_mgr(fs_name, dir_name, peer_uuid)
        asok_stat = self.dir_status_from_asok(fs_name, fs_id, dir_name, peer_uuid)
        self.assertEqual(mgr_stat['state'], 'idle')
        self.assertEqual(asok_stat['state'], 'idle')
        for key in ('snaps_synced', 'snaps_deleted', 'snaps_renamed'):
            self.assertEqual(mgr_stat.get(key), 0, msg=f'mgr {key}')
            self.assertEqual(asok_stat.get(key), 0, msg=f'asok {key}')
        self.assertEqual(mgr_stat['last_synced_snap']['name'],
                         asok_stat['last_synced_snap']['name'])

    @retry_assert(timeout=90, interval=5)
    def check_mgr_dir_stat_stale(self, fs_name, dir_name, peer_uuid):
        mgr_stat = self.dir_status_from_mgr(fs_name, dir_name, peer_uuid)
        self.assertEqual(mgr_stat['state'], 'stale',
                         msg=f'unexpected mgr stat: {mgr_stat}')
        self.assertNotIn('current_syncing_snap', mgr_stat)

    @retry_assert(timeout=120, interval=1)
    def check_peer_syncing_progress_metrics(self, fs_name, fs_id, peer_spec, dir_name,
                                            snap_name, sync_mode=None):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        try:
            dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
            self.assertEqual(dir_stat['state'], 'syncing')
            snap = dir_stat['current_syncing_snap']
            self.assertEqual(snap['name'], snap_name)
            self.assert_syncing_snap_metrics(snap, sync_mode=sync_mode)
            if 'datasync_queue_wait' in snap:
                self.assertIn(snap['datasync_queue_wait']['state'],
                              ('waiting', 'completed'))
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=120, interval=1)
    def check_directory_perf_syncing(self, fs_name, fs_id, dir_path, peer_spec,
                                     sync_mode=None):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'counter dump for fs: {fs_name}',
                                         'counter', 'dump')
        try:
            entry = self.directory_perf_entry(res, dir_path, peer_uuid)
            self.assertIsNotNone(entry)
            counters = entry['counters']
            self.assertEqual(counters['dir_state'], 1)
            self.assertGreater(counters['current_snap_id'], 0)
            if sync_mode == 'full':
                self.assertEqual(counters['current_sync_mode'], 0)
            elif sync_mode == 'delta':
                self.assertEqual(counters['current_sync_mode'], 1)
            self.assertIn(counters['crawl_state'], (1, 2))
            self.assertGreater(counters['current_total_files'], 0)
            if counters['current_total_bytes'] > 0:
                self.assertLessEqual(counters['current_sync_bytes_percent'], 10000)
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=60, interval=3)
    def check_peer_status_empty(self, fs_name, fs_id, peer_spec):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        try:
            self.assertFalse(res.get('metrics'))
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=600, interval=10)
    def check_peer_status(self, fs_name, fs_id, peer_spec, dir_name, expected_snap_name,
                          expected_snap_count):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        try:
            dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
            self.assertTrue(dir_stat['last_synced_snap']['name'] == expected_snap_name)
            self.assertTrue(dir_stat['snaps_synced'] == expected_snap_count)
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=1800, interval=10)
    def check_peer_status_after_sigkill_recovery(self, fs_name, fs_id, peer_spec,
                                                 dir_name, expected_snap_name,
                                                 expected_snap_count):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        try:
            dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
            self.assertEqual(dir_stat['state'], 'idle')
            self.assertEqual(dir_stat['last_synced_snap']['name'], expected_snap_name)
            self.assertEqual(dir_stat['snaps_synced'], expected_snap_count)
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=60, interval=5)
    def check_peer_status_idle(self, fs_name, fs_id, peer_spec, dir_name, expected_snap_name,
                               expected_snap_count):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        try:
            dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
            self.assertTrue('idle' == dir_stat['state'])
            self.assertTrue(expected_snap_name == dir_stat['last_synced_snap']['name'])
            self.assertTrue(expected_snap_count == dir_stat['snaps_synced'])
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=60, interval=2)
    def check_peer_status_deleted_snap(self, fs_name, fs_id, peer_spec, dir_name,
                                      expected_delete_count):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        try:
            dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
            self.assertTrue(dir_stat['snaps_deleted'] == expected_delete_count)
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=60, interval=2)
    def check_peer_status_renamed_snap(self, fs_name, fs_id, peer_spec, dir_name,
                                       expected_rename_count):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        try:
            dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
            self.assertTrue(dir_stat['snaps_renamed'] == expected_rename_count)
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=60, interval=1)
    def check_peer_snap_in_progress(self, fs_name, fs_id,
                                    peer_spec, dir_name, snap_name):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = None
        try:
            res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                             'fs', 'mirror', 'peer', 'status',
                                             f'{fs_name}@{fs_id}', peer_uuid)

            dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
            self.assertTrue('syncing' == dir_stat['state'])
            self.assertTrue(dir_stat['current_syncing_snap']['name'] == snap_name)
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

    @retry_assert(timeout=120, interval=1)
    def stop_daemon_when_peer_snap_in_progress(self, fs_name, fs_id,
                                               peer_spec, dir_name, snap_name):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        try:
            dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
            if dir_stat.get('last_synced_snap', {}).get('name') == snap_name:
                raise RuntimeError(
                    f'snapshot {snap_name!r} synced before caps could be restricted')
            self.assertTrue('syncing' == dir_stat['state'])
            self.assertTrue(dir_stat['current_syncing_snap']['name'] == snap_name)
        except RETRY_EXCEPTIONS as e:
            e.res = res
            raise

        log.debug('peer syncing %s, stopping mirror daemon', snap_name)
        self.stop_mirror_daemon()

    def verify_snapshot(self, dir_name, snap_name):
        snap_list = self.mount_b.ls(path=f'{dir_name}/.snap')
        self.assertTrue(snap_name in snap_list)

        source_res = self.mount_a.dir_checksum(path=f'{dir_name}/.snap/{snap_name}',
                                               follow_symlinks=True)
        log.debug(f'source snapshot checksum {snap_name} {source_res}')

        dest_res = self.mount_b.dir_checksum(path=f'{dir_name}/.snap/{snap_name}',
                                             follow_symlinks=True)
        log.debug(f'destination snapshot checksum {snap_name} {dest_res}')
        self.assertTrue(source_res == dest_res)

    def mirror_dirmap(self, fs_name, dir_name):
        return json.loads(self.get_ceph_cmd_stdout(
            'fs', 'snapshot', 'mirror', 'dirmap', fs_name, dir_name))

    @retry_assert(timeout=60, interval=5)
    def assert_snapshot_not_synced(self, dir_name, snap_name):
        """Assert a snapshot on the primary has not appeared on the secondary."""
        try:
            snap_list = self.mount_b.ls(path=f'{dir_name}/.snap')
        except CommandFailedError:
            return
        self.assertNotIn(snap_name, snap_list)

    @retry_assert(timeout=150, interval=5)
    def verify_failed_directory(self, fs_name, fs_id, peer_spec, dir_name):
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{fs_name}@{fs_id}', peer_uuid)
        self.assertTrue('failed' == self.peer_dir_status(res, dir_name, peer_uuid)['state'])

    def get_peer_uuid(self, peer_spec):
        status = self.fs.status()
        fs_map = status.get_fsmap_byname(self.primary_fs_name)
        peers = fs_map['mirror_info']['peers']
        for peer_uuid, mirror_info in peers.items():
            client_name = mirror_info['remote']['client_name']
            cluster_name = mirror_info['remote']['cluster_name']
            remote_peer_spec = f'{client_name}@{cluster_name}'
            if peer_spec == remote_peer_spec:
                return peer_uuid
        return None

    def sync_stat_omap_key(self, fs_name, peer_uuid, dir_path):
        dir_rel = dir_path.lstrip('/')
        return f'sync_stat/{fs_name}/{peer_uuid}/{dir_rel}'

    def list_sync_stat_omap_keys(self, fs_name, peer_uuid=None):
        p = self.mount_a.client_remote.run(
            args=['rados', '-p', self.fs.metadata_pool_name,
                  'listomapvals', 'cephfs_mirror'],
            stdout=StringIO(), stderr=StringIO(), timeout=30,
            check_status=True, label='list sync stat omap keys')
        p.wait()
        prefix = f'sync_stat/{fs_name}/'
        if peer_uuid:
            prefix = f'{prefix}{peer_uuid}/'
        keys = []
        for line in p.stdout.getvalue().splitlines():
            stripped = line.strip()
            if stripped.startswith(prefix):
                keys.append(stripped)
        return keys

    @retry_assert(timeout=60, interval=2)
    def wait_sync_stat_omap_key(self, fs_name, peer_uuid, dir_path):
        expected = self.sync_stat_omap_key(fs_name, peer_uuid, dir_path)
        keys = self.list_sync_stat_omap_keys(fs_name, peer_uuid)
        self.assertIn(expected, keys, msg=f'expected omap key {expected}, got {keys}')

    @retry_assert(timeout=60, interval=2)
    def assert_sync_stat_omap_keys_removed(self, fs_name, peer_uuid=None):
        keys = self.list_sync_stat_omap_keys(fs_name, peer_uuid)
        self.assertEqual(keys, [], msg=f'stale sync stat omap keys: {keys}')

    def setup_sync_stat_omap(self, dir_name='sync_stat_omap_dir'):
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 10, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')
        snap_name = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap_name, 1)
        peer_uuid = self.get_peer_uuid(peer_spec)
        self.wait_sync_stat_omap_key(
            self.primary_fs_name, peer_uuid, f'/{dir_name}')
        return peer_spec, peer_uuid, f'/{dir_name}'

    def get_daemon_admin_socket(self):
        """overloaded by teuthology override (fs/mirror/clients/mirror.yaml)"""
        return "/var/run/ceph/cephfs-mirror.asok"

    def get_mirror_daemon_pid(self):
        """pid file overloaded in fs/mirror/clients/mirror.yaml"""
        return self.mount_a.run_shell(['cat', '/var/run/ceph/cephfs-mirror.pid']).stdout.getvalue().strip()

    def get_mirror_rados_addr(self, fs_name, fs_id):
        """return the rados addr used by cephfs-mirror instance"""
        res = self.mirror_daemon_command(f'mirror status for fs: {fs_name}',
                                         'fs', 'mirror', 'status', f'{fs_name}@{fs_id}')
        if 'rados_inst' in res:
            return res['rados_inst']

    def mirror_daemon_command(self, cmd_label, *args):
        asok_path = self.get_daemon_admin_socket()
        try:
            # use mount_a's remote to execute command
            p = self.mount_a.client_remote.run(args=
                     ['ceph', '--admin-daemon', asok_path] + list(args),
                     stdout=StringIO(), stderr=StringIO(), timeout=30,
                     check_status=True, label=cmd_label)
            p.wait()
        except CommandFailedError as ce:
            log.warn(f'mirror daemon command with label "{cmd_label}" failed: {ce}')
            raise
        res = p.stdout.getvalue().strip()
        log.debug(f'command returned={res}')
        return json.loads(res)

    def get_mirror_daemon_status(self):
        daemon_status = json.loads(self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "daemon", "status"))
        log.debug(f'daemon_status: {daemon_status}')
        # running a single mirror daemon is supported
        status = daemon_status[0]
        log.debug(f'status: {status}')
        return status

    def checkpoint_list(self, fs_name, dir_path):
        return json.loads(self.get_ceph_cmd_stdout(
            "fs", "snapshot", "mirror", "checkpoint", "ls",
            fs_name, dir_path))

    def checkpoint_add(self, fs_name, dir_path, snap_name):
        out = json.loads(self.get_ceph_cmd_stdout(
            "fs", "snapshot", "mirror", "checkpoint", "add",
            fs_name, dir_path, snap_name))
        self.assertEqual(out['status'], 'success')
        return out

    def checkpoint_remove(self, fs_name, dir_path, snap_name):
        out = json.loads(self.get_ceph_cmd_stdout(
            "fs", "snapshot", "mirror", "checkpoint", "remove",
            fs_name, dir_path, snap_name))
        self.assertEqual(out['status'], 'success')
        return out

    def checkpoint_now(self, fs_name, dir_path):
        out = json.loads(self.get_ceph_cmd_stdout(
            "fs", "snapshot", "mirror", "checkpoint", "now",
            fs_name, dir_path))
        self.assertEqual(out['status'], 'success')
        return out

    @staticmethod
    def find_checkpoint(checkpoints, snap_name):
        for cp in checkpoints:
            if cp['snap_name'] == snap_name:
                return cp
        return None

    def assert_checkpoint_listed(self, fs_name, dir_path, snap_name):
        res = self.checkpoint_list(fs_name, dir_path)
        cp = self.find_checkpoint(res['checkpoints'], snap_name)
        self.assertIsNotNone(cp, f'checkpoint {snap_name} should be listed')

    def assert_checkpoint_not_listed(self, fs_name, dir_path, snap_name):
        res = self.checkpoint_list(fs_name, dir_path)
        cp = self.find_checkpoint(res['checkpoints'], snap_name)
        self.assertIsNone(cp, f'checkpoint {snap_name} should not be listed')

    def start_mirror_daemon(self):
        self.mount_a.run_shell_payload(
            'nohup cephfs-mirror --id mirror </dev/null >/dev/null 2>&1 &')

        @retry_assert(timeout=60, interval=2)
        def wait_ready():
            res = self.mirror_daemon_command(
                f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
            self.assertIn(TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_FS, res)

        wait_ready()

    def stop_mirror_daemon(self, wait=5):
        pid = self.get_mirror_daemon_pid()
        log.debug(f'stopping cephfs-mirror (pid={pid})')
        self.mount_a.run_shell_payload(f'kill -TERM {pid} || true')
        time.sleep(wait)

    def restart_mirroring_module(self, wait=10):
        log.debug('restarting mirroring mgr module')
        self.run_ceph_cmd("mgr", "module", "disable", self.MODULE_NAME)
        time.sleep(2)
        self.run_ceph_cmd("mgr", "module", "enable", self.MODULE_NAME)
        time.sleep(wait)

    def _setup_mirrored_directory(self, dir_path, peer_spec=None, mount_b=False):
        """Enable mirroring and track a directory; optionally mount backup FS and add peer."""
        if mount_b:
            self.setup_mount_b(mds_perm='rw')
        self.mount_a.run_shell(["mkdir", "-p", dir_path.lstrip('/')])
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, dir_path)
        if peer_spec:
            self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                          self.secondary_fs_name)

    def _add_checkpoint_snapshot(self, dir_path, snap_name, verify_listed=False):
        """Create a snapshot and add a checkpoint on it."""
        self.mount_a.run_shell(["mkdir", f"{dir_path.lstrip('/')}/.snap/{snap_name}"])
        self.checkpoint_add(self.primary_fs_name, dir_path, snap_name)
        if verify_listed:
            self.assert_checkpoint_listed(self.primary_fs_name, dir_path, snap_name)

    def _setup_checkpoint_dir(self, dir_path, snap_name, peer_spec=None, mount_b=True):
        """Create a tracked directory with a checkpointed snapshot."""
        self._setup_mirrored_directory(dir_path, peer_spec=peer_spec, mount_b=mount_b)
        self._add_checkpoint_snapshot(dir_path, snap_name, verify_listed=True)

    def _teardown_mirroring(self, dir_path, peer_spec=None):
        """Untrack directory, remove peer, and disable mirroring on the filesystem."""
        self.remove_directory(self.primary_fs_name, self.primary_fs_id, dir_path)
        if peer_spec:
            self.peer_remove(self.primary_fs_name, self.primary_fs_id, peer_spec)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    @retry_assert(timeout=600, interval=10)
    def check_checkpoint_status(self, fs_name, dir_path, snap_name, expected_status):
        res = self.checkpoint_list(fs_name, dir_path)
        cp = self.find_checkpoint(res['checkpoints'], snap_name)
        if cp is None or cp['status'] != expected_status:
            raise AssertionError(
                f'checkpoint {snap_name}: expected status {expected_status}, '
                f'got {None if cp is None else cp["status"]!r}')

    def check_checkpoint_statuses(self, fs_name, dir_path, snap_names, expected_status):
        for snap_name in snap_names:
            self.check_checkpoint_status(fs_name, dir_path, snap_name, expected_status)

    @retry_assert(timeout=300, interval=5)
    def check_checkpoint_list_snap_names(self, fs_name, dir_path, expected_names):
        res = self.checkpoint_list(fs_name, dir_path)
        names = [cp['snap_name'] for cp in res['checkpoints']]
        self.assertEqual(sorted(names), sorted(expected_names),
                         f'expected checkpoints {expected_names}, got {names}')

    def setup_mount_b(self, mds_perm):
        log.debug('reconfigure client auth caps')
        self.get_ceph_cmd_result(
            'auth', 'caps', f"client.{self.mount_b.client_id}",
            'mds', f'allow {mds_perm}',
            'mon', 'allow r',
            'osd', f"allow rw pool={self.backup_fs.get_data_pool_name()}")
        self.mount_b.umount_wait()
        log.debug(f'mounting filesystem {self.secondary_fs_name}')
        self.mount_b.mount_wait(cephfs_name=self.secondary_fs_name)

    def _restrict_mirror_remote_caps(self):
        """Restrict mirror remote client OSD write to force snapshot sync failure.

        The remote mirrored directory must already exist (created while the
        client still has OSD write).  OSD read-only blocks file data transfer
        during snapshot sync, where checkpoint_sync_failed() is recorded.
        """
        self.get_ceph_cmd_result(
            'auth', 'caps', 'client.mirror_remote',
            'mds', 'allow rwps',
            'mon', 'allow r',
            'osd', "allow r tag cephfs *=*",
            'mgr', 'allow r')

    def _restore_mirror_remote_caps(self):
        """Restore mirror remote client caps used by the mirror test suite."""
        self.get_ceph_cmd_result(
            'auth', 'caps', 'client.mirror_remote',
            'mds', 'allow rwps',
            'mon', 'allow r',
            'osd', "allow rw tag cephfs *=*",
            'mgr', 'allow r')

    def test_basic_mirror_commands(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mirror_peer_commands(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)

        # add peer
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)
        # remove peer
        self.peer_remove(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph")

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mirror_disable_with_peer(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)

        # add peer
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_matching_peer(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)

        try:
            self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", check_perf_counter=False)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError('invalid errno when adding a matching remote peer')
        else:
            raise RuntimeError('adding a peer matching local spec should fail')

        # verify via asok -- nothing should get added
        res = self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                         'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
        self.assertTrue(res['peers'] == {})

        # and explicitly specifying the spec (via filesystem name) should fail too
        try:
            self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.primary_fs_name, check_perf_counter=False)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError('invalid errno when adding a matching remote peer')
        else:
            raise RuntimeError('adding a peer matching local spec should fail')

        # verify via asok -- nothing should get added
        res = self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                         'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
        self.assertTrue(res['peers'] == {})

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mirror_peer_add_existing(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)

        # add peer
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # adding the same peer should be idempotent
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name, check_perf_counter=False)

        # remove peer
        self.peer_remove(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph")

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_peer_commands_with_mirroring_disabled(self):
        # try adding peer when mirroring is not enabled
        try:
            self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name, check_perf_counter=False)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError(-errno.EINVAL, 'incorrect error code when adding a peer')
        else:
            raise RuntimeError(-errno.EINVAL, 'expected peer_add to fail')

        # try removing peer
        try:
            self.run_ceph_cmd("fs", "snapshot", "mirror", "peer_remove", self.primary_fs_name, 'dummy-uuid')
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError(-errno.EINVAL, 'incorrect error code when removing a peer')
        else:
            raise RuntimeError(-errno.EINVAL, 'expected peer_remove to fail')

    def test_add_directory_with_mirroring_disabled(self):
        # try adding a directory when mirroring is not enabled
        try:
            self.add_directory(self.primary_fs_name, self.primary_fs_id, "/d1", check_perf_counter=False)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError(-errno.EINVAL, 'incorrect error code when adding a directory')
        else:
            raise RuntimeError(-errno.EINVAL, 'expected directory add to fail')

    def test_directory_commands(self):
        self.mount_a.run_shell(["mkdir", "d1"])
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        try:
            self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1', check_perf_counter=False)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EEXIST:
                raise RuntimeError(-errno.EINVAL, 'incorrect error code when re-adding a directory')
        else:
            raise RuntimeError(-errno.EINVAL, 'expected directory add to fail')
        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        try:
            self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        except CommandFailedError as ce:
            if ce.exitstatus not in (errno.ENOENT, errno.EINVAL):
                raise RuntimeError(-errno.EINVAL, 'incorrect error code when re-deleting a directory')
        else:
            raise RuntimeError(-errno.EINVAL, 'expected directory removal to fail')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.mount_a.run_shell(["rmdir", "d1"])

    def test_directory_command_ls(self):
        dir1 = 'dls1'
        dir2 = 'dls2'
        self.mount_a.run_shell(["mkdir", dir1])
        self.mount_a.run_shell(["mkdir", dir2])
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        try:
            self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir1}')
            self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir2}')
            time.sleep(10)
            dirs_list = json.loads(self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "ls", self.primary_fs_name))
            # verify via asok
            res = self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                             'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
            dir_count = res['snap_dirs']['dir_count']
            self.assertTrue(len(dirs_list) == dir_count and f'/{dir1}' in dirs_list and f'/{dir2}' in dirs_list)
        except CommandFailedError:
            raise RuntimeError('Error listing directories')
        except AssertionError:
            raise RuntimeError('Wrong number of directories listed')
        finally:
            self.remove_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir1}')
            self.remove_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir2}')

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.mount_a.run_shell(["rmdir", dir1])
        self.mount_a.run_shell(["rmdir",  dir2])

    def test_checkpoint_cli_add_list_remove_now(self):
        """Test mgr checkpoint add/list/remove/now on snapshot metadata."""
        dir_path = '/cp_cli'
        snap0 = 'snap0'
        snap1 = 'snap1'

        self._setup_mirrored_directory(dir_path)
        self._add_checkpoint_snapshot(dir_path, snap0)

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(res['dir_root'], dir_path)
        cp = self.find_checkpoint(res['checkpoints'], snap0)
        self.assertIsNotNone(cp)
        self.assertEqual(cp['status'], 'created')
        self.assertTrue(cp['created_at'])
        self.assertTrue(cp['updated_at'])

        self.mount_a.run_shell(["mkdir", f"{dir_path.lstrip('/')}/.snap/{snap1}"])
        out = self.checkpoint_now(self.primary_fs_name, dir_path)
        self.assertEqual(out['snap_name'], snap1)

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), 2)

        self.checkpoint_remove(self.primary_fs_name, dir_path, snap0)
        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), 1)
        self.assertEqual(res['checkpoints'][0]['snap_name'], snap1)

        self.checkpoint_remove(self.primary_fs_name, dir_path, snap1)
        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(res['checkpoints'], [])

        self._teardown_mirroring(dir_path)

    def test_checkpoint_cli_errors(self):
        """Test checkpoint CLI validation errors."""
        dir_path = '/cp_err'
        tracked = '/cp_err/tracked'
        snap = 'snap0'

        self._setup_mirrored_directory(tracked)
        self.mount_a.run_shell(["mkdir", f"{tracked.lstrip('/')}/.snap/{snap}"])

        try:
            self.checkpoint_add(self.primary_fs_name, dir_path, snap)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.ENOENT:
                raise RuntimeError(
                    f'expected ENOENT for untracked directory, got {ce.exitstatus}')
        else:
            raise RuntimeError('expected checkpoint add to fail for untracked directory')

        try:
            self.checkpoint_remove(self.primary_fs_name, tracked, snap)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.ENOENT:
                raise RuntimeError(
                    f'expected ENOENT when removing non-checkpoint snap, got {ce.exitstatus}')
        else:
            raise RuntimeError('expected checkpoint remove to fail')

        self.checkpoint_add(self.primary_fs_name, tracked, snap)
        try:
            self.checkpoint_add(self.primary_fs_name, tracked, snap)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EEXIST:
                raise RuntimeError(
                    f'expected EEXIST when re-adding checkpoint, got {ce.exitstatus}')
        else:
            raise RuntimeError('expected checkpoint add to fail for duplicate')
        self.checkpoint_remove(self.primary_fs_name, tracked, snap)

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, tracked)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        try:
            self.checkpoint_list(self.primary_fs_name, tracked)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError(
                    f'expected EINVAL with mirroring disabled, got {ce.exitstatus}')
        else:
            raise RuntimeError('expected checkpoint list to fail')

    def test_checkpoint_sync_status_reaches_complete(self):
        """Test mirror daemon updates checkpoint status after snapshot sync."""
        dir_path = '/cp_sync'
        snap_name = 'snap0'
        peer_spec = "client.mirror_remote@ceph"

        self._setup_mirrored_directory(dir_path, mount_b=True)
        self._add_checkpoint_snapshot(dir_path, snap_name)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'created')

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        cp = self.find_checkpoint(res['checkpoints'], snap_name)
        created_at = cp['created_at']
        updated_at = cp['updated_at']

        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, snap_name, 1)
        self.verify_snapshot(dir_path.lstrip('/'), snap_name)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'complete')

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        cp = self.find_checkpoint(res['checkpoints'], snap_name)
        self.assertEqual(cp['created_at'], created_at)
        self.assertTrue(cp['updated_at'])
        self.assertNotEqual(cp['updated_at'], updated_at)

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_deleted_snapshot_not_listed(self):
        """Deleted checkpointed snapshots must not appear in checkpoint ls."""
        dir_path = '/cp_del'
        snap_name = 'snap0'

        self._setup_mirrored_directory(dir_path)
        self._add_checkpoint_snapshot(dir_path, snap_name)

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), 1)

        self.mount_a.run_shell(["rmdir", f"{dir_path.lstrip('/')}/.snap/{snap_name}"])
        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(res['checkpoints'], [])

        self._teardown_mirroring(dir_path)

    def test_checkpoint_renamed_snapshot_shows_new_name(self):
        """Renamed checkpointed snapshots must appear under the new name in ls."""
        dir_path = '/cp_rename'
        old_name = 'snap0'
        new_name = 'snap1'

        self._setup_mirrored_directory(dir_path)
        self._add_checkpoint_snapshot(dir_path, old_name)

        self.mount_a.run_shell([
            "mv",
            f"{dir_path.lstrip('/')}/.snap/{old_name}",
            f"{dir_path.lstrip('/')}/.snap/{new_name}",
        ])

        self.assert_checkpoint_not_listed(self.primary_fs_name, dir_path, old_name)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, new_name, 'created')

        self._teardown_mirroring(dir_path)

    def test_checkpoint_add_after_rename_allows_same_snap_name(self):
        """A new snapshot can reuse a name after the checkpointed one is renamed."""
        dir_path = '/cp_reuse_name'
        old_name = 'snap0'
        new_name = 'snap1'

        self._setup_mirrored_directory(dir_path)
        self._add_checkpoint_snapshot(dir_path, old_name)

        self.mount_a.run_shell([
            "mv",
            f"{dir_path.lstrip('/')}/.snap/{old_name}",
            f"{dir_path.lstrip('/')}/.snap/{new_name}",
        ])
        self.mount_a.run_shell(["mkdir", f"{dir_path.lstrip('/')}/.snap/{old_name}"])
        self.checkpoint_add(self.primary_fs_name, dir_path, old_name)

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), 2)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, old_name, 'created')
        self.check_checkpoint_status(self.primary_fs_name, dir_path, new_name, 'created')

        self._teardown_mirroring(dir_path)

    def test_checkpoint_persisted_across_mirror_daemon_restart(self):
        """Checkpoints survive mirror daemon restart and reach complete after sync."""
        dir_path = '/cp_mirror_restart'
        snap_name = 'snap0'
        peer_spec = "client.mirror_remote@ceph"

        self._setup_checkpoint_dir(dir_path, snap_name)
        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), 1)

        self.stop_mirror_daemon()
        self.start_mirror_daemon()

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), 1)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'created')

        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, snap_name, 1)
        self.verify_snapshot(dir_path.lstrip('/'), snap_name)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'complete')

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_persisted_across_mgr_module_restart(self):
        """Checkpoints survive mirroring mgr module restart and reach complete after sync."""
        dir_path = '/cp_mgr_restart'
        snap_name = 'snap0'
        peer_spec = "client.mirror_remote@ceph"

        self._setup_checkpoint_dir(dir_path, snap_name)
        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), 1)

        self.restart_mirroring_module()

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), 1)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'created')

        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, snap_name, 1)
        self.verify_snapshot(dir_path.lstrip('/'), snap_name)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'complete')

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_add_on_already_synced_snapshot_is_complete(self):
        """Checkpoint added after sync should be marked complete by the daemon."""
        dir_path = '/cp_already_synced'
        snap_name = 'snap0'
        peer_spec = "client.mirror_remote@ceph"

        self._setup_mirrored_directory(dir_path, peer_spec=peer_spec, mount_b=True)
        self.mount_a.run_shell(["mkdir", f"{dir_path.lstrip('/')}/.snap/{snap_name}"])

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, snap_name, 1)
        self.verify_snapshot(dir_path.lstrip('/'), snap_name)

        self.checkpoint_add(self.primary_fs_name, dir_path, snap_name)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'complete')

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_on_synced_snaps_complete_after_daemon_restart(self):
        """Checkpoints added on synced snaps while daemon is down reach complete after restart."""
        dir_path = '/cp_daemon_down'
        snap_names = [f'snap{i}' for i in range(5)]
        checkpoint_snaps = ['snap0', 'snap2', 'snap4']
        peer_spec = "client.mirror_remote@ceph"

        self._setup_mirrored_directory(dir_path, peer_spec=peer_spec, mount_b=True)

        for snap_name in snap_names:
            self.mount_a.run_shell(["mkdir", f"{dir_path.lstrip('/')}/.snap/{snap_name}"])

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, snap_names[-1], len(snap_names))
        self.verify_snapshot(dir_path.lstrip('/'), snap_names[-1])

        self.stop_mirror_daemon()
        for snap_name in checkpoint_snaps:
            self.checkpoint_add(self.primary_fs_name, dir_path, snap_name)
        self.check_checkpoint_statuses(
            self.primary_fs_name, dir_path, checkpoint_snaps, 'created')

        self.start_mirror_daemon()
        self.check_checkpoint_statuses(
            self.primary_fs_name, dir_path, checkpoint_snaps, 'complete')

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_auto_prune_old_complete(self):
        """Old COMPLETE checkpoints are pruned down to keep_count on initialize.

        Sync more than keep_count COMPLETE checkpoints first (prune does not run
        on the sync path). Restarting the mirror daemon re-acquires the directory
        and runs initialize_checkpoints(), which prunes the oldest already-COMPLETE
        checkpoints. Snapshots themselves must remain.

        Also verifies that updating cephfs_mirror_checkpoint_keep_count is honored
        by the daemon (override below; restored via addCleanup).
        """
        keep_count = 3
        dir_path = '/cp_prune'
        dir_name = dir_path.lstrip('/')
        peer_spec = "client.mirror_remote@ceph"
        snap_names = [f'snap{i}' for i in range(keep_count + 2)]
        expected_kept = snap_names[-keep_count:]
        expected_pruned = snap_names[:-keep_count]

        # Override keep_count so this test also covers config update pickup
        self.config_set('client.mirror', 'cephfs_mirror_checkpoint_keep_count',
                        keep_count)
        self.addCleanup(self.config_rm, 'client.mirror',
                        'cephfs_mirror_checkpoint_keep_count')

        self._setup_mirrored_directory(dir_path, peer_spec=peer_spec, mount_b=True)

        for snap_name in snap_names:
            self._add_checkpoint_snapshot(dir_path, snap_name)

        # Wait until all snapshots have been synced.  Do not assert all
        # checkpoints are COMPLETE or count them before the restart: each
        # checkpoint_add sends an acquire notification that can trigger
        # initialize_checkpoints() and prune older already-COMPLETE entries
        # before the loop finishes.
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, snap_names[-1], len(snap_names))

        # Re-acquire directories so initialize_checkpoints() prunes already-COMPLETE
        self.restart_mirror_daemon()

        self.check_checkpoint_list_snap_names(
            self.primary_fs_name, dir_path, expected_kept)
        self.check_checkpoint_statuses(
            self.primary_fs_name, dir_path, expected_kept, 'complete')
        for snap_name in expected_pruned:
            self.assert_checkpoint_not_listed(
                self.primary_fs_name, dir_path, snap_name)

        # Prune removes checkpoint metadata only; snapshots remain
        snap_list = self.mount_a.ls(path=f'{dir_name}/.snap')
        for snap_name in snap_names:
            self.assertIn(snap_name, snap_list)

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_auto_prune_on_checkpoint_add(self):
        """checkpoint add triggers initialize_checkpoints() and prunes old COMPLETE.

        After more than keep_count COMPLETE checkpoints exist, adding a
        checkpoint on a newly synced snapshot sends an acquire notify. The new
        checkpoint is marked COMPLETE in that pass (so it is not pruned), while
        older already-COMPLETE checkpoints are removed down to keep_count.
        keep_count is set to 3.
        """
        keep_count = 3
        dir_path = '/cp_prune_add'
        dir_name = dir_path.lstrip('/')
        peer_spec = "client.mirror_remote@ceph"
        existing = [f'snap{i}' for i in range(keep_count + 2)]
        new_snap = f'snap{len(existing)}'
        # already-COMPLETE after prune: newest (keep_count - 1), plus the new one
        expected_kept = existing[-(keep_count - 1):] + [new_snap]
        expected_pruned = existing[:-(keep_count - 1)]

        self.config_set('client.mirror', 'cephfs_mirror_checkpoint_keep_count',
                        keep_count)
        self.addCleanup(self.config_rm, 'client.mirror',
                        'cephfs_mirror_checkpoint_keep_count')

        self._setup_mirrored_directory(dir_path, peer_spec=peer_spec, mount_b=True)

        for snap_name in existing:
            self._add_checkpoint_snapshot(dir_path, snap_name)

        # Wait until all existing snapshots have been synced.  Do not assert
        # all existing checkpoints are COMPLETE here: each checkpoint_add
        # sends an acquire notification that can trigger initialize_checkpoints()
        # and prune older already-COMPLETE entries before the loop finishes.
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, existing[-1], len(existing))

        # Sync one more snapshot, then checkpoint it to trigger initialize/prune
        self.mount_a.run_shell(["mkdir", f"{dir_name}/.snap/{new_snap}"])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, new_snap, len(existing) + 1)
        self.checkpoint_add(self.primary_fs_name, dir_path, new_snap)

        self.check_checkpoint_list_snap_names(
            self.primary_fs_name, dir_path, expected_kept)
        self.check_checkpoint_statuses(
            self.primary_fs_name, dir_path, expected_kept, 'complete')
        for snap_name in expected_pruned:
            self.assert_checkpoint_not_listed(
                self.primary_fs_name, dir_path, snap_name)

        snap_list = self.mount_a.ls(path=f'{dir_name}/.snap')
        for snap_name in existing + [new_snap]:
            self.assertIn(snap_name, snap_list)

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_created_and_failed_not_auto_pruned(self):
        """CREATED and FAILED checkpoints stay listed when COMPLETE ones are pruned.

        Auto prune removes only checkpoints that are already COMPLETE. A
        checkpoint whose snapshot has not been synced stays CREATED, and a
        checkpoint whose sync failed stays FAILED. Snapshots themselves remain.
        """
        keep_count = 3
        dir_path = '/cp_prune_non_complete'
        dir_name = dir_path.lstrip('/')
        peer_spec = "client.mirror_remote@ceph"
        complete = [f'snap{i}' for i in range(keep_count + 2)]
        snap_failed = 'snap_failed'
        snap_created = 'snap_created'
        expected_kept_complete = complete[-keep_count:]
        expected_pruned = complete[:-keep_count]
        expected_listed = expected_kept_complete + [snap_failed, snap_created]

        self.config_set('client.mirror', 'cephfs_mirror_checkpoint_keep_count',
                        keep_count)
        self.addCleanup(self.config_rm, 'client.mirror',
                        'cephfs_mirror_checkpoint_keep_count')
        self.addCleanup(self._restore_mirror_remote_caps)

        self._setup_mirrored_directory(dir_path, peer_spec=peer_spec, mount_b=True)

        for snap_name in complete:
            self._add_checkpoint_snapshot(dir_path, snap_name)

        # Wait until all complete snapshots have been synced.  Do not assert
        # all complete checkpoints are COMPLETE here: each checkpoint_add
        # sends an acquire notification that can trigger initialize_checkpoints()
        # and prune older already-COMPLETE entries before the loop finishes.
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, complete[-1], len(complete))

        # Publish read-only remote caps before the daemon stops, so a respawn
        # picks them up. Create snap_failed first: sync walks snapshots in
        # snap-id order and returns on the first failure, leaving snap_created
        # unsynced.
        self._restrict_mirror_remote_caps()
        self.stop_mirror_daemon()
        self.mount_a.write_n_mb(f'{dir_name}/data', 1)
        self.mount_a.run_shell(["mkdir", f"{dir_name}/.snap/{snap_failed}"])
        self.checkpoint_add(self.primary_fs_name, dir_path, snap_failed)
        self.mount_a.run_shell(["mkdir", f"{dir_name}/.snap/{snap_created}"])
        self.checkpoint_add(self.primary_fs_name, dir_path, snap_created)
        self.check_checkpoint_statuses(
            self.primary_fs_name, dir_path, [snap_failed, snap_created], 'created')

        self.start_mirror_daemon()

        self.check_checkpoint_status(
            self.primary_fs_name, dir_path, snap_failed, 'failed')
        self.check_checkpoint_status(
            self.primary_fs_name, dir_path, snap_created, 'created')
        self.check_checkpoint_statuses(
            self.primary_fs_name, dir_path, expected_kept_complete, 'complete')
        self.check_checkpoint_list_snap_names(
            self.primary_fs_name, dir_path, expected_listed)
        for snap_name in expected_pruned:
            self.assert_checkpoint_not_listed(
                self.primary_fs_name, dir_path, snap_name)

        snap_list = self.mount_a.ls(path=f'{dir_name}/.snap')
        for snap_name in complete + [snap_failed, snap_created]:
            self.assertIn(snap_name, snap_list)

        self._restore_mirror_remote_caps()
        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_add_directory_notify_perf_counter(self):
        """Each checkpoint add must notify the mirror daemon via add_directory()."""
        snap_count = 100
        dir_path = '/cp_add_dir_notify'
        dir_name = dir_path.lstrip('/')
        peer_spec = "client.mirror_remote@ceph"

        # Raise keep_count to snap_count so pruning does not interfere: this
        # test creates snap_count checkpoints and asserts all snap_count are
        # listed.  The default keep_count (10) would prune old COMPLETE
        # checkpoints as sync progresses, leaving far fewer than snap_count
        # entries by the time checkpoint_list is called.
        self.config_set('client.mirror', 'cephfs_mirror_checkpoint_keep_count',
                        snap_count)
        self.addCleanup(self.config_rm, 'client.mirror',
                        'cephfs_mirror_checkpoint_keep_count')

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)
        add_dir_baseline = self.get_peer_perf_counters()['add_directory']

        self.mount_a.run_shell(['mkdir', '-p', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, dir_path,
                           check_perf_counter=False)

        for i in range(snap_count):
            self.mount_a.run_shell(['touch', f'{dir_name}/file.{i}'])
            self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap{i}'])
            self.checkpoint_add(self.primary_fs_name, dir_path, f'snap{i}')

        # Expect baseline + 101 add_directory calls: one for the initial
        # mirror add directory and one per checkpoint add (each sends an
        # acquire notify).
        self.wait_peer_add_directory_counter(add_dir_baseline + 1 + snap_count)

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        self.assertEqual(len(res['checkpoints']), snap_count)

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_failed_then_complete(self):
        """Checkpoint is marked failed on sync error and complete after recovery."""
        dir_path = '/cp_failed'
        snap_name = 'snap0'
        peer_spec = "client.mirror_remote@ceph"

        self._setup_mirrored_directory(dir_path, mount_b=True)
        dir_name = dir_path.lstrip('/')
        self.mount_a.create_n_files(f'{dir_name}/file', 10000, sync=True)
        for i in range(20):
            self.mount_a.write_n_mb(os.path.join(dir_name, f'large_file.{i}'), 100)
        self._add_checkpoint_snapshot(dir_path, snap_name)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'created')

        # peer_add needs write access on the remote MDS (setxattr on ceph.mirror.info).
        # Let the daemon create the remote dir with full caps, then stop it as soon as
        # sync starts, restrict OSD write, and start again (checkpoint_sync_failed() path).
        self.run_ceph_cmd("fs", "snapshot", "mirror", "peer_add",
                          self.primary_fs_name, peer_spec, self.secondary_fs_name)
        self.stop_daemon_when_peer_snap_in_progress(self.primary_fs_name, self.primary_fs_id,
                                                    peer_spec, dir_path, snap_name)
        self._restrict_mirror_remote_caps()
        self.start_mirror_daemon()

        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'failed')
        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        cp = self.find_checkpoint(res['checkpoints'], snap_name)
        self.assertIn('error_msg', cp)
        self.assertTrue(cp['error_msg'])

        self._restore_mirror_remote_caps()
        self.restart_mirror_daemon()

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, snap_name, 1)
        self.verify_snapshot(dir_path.lstrip('/'), snap_name)
        self.check_checkpoint_status(self.primary_fs_name, dir_path, snap_name, 'complete')

        res = self.checkpoint_list(self.primary_fs_name, dir_path)
        cp = self.find_checkpoint(res['checkpoints'], snap_name)
        self.assertNotIn('error_msg', cp)

        self._teardown_mirroring(dir_path, peer_spec)

    def test_checkpoint_remove_during_sync(self):
        """Removing a checkpoint during sync must not recreate it on completion.

        The bug only reproduces if the checkpoint is removed while the mirror
        is still syncing that snap: on completion the daemon must not recreate
        checkpoint metadata from a stale client cache. If remove runs after
        sync already finished, the test misses that path.

        Sync can finish before the test observes `syncing` (especially on a
        fast host). Increasing payload alone stays flaky under variable
        teuthology load; if the window is missed, dirty the tree and start
        another checkpointed snap for a fresh chance.

        Once syncing is observed, briefly SIGSTOP (freeze) the mirror daemon
        so sync cannot advance to completion while we remove the checkpoint
        via mgr/MDS (no asok dependency while frozen). SIGCONT then lets sync
        finish so we can assert the checkpoint stays gone. Keep the freeze
        well under InstanceWatcher.INSTANCE_TIMEOUT (30s) to avoid mgr
        blocklisting the daemon.
        """
        dir_path = '/cp_remove_sync'
        peer_spec = "client.mirror_remote@ceph"

        self._setup_mirrored_directory(dir_path, mount_b=True)
        dir_name = dir_path.lstrip('/')
        self.mount_a.create_n_files(f'{dir_name}/file', 10000, sync=True)
        for i in range(20):
            self.mount_a.write_n_mb(os.path.join(dir_name, f'large_file.{i}'), 100)

        # Peer first so each new snap starts syncing immediately (no peer_add
        # sleep between checkpoint create and the syncing poll).
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        self._add_checkpoint_snapshot(dir_path, 'snap0', verify_listed=True)

        next_snap = 1
        max_extra_snaps = 5
        snaps_synced_before_create = None
        caught_snap = None
        expected_synced_count = None
        peer_uuid = self.get_peer_uuid(peer_spec)

        with safe_while(sleep=1, tries=90,
                        action='catch syncing for checkpoint remove') as proceed:
            while proceed():
                dir_stat = self.dir_status_from_asok(
                    self.primary_fs_name, self.primary_fs_id, dir_path,
                    peer_uuid)
                if dir_stat.get('state') == 'syncing':
                    cur = dir_stat['current_syncing_snap']['name']
                    cps = self.checkpoint_list(
                        self.primary_fs_name, dir_path)['checkpoints']
                    if self.find_checkpoint(cps, cur) is not None:
                        caught_snap = cur
                        expected_synced_count = dir_stat.get('snaps_synced', 0) + 1
                        break
                    continue

                snaps_synced = dir_stat.get('snaps_synced', 0)
                # Wait until the last extra snap is no longer queued before
                # creating another or failing the cap.
                if (snaps_synced_before_create is not None and
                        snaps_synced <= snaps_synced_before_create):
                    continue
                if next_snap > max_extra_snaps:
                    self.fail(
                        f'exhausted {max_extra_snaps} extra snaps without '
                        f'catching a syncing window; last state={dir_stat}')

                self.mount_a.create_n_files(
                    f'{dir_name}/extra_{next_snap}', 3000, sync=True)
                for j in range(10):
                    self.mount_a.write_n_mb(
                        os.path.join(dir_name, f'large_file.{next_snap}.{j}'),
                        100)
                snap_name = f'snap{next_snap}'
                self._add_checkpoint_snapshot(
                    dir_path, snap_name, verify_listed=True)
                snaps_synced_before_create = snaps_synced
                next_snap += 1

        # Freeze mid-sync so remove happens while sync is still in progress.
        pid = self.get_mirror_daemon_pid()
        log.debug('SIGSTOP to cephfs-mirror pid %s for checkpoint remove', pid)
        self.mount_a.run_shell(['kill', '-SIGSTOP', pid])
        try:
            # mgr/MDS only — does not need asok while the daemon is frozen.
            self.checkpoint_remove(self.primary_fs_name, dir_path, caught_snap)
            self.assert_checkpoint_not_listed(
                self.primary_fs_name, dir_path, caught_snap)
        finally:
            log.debug('SIGCONT to cephfs-mirror pid %s', pid)
            self.mount_a.run_shell(['kill', '-SIGCONT', pid])

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, dir_path, caught_snap,
                               expected_synced_count)
        self.verify_snapshot(dir_name, caught_snap)

        # Must stay gone after sync completes (no recreate on completion).
        self.assert_checkpoint_not_listed(
            self.primary_fs_name, dir_path, caught_snap)

        self._teardown_mirroring(dir_path, peer_spec)

    def test_add_relative_directory_path(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        try:
            self.add_directory(self.primary_fs_name, self.primary_fs_id, './d1', check_perf_counter=False)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError(-errno.EINVAL, 'incorrect error code when adding a relative path dir')
        else:
            raise RuntimeError(-errno.EINVAL, 'expected directory add to fail')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_add_directory_path_normalization(self):
        self.mount_a.run_shell(["mkdir", "-p", "d1/d2/d3"])
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1/d2/d3')
        def check_add_command_failure(dir_path):
            try:
                self.add_directory(self.primary_fs_name, self.primary_fs_id, dir_path, check_perf_counter=False)
            except CommandFailedError as ce:
                if ce.exitstatus != errno.EEXIST:
                    raise RuntimeError(-errno.EINVAL, 'incorrect error code when re-adding a directory')
            else:
                raise RuntimeError(-errno.EINVAL, 'expected directory add to fail')

        # everything points for /d1/d2/d3
        check_add_command_failure('/d1/d2/././././././d3')
        check_add_command_failure('/d1/d2/././././././d3//////')
        check_add_command_failure('/d1/d2/../d2/././././d3')
        check_add_command_failure('/././././d1/./././d2/./././d3//////')
        check_add_command_failure('/./d1/./d2/./d3/../../../d1/d2/d3')

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.mount_a.run_shell(["rm", "-rf", "d1"])

    def test_add_ancestor_and_child_directory(self):
        self.mount_a.run_shell(["mkdir", "-p", "d1/d2/d3"])
        self.mount_a.run_shell(["mkdir", "-p", "d1/d4"])
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1/d2/')
        def check_add_command_failure(dir_path):
            try:
                self.add_directory(self.primary_fs_name, self.primary_fs_id, dir_path, check_perf_counter=False)
            except CommandFailedError as ce:
                if ce.exitstatus != errno.EINVAL:
                    raise RuntimeError(-errno.EINVAL, 'incorrect error code when adding a directory')
            else:
                raise RuntimeError(-errno.EINVAL, 'expected directory add to fail')

        # cannot add ancestors or a subtree for an existing directory
        check_add_command_failure('/')
        check_add_command_failure('/d1')
        check_add_command_failure('/d1/d2/d3')

        # obviously, one can add a non-ancestor or non-subtree
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1/d4/')

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.mount_a.run_shell(["rm", "-rf", "d1"])

    def test_cephfs_mirror_blocklist(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)

        # add peer
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        res = self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                         'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
        peers_1 = set(res['peers'])

        # fetch rados address for blacklist check
        rados_inst = self.get_mirror_rados_addr(self.primary_fs_name, self.primary_fs_id)
        self.assertTrue(rados_inst)

        # simulate non-responding mirror daemon by sending SIGSTOP
        pid = self.get_mirror_daemon_pid()
        log.debug(f'SIGSTOP to cephfs-mirror pid {pid}')
        self.mount_a.run_shell(['kill', '-SIGSTOP', pid])

        # wait for blocklist timeout -- the manager module would blocklist
        # the mirror daemon
        time.sleep(40)

        # wake up the mirror daemon -- at this point, the daemon should know
        # that it has been blocklisted
        log.debug('SIGCONT to cephfs-mirror')
        self.mount_a.run_shell(['kill', '-SIGCONT', pid])

        # check if the rados addr is blocklisted
        self.assertTrue(self.mds_cluster.is_addr_blocklisted(rados_inst))

        # wait for restart, which is after 30 seconds timeout (cephfs_mirror_restart_mirror_on_blocklist_interval)
        time.sleep(60)

        # get the new rados_inst
        rados_inst_new = ""
        with safe_while(sleep=2, tries=20, action='wait for mirror status rados_inst') as proceed:
            while proceed():
                rados_inst_new = self.get_mirror_rados_addr(self.primary_fs_name, self.primary_fs_id)
                if rados_inst_new:
                    break

        # and we should get a new rados instance
        self.assertTrue(rados_inst != rados_inst_new)

        # along with peers that were added
        res = self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                         'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
        peers_2 = set(res['peers'])
        self.assertTrue(peers_1, peers_2)

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_stats(self):
        self.setup_mount_b(mds_perm='rw')
        # create a bunch of files in a directory to snap
        self.mount_a.run_shell(["mkdir", "d0"])
        for i in range(10):
            self.mount_a.write_n_mb(os.path.join('d0', f'file.{i}'), 100)

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        first = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]

        # take a snapshot
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap0"])

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap0', 1)
        self.verify_snapshot('d0', 'snap0')

        # check perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        second = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(second["counters"]["snaps_synced"], first["counters"]["snaps_synced"])
        self.assertGreater(second["counters"]["last_synced_start"], first["counters"]["last_synced_start"])
        self.assertGreaterEqual(second["counters"]["last_synced_end"], second["counters"]["last_synced_start"])
        # last_synced_* use whole-second timestamps; a sync finishing in the
        # same second reports duration 0. Check consistency, not > 0.
        self.assertEqual(
            second["counters"]["last_synced_duration"],
            second["counters"]["last_synced_end"] -
            second["counters"]["last_synced_start"])
        self.assertEqual(second["counters"]["last_synced_bytes"], 1048576000)  # 10 x 100 MiB
        peer_uuid = self.get_peer_uuid("client.mirror_remote@ceph")
        dir_second = self.get_directory_perf_counters('/d0', peer_uuid)
        self.assertEqual(dir_second['snaps_synced'], second["counters"]["snaps_synced"])

        # some more IO
        for i in range(15):
            self.mount_a.write_n_mb(os.path.join('d0', f'more_file.{i}'), 100)

        # take another snapshot
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap1"])

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap1', 2)
        self.verify_snapshot('d0', 'snap1')

        # check perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        third = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(third["counters"]["snaps_synced"], second["counters"]["snaps_synced"])
        self.assertGreater(third["counters"]["last_synced_start"], second["counters"]["last_synced_end"])
        self.assertGreaterEqual(third["counters"]["last_synced_end"], third["counters"]["last_synced_start"])
        self.assertEqual(
            third["counters"]["last_synced_duration"],
            third["counters"]["last_synced_end"] -
            third["counters"]["last_synced_start"])
        self.assertEqual(third["counters"]["last_synced_bytes"], 1572864000)  # 15 x 100 MiB

        # delete a snapshot
        self.mount_a.run_shell(["rmdir", "d0/.snap/snap0"])

        self.check_peer_status_deleted_snap(self.primary_fs_name, self.primary_fs_id,
                                            "client.mirror_remote@ceph", '/d0', 1)
        snap_list = self.mount_b.ls(path='d0/.snap')
        self.assertTrue('snap0' not in snap_list)

        # check snaps_deleted
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        fourth = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(fourth["counters"]["snaps_deleted"], third["counters"]["snaps_deleted"])
        dir_fourth = self.get_directory_perf_counters('/d0', peer_uuid)
        self.assertGreater(dir_fourth['snaps_deleted'], dir_second['snaps_deleted'])

        # rename a snapshot
        self.mount_a.run_shell(["mv", "d0/.snap/snap1", "d0/.snap/snap2"])

        self.check_peer_status_renamed_snap(self.primary_fs_name, self.primary_fs_id,
                                            "client.mirror_remote@ceph", '/d0', 1)
        snap_list = self.mount_b.ls(path='d0/.snap')
        self.assertTrue('snap1' not in snap_list)
        self.assertTrue('snap2' in snap_list)
        # check snaps_renamed
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        fifth = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(fifth["counters"]["snaps_renamed"], fourth["counters"]["snaps_renamed"])
        dir_fifth = self.get_directory_perf_counters('/d0', peer_uuid)
        self.assertGreater(dir_fifth['snaps_renamed'], dir_fourth['snaps_renamed'])

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_cancel_sync(self):
        self.setup_mount_b(mds_perm='rw')
        # create a bunch of files in a directory to snap
        self.mount_a.run_shell(["mkdir", "d0"])
        for i in range(100):
            filename = f'file.{i}'
            self.mount_a.write_n_mb(os.path.join('d0', filename), 100)

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # take a snapshot
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap0"])

        self.check_peer_snap_in_progress(self.primary_fs_name, self.primary_fs_id,
                                         "client.mirror_remote@ceph", '/d0', 'snap0')

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')

        snap_list = self.mount_b.ls(path='d0/.snap')
        self.assertTrue('snap0' not in snap_list)

        # check sync_failures
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vmirror_peers = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vmirror_peers["counters"]["sync_failures"], 0)

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_restart_sync_on_blocklist(self):
        self.setup_mount_b(mds_perm='rw')
        # create a bunch of files in a directory to snap
        self.mount_a.run_shell(["mkdir", "d0"])
        for i in range(8):
            filename = f'file.{i}'
            self.mount_a.write_n_mb(os.path.join('d0', filename), 1024)

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # fetch rados address for blacklist check
        rados_inst = self.get_mirror_rados_addr(self.primary_fs_name, self.primary_fs_id)

        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]

        # take a snapshot
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap0"])

        self.check_peer_snap_in_progress(self.primary_fs_name, self.primary_fs_id,
                                         "client.mirror_remote@ceph", '/d0', 'snap0')

        # simulate non-responding mirror daemon by sending SIGSTOP
        pid = self.get_mirror_daemon_pid()
        log.debug(f'SIGSTOP to cephfs-mirror pid {pid}')
        self.mount_a.run_shell(['kill', '-SIGSTOP', pid])

        # wait for blocklist timeout -- the manager module would blocklist
        # the mirror daemon
        time.sleep(40)

        # wake up the mirror daemon -- at this point, the daemon should know
        # that it has been blocklisted
        log.debug('SIGCONT to cephfs-mirror')
        self.mount_a.run_shell(['kill', '-SIGCONT', pid])

        # check if the rados addr is blocklisted
        self.assertTrue(self.mds_cluster.is_addr_blocklisted(rados_inst))

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap0', expected_snap_count=1)
        self.verify_snapshot('d0', 'snap0')
        # check snaps_synced
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vafter["counters"]["snaps_synced"], vbefore["counters"]["snaps_synced"])

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_sigkill_during_sync_recovers(self):
        """Mirror recovers after SIGKILL during snapshot sync without EBADF."""
        self.setup_mount_b(mds_perm='rw')
        peer_spec = "client.mirror_remote@ceph"
        dir_name = 'd0'

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        log.debug('writing 10 x 1GB files on primary')
        for i in range(10):
            self.mount_a.write_n_mb(os.path.join(dir_name, f'file.{i}'), 1024)

        snap_name = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])

        self.check_peer_snap_in_progress(
            self.primary_fs_name, self.primary_fs_id, peer_spec,
            f'/{dir_name}', snap_name)

        self.restart_mirror_daemon(sig=signal.SIGKILL)

        peer_uuid = self.get_peer_uuid(peer_spec)
        self.wait_for_mirror_daemon_recovery(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_uuid)

        self.check_peer_status_after_sigkill_recovery(
            self.primary_fs_name, self.primary_fs_id, peer_spec,
            f'/{dir_name}', snap_name, expected_snap_count=1)
        self.verify_snapshot(dir_name, snap_name)

        self.assert_mirror_log_lacks_pattern(r'Bad file descriptor')

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_failed_sync_with_correction(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vfirst = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]

        # add a non-existent directory for synchronization
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')

        # wait for mirror daemon to mark it the directory as failed
        self.verify_failed_directory(self.primary_fs_name, self.primary_fs_id,
                                     "client.mirror_remote@ceph", '/d0')

        # create the directory
        self.mount_a.run_shell(["mkdir", "d0"])
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap0"])

        # wait for correction
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap0', 1)
        # check snaps_synced
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vsecond = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vsecond["counters"]["snaps_synced"], vfirst["counters"]["snaps_synced"])
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_service_daemon_status(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)

        # create a bootstrap token for the peer
        bootstrap_token = self.bootstrap_peer(self.secondary_fs_name, "client.mirror_peer_bootstrap", "site-remote")
        # Decode the token to extract the FSID
        token_str = base64.b64decode(bootstrap_token)
        token_dct = json.loads(token_str.decode('utf-8'))
        expected_remote_fsid = token_dct['fsid']
        expected_remote_mon_host = token_dct['mon_host']

        # import the peer via bootstrap token
        self.import_peer(self.primary_fs_name, bootstrap_token)

        time.sleep(30)
        status = self.get_mirror_daemon_status()

        # assumption for this test: mirroring enabled for a single filesystem w/ single
        # peer

        # we have not added any directories
        peer = status['filesystems'][0]['peers'][0]
        self.assertEqual(status['filesystems'][0]['directory_count'], 0)
        self.assertEqual(peer['stats']['failure_count'], 0)
        self.assertEqual(peer['stats']['recovery_count'], 0)

        remote = peer['remote']
        self.assertEqual(remote['fs_name'], self.secondary_fs_name)
        self.assertEqual(remote['fsid'], expected_remote_fsid)
        self.assertEqual(remote['mon_host'], expected_remote_mon_host)

        # add a non-existent directory for synchronization -- check if its reported
        # in daemon stats
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')

        self.check_mirror_status_after_failure()

        # create the directory, mirror daemon would recover
        self.mount_a.run_shell(["mkdir", "d0"])

        self.check_mirror_status_after_failure_recovery()

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mirroring_init_failure(self):
        """Test mirror daemon init failure"""

        # disable mgr mirroring plugin as it would try to load dir map on
        # on mirroring enabled for a filesystem (an throw up errors in
        # the logs)
        self.disable_mirroring_module()

        # enable mirroring through mon interface -- this should result in the mirror daemon
        # failing to enable mirroring due to absence of `cephfs_mirror` index object.
        self.run_ceph_cmd("fs", "mirror", "enable", self.primary_fs_name)

        with safe_while(sleep=5, tries=10, action='wait for failed state') as proceed:
            while proceed():
                try:
                    # verify via asok
                    res = self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                                     'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
                    if 'state' not in res:
                        continue
                    self.assertTrue(res['state'] == "failed")
                    break
                except:
                    pass

        self.run_ceph_cmd("fs", "mirror", "disable", self.primary_fs_name)
        time.sleep(10)
        # verify via asok
        try:
            self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                       'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
        except CommandFailedError:
            pass
        else:
            raise RuntimeError('expected admin socket to be unavailable')

    def test_mirroring_init_failure_with_recovery(self):
        """Test if the mirror daemon can recover from a init failure"""

        # disable mgr mirroring plugin as it would try to load dir map on
        # on mirroring enabled for a filesystem (an throw up errors in
        # the logs)
        self.disable_mirroring_module()

        # enable mirroring through mon interface -- this should result in the mirror daemon
        # failing to enable mirroring due to absence of `cephfs_mirror` index object.

        self.run_ceph_cmd("fs", "mirror", "enable", self.primary_fs_name)
        # need safe_while since non-failed status pops up as mirroring is restarted
        # internally in mirror daemon.
        with safe_while(sleep=5, tries=20, action='wait for failed state') as proceed:
            while proceed():
                try:
                    # verify via asok
                    res = self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                                     'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
                    if 'state' not in res:
                        continue
                    self.assertTrue(res['state'] == "failed")
                    break
                except:
                    pass

        # create the index object and check daemon recovery
        try:
            p = self.mount_a.client_remote.run(args=['rados', '-p', self.fs.metadata_pool_name, 'create', 'cephfs_mirror'],
                                               stdout=StringIO(), stderr=StringIO(), timeout=30,
                                               check_status=True, label="create index object")
            p.wait()
        except CommandFailedError as ce:
            log.warn(f'mirror daemon command to create mirror index object failed: {ce}')
            raise
        time.sleep(30)
        res = self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                         'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
        self.assertTrue(res['peers'] == {})
        self.assertTrue(res['snap_dirs']['dir_count'] == 0)

        self.run_ceph_cmd("fs", "mirror", "disable", self.primary_fs_name)
        time.sleep(10)
        # verify via asok
        try:
            self.mirror_daemon_command(f'mirror status for fs: {self.primary_fs_name}',
                                       'fs', 'mirror', 'status', f'{self.primary_fs_name}@{self.primary_fs_id}')
        except CommandFailedError:
            pass
        else:
            raise RuntimeError('expected admin socket to be unavailable')

    def test_cephfs_mirror_peer_bootstrap(self):
        """Test importing peer bootstrap token"""
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)

        # create a bootstrap token for the peer
        bootstrap_token = self.bootstrap_peer(self.secondary_fs_name, "client.mirror_peer_bootstrap", "site-remote")

        # import the peer via bootstrap token
        self.import_peer(self.primary_fs_name, bootstrap_token)
        time.sleep(10)
        self.verify_peer_added(self.primary_fs_name, self.primary_fs_id, "client.mirror_peer_bootstrap@site-remote",
                               self.secondary_fs_name)

        # verify via peer_list interface
        peer_uuid = self.get_peer_uuid("client.mirror_peer_bootstrap@site-remote")
        res = json.loads(self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "peer_list", self.primary_fs_name))
        self.assertTrue(peer_uuid in res)

        # remove peer
        self.peer_remove(self.primary_fs_name, self.primary_fs_id, "client.mirror_peer_bootstrap@site-remote")
        # disable mirroring
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_per_share_peer_bootstrap(self):
        """Test a per-share peer holding the typical key: import into the mirror object
        and claim the remote file system"""
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.setup_mount_b(mds_perm='rw')
        client_name = 'client.mirror_share_peer'
        other_client = 'client.mirror_share_peer2'
        try:
            token = self.bootstrap_per_share_peer(self.secondary_fs_name, client_name, "site-remote")
            token_dct = json.loads(base64.b64decode(token))
            self.assertEqual(token_dct['user'], client_name)
            self.assertEqual(token_dct['auth_mode'], 'per_share')
            self.assertEqual(token_dct['credential'], 'fs_key')
            self.assertEqual(token_dct['filesystem'], self.secondary_fs_name)
            # the uuid of a peer holding the typical key is made at import
            self.assertNotIn('peer_uuid', token_dct)

            self.import_peer(self.primary_fs_name, token)
            [peer_uuid] = self.omap_peer_uuids()
            secret_key = f'cephfs/mirror/peer/{self.primary_fs_name}/{peer_uuid}'
            record = self.mirror_omap_value(f'peer_{peer_uuid}')
            self.assertEqual(record, {'version': 1,
                                      'client_name': client_name,
                                      'site_name': 'site-remote',
                                      'remote_fsid': token_dct['fsid'],
                                      'remote_fs_name': self.secondary_fs_name,
                                      'auth_mode': 'per_share',
                                      'credential': 'fs_key'})
            self.assertTrue(self.config_key_exists(secret_key))
            # the key reaches the whole remote file system, so the peer claims it
            self.assertEqual(self.remote_mirror_info(), self.primary_mirror_info())
            # per-share peers stay out of the fs map
            fs_map = self.fs.status().get_fsmap_byname(self.primary_fs_name)
            self.assertEqual(fs_map['mirror_info']['peers'], {})
            res = json.loads(self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "peer_list",
                                                      self.primary_fs_name))
            self.assertEqual(res[peer_uuid]['auth_mode'], 'per_share')

            # importing the same token again changes nothing
            self.import_peer(self.primary_fs_name, token)
            self.assertEqual(self.omap_peer_uuids(), [peer_uuid])
            self.assertEqual(self.mirror_omap_value(f'peer_{peer_uuid}'), record)

            # one per-share peer per remote file system
            other_token = self.bootstrap_per_share_peer(self.secondary_fs_name, other_client,
                                                        "site-remote")
            self.assert_ceph_cmd_errno(errno.EEXIST, "fs", "snapshot", "mirror", "peer_bootstrap",
                                       "import", self.primary_fs_name, other_token)
            self.assertEqual(self.omap_peer_uuids(), [peer_uuid])

            # removing the peer drops its record, its secret and its claim
            self.run_ceph_cmd("fs", "snapshot", "mirror", "peer_remove", self.primary_fs_name, peer_uuid)
            self.assertEqual(self.omap_peer_uuids(), [])
            self.assertFalse(self.config_key_exists(secret_key))
            self.assertIsNone(self.remote_mirror_info())
        finally:
            for name in (client_name, other_client):
                self.run_ceph_cmd('auth', 'rm', name)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_per_share_super_key(self):
        """Test that peer_bootstrap create checks a super-key, and that import refuses
        one until mirror daemons fetch per-share keys"""
        create = ["fs", "snapshot", "mirror", "peer_bootstrap", "create", self.secondary_fs_name]
        # named like a super-key but not created
        self.assert_ceph_cmd_errno(errno.ENOENT, *create, f'client.mirror_peer.{uuid.uuid4()}',
                                   "site-remote", "per_share")
        # holds MDS caps
        client_name = self.create_super_key(str(uuid.uuid4()), caps=['mon', 'allow r', 'mds', 'allow rw'])
        try:
            self.assert_ceph_cmd_errno(errno.EINVAL, *create, client_name, "site-remote", "per_share")
        finally:
            self.run_ceph_cmd('auth', 'rm', client_name)

        # a valid super-key makes a token, but no peer
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        client_name = self.create_super_key(str(uuid.uuid4()))
        try:
            token = self.bootstrap_per_share_peer(self.secondary_fs_name, client_name, "site-remote")
            self.assertEqual(json.loads(base64.b64decode(token))['credential'], 'super_key')
            self.assert_ceph_cmd_errno(errno.EOPNOTSUPP, "fs", "snapshot", "mirror", "peer_bootstrap",
                                       "import", self.primary_fs_name, token)
            self.assertEqual(self.omap_peer_uuids(), [])
        finally:
            self.run_ceph_cmd('auth', 'rm', client_name)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_per_share_peer_disable(self):
        """Test that disabling mirroring removes per-share peers but keeps share mappings
        and the claim on the remote file system, as it does for a legacy peer"""
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.setup_mount_b(mds_perm='rw')
        client_name = 'client.mirror_share_peer'
        self.mount_a.run_shell(["mkdir", "d0"])
        try:
            token = self.bootstrap_per_share_peer(self.secondary_fs_name, client_name, "site-remote")
            self.import_peer(self.primary_fs_name, token)
            [peer_uuid] = self.omap_peer_uuids()
            self.run_ceph_cmd("fs", "snapshot", "mirror", "add", self.primary_fs_name, "/d0", peer_uuid)

            self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
            self.assertEqual(self.omap_peer_uuids(), [])
            self.assertFalse(self.config_key_exists(
                f'cephfs/mirror/peer/{self.primary_fs_name}/{peer_uuid}'))
            # the mapping stays; an import makes a new peer uuid, so the directory
            # has to be removed and added again to reach a new peer
            self.assertEqual(self.mirror_omap_value('share_/d0'), {'version': 1, 'peer_uuid': peer_uuid})
            self.assertEqual(self.remote_mirror_info(), self.primary_mirror_info())

            # the peer does not come back with the next enable
            self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
            res = json.loads(self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "peer_list",
                                                      self.primary_fs_name))
            self.assertEqual(res, {})

            self.run_ceph_cmd("fs", "snapshot", "mirror", "remove", self.primary_fs_name, "/d0")
            with safe_while(sleep=2, tries=30, action='wait for share mapping to go') as proceed:
                while proceed():
                    if not self.mirror_omap_keys('share_'):
                        break
        finally:
            self.run_ceph_cmd('auth', 'rm', client_name)
            self.mount_a.run_shell(["rmdir", "d0"])
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_add_dir_with_per_share_peer(self):
        """Test mapping directories to a per-share peer with fs snapshot mirror add"""
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        client_name = 'client.mirror_share_peer'
        self.mount_a.run_shell(["mkdir", "d0", "d1", "d2", "d3"])
        try:
            token = self.bootstrap_per_share_peer(self.secondary_fs_name, client_name, "site-remote")
            self.import_peer(self.primary_fs_name, token)
            [peer_uuid] = self.omap_peer_uuids()

            # an explicit per-share peer
            self.run_ceph_cmd("fs", "snapshot", "mirror", "add", self.primary_fs_name, "/d0", peer_uuid)
            self.assertEqual(self.mirror_omap_value('share_/d0'), {'version': 1, 'peer_uuid': peer_uuid})
            self.assertEqual(self.mirror_dirmap(self.primary_fs_name, '/d0')['peer_uuid'], peer_uuid)
            # without a peer uuid, the only per-share peer is used
            self.run_ceph_cmd("fs", "snapshot", "mirror", "add", self.primary_fs_name, "/d1")
            self.assertEqual(self.mirror_omap_value('share_/d1')['peer_uuid'], peer_uuid)
            # a uuid that names no peer of this file system
            self.assert_ceph_cmd_errno(errno.ENOENT, "fs", "snapshot", "mirror", "add",
                                       self.primary_fs_name, "/d2", str(uuid.uuid4()))
            self.assertEqual(self.mirror_omap_keys('share_'), ['share_/d0', 'share_/d1'])
            # a peer with directories mapped to it is not removed
            self.assert_ceph_cmd_errno(errno.EBUSY, "fs", "snapshot", "mirror", "peer_remove",
                                       self.primary_fs_name, peer_uuid)
            self.assertEqual(self.mirror_omap_keys('peer_'), [f'peer_{peer_uuid}'])

            # removing a directory drops its mapping
            for dir_path in ('/d0', '/d1'):
                self.run_ceph_cmd("fs", "snapshot", "mirror", "remove", self.primary_fs_name, dir_path)
            with safe_while(sleep=2, tries=30, action='wait for share mappings to go') as proceed:
                while proceed():
                    if not self.mirror_omap_keys('share_'):
                        break

            # with a legacy peer, a directory added without a peer uuid stays unmapped,
            # and the legacy peer's uuid is refused
            self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph",
                          self.secondary_fs_name)
            legacy_uuid = self.get_peer_uuid("client.mirror_remote@ceph")
            self.run_ceph_cmd("fs", "snapshot", "mirror", "add", self.primary_fs_name, "/d2")
            self.assertNotIn('share_/d2', self.mirror_omap_keys('share_'))
            self.assertNotIn('peer_uuid', self.mirror_dirmap(self.primary_fs_name, '/d2'))
            self.assert_ceph_cmd_errno(errno.EINVAL, "fs", "snapshot", "mirror", "add",
                                       self.primary_fs_name, "/d3", legacy_uuid)

            self.run_ceph_cmd("fs", "snapshot", "mirror", "remove", self.primary_fs_name, "/d2")
            self.peer_remove(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph",
                             verify_dircount=False)
            # both peers held the one claim, and the legacy peer_remove dropped it;
            # releasing an already dropped claim does not fail
            self.run_ceph_cmd("fs", "snapshot", "mirror", "peer_remove", self.primary_fs_name, peer_uuid)
        finally:
            self.run_ceph_cmd('auth', 'rm', client_name)
            self.mount_a.run_shell(["rmdir", "d0", "d1", "d2", "d3"])
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_per_share_dir_waits_for_capable_daemon(self):
        """Test that a directory mapped to a per-share peer waits for a mirror daemon
        supporting per-share peers, while an unmapped directory maps as before"""
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        client_name = 'client.mirror_share_peer'
        self.mount_a.run_shell(["mkdir", "d0", "d1"])
        try:
            # the mirror daemon in this build does not advertise per_share yet
            with safe_while(sleep=2, tries=30, action='wait for mirror daemon instance') as proceed:
                while proceed():
                    instance_keys = self.mirror_omap_keys('instance_')
                    if instance_keys:
                        break
            for key in instance_keys:
                record = pickle.loads(self.fs.radosmo(['getomapval', 'cephfs_mirror', key, '-'],
                                                      stdout=BytesIO()))
                self.assertEqual(record['features'], [])

            # added before any peer exists, so unmapped
            self.run_ceph_cmd("fs", "snapshot", "mirror", "add", self.primary_fs_name, "/d0")
            token = self.bootstrap_per_share_peer(self.secondary_fs_name, client_name, "site-remote")
            self.import_peer(self.primary_fs_name, token)
            [peer_uuid] = self.omap_peer_uuids()
            self.run_ceph_cmd("fs", "snapshot", "mirror", "add", self.primary_fs_name, "/d1", peer_uuid)

            stalled = {'state': 'stalled',
                       'reason': 'no mirror daemon running supports per-share peers',
                       'peer_uuid': peer_uuid}
            with safe_while(sleep=2, tries=30, action='wait for /d1 to stall') as proceed:
                while proceed():
                    if self.mirror_dirmap(self.primary_fs_name, '/d1') == stalled:
                        break
            with safe_while(sleep=2, tries=30, action='wait for /d0 to map') as proceed:
                while proceed():
                    res = self.mirror_dirmap(self.primary_fs_name, '/d0')
                    if res.get('state') == 'mapped':
                        break
            self.assertIn(f"instance_{res['instance_id']}", instance_keys)

            for dir_path in ('/d0', '/d1'):
                self.run_ceph_cmd("fs", "snapshot", "mirror", "remove", self.primary_fs_name, dir_path)
            with safe_while(sleep=2, tries=30, action='wait for directories to go') as proceed:
                while proceed():
                    if not self.mirror_omap_keys('dir_map_'):
                        break
        finally:
            self.run_ceph_cmd('auth', 'rm', client_name)
            self.mount_a.run_shell(["rmdir", "d0", "d1"])
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_symlink_sync(self):
        self.setup_mount_b(mds_perm='rw')
        # create a bunch of files w/ symbolic links in a directory to snap
        self.mount_a.run_shell(["mkdir", "d0"])
        self.mount_a.create_n_files('d0/file', 10, sync=True)
        self.mount_a.run_shell(["ln", "-s", "./file_0", "d0/sym_0"])
        self.mount_a.run_shell(["ln", "-s", "./file_1", "d0/sym_1"])
        self.mount_a.run_shell(["ln", "-s", "./file_2", "d0/sym_2"])

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]

        # take a snapshot
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap0"])

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap0', 1)
        self.verify_snapshot('d0', 'snap0')

        # check snaps_synced
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vafter["counters"]["snaps_synced"], vbefore["counters"]["snaps_synced"])
        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_sparse_file_sync(self):
        """Test snapshot sync of a sparse file with hole (absent) objects.

        A sparse file has objects that were never written.  LIST_SNAPS on
        such an absent object fails at the request level with -ENOENT while
        the per-op rval is 0 with an empty payload, and Objecter's per-op
        decoder turns that into -EIO.  blockdiff used to fail the whole
        incremental sync with -EIO instead of treating the object as a
        hole; this test guards against regressions of that bug.

        The mtime of each snapshot version of the file is pinned explicitly.
        The snap diff the MDS computes for an incremental sync drops a file
        whose two snapshot versions carry the same mtime, and the mtime it
        compares is the one cached on its own inode, which lags behind the
        client for as long as the writer still holds unflushed write caps --
        so a write followed straight away by a snapshot can leave both
        versions reporting the mtime from before the write (tracker #74984).
        Leaving the mtimes to chance would make it a coin flip whether the
        file reaches file_blockdiff() at all, which is what this test needs
        to exercise.  Pinning an mtime is a setattr, so the MDS picks the
        value up right away and it writes to no object -- the clone lists
        the block diff is computed from are left undisturbed.
        """
        self.setup_mount_b(mds_perm='rw')
        self.mount_a.run_shell(["mkdir", "d0"])

        # 64MB sparse file with 1MB of data at offsets 0, 32MB and 60MB.
        # All other objects (4MB each) are holes and do not exist on the OSD.
        self.mount_a.run_shell(["truncate", "-s", "64M", "d0/sparse"])
        self.mount_a.run_shell(["dd", "if=/dev/zero", "of=d0/sparse", "bs=1M",
                                "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["dd", "if=/dev/zero", "of=d0/sparse", "bs=1M",
                                "seek=32", "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["dd", "if=/dev/zero", "of=d0/sparse", "bs=1M",
                                "seek=60", "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["touch", "-m", "-d", "2020-01-01 00:00:00 UTC",
                                "d0/sparse"])

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.peer_add(self.primary_fs_name, self.primary_fs_id,
                      "client.mirror_remote@ceph", self.secondary_fs_name)

        # snapshot 1: full sync
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap_a"])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap_a', 1)
        self.verify_snapshot('d0', 'snap_a')

        # rewrite 1MB @ 32MB with different content, then snapshot again:
        # the incremental sync must compute a blockdiff over the sparse
        # file, which includes many hole objects.
        self.mount_a.run_shell(["dd", "if=/dev/urandom", "of=d0/sparse", "bs=1M",
                                "seek=32", "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["touch", "-m", "-d", "2020-01-01 00:00:02 UTC",
                                "d0/sparse"])
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap_b"])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap_b', 2)
        self.verify_snapshot('d0', 'snap_b')

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_hole_fill_sync(self):
        """Test snapshot sync of an object created between snapshots.

        The mtimes are pinned as in test_cephfs_mirror_sparse_file_sync.
        """
        self.setup_mount_b(mds_perm='rw')
        self.mount_a.run_shell(["mkdir", "d0"])

        # 64MB sparse file, above cephfs_mirror_blockdiff_min_file_size
        self.mount_a.run_shell(["truncate", "-s", "64M", "d0/sparse"])
        self.mount_a.run_shell(["dd", "if=/dev/urandom", "of=d0/sparse", "bs=1M",
                                "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["touch", "-m", "-d", "2020-01-01 00:00:00 UTC",
                                "d0/sparse"])

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.peer_add(self.primary_fs_name, self.primary_fs_id,
                      "client.mirror_remote@ceph", self.secondary_fs_name)

        # snapshot 1: full sync
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap_a"])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap_a', 1)
        self.verify_snapshot('d0', 'snap_a')

        # create object 8 between snap_a and snap_b
        self.mount_a.run_shell(["dd", "if=/dev/urandom", "of=d0/sparse", "bs=1M",
                                "seek=32", "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["touch", "-m", "-d", "2020-01-01 00:00:02 UTC",
                                "d0/sparse"])
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap_b"])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap_b', 2)
        self.verify_snapshot('d0', 'snap_b')

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_hole_fill_sync_snapped_inode(self):
        """Test snapshot sync of an object created between snapshots and
        rewritten after the newer one.

        Snapshots are taken before mirroring starts so that every write has
        landed before the diff is computed.  The mtimes are pinned as in
        test_cephfs_mirror_sparse_file_sync.
        """
        self.setup_mount_b(mds_perm='rw')
        self.mount_a.run_shell(["mkdir", "d0"])

        self.mount_a.run_shell(["truncate", "-s", "64M", "d0/sparse"])
        self.mount_a.run_shell(["dd", "if=/dev/urandom", "of=d0/sparse", "bs=1M",
                                "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["touch", "-m", "-d", "2020-01-01 00:00:00 UTC",
                                "d0/sparse"])
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap_a"])

        # create object 8 between snap_a and snap_b
        self.mount_a.run_shell(["dd", "if=/dev/urandom", "of=d0/sparse", "bs=1M",
                                "seek=32", "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["touch", "-m", "-d", "2020-01-01 00:00:02 UTC",
                                "d0/sparse"])
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap_b"])

        # rewrite object 8 after snap_b
        self.mount_a.run_shell(["dd", "if=/dev/urandom", "of=d0/sparse", "bs=1M",
                                "seek=32", "count=1", "conv=notrunc"])
        self.mount_a.run_shell(["touch", "-m", "-d", "2020-01-01 00:00:04 UTC",
                                "d0/sparse"])
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap_c"])

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.peer_add(self.primary_fs_name, self.primary_fs_id,
                      "client.mirror_remote@ceph", self.secondary_fs_name)

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', 'snap_c', 3)
        self.verify_snapshot('d0', 'snap_a')
        self.verify_snapshot('d0', 'snap_b')
        self.verify_snapshot('d0', 'snap_c')

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_with_parent_snapshot(self):
        """Test snapshot synchronization with parent directory snapshots"""
        self.mount_a.run_shell(["mkdir", "-p", "d0/d1/d2/d3"])

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0/d1/d2/d3')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vfirst = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]

        # take a snapshot
        self.mount_a.run_shell(["mkdir", "d0/d1/d2/d3/.snap/snap0"])

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0/d1/d2/d3', 'snap0', 1)
        # check snaps_synced
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vsecond = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vsecond["counters"]["snaps_synced"], vfirst["counters"]["snaps_synced"])

        # create snapshots in parent directories
        self.mount_a.run_shell(["mkdir", "d0/.snap/snap_d0"])
        self.mount_a.run_shell(["mkdir", "d0/d1/.snap/snap_d1"])
        self.mount_a.run_shell(["mkdir", "d0/d1/d2/.snap/snap_d2"])

        # try syncing more snapshots
        self.mount_a.run_shell(["mkdir", "d0/d1/d2/d3/.snap/snap1"])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0/d1/d2/d3', 'snap1', 2)
        # check snaps_synced
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vthird = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vthird["counters"]["snaps_synced"], vsecond["counters"]["snaps_synced"])

        self.mount_a.run_shell(["rmdir", "d0/d1/d2/d3/.snap/snap0"])
        self.mount_a.run_shell(["rmdir", "d0/d1/d2/d3/.snap/snap1"])
        self.check_peer_status_deleted_snap(self.primary_fs_name, self.primary_fs_id,
                                            "client.mirror_remote@ceph", '/d0/d1/d2/d3', 2)
        # check snaps_deleted
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vfourth = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vfourth["counters"]["snaps_deleted"], vthird["counters"]["snaps_deleted"])

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0/d1/d2/d3')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_remove_on_stall(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)

        # fetch rados address for blacklist check
        rados_inst = self.get_mirror_rados_addr(self.primary_fs_name, self.primary_fs_id)

        # simulate non-responding mirror daemon by sending SIGSTOP
        pid = self.get_mirror_daemon_pid()
        log.debug(f'SIGSTOP to cephfs-mirror pid {pid}')
        self.mount_a.run_shell(['kill', '-SIGSTOP', pid])

        # wait for blocklist timeout -- the manager module would blocklist
        # the mirror daemon
        time.sleep(40)

        # make sure the rados addr is blocklisted
        self.assertTrue(self.mds_cluster.is_addr_blocklisted(rados_inst))

        # now we are sure that there are no "active" mirror daemons -- add a directory path.
        dir_path_p = "/d0/d1"
        dir_path = "/d0/d1/d2"

        self.run_ceph_cmd("fs", "snapshot", "mirror", "add", self.primary_fs_name, dir_path)

        time.sleep(10)
        # this uses an undocumented interface to get dirpath map state
        res_json = self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "dirmap", self.primary_fs_name, dir_path)
        res = json.loads(res_json)
        # there are no mirror daemons
        self.assertTrue(res['state'], 'stalled')

        self.run_ceph_cmd("fs", "snapshot", "mirror", "remove", self.primary_fs_name, dir_path)

        time.sleep(10)
        try:
            self.run_ceph_cmd("fs", "snapshot", "mirror", "dirmap", self.primary_fs_name, dir_path)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.ENOENT:
                raise RuntimeError('invalid errno when checking dirmap status for non-existent directory')
        else:
            raise RuntimeError('incorrect errno when checking dirmap state for non-existent directory')

        # adding a parent directory should be allowed
        self.run_ceph_cmd("fs", "snapshot", "mirror", "add", self.primary_fs_name, dir_path_p)

        time.sleep(10)
        # however, this directory path should get stalled too
        res_json = self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "dirmap", self.primary_fs_name, dir_path_p)
        res = json.loads(res_json)
        # there are no mirror daemons
        self.assertTrue(res['state'], 'stalled')

        # wake up the mirror daemon -- at this point, the daemon should know
        # that it has been blocklisted
        log.debug('SIGCONT to cephfs-mirror')
        self.mount_a.run_shell(['kill', '-SIGCONT', pid])

        # wait for restart mirror on blocklist
        time.sleep(60)
        res_json = self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "dirmap", self.primary_fs_name, dir_path_p)
        res = json.loads(res_json)
        # there are no mirror daemons
        self.assertTrue(res['state'], 'mapped')

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_incremental_sync(self):
        """ Test incremental snapshot synchronization (based on mtime differences)."""

        self.setup_mount_b(mds_perm='rw')
        repo = 'ceph-qa-suite'
        repo_dir = 'ceph_repo'
        repo_path = f'{repo_dir}/{repo}'

        def clone_repo():
            self.mount_a.run_shell([
                'git', 'clone', '--branch', 'giant',
                f'http://github.com/ceph/{repo}', repo_path])

        def exec_git_cmd(cmd_list):
            self.mount_a.run_shell(['git', '--git-dir', f'{self.mount_a.mountpoint}/{repo_path}/.git', *cmd_list])

        self.mount_a.run_shell(["mkdir", repo_dir])
        clone_repo()

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{repo_path}')
        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vfirst = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.mount_a.run_shell(['mkdir', f'{repo_path}/.snap/snap_a'])

        # full copy, takes time
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", f'/{repo_path}', 'snap_a', 1)
        self.verify_snapshot(repo_path, 'snap_a')
        # check snaps_synced
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vsecond = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vsecond["counters"]["snaps_synced"], vfirst["counters"]["snaps_synced"])
        full_sync_duration = vsecond["counters"]["last_synced_duration"]

        # create some diff
        num = random.randint(5, 10)
        log.debug(f'resetting to HEAD~{num}')
        exec_git_cmd(["reset", "--hard", f'HEAD~{num}'])

        self.mount_a.run_shell(['mkdir', f'{repo_path}/.snap/snap_b'])
        # incremental copy, should be fast
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", f'/{repo_path}', 'snap_b', 2)
        self.verify_snapshot(repo_path, 'snap_b')
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vthird = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vthird["counters"]["snaps_synced"], vsecond["counters"]["snaps_synced"])
        inc_sync_duration1 = vthird["counters"]["last_synced_duration"]
        # For small number of files, incremental sync mostly takes more time because of snapdiff.
        # This has become obvious after a separate crawler thread with multi-threaded mirroring
        log.debug(f'full_sync_duration - {full_sync_duration}, inc_sync_duration1 - {inc_sync_duration1}')

        # diff again, this time back to HEAD
        log.debug('resetting to HEAD')
        exec_git_cmd(["pull"])

        self.mount_a.run_shell(['mkdir', f'{repo_path}/.snap/snap_c'])
        # incremental copy, should be fast
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", f'/{repo_path}', 'snap_c', 3)
        self.verify_snapshot(repo_path, 'snap_c')
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vfourth = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vfourth["counters"]["snaps_synced"], vthird["counters"]["snaps_synced"])
        inc_sync_duration2 = vfourth["counters"]["last_synced_duration"]
        # For small number of files, incremental sync mostly takes more time because of snapdiff.
        # This has become obvious after a separate crawler thread with multi-threaded mirroring
        log.debug(f'full_sync_duration - {full_sync_duration}, inc_sync_duration2 - {inc_sync_duration2}')

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_hardlink_snapdiff_visibility(self):
        """Verify snapdiff reports every path of a multiversion hardlink.

        The shared inode is multiversion because nlink is greater than one.
        Updating it COWs the inode without necessarily COWing either
        hardlink dentry. Snapdiff must therefore report both paths by
        considering the inode version as well as the dentry version. Keep
        blockdiff disabled so this test isolates dentry visibility from
        changed-block calculation.
        """
        self.setup_mount_b(mds_perm='rw')
        self.config_set(
            'client.mirror',
            'cephfs_mirror_blockdiff_min_file_size', 134217728)
        peer_spec = "client.mirror_remote@ceph"
        dir_name = 'd0'
        file_names = ('file', 'link')

        def snapshot_file_state(mount, snap_name, file_name):
            path = f'{dir_name}/.snap/{snap_name}/{file_name}'
            stat = mount.run_shell(
                ['stat', '-c', '%F:%s:%i:%h', path]
            ).stdout.getvalue().strip()
            file_type, size, inode, nlink = stat.rsplit(':', 3)
            digest = mount.run_shell(
                ['sha256sum', path]
            ).stdout.getvalue().split()[0]
            return file_type, int(size), digest, int(inode), int(nlink)

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id,
                      peer_spec, self.secondary_fs_name)
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.run_shell([
            'dd', 'if=/dev/zero', f'of={dir_name}/{file_names[0]}',
            'bs=1M', 'count=64', 'conv=fsync'
        ])
        self.mount_a.run_shell([
            'ln', f'{dir_name}/{file_names[0]}',
            f'{dir_name}/{file_names[1]}'
        ])
        self.mount_a.run_shell([
            'touch', '-m', '-d', '2020-01-01 00:00:00 UTC',
            f'{dir_name}/{file_names[0]}'
        ])
        self.add_directory(self.primary_fs_name, self.primary_fs_id,
                           f'/{dir_name}')

        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap_a'])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', 'snap_a', 1)
        self.verify_snapshot(dir_name, 'snap_a')
        initial_states = {
            name: snapshot_file_state(self.mount_a, 'snap_a', name)
            for name in file_names
        }
        self.assertEqual(initial_states['file'][3],
                         initial_states['link'][3])
        self.assertEqual(2, initial_states['file'][4])

        self.mount_a.run_shell([
            'dd', 'if=/dev/urandom', f'of={dir_name}/{file_names[0]}',
            'bs=1M', 'count=1', 'seek=32', 'conv=notrunc,fsync'
        ])
        # Pin distinct mtimes so this test isolates the unchanged-hardlink
        # dentry bug rather than the separate pending-snapflush/mtime issue.
        self.mount_a.run_shell([
            'touch', '-m', '-d', '2020-01-01 00:00:02 UTC',
            f'{dir_name}/{file_names[0]}'
        ])
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap_b'])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', 'snap_b', 2)
        self.assertIn('snap_b', self.mount_b.ls(path=f'{dir_name}/.snap'))

        source_states = {
            name: snapshot_file_state(self.mount_a, 'snap_b', name)
            for name in file_names
        }
        destination_states = {
            name: snapshot_file_state(self.mount_b, 'snap_b', name)
            for name in file_names
        }
        log.info('hardlink snapdiff visibility: source=%s destination=%s',
                 source_states, destination_states)

        self.remove_directory(self.primary_fs_name, self.primary_fs_id,
                              f'/{dir_name}')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

        self.assertNotEqual(initial_states['file'][2],
                            source_states['file'][2])
        self.assertEqual(source_states['file'][:3],
                         source_states['link'][:3])
        self.assertEqual(source_states['file'][3],
                         source_states['link'][3])
        self.assertEqual(2, source_states['file'][4])
        for name in file_names:
            self.assertEqual(source_states[name][:3],
                             destination_states[name][:3])

    def test_cephfs_mirror_hardlink_snapdiff_replica_inode(self):
        """Verify snapdiff reports a hardlink through an inode replica.

        Pin the hardlink's primary dentry and remote dentry to different
        active MDS ranks. The rank serving the remote dentry has only an
        inode replica, whose snap range is not authoritative. Snapdiff must
        report the remote dentry conservatively even if the replica's
        ``first`` value appears to span both snapshots.
        """
        self.setup_mount_b(mds_perm='rw')
        self.fs.set_max_mds(2)
        status = self.fs.wait_for_daemons()
        self.config_set(
            'client.mirror',
            'cephfs_mirror_blockdiff_min_file_size', 134217728)
        peer_spec = "client.mirror_remote@ceph"
        dir_name = 'd0'
        file_paths = ('file', 'replica/link')

        def snapshot_file_state(mount, snap_name, file_path):
            path = f'{dir_name}/.snap/{snap_name}/{file_path}'
            stat = mount.run_shell(
                ['stat', '-c', '%F:%s:%i:%h', path]
            ).stdout.getvalue().strip()
            file_type, size, inode, nlink = stat.rsplit(':', 3)
            digest = mount.run_shell(
                ['sha256sum', path]
            ).stdout.getvalue().split()[0]
            return file_type, int(size), digest, int(inode), int(nlink)

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id,
                      peer_spec, self.secondary_fs_name)
        self.mount_a.run_shell(['mkdir', '-p', f'{dir_name}/replica/empty'])
        self.mount_a.setfattr(dir_name, 'ceph.dir.pin', '0')
        self.mount_a.setfattr(f'{dir_name}/replica', 'ceph.dir.pin', '1')
        self._wait_subtrees(
            [(f'/{dir_name}', 0), (f'/{dir_name}/replica', 1)],
            rank='all', status=status, path=f'/{dir_name}')

        self.mount_a.run_shell([
            'dd', 'if=/dev/zero', f'of={dir_name}/{file_paths[0]}',
            'bs=1M', 'count=64', 'conv=fsync'
        ])
        self.mount_a.run_shell([
            'ln', f'{dir_name}/{file_paths[0]}',
            f'{dir_name}/{file_paths[1]}'
        ])
        self.mount_a.run_shell([
            'touch', '-m', '-d', '2020-01-01 00:00:00 UTC',
            f'{dir_name}/{file_paths[0]}'
        ])
        # Populate rank 1's remote-dentry linkage and inode replica before
        # the first snapshot.
        self.mount_a.run_shell(['stat', f'{dir_name}/{file_paths[1]}'])
        self.add_directory(self.primary_fs_name, self.primary_fs_id,
                           f'/{dir_name}')

        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap_a'])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', 'snap_a', 1)
        self.verify_snapshot(dir_name, 'snap_a')
        initial_states = {
            path: snapshot_file_state(self.mount_a, 'snap_a', path)
            for path in file_paths
        }
        self.assertEqual(initial_states[file_paths[0]][3],
                         initial_states[file_paths[1]][3])
        self.assertEqual(2, initial_states[file_paths[0]][4])

        self.mount_a.run_shell([
            'dd', 'if=/dev/urandom', f'of={dir_name}/{file_paths[0]}',
            'bs=1M', 'count=1', 'seek=32', 'conv=notrunc,fsync'
        ])
        self.mount_a.run_shell([
            'touch', '-m', '-d', '2020-01-01 00:00:02 UTC',
            f'{dir_name}/{file_paths[0]}'
        ])
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap_b'])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', 'snap_b', 2)
        self.assertIn('snap_b', self.mount_b.ls(path=f'{dir_name}/.snap'))

        source_states = {
            path: snapshot_file_state(self.mount_a, 'snap_b', path)
            for path in file_paths
        }
        destination_states = {
            path: snapshot_file_state(self.mount_b, 'snap_b', path)
            for path in file_paths
        }
        log.info('replica inode hardlink snapdiff: source=%s destination=%s',
                 source_states, destination_states)

        self.remove_directory(self.primary_fs_name, self.primary_fs_id,
                              f'/{dir_name}')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

        self.assertNotEqual(initial_states[file_paths[0]][2],
                            source_states[file_paths[0]][2])
        self.assertEqual(source_states[file_paths[0]][:3],
                         source_states[file_paths[1]][:3])
        self.assertEqual(source_states[file_paths[0]][3],
                         source_states[file_paths[1]][3])
        self.assertEqual(2, source_states[file_paths[0]][4])
        for path in file_paths:
            self.assertEqual(source_states[path][:3],
                             destination_states[path][:3])

    def test_cephfs_mirror_blockdiff_pure_truncate(self):
        """Verify incremental sync when only the file size changes."""

        self.setup_mount_b(mds_perm='rw')
        self.config_set(
            'client.mirror',
            'cephfs_mirror_blockdiff_min_file_size', 16777216)
        peer_spec = "client.mirror_remote@ceph"
        dir_name = 'd0'
        cases = [
            ('object_boundary_shrink', 64, 32),
            ('partial_object_shrink', 64, 33),
            ('same_object_shrink', 19, 18),
            ('sparse_grow', 20, 40),
        ]

        def snapshot_file_state(mount, snap_name, file_name):
            path = f'{dir_name}/.snap/{snap_name}/{file_name}'
            stat = mount.run_shell(
                ['stat', '-c', '%F:%s', path]
            ).stdout.getvalue().strip()
            file_type, size = stat.rsplit(':', 1)
            digest = mount.run_shell(
                ['sha256sum', path]
            ).stdout.getvalue().split()[0]
            return file_type, int(size), digest

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id,
                      peer_spec, self.secondary_fs_name)
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id,
                           f'/{dir_name}')

        for file_name, initial_size_mb, _ in cases:
            self.mount_a.run_shell([
                'dd', 'if=/dev/zero', f'of={dir_name}/{file_name}',
                'bs=1M', f'count={initial_size_mb}', 'conv=fsync'
            ])

        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap_a'])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', 'snap_a', 1)
        self.verify_snapshot(dir_name, 'snap_a')

        for file_name, initial_size_mb, final_size_mb in cases:
            self.mount_a.run_shell([
                'truncate', '-s', f'{final_size_mb}M',
                f'{dir_name}/{file_name}'
            ])
            if final_size_mb > initial_size_mb:
                # Ensure snapdiff reports sparse growth without writing data.
                self.mount_a.run_shell([
                    'touch', '-m', f'{dir_name}/{file_name}'
                ])

        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap_b'])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', 'snap_b', 2)
        self.assertIn('snap_b', self.mount_b.ls(path=f'{dir_name}/.snap'))

        mismatches = []
        for file_name, _, _ in cases:
            source_state = snapshot_file_state(
                self.mount_a, 'snap_b', file_name)
            destination_state = snapshot_file_state(
                self.mount_b, 'snap_b', file_name)
            log.info('pure truncate case %s: source=%s destination=%s',
                     file_name, source_state, destination_state)
            if source_state != destination_state:
                mismatches.append((file_name, source_state, destination_state))

        self.remove_directory(self.primary_fs_name, self.primary_fs_id,
                              f'/{dir_name}')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.assertEqual([], mismatches)

    @retry_assert(timeout=120, interval=2)
    def wait_for_object_clone_sizes(self, oid, expected_sizes):
        """Wait for LIST_SNAPS sizes on a data object (oldest clone first, head last)."""
        out = self.fs.rados(['--format=json', 'listsnaps', oid],
                            pool=self.fs.get_data_pool_name(),
                            stdout=BytesIO()).stdout.getvalue()
        sizes = [clone['size'] for clone in json.loads(out)['clones']]
        log.debug(f'listsnaps {oid}: sizes={sizes}')
        self.assertEqual(expected_sizes, sizes)

    def test_cephfs_mirror_blockdiff_empty_clones(self):
        """Blockdiff must handle an object that is empty on both sides of a snapshot.

        MDS truncation (TRIMTRUNC) leaves objects in place with size 0, and
        truncating such an object again under a newer snap context clones it
        even though it stays empty. LIST_SNAPS then returns adjacent entries
        of size 0. aggregate_snap_sets() treats an empty newer entry as a hole
        and falls back to the size of the older entry. That is 0 as well, so
        interval_set::insert() aborts the MDS on ceph_assert(len > 0).

        The file must cover the object in both snapshots, otherwise
        file_blockdiff() never scans it. mtimes are pinned so that snapdiff
        reports the file; see test_cephfs_mirror_sparse_file_sync().
        """
        self.setup_mount_b(mds_perm='rw')
        self.config_set('client.mirror',
                        'cephfs_mirror_blockdiff_min_file_size', 16777216)
        peer_spec = "client.mirror_remote@ceph"
        dir_name = 'd0'
        file_path = f'{dir_name}/f'
        object_size = 4194304
        num_objects = 8  # 32MB with the default layout

        def regrow_file(mtime):
            # Write to the last object only, leaving the others empty. fsync
            # gets the new size to the MDS before the snapshot is taken.
            self.mount_a.run_shell(['dd', 'if=/dev/urandom', f'of={file_path}',
                                    'bs=1M', 'seek=31', 'count=1',
                                    'conv=notrunc,fsync'])
            self.mount_a.run_shell(['touch', '-m', '-d', mtime, file_path])

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id,
                      peer_spec, self.secondary_fs_name)
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id,
                           f'/{dir_name}')

        self.mount_a.run_shell(['dd', 'if=/dev/urandom', f'of={file_path}',
                                'bs=1M', 'count=32', 'conv=fsync'])
        ino = self.mount_a.path_to_ino(file_path)
        oids = [f'{ino:x}.{objno:08x}' for objno in range(num_objects)]

        # No snapshots yet: the objects stay behind, empty and without clones.
        self.mount_a.run_shell(['truncate', '-s', '0', file_path])
        for oid in oids:
            self.wait_for_object_clone_sizes(oid, [0])

        regrow_file('2020-01-01 00:00:00 UTC')
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap_a'])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', 'snap_a', 1)
        self.verify_snapshot(dir_name, 'snap_a')

        # Truncating under snap_a clones the empty objects: [clone 0, head 0].
        self.mount_a.run_shell(['truncate', '-s', '0', file_path])
        for oid in oids[:-1]:
            self.wait_for_object_clone_sizes(oid, [0, 0])
        self.wait_for_object_clone_sizes(oids[-1], [object_size, 0])

        active_gid = self.fs.get_rank()['gid']

        regrow_file('2020-01-01 00:00:02 UTC')
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap_b'])

        # Without the fix, this incremental sync's blockdiff crashes the MDS,
        # so this times out: look for the assert in the MDS log.
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', 'snap_b', 2)
        self.verify_snapshot(dir_name, 'snap_b')
        self.assertEqual(active_gid, self.fs.get_rank()['gid'])

        self.remove_directory(self.primary_fs_name, self.primary_fs_id,
                              f'/{dir_name}')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_incremental_sync_with_directory_rename(self):
        """Unchanged descendants survive directory renames and replacements."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'directory_rename'
        old_dir = f'{dir_name}/dirB'
        new_dir = f'{dir_name}/dirB-renamed'
        renamed_file = 'sub/deeper/unchanged'
        renamed_contents = 'unchanged across directory rename'
        cross_old = f'{dir_name}/d1/X'
        cross_new = f'{dir_name}/d2/Y'
        cross_file = 'sub/deeper/unchanged'
        cross_contents = 'unchanged across parent directory rename'
        replacement_src = f'{dir_name}/replace/A'
        replacement_dst = f'{dir_name}/replace/B'
        replacement_file = 'sub/deeper/unchanged'
        replacement_contents = 'unchanged across same-name directory replacement'

        self.mount_a.run_shell([
            'mkdir', '-p', f'{old_dir}/sub/deeper', f'{cross_old}/sub/deeper',
            f'{dir_name}/d2', f'{replacement_src}/sub/deeper', replacement_dst])
        self.mount_a.write_file(f'{old_dir}/{renamed_file}', data=renamed_contents)
        self.mount_a.write_file(f'{cross_old}/{cross_file}', data=cross_contents)
        self.mount_a.write_file(f'{replacement_src}/{replacement_file}',
                                data=replacement_contents)
        self.mount_a.write_file(f'{replacement_dst}/old-only', data='stale data')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        def sync_and_verify(snap_name, snap_count):
            self.mount_a.run_shell(['sync'])
            self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])
            self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                        peer_spec, f'/{dir_name}', snap_name, snap_count)
            self.verify_snapshot(dir_name, snap_name)

        sync_and_verify('snap0', 1)

        self.mount_a.run_shell(['mv', old_dir, new_dir])
        sync_and_verify('snap1', 2)
        remote_snap = f'{dir_name}/.snap/snap1'
        self.assertNotIn('dirB', self.mount_b.ls(path=remote_snap))
        self.assertEqual(renamed_contents,
                         self.mount_b.read_file(f'{remote_snap}/dirB-renamed/{renamed_file}'))

        self.mount_a.run_shell(['mv', cross_old, cross_new])
        sync_and_verify('snap2', 3)
        self.assertEqual(cross_contents,
                         self.mount_b.read_file(
                             f'{dir_name}/.snap/snap2/d2/Y/{cross_file}'))

        self.mount_a.run_shell(['rm', '-rf', replacement_dst])
        self.mount_a.run_shell(['mv', replacement_src, replacement_dst])
        sync_and_verify('snap3', 4)
        remote_replacement = f'{dir_name}/.snap/snap3/replace/B'
        self.assertNotIn('old-only', self.mount_b.ls(path=remote_replacement))
        self.assertEqual(replacement_contents,
                         self.mount_b.read_file(
                             f'{remote_replacement}/{replacement_file}'))

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_incremental_sync_with_type_mixup(self):
        """ Test incremental snapshot synchronization with file type changes.

        The same filename exist as a different type in subsequent snapshot.
        This verifies if the mirror daemon can identify file type mismatch and
        sync snapshots.

              \    snap_0       snap_1      snap_2      snap_3
               \-----------------------------------------------
        file_x |   reg          sym         dir         reg
               |
        file_y |   dir          reg         sym         dir
               |
        file_z |   sym          dir         reg         sym
        """
        self.setup_mount_b(mds_perm='rw')
        typs = deque(['reg', 'dir', 'sym'])
        def cleanup_and_create_with_type(dirname, fnames):
            self.mount_a.run_shell_payload(f"rm -rf {dirname}/*")
            fidx = 0
            for t in typs:
                fname = f'{dirname}/{fnames[fidx]}'
                log.debug(f'file: {fname} type: {t}')
                if t == 'reg':
                    self.mount_a.run_shell(["touch", fname])
                    self.mount_a.write_file(fname, data=fname)
                elif t == 'dir':
                    self.mount_a.run_shell(["mkdir", fname])
                elif t == 'sym':
                    # verify ELOOP in mirror daemon
                    self.mount_a.run_shell(["ln", "-s", "..", fname])
                fidx += 1

        def verify_types(dirname, fnames, snap_name):
            tidx = 0
            for fname in fnames:
                t = self.mount_b.run_shell_payload(f"stat -c %F {dirname}/.snap/{snap_name}/{fname}").stdout.getvalue().strip()
                if typs[tidx] == 'reg':
                    self.assertEqual('regular file', t)
                elif typs[tidx] == 'dir':
                    self.assertEqual('directory', t)
                elif typs[tidx] == 'sym':
                    self.assertEqual('symbolic link', t)
                tidx += 1

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        self.mount_a.run_shell(["mkdir", "d0"])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')

        fnames = ['file_x', 'file_y', 'file_z']
        turns = 0
        while turns != len(typs):
            snapname = f'snap_{turns}'
            cleanup_and_create_with_type('d0', fnames)
            # dump perf counters
            res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
            vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
            self.mount_a.run_shell(['mkdir', f'd0/.snap/{snapname}'])
            self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                                   "client.mirror_remote@ceph", '/d0', snapname, turns+1)
            verify_types('d0', fnames, snapname)
            res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
            vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
            self.assertGreater(vafter["counters"]["snaps_synced"], vbefore["counters"]["snaps_synced"])

            # next type
            typs.rotate(1)
            turns += 1

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_sync_with_purged_snapshot(self):
        """Test snapshot synchronization in midst of snapshot deletes.

        Deleted the previous snapshot when the mirror daemon is figuring out
        incremental differences between current and previous snapshot. The
        mirror daemon should identify the purge and switch to using remote
        comparison to sync the snapshot (in the next iteration of course).
        """

        self.setup_mount_b(mds_perm='rw')
        repo = 'ceph-qa-suite'
        repo_dir = 'ceph_repo'
        repo_path = f'{repo_dir}/{repo}'

        def clone_repo():
            self.mount_a.run_shell([
                'git', 'clone', '--branch', 'giant',
                f'http://github.com/ceph/{repo}', repo_path])

        def exec_git_cmd(cmd_list):
            self.mount_a.run_shell(['git', '--git-dir', f'{self.mount_a.mountpoint}/{repo_path}/.git', *cmd_list])

        self.mount_a.run_shell(["mkdir", repo_dir])
        clone_repo()

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{repo_path}')
        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vfirst = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.mount_a.run_shell(['mkdir', f'{repo_path}/.snap/snap_a'])

        # full copy, takes time
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", f'/{repo_path}', 'snap_a', 1)
        self.verify_snapshot(repo_path, 'snap_a')
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vsecond = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vsecond["counters"]["snaps_synced"], vfirst["counters"]["snaps_synced"])

        # create some diff
        num = random.randint(60, 100)
        log.debug(f'resetting to HEAD~{num}')
        exec_git_cmd(["reset", "--hard", f'HEAD~{num}'])

        self.mount_a.run_shell(['mkdir', f'{repo_path}/.snap/snap_b'])

        time.sleep(15)
        self.mount_a.run_shell(['rmdir', f'{repo_path}/.snap/snap_a'])

        # incremental copy but based on remote dir_root
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", f'/{repo_path}', 'snap_b', 2)
        self.verify_snapshot(repo_path, 'snap_b')
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vthird = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vthird["counters"]["snaps_synced"], vsecond["counters"]["snaps_synced"])

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_peer_add_primary(self):
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # try adding the primary file system as a peer to secondary file
        # system
        try:
            self.peer_add(self.secondary_fs_name, self.secondary_fs_id, "client.mirror_remote@ceph", self.primary_fs_name, check_perf_counter=False)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError('invalid errno when adding a primary file system')
        else:
            raise RuntimeError('adding peer should fail')

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_cancel_mirroring_and_readd(self):
        """
        Test adding a directory path for synchronization post removal of already added directory paths

        ... to ensure that synchronization of the newly added directory path functions
        as expected. Note that we schedule three (3) directories for mirroring to ensure
        that all replayer threads (3 by default) in the mirror daemon are busy.
        """
        self.setup_mount_b(mds_perm='rw')
        # create some large files in 3 directories to snap
        self.mount_a.run_shell(["mkdir", "d0"])
        self.mount_a.run_shell(["mkdir", "d1"])
        self.mount_a.run_shell(["mkdir", "d2"])
        for i in range(4):
            filename = f'file.{i}'
            self.mount_a.write_n_mb(os.path.join('d0', filename), 1024)
            self.mount_a.write_n_mb(os.path.join('d1', filename), 1024)
            self.mount_a.write_n_mb(os.path.join('d2', filename), 1024)

        log.debug('enabling mirroring')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        log.debug('adding directory paths')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d2')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vbefore = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        # take snapshots
        log.debug('taking snapshots')
        snap_name = "snap0"
        self.mount_a.run_shell(["mkdir", f"d0/.snap/{snap_name}"])
        self.mount_a.run_shell(["mkdir", f"d1/.snap/{snap_name}"])
        self.mount_a.run_shell(["mkdir", f"d2/.snap/{snap_name}"])

        log.debug('checking snap in progress')
        peer_spec = "client.mirror_remote@ceph"
        peer_uuid = self.get_peer_uuid(peer_spec)
        with safe_while(sleep=3, tries=100, action=f'wait for status: {peer_spec}') as proceed:
            while proceed():
                res = self.mirror_daemon_command(f'peer status for fs: {self.primary_fs_name}',
                                                 'fs', 'mirror', 'peer', 'status',
                                                 f'{self.primary_fs_name}@{self.primary_fs_id}',
                                                 peer_uuid)
                if ('syncing' == self.peer_dir_status(res, '/d0', peer_uuid)['state'] and
                    'syncing' == self.peer_dir_status(res, '/d1', peer_uuid)['state'] and
                    'syncing' == self.peer_dir_status(res, '/d2', peer_uuid)['state']):
                    break

        log.debug('removing directory 1')
        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        log.debug('removing directory 2')
        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        log.debug('removing directory 3')
        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d2')

        # Wait a while for the sync backoff
        self.check_peer_status_empty(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph")

        log.debug('removing snapshots')
        self.mount_a.run_shell(["rmdir", f"d0/.snap/{snap_name}"])
        self.mount_a.run_shell(["rmdir", f"d1/.snap/{snap_name}"])
        self.mount_a.run_shell(["rmdir", f"d2/.snap/{snap_name}"])

        for i in range(4):
            filename = f'file.{i}'
            log.debug(f'deleting {filename}')
            self.mount_a.run_shell(["rm", "-f", os.path.join('d0', filename)])
            self.mount_a.run_shell(["rm", "-f", os.path.join('d1', filename)])
            self.mount_a.run_shell(["rm", "-f", os.path.join('d2', filename)])

        log.debug('creating new files...')
        self.mount_a.create_n_files('d0/file', 50, sync=True)
        self.mount_a.create_n_files('d1/file', 50, sync=True)
        self.mount_a.create_n_files('d2/file', 50, sync=True)

        log.debug('adding directory paths')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d2')

        log.debug('creating new snapshots...')
        self.mount_a.run_shell(["mkdir", f"d0/.snap/{snap_name}"])
        self.mount_a.run_shell(["mkdir", f"d1/.snap/{snap_name}"])
        self.mount_a.run_shell(["mkdir", f"d2/.snap/{snap_name}"])

        # Wait for the threads to finish
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d0', f'{snap_name}', 1)
        self.verify_snapshot('d0', f'{snap_name}')

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d1', f'{snap_name}', 1)
        self.verify_snapshot('d1', f'{snap_name}')

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/d2', f'{snap_name}', 1)
        self.verify_snapshot('d2', f'{snap_name}')
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vafter = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        self.assertGreater(vafter["counters"]["snaps_synced"], vbefore["counters"]["snaps_synced"])

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_local_and_remote_dir_root_mode(self):
        self.setup_mount_b(mds_perm='rw')
        self.mount_a.run_shell(["mkdir", "l1"])
        self.mount_a.run_shell(["mkdir", "l1/.snap/snap0"])
        self.mount_a.run_shell(["chmod", "go-rwx", "l1"])

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/l1')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, "client.mirror_remote@ceph", self.secondary_fs_name)

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               "client.mirror_remote@ceph", '/l1', 'snap0', 1)
        # dump perf counters
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
        vmirror_peers = res[TestMirroring.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_PEER][0]
        snaps_synced = vmirror_peers["counters"]["snaps_synced"]
        self.assertEqual(snaps_synced, 1, f"Mismatch snaps_synced: {snaps_synced} vs 1")

        mode_local = self.mount_a.run_shell(["stat", "--format=%A", "l1"]).stdout.getvalue().strip()
        mode_remote = self.mount_b.run_shell(["stat", "--format=%A", "l1"]).stdout.getvalue().strip()

        self.assertTrue(mode_local == mode_remote, f"mode mismatch, local mode: {mode_local}, remote mode: {mode_remote}")

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.mount_a.run_shell(["rmdir", "l1/.snap/snap0"])
        self.mount_a.run_shell(["rmdir", "l1"])

    def test_get_set_mirror_dirty_snap_id(self):
        """
        That get/set ceph.mirror.dirty_snap_id attribute succeeds in a remote filesystem.
        """
        self.setup_mount_b(mds_perm='rw')
        log.debug('setting ceph.mirror.dirty_snap_id attribute')
        self.mount_b.run_shell(["mkdir", "-p", "d1/d2/d3"])
        attr = str(random.randint(1, 10))
        self.mount_b.setfattr("d1/d2/d3", "ceph.mirror.dirty_snap_id", attr)
        log.debug('getting ceph.mirror.dirty_snap_id attribute')
        val = self.mount_b.getfattr("d1/d2/d3", "ceph.mirror.dirty_snap_id")
        self.assertEqual(attr, val, f"Mismatch for ceph.mirror.dirty_snap_id value: {attr} vs {val}")

    def test_cephfs_mirror_remote_snap_corrupt_fails_synced_snapshot(self):
        """
        That making changes to the remote .snap directory shows 'peer status' state: "failed"
        for a synced snapshot and then restores to "idle" when those changes are reverted.
        """
        self.setup_mount_b(mds_perm='rwps')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)
        dir_name = 'd0'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        # take a snapshot
        snap_name = "snap_a"
        expected_snap_count = 1
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])

        # confirm snapshot synced and status 'idle'
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap_name, expected_snap_count)

        remote_snap_name = 'snap_b'
        remote_snap_path = f'{dir_name}/.snap/{remote_snap_name}'
        failure_reason = f"remote fs snapshot '{remote_snap_name}' has invalid metadata"
        dir_name = f'/{dir_name}'

        # create a directory in the remote fs and check status 'failed'
        self.mount_b.run_shell(['sudo', 'mkdir', remote_snap_path], omit_sudo=False)
        peer_uuid = self.get_peer_uuid(peer_spec)
        with safe_while(sleep=2, tries=100, action=f'wait for failed status: {peer_spec}') as proceed:
            while proceed():
                res = self.mirror_daemon_command(f'peer status for fs: {self.primary_fs_name}',
                                                 'fs', 'mirror', 'peer', 'status',
                                                 f'{self.primary_fs_name}@{self.primary_fs_id}', peer_uuid)
                dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
                if('failed' == dir_stat['state'] and \
                   failure_reason == dir_stat.get('failure_reason', {}) and \
                   snap_name == dir_stat['last_synced_snap']['name'] and \
                   expected_snap_count == dir_stat['snaps_synced']):
                    self.assert_last_synced_snap_metrics(dir_stat['last_synced_snap'])
                    self.assertEqual(
                        self.get_directory_perf_counters(dir_name, peer_uuid)['dir_state'], 2)
                    break
        # remove the directory in the remote fs and check status restores to 'idle'
        self.mount_b.run_shell(['sudo', 'rmdir', remote_snap_path], omit_sudo=False)
        with safe_while(sleep=2, tries=100, action=f'wait for idle status: {peer_spec}') as proceed:
            while proceed():
                res = self.mirror_daemon_command(f'peer status for fs: {self.primary_fs_name}',
                                                 'fs', 'mirror', 'peer', 'status',
                                                 f'{self.primary_fs_name}@{self.primary_fs_id}', peer_uuid)
                dir_stat = self.peer_dir_status(res, dir_name, peer_uuid)
                if('idle' == dir_stat['state'] and 'failure_reason' not in dir_stat and \
                   snap_name == dir_stat['last_synced_snap']['name'] and \
                   expected_snap_count == dir_stat['snaps_synced']):
                    self.assert_last_synced_snap_metrics(dir_stat['last_synced_snap'])
                    break
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_peer_status_last_synced_metrics(self):
        """Peer status last_synced_snap reports new sync timing and size metrics."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)

        dir_name = 'metrics_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 50, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap_name = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap_name, 1)

        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {self.primary_fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{self.primary_fs_name}@{self.primary_fs_id}',
                                         peer_uuid)
        self.assert_last_synced_snap_metrics(
            self.peer_dir_status(res, f'/{dir_name}', peer_uuid)['last_synced_snap'])
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_peer_status_syncing_progress_metrics(self):
        """Peer status current_syncing_snap reports sync progress metrics."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)

        dir_name = 'd0'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 3000, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap0 = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap0}'])
        self.check_peer_syncing_progress_metrics(
            self.primary_fs_name, self.primary_fs_id, peer_spec, f'/{dir_name}',
            snap0, sync_mode='full')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', snap0, 1)

        self.mount_a.write_n_mb(os.path.join(dir_name, 'file.0'), 1)
        self.mount_a.create_n_files(f'{dir_name}/snapdiff_file', 3000, sync=True)
        snap1 = 'snap1'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap1}'])
        self.check_peer_syncing_progress_metrics(
            self.primary_fs_name, self.primary_fs_id, peer_spec, f'/{dir_name}',
            snap1, sync_mode='delta')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', snap1, 2)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_directory_perf_counters_registration(self):
        """counter dump exposes cephfs_mirror_directory per mirrored path."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)
        self.mount_a.run_shell(['mkdir', 'd0', 'd1'])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1', check_perf_counter=False)

        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}',
                                         'counter', 'dump')
        self.assertIn(self.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_DIRECTORY, res)
        dirs = {e['labels']['directory']
                for e in res[self.PERF_COUNTER_KEY_NAME_CEPHFS_MIRROR_DIRECTORY]
                if e['labels'].get('peer_uuid') == peer_uuid}
        self.assertEqual(dirs, {'/d0', '/d1'})
        self.assert_directory_perf_labels(
            self.directory_perf_entry(res, '/d0', peer_uuid)['labels'], '/d0', peer_uuid)

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        with safe_while(sleep=2, tries=30,
                        action='wait for directory perf counter removal') as proceed:
            while proceed():
                res = self.mirror_daemon_command(
                    f'counter dump for fs: {self.primary_fs_name}', 'counter', 'dump')
                if self.directory_perf_entry(res, '/d0', peer_uuid) is None:
                    break
        res = self.mirror_daemon_command(f'counter dump for fs: {self.primary_fs_name}',
                                         'counter', 'dump')
        self.assertIsNotNone(self.directory_perf_entry(res, '/d1', peer_uuid))
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_directory_perf_counters_syncing(self):
        """counter dump current_* gauges update while a snapshot is syncing."""
        self.setup_mount_b(mds_perm='rw')
        self.config_set('client.mirror', 'cephfs_mirror_tick_interval', 1)
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)

        dir_name = 'd0'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 3000, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap0 = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap0}'])
        self.check_directory_perf_syncing(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_spec,
            sync_mode='full')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', snap0, 1)

        self.mount_a.write_n_mb(os.path.join(dir_name, 'file.0'), 1)
        self.mount_a.create_n_files(f'{dir_name}/snapdiff_file', 3000, sync=True)
        snap1 = 'snap1'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap1}'])
        self.check_directory_perf_syncing(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_spec,
            sync_mode='delta')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', snap1, 2)

        peer_uuid = self.get_peer_uuid(peer_spec)
        idle = self.get_directory_perf_counters(f'/{dir_name}', peer_uuid)
        self.assertEqual(idle['dir_state'], 0)
        self.assertEqual(idle['current_snap_id'], 0)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_directory_perf_counters_last_sync_and_summary(self):
        """counter dump last_* and snaps_* gauges reflect completed directory sync."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)

        dir_name = 'metrics_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 50, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap_name = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap_name, 1)

        peer_uuid = self.get_peer_uuid(peer_spec)
        self.assert_idle_directory_last_sync_perf(
            self.get_directory_perf_counters(f'/{dir_name}', peer_uuid))
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_sync_already_existing_snapshots(self):
        """
        That mirroring syncs the already existing snapshot correctly.
        """
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)

        dir_name = 'dir'

        # make some change in the fs and take a snapshot
        snap_a = "snap_a"
        self.mount_a.run_shell(['mkdir', '-p', f'{dir_name}/d1'])
        self.mount_a.write_n_mb(os.path.join(f'{dir_name}/d1', 'file1'), 1)
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_a}'])

        # make some more changes in the fs and take another snapshot
        snap_b = "snap_b"
        self.mount_a.write_n_mb(os.path.join(f'{dir_name}/d1', 'file2'), 1)
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_b}'])

        # make another change in the fs and don't take snapshot
        self.mount_a.run_shell(['rm', f'{dir_name}/d1/file2'])

        # add the directory for mirroring
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        # confirm snapshot synced and status 'idle'
        expected_snap_count = 2
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap_b, expected_snap_count)
        self.verify_snapshot(dir_name, snap_a)
        self.verify_snapshot(dir_name, snap_b)
        self.remove_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_multithread_snapshot_starvation(self):
        """
        Test that newly added mirrored directories are starved until the current syncing one is completed.

        ... when multiple directories are mirrored, with cephfs_mirror_distribute_datasync_threads option
        disabled, validate that the newly added mirrored directory snapshots are starved until the current
        syncing one is completed.
        """
        self.setup_mount_b(mds_perm='rw')
        peer_spec = "client.mirror_remote@ceph"

        # create 3 directories to snap
        self.mount_a.run_shell(["mkdir", "d0"])
        self.mount_a.run_shell(["mkdir", "d1"])
        self.mount_a.run_shell(["mkdir", "d2"])

        # Create d1, d2 with small number of files and d0 with large number of files
        self.mount_a.create_n_files("d0/myfile", 10000)
        self.mount_a.create_n_files("d1/myfile", 100)
        self.mount_a.create_n_files("d2/myfile", 100)

        log.debug('enabling mirroring')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        # disable distribute_datasync_threads options
        log.debug('disabling cephfs_mirror_distribute_datasync_threads config')
        self.config_set('client.mirror', 'cephfs_mirror_distribute_datasync_threads', 'false')

        log.debug('adding directory paths')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d2')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)

        # take /d0 snapshot first, so that it starts syncing
        log.debug('take /d0 snapshot first')
        snap_name = "snap0"
        self.mount_a.run_shell(["mkdir", f"d0/.snap/{snap_name}"])
        log.debug('checking /d0/.snap/snap0 in progress')
        self.check_peer_snap_in_progress(self.primary_fs_name, self.primary_fs_id,
                                         peer_spec, '/d0', 'snap0')

        # now that /d0 is in progress, take snaps of /d1 and /d2.
        self.mount_a.run_shell(["mkdir", f"d1/.snap/{snap_name}"])
        self.mount_a.run_shell(["mkdir", f"d2/.snap/{snap_name}"])

        # Wait for d0, d1, d2 to finish sync
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id, peer_spec, '/d2', 'snap0', 1)
        self.verify_snapshot('d2', 'snap0')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id, peer_spec, '/d1', 'snap0', 1)
        self.verify_snapshot('d1', 'snap0')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id, peer_spec, '/d0', 'snap0', 1)
        self.verify_snapshot('d0', 'snap0')

        # Even though /d1 and /d2 had only 100 files and added while d0 is already syncing, with
        # cephfs_mirror_distribute_datasync_threads option disabled, /d1 and /d2 syncs after /d0
        # proving the starvation
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {self.primary_fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{self.primary_fs_name}@{self.primary_fs_id}',
                                         peer_uuid)
        d0_sync_time_stamp = parse_sync_time_stamp(
            self.peer_dir_status(res, '/d0', peer_uuid)['last_synced_snap']['sync_time_stamp'])
        d1_sync_time_stamp = parse_sync_time_stamp(
            self.peer_dir_status(res, '/d1', peer_uuid)['last_synced_snap']['sync_time_stamp'])
        d2_sync_time_stamp = parse_sync_time_stamp(
            self.peer_dir_status(res, '/d2', peer_uuid)['last_synced_snap']['sync_time_stamp'])

        self.assertGreaterEqual(d1_sync_time_stamp, d0_sync_time_stamp)
        self.assertGreaterEqual(d2_sync_time_stamp, d0_sync_time_stamp)

        self.config_set('client.mirror', 'cephfs_mirror_distribute_datasync_threads', 'true')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_multithread_snapshot_no_starvation(self):
        """
        Test that newly added mirrored directories are not starved until the current syncing one is completed.

        ... when multiple directories are mirrored, with cephfs_mirror_distribute_datasync_threads option
        enabled, validate that the newly added mirrored directory snapshots are not starved until the current
        one is completed.
        """
        self.setup_mount_b(mds_perm='rw')
        peer_spec = "client.mirror_remote@ceph"

        # create 3 directories to snap
        self.mount_a.run_shell(["mkdir", "d0"])
        self.mount_a.run_shell(["mkdir", "d1"])
        self.mount_a.run_shell(["mkdir", "d2"])

        # Idea is d1, d2 with small number of files should not starve while d0 is syncing
        self.mount_a.create_n_files("d0/myfile", 10000)
        self.mount_a.create_n_files("d1/myfile", 100)
        self.mount_a.create_n_files("d2/myfile", 100)

        log.debug('enabling mirroring')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        # distribute_datasync_threads for fair scheduling of sync threads is enabled by default
        log.debug('cephfs_mirror_distribute_datasync_threads config is enabled by default...')

        log.debug('adding directory paths')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d2')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)

        # take /d0 snapshot first, so that it starts syncing
        log.debug('take /d0 snapshot first')
        snap_name = "snap0"
        self.mount_a.run_shell(["mkdir", f"d0/.snap/{snap_name}"])
        log.debug('checking /d0/.snap/snap0 in progress')
        self.check_peer_snap_in_progress(self.primary_fs_name, self.primary_fs_id,
                                         peer_spec, '/d0', 'snap0')

        # now that /d0 is in progress, take snaps of /d1 and /d2.
        self.mount_a.run_shell(["mkdir", f"d1/.snap/{snap_name}"])
        self.mount_a.run_shell(["mkdir", f"d2/.snap/{snap_name}"])

        # Wait for d0, d1, d2 to finish sync
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id, peer_spec, '/d2', 'snap0', 1)
        self.verify_snapshot('d2', 'snap0')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id, peer_spec, '/d1', 'snap0', 1)
        self.verify_snapshot('d1', 'snap0')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id, peer_spec, '/d0', 'snap0', 1)
        self.verify_snapshot('d0', 'snap0')

        # since /d1 and /d2 had only 100 files and added while d0 is already syncing, with
        # cephfs_mirror_distribute_datasync_threads option enabled, /d1 and /d2 should have synced ahead of /d0
        peer_uuid = self.get_peer_uuid(peer_spec)
        res = self.mirror_daemon_command(f'peer status for fs: {self.primary_fs_name}',
                                         'fs', 'mirror', 'peer', 'status',
                                         f'{self.primary_fs_name}@{self.primary_fs_id}',
                                         peer_uuid)
        d0_sync_time_stamp = parse_sync_time_stamp(
            self.peer_dir_status(res, '/d0', peer_uuid)['last_synced_snap']['sync_time_stamp'])
        d1_sync_time_stamp = parse_sync_time_stamp(
            self.peer_dir_status(res, '/d1', peer_uuid)['last_synced_snap']['sync_time_stamp'])
        d2_sync_time_stamp = parse_sync_time_stamp(
            self.peer_dir_status(res, '/d2', peer_uuid)['last_synced_snap']['sync_time_stamp'])

        self.assertLess(d1_sync_time_stamp, d0_sync_time_stamp)
        self.assertLess(d2_sync_time_stamp, d0_sync_time_stamp)

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_multithread_snapshot_only_dirs_sync(self):
        """
        Test that snapshot containing only directories sync and doesn't hang.

        ... When snapshot containing only directories and no files, are queued for syncing, the sync hangs in following scenario.
            1. Configure say /d0 and /d1 for mirroring.
            2. Create around 10k files in /d0
            3. Create a single dir say /d1/dir0 or nothing
            4. snapshot /d0 and wait for status to change to 'syncing'
            5. Now, snapshot /d1.

        The /d1 snapshot will be stuck in syncing for ever.
        See tracker https://tracker.ceph.com/issues/75804 for more details.
        """
        self.setup_mount_b(mds_perm='rw')
        peer_spec = "client.mirror_remote@ceph"

        # create 2 directories to snap
        self.mount_a.run_shell(["mkdir", "d0"])
        self.mount_a.run_shell(["mkdir", "d1"])

        self.mount_a.create_n_files("d0/myfile", 10000)
        self.mount_a.run_shell(["mkdir", "d1/dir0"])

        log.debug('enabling mirroring')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        # The issue happens when the snapshot's syncm object is waiting for datasync threads
        # at syncm_q and doesn't hit if syncm object is waiting at syncm's data queue for files.
        # This can be achieved with the following.
        #  1. Create more files (10k) for /d0 -
        #       This provides enough time for /d1's crawl to finish before datasync threads picks
        #       up /d1 for syncing. If the crawl is not finished when data sync threads are available,
        #       it will go and wait for files at syncm's data queue.
        #  2. Disable distribute_datasync_threads options. This guarantees that the /d1
        #       is not picked up for syncing before it's crawling is finished and provides enough
        #       window for the /d1's crawling to finish as all threads are busy syncing /d0's
        #       10k files
        log.debug('disabling cephfs_mirror_distribute_datasync_threads config')
        self.config_set('client.mirror', 'cephfs_mirror_distribute_datasync_threads', 'false')

        log.debug('adding directory paths')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d1')
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec, self.secondary_fs_name)

        # take /d0 snapshot first, so that it starts syncing
        log.debug('take /d0 snapshot first')
        snap_name = "snap0"
        self.mount_a.run_shell(["mkdir", f"d0/.snap/{snap_name}"])
        log.debug('checking /d0/.snap/snap0 in progress')
        self.check_peer_snap_in_progress(self.primary_fs_name, self.primary_fs_id,
                                         peer_spec, '/d0', 'snap0')

        # now that /d0 is in progress, take snaps of /d1
        self.mount_a.run_shell(["mkdir", f"d1/.snap/{snap_name}"])

        # Wait for d0, d1
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id, peer_spec, '/d0', 'snap0', 1)
        self.verify_snapshot('d0', 'snap0')
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id, peer_spec, '/d1', 'snap0', 1)
        self.verify_snapshot('d1', 'snap0')

        self.config_set('client.mirror', 'cephfs_mirror_distribute_datasync_threads', 'true')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_matches_asok_idle(self):
        """Mgr snapshot mirror status matches asok peer status after sync."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'mgr_status_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 50, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap_name = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap_name, 1)

        peer_uuid = self.get_peer_uuid(peer_spec)
        self.check_mgr_dir_stat_matches_asok(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_uuid)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_matches_asok_syncing(self):
        """Mgr snapshot mirror status matches asok peer status during sync."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'mgr_sync_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 8000, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap_name = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])
        self.check_peer_syncing_progress_metrics(
            self.primary_fs_name, self.primary_fs_id, peer_spec, f'/{dir_name}',
            snap_name, sync_mode='full')

        peer_uuid = self.get_peer_uuid(peer_spec)
        self.check_mgr_dir_stat_matches_asok(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_uuid)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_default_idle_new_dir(self):
        """Mgr status reports default idle metrics for a newly added directory."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'mgr_default_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        peer_uuid = self.get_peer_uuid(peer_spec)
        mgr_stat = self.dir_status_from_mgr(
            self.primary_fs_name, f'/{dir_name}', peer_uuid)
        self.assert_default_idle_dir_stat(mgr_stat)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_stale_after_daemon_stop(self):
        """Mgr status marks frozen omap syncing progress as stale."""
        self.setup_mount_b(mds_perm='rw')
        self.mount_a.run_shell(["mkdir", "d0"])
        for i in range(8):
            self.mount_a.write_n_mb(os.path.join('d0', f'file.{i}'), 1024)

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        self.mount_a.run_shell(["mkdir", "d0/.snap/snap0"])
        self.check_peer_snap_in_progress(self.primary_fs_name, self.primary_fs_id,
                                         peer_spec, '/d0', 'snap0')

        peer_uuid = self.get_peer_uuid(peer_spec)
        # Wait for live metrics to reach omap before freezing the daemon.
        # Stale detection requires a persisted _instance_id; without an omap
        # write the mgr reports default idle metrics instead of stale.
        mgr_syncing = False
        with safe_while(sleep=2, tries=30,
                        action='wait for omap syncing metrics') as proceed:
            while proceed():
                mgr_stat = self.dir_status_from_mgr(
                    self.primary_fs_name, '/d0', peer_uuid)
                if mgr_stat.get('state') == 'syncing':
                    mgr_syncing = True
                    break
        self.assertTrue(
            mgr_syncing,
            'mgr never reported syncing before SIGSTOP; '
            f'last mgr stat: {mgr_stat}')

        pid = self.get_mirror_daemon_pid()
        log.debug(f'SIGSTOP to cephfs-mirror pid {pid}')
        self.mount_a.run_shell(['kill', '-SIGSTOP', pid])
        try:
            # InstanceWatcher INSTANCE_TIMEOUT is 30s; allow extra time for
            # the mgr notify loop to age out the frozen instance.
            time.sleep(40)
            self.check_mgr_dir_stat_stale(
                self.primary_fs_name, '/d0', peer_uuid)
        finally:
            log.debug('SIGCONT to cephfs-mirror')
            self.mount_a.run_shell(['kill', '-SIGCONT', pid])

        # wait for restart mirror on blocklist
        time.sleep(60)
        with safe_while(sleep=2, tries=20,
                        action='wait for mirror daemon recovery after SIGSTOP') as proceed:
            while proceed():
                if not self.get_mirror_rados_addr(self.primary_fs_name,
                                                   self.primary_fs_id):
                    continue
                res = self.mirror_daemon_command(
                    f'mirror status for fs: {self.primary_fs_name}',
                    'fs', 'mirror', 'status',
                    f'{self.primary_fs_name}@{self.primary_fs_id}')
                if 'snap_dirs' in res:
                    break

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, '/d0')
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_no_peers(self):
        """Mgr status returns empty metrics when no peers are configured."""
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        res = self.mgr_mirror_status(self.primary_fs_name)
        self.assertEqual(res, {'metrics': {}})
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_sync_stat_omap_removed_on_peer_remove(self):
        """peer_remove purges persisted sync-stat omap entries for the peer."""
        peer_spec, peer_uuid, _dir_path = self.setup_sync_stat_omap(
            dir_name='sync_stat_omap_peer_remove')
        self.peer_remove(self.primary_fs_name, self.primary_fs_id, peer_spec, False)
        self.assert_sync_stat_omap_keys_removed(
            self.primary_fs_name, peer_uuid)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_cephfs_mirror_sync_stat_omap_removed_on_disable(self):
        """mirror disable purges persisted sync-stat omap entries."""
        _peer_spec, peer_uuid, _dir_path = self.setup_sync_stat_omap(
            dir_name='sync_stat_omap_disable')
        keys_before = self.list_sync_stat_omap_keys(
            self.primary_fs_name, peer_uuid)
        self.assertTrue(keys_before)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        self.assert_sync_stat_omap_keys_removed(self.primary_fs_name)

    def test_cephfs_mirror_sync_stat_omap_preserved_on_restart(self):
        """Daemon restart preserves persisted sync-stat omap entries."""
        peer_spec, peer_uuid, dir_path = self.setup_sync_stat_omap(
            dir_name='sync_stat_omap_restart')
        keys_before = self.list_sync_stat_omap_keys(
            self.primary_fs_name, peer_uuid)
        self.assertTrue(keys_before)
        self.restart_mirror_daemon()
        self.wait_sync_stat_omap_key(
            self.primary_fs_name, peer_uuid, dir_path)
        keys_after = self.list_sync_stat_omap_keys(
            self.primary_fs_name, peer_uuid)
        self.assertEqual(set(keys_before), set(keys_after))
        self.remove_directory(self.primary_fs_name, self.primary_fs_id,
                              dir_path)
        self.peer_remove(self.primary_fs_name, self.primary_fs_id, peer_spec)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_errors(self):
        """Mgr status returns expected errors for invalid inputs."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'mgr_err_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        try:
            self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "status",
                                     "nonexistent_fs_name")
        except CommandFailedError as ce:
            if ce.exitstatus != errno.ENOENT:
                raise RuntimeError(-errno.ENOENT,
                                   'incorrect error for unknown filesystem')
        else:
            raise RuntimeError(-errno.ENOENT, 'expected unknown filesystem to fail')

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')
        self.peer_remove(self.primary_fs_name, self.primary_fs_id, peer_spec)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        try:
            self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "status",
                                     self.primary_fs_name)
        except CommandFailedError as ce:
            if ce.exitstatus != errno.EINVAL:
                raise RuntimeError(-errno.EINVAL,
                                   'incorrect error for non-mirrored filesystem')
        else:
            raise RuntimeError(-errno.EINVAL, 'expected non-mirrored fs to fail')

        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        try:
            self.get_ceph_cmd_stdout("fs", "snapshot", "mirror", "status",
                                     self.primary_fs_name, '/not_mirrored')
        except CommandFailedError as ce:
            if ce.exitstatus != errno.ENOENT:
                raise RuntimeError(-errno.ENOENT,
                                   'incorrect error for unknown directory')
        else:
            raise RuntimeError(-errno.ENOENT, 'expected unknown directory to fail')

        try:
            self.get_ceph_cmd_stdout(
                "fs", "snapshot", "mirror", "status",
                self.primary_fs_name, f'/{dir_name}',
                '--peer_uuid=00000000-0000-0000-0000-000000000000')
        except CommandFailedError as ce:
            if ce.exitstatus != errno.ENOENT:
                raise RuntimeError(-errno.ENOENT,
                                   'incorrect error for unknown peer')
        else:
            raise RuntimeError(-errno.ENOENT, 'expected unknown peer to fail')

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_filter_scopes(self):
        """Mgr status filters by filesystem, directory, and peer scope."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        for dir_name in ('mgr_f0', 'mgr_f1'):
            self.mount_a.run_shell(['mkdir', dir_name])
            self.mount_a.create_n_files(f'{dir_name}/file', 50, sync=True)
            self.add_directory(self.primary_fs_name, self.primary_fs_id,
                              f'/{dir_name}')
            self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap0'])

        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, '/mgr_f0', 'snap0', 1)
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, '/mgr_f1', 'snap0', 1)

        peer_uuid = self.get_peer_uuid(peer_spec)
        full_res = self.mgr_mirror_status(self.primary_fs_name)
        self.assertIn('/mgr_f0', full_res['metrics'])
        self.assertIn('/mgr_f1', full_res['metrics'])

        dir_res = self.mgr_mirror_status(self.primary_fs_name, '/mgr_f0')
        self.assertEqual(set(dir_res['metrics'].keys()), {'/mgr_f0'})

        peer_res = self.mgr_mirror_status(
            self.primary_fs_name, '/mgr_f0', peer_uuid)
        self.assertEqual(set(peer_res['metrics'].keys()), {'/mgr_f0'})
        self.assertIn(peer_uuid, peer_res['metrics']['/mgr_f0']['peer'])
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_survives_daemon_restart(self):
        """Mgr status keeps persisted last_synced_snap and resets session counters after restart."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'mgr_restart_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 3000, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap0 = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap0}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap0, 1)

        for i in range(5):
            self.mount_a.write_n_mb(os.path.join(dir_name, f'more_file.{i}'), 1)

        snap1 = 'snap1'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap1}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap1, 2)

        self.mount_a.run_shell(['rmdir', f'{dir_name}/.snap/{snap0}'])
        self.check_peer_status_deleted_snap(self.primary_fs_name, self.primary_fs_id,
                                            peer_spec, f'/{dir_name}', 1)
        snap_list = self.mount_b.ls(path=f'{dir_name}/.snap')
        self.assertNotIn(snap0, snap_list)

        snap2 = 'snap2'
        self.mount_a.run_shell(['mv', f'{dir_name}/.snap/{snap1}',
                                f'{dir_name}/.snap/{snap2}'])
        self.check_peer_status_renamed_snap(self.primary_fs_name, self.primary_fs_id,
                                            peer_spec, f'/{dir_name}', 1)
        snap_list = self.mount_b.ls(path=f'{dir_name}/.snap')
        self.assertNotIn(snap1, snap_list)
        self.assertIn(snap2, snap_list)
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap2, 2)

        peer_uuid = self.get_peer_uuid(peer_spec)
        before = self.dir_status_from_mgr(
            self.primary_fs_name, f'/{dir_name}', peer_uuid)
        self.assertEqual(before['snaps_synced'], 2)
        self.assertEqual(before['snaps_deleted'], 1)
        self.assertEqual(before['snaps_renamed'], 1)
        self.assertEqual(before['last_synced_snap']['name'], snap2)

        self.restart_mirror_daemon()
        self.wait_for_mirror_daemon_recovery(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_uuid)
        self.check_mgr_and_asok_session_counters_zero(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_uuid)

        after = self.dir_status_from_mgr(
            self.primary_fs_name, f'/{dir_name}', peer_uuid)
        self.assertEqual(after['last_synced_snap']['name'],
                         before['last_synced_snap']['name'])
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def _sync_stat_omap_key(self, fs_name, peer_uuid, dir_path):
        return f'sync_stat/{fs_name}/{peer_uuid}/{dir_path.lstrip("/")}'

    def _get_sync_stat_omap(self, peer_uuid, dir_path):
        key = self._sync_stat_omap_key(self.primary_fs_name, peer_uuid, dir_path)
        raw = self.fs.radosmo(['getomapval', 'cephfs_mirror', key, '-'])
        return key, json.loads(raw)

    def _set_sync_stat_omap(self, key, stat):
        payload = json.dumps(stat).encode('utf-8')
        self.fs.radosm(['setomapval', 'cephfs_mirror', key],
                       stdin=BytesIO(payload))

    def test_cephfs_mirror_survives_corrupt_sync_stat_omap(self):
        """Mirror daemon must not crash when loading corrupt sync-stat omap.

        Stop the daemon, rewrite last_synced_snap with bad types/values
        (strings, negative ints, out-of-range timestamp) that must be
        ignored rather than restoring bogus stats or aborting, then
        restart. The daemon should come back and keep syncing.
        """
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'corrupt_sync_stat_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 50, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap0 = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap0}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap0, 1)

        peer_uuid = self.get_peer_uuid(peer_spec)
        key, stat = self._get_sync_stat_omap(peer_uuid, f'/{dir_name}')
        self.assertIn('last_synced_snap', stat)
        self.assertEqual(stat['last_synced_snap']['name'], snap0)

        self.stop_mirror_daemon()

        # Intentionally corrupt last_synced_snap. Pre-fix, bad string
        # types could abort; negatives must not become huge uint64 values;
        # out-of-range timestamps must not reach utime_t::set_from_double().
        last = dict(stat['last_synced_snap'])
        last['id'] = -1
        last['sync_bytes'] = -1
        last['sync_files'] = -1
        last['sync_duration'] = '59s'
        last['sync_time_stamp'] = 1e100
        last['crawl_duration'] = '1m 30s'
        stat['last_synced_snap'] = last
        log.debug(f'corrupting sync-stat omap key={key} value={stat}')
        self._set_sync_stat_omap(key, stat)

        self.start_mirror_daemon()
        self.wait_for_mirror_daemon_recovery(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_uuid)

        # Daemon stayed up through acquire + apply_persisted_dir_sync_stat.
        # Sync a new snap to prove replayer is healthy after ignoring bad fields.
        # snaps_synced starts at 0 after restart (omap load only restores
        # last_synced_snap fields), so the new snap is session count 1.
        snap1 = 'snap1'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap1}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap1, 1)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_after_directory_remove(self):
        """Mgr status for a removed directory returns ENOENT."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'mgr_rm_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')
        self.remove_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        try:
            self.mgr_mirror_status(self.primary_fs_name, f'/{dir_name}')
        except CommandFailedError as ce:
            if ce.exitstatus != errno.ENOENT:
                raise RuntimeError(-errno.ENOENT,
                                   'incorrect error for removed directory')
        else:
            raise RuntimeError(-errno.ENOENT, 'expected removed directory to fail')

        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_failed_state(self):
        """Mgr status reports failed state like asok peer status."""
        self.setup_mount_b(mds_perm='rwps')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'd0'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap_name = "snap_a"
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap_name, 1)

        remote_snap_path = f'{dir_name}/.snap/snap_b'
        self.mount_b.run_shell(['sudo', 'mkdir', remote_snap_path], omit_sudo=False)

        self.verify_failed_directory(self.primary_fs_name, self.primary_fs_id,
                                     peer_spec, f'/{dir_name}')
        peer_uuid = self.get_peer_uuid(peer_spec)
        self.check_mgr_dir_stat_matches_asok(
            self.primary_fs_name, self.primary_fs_id, f'/{dir_name}', peer_uuid)

        self.mount_b.run_shell(['sudo', 'rmdir', remote_snap_path], omit_sudo=False)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_cache(self):
        """Repeated mgr status calls hit the metrics cache within TTL."""
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'mgr_cache_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.mount_a.create_n_files(f'{dir_name}/file', 50, sync=True)
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap0 = 'snap0'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap0}'])
        self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                    peer_spec, f'/{dir_name}', snap0, 1)

        # TTL is bucketed via int(monotonic()/ttl); adjacent calls can straddle
        # a bucket boundary and both miss, so retry until we see a cache hit.
        with safe_while(sleep=0.1, tries=30,
                        action='mgr metrics cache hit') as proceed:
            while proceed():
                res1 = self.mgr_mirror_status(self.primary_fs_name)
                res2 = self.mgr_mirror_status(self.primary_fs_name)
                if res1 == res2:
                    break

        snap1 = 'snap1'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap1}'])
        self.check_peer_status(self.primary_fs_name, self.primary_fs_id,
                               peer_spec, f'/{dir_name}', snap1, 2)

        # persist_dir_sync_stat() is an async AIO write; under valgrind the omap
        # write may not have landed by the time check_peer_status() returns.
        # Retry: sleep TTL+1 each iteration to ensure a fresh cache load, then
        # assert the omap-persisted value has caught up with the in-memory count.
        peer_uuid = self.get_peer_uuid(peer_spec)
        with safe_while(sleep=self.MGR_METRICS_CACHE_TTL + 1, tries=10,
                        action='wait for mgr snaps_synced=2') as proceed:
            while proceed():
                res3 = self.mgr_mirror_status(self.primary_fs_name)
                if (res3['metrics'].get(f'/{dir_name}', {})
                        .get('peer', {}).get(peer_uuid, {})
                        .get('snaps_synced') == 2):
                    break
        self.assertEqual(
            res3['metrics'][f'/{dir_name}']['peer'][peer_uuid]['snaps_synced'], 2)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)

    def test_mgr_snapshot_mirror_status_cache_disabled(self):
        """Mgr snapshot mirror status reads omap for all scopes when cache is disabled."""
        self.disable_mgr_metrics_cache()
        try:
            self.setup_mount_b(mds_perm='rw')
            self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
            peer_spec = "client.mirror_remote@ceph"
            self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                          self.secondary_fs_name)

            dirs = []
            for dir_name in ('mgr_nc0', 'mgr_nc1'):
                self.mount_a.run_shell(['mkdir', dir_name])
                self.mount_a.create_n_files(f'{dir_name}/file', 50, sync=True)
                self.add_directory(self.primary_fs_name, self.primary_fs_id,
                                   f'/{dir_name}')
                self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/snap0'])
                dirs.append(f'/{dir_name}')

            peer_uuid = self.get_peer_uuid(peer_spec)
            for dir_path in dirs:
                self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                            peer_spec, dir_path, 'snap0', 1)

            self.check_mgr_snapshot_mirror_status_scopes_match_asok(
                self.primary_fs_name, self.primary_fs_id, dirs[0], peer_uuid,
                dirs)

            self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        finally:
            self.enable_mgr_metrics_cache()

    def test_mgr_snapshot_mirror_status_cache_disabled_syncing(self):
        """Mgr snapshot mirror status reads omap during sync when cache is disabled."""
        self.disable_mgr_metrics_cache()
        try:
            self.setup_mount_b(mds_perm='rw')
            self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
            peer_spec = "client.mirror_remote@ceph"
            self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                          self.secondary_fs_name)

            idle_dir = 'mgr_nc_idle'
            self.mount_a.run_shell(['mkdir', idle_dir])
            self.mount_a.create_n_files(f'{idle_dir}/file', 50, sync=True)
            self.add_directory(self.primary_fs_name, self.primary_fs_id,
                               f'/{idle_dir}')
            self.mount_a.run_shell(['mkdir', f'{idle_dir}/.snap/snap0'])
            self.check_peer_status_idle(self.primary_fs_name, self.primary_fs_id,
                                        peer_spec, f'/{idle_dir}', 'snap0', 1)

            sync_dir = 'mgr_nc_sync'
            self.mount_a.run_shell(['mkdir', sync_dir])
            self.mount_a.create_n_files(f'{sync_dir}/file', 10000, sync=True)
            for i in range(20):
                self.mount_a.write_n_mb(os.path.join(sync_dir, f'large_file.{i}'), 100)
            self.add_directory(self.primary_fs_name, self.primary_fs_id,
                               f'/{sync_dir}')
            snap_name = 'snap0'
            self.mount_a.run_shell(['mkdir', f'{sync_dir}/.snap/{snap_name}'])
            self.check_peer_syncing_progress_metrics(
                self.primary_fs_name, self.primary_fs_id, peer_spec,
                f'/{sync_dir}', snap_name, sync_mode='full')

            peer_uuid = self.get_peer_uuid(peer_spec)
            dirs = [f'/{idle_dir}', f'/{sync_dir}']

            # Omap lags asok by about a tick, and the sync can finish before
            # multi-scope mgr reads complete. Wait for omap syncing, snapshot
            # asok, SIGSTOP so neither side can advance, then compare scopes.
            # If a snap finishes before we catch syncing, dirty the tree and
            # start another snap so we get a fresh syncing window. Only create
            # the next extra snap after snaps_synced advances so the cap is
            # not spent on snaps that are still queued.
            next_snap = 1
            max_extra_snaps = 5
            snaps_synced_before_create = None
            with safe_while(sleep=1, tries=90,
                            action='freeze mirror while syncing') as proceed:
                while proceed():
                    last_mgr_stat = self.dir_status_from_mgr(
                        self.primary_fs_name, f'/{sync_dir}', peer_uuid)
                    asok_live = self.dir_status_from_asok(
                        self.primary_fs_name, self.primary_fs_id,
                        f'/{sync_dir}', peer_uuid)
                    if (last_mgr_stat.get('state') != 'syncing' and
                            asok_live.get('state') != 'syncing'):
                        snaps_synced = asok_live.get('snaps_synced', 0)
                        # Wait until the last extra snap is no longer queued
                        # before creating another or failing the cap.
                        if (snaps_synced_before_create is not None and
                                snaps_synced <= snaps_synced_before_create):
                            continue
                        if next_snap > max_extra_snaps:
                            self.fail(
                                'exhausted '
                                f'{max_extra_snaps} extra snaps without '
                                'catching a syncing window; '
                                f'mgr={last_mgr_stat.get("state")}, '
                                f'asok={asok_live.get("state")}')
                        self.mount_a.create_n_files(
                            f'{sync_dir}/extra_{next_snap}', 3000,
                            sync=True)
                        for j in range(5):
                            self.mount_a.write_n_mb(
                                os.path.join(
                                    sync_dir,
                                    f'large_file.{next_snap}.{j}'),
                                100)
                        self.mount_a.run_shell(
                            ['mkdir',
                             f'{sync_dir}/.snap/snap{next_snap}'])
                        snaps_synced_before_create = snaps_synced
                        next_snap += 1
                        continue
                    if last_mgr_stat.get('state') != 'syncing':
                        continue

                    asok_res = self.peer_status(
                        self.primary_fs_name, self.primary_fs_id, peer_uuid)
                    asok_stat = self.peer_dir_status(
                        asok_res, f'/{sync_dir}', peer_uuid)
                    if asok_stat.get('state') != 'syncing':
                        continue

                    pid = self.get_mirror_daemon_pid()
                    log.debug(f'SIGSTOP to cephfs-mirror pid {pid}')
                    self.mount_a.run_shell(['kill', '-SIGSTOP', pid])
                    try:
                        # Sync may have completed between the asok snapshot and
                        # STOP; only compare when omap is still frozen syncing.
                        frozen = self.dir_status_from_mgr(
                            self.primary_fs_name, f'/{sync_dir}', peer_uuid)
                        if frozen.get('state') != 'syncing':
                            continue
                        self.assert_mgr_mirror_status_scopes(
                            self.primary_fs_name, f'/{sync_dir}', peer_uuid,
                            dirs, asok_res)
                        break
                    finally:
                        log.debug('SIGCONT to cephfs-mirror')
                        self.mount_a.run_shell(['kill', '-SIGCONT', pid])

            self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
        finally:
            self.enable_mgr_metrics_cache()

    def test_cephfs_mirror_duplicate_acquire_notify(self):
        """Duplicate acquire notifies must not leave a ghost replayer directory.

        Disabling and re-enabling the mirroring module reloads FSPolicy from omap
        and re-sends acquire for mapped directories. Without an idempotent
        PeerReplayer::add_directory(), a duplicate vector entry survives
        remove_directory() (only one list entry is erased) and the replayer
        keeps syncing after the directory is removed from mirroring.

        Without the fix, a ghost entry may also crash the replayer thread when
        pick_directory() calls m_snap_sync_stats.at() after remove erased the map
        entry; this test catches spurious sync when that path still runs.
        """
        self.setup_mount_b(mds_perm='rw')
        self.enable_mirroring(self.primary_fs_name, self.primary_fs_id)
        peer_spec = "client.mirror_remote@ceph"
        self.peer_add(self.primary_fs_name, self.primary_fs_id, peer_spec,
                      self.secondary_fs_name)

        dir_name = 'dup_acquire_dir'
        self.mount_a.run_shell(['mkdir', dir_name])
        self.add_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        self.wait_directory_mapped(self.primary_fs_name, f'/{dir_name}')

        self.disable_mirroring_module()
        self.wait_mirroring_module_disabled()
        self.enable_mirroring_module()
        self.wait_mirroring_module_reload(self.primary_fs_name, f'/{dir_name}')

        self.remove_directory(self.primary_fs_name, self.primary_fs_id, f'/{dir_name}')

        snap_name = 'snap_after_remove'
        self.mount_a.run_shell(['mkdir', f'{dir_name}/.snap/{snap_name}'])
        self.assert_snapshot_not_synced(dir_name, snap_name)
        self.disable_mirroring(self.primary_fs_name, self.primary_fs_id)
